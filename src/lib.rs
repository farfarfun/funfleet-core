pub mod source;

use std::{io, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
};

pub async fn capture(
    command: Command,
    input: &str,
    limit: u64,
    deadline: Duration,
) -> io::Result<(bool, String)> {
    capture_stream(command, input, limit, deadline, |_| {}).await
}

pub async fn capture_stream(
    mut command: Command,
    input: &str,
    limit: u64,
    deadline: Duration,
    mut on_stdout: impl FnMut(&[u8]),
) -> io::Result<(bool, String)> {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = child.stdout.take().unwrap().take(limit + 1);
    let mut stderr = child.stderr.take().unwrap().take(limit + 1);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let read = async {
        tokio::try_join!(
            async move { stdin.write_all(input.as_bytes()).await },
            async {
                let mut buf = [0; 8192];
                loop {
                    let n = stdout.read(&mut buf).await?;
                    if n == 0 {
                        return Ok::<_, io::Error>(());
                    }
                    out.extend_from_slice(&buf[..n]);
                    if out.len() as u64 > limit {
                        return Err(io::Error::other("output limit exceeded"));
                    }
                    on_stdout(&buf[..n]);
                }
            },
            stderr.read_to_end(&mut err)
        )?;
        if err.len() as u64 > limit {
            return Err(io::Error::other("output limit exceeded"));
        }
        let ok = child.wait().await?.success();
        Ok((
            ok,
            String::from_utf8_lossy(if ok { &out } else { &err }).into_owned(),
        ))
    };
    match tokio::time::timeout(deadline, read)
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
    {
        Ok(result) => Ok(result),
        Err(error) => {
            let _ = child.kill().await;
            Err(error)
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    #[tokio::test]
    async fn content_length_counts_bytes_and_rejects_ambiguous_frames() {
        let mut pipe = Lines::spawn(Command::new("cat"), 256).unwrap();
        for value in ["中文", "two\nlines"] {
            pipe.send_frame(value.as_bytes()).await.unwrap();
            assert_eq!(pipe.receive_frame().await.unwrap(), value.as_bytes());
        }
        for invalid in [
            b"Content-Length: 1\r\nContent-Length: 2\r\n\r\nx".as_slice(),
            b"Content-Length: 1000000000\r\n\r\n",
        ] {
            let mut pipe = Lines::spawn(Command::new("cat"), 128).unwrap();
            pipe.send(invalid).await.unwrap();
            assert!(pipe.receive_frame().await.is_err());
        }
    }

    #[tokio::test]
    async fn treats_input_as_data() {
        let mut chunks = vec![];
        let result = capture_stream(
            Command::new("cat"),
            "$(exit 1)",
            128,
            Duration::from_secs(2),
            |bytes| chunks.extend_from_slice(bytes),
        )
        .await
        .unwrap();
        assert_eq!(chunks, b"$(exit 1)");
        assert_eq!(result, (true, "$(exit 1)".into()));
        assert!(
            capture(Command::new("cat"), "long", 2, Duration::from_secs(2))
                .await
                .is_err()
        );
    }
}

/// Bounded transport for line-based or Content-Length framed subprocess protocols.
pub struct Lines {
    partial: Vec<u8>,
    _child: tokio::process::Child,
    input: tokio::process::ChildStdin,
    output: tokio::io::BufReader<tokio::io::Take<tokio::process::ChildStdout>>,
}

impl Lines {
    pub fn spawn(mut command: Command, limit: u64) -> io::Result<Self> {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        Ok(Self {
            partial: Vec::new(),
            input: child.stdin.take().unwrap(),
            output: tokio::io::BufReader::new(child.stdout.take().unwrap().take(limit)),
            _child: child,
        })
    }

    pub async fn send(&mut self, data: &[u8]) -> io::Result<()> {
        self.input.write_all(data).await?;
        self.input.write_all(b"\n").await?;
        self.input.flush().await
    }

    pub async fn send_frame(&mut self, data: &[u8]) -> io::Result<()> {
        self.input
            .write_all(format!("Content-Length: {}\r\n\r\n", data.len()).as_bytes())
            .await?;
        self.input.write_all(data).await?;
        self.input.flush().await
    }

    /// Discard the transport if a frame read is cancelled or fails.
    pub async fn receive_frame(&mut self) -> io::Result<Vec<u8>> {
        let invalid = io::ErrorKind::InvalidData;
        let mut size = None;
        for _ in 0..16 {
            let bytes = self.receive().await?;
            if bytes == b"\r\n" {
                let len = size.ok_or(invalid)?;
                let remaining = self
                    .output
                    .get_ref()
                    .limit()
                    .saturating_add(self.output.buffer().len() as u64);
                if len == 0 || len as u64 > remaining || len > 1048576 {
                    return Err(invalid.into());
                }
                let mut data = vec![0; len];
                self.output.read_exact(&mut data).await?;
                return Ok(data);
            }
            let line = std::str::from_utf8(&bytes).map_err(|_| invalid)?;
            let (name, value) = line.split_once(':').ok_or(invalid)?;
            if name.eq_ignore_ascii_case("Content-Length") {
                if size.is_some() {
                    return Err(invalid.into());
                }
                size = Some(value.trim().parse::<usize>().map_err(|_| invalid)?);
            }
        }
        Err(invalid.into())
    }

    pub async fn receive(&mut self) -> io::Result<Vec<u8>> {
        use tokio::io::AsyncBufReadExt;
        // Keep a partial frame if select! cancels this read for an outgoing write.
        self.output.read_until(b'\n', &mut self.partial).await?;
        if self.partial.last() != Some(&b'\n') {
            return Err(io::Error::other("process closed or exceeded output limit"));
        }
        Ok(std::mem::take(&mut self.partial))
    }
}

/// Build an offline, unprivileged Linux container from an exact local image.
/// No host files, ambient environment, or daemon endpoints are passed through.
#[cfg(target_os = "linux")]
pub fn offline_container(image: &str, name: &str, start: bool) -> io::Result<Command> {
    let digest = image.strip_prefix("sha256:").unwrap_or_default();
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || name.is_empty()
        || name.len() > 100
        || name.starts_with('-')
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut cmd = Command::new("/usr/bin/docker");
    cmd.env_clear().args([
        if start { "run" } else { "create" },
        "--pull=never",
        "--name",
        name,
        "-i",
        "--network=none",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--user=65534:65534",
        "--pids-limit=64",
        "--cpus=1",
        "--memory=768m",
        "--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=64m,mode=1777",
        "--workdir=/tmp",
        "--env=HOME=/tmp",
        "--env=TMPDIR=/tmp",
    ]);
    Ok(cmd)
}

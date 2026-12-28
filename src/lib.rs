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

/// Bounded newline-delimited transport for interactive subprocess protocols.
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

use std::{io, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
};

pub async fn capture(
    mut command: Command,
    input: &str,
    limit: u64,
    deadline: Duration,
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
            stdout.read_to_end(&mut out),
            stderr.read_to_end(&mut err)
        )?;
        if out.len() as u64 > limit || err.len() as u64 > limit {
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
        let result = capture(
            Command::new("cat"),
            "$(exit 1)",
            128,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(result, (true, "$(exit 1)".into()));
        assert!(
            capture(Command::new("cat"), "long", 2, Duration::from_secs(2))
                .await
                .is_err()
        );
    }
}

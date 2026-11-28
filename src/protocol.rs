//! The framed protocol spoken between the `exec` client commands and the daemon.
//!
//! Every message is one frame: a 1-byte tag, a 4-byte little-endian payload length, then the
//! payload. Control messages are separate frames, never text inside the command stream, so no
//! command can be mistaken for one.

use anyhow::{Context, Result, bail};
use interprocess::local_socket::tokio::prelude::*;
use interprocess::local_socket::{GenericNamespaced, Name};
use std::io::ErrorKind;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const SOCKET_PREFIX: &str = "exec_shell_";
/// Upper bound on a frame's payload, so a bad peer can't make us allocate without limit.
const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

pub fn socket_name(name: &str) -> Result<Name<'static>> {
    format!("{SOCKET_PREFIX}{name}")
        .to_ns_name::<GenericNamespaced>()
        .with_context(|| format!("'{name}' is not a valid shell name"))
}

/// Client -> daemon.
pub enum Request {
    /// Run a command. One argument is sent verbatim; several are quoted for the shell as needed.
    /// With `wait`, the daemon streams the command's output back and then its exit status;
    /// without it, the daemon acknowledges as soon as the command is queued.
    Run { args: Vec<String>, wait: bool },
    /// Stream all shell output to this connection and accept `Input` frames.
    Attach,
    /// Raw text for the shell's stdin, from an attached client.
    Input(String),
    /// Interrupt (Ctrl+C) the command the shell is running.
    Interrupt,
    /// Stop the shell: `exit` after earlier commands finish, or kill it straight away with `force`.
    Quit { force: bool },
}

/// Daemon -> client.
pub enum Reply {
    Stdout(String),
    Stderr(String),
    /// The request is complete; for `Run`, this carries the command's exit status.
    Exit(i32),
    Error(String),
}

impl Request {
    pub async fn write(&self, w: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
        match self {
            Request::Run { args, wait } => {
                // Arguments can't contain NUL on any OS, so it's a safe separator.
                let mut payload = vec![u8::from(*wait)];
                payload.extend_from_slice(args.join("\0").as_bytes());
                write_frame(w, 1, &payload).await
            }
            Request::Attach => write_frame(w, 2, &[]).await,
            Request::Input(text) => write_frame(w, 3, text.as_bytes()).await,
            Request::Interrupt => write_frame(w, 4, &[]).await,
            Request::Quit { force } => write_frame(w, 5, &[u8::from(*force)]).await,
        }
    }

    /// Returns `None` when the peer closed the connection.
    pub async fn read(r: &mut (impl AsyncRead + Unpin)) -> Result<Option<Self>> {
        let Some((tag, payload)) = read_frame(r).await? else {
            return Ok(None);
        };
        let request = match tag {
            1 => {
                let (&wait, rest) = payload.split_first().context("Empty run request")?;
                let joined = String::from_utf8(rest.to_vec()).context("Command is not UTF-8")?;
                let args = if joined.is_empty() {
                    Vec::new()
                } else {
                    joined.split('\0').map(String::from).collect()
                };
                Request::Run { args, wait: wait != 0 }
            }
            2 => Request::Attach,
            3 => Request::Input(String::from_utf8(payload).context("Input is not UTF-8")?),
            4 => Request::Interrupt,
            5 => Request::Quit { force: payload.first().is_some_and(|&b| b != 0) },
            other => bail!("Unknown request type {other}"),
        };
        Ok(Some(request))
    }
}

impl Reply {
    pub async fn write(&self, w: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
        match self {
            Reply::Stdout(text) => write_frame(w, 101, text.as_bytes()).await,
            Reply::Stderr(text) => write_frame(w, 102, text.as_bytes()).await,
            Reply::Exit(code) => write_frame(w, 103, &code.to_le_bytes()).await,
            Reply::Error(msg) => write_frame(w, 104, msg.as_bytes()).await,
        }
    }

    /// Returns `None` when the peer closed the connection.
    pub async fn read(r: &mut (impl AsyncRead + Unpin)) -> Result<Option<Self>> {
        let Some((tag, payload)) = read_frame(r).await? else {
            return Ok(None);
        };
        let text = |p: Vec<u8>| String::from_utf8_lossy(&p).into_owned();
        let reply = match tag {
            101 => Reply::Stdout(text(payload)),
            102 => Reply::Stderr(text(payload)),
            103 => {
                let bytes: [u8; 4] = payload.as_slice().try_into().context("Bad exit frame")?;
                Reply::Exit(i32::from_le_bytes(bytes))
            }
            104 => Reply::Error(text(payload)),
            other => bail!("Unknown reply type {other}"),
        };
        Ok(Some(reply))
    }
}

async fn write_frame(w: &mut (impl AsyncWrite + Unpin), tag: u8, payload: &[u8]) -> Result<()> {
    let len = u32::try_from(payload.len()).context("Message too large")?;
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(tag);
    frame.extend_from_slice(&len.to_le_bytes());
    frame.extend_from_slice(payload);
    w.write_all(&frame).await?;
    // On Windows named pipes this waits until the peer has read the frame, so nothing is lost
    // if the connection is closed straight afterwards.
    w.flush().await?;
    Ok(())
}

async fn read_frame(r: &mut (impl AsyncRead + Unpin)) -> Result<Option<(u8, Vec<u8>)>> {
    let mut header = [0u8; 5];
    if let Err(e) = r.read_exact(&mut header[..1]).await {
        return match e.kind() {
            ErrorKind::UnexpectedEof | ErrorKind::BrokenPipe | ErrorKind::ConnectionReset => {
                Ok(None)
            }
            _ => Err(e.into()),
        };
    }
    r.read_exact(&mut header[1..]).await?;
    let len = u32::from_le_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if len > MAX_FRAME_LEN {
        bail!("Message of {len} bytes is too large");
    }
    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload).await?;
    Ok(Some((header[0], payload)))
}

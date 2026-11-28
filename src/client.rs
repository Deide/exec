//! The client side of `run`, `attach`, `interrupt` and `quit`.

use crate::platform::CtrlC;
use crate::protocol::{Reply, Request, socket_name};
use anyhow::{Context, Result, bail};
use interprocess::local_socket::tokio::{RecvHalf, prelude::*};
use std::io::{BufRead, IsTerminal, Read, Write};
use tokio::sync::mpsc;

/// Exit status when the user stops waiting for a command.
const INTERRUPTED: i32 = 130;

async fn connect(name: &str) -> Result<LocalSocketStream> {
    LocalSocketStream::connect(socket_name(name)?)
        .await
        .with_context(|| format!("Could not connect to shell '{name}' (is it running?)"))
}

/// Reads replies in a task of its own, so they can be awaited in `select!` without losing a
/// half-read frame.
fn spawn_reply_reader(mut reader: RecvHalf) -> mpsc::Receiver<Result<Reply>> {
    let (tx, rx) = mpsc::channel(64);
    tokio::spawn(async move {
        loop {
            let reply = Reply::read(&mut reader).await.transpose();
            let stop = !matches!(reply, Some(Ok(_)));
            if let Some(reply) = reply
                && tx.send(reply).await.is_err()
            {
                break;
            }
            if stop {
                break;
            }
        }
    });
    rx
}

fn print_stdout(text: &str) {
    // Ignore errors: a closed pipe (`exec run ... | Select -First 1`) must not panic.
    let mut out = std::io::stdout().lock();
    let _ = out.write_all(text.as_bytes());
    let _ = out.flush();
}

fn print_stderr(text: &str) {
    let mut err = std::io::stderr().lock();
    let _ = err.write_all(text.as_bytes());
    let _ = err.flush();
}

/// Runs a command and returns the exit status to exit with.
pub async fn run(name: &str, args: Vec<String>, wait: bool) -> Result<i32> {
    let args = if args.is_empty() {
        if std::io::stdin().is_terminal() {
            bail!("No command given: pass it after `--`, or pipe it in on stdin");
        }
        let mut script = String::new();
        std::io::stdin().read_to_string(&mut script).context("Failed to read the command from stdin")?;
        vec![script]
    } else {
        args
    };

    let (reader, mut writer) = connect(name).await?.split();
    Request::Run { args, wait }.write(&mut writer).await?;
    let mut replies = spawn_reply_reader(reader);
    // While waiting, the first Ctrl+C interrupts the command and the second stops waiting.
    let mut ctrl_c = if wait { Some(CtrlC::new()?) } else { None };
    let mut interrupted = false;

    loop {
        tokio::select! {
            reply = replies.recv() => match reply.transpose()? {
                Some(Reply::Stdout(text)) => print_stdout(&text),
                Some(Reply::Stderr(text)) => print_stderr(&text),
                Some(Reply::Exit(code)) => return Ok(code),
                Some(Reply::Error(msg)) => bail!(msg),
                None => bail!("Lost the connection to shell '{name}' before the command finished"),
            },
            () = async { ctrl_c.as_mut().unwrap().recv().await }, if ctrl_c.is_some() => {
                if interrupted {
                    return Ok(INTERRUPTED);
                }
                interrupted = true;
                print_stderr("exec: interrupting the command (Ctrl+C again to stop waiting)\n");
                Request::Interrupt.write(&mut writer).await?;
            }
        }
    }
}

/// Sends a one-off request (`interrupt`, `quit`) and returns the status it reports.
pub async fn request(name: &str, request: Request) -> Result<i32> {
    let (reader, mut writer) = connect(name).await?.split();
    request.write(&mut writer).await?;
    let mut replies = spawn_reply_reader(reader);
    while let Some(reply) = replies.recv().await {
        match reply? {
            Reply::Stdout(text) => print_stdout(&text),
            Reply::Stderr(text) => print_stderr(&text),
            Reply::Exit(code) => return Ok(code),
            Reply::Error(msg) => bail!(msg),
        }
    }
    bail!("Lost the connection to shell '{name}'")
}

pub async fn attach(name: &str) -> Result<()> {
    let (reader, mut writer) = connect(name).await?.split();
    Request::Attach.write(&mut writer).await?;
    let mut replies = spawn_reply_reader(reader);

    let interactive = std::io::stdin().is_terminal();
    let detach_key = if cfg!(windows) { "Ctrl+Z then Enter" } else { "Ctrl+D" };
    print_stderr(&format!(
        "--- Attached to '{name}'. Ctrl+C or {detach_key} detaches; \
         `exec interrupt -n {name}` stops a running command ---\n"
    ));

    let mut input = Some(spawn_stdin_lines());
    loop {
        tokio::select! {
            reply = replies.recv() => match reply.transpose()? {
                Some(Reply::Stdout(text)) => print_stdout(&text),
                Some(Reply::Stderr(text)) => print_stderr(&text),
                Some(Reply::Exit(code)) => {
                    print_stderr(&format!("\n--- Shell '{name}' exited with code {code} ---\n"));
                    break;
                }
                Some(Reply::Error(msg)) => bail!(msg),
                None => {
                    print_stderr("\n--- Connection to the shell closed ---\n");
                    break;
                }
            },
            line = async { input.as_mut().unwrap().recv().await }, if input.is_some() => match line {
                Some(line) => Request::Input(line).write(&mut writer).await?,
                // End of input detaches at a terminal. Input piped in has simply run out, so
                // keep showing output until Ctrl+C or the shell exits.
                None if interactive => break,
                None => input = None,
            },
        }
    }
    // The stdin thread may still be blocked reading the console; don't wait for it.
    std::process::exit(0)
}

/// Reads stdin lines on a dedicated thread, since a blocking console read can't be cancelled.
/// Lines are passed on exactly, blank ones included (PowerShell needs a blank line to finish a
/// multi-line block), with the line ending normalised to '\n'.
fn spawn_stdin_lines() -> mpsc::Receiver<String> {
    let (tx, rx) = mpsc::channel(16);
    std::thread::spawn(move || {
        let mut stdin = std::io::stdin().lock();
        let mut line = String::new();
        loop {
            line.clear();
            match stdin.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
            let text = format!("{}\n", line.trim_end_matches(['\r', '\n']));
            if tx.blocking_send(text).is_err() {
                break;
            }
        }
    });
    rx
}

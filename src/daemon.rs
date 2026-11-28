//! The daemon: owns the shell process and serves clients over a local socket.

use crate::platform::{self, CtrlC};
use crate::protocol::{Reply, Request, socket_name};
use crate::shell::{LineKind, MARKER_PREFIX, ShellKind, Utf8Decoder, classify};
use anyhow::{Context, Result};
use interprocess::local_socket::ListenerOptions;
use interprocess::local_socket::tokio::{RecvHalf, prelude::*};
use std::collections::VecDeque;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::process::{ChildStdin, Command};
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, sleep_until, timeout};

/// Output chunks kept for clients that fall behind; beyond this they miss output.
const OUTPUT_BUFFER: usize = 1024;
/// How long a new connection has to say what it wants.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Stderr is a separate pipe, so a command's errors can arrive just after its completion
/// marker; keep forwarding stderr this long after the marker.
const STDERR_GRACE: Duration = Duration::from_millis(100);
/// After an interrupt, how long to wait for the command's marker before giving up on it.
const INTERRUPT_GRACE: Duration = Duration::from_secs(2);
/// How long `quit` waits for the shell to exit by itself before killing it.
const QUIT_TIMEOUT: Duration = Duration::from_secs(5);
/// Attached clients get an unfinished line (such as a prompt) after it has been idle this long.
const PARTIAL_LINE_DELAY: Duration = Duration::from_millis(30);
/// On shutdown, how long to wait for remaining output to reach clients.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// Exit status reported for a command abandoned after an interrupt (as shells do for SIGINT).
const INTERRUPTED: i32 = 130;

#[derive(Clone, Copy, PartialEq, Eq)]
enum OutStream {
    Stdout,
    Stderr,
}

#[derive(Clone)]
struct Chunk {
    stream: OutStream,
    text: Arc<str>,
}

/// State shared by the connection handlers.
struct Shared {
    kind: ShellKind,
    shell_pid: Option<u32>,
    stdin: mpsc::Sender<String>,
    output: broadcast::Sender<Chunk>,
    /// Becomes `Some(code)` when the shell exits.
    exit_code: watch::Receiver<Option<i32>>,
    /// Becomes true once the shell has exited and all its output has been broadcast.
    finished: watch::Receiver<bool>,
    /// Incremented on every interrupt.
    interrupts: watch::Sender<u64>,
    last_interrupt: Mutex<Option<std::time::Instant>>,
    kill: mpsc::Sender<()>,
    next_id: AtomicU64,
}

impl Shared {
    async fn interrupt(&self) -> Result<()> {
        *self.last_interrupt.lock().unwrap() = Some(std::time::Instant::now());
        platform::interrupt(self.shell_pid).await?;
        self.interrupts.send_modify(|n| *n += 1);
        Ok(())
    }

    /// Whether a Ctrl+C the daemon received is most likely the one it sent the shell itself.
    fn sent_interrupt_recently(&self) -> bool {
        self.last_interrupt
            .lock()
            .unwrap()
            .is_some_and(|t| t.elapsed() < Duration::from_secs(2))
    }

    fn exit_code(&self) -> Option<i32> {
        *self.exit_code.borrow()
    }

    /// Waits until every earlier connection has finished its turn. Returns the token that ends
    /// ours when dropped, or `None` if the shell exited first.
    async fn wait_turn(&self, turn: Turn) -> Option<oneshot::Sender<()>> {
        let Turn { mut prev, done } = turn;
        let mut exit_code = self.exit_code.clone();
        tokio::select! {
            _ = &mut prev => Some(done),
            () = until_exited(&mut exit_code) => None,
        }
    }
}

/// A connection's place in line. Commands reach the shell in the order their connections were
/// accepted, and each waited command keeps the shell to itself until it finishes, so commands
/// can't overtake each other or mix their output.
struct Turn {
    prev: oneshot::Receiver<()>,
    done: oneshot::Sender<()>,
}

impl Turn {
    /// Steps out of line without holding up later connections behind earlier ones.
    fn pass(self) {
        tokio::spawn(async move {
            let _ = self.prev.await;
            drop(self.done);
        });
    }
}

pub async fn run(name: &str, shell: &str, args: &[String], kind: ShellKind) -> Result<()> {
    let listener = ListenerOptions::new()
        .name(socket_name(name)?)
        .create_tokio()
        .with_context(|| format!("Failed to create the socket for '{name}' (is it already running?)"))?;

    // Take over Ctrl+C before the console is prepared, so the daemon survives the Ctrl+C it
    // sends the shell for `interrupt`.
    let mut ctrl_c = CtrlC::new().context("Failed to listen for Ctrl+C")?;
    let _console = platform::prepare_console();

    let mut child = Command::new(shell)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("Failed to start '{shell}'"))?;
    let shell_pid = child.id();
    let stdin = child.stdin.take().context("Shell has no stdin")?;
    let stdout = child.stdout.take().context("Shell has no stdout")?;
    let stderr = child.stderr.take().context("Shell has no stderr")?;
    eprintln!(
        "exec: '{name}' started {shell} (pid {}, kind {kind:?})",
        shell_pid.map_or("?".into(), |p| p.to_string())
    );

    let (stdin_tx, stdin_rx) = mpsc::channel(256);
    tokio::spawn(write_stdin(stdin, stdin_rx));

    let (output, _) = broadcast::channel(OUTPUT_BUFFER);
    let mut pumps = JoinSet::new();
    pumps.spawn(pump(stdout, OutStream::Stdout, output.clone()));
    pumps.spawn(pump(stderr, OutStream::Stderr, output.clone()));

    let (exit_tx, exit_code) = watch::channel(None);
    let (finished_tx, finished) = watch::channel(false);
    let (kill_tx, mut kill_rx) = mpsc::channel(1);
    let shared = Arc::new(Shared {
        kind,
        shell_pid,
        stdin: stdin_tx,
        output,
        exit_code,
        finished,
        interrupts: watch::Sender::new(0),
        last_interrupt: Mutex::new(None),
        kill: kill_tx,
        next_id: AtomicU64::new(1),
    });

    let mut tasks = JoinSet::new();
    tasks.spawn(mirror_to_console(shared.clone()));

    // The first connection's predecessor has already finished.
    let mut last_turn = oneshot::channel::<()>().1;

    let status = loop {
        tokio::select! {
            status = child.wait() => break status,
            Some(()) = kill_rx.recv() => {
                let _ = child.start_kill();
            }
            () = ctrl_c.recv() => {
                if !shared.sent_interrupt_recently() {
                    eprintln!("exec: Ctrl+C received, stopping the shell");
                    let _ = child.start_kill();
                }
            }
            accepted = listener.accept() => match accepted {
                Ok(conn) => {
                    let (done, next) = oneshot::channel();
                    let turn = Turn { prev: std::mem::replace(&mut last_turn, next), done };
                    tasks.spawn(handle_client(conn, turn, shared.clone()));
                }
                Err(e) => {
                    eprintln!("exec: failed to accept a connection: {e}");
                    sleep(Duration::from_millis(100)).await;
                }
            },
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
        }
    };

    let code = status.ok().and_then(|s| s.code()).unwrap_or(-1);
    let _ = exit_tx.send(Some(code));
    // Let the pumps broadcast what the shell wrote before it exited, then let handlers deliver it.
    let _ = timeout(Duration::from_secs(1), async { while pumps.join_next().await.is_some() {} }).await;
    let _ = finished_tx.send(true);
    let _ = timeout(DRAIN_TIMEOUT, async { while tasks.join_next().await.is_some() {} }).await;
    eprintln!("exec: shell exited with code {code}");
    Ok(())
}

async fn write_stdin(mut stdin: ChildStdin, mut rx: mpsc::Receiver<String>) {
    while let Some(text) = rx.recv().await {
        if stdin.write_all(text.as_bytes()).await.is_err() || stdin.flush().await.is_err() {
            break;
        }
    }
}

/// Reads one of the shell's output pipes and broadcasts it. Never stops before end of stream,
/// whatever the shell writes, so the shell can never block on a full pipe.
async fn pump(mut pipe: impl AsyncRead + Unpin, stream: OutStream, output: broadcast::Sender<Chunk>) {
    let mut decoder = Utf8Decoder::default();
    let mut buf = vec![0u8; 8192];
    // Sending fails only when nobody is subscribed, which is fine.
    let send = |text: String| {
        if !text.is_empty() {
            let _ = output.send(Chunk { stream, text: text.into() });
        }
    };
    loop {
        match pipe.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => send(decoder.decode(&buf[..n])),
        }
    }
    send(decoder.finish());
}

/// Copies shell output to the daemon's own console. As a broadcast subscriber it can fall
/// behind or fail without ever holding up the shell.
async fn mirror_to_console(shared: Arc<Shared>) {
    let mut output = shared.output.subscribe();
    let mut finished = shared.finished.clone();
    let mut out = tokio::io::stdout();
    let mut err = tokio::io::stderr();
    let mut write = async |chunk: Chunk| -> bool {
        let res = match chunk.stream {
            OutStream::Stdout => out.write_all(chunk.text.as_bytes()).await.and(out.flush().await),
            OutStream::Stderr => err.write_all(chunk.text.as_bytes()).await.and(err.flush().await),
        };
        res.is_ok()
    };
    loop {
        tokio::select! {
            chunk = output.recv() => match chunk {
                Ok(chunk) => if !write(chunk).await { return },
                Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return,
            },
            () = until_finished(&mut finished) => {
                while let Some(chunk) = try_recv(&mut output) {
                    if !write(chunk).await { return }
                }
                return;
            }
        }
    }
}

/// Non-blocking receive that skips over a lag. `None` when nothing is left.
fn try_recv(output: &mut broadcast::Receiver<Chunk>) -> Option<Chunk> {
    loop {
        match output.try_recv() {
            Ok(chunk) => return Some(chunk),
            Err(TryRecvError::Lagged(_)) => continue,
            Err(_) => return None,
        }
    }
}

/// Reads requests from a connection in a task of its own, so they can be awaited in `select!`
/// without losing a half-read frame. Dropping it closes the reading half.
struct Requests {
    rx: mpsc::Receiver<Request>,
    task: JoinHandle<()>,
}

impl Requests {
    fn spawn(mut reader: RecvHalf) -> Self {
        let (tx, rx) = mpsc::channel(16);
        let task = tokio::spawn(async move {
            while let Ok(Some(request)) = Request::read(&mut reader).await {
                if tx.send(request).await.is_err() {
                    break;
                }
            }
        });
        Self { rx, task }
    }

    async fn recv(&mut self) -> Option<Request> {
        self.rx.recv().await
    }
}

impl Drop for Requests {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_client(conn: LocalSocketStream, turn: Turn, shared: Arc<Shared>) {
    let (reader, mut writer) = conn.split();
    let mut requests = Requests::spawn(reader);
    let Ok(Some(first)) = timeout(REQUEST_TIMEOUT, requests.recv()).await else {
        turn.pass();
        return;
    };
    // Errors here only mean the client went away.
    let _ = match first {
        Request::Run { args, wait } => {
            handle_run(&shared, turn, args, wait, &mut requests, &mut writer).await
        }
        Request::Attach => {
            turn.pass();
            handle_attach(&shared, &mut requests, &mut writer).await
        }
        Request::Interrupt => {
            turn.pass();
            match shared.interrupt().await {
                Ok(()) => Reply::Exit(0),
                Err(e) => Reply::Error(format!("{e:#}")),
            }
            .write(&mut writer)
            .await
        }
        Request::Quit { force } => handle_quit(&shared, turn, force, &mut writer).await,
        Request::Input(_) => {
            turn.pass();
            Reply::Error("Input sent without attaching".into()).write(&mut writer).await
        }
    };
}

async fn handle_run<W: AsyncWrite + Unpin>(
    shared: &Shared,
    turn: Turn,
    args: Vec<String>,
    wait: bool,
    requests: &mut Requests,
    writer: &mut W,
) -> Result<()> {
    let kind = shared.kind;
    let command = kind.build_command(&args);
    if command.trim().is_empty() {
        turn.pass();
        return Reply::Error("Empty command".into()).write(writer).await;
    }
    if wait && !kind.reports_completion() {
        turn.pass();
        return Reply::Error(
            "This shell can't report when a command finishes. Use `run --no-wait`, or restart it \
             with `--kind` if it is PowerShell, cmd or a POSIX shell"
                .into(),
        )
        .write(writer)
        .await;
    }

    // Without --wait the client only needs to know the command was accepted; it still runs in
    // order, below.
    let mut client = if wait {
        Some(writer)
    } else {
        let _ = Reply::Exit(0).write(writer).await;
        None
    };

    let Some(done) = shared.wait_turn(turn).await else {
        return forward(&mut client, Reply::Error("The shell has exited".into())).await;
    };

    let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
    // Subscribe before sending the command so none of its output is missed.
    let mut output = shared.output.subscribe();
    let mut interrupts = shared.interrupts.subscribe();
    let mut finished = shared.finished.clone();
    if shared.stdin.send(kind.wrap(&command, id)).await.is_err() {
        return forward(&mut client, Reply::Error("The shell is not accepting input".into())).await;
    }
    if !kind.reports_completion() {
        return Ok(());
    }

    let mut tracker = CommandOutput::new(kind, id, &command);
    let mut interrupt_deadline: Option<Instant> = None;
    let code = loop {
        tokio::select! {
            chunk = output.recv() => match chunk {
                Ok(chunk) => if let Some(code) = tracker.follow(&chunk, &mut client).await {
                    break Some(code);
                },
                Err(RecvError::Lagged(n)) => forward(&mut client, lagged_notice(n)).await?,
                Err(RecvError::Closed) => break None,
            },
            request = requests.recv(), if client.is_some() => match request {
                Some(Request::Interrupt) => if let Err(e) = shared.interrupt().await {
                    forward(&mut client, Reply::Stderr(format!("exec: {e:#}\n"))).await?;
                },
                Some(_) => {}
                // The client went away. Keep following the command, so the next one still
                // waits for it to finish.
                None => client = None,
            },
            Ok(()) = interrupts.changed() => {
                interrupt_deadline.get_or_insert(Instant::now() + INTERRUPT_GRACE);
            }
            () = sleep_until(interrupt_deadline.unwrap_or_else(Instant::now)), if interrupt_deadline.is_some() => {
                break Some(INTERRUPTED);
            }
            () = until_finished(&mut finished) => {
                let mut code = None;
                while let Some(chunk) = try_recv(&mut output) {
                    code = tracker.follow(&chunk, &mut client).await;
                    if code.is_some() { break }
                }
                break code;
            }
        }
    };

    if code.is_some() && client.is_some() {
        let grace = sleep(STDERR_GRACE);
        tokio::pin!(grace);
        loop {
            tokio::select! {
                () = &mut grace => break,
                chunk = output.recv() => match chunk {
                    Ok(chunk) if chunk.stream == OutStream::Stderr => {
                        forward(&mut client, Reply::Stderr(chunk.text.to_string())).await?;
                    }
                    Ok(_) | Err(RecvError::Lagged(_)) => {}
                    Err(RecvError::Closed) => break,
                },
            }
        }
    }
    // Let the next command go.
    drop(done);

    let reply = match code {
        Some(code) => Reply::Exit(code),
        None => Reply::Error(match shared.exit_code() {
            Some(c) => format!("The shell exited (code {c}) before the command finished"),
            None => "The shell stopped before the command finished".into(),
        }),
    };
    forward(&mut client, reply).await
}

/// Picks one command's output out of the shell's stdout.
struct CommandOutput {
    id: u64,
    partial: String,
    /// cmd echoes every line it reads from a pipe, and pads with blank lines around its
    /// prompts; that noise is dropped.
    cmd: bool,
    /// The command's lines, as cmd will echo them (after its prompt).
    echoes: VecDeque<String>,
    /// Blank lines held back until it's clear they aren't padding before the marker.
    held_blank_lines: String,
}

impl CommandOutput {
    fn new(kind: ShellKind, id: u64, command: &str) -> Self {
        let cmd = kind == ShellKind::Cmd;
        let echoes = if cmd {
            command
                .lines()
                .map(|l| l.trim_end().to_string())
                .filter(|l| !l.is_empty())
                .collect()
        } else {
            VecDeque::new()
        };
        Self { id, partial: String::new(), cmd, echoes, held_blank_lines: String::new() }
    }

    /// Forwards what belongs to the command; returns its exit code once its marker arrives.
    async fn follow<W: AsyncWrite + Unpin>(
        &mut self,
        chunk: &Chunk,
        client: &mut Option<&mut W>,
    ) -> Option<i32> {
        if chunk.stream == OutStream::Stderr {
            let _ = forward(client, Reply::Stderr(chunk.text.to_string())).await;
            return None;
        }
        self.partial.push_str(&chunk.text);
        let mut text = String::new();
        let mut code = None;
        while let Some(end) = self.partial.find('\n') {
            let line: String = self.partial.drain(..=end).collect();
            match classify(&line) {
                LineKind::Output => {
                    let content = line.trim_end_matches(['\r', '\n']);
                    if let Some(echo) = self.echoes.front()
                        && content.ends_with(echo.as_str())
                    {
                        self.echoes.pop_front();
                    } else if self.cmd && content.trim().is_empty() {
                        self.held_blank_lines.push_str(&line);
                    } else {
                        text.push_str(&std::mem::take(&mut self.held_blank_lines));
                        text.push_str(&line);
                    }
                }
                LineKind::Internal => {}
                LineKind::Marker { before, id, code: c } => {
                    // cmd always ends output with a newline before its next prompt, so what
                    // precedes the marker there is the prompt.
                    if !self.cmd {
                        text.push_str(before);
                    }
                    if id == self.id {
                        // Anything after our marker is the shell's next prompt.
                        self.partial.clear();
                        code = Some(c);
                        break;
                    }
                }
            }
        }
        if !text.is_empty() {
            let _ = forward(client, Reply::Stdout(text)).await;
        }
        code
    }
}

/// Sends a reply if the client is still there; a failed send means it went away.
async fn forward<W: AsyncWrite + Unpin>(client: &mut Option<&mut W>, reply: Reply) -> Result<()> {
    if let Some(writer) = client
        && reply.write(*writer).await.is_err()
    {
        *client = None;
    }
    Ok(())
}

fn lagged_notice(n: u64) -> Reply {
    Reply::Stderr(format!("\n[exec: {n} chunks of output were dropped because this client fell behind]\n"))
}

async fn handle_attach<W: AsyncWrite + Unpin>(
    shared: &Shared,
    requests: &mut Requests,
    writer: &mut W,
) -> Result<()> {
    let mut output = shared.output.subscribe();
    let mut finished = shared.finished.clone();
    let mut filter = AttachFilter::default();
    loop {
        let flush_at = filter.flush_deadline();
        tokio::select! {
            chunk = output.recv() => match chunk {
                Ok(chunk) => filter.push(&chunk, writer).await?,
                Err(RecvError::Lagged(n)) => lagged_notice(n).write(writer).await?,
                Err(RecvError::Closed) => break,
            },
            () = sleep_until(flush_at.unwrap_or_else(Instant::now)), if flush_at.is_some() => {
                filter.flush(writer).await?;
            }
            request = requests.recv() => match request {
                Some(Request::Input(text)) => {
                    if shared.stdin.send(text).await.is_err() {
                        break;
                    }
                }
                Some(Request::Interrupt) => if let Err(e) = shared.interrupt().await {
                    Reply::Stderr(format!("exec: {e:#}\n")).write(writer).await?;
                },
                Some(_) => {}
                None => return Ok(()), // detached
            },
            () = until_finished(&mut finished) => {
                while let Some(chunk) = try_recv(&mut output) {
                    filter.push(&chunk, writer).await?;
                }
                filter.flush(writer).await?;
                break;
            }
        }
    }
    Reply::Exit(shared.exit_code().unwrap_or(-1)).write(writer).await
}

/// Shows an attached client the shell's output as it is, minus the lines the daemon injects.
/// An unfinished line (usually a prompt) is shown once it has been idle for a moment.
#[derive(Default)]
struct AttachFilter {
    partial: String,
    partial_since: Option<Instant>,
    /// The start of the current line was already sent.
    sent_partial: bool,
}

impl AttachFilter {
    async fn push<W: AsyncWrite + Unpin>(&mut self, chunk: &Chunk, writer: &mut W) -> Result<()> {
        if chunk.stream == OutStream::Stderr {
            return Reply::Stderr(chunk.text.to_string()).write(writer).await;
        }
        self.partial.push_str(&chunk.text);
        let mut text = String::new();
        while let Some(end) = self.partial.find('\n') {
            let line: String = self.partial.drain(..=end).collect();
            let sent_start = std::mem::take(&mut self.sent_partial);
            match classify(&line) {
                LineKind::Output => text.push_str(&line),
                LineKind::Marker { before, .. } => {
                    text.push_str(before);
                    if !before.is_empty() || sent_start {
                        text.push('\n');
                    }
                }
                LineKind::Internal => {
                    if sent_start {
                        text.push('\n');
                    }
                }
            }
        }
        self.partial_since = if self.partial.is_empty() {
            None
        } else {
            self.partial_since.or_else(|| Some(Instant::now()))
        };
        if text.is_empty() {
            Ok(())
        } else {
            Reply::Stdout(text).write(writer).await
        }
    }

    fn flush_deadline(&self) -> Option<Instant> {
        self.partial_since.map(|t| t + PARTIAL_LINE_DELAY)
    }

    async fn flush<W: AsyncWrite + Unpin>(&mut self, writer: &mut W) -> Result<()> {
        self.partial_since = None;
        // Hold back what looks like an injected line until it is complete and can be dropped.
        if self.partial.is_empty() || self.partial.contains(MARKER_PREFIX) {
            return Ok(());
        }
        self.sent_partial = true;
        Reply::Stdout(std::mem::take(&mut self.partial)).write(writer).await
    }
}

async fn handle_quit<W: AsyncWrite + Unpin>(
    shared: &Shared,
    turn: Turn,
    force: bool,
    writer: &mut W,
) -> Result<()> {
    let mut exit_code = shared.exit_code.clone();
    if force {
        turn.pass();
        let _ = shared.kill.try_send(());
    } else if let Some(_done) = shared.wait_turn(turn).await {
        // Commands queued before the quit have finished; ask the shell to exit.
        let _ = shared.stdin.send("exit\n".into()).await;
        if timeout(QUIT_TIMEOUT, until_exited(&mut exit_code)).await.is_err() {
            let _ = shared.kill.try_send(());
        }
    }
    until_exited(&mut exit_code).await;
    let code = exit_code.borrow().unwrap_or(-1);
    Reply::Exit(code).write(writer).await
}

// `wait_for` returns a lock guard, which mustn't be held across an await (it isn't `Send`),
// so these wrap it to return nothing.

async fn until_exited(exit_code: &mut watch::Receiver<Option<i32>>) {
    let _ = exit_code.wait_for(Option::is_some).await;
}

async fn until_finished(finished: &mut watch::Receiver<bool>) {
    let _ = finished.wait_for(|f| *f).await;
}

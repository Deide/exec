use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use interprocess::local_socket::traits::tokio::{Listener, Stream};
use interprocess::local_socket::{ListenerOptions, tokio::prelude::*};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

#[derive(Parser)]
#[command(name = "exec")]
#[command(about = "A multiplexed persistent shell manager", long_about = None)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start a new persistent shell daemon
    Start {
        /// The executable to run (e.g., pwsh, zsh, cmd, nushell)
        shell: String,
        /// Unique name for this shell instance. This will be the name of the pipe but with a 'exec_shell_' prefix.
        #[arg(short, long)]
        name: String,
        /// Arguments to pass to the shell (e.g., "-NoProfile")
        #[arg(short, long, allow_hyphen_values = true)]
        args: Option<String>,
    },
    /// Run a command in an existing shell daemon
    Run {
        /// The name of the shell instance to use
        #[arg(short, long)]
        name: String,
        /// The command to execute in that shell
        #[arg(last = true, allow_hyphen_values = true)]
        // Treats everything after '--' as the command
        cmd: Vec<String>,
    },
    /// Attach to the stdout of a running shell
    Attach {
        #[arg(short, long)]
        name: String,
    },
    /// Quit an existing shell daemon
    Quit {
        /// The name of the shell instance to quit
        #[arg(short, long)]
        name: String,
    },
}

const SOCKET_PREFIX: &str = "exec_shell_";

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Start { shell, name, args } => run_daemon(&name, shell, args).await,
        Commands::Run { name, cmd } => send_to_socket(&name, cmd.join(" ") + "\n").await,
        Commands::Attach { name } => listen_to_socket(&name).await,
        Commands::Quit { name } => send_to_socket(&name, String::from("exit\n")).await,
    }
}

fn get_socket_name(name: &str) -> Result<interprocess::local_socket::Name<'_>> {
    (String::from(SOCKET_PREFIX) + name)
        .to_ns_name::<interprocess::local_socket::GenericNamespaced>()
        .context("Failed to format socket name")
}

async fn run_daemon(name: &str, shell: String, args: Option<String>) -> Result<()> {
    let socket_name = get_socket_name(&name)?;

    // Create a local socket listener for clients to connect to
    let listener = ListenerOptions::new()
        .name(socket_name)
        .create_tokio()
        .context("Failed to create tokio listener")?;

    let mut command = Command::new(shell);
    if let Some(a) = args {
        command.args(a.split_whitespace());
    }

    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .context("Failed to spawn shell process")?;

    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    // Use an unbounded channel to send commands from the clients to the task that writes to the shell stdin
    // ie. client socket -> stdin channel -> writer task -> shell stdin
    let (stdin_tx, mut stdin_rx) = mpsc::unbounded_channel::<String>();
    // Use a shared vector of unbounded senders to broadcast lines read from the shell stdout to all attached clients
    // .ie shell stdout -> broadcaster task -> Vec of client senders -> each client socket
    let subscribers = Arc::new(Mutex::new(Vec::<mpsc::UnboundedSender<String>>::new()));

    // Task: Writer - Read from stdin channel -> Write to shell stdin
    tokio::spawn(async move {
        while let Some(cmd) = stdin_rx.recv().await {
            if stdin.write_all(cmd.as_bytes()).await.is_err() {
                break;
            }
            let _ = stdin.flush().await;
        }
    });

    // Task: Broadcaster - Read from shell stdout -> Broadcast to all subscribers
    let subs_for_broadcaster = Arc::clone(&subscribers);
    tokio::spawn(async move {
        let mut stdout_reader = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = stdout_reader.next_line().await {
            println!("{}", line); // Still print to daemon console
            let mut subs = subs_for_broadcaster.lock().unwrap();
            // Send line to all active clients; remove those who disconnected
            subs.retain(|s| s.send(line.clone() + "\n").is_ok());
        }
    });

    // Accept client connections and spawn a new task for each
    loop {
        let client_pipe = listener.accept().await?;
        let (client_reader, mut client_writer) = tokio::io::split(client_pipe);
        let client_stdin_tx = stdin_tx.clone();
        let subs_for_client = Arc::clone(&subscribers);

        // Task: client handler - Read first line to determine intent, then either subscribe to stdout or forward commands to stdin
        tokio::spawn(async move {
            // Read the first line from the client to determine their intent
            let mut line_reader = tokio::io::BufReader::new(client_reader).lines();
            if let Ok(Some(first_line)) = line_reader.next_line().await {
                let msg = first_line.trim();
                match msg {
                    // Client wants to attach to stdout and interact with stdin, so add them to the subscribers list
                    "[ATTACH]" => {
                        let (stdout_tx, mut stdout_rx) = mpsc::unbounded_channel();
                        {
                            subs_for_client.lock().unwrap().push(stdout_tx);
                        }

                        loop {
                            tokio::select! {
                                maybe_line = stdout_rx.recv() => {
                                    match maybe_line {
                                        Some(line) => {
                                            if client_writer.write_all(line.as_bytes()).await.is_err() {
                                                break;
                                            }
                                            let _ = client_writer.flush().await;
                                        }
                                        None => break,
                                    }
                                }
                                result = line_reader.next_line() => {
                                    match result {
                                        Ok(Some(additional_line)) => {
                                            let cmd = additional_line.trim();
                                            if !cmd.is_empty() {
                                                let _ = client_stdin_tx.send(cmd.to_string() + "\n");
                                            }
                                        }
                                        Ok(None) | Err(_) => break,
                                    }
                                }
                            }
                        }
                    }
                    // Client wants to exit, so just drop the writer to close the connection
                    "exit" => {
                        // Send an "exit" command to the shell stdin to gracefully shut down the daemon
                        client_stdin_tx.send("exit\n".to_string()).ok();
                        // Close the writer to signal the client handler task to end and clean up resources
                        let _ = client_writer.shutdown().await;
                        // Need to find a way to close the daemon's listener and exit the program after this, but for now it will just keep running until manually killed
                    }
                    // Is a shell expression, so write to shell stdin
                    _ => {
                        if !msg.is_empty() {
                            let _ = client_stdin_tx.send(msg.to_string() + "\n");
                        }
                    }
                }
            }
        });
    }
}

async fn send_to_socket(name: &str, msg: String) -> Result<()> {
    let socket_name = get_socket_name(&name)?;
    let mut stream = interprocess::local_socket::tokio::Stream::connect(socket_name)
        .await
        .context(format!("Could not connect to shell '{}'", name))?;
    stream.write_all(msg.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}

async fn listen_to_socket(name: &str) -> Result<()> {
    let socket_name = get_socket_name(&name)?;

    let local_pipe = interprocess::local_socket::tokio::Stream::connect(socket_name)
        .await
        .context(format!("Could not connect to shell '{}'", name))?;

    // Split the socket into Read and Write halves
    let (mut pipe_reader, mut pipe_writer) = tokio::io::split(local_pipe);

    // Tell the daemon we want to attach to stdout by sending the "[ATTACH]" message.
    // The daemon will respond by keeping this connection open and sending us all stdout lines,
    // and we shutdown our write half so the daemon knows we're done sending commands.
    pipe_writer.write_all(b"[ATTACH]\n").await?;
    pipe_writer.flush().await?;

    println!("--- Attached to {} (Ctrl+C to exit) ---", name);

    // Task: Read from Local Pipe -> Print to local Screen
    let socket_to_screen = tokio::spawn(async move {
        let mut buf = [0u8; 4096];
        loop {
            match pipe_reader.read(&mut buf).await {
                Ok(0) => break, // Socket closed
                Ok(n) => {
                    let _ = tokio::io::stdout().write_all(&buf[..n]).await;
                    let _ = tokio::io::stdout().flush().await;
                }
                Err(_) => break,
            }
        }
    });

    // Task: Read from Keyboard -> Send to Local Pipe
    let keyboard_to_socket = tokio::spawn(async move {
        let mut input = tokio::io::BufReader::new(tokio::io::stdin()).lines();
        while let Ok(Some(line)) = input.next_line().await {
            // Send the line to the daemon
            // Needs a newline for the daemon's 'line_reader'
            if pipe_writer
                .write_all((line + "\n").as_bytes())
                .await
                .is_err()
            {
                break;
            }
        }
    });

    // Wait for either task to finish
    tokio::select! {
        _ = socket_to_screen => {},
        _ = keyboard_to_socket => {},
    };

    Ok(())
}

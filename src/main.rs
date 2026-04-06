use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use interprocess::local_socket::{ListenerOptions, Stream, prelude::*};
use std::io::{Read, Write};
use std::process::{Command, Stdio};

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
    /// Quit an existing shell daemon
    Quit {
        /// The name of the shell instance to quit
        #[arg(short, long)]
        name: String,
    },
}

const SOCKET_PREFIX: &str = "exec_shell_";

fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Start { shell, name, args } => {
            let socket_name = get_socket_name(&name)?;
            run_daemon(socket_name, &shell, args)
        }
        Commands::Run { name, cmd } => {
            let socket_name = get_socket_name(&name)?;
            let mut stream = Stream::connect(socket_name)
                .context(format!("Shell '{}' is not running.", name))?;

            stream.write_all(cmd.join(" ").as_bytes())?;
            stream.write_all(b"\n")?;
            stream.flush()?;
            Ok(())
        }
        Commands::Quit { name } => {
            let socket_name = get_socket_name(&name)?;
            let mut stream = Stream::connect(socket_name)
                .context(format!("Shell '{}' is not running.", name))?;

            stream.write_all(b"exit\n")?;
            stream.flush()?;
            Ok(())
        }
    }
}

fn get_socket_name(name: &str) -> Result<interprocess::local_socket::Name<'_>> {
    (String::from(SOCKET_PREFIX) + name)
        .to_ns_name::<interprocess::local_socket::GenericNamespaced>()
        .context("Failed to format socket name")
}

fn run_daemon(
    name: interprocess::local_socket::Name<'_>,
    shell: &str,
    args: Option<String>,
) -> Result<()> {
    // Build the Command
    let mut command = Command::new(shell);

    if let Some(a) = args {
        command.args(a.split_whitespace());
    }

    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .context("Failed to spawn shell")?;

    let mut shell_stdin = child.stdin.take().unwrap();

    let listener = ListenerOptions::new()
        .name(name)
        .create_sync()
        .context("Failed to create socket listener")?;

    println!("Daemon listening. Send commands from another terminal.");

    // The listener.incoming() iterator provides the connections
    for conn in listener.incoming() {
        match conn {
            Ok(mut stream) => {
                let mut buf = String::new();
                // Read until the client closes the connection
                if let Ok(_) = stream.read_to_string(&mut buf) {
                    let cmd = buf.trim();

                    // Specifically watch for exit or quit commands to shut it down
                    // Maybe there's a better way of doing this?
                    if cmd == "exit" || cmd == "quit" {
                        println!("Shutdown command received. Exiting...");
                        return Ok(()); // This breaks the loop and ends the program
                    }

                    if !cmd.is_empty() {
                        let _ = shell_stdin.write_all(cmd.as_bytes());
                        let _ = shell_stdin.write_all(b"\n");
                        let _ = shell_stdin.flush();
                    }
                }
            }
            Err(e) => eprintln!("Connection error: {}", e),
        }
    }
    Ok(())
}

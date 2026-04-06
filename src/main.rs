use anyhow::{Context, Result};
use interprocess::local_socket::{ListenerOptions, Stream, prelude::*};
use std::io::{Read, Write};
use std::process::{Command, Stdio};

const SOCKET_NAME: &str = "exec_shell";

fn main() -> Result<()> {
    let name = SOCKET_NAME
        .to_ns_name::<interprocess::local_socket::GenericNamespaced>()
        .context("Failed to format socket name")?;

    match Stream::connect(name.clone()) {
        Ok(mut client_stream) => {
            let args: Vec<String> = std::env::args().skip(1).collect();
            if !args.is_empty() {
                let msg = args.join(" ");
                client_stream.write_all(msg.as_bytes())?;
                client_stream.write_all(b"\n")?;
                client_stream.flush()?;
            }
            Ok(())
        }

        Err(_) => {
            println!("No daemon found. Starting persistent shell...");
            let args: Vec<String> = std::env::args().skip(1).collect();
            run_daemon(name, args[0].as_str(), args[1..].to_vec())
        }
    }
}

fn run_daemon(
    name: interprocess::local_socket::Name<'_>,
    shell: &str,
    args: Vec<String>,
) -> Result<()> {
    // Spawn the shell
    let mut child = Command::new(shell)
        .args(args)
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

                    // --- NEW SHUTDOWN LOGIC ---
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

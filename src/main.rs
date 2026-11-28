mod client;
mod daemon;
mod platform;
mod protocol;
mod shell;

use anyhow::Result;
use clap::{Parser, Subcommand};
use protocol::Request;
use shell::ShellKind;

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
    /// Start a new persistent shell daemon (runs in the foreground)
    Start {
        /// The executable to run (e.g., pwsh, powershell, cmd, bash)
        shell: String,
        /// Unique name for this shell instance. This will be the name of the pipe but with a 'exec_shell_' prefix.
        #[arg(short, long)]
        name: String,
        /// How to tell when a command has finished; inferred from the shell's name if omitted
        #[arg(short, long, value_enum)]
        kind: Option<ShellKind>,
        /// Arguments to pass to the shell, after '--' (e.g. `-- -NoLogo -NoProfile`)
        #[arg(last = true, allow_hyphen_values = true)]
        shell_args: Vec<String>,
    },
    /// Run a command in an existing shell daemon, print its output and exit with its status
    Run {
        /// The name of the shell instance to use
        #[arg(short, long)]
        name: String,
        /// Queue the command and return straight away, without waiting for its output
        #[arg(long)]
        no_wait: bool,
        /// The command, after '--'. A single argument is sent as-is; several are quoted for the
        /// shell where needed. Without one, the command is read from stdin.
        #[arg(last = true, allow_hyphen_values = true)]
        cmd: Vec<String>,
    },
    /// Attach to a running shell: show its output and send it the lines you type
    Attach {
        /// The name of the shell instance to attach to
        #[arg(short, long)]
        name: String,
    },
    /// Interrupt (Ctrl+C) the command a shell is running
    Interrupt {
        /// The name of the shell instance to interrupt
        #[arg(short, long)]
        name: String,
    },
    /// Quit an existing shell daemon once the commands queued before it have finished
    Quit {
        /// The name of the shell instance to quit
        #[arg(short, long)]
        name: String,
        /// Kill the shell immediately instead of asking it to exit
        #[arg(short, long)]
        force: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Start { shell, name, kind, shell_args } => {
            let kind = kind.unwrap_or_else(|| ShellKind::infer(&shell));
            daemon::run(&name, &shell, &shell_args, kind).await
        }
        Commands::Run { name, no_wait, cmd } => {
            let code = client::run(&name, cmd, !no_wait).await?;
            std::process::exit(code)
        }
        Commands::Attach { name } => client::attach(&name).await,
        Commands::Interrupt { name } => {
            client::request(&name, Request::Interrupt).await?;
            Ok(())
        }
        Commands::Quit { name, force } => {
            let code = client::request(&name, Request::Quit { force }).await?;
            eprintln!("Shell '{name}' exited with code {code}");
            Ok(())
        }
    }
}

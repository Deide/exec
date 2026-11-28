//! OS-specific pieces: Ctrl+C notifications, the shared console, and interrupting the shell.

use anyhow::Result;

/// A stream of Ctrl+C (SIGINT) notifications. While one exists, Ctrl+C no longer terminates the
/// process.
pub struct CtrlC {
    #[cfg(windows)]
    inner: tokio::signal::windows::CtrlC,
    #[cfg(unix)]
    inner: tokio::signal::unix::Signal,
}

impl CtrlC {
    pub fn new() -> Result<Self> {
        #[cfg(windows)]
        let inner = tokio::signal::windows::ctrl_c()?;
        #[cfg(unix)]
        let inner = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        Ok(Self { inner })
    }

    pub async fn recv(&mut self) {
        self.inner.recv().await;
    }
}

pub use imp::{interrupt, prepare_console};

#[cfg(windows)]
mod imp {
    use anyhow::{Context, Result};
    use windows_sys::Win32::System::Console::{
        CTRL_C_EVENT, GenerateConsoleCtrlEvent, GetConsoleCP, GetConsoleOutputCP, SetConsoleCP,
        SetConsoleCtrlHandler, SetConsoleOutputCP,
    };

    const CP_UTF8: u32 = 65001;

    /// Restores the console's original code pages when dropped.
    pub struct ConsoleState {
        input_cp: u32,
        output_cp: u32,
    }

    /// Prepares the console the shell will share with the daemon. Call before spawning it.
    ///
    /// - Switches the console to UTF-8. Windows PowerShell and cmd encode their redirected
    ///   output (and decode redirected input) with the console code page, which is otherwise an
    ///   OEM one such as 850, where '£' is not valid UTF-8.
    /// - Re-enables Ctrl+C processing, which children inherit and whoever started the daemon
    ///   may have disabled, so `interrupt` can reach the shell.
    ///
    /// Returns `None` when there is no console.
    pub fn prepare_console() -> Option<ConsoleState> {
        // SAFETY: plain Win32 calls with no pointer arguments.
        unsafe {
            SetConsoleCtrlHandler(None, 0);
            let input_cp = GetConsoleCP();
            let output_cp = GetConsoleOutputCP();
            if input_cp == 0 || output_cp == 0 {
                return None;
            }
            SetConsoleCP(CP_UTF8);
            SetConsoleOutputCP(CP_UTF8);
            Some(ConsoleState { input_cp, output_cp })
        }
    }

    impl Drop for ConsoleState {
        fn drop(&mut self) {
            // SAFETY: plain Win32 calls with no pointer arguments.
            unsafe {
                SetConsoleCP(self.input_cp);
                SetConsoleOutputCP(self.output_cp);
            }
        }
    }

    /// Sends Ctrl+C to the running command, as if it were pressed in the shell's console.
    ///
    /// Windows can only deliver Ctrl+C to every process attached to a console, so this reaches
    /// the daemon too; the daemon ignores Ctrl+C it has just sent itself.
    pub async fn interrupt(_shell_pid: Option<u32>) -> Result<()> {
        // SAFETY: plain Win32 call with no pointer arguments.
        if unsafe { GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0) } == 0 {
            return Err(std::io::Error::last_os_error())
                .context("Failed to send Ctrl+C to the shell's console");
        }
        Ok(())
    }
}

#[cfg(unix)]
mod imp {
    use anyhow::{Context, Result, bail};

    pub struct ConsoleState;

    pub fn prepare_console() -> Option<ConsoleState> {
        None
    }

    /// Sends SIGINT to the shell's child processes (the running command). Signalling the shell
    /// itself would make a non-interactive shell exit.
    pub async fn interrupt(shell_pid: Option<u32>) -> Result<()> {
        let pid = shell_pid.context("The shell's process id is unknown")?;
        let status = tokio::process::Command::new("pkill")
            .args(["-INT", "-P", &pid.to_string()])
            .status()
            .await
            .context("Failed to run pkill")?;
        // pkill exits with 1 when nothing matched, i.e. no command was running.
        if status.code().is_some_and(|c| c > 1) {
            bail!("pkill failed ({status})");
        }
        Ok(())
    }
}

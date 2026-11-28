//! Shell-specific behaviour: wrapping commands so the daemon can tell when they finish and with
//! what status, quoting arguments, and decoding and classifying the shell's output.

use clap::ValueEnum;
use std::path::Path;

/// Every line the daemon injects contains this, so those lines can be hidden from clients.
pub const MARKER_PREFIX: &str = "__EXEC_";
/// A completion marker line is `__EXEC_<id>_DONE__:<exit code>`.
const MARKER_SUFFIX: &str = "_DONE__:";

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum ShellKind {
    /// Windows PowerShell (powershell.exe) or PowerShell 7 (pwsh)
    Powershell,
    /// cmd.exe
    Cmd,
    /// sh, bash, zsh, dash, ksh
    Posix,
    /// Anything else: commands can only be sent with `run --no-wait`
    Other,
}

impl ShellKind {
    pub fn infer(shell: &str) -> Self {
        let stem = Path::new(shell)
            .file_stem()
            .map(|s| s.to_string_lossy().to_ascii_lowercase())
            .unwrap_or_default();
        match stem.as_str() {
            "powershell" | "pwsh" => Self::Powershell,
            "cmd" => Self::Cmd,
            "sh" | "bash" | "zsh" | "dash" | "ksh" | "mksh" | "ash" => Self::Posix,
            _ => Self::Other,
        }
    }

    /// Whether `wrap` makes the shell print a completion marker after the command.
    pub fn reports_completion(self) -> bool {
        self != Self::Other
    }

    /// Turns the `run` arguments into one command line. A single argument is used verbatim (so
    /// `exec run -- 'Get-Item x | Select Name'` works); with several, the ones containing
    /// whitespace or quotes are quoted, so `exec run -- cd "C:\Program Files"` keeps its path.
    pub fn build_command(self, args: &[String]) -> String {
        match args {
            [single] => single.clone(),
            _ => args.iter().map(|a| self.quote(a)).collect::<Vec<_>>().join(" "),
        }
    }

    fn quote(self, arg: &str) -> String {
        let is_quote = |c: char| matches!(c, '\'' | '"' | '‘' | '’' | '“' | '”');
        if !arg.is_empty() && !arg.chars().any(|c| c.is_whitespace() || is_quote(c)) {
            return arg.to_string();
        }
        match self {
            Self::Powershell => {
                // Single-quoted string; PowerShell treats the curly variants as quotes too.
                let mut s = String::from("'");
                for c in arg.chars() {
                    if matches!(c, '\'' | '‘' | '’' | '‚' | '‛') {
                        s.push(c);
                    }
                    s.push(c);
                }
                s.push('\'');
                s
            }
            Self::Cmd => format!("\"{}\"", arg.replace('"', "\"\"")),
            Self::Posix | Self::Other => format!("'{}'", arg.replace('\'', r"'\''")),
        }
    }

    /// The text to write to the shell's stdin to run `command`. For shells that report
    /// completion, it ends by printing the marker for `id` with the command's exit status.
    pub fn wrap(self, command: &str, id: u64) -> String {
        let command = command.trim_end_matches(['\r', '\n']);
        match self {
            // The command travels as base64 and is dot-sourced, so it runs in the shell's own
            // scope, may span several lines (no blank-line terminator needed) and can't be
            // mangled by stdin decoding. The whole thing is one line, so it is complete as soon
            // as it is read in both interactive and `-Command -` modes.
            //
            // `$?` is captured inside the script, straight after the command's last statement:
            // after dot-sourcing a script block it is always true. The exit code is 0 if that
            // statement succeeded, else the native exit code if there is one, else 1.
            Self::Powershell => format!(
                "$__exec_ok = $false; try {{ $global:LASTEXITCODE = 0; \
                 . ([scriptblock]::Create([Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('{b64}')))) }} \
                 catch {{ [Console]::Error.WriteLine(($_ | Out-String).TrimEnd()) }} \
                 finally {{ Write-Output ('{MARKER_PREFIX}{id}' + '{MARKER_SUFFIX}' + \
                 $(if ($__exec_ok) {{ 0 }} elseif ($global:LASTEXITCODE) {{ $global:LASTEXITCODE }} else {{ 1 }})) }}\n",
                b64 = base64(format!("{command}\n$__exec_ok = $?").as_bytes()),
            ),
            // The caret keeps the marker itself out of cmd's echo of the line.
            Self::Cmd => format!(
                "{command}\n@echo {MARKER_PREFIX}{id}^{MARKER_SUFFIX}%errorlevel%\n"
            ),
            Self::Posix => format!(
                "{command}\n__exec_rc=$?; printf '%s%s%s\\n' '{MARKER_PREFIX}{id}' '{MARKER_SUFFIX}' \"$__exec_rc\"\n"
            ),
            Self::Other => format!("{command}\n"),
        }
    }
}

/// What a line of shell output is, as far as clients are concerned.
#[derive(Debug, PartialEq, Eq)]
pub enum LineKind<'a> {
    /// Ordinary output.
    Output,
    /// A completion marker. `before` is output that preceded it on the same line (a command
    /// whose output didn't end with a newline).
    Marker { before: &'a str, id: u64, code: i32 },
    /// Something the daemon injected, such as the shell echoing a wrapped command.
    Internal,
}

pub fn classify(line: &str) -> LineKind<'_> {
    let line = line.trim_end_matches(['\r', '\n']);
    let mut from = 0;
    while let Some(offset) = line[from..].find(MARKER_PREFIX) {
        let start = from + offset;
        if let Some((id, code)) = parse_marker(&line[start + MARKER_PREFIX.len()..]) {
            return LineKind::Marker { before: &line[..start], id, code };
        }
        from = start + MARKER_PREFIX.len();
    }
    if line.contains(MARKER_PREFIX) {
        LineKind::Internal
    } else {
        LineKind::Output
    }
}

/// Parses `<id>_DONE__:<code>` running to the end of the line. Echoes of the wrapper text never
/// match, because there the code is an expression (`$?`, `%errorlevel%`), not a number.
fn parse_marker(rest: &str) -> Option<(u64, i32)> {
    let digits = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
    let id = rest[..digits].parse().ok()?;
    let code = rest[digits..].strip_prefix(MARKER_SUFFIX)?.trim_end();
    Some((id, code.parse().ok()?))
}

/// Decodes a byte stream as UTF-8 chunk by chunk, carrying a character split across chunks
/// over to the next one and replacing invalid bytes rather than failing.
#[derive(Default)]
pub struct Utf8Decoder {
    pending: Vec<u8>,
}

impl Utf8Decoder {
    pub fn decode(&mut self, input: &[u8]) -> String {
        let mut buf = std::mem::take(&mut self.pending);
        buf.extend_from_slice(input);
        let mut out = String::with_capacity(buf.len());
        let mut rest = buf.as_slice();
        loop {
            match std::str::from_utf8(rest) {
                Ok(valid) => {
                    out.push_str(valid);
                    rest = &[];
                    break;
                }
                Err(e) => {
                    let (valid, after) = rest.split_at(e.valid_up_to());
                    out.push_str(std::str::from_utf8(valid).unwrap_or_default());
                    match e.error_len() {
                        Some(bad) => {
                            out.push(char::REPLACEMENT_CHARACTER);
                            rest = &after[bad..];
                        }
                        // An incomplete character at the end: wait for the rest of it.
                        None => {
                            rest = after;
                            break;
                        }
                    }
                }
            }
        }
        self.pending = rest.to_vec();
        out
    }

    /// Flushes whatever is left at end of stream.
    pub fn finish(&mut self) -> String {
        let rest = std::mem::take(&mut self.pending);
        String::from_utf8_lossy(&rest).into_owned()
    }
}

fn base64(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_matches_reference() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64("£5".as_bytes()), "wqM1");
    }

    #[test]
    fn decoder_handles_split_and_invalid_bytes() {
        let mut d = Utf8Decoder::default();
        let pound = "£".as_bytes();
        assert_eq!(d.decode(&pound[..1]), "");
        assert_eq!(d.decode(&pound[1..]), "£");
        // 0x9C is '£' in code page 850: not valid UTF-8, but must not stop decoding.
        assert_eq!(d.decode(b"a\x9Cb\n"), "a\u{FFFD}b\n");
        assert_eq!(d.decode(&pound[..1]), "");
        assert_eq!(d.finish(), "\u{FFFD}");
    }

    #[test]
    fn classifies_markers_and_echoes() {
        assert_eq!(
            classify("__EXEC_7_DONE__:0\r\n"),
            LineKind::Marker { before: "", id: 7, code: 0 }
        );
        assert_eq!(
            classify("no newline__EXEC_7_DONE__:-1\n"),
            LineKind::Marker { before: "no newline", id: 7, code: -1 }
        );
        let echo = ShellKind::Powershell.wrap("Get-Date", 7);
        assert_eq!(classify(&format!("PS C:\\> {echo}")), LineKind::Internal);
        assert_eq!(classify("C:\\>echo __EXEC_7^_DONE__:%errorlevel%"), LineKind::Internal);
        assert_eq!(classify("C:\\>echo __EXEC_7_DONE__:%errorlevel%"), LineKind::Internal);
        assert_eq!(classify("hello\n"), LineKind::Output);
    }

    #[test]
    fn builds_commands() {
        let args = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let ps = ShellKind::Powershell;
        assert_eq!(ps.build_command(&args(&["Get-Item x | Select Name"])), "Get-Item x | Select Name");
        assert_eq!(
            ps.build_command(&args(&["Set-Location", r"C:\Program Files"])),
            r"Set-Location 'C:\Program Files'"
        );
        assert_eq!(ps.build_command(&args(&["Write-Output", "it's", ""])), "Write-Output 'it''s' ''");
        assert_eq!(
            ShellKind::Posix.build_command(&args(&["echo", "it's here"])),
            r"echo 'it'\''s here'"
        );
        assert_eq!(
            ShellKind::Cmd.build_command(&args(&["cd", r"C:\Program Files"])),
            r#"cd "C:\Program Files""#
        );
    }

    #[test]
    fn infers_kind_from_path() {
        assert_eq!(ShellKind::infer(r"C:\Program Files\PowerShell\7\pwsh.exe"), ShellKind::Powershell);
        assert_eq!(ShellKind::infer("powershell"), ShellKind::Powershell);
        assert_eq!(ShellKind::infer("CMD.EXE"), ShellKind::Cmd);
        assert_eq!(ShellKind::infer("/bin/bash"), ShellKind::Posix);
        assert_eq!(ShellKind::infer("nu"), ShellKind::Other);
    }
}

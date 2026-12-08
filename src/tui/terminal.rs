//! Safe terminal lifecycle (raw mode, alternate screen, bracketed paste, panic restore)
//! and zero-dependency OSC 52 + local OS clipboard integration.

use std::io::{self, Stdout, Write as _};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};

use base64::Engine as _;
use crossterm::cursor::Show;
use crossterm::event::{DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture};
use crossterm::execute;
use crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use tokio::io::AsyncWriteExt as _;

static TERMINAL_ACTIVE: AtomicBool = AtomicBool::new(false);
static PANIC_HOOK_INSTALLED: AtomicBool = AtomicBool::new(false);

/// Build an OSC 52 escape sequence that copies `text` into the terminal's system clipboard.
///
/// When `in_tmux` is true, wraps the sequence in a tmux DCS passthrough envelope so it
/// reaches the outer terminal emulator (Ghostty, Kitty, iTerm2, WezTerm, Alacritty).
pub fn osc52_sequence(text: &str, in_tmux: bool) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(text.as_bytes());
    if in_tmux {
        format!("\x1bPtmux;\x1b\x1b]52;c;{encoded}\x07\x1b\\")
    } else {
        format!("\x1b]52;c;{encoded}\x07")
    }
}

/// Emit an OSC 52 clipboard sequence directly to stdout.
pub fn write_osc52(text: &str) -> io::Result<()> {
    let in_tmux = std::env::var_os("TMUX").is_some();
    let seq = osc52_sequence(text, in_tmux);
    let mut out = io::stdout();
    out.write_all(seq.as_bytes())?;
    out.flush()
}

/// Copy `text` via OSC 52 (works over SSH/tmux) and best-effort local OS clipboard command.
pub async fn copy_to_clipboard(text: &str) -> Result<(), String> {
    let osc_ok = write_osc52(text).is_ok();
    let os_ok = copy_via_os_tool(text).await;
    if osc_ok || os_ok {
        Ok(())
    } else {
        Err("could not write OSC 52 or run local clipboard utility".into())
    }
}

async fn copy_via_os_tool(text: &str) -> bool {
    let candidates: &[(&str, &[&str])] = if cfg!(target_os = "macos") {
        &[("pbcopy", &[])]
    } else {
        &[
            ("wl-copy", &[]),
            ("xclip", &["-selection", "clipboard"]),
            ("xsel", &["--clipboard", "--input"]),
        ]
    };

    for (cmd, args) in candidates {
        let Ok(mut child) = tokio::process::Command::new(cmd)
            .args(*args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        else {
            continue;
        };
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(text.as_bytes()).await;
            drop(stdin);
        }
        if child.wait().await.is_ok_and(|s| s.success()) {
            return true;
        }
    }
    false
}

/// Idempotent terminal teardown safe to call from `Drop` and panic hooks.
pub fn restore_terminal_now() {
    if !TERMINAL_ACTIVE.swap(false, Ordering::SeqCst) {
        return;
    }
    let _ = disable_raw_mode();
    let mut out = io::stdout();
    let _ = execute!(
        out,
        DisableMouseCapture,
        DisableBracketedPaste,
        LeaveAlternateScreen,
        Show
    );
    let _ = out.flush();
}

/// RAII terminal guard owning the active Ratatui terminal and guaranteeing clean restore.
pub struct TerminalGuard {
    terminal: Terminal<CrosstermBackend<Stdout>>,
}

impl TerminalGuard {
    /// Enter raw mode + alternate screen + bracketed paste and install a chained panic hook.
    pub fn enter() -> anyhow::Result<Self> {
        install_panic_hook();
        enable_raw_mode()?;
        TERMINAL_ACTIVE.store(true, Ordering::SeqCst);

        let mut stdout = io::stdout();
        if let Err(e) = execute!(stdout, EnterAlternateScreen, EnableBracketedPaste, EnableMouseCapture) {
            restore_terminal_now();
            return Err(e.into());
        }

        let backend = CrosstermBackend::new(stdout);
        let mut terminal = match Terminal::new(backend) {
            Ok(t) => t,
            Err(e) => {
                restore_terminal_now();
                return Err(e.into());
            }
        };
        if let Err(e) = terminal.clear() {
            restore_terminal_now();
            return Err(e.into());
        }

        Ok(Self { terminal })
    }

    pub const fn terminal_mut(&mut self) -> &mut Terminal<CrosstermBackend<Stdout>> {
        &mut self.terminal
    }

    #[expect(clippy::unused_self, reason = "explicit guard teardown")]
    pub fn restore(&mut self) {
        restore_terminal_now();
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        restore_terminal_now();
    }
}

fn install_panic_hook() {
    if PANIC_HOOK_INSTALLED.swap(true, Ordering::SeqCst) {
        return;
    }
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        restore_terminal_now();
        prev(info);
    }));
}

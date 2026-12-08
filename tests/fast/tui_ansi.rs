//! Pillar 4D — Real ANSI Escape Sequence + `vt100` Terminal Emulator Verification & OSC 52.

use std::num::NonZeroU16;

use crossterm::cursor::{Hide, Show};
use crossterm::event::{DisableBracketedPaste, EnableBracketedPaste};
use crossterm::execute;
use crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen};
use ratatui::Terminal;
use ratatui::backend::{Backend as _, CrosstermBackend, TestBackend};

use farm::tui::terminal::osc52_sequence;
use farm::tui::views::render;

use crate::common::BASE_TS;
use crate::tui_state::sample_tui_state;

#[test]
fn crossterm_backend_ansi_renders_cleanly_in_vt100_emulator() {
    let state = sample_tui_state(true);
    let width = 100u16;
    let height = 30u16;

    // Render frame into a TestBackend buffer, then stream every cell through real
    // CrosstermBackend<Vec<u8>> (avoiding /dev/tty DSR cursor-position queries in headless CI).
    let mut mem_term = Terminal::new(TestBackend::new(width, height)).unwrap();
    mem_term.draw(|f| render(f, &state, BASE_TS)).unwrap();
    let buf = mem_term.backend().buffer().clone();

    let mut raw_bytes: Vec<u8> = Vec::new();
    execute!(&mut raw_bytes, EnterAlternateScreen, EnableBracketedPaste, Hide).unwrap();
    {
        let mut backend = CrosstermBackend::new(&mut raw_bytes);
        let cells = buf.content().iter().enumerate().map(|(idx, cell)| {
            let x = (idx as u16) % width;
            let y = (idx as u16) / width;
            (x, y, cell)
        });
        backend.draw(cells).unwrap();
        backend.flush().unwrap();
    }
    execute!(&mut raw_bytes, DisableBracketedPaste, LeaveAlternateScreen, Show).unwrap();

    // Verify exact ANSI alt-screen & cursor restore sequences are emitted.
    let raw_str = String::from_utf8_lossy(&raw_bytes);
    assert!(raw_str.contains("\x1b[?1049h"), "missing EnterAlternateScreen");
    assert!(raw_str.contains("\x1b[?1049l"), "missing LeaveAlternateScreen");
    assert!(raw_str.contains("\x1b[?25h"), "missing cursor Show restore");
    assert!(raw_str.contains("\x1b[?2004h"), "missing EnableBracketedPaste");
    assert!(raw_str.contains("\x1b[?2004l"), "missing DisableBracketedPaste");

    // Feed everything BEFORE LeaveAlternateScreen into vt100::Parser and verify real rendered screen text.
    let leave_pos = raw_bytes
        .windows(8)
        .rposition(|w| w == b"\x1b[?1049l")
        .expect("LeaveAlternateScreen byte sequence");
    let mut parser = vt100::Parser::new(NonZeroU16::new(height).unwrap(), NonZeroU16::new(width).unwrap(), 0);
    parser.process(&raw_bytes[..leave_pos]);
    let screen = parser.screen().contents();
    assert!(screen.contains("farm"), "vt100 screen missing app header:\n{screen}");
    assert!(
        screen.contains("Overview"),
        "vt100 screen missing Overview tab:\n{screen}"
    );
    assert!(
        screen.contains("Devices"),
        "vt100 screen missing Devices tab:\n{screen}"
    );
    assert!(
        screen.contains("LIVE"),
        "vt100 screen missing LIVE indicator:\n{screen}"
    );
    assert!(
        screen.contains("Alice Example"),
        "vt100 screen missing principal:\n{screen}"
    );
}

#[test]
fn osc52_plain_and_tmux_passthrough_sequences() {
    let plain = osc52_sequence("adb connect farm.example.com:15001", false);
    assert!(plain.starts_with("\x1b]52;c;"));
    assert!(plain.ends_with('\x07'));
    assert!(plain.contains("YWRiIGNvbm5lY3QgZmFybS5leGFtcGxlLmNvbToxNTAwMQ=="));

    let tmux = osc52_sequence("hello", true);
    assert_eq!(tmux, "\x1bPtmux;\x1b\x1b]52;c;aGVsbG8=\x07\x1b\\");
}

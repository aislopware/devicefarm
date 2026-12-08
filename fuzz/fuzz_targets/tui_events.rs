#![no_main]
//! Structured TUI fuzz target: arbitrary keystrokes, pastes, ticks, and terminal resizes
//! driven through the pure Elm `update` reducer and `ratatui::backend::TestBackend` renderer.

use std::collections::BTreeMap;

use arbitrary::Arbitrary;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use farm::proto::{
    Access, AgentStatus, DeviceCapabilities, DeviceInfo, DeviceKind, DeviceState, DeviceView, DriverKind, LeaseView,
    Platform, StatusView,
};
use farm::tui::state::{AppState, HubChoice, Msg, Tab};
use farm::tui::theme::ThemeMode;
use farm::tui::update::update;
use farm::tui::views::render;
use libfuzzer_sys::fuzz_target;
use ratatui::Terminal;
use ratatui::backend::TestBackend;

const FIXED_NOW: i64 = 1_750_000_000;

#[derive(Debug, Arbitrary)]
enum FuzzKey {
    Char(char),
    Enter,
    Esc,
    Tab,
    BackTab,
    Backspace,
    Delete,
    Up,
    Down,
    Left,
    Right,
    Home,
    End,
    PageUp,
    PageDown,
}

impl FuzzKey {
    fn into_event(self, ctrl: bool, shift: bool, alt: bool) -> KeyEvent {
        let code = match self {
            Self::Char(c) => KeyCode::Char(c),
            Self::Enter => KeyCode::Enter,
            Self::Esc => KeyCode::Esc,
            Self::Tab => KeyCode::Tab,
            Self::BackTab => KeyCode::BackTab,
            Self::Backspace => KeyCode::Backspace,
            Self::Delete => KeyCode::Delete,
            Self::Up => KeyCode::Up,
            Self::Down => KeyCode::Down,
            Self::Left => KeyCode::Left,
            Self::Right => KeyCode::Right,
            Self::Home => KeyCode::Home,
            Self::End => KeyCode::End,
            Self::PageUp => KeyCode::PageUp,
            Self::PageDown => KeyCode::PageDown,
        };
        let mut mods = KeyModifiers::NONE;
        if ctrl {
            mods |= KeyModifiers::CONTROL;
        }
        if shift {
            mods |= KeyModifiers::SHIFT;
        }
        if alt {
            mods |= KeyModifiers::ALT;
        }
        KeyEvent::new(code, mods)
    }
}

#[derive(Debug, Arbitrary)]
enum FuzzAction {
    Key {
        key: FuzzKey,
        ctrl: bool,
        shift: bool,
        alt: bool,
    },
    Paste(String),
    Resize(u8, u8),
    Tick,
    SseLagged(u16),
}

#[derive(Debug, Arbitrary)]
struct TuiFuzzInput {
    tab_idx: u8,
    theme_idx: u8,
    init_w: u8,
    init_h: u8,
    actions: Vec<FuzzAction>,
}

fn sample_state(tab: Tab, theme: ThemeMode) -> AppState {
    let mut state = AppState::new("http://127.0.0.1:8780".into(), tab, None, 5, theme)
        .with_hub_name("office")
        .with_hub_profiles(vec![
            HubChoice {
                name: "local".into(),
                url: "embedded local daemon".into(),
                auth: "local".into(),
                is_local: true,
                active: false,
            },
            HubChoice {
                name: "office".into(),
                url: "https://office.example.ts.net".into(),
                auth: "tailscale".into(),
                is_local: false,
                active: true,
            },
        ]);
    state.data.status = Some(StatusView {
        version: "0.1.0".into(),
        agents: vec![AgentStatus {
            id: "local".into(),
            hostname: "host.local".into(),
            version: Some("0.1.0".into()),
            agent_device_version: Some("0.14.0".into()),
            capabilities: DeviceCapabilities {
                adb: true,
                agent_device: true,
                stream: true,
                mjpeg: true,
                screenshot: true,
            },
            drained: false,
            drain_note: None,
        }],
        queue: 0,
        victorialogs: None,
    });
    state.data.devices = vec![
        DeviceView {
            info: DeviceInfo {
                id: "android-emu-pixel9".into(),
                platform: Platform::Android,
                kind: DeviceKind::Virtual,
                driver: Some(DriverKind::AndroidEmulator),
                serial: "emulator-5586".into(),
                model: "Pixel 9".into(),
                name: "Pixel 9 API 35".into(),
                os_version: "15".into(),
                class: Some("phone".into()),
                state: DeviceState::Ready,
                detail: None,
                tags: vec!["emulator".into()],
                capabilities: DeviceCapabilities {
                    adb: true,
                    agent_device: true,
                    stream: true,
                    mjpeg: true,
                    screenshot: true,
                },
                props: BTreeMap::from([("battery".into(), "100".into())]),
            },
            agent: "local".into(),
            online: true,
            disabled: false,
            adb_port: Some(15001),
            leased_by: Some("alice@example.com".into()),
            lease_id: Some("lease-demo-1".into()),
            lease_expires_at: Some(FIXED_NOW + 1800),
            lease_created_at: Some(FIXED_NOW - 600),
            lease_purpose: Some("e2e".into()),
            agent_device_version: Some("0.11.0".into()),
        },
        DeviceView {
            info: DeviceInfo {
                id: "ios-sim-1111".into(),
                platform: Platform::Ios,
                kind: DeviceKind::Virtual,
                driver: Some(DriverKind::IosSimulator),
                serial: "11111111-2222-3333-4444-555555555555".into(),
                model: "iPhone 16 Pro".into(),
                name: "iPhone 16 Pro".into(),
                os_version: "18.5".into(),
                class: Some("phone".into()),
                state: DeviceState::Stopped,
                detail: None,
                tags: vec!["simulator".into(), "slim".into()],
                capabilities: DeviceCapabilities {
                    adb: false,
                    agent_device: true,
                    stream: true,
                    mjpeg: true,
                    screenshot: true,
                },
                props: BTreeMap::new(),
            },
            agent: "local".into(),
            online: true,
            disabled: false,
            adb_port: None,
            leased_by: None,
            lease_id: None,
            lease_expires_at: None,
            lease_created_at: None,
            lease_purpose: None,
            agent_device_version: Some("0.11.0".into()),
        },
    ];
    state.data.leases_tab = vec![LeaseView {
        id: "lease-demo-1".into(),
        device_id: "android-emu-pixel9".into(),
        platform: Platform::Android,
        device_name: "Pixel 9 API 35".into(),
        principal: "alice@example.com".into(),
        purpose: Some("e2e".into()),
        run_id: Some("run-42".into()),
        label: Some("smoke".into()),
        created_at: FIXED_NOW - 600,
        expires_at: FIXED_NOW + 1800,
        ended_at: None,
        end_reason: None,
        sticky_hit: false,
        access: Some(Access {
            adb: Some("127.0.0.1:15001".into()),
            ..Access::default()
        }),
    }];
    state
}

fuzz_target!(|input: TuiFuzzInput| {
    let tab = Tab::ALL[usize::from(input.tab_idx) % Tab::ALL.len()];
    let theme = match input.theme_idx % 3 {
        0 => ThemeMode::Dark,
        1 => ThemeMode::Light,
        _ => ThemeMode::NoColor,
    };
    let mut state = sample_state(tab, theme);
    let mut width = u16::from(input.init_w).min(200);
    let mut height = u16::from(input.init_h).min(80);
    let mut now = FIXED_NOW;

    for action in input.actions.into_iter().take(32) {
        let msg = match action {
            FuzzAction::Key { key, ctrl, shift, alt } => Msg::Key(key.into_event(ctrl, shift, alt)),
            FuzzAction::Paste(s) => Msg::Paste(s.chars().take(128).collect()),
            FuzzAction::Resize(w, h) => {
                width = u16::from(w).min(200);
                height = u16::from(h).min(80);
                Msg::Resize(width, height)
            }
            FuzzAction::Tick => {
                now = now.saturating_add(1);
                Msg::Tick
            }
            FuzzAction::SseLagged(n) => Msg::SseLagged(u64::from(n)),
        };
        let _ = update(&mut state, msg, now);
    }

    let Ok(mut terminal) = Terminal::new(TestBackend::new(width, height));
    let _ = terminal.draw(|frame| render(frame, &state, now));
});

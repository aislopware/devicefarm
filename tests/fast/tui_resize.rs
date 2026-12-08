//! Pillar 4B — TUI Resize & Adversarial Unicode Chaos (`proptest`).
//!
//! Draws every route (all 5 tabs + Device Detail) and every one of the 9 modals at arbitrary
//! terminal dimensions `0..=300 x 0..=120` including extreme tiny sizes (`0x0`, `1x1`, `5x3`,
//! `20x8`) and adversarial Unicode/CJK/emoji/zero-width strings to prove zero panics!

use std::path::PathBuf;

use proptest::prelude::*;
use ratatui::Terminal;
use ratatui::backend::TestBackend;

use farm::tui::state::{
    AppState, AuditInspectorModal, CommandPaletteState, DisableModal, HubChoice, JoinHubForm, LeaseAccessModal,
    LeaseForm, Modal, ReleaseModal, RenewModal, Route, ScreenshotModal, Tab,
};
use farm::tui::views::render;
use farm::tui::widgets::TextInput;

use crate::common::BASE_TS;
use crate::tui_state::sample_tui_state;

fn draw_at(state: &AppState, width: u16, height: u16) {
    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).expect("create TestBackend terminal");
    terminal
        .draw(|f| render(f, state, BASE_TS))
        .expect("render frame without panic");
}

fn state_for_variant(route_idx: u8, modal_idx: u8, adversarial: bool) -> AppState {
    let mut state = sample_tui_state(true);
    if adversarial {
        // Inject wide CJK, emoji, RTL, combining marks, and very long strings.
        let nasty = "📱テストデバイス🚀👨‍👩‍👧‍👦مرحبا\u{200b}very-long-unbroken-identifier-0123456789abcdef";
        for d in &mut state.data.devices {
            d.info.name = nasty.into();
            d.info.model = nasty.into();
            d.lease_purpose = Some(nasty.into());
        }
        for l in &mut state.data.leases_tab {
            l.purpose = Some(nasty.into());
            l.device_name = nasty.into();
        }
        state.data.hub_error = Some(nasty.into());
        state.set_toast(nasty, farm::tui::theme::Tone::Warning, BASE_TS);
    }

    state.route = match route_idx % 6 {
        0 => Route::Tab(Tab::Overview),
        1 => Route::Tab(Tab::Devices),
        2 => Route::DeviceDetail {
            device_id: state.data.devices[0].info.id.clone(),
            return_to: Tab::Devices,
        },
        3 => Route::Tab(Tab::Leases),
        4 => Route::Tab(Tab::Usage),
        _ => Route::Tab(Tab::Audit),
    };

    state.hub_profiles = vec![
        HubChoice {
            name: "local".into(),
            url: "embedded local daemon".into(),
            auth: "local".into(),
            is_local: true,
            active: true,
        },
        HubChoice {
            name: "office".into(),
            url: "https://office.example.ts.net".into(),
            auth: "tailscale".into(),
            is_local: false,
            active: false,
        },
    ];

    state.modal = match modal_idx % 12 {
        0 => None,
        1 => Some(Box::new(Modal::CommandPalette(CommandPaletteState {
            query: TextInput::new("pix"),
            selected: 0,
        }))),
        2 => Some(Box::new(Modal::NewLease(Box::new(LeaseForm::for_device(Some(
            &state.data.devices[0],
        )))))),
        3 => Some(Box::new(Modal::LeaseAccess(Box::new(LeaseAccessModal {
            lease: state.data.leases_tab[0].clone(),
            reveal_tokens: false,
            handover: None,
            handover_loading: false,
        })))),
        4 => Some(Box::new(Modal::RenewLease(RenewModal {
            lease_id: "lease0000001".into(),
            device_label: "Pixel 9".into(),
            minutes: TextInput::new("60"),
            error: Some("invalid".into()),
        }))),
        5 => Some(Box::new(Modal::ReleaseConfirm(ReleaseModal {
            lease_id: "lease0000001".into(),
            device_label: "Pixel 9".into(),
            holder: "alice@example.com".into(),
            is_revoke: false,
            is_virtual: true,
            stop_virtual: true,
        }))),
        6 => Some(Box::new(Modal::DisableDevice(DisableModal {
            device_id: state.data.devices[0].info.id.clone(),
            device_label: "Pixel 9".into(),
            currently_disabled: false,
            note: TextInput::new("maintenance"),
        }))),
        7 => Some(Box::new(Modal::ScreenshotSaved(ScreenshotModal {
            device_label: "Pixel 9".into(),
            path: PathBuf::from("/tmp/farm-screen.png"),
            bytes: 4096,
        }))),
        8 => Some(Box::new(Modal::AuditInspector(AuditInspectorModal {
            entry: state.audit.entries[0].clone(),
            scroll: 0,
        }))),
        9 => Some(Box::new(Modal::HubSwitcher { selected: 1 })),
        10 => {
            let mut f = JoinHubForm::new();
            f.url = TextInput::new("https://staging.example.ts.net");
            f.name = TextInput::new("staging");
            f.error = Some("connection refused".into());
            Some(Box::new(Modal::JoinHub(f)))
        }
        _ => Some(Box::new(Modal::Help { scroll: 0 })),
    };
    state
}

#[test]
fn extreme_tiny_dimensions_all_routes_and_all_modals_never_panic() {
    for (w, h) in [
        (0, 0),
        (1, 1),
        (4, 3),
        (10, 5),
        (12, 5),
        (13, 5),
        (14, 5),
        (20, 8),
        (40, 12),
    ] {
        for route_idx in 0..6 {
            let s = state_for_variant(route_idx, 0, true);
            draw_at(&s, w, h);
        }
        for modal_idx in 1..12 {
            let s = state_for_variant(0, modal_idx, true);
            draw_at(&s, w, h);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(80))]

    #[test]
    fn random_resize_chaos_never_panics(
        w in 0u16..=300,
        h in 0u16..=120,
        route_idx in 0u8..6,
        modal_idx in 0u8..12,
        adversarial in any::<bool>()
    ) {
        let state = state_for_variant(route_idx, modal_idx, adversarial);
        draw_at(&state, w, h);
    }
}

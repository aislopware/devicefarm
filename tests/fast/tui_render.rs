//! Pillar 4C — TUI Visual Snapshots (`TestBackend` + `insta`) & Cell-Style Assertions.

use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;

use farm::tui::state::{
    AppState, CommandPaletteState, HubChoice, JoinHubForm, LeaseAccessModal, LeaseForm, LeasesViewMode, Modal,
    ReleaseModal, Route, Tab,
};
use farm::tui::theme::{Theme, ThemeMode};
use farm::tui::views::render;
use farm::tui::widgets::TextInput;

use crate::common::BASE_TS;
use crate::tui_state::sample_tui_state;

fn render_buffer(state: &AppState, width: u16, height: u16) -> Buffer {
    farm::tui::metrics::set_display_utc(true);
    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).expect("create TestBackend terminal");
    terminal.draw(|f| render(f, state, BASE_TS)).expect("render frame");
    terminal.backend().buffer().clone()
}

fn buffer_to_text(buf: &Buffer) -> String {
    let area = buf.area;
    let mut out = String::new();
    for y in 0..area.height {
        let mut line = String::new();
        for x in 0..area.width {
            line.push_str(buf[(x, y)].symbol());
        }
        out.push_str(line.trim_end());
        out.push('\n');
    }
    out
}

#[test]
fn tui_snapshots_all_routes_120x36_and_80x24() {
    let mut state = sample_tui_state(true);

    // 1. Overview (120x36 and 80x24)
    state.route = Route::Tab(Tab::Overview);
    insta::assert_snapshot!("tui_overview_120x36", buffer_to_text(&render_buffer(&state, 120, 36)));
    insta::assert_snapshot!("tui_overview_80x24", buffer_to_text(&render_buffer(&state, 80, 24)));

    // 2. Devices
    state.route = Route::Tab(Tab::Devices);
    insta::assert_snapshot!("tui_devices_120x36", buffer_to_text(&render_buffer(&state, 120, 36)));

    // 3. Device Detail
    state.route = Route::DeviceDetail {
        device_id: state.data.devices[0].info.id.clone(),
        return_to: Tab::Devices,
    };
    insta::assert_snapshot!(
        "tui_device_detail_120x36",
        buffer_to_text(&render_buffer(&state, 120, 36))
    );

    // 4. Leases (Table + Timeline/Gantt)
    state.route = Route::Tab(Tab::Leases);
    state.leases.view = LeasesViewMode::Table;
    insta::assert_snapshot!(
        "tui_leases_table_120x36",
        buffer_to_text(&render_buffer(&state, 120, 36))
    );
    state.leases.view = LeasesViewMode::Timeline;
    insta::assert_snapshot!(
        "tui_leases_timeline_120x36",
        buffer_to_text(&render_buffer(&state, 120, 36))
    );

    // 5. Usage
    state.route = Route::Tab(Tab::Usage);
    insta::assert_snapshot!("tui_usage_120x36", buffer_to_text(&render_buffer(&state, 120, 36)));

    // 6. Audit
    state.route = Route::Tab(Tab::Audit);
    insta::assert_snapshot!("tui_audit_120x36", buffer_to_text(&render_buffer(&state, 120, 36)));
}

#[test]
fn tui_snapshots_modals_and_error_banner() {
    let mut state = sample_tui_state(true);
    state.route = Route::Tab(Tab::Overview);

    // Command palette
    state.modal = Some(Box::new(Modal::CommandPalette(CommandPaletteState {
        query: TextInput::new("pix"),
        selected: 0,
    })));
    insta::assert_snapshot!(
        "tui_modal_command_palette",
        buffer_to_text(&render_buffer(&state, 120, 36))
    );

    // New Lease modal
    state.modal = Some(Box::new(Modal::NewLease(Box::new(LeaseForm::for_device(Some(
        &state.data.devices[1],
    ))))));
    insta::assert_snapshot!("tui_modal_new_lease", buffer_to_text(&render_buffer(&state, 120, 36)));

    // Lease Access masked vs revealed
    let lease = state.data.leases_tab[0].clone();
    state.modal = Some(Box::new(Modal::LeaseAccess(Box::new(LeaseAccessModal {
        lease: lease.clone(),
        reveal_tokens: false,
        handover: None,
        handover_loading: false,
    }))));
    let masked_text = buffer_to_text(&render_buffer(&state, 120, 36));
    assert!(!masked_text.contains("ad-secret-token-0123456789abcdef"));
    insta::assert_snapshot!("tui_modal_lease_access_masked", masked_text);

    state.modal = Some(Box::new(Modal::LeaseAccess(Box::new(LeaseAccessModal {
        lease,
        reveal_tokens: true,
        handover: None,
        handover_loading: false,
    }))));
    let revealed_text = buffer_to_text(&render_buffer(&state, 120, 36));
    assert!(revealed_text.contains("ad-secret-token-0123456789abcdef"));
    insta::assert_snapshot!("tui_modal_lease_access_revealed", revealed_text);

    // Release confirmation modal
    state.modal = Some(Box::new(Modal::ReleaseConfirm(ReleaseModal {
        lease_id: "lease0000001".into(),
        device_label: "Test Pixel 9".into(),
        holder: "alice@example.com".into(),
        is_revoke: false,
        is_virtual: false,
        stop_virtual: false,
    })));
    insta::assert_snapshot!("tui_modal_release", buffer_to_text(&render_buffer(&state, 120, 36)));

    // Help modal
    state.modal = Some(Box::new(Modal::Help { scroll: 0 }));
    insta::assert_snapshot!("tui_modal_help", buffer_to_text(&render_buffer(&state, 120, 36)));

    // Hub unreachable banner
    state.modal = None;
    state.data.status = None;
    state.data.hub_error = Some("connection refused".into());
    let err_buf = render_buffer(&state, 120, 36);
    let err_text = buffer_to_text(&err_buf);
    assert!(err_text.contains("Hub unreachable"));
    insta::assert_snapshot!("tui_hub_unreachable_banner", err_text);

    // Hub Switcher modal
    let mut hub_state = sample_tui_state(true).with_hub_name("office").with_hub_profiles(vec![
        HubChoice {
            name: "local".into(),
            url: "embedded local daemon".into(),
            auth: "local".into(),
            is_local: true,
            active: false,
        },
        HubChoice {
            name: "ci".into(),
            url: "https://ci.example.com".into(),
            auth: "token-file".into(),
            is_local: false,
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
    hub_state.route = Route::Tab(Tab::Overview);
    hub_state.modal = Some(Box::new(Modal::HubSwitcher { selected: 2 }));
    let sw_text = buffer_to_text(&render_buffer(&hub_state, 120, 36));
    assert!(sw_text.contains("office.example.ts.net"));
    insta::assert_snapshot!("tui_modal_hub_switcher", sw_text);

    // Join Hub modal
    let mut form = JoinHubForm::new();
    form.url = TextInput::new("https://staging.example.ts.net");
    form.name = TextInput::new("staging");
    hub_state.modal = Some(Box::new(Modal::JoinHub(form)));
    let join_text = buffer_to_text(&render_buffer(&hub_state, 120, 36));
    assert!(join_text.contains("staging.example.ts.net"));
    insta::assert_snapshot!("tui_modal_join_hub", join_text);

    // Overview with a drained agent badge
    hub_state.modal = None;
    if let Some(st) = hub_state.data.status.as_mut() {
        st.agents[0].drained = true;
        st.agents[0].drain_note = Some("OS upgrade".into());
    }
    let drained_text = buffer_to_text(&render_buffer(&hub_state, 120, 36));
    assert!(drained_text.contains("DRAINED"));
    insta::assert_snapshot!("tui_overview_drained_agent_120x36", drained_text);
}

fn find_word_fg(buf: &Buffer, needle: &str) -> Option<ratatui::style::Color> {
    let area = buf.area;
    for y in 0..area.height {
        let mut row = String::new();
        let mut x_for_byte: Vec<u16> = Vec::new();
        for x in 0..area.width {
            let sym = buf[(x, y)].symbol();
            for _ in sym.bytes() {
                x_for_byte.push(x);
            }
            row.push_str(sym);
        }
        if let Some(byte_idx) = row.find(needle) {
            let x = x_for_byte[byte_idx];
            return Some(buf[(x, y)].fg);
        }
    }
    None
}

#[test]
fn semantic_cell_colors_match_theme_palette() {
    let theme = Theme::from_mode(ThemeMode::Dark);
    let mut state = sample_tui_state(true);

    // Devices view: Free (success), Unavailable (warning), In use (accent).
    state.route = Route::Tab(Tab::Devices);
    state.devices.selected = 99;
    let dev_buf = render_buffer(&state, 120, 36);
    assert_eq!(find_word_fg(&dev_buf, "[Free]"), Some(theme.success));
    assert_eq!(find_word_fg(&dev_buf, "[Unavailable]"), Some(theme.warning));
    assert_eq!(find_word_fg(&dev_buf, "[In use]"), Some(theme.accent));

    // Audit view: `adb.denied` uses danger color.
    state.route = Route::Tab(Tab::Audit);
    state.audit.selected = 1; // move selection off row 0 (`adb.denied`) so row 0 keeps its semantic fg
    let audit_buf = render_buffer(&state, 120, 36);
    assert_eq!(find_word_fg(&audit_buf, "adb.denied"), Some(theme.danger));
}

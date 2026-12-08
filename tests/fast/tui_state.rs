//! Pillar 4A — TUI pure Elm reducer (`tui::update`), `TextInput`, and `tui::metrics` tests.

use std::collections::HashMap;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use proptest::prelude::*;

use farm::proto::{
    Access, AgentStatus, AuditEntry, DeviceCapabilities, DeviceState, DeviceUsage, DeviceView, HubEvent, LeaseLimits,
    LeaseView, Platform, Point, PrincipalUsage, QueueEntry, QueueView, StatusView, Totals, Usage, WhoAmI,
};
use farm::tui::metrics::{
    Availability, Range, TimeWindow, audit_action_tone, availability, busy_per_bucket, capabilities_summary,
    device_labels, duration_histogram, fmt_duration, fmt_hours, fmt_percent, fmt_relative, format_lease_exports,
    format_leases_csv, fuzzy_score, lease_duration, lease_status_badge, leases_per_bar, mask_secret, median_duration,
    pct_change, principal_label, starts_per_bucket, truncate_str, utilization_rows,
};
use farm::tui::state::{
    ApiResponse, AppState, AuditSlot, Effect, InputMode, LeaseAccessModal, LeaseForm, LeaseScope, LeasesSlot,
    LeasesViewMode, Modal, Msg, Route, SseStatus, Tab, UsageSlot,
};
use farm::tui::theme::{ThemeMode, Tone};
use farm::tui::update::update;
use farm::tui::widgets::{TextInput, meter_bar};

use crate::common::{BASE_TS, android_device, ios_real_device, ios_sim_device};

fn key(code: KeyCode) -> Msg {
    Msg::Key(KeyEvent::new(code, KeyModifiers::NONE))
}

fn ctrl(ch: char) -> Msg {
    Msg::Key(KeyEvent::new(KeyCode::Char(ch), KeyModifiers::CONTROL))
}

/// Build a rich, deterministic, 100% sanitized TUI `AppState` shared by state/resize/render/ANSI tests.
pub fn sample_tui_state(admin: bool) -> AppState {
    let mut state = AppState::new(
        "https://farm.example.com".into(),
        Tab::Overview,
        None,
        10,
        ThemeMode::Dark,
    );
    state.sse = SseStatus::Live;

    let d1 = DeviceView {
        info: android_device("TESTANDROID01", "Pixel 9", "15"),
        agent: "agent-1".into(),
        online: true,
        disabled: false,
        adb_port: Some(15_001),
        leased_by: Some("alice@example.com".into()),
        lease_id: Some("lease0000001".into()),
        lease_expires_at: Some(BASE_TS + 1200),
        lease_created_at: Some(BASE_TS - 600),
        lease_purpose: Some("smoke test".into()),
        agent_device_version: Some("0.14.0".into()),
    };
    let d2 = DeviceView {
        info: ios_sim_device(
            "11111111-1111-4111-8111-111111111111",
            "iPhone 16",
            "18.5",
            DeviceState::Ready,
        ),
        agent: "agent-2".into(),
        online: true,
        disabled: false,
        adb_port: None,
        leased_by: None,
        lease_id: None,
        lease_expires_at: None,
        lease_created_at: None,
        lease_purpose: None,
        agent_device_version: Some("0.14.0".into()),
    };
    let mut bad_ios = ios_real_device("00008130-0001020304050607", "Lab iPhone", "18.4");
    bad_ios.state = DeviceState::Unavailable;
    bad_ios.detail = Some("not paired".into());
    let d3 = DeviceView {
        info: bad_ios,
        agent: "agent-2".into(),
        online: true,
        disabled: false,
        adb_port: None,
        leased_by: None,
        lease_id: None,
        lease_expires_at: None,
        lease_created_at: None,
        lease_purpose: None,
        agent_device_version: None,
    };

    let l1 = LeaseView {
        id: "lease0000001".into(),
        device_id: d1.info.id.clone(),
        platform: Platform::Android,
        device_name: d1.info.name.clone(),
        principal: "alice@example.com".into(),
        purpose: Some("smoke test".into()),
        run_id: Some("ci-run-42".into()),
        label: Some("pr-101".into()),
        created_at: BASE_TS - 600,
        expires_at: BASE_TS + 1200,
        ended_at: None,
        end_reason: None,
        sticky_hit: true,
        access: Some(Access {
            adb: Some("farm.example.com:15001".into()),
            agent_device_url: Some("https://farm.example.com/v1/leases/lease0000001/agent-device".into()),
            agent_device_token: Some("ad-secret-token-0123456789abcdef".into()),
            device_selector: Some("farm.example.com:15001".into()),
            stream_url: Some("https://farm.example.com/v1/leases/lease0000001/stream".into()),
            mjpeg_url: Some("https://farm.example.com/v1/leases/lease0000001/stream.mjpeg".into()),
            input_ws_url: Some("wss://farm.example.com/v1/leases/lease0000001/input".into()),
            screenshot_url: Some("https://farm.example.com/v1/leases/lease0000001/screenshot".into()),
        }),
    };
    let l2 = LeaseView {
        id: "lease0000002".into(),
        device_id: d2.info.id.clone(),
        platform: Platform::Ios,
        device_name: d2.info.name.clone(),
        principal: "bob@example.com".into(),
        purpose: Some("regression".into()),
        run_id: None,
        label: None,
        created_at: BASE_TS - 7200,
        expires_at: BASE_TS - 3600,
        ended_at: Some(BASE_TS - 5400),
        end_reason: Some("released".into()),
        sticky_hit: false,
        access: None,
    };

    let usage = Usage {
        from: BASE_TS - 7 * 86_400,
        to: BASE_TS,
        bucket: 6 * 3600,
        totals: Totals {
            leases: 14,
            failed: 1,
            seconds: 18_000,
            principals: 2,
            sticky_hits: 9,
        },
        devices: vec![
            DeviceUsage {
                device_id: d1.info.id.clone(),
                seconds: 12_000,
                leases: 9,
                principals: 2,
            },
            DeviceUsage {
                device_id: d2.info.id.clone(),
                seconds: 6_000,
                leases: 5,
                principals: 1,
            },
        ],
        principals: vec![
            PrincipalUsage {
                principal: "alice@example.com".into(),
                kind: "user".into(),
                seconds: 12_000,
                leases: 9,
                devices: 2,
                sticky_hits: 7,
                last_at: BASE_TS,
            },
            PrincipalUsage {
                principal: "bob@example.com".into(),
                kind: "user".into(),
                seconds: 6_000,
                leases: 5,
                devices: 1,
                sticky_hits: 2,
                last_at: BASE_TS - 5400,
            },
        ],
        series: vec![
            Point {
                t: BASE_TS - 24 * 3600,
                android: 4_000,
                ios: 2_000,
            },
            Point {
                t: BASE_TS - 18 * 3600,
                android: 3_000,
                ios: 1_500,
            },
            Point {
                t: BASE_TS - 12 * 3600,
                android: 2_500,
                ios: 1_500,
            },
            Point {
                t: BASE_TS - 6 * 3600,
                android: 2_500,
                ios: 1_000,
            },
        ],
    };

    let audit_entries = vec![
        AuditEntry {
            id: 103,
            ts: BASE_TS - 120,
            principal: "bob@example.com".into(),
            node: Some("workstation-2".into()),
            src_ip: Some("100.64.0.12".into()),
            action: "adb.denied".into(),
            device_id: Some(d1.info.id.clone()),
            lease_id: Some(l1.id.clone()),
            detail: Some("lease belongs to alice@example.com".into()),
        },
        AuditEntry {
            id: 102,
            ts: BASE_TS - 600,
            principal: "alice@example.com".into(),
            node: Some("workstation-1".into()),
            src_ip: Some("100.64.0.11".into()),
            action: "lease.create".into(),
            device_id: Some(d1.info.id.clone()),
            lease_id: Some(l1.id.clone()),
            detail: Some("{\"minutes\":30,\"sticky_hit\":true}".into()),
        },
        AuditEntry {
            id: 101,
            ts: BASE_TS - 3600,
            principal: "system".into(),
            node: None,
            src_ip: None,
            action: "agent.connect".into(),
            device_id: None,
            lease_id: None,
            detail: Some("agent-1 connected".into()),
        },
    ];

    state.data.whoami = Some(WhoAmI {
        principal: "alice@example.com".into(),
        kind: "user".into(),
        display_name: Some("Alice Example".into()),
        node: Some("workstation-1".into()),
        ip: "100.64.0.11".into(),
        admin,
        limits: LeaseLimits {
            max_leases: 4,
            default_minutes: 30,
            max_minutes: 120,
        },
    });
    state.data.status = Some(StatusView {
        version: "0.2.0".into(),
        agents: vec![
            AgentStatus {
                id: "agent-1".into(),
                hostname: "lab-host-1.example.com".into(),
                version: Some("0.2.0".into()),
                agent_device_version: Some("0.14.0".into()),
                capabilities: DeviceCapabilities {
                    adb: true,
                    agent_device: true,
                    stream: true,
                    mjpeg: true,
                    screenshot: true,
                },
            },
            AgentStatus {
                id: "agent-2".into(),
                hostname: "lab-host-2.example.com".into(),
                version: Some("0.2.0".into()),
                agent_device_version: Some("0.14.0".into()),
                capabilities: DeviceCapabilities {
                    adb: false,
                    agent_device: true,
                    stream: true,
                    mjpeg: true,
                    screenshot: true,
                },
            },
        ],
        queue: 1,
        victorialogs: None,
    });
    state.data.queue = QueueView {
        waiting: vec![QueueEntry {
            id: "q-1".into(),
            principal: "token:ci".into(),
            queued_at: BASE_TS - 45,
            wait_seconds: 120,
            platform: Some("android".into()),
            device: None,
            model: Some("Pixel".into()),
            run_id: Some("ci-run-43".into()),
            purpose: Some("nightly".into()),
            reasons: vec!["android-TESTANDROID01: leased by alice@example.com".into()],
        }],
    };
    state.data.devices = vec![d1, d2, d3];
    state.data.leases_24h = vec![l1.clone(), l2.clone()];
    state.data.leases_7d = vec![l1.clone(), l2.clone()];
    state.data.leases_tab = vec![l1.clone(), l2.clone()];
    state.data.usage_24h = Some(usage.clone());
    state.data.usage_7d = Some(usage.clone());
    state.data.usage_tab = Some(usage);
    state.detail.leases_30d = vec![l1, l2];
    state.detail.audit_recent = audit_entries.clone();
    state.audit.entries = audit_entries;
    state
}

#[test]
fn scripted_navigation_palette_search_and_theme_toggle() {
    let mut state = sample_tui_state(true);

    // Init emits initial fetch effects.
    let init_fx = update(&mut state, Msg::Init, BASE_TS);
    assert!(init_fx.iter().any(|e| matches!(e, Effect::FetchDevices(_))));
    assert!(init_fx.iter().any(|e| matches!(e, Effect::FetchStatus(_))));

    // Jump through all 5 tabs with 1..5.
    update(&mut state, key(KeyCode::Char('2')), BASE_TS);
    assert_eq!(state.route, Route::Tab(Tab::Devices));
    update(&mut state, key(KeyCode::Char('3')), BASE_TS);
    assert_eq!(state.route, Route::Tab(Tab::Leases));
    update(&mut state, key(KeyCode::Char('4')), BASE_TS);
    assert_eq!(state.route, Route::Tab(Tab::Usage));
    update(&mut state, key(KeyCode::Char('5')), BASE_TS);
    assert_eq!(state.route, Route::Tab(Tab::Audit));
    update(&mut state, key(KeyCode::Char('1')), BASE_TS);
    assert_eq!(state.route, Route::Tab(Tab::Overview));

    // Toggle theme Dark -> Light -> Dark ('T').
    update(&mut state, key(KeyCode::Char('T')), BASE_TS);
    assert_eq!(state.theme_mode, ThemeMode::Light);
    update(&mut state, key(KeyCode::Char('T')), BASE_TS);
    assert_eq!(state.theme_mode, ThemeMode::Dark);

    // Open Command Palette with Ctrl+K, filter for "Pixel", press Enter -> DeviceDetail!
    update(&mut state, ctrl('k'), BASE_TS);
    assert!(matches!(state.modal.as_deref(), Some(Modal::CommandPalette(_))));
    for ch in "Pixel".chars() {
        update(&mut state, key(KeyCode::Char(ch)), BASE_TS);
    }
    update(&mut state, key(KeyCode::Enter), BASE_TS);
    assert!(state.modal.is_none());
    assert!(matches!(
        state.route,
        Route::DeviceDetail { ref device_id, .. } if device_id == "android-TESTANDROID01"
    ));

    // Esc returns to previous tab.
    update(&mut state, key(KeyCode::Esc), BASE_TS);
    assert_eq!(state.route, Route::Tab(Tab::Overview));

    // Leases tab: toggle Gantt view ('v'), toggle Mine/All ('m'), export CSV ('E').
    update(&mut state, key(KeyCode::Char('3')), BASE_TS);
    update(&mut state, key(KeyCode::Char('v')), BASE_TS);
    assert_eq!(state.leases.view, LeasesViewMode::Timeline);
    update(&mut state, key(KeyCode::Char('m')), BASE_TS);
    assert_eq!(state.leases.scope, LeaseScope::Mine);
    let csv_fx = update(&mut state, key(KeyCode::Char('E')), BASE_TS);
    assert!(csv_fx.iter().any(|e| matches!(e, Effect::ExportCsv { .. })));

    // Help modal opens on '?' and closes on Esc.
    update(&mut state, key(KeyCode::Char('?')), BASE_TS);
    assert!(matches!(state.modal.as_deref(), Some(Modal::Help { .. })));
    update(&mut state, key(KeyCode::Esc), BASE_TS);
    assert!(state.modal.is_none());

    // Devices tab search mode ('/' -> type -> Enter -> Esc).
    update(&mut state, key(KeyCode::Char('2')), BASE_TS);
    update(&mut state, key(KeyCode::Char('/')), BASE_TS);
    assert_eq!(state.input_mode, InputMode::Search);
    update(&mut state, key(KeyCode::Char('i')), BASE_TS);
    update(&mut state, key(KeyCode::Enter), BASE_TS);
    assert_eq!(state.input_mode, InputMode::Normal);
    assert_eq!(state.devices.search.value(), "i");

    // Quit ('q') sets should_quit and emits Effect::Quit.
    let quit_fx = update(&mut state, key(KeyCode::Char('q')), BASE_TS);
    assert!(state.should_quit);
    assert!(quit_fx.iter().any(|e| matches!(e, Effect::Quit)));
}

#[test]
fn non_admin_blocked_from_disable_and_stale_generation_dropped() {
    let mut state = sample_tui_state(false);
    update(&mut state, key(KeyCode::Char('2')), BASE_TS);
    // Non-admin pressing 'd' must NOT open DisableDevice modal.
    update(&mut state, key(KeyCode::Char('d')), BASE_TS);
    assert!(state.modal.is_none());
    assert!(state.toast.is_some());

    // Stale generation API responses must be ignored!
    let fresh_gen = state.data.devices_slot.begin();
    let stale_gen = fresh_gen - 1;
    let orig_count = state.data.devices.len();
    update(
        &mut state,
        Msg::Api(Box::new(ApiResponse::Devices(stale_gen, Ok(Vec::new())))),
        BASE_TS,
    );
    assert_eq!(
        state.data.devices.len(),
        orig_count,
        "stale Devices response overwrote state!"
    );

    // Matching generation applies cleanly.
    update(
        &mut state,
        Msg::Api(Box::new(ApiResponse::Devices(fresh_gen, Ok(Vec::new())))),
        BASE_TS,
    );
    assert!(state.data.devices.is_empty());

    // Verify stale-gen handling on leases/usage/audit slots too.
    let lgen = state.data.leases_tab_slot.begin();
    update(
        &mut state,
        Msg::Api(Box::new(ApiResponse::Leases(LeasesSlot::Tab, lgen - 1, Ok(Vec::new())))),
        BASE_TS,
    );
    assert!(!state.data.leases_tab.is_empty());

    let ugen = state.data.usage_tab_slot.begin();
    update(
        &mut state,
        Msg::Api(Box::new(ApiResponse::Usage(
            UsageSlot::Tab,
            ugen - 1,
            Ok(Usage {
                from: 0,
                to: 60,
                bucket: 60,
                totals: Totals::default(),
                devices: Vec::new(),
                principals: Vec::new(),
                series: Vec::new(),
            }),
        ))),
        BASE_TS,
    );
    assert_eq!(state.data.usage_tab.as_ref().unwrap().totals.leases, 14);

    let agen = state.audit.slot.begin();
    update(
        &mut state,
        Msg::Api(Box::new(ApiResponse::Audit(
            AuditSlot::TabReplace,
            agen - 1,
            Ok(Vec::new()),
        ))),
        BASE_TS,
    );
    assert!(!state.audit.entries.is_empty());
}

#[test]
fn sse_event_coalescing_and_polling_fallback() {
    let mut state = sample_tui_state(true);
    // Burst of 10 DeviceChanged SSE events only marks pending_sse without firing 10 fetches immediately.
    for i in 0..10 {
        let fx = update(
            &mut state,
            Msg::SseEvent(HubEvent::DeviceChanged {
                device_id: format!("dev-{i}"),
            }),
            BASE_TS,
        );
        assert!(fx.is_empty(), "SSE events should coalesce until Tick");
    }
    assert_ne!(state.pending_sse.mask & farm::tui::state::PendingRefreshes::DEVICES, 0);

    // Tick flushes coalesced refreshes in one single FetchDevices effect!
    let tick_fx = update(&mut state, Msg::Tick, BASE_TS + 1);
    let dev_fetches = tick_fx.iter().filter(|e| matches!(e, Effect::FetchDevices(_))).count();
    assert_eq!(dev_fetches, 1);

    let dev_gen = tick_fx
        .iter()
        .find_map(|e| match e {
            Effect::FetchDevices(g) => Some(*g),
            _ => None,
        })
        .expect("expected FetchDevices on coalesced tick");
    // Complete in-flight fetch before verifying PollingOnly fires a fresh poll.
    let devs_clone = state.data.devices.clone();
    update(
        &mut state,
        Msg::Api(Box::new(ApiResponse::Devices(dev_gen, Ok(devs_clone)))),
        BASE_TS + 1,
    );

    // Transition to PollingOnly triggers polling refreshes when refresh interval elapses.
    update(&mut state, Msg::SseStatus(SseStatus::PollingOnly), BASE_TS + 1);
    state.last_poll_live_at = BASE_TS;
    let poll_fx = update(&mut state, Msg::Tick, BASE_TS + 20);
    assert!(poll_fx.iter().any(|e| matches!(e, Effect::FetchDevices(_))));
}

#[test]
fn lease_access_modal_mask_and_reveal_tokens() {
    let mut state = sample_tui_state(true);
    let lease = state.data.leases_tab[0].clone();
    state.modal = Some(Box::new(Modal::LeaseAccess(Box::new(LeaseAccessModal {
        lease,
        reveal_tokens: false,
        handover: None,
        handover_loading: false,
    }))));
    // Press 't' to toggle reveal tokens.
    update(&mut state, key(KeyCode::Char('t')), BASE_TS);
    match state.modal.as_deref() {
        Some(Modal::LeaseAccess(m)) => assert!(m.reveal_tokens),
        other => panic!("expected LeaseAccess modal, got {other:?}"),
    }
    // Press 'h' to request handover token.
    let fx = update(&mut state, key(KeyCode::Char('h')), BASE_TS);
    assert!(fx.iter().any(|e| matches!(e, Effect::HandoverLease { .. })));

    // NewLease modal form validation works cleanly.
    let form = LeaseForm::for_device(Some(&state.data.devices[1]));
    let req = form.to_request().unwrap();
    assert_eq!(
        req.device.as_deref(),
        Some("ios-sim-11111111-1111-4111-8111-111111111111")
    );
    assert!(req.agent_device);
}

#[test]
fn metrics_edge_cases_and_csv_formula_neutralization() {
    let state = sample_tui_state(true);
    assert_eq!(availability(&state.data.devices[0]), Availability::InUse);
    assert_eq!(availability(&state.data.devices[1]), Availability::Free);
    assert_eq!(availability(&state.data.devices[2]), Availability::Unavailable);

    let labels = device_labels(&state.data.devices);
    assert_eq!(labels.len(), 3);
    assert_eq!(principal_label("alice@example.com"), "alice@example.com");
    assert_eq!(principal_label("node:runner-1"), "runner-1");
    assert_eq!(principal_label("token:ci"), "ci");
    assert_eq!(audit_action_tone("adb.denied"), Tone::Danger);
    assert_eq!(audit_action_tone("lease.create"), Tone::Success);
    assert_eq!(lease_status_badge(None, None), ("Active", Tone::Accent));
    assert_eq!(
        lease_status_badge(Some(BASE_TS), Some("expired")),
        ("Expired", Tone::Neutral)
    );
    assert_eq!(
        lease_status_badge(Some(BASE_TS), Some("revoked")),
        ("Revoked", Tone::Warning)
    );
    assert_eq!(
        lease_status_badge(Some(BASE_TS), Some("prepare-failed")),
        ("Failed", Tone::Danger)
    );

    assert_eq!(fmt_duration(0), "0s");
    assert_eq!(fmt_duration(3665), "1h 01m");
    assert_eq!(fmt_hours(3600), "1.0 h");
    assert_eq!(fmt_relative(BASE_TS - 120, BASE_TS), "2m ago");
    assert_eq!(fmt_percent(0.5), "50%");
    assert_eq!(pct_change(150, Some(100)), Some(0.5));
    assert_eq!(pct_change(100, Some(0)), None);
    assert_eq!(truncate_str("hello world", 5), "hell…");
    assert_eq!(meter_bar(5, 10, 4), "██░░");
    assert!(
        capabilities_summary(DeviceCapabilities {
            adb: true,
            screenshot: true,
            ..Default::default()
        })
        .contains("adb")
    );
    assert!(fuzzy_score("pix", "ExampleCorp Pixel 9").is_some());

    let w = TimeWindow::of(Range::Days7, BASE_TS);
    assert_eq!(starts_per_bucket(&state.data.leases_7d, w, 8).len(), 8);
    assert_eq!(busy_per_bucket(&state.data.leases_7d, w, 8, BASE_TS).len(), 8);
    assert_ne!(leases_per_bar(&state.data.leases_7d, Range::Days7, BASE_TS).len(), 0);
    assert_eq!(duration_histogram(&state.data.leases_7d, BASE_TS).len(), 6);
    assert!(median_duration(&state.data.leases_7d, BASE_TS).is_some());
    assert!(lease_duration(&state.data.leases_7d[0], BASE_TS, true) > 0);
    assert_ne!(
        utilization_rows(state.data.usage_7d.as_ref().unwrap(), 1, 2, BASE_TS).len(),
        0
    );

    // Masked vs revealed exports.
    let masked = format_lease_exports(&state.data.leases_tab[0], true);
    assert!(!masked.contains("ad-secret-token-0123456789abcdef"));
    assert!(mask_secret("ad-secret-token-0123456789abcdef").contains("••••"));
    let revealed = format_lease_exports(&state.data.leases_tab[0], false);
    assert!(revealed.contains("ad-secret-token-0123456789abcdef"));

    // CSV spreadsheet formula neutralization (leading =, +, -, @ prefixed with ').
    let mut evil_lease = state.data.leases_tab[0].clone();
    evil_lease.purpose = Some("=CMD|' /C calc'!A0".into());
    evil_lease.principal = "@evil@example.com".into();
    let names: HashMap<String, String> = HashMap::from([(evil_lease.device_id.clone(), "+SUM(1,1)".into())]);
    let csv = format_leases_csv(&[evil_lease], &names, BASE_TS);
    assert!(csv.contains("'=CMD"));
    assert!(csv.contains("'@evil@example.com"));
    assert!(csv.contains("'+SUM(1,1)"));
}

proptest! {
    #[test]
    fn text_input_utf8_cursor_and_edits_never_panic(
        initial in "\\PC{0,24}",
        ops in prop::collection::vec(0u8..8, 0..40),
        insert_ch in any::<char>()
    ) {
        let mut input = TextInput::new(initial);
        for op in ops {
            match op {
                0 => input.insert(insert_ch),
                1 => input.backspace(),
                2 => input.delete(),
                3 => input.move_left(),
                4 => input.move_right(),
                5 => input.move_home(),
                6 => input.move_end(),
                _ => input.delete_word_back(),
            }
            prop_assert!(input.cursor() <= input.value().chars().count());
            let _ = input.display_line("placeholder", true, farm::tui::theme::Theme::from_mode(ThemeMode::Dark));
        }
    }
}

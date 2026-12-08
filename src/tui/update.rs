//! Pure Elm reducer: `update(&mut AppState, Msg, now: i64) -> Vec<Effect>`.
//!
//! All state transitions, keybindings, SSE coalescing, and polling cadence live here
//! so unit tests can drive every interaction deterministically without a TTY or network.

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseEvent, MouseEventKind};

use crate::api::AuditFilter;
use crate::proto::{DeviceKind, DeviceView, HubEvent, LeaseView, Platform, QueueView};
use crate::tui::metrics::{Range, TimeWindow, format_lease_exports, format_leases_csv, plural};
use crate::tui::state::{
    ApiResponse, AppState, AuditInspectorModal, AuditSlot, CommandPaletteState, CommandTarget, DetailFocus,
    DisableModal, Effect, HubChoice, InputMode, JoinHubForm, LeaseAccessModal, LeaseField, LeaseForm, LeaseFormFlags,
    LeasesSlot, LeasesViewMode, LocalResponse, Modal, Msg, OverviewFocus, PendingRefreshes, ReleaseModal, RenewModal,
    Route, ScreenshotModal, SseStatus, Tab, UsageFocus, UsageSlot, leases_filter, usage_filter,
};
use crate::tui::theme::Tone;
use crate::tui::widgets::TextInput;
use crate::tui::widgets::timeline::LeaseTimeline;

const AUDIT_PAGE_SIZE: i64 = 100;

/// Apply one message to `state` at unix timestamp `now`, returning async side effects to run.
pub fn update(state: &mut AppState, msg: Msg, now: i64) -> Vec<Effect> {
    match msg {
        Msg::Init => {
            state.dirty = true;
            fetch_initial(state, now)
        }
        Msg::QuitSignal => {
            state.should_quit = true;
            vec![Effect::Quit]
        }
        Msg::Resize(_, _) => {
            state.dirty = true;
            Vec::new()
        }
        Msg::Tick => handle_tick(state, now),
        Msg::SseStatus(status) => handle_sse_status(state, status, now),
        Msg::SseEvent(event) => {
            handle_sse_event(state, &event);
            Vec::new()
        }
        Msg::SseLagged(_) => {
            state.dirty = true;
            refresh_active_view(state, now, true)
        }
        Msg::Key(key) => {
            if key.kind == KeyEventKind::Release {
                return Vec::new();
            }
            state.dirty = true;
            handle_key(state, key, now)
        }
        Msg::Paste(text) => {
            state.dirty = true;
            handle_paste(state, &text);
            Vec::new()
        }
        Msg::Mouse(ev) => {
            state.dirty = true;
            handle_mouse(state, ev, now)
        }
        Msg::Api(resp) => {
            state.dirty = true;
            handle_api_response(state, *resp, now)
        }
        Msg::Local(resp) => {
            state.dirty = true;
            handle_local_response(state, resp, now);
            Vec::new()
        }
        Msg::HubSwitched { name, url, profiles } => handle_hub_switched(state, name, url, profiles, now),
        Msg::HubProfilesUpdated { profiles, toast } => {
            state.dirty = true;
            state.hub_profiles = profiles;
            if let Some(Modal::HubSwitcher { selected }) = state.modal.as_deref_mut() {
                *selected = (*selected).min(state.hub_profiles.len().saturating_sub(1));
            }
            if let Some(msg) = toast {
                let lower = msg.to_ascii_lowercase();
                let tone = if lower.contains("failed") || lower.contains("error") {
                    Tone::Danger
                } else if lower.contains("cannot") || lower.contains("not found") {
                    Tone::Warning
                } else {
                    Tone::Success
                };
                state.set_toast(msg, tone, now);
            }
            Vec::new()
        }
        Msg::JoinHubFailed(err) => {
            state.dirty = true;
            if let Some(Modal::JoinHub(form)) = state.modal.as_deref_mut() {
                form.submitting = false;
                form.error = Some(err);
            } else {
                state.set_toast(format!("Join hub failed: {err}"), Tone::Danger, now);
            }
            Vec::new()
        }
        Msg::AgentDrainDone { id, drained, result } => {
            state.dirty = true;
            match result {
                Ok(()) => {
                    let verb = if drained { "Drained" } else { "Undrained" };
                    state.set_toast(format!("{verb} agent {id}"), Tone::Success, now);
                    vec![
                        Effect::FetchStatus(state.data.status_slot.begin()),
                        Effect::FetchQueue(state.data.queue_slot.begin()),
                    ]
                }
                Err(e) => {
                    let verb = if drained { "Drain" } else { "Undrain" };
                    state.set_toast(format!("{verb} agent {id} failed: {e}"), Tone::Danger, now);
                    Vec::new()
                }
            }
        }
    }
}

fn handle_hub_switched(
    state: &mut AppState,
    name: String,
    url: String,
    profiles: Vec<HubChoice>,
    now: i64,
) -> Vec<Effect> {
    state.dirty = true;
    state.set_toast(format!("Switched hub -> {name}"), Tone::Success, now);
    state.hub_name = name;
    state.hub_url = url;
    state.hub_profiles = profiles;
    state.modal = None;
    state.input_mode = InputMode::Normal;
    state.sse = SseStatus::Connecting;
    state.pending_sse = PendingRefreshes::default();
    if let Route::DeviceDetail { return_to, .. } = state.route {
        state.route = Route::Tab(return_to);
    }

    // Clear stale data from the previous hub and advance all fetch generations so
    // any late responses from the old hub are unconditionally dropped.
    state.data.whoami = None;
    state.data.status = None;
    state.data.queue = QueueView::default();
    state.data.devices.clear();
    state.data.leases_24h.clear();
    state.data.leases_7d.clear();
    state.data.leases_tab.clear();
    state.data.usage_24h = None;
    state.data.usage_24h_prev = None;
    state.data.usage_7d = None;
    state.data.usage_tab = None;
    state.data.usage_tab_prev = None;
    state.data.hub_error = None;

    state.data.whoami_slot.invalidate();
    state.data.status_slot.invalidate();
    state.data.queue_slot.invalidate();
    state.data.devices_slot.invalidate();
    state.data.leases_24h_slot.invalidate();
    state.data.leases_7d_slot.invalidate();
    state.data.leases_tab_slot.invalidate();
    state.data.usage_24h_slot.invalidate();
    state.data.usage_24h_prev_slot.invalidate();
    state.data.usage_7d_slot.invalidate();
    state.data.usage_tab_slot.invalidate();
    state.data.usage_tab_prev_slot.invalidate();
    state.detail.leases_slot.invalidate();
    state.detail.audit_slot.invalidate();
    state.audit.slot.invalidate();

    state.overview.agent = None;
    state.overview.recent_selected = 0;
    state.overview.agent_selected = 0;
    state.overview.queue_selected = 0;
    state.devices.agent = None;
    state.devices.selected = 0;
    state.detail.leases_30d.clear();
    state.detail.audit_recent.clear();
    state.detail.lease_selected = 0;
    state.detail.activity_selected = 0;
    state.detail.scroll_y = 0;
    state.leases.pinned_lease = None;
    state.leases.selected = 0;
    state.leases.timeline_device = 0;
    state.leases.timeline_lease = 0;
    state.leases.timeline_scroll = 0;
    state.usage.holder_selected = 0;
    state.usage.device_selected = 0;
    state.usage.scroll_y = 0;
    state.audit.entries.clear();
    state.audit.device_filter = None;
    state.audit.lease_filter = None;
    state.audit.selected = 0;
    state.audit.has_more = false;
    state.audit.loading_more = false;
    state.audit.search_debounce_tick = None;

    fetch_initial(state, now)
}

fn fetch_initial(state: &mut AppState, now: i64) -> Vec<Effect> {
    state.last_poll_live_at = now;
    state.last_poll_analytics_at = now;
    state.last_poll_audit_at = now;
    let mut effects = vec![
        Effect::FetchWhoAmI(state.data.whoami_slot.begin()),
        Effect::FetchStatus(state.data.status_slot.begin()),
        Effect::FetchQueue(state.data.queue_slot.begin()),
        Effect::FetchDevices(state.data.devices_slot.begin()),
    ];
    effects.extend(fetch_route_data(state, now, true));
    effects
}

fn handle_sse_status(state: &mut AppState, status: SseStatus, now: i64) -> Vec<Effect> {
    let was_disconnected = !matches!(state.sse, SseStatus::Live);
    state.sse = status;
    state.dirty = true;
    match status {
        SseStatus::Live if was_disconnected && state.tick > 2 => refresh_active_view(state, now, false),
        _ => Vec::new(),
    }
}

fn handle_sse_event(state: &mut AppState, event: &HubEvent) {
    let bits = match event {
        HubEvent::DeviceChanged { .. } | HubEvent::AgentChanged { .. } => {
            PendingRefreshes::DEVICES | PendingRefreshes::STATUS
        }
        HubEvent::LeaseChanged { .. } => {
            PendingRefreshes::DEVICES | PendingRefreshes::STATUS | PendingRefreshes::LEASES | PendingRefreshes::QUEUE
        }
        HubEvent::QueueChanged { .. } => PendingRefreshes::STATUS | PendingRefreshes::QUEUE,
        HubEvent::AuditAdded { .. } => PendingRefreshes::AUDIT,
    };
    state.pending_sse.mark(bits, state.tick);
}

fn handle_tick(state: &mut AppState, now: i64) -> Vec<Effect> {
    state.tick = state.tick.wrapping_add(1);
    let mut effects = Vec::new();

    // Expire transient toasts.
    if state
        .toast
        .as_ref()
        .is_some_and(|t| t.expires_at.is_some_and(|exp| now >= exp))
    {
        state.toast = None;
        state.dirty = true;
    }

    // Redraw every second for live countdowns or every tick while spinning.
    if state.any_in_flight()
        || state.modal.as_deref().is_some_and(|m| {
            matches!(m, Modal::NewLease(f) if f.submitting_since.is_some())
                || matches!(m, Modal::JoinHub(f) if f.submitting)
        })
        || state.tick.is_multiple_of(4)
    {
        state.dirty = true;
    }

    // Audit search debounce (300ms -> ~2 ticks).
    if state.audit.search_debounce_tick.is_some_and(|due| state.tick >= due) {
        state.audit.search_debounce_tick = None;
        effects.push(fetch_audit_page(state, AuditSlot::TabReplace, None));
    }

    // Flush coalesced SSE events.
    let sse_bits = state.pending_sse.take_if_due(state.tick);
    if sse_bits != 0 {
        if (sse_bits & PendingRefreshes::DEVICES) != 0 && !state.data.devices_slot.in_flight {
            effects.push(Effect::FetchDevices(state.data.devices_slot.begin()));
        }
        if (sse_bits & PendingRefreshes::STATUS) != 0 && !state.data.status_slot.in_flight {
            effects.push(Effect::FetchStatus(state.data.status_slot.begin()));
        }
        if (sse_bits & PendingRefreshes::QUEUE) != 0 && !state.data.queue_slot.in_flight {
            effects.push(Effect::FetchQueue(state.data.queue_slot.begin()));
        }
        if (sse_bits & PendingRefreshes::LEASES) != 0 {
            effects.extend(fetch_route_leases(state, now));
        }
        if (sse_bits & PendingRefreshes::AUDIT) != 0 {
            match &state.route {
                Route::Tab(Tab::Audit) if !state.audit.slot.in_flight => {
                    effects.push(fetch_audit_page(state, AuditSlot::TabReplace, None));
                }
                Route::DeviceDetail { device_id, .. } if !state.detail.audit_slot.in_flight => {
                    let id = device_id.clone();
                    effects.push(fetch_device_audit(state, id));
                }
                _ => {}
            }
        }
    }

    // Periodic safety-net polling: relaxed to 30s when SSE is Live, `refresh_secs` otherwise.
    let live_interval = if matches!(state.sse, SseStatus::Live) {
        30_i64.max(state.refresh_secs as i64)
    } else {
        state.refresh_secs as i64
    };
    if now - state.last_poll_live_at >= live_interval {
        state.last_poll_live_at = now;
        if state.data.whoami.is_none() && !state.data.whoami_slot.in_flight {
            effects.push(Effect::FetchWhoAmI(state.data.whoami_slot.begin()));
        }
        if !state.data.devices_slot.in_flight {
            effects.push(Effect::FetchDevices(state.data.devices_slot.begin()));
        }
        if !state.data.status_slot.in_flight {
            effects.push(Effect::FetchStatus(state.data.status_slot.begin()));
        }
        if !state.data.queue_slot.in_flight {
            effects.push(Effect::FetchQueue(state.data.queue_slot.begin()));
        }
    }

    // Analytics & leases polling every 30s for the active route.
    if now - state.last_poll_analytics_at >= 30 {
        state.last_poll_analytics_at = now;
        effects.extend(fetch_route_data(state, now, false));
    }

    // Audit polling every 15s when Audit or DeviceDetail is visible.
    if now - state.last_poll_audit_at >= 15 {
        state.last_poll_audit_at = now;
        match &state.route {
            Route::Tab(Tab::Audit) if !state.audit.slot.in_flight && state.audit.entries.len() <= 100 => {
                effects.push(fetch_audit_page(state, AuditSlot::TabReplace, None));
            }
            Route::DeviceDetail { device_id, .. } if !state.detail.audit_slot.in_flight => {
                let id = device_id.clone();
                effects.push(fetch_device_audit(state, id));
            }
            _ => {}
        }
    }

    effects
}

fn fetch_route_leases(state: &mut AppState, now: i64) -> Vec<Effect> {
    let mut effects = Vec::new();
    match &state.route {
        Route::Tab(Tab::Overview) => {
            if !state.data.leases_24h_slot.in_flight {
                let w = TimeWindow::of(Range::Day24h, now);
                effects.push(Effect::FetchLeases {
                    slot: LeasesSlot::Day24h,
                    gen_id: state.data.leases_24h_slot.begin(),
                    filter: leases_filter(w, None),
                });
            }
        }
        Route::Tab(Tab::Leases) => {
            if !state.data.leases_tab_slot.in_flight {
                let w = TimeWindow::of(state.leases.range, now);
                effects.push(Effect::FetchLeases {
                    slot: LeasesSlot::Tab,
                    gen_id: state.data.leases_tab_slot.begin(),
                    filter: leases_filter(w, None),
                });
            }
        }
        Route::Tab(Tab::Usage) => {
            if !state.data.leases_tab_slot.in_flight {
                let w = TimeWindow::of(state.usage.range, now);
                effects.push(Effect::FetchLeases {
                    slot: LeasesSlot::Tab,
                    gen_id: state.data.leases_tab_slot.begin(),
                    filter: leases_filter(w, None),
                });
            }
        }
        Route::DeviceDetail { device_id, .. } => {
            if !state.detail.leases_slot.in_flight {
                let id = device_id.clone();
                let w = TimeWindow::of(Range::Days30, now);
                effects.push(Effect::FetchLeases {
                    slot: LeasesSlot::DeviceDetail,
                    gen_id: state.detail.leases_slot.begin(),
                    filter: leases_filter(w, Some(id)),
                });
            }
        }
        Route::Tab(Tab::Devices | Tab::Audit) => {}
    }
    effects
}

fn fetch_route_data(state: &mut AppState, now: i64, force: bool) -> Vec<Effect> {
    let mut effects = Vec::new();
    match state.route.clone() {
        Route::Tab(Tab::Overview) => {
            let day = TimeWindow::of(Range::Day24h, now);
            let prev = day.previous();
            if force || !state.data.leases_24h_slot.in_flight {
                effects.push(Effect::FetchLeases {
                    slot: LeasesSlot::Day24h,
                    gen_id: state.data.leases_24h_slot.begin(),
                    filter: leases_filter(day, None),
                });
            }
            if force || !state.data.usage_24h_slot.in_flight {
                effects.push(Effect::FetchUsage {
                    slot: UsageSlot::Day24h,
                    gen_id: state.data.usage_24h_slot.begin(),
                    filter: usage_filter(day),
                });
            }
            if force || !state.data.usage_24h_prev_slot.in_flight {
                effects.push(Effect::FetchUsage {
                    slot: UsageSlot::Day24hPrev,
                    gen_id: state.data.usage_24h_prev_slot.begin(),
                    filter: usage_filter(prev),
                });
            }
        }
        Route::Tab(Tab::Devices) => {
            let week = TimeWindow::of(Range::Days7, now);
            if force || !state.data.leases_7d_slot.in_flight {
                effects.push(Effect::FetchLeases {
                    slot: LeasesSlot::Days7,
                    gen_id: state.data.leases_7d_slot.begin(),
                    filter: leases_filter(week, None),
                });
            }
            if force || !state.data.usage_7d_slot.in_flight {
                effects.push(Effect::FetchUsage {
                    slot: UsageSlot::Days7,
                    gen_id: state.data.usage_7d_slot.begin(),
                    filter: usage_filter(week),
                });
            }
        }
        Route::Tab(Tab::Leases) => {
            let w = TimeWindow::of(state.leases.range, now);
            let prev = w.previous();
            if force || !state.data.leases_tab_slot.in_flight {
                effects.push(Effect::FetchLeases {
                    slot: LeasesSlot::Tab,
                    gen_id: state.data.leases_tab_slot.begin(),
                    filter: leases_filter(w, None),
                });
            }
            if force || !state.data.usage_tab_slot.in_flight {
                effects.push(Effect::FetchUsage {
                    slot: UsageSlot::Tab,
                    gen_id: state.data.usage_tab_slot.begin(),
                    filter: usage_filter(w),
                });
            }
            if force || !state.data.usage_tab_prev_slot.in_flight {
                effects.push(Effect::FetchUsage {
                    slot: UsageSlot::TabPrev,
                    gen_id: state.data.usage_tab_prev_slot.begin(),
                    filter: usage_filter(prev),
                });
            }
        }
        Route::Tab(Tab::Usage) => {
            let w = TimeWindow::of(state.usage.range, now);
            let prev = w.previous();
            if force || !state.data.leases_tab_slot.in_flight {
                effects.push(Effect::FetchLeases {
                    slot: LeasesSlot::Tab,
                    gen_id: state.data.leases_tab_slot.begin(),
                    filter: leases_filter(w, None),
                });
            }
            if force || !state.data.usage_tab_slot.in_flight {
                effects.push(Effect::FetchUsage {
                    slot: UsageSlot::Tab,
                    gen_id: state.data.usage_tab_slot.begin(),
                    filter: usage_filter(w),
                });
            }
            if force || !state.data.usage_tab_prev_slot.in_flight {
                effects.push(Effect::FetchUsage {
                    slot: UsageSlot::TabPrev,
                    gen_id: state.data.usage_tab_prev_slot.begin(),
                    filter: usage_filter(prev),
                });
            }
        }
        Route::Tab(Tab::Audit) => {
            if force || !state.audit.slot.in_flight {
                effects.push(fetch_audit_page(state, AuditSlot::TabReplace, None));
            }
        }
        Route::DeviceDetail { device_id, .. } => {
            let w = TimeWindow::of(Range::Days30, now);
            if force || !state.detail.leases_slot.in_flight {
                effects.push(Effect::FetchLeases {
                    slot: LeasesSlot::DeviceDetail,
                    gen_id: state.detail.leases_slot.begin(),
                    filter: leases_filter(w, Some(device_id.clone())),
                });
            }
            if force || !state.detail.audit_slot.in_flight {
                effects.push(fetch_device_audit(state, device_id));
            }
        }
    }
    effects
}

fn refresh_active_view(state: &mut AppState, now: i64, force: bool) -> Vec<Effect> {
    state.last_poll_live_at = now;
    state.last_poll_analytics_at = now;
    let mut effects = Vec::new();
    if force || !state.data.devices_slot.in_flight {
        effects.push(Effect::FetchDevices(state.data.devices_slot.begin()));
    }
    if force || !state.data.status_slot.in_flight {
        effects.push(Effect::FetchStatus(state.data.status_slot.begin()));
    }
    if force || !state.data.queue_slot.in_flight {
        effects.push(Effect::FetchQueue(state.data.queue_slot.begin()));
    }
    effects.extend(fetch_route_data(state, now, force));
    effects
}

fn fetch_audit_page(state: &mut AppState, slot: AuditSlot, before: Option<i64>) -> Effect {
    let q = state.audit.search.value().trim();
    let filter = AuditFilter {
        limit: Some(AUDIT_PAGE_SIZE),
        device: state.audit.device_filter.clone(),
        lease: state.audit.lease_filter.clone(),
        action: state.audit.action.api_prefix().map(str::to_string),
        before,
        q: (!q.is_empty()).then(|| q.to_string()),
        ..AuditFilter::default()
    };
    let gen_id = state.audit.slot.begin();
    if matches!(slot, AuditSlot::TabAppend) {
        state.audit.loading_more = true;
    }
    Effect::FetchAudit { slot, gen_id, filter }
}

fn fetch_device_audit(state: &mut AppState, device_id: String) -> Effect {
    let filter = AuditFilter {
        limit: Some(25),
        device: Some(device_id),
        ..AuditFilter::default()
    };
    Effect::FetchAudit {
        slot: AuditSlot::DeviceDetail,
        gen_id: state.detail.audit_slot.begin(),
        filter,
    }
}

fn open_device_detail(state: &mut AppState, device_id: String, now: i64) -> Vec<Effect> {
    let return_to = state.route.active_tab();
    state.route = Route::DeviceDetail { device_id, return_to };
    state.detail.focus = DetailFocus::Leases;
    state.detail.lease_selected = 0;
    state.detail.activity_selected = 0;
    state.detail.scroll_y = 0;
    state.detail.leases_30d.clear();
    state.detail.audit_recent.clear();
    state.input_mode = InputMode::Normal;
    fetch_route_data(state, now, true)
}

fn switch_tab(state: &mut AppState, tab: Tab, now: i64) -> Vec<Effect> {
    state.route = Route::Tab(tab);
    state.input_mode = InputMode::Normal;
    fetch_route_data(state, now, true)
}

// ---------- Key handling ----------

fn handle_key(state: &mut AppState, key: KeyEvent, now: i64) -> Vec<Effect> {
    // Ctrl+C always exits cleanly.
    if key.modifiers.contains(KeyModifiers::CONTROL) && matches!(key.code, KeyCode::Char('c' | 'C')) {
        state.should_quit = true;
        return vec![Effect::Quit];
    }

    // Modal takes full input focus when open.
    if state.modal.is_some() {
        return handle_modal_key(state, key, now);
    }

    // Inline search input takes focus when active.
    if matches!(state.input_mode, InputMode::Search) {
        return handle_search_key(state, key);
    }

    // Global shortcuts (outside modal / search).
    if key.modifiers.contains(KeyModifiers::CONTROL) && matches!(key.code, KeyCode::Char('k' | 'K')) {
        state.modal = Some(Box::new(Modal::CommandPalette(CommandPaletteState::default())));
        return Vec::new();
    }

    match key.code {
        KeyCode::Char('q') => {
            state.should_quit = true;
            return vec![Effect::Quit];
        }
        KeyCode::Char(':') => {
            state.modal = Some(Box::new(Modal::CommandPalette(CommandPaletteState::default())));
            return Vec::new();
        }
        KeyCode::Char('?') => {
            state.modal = Some(Box::new(Modal::Help { scroll: 0 }));
            return Vec::new();
        }
        KeyCode::Char('T') => {
            state.theme_mode = state.theme_mode.toggled();
            state.set_toast(format!("Theme: {}", state.theme_mode.as_str()), Tone::Accent, now);
            return Vec::new();
        }
        KeyCode::Char('r') => {
            state.set_toast("Refreshing…", Tone::Neutral, now);
            return refresh_active_view(state, now, true);
        }
        KeyCode::Char('n') => {
            state.modal = Some(Box::new(Modal::NewLease(Box::new(LeaseForm::for_device(None)))));
            return Vec::new();
        }
        KeyCode::Char('H') => {
            let selected = state.hub_profiles.iter().position(|p| p.active).unwrap_or(0);
            state.modal = Some(Box::new(Modal::HubSwitcher { selected }));
            return Vec::new();
        }
        KeyCode::Char('1') => return switch_tab(state, Tab::Overview, now),
        KeyCode::Char('2') => return switch_tab(state, Tab::Devices, now),
        KeyCode::Char('3') => return switch_tab(state, Tab::Leases, now),
        KeyCode::Char('4') => return switch_tab(state, Tab::Usage, now),
        KeyCode::Char('5') => return switch_tab(state, Tab::Audit, now),
        _ => {}
    }

    match state.route.clone() {
        Route::Tab(Tab::Overview) => handle_overview_key(state, key, now),
        Route::Tab(Tab::Devices) => handle_devices_key(state, key, now),
        Route::DeviceDetail { device_id, return_to } => handle_detail_key(state, key, &device_id, return_to, now),
        Route::Tab(Tab::Leases) => handle_leases_key(state, key, now),
        Route::Tab(Tab::Usage) => handle_usage_key(state, key, now),
        Route::Tab(Tab::Audit) => handle_audit_key(state, key, now),
    }
}

fn handle_paste(state: &mut AppState, text: &str) {
    if let Some(modal) = state.modal.as_deref_mut() {
        match modal {
            Modal::CommandPalette(cp) => {
                cp.query.insert_str(text);
                cp.selected = 0;
            }
            Modal::NewLease(form) => {
                if let Some(inp) = active_lease_input_mut(form) {
                    inp.insert_str(text);
                }
            }
            Modal::RenewLease(rm) => rm.minutes.insert_str(text),
            Modal::DisableDevice(dm) => dm.note.insert_str(text),
            Modal::JoinHub(form) if !form.submitting => {
                form.active_input_mut().insert_str(text);
                form.error = None;
            }
            _ => {}
        }
        return;
    }
    if matches!(state.input_mode, InputMode::Search) {
        match state.route {
            Route::Tab(Tab::Devices) => {
                state.devices.search.insert_str(text);
                state.devices.selected = 0;
            }
            Route::Tab(Tab::Leases) => {
                state.leases.search.insert_str(text);
                state.leases.pinned_lease = None;
                state.leases.selected = 0;
            }
            Route::Tab(Tab::Audit) => {
                state.audit.search.insert_str(text);
                state.audit.search_debounce_tick = Some(state.tick.saturating_add(1));
                state.audit.selected = 0;
            }
            _ => {}
        }
    }
}

fn handle_mouse(state: &mut AppState, ev: MouseEvent, now: i64) -> Vec<Effect> {
    let dir = match ev.kind {
        MouseEventKind::ScrollDown => KeyCode::Down,
        MouseEventKind::ScrollUp => KeyCode::Up,
        _ => return Vec::new(),
    };
    handle_key(state, KeyEvent::new(dir, KeyModifiers::NONE), now)
}

fn apply_text_input_key(input: &mut TextInput, key: KeyEvent) -> bool {
    if key.modifiers.contains(KeyModifiers::CONTROL) {
        match key.code {
            KeyCode::Char('u' | 'U') => {
                input.clear();
                return true;
            }
            KeyCode::Char('w' | 'W') => {
                input.delete_word_back();
                return true;
            }
            KeyCode::Char('a' | 'A') => {
                input.move_home();
                return true;
            }
            KeyCode::Char('e' | 'E') => {
                input.move_end();
                return true;
            }
            _ => return false,
        }
    }
    match key.code {
        KeyCode::Char(c) => {
            input.insert(c);
            true
        }
        KeyCode::Backspace => {
            input.backspace();
            true
        }
        KeyCode::Delete => {
            input.delete();
            true
        }
        KeyCode::Left => {
            input.move_left();
            true
        }
        KeyCode::Right => {
            input.move_right();
            true
        }
        KeyCode::Home => {
            input.move_home();
            true
        }
        KeyCode::End => {
            input.move_end();
            true
        }
        _ => false,
    }
}

fn handle_search_key(state: &mut AppState, key: KeyEvent) -> Vec<Effect> {
    match key.code {
        KeyCode::Enter => {
            state.input_mode = InputMode::Normal;
            if matches!(state.route, Route::Tab(Tab::Audit)) {
                state.audit.search_debounce_tick = None;
                return vec![fetch_audit_page(state, AuditSlot::TabReplace, None)];
            }
            return Vec::new();
        }
        KeyCode::Esc => {
            state.input_mode = InputMode::Normal;
            match state.route {
                Route::Tab(Tab::Devices) => {
                    state.devices.search.clear();
                    state.devices.selected = 0;
                }
                Route::Tab(Tab::Leases) => {
                    state.leases.search.clear();
                    state.leases.selected = 0;
                }
                Route::Tab(Tab::Audit) => {
                    state.audit.search.clear();
                    state.audit.search_debounce_tick = None;
                    state.audit.selected = 0;
                    return vec![fetch_audit_page(state, AuditSlot::TabReplace, None)];
                }
                _ => {}
            }
            return Vec::new();
        }
        _ => {}
    }
    match state.route {
        Route::Tab(Tab::Devices) => {
            if apply_text_input_key(&mut state.devices.search, key) {
                state.devices.selected = 0;
            }
        }
        Route::Tab(Tab::Leases) => {
            if apply_text_input_key(&mut state.leases.search, key) {
                state.leases.pinned_lease = None;
                state.leases.selected = 0;
            }
        }
        Route::Tab(Tab::Audit) if apply_text_input_key(&mut state.audit.search, key) => {
            state.audit.selected = 0;
            state.audit.search_debounce_tick = Some(state.tick.saturating_add(2));
        }
        _ => {}
    }
    Vec::new()
}

// ---------- Per-tab key handlers ----------

fn move_index(selected: &mut usize, len: usize, code: KeyCode, mods: KeyModifiers) -> bool {
    if len == 0 {
        *selected = 0;
        return false;
    }
    let last = len.saturating_sub(1);
    if mods.contains(KeyModifiers::CONTROL) {
        match code {
            KeyCode::Char('d' | 'D') => {
                *selected = (*selected + 10).min(last);
                return true;
            }
            KeyCode::Char('u' | 'U') => {
                *selected = selected.saturating_sub(10);
                return true;
            }
            _ => {}
        }
    }
    match code {
        KeyCode::Char('j') | KeyCode::Down => {
            *selected = (*selected + 1).min(last);
            true
        }
        KeyCode::Char('k') | KeyCode::Up => {
            *selected = selected.saturating_sub(1);
            true
        }
        KeyCode::PageDown => {
            *selected = (*selected + 15).min(last);
            true
        }
        KeyCode::PageUp => {
            *selected = selected.saturating_sub(15);
            true
        }
        KeyCode::Char('g') | KeyCode::Home => {
            *selected = 0;
            true
        }
        KeyCode::Char('G') | KeyCode::End => {
            *selected = last;
            true
        }
        _ => false,
    }
}

fn cycle_agent_filter(current: Option<&str>, all_agents: &[String]) -> Option<String> {
    if all_agents.is_empty() {
        return None;
    }
    match current {
        None => all_agents.first().cloned(),
        Some(cur) => {
            let pos = all_agents.iter().position(|a| a == cur);
            match pos {
                Some(i) if i + 1 < all_agents.len() => all_agents.get(i + 1).cloned(),
                _ => None,
            }
        }
    }
}

fn handle_overview_key(state: &mut AppState, key: KeyEvent, now: i64) -> Vec<Effect> {
    match key.code {
        KeyCode::Tab => {
            state.overview.focus = state.overview.focus.next();
            return Vec::new();
        }
        KeyCode::BackTab => {
            state.overview.focus = state.overview.focus.prev();
            return Vec::new();
        }
        KeyCode::Char('p') => {
            state.overview.platform = state.overview.platform.cycle();
            state.overview.recent_selected = 0;
            return Vec::new();
        }
        KeyCode::Char('A') => {
            let agents = state.all_agent_ids();
            state.overview.agent = cycle_agent_filter(state.overview.agent.as_deref(), &agents);
            state.overview.recent_selected = 0;
            return Vec::new();
        }
        KeyCode::Char('c') => {
            state.overview.platform = crate::tui::state::PlatformFilter::All;
            state.overview.agent = None;
            return Vec::new();
        }
        KeyCode::Char('a') => return switch_tab(state, Tab::Leases, now),
        KeyCode::Char('D') if matches!(state.overview.focus, OverviewFocus::Agents) => {
            if !state.is_admin() {
                state.set_toast("Admin role required to drain/undrain agents", Tone::Warning, now);
                return Vec::new();
            }
            let agents = state.all_agent_ids();
            let idx = state.overview.agent_selected.min(agents.len().saturating_sub(1));
            let Some(id) = agents.get(idx).cloned() else {
                state.set_toast("No agent selected", Tone::Warning, now);
                return Vec::new();
            };
            let currently_drained = state
                .data
                .status
                .as_ref()
                .and_then(|s| s.agents.iter().find(|a| a.id == id))
                .is_some_and(|a| a.drained);
            let drain = !currently_drained;
            let verb = if drain { "Draining" } else { "Undraining" };
            state.set_toast(format!("{verb} agent {id}…"), Tone::Accent, now);
            return vec![Effect::DrainAgent { id, drain, note: None }];
        }
        KeyCode::Enter => match state.overview.focus {
            OverviewFocus::RecentLeases => {
                let target = state
                    .overview_recent_leases()
                    .get(state.overview.recent_selected)
                    .map(|l| l.device_id.clone());
                if let Some(dev_id) = target {
                    return open_device_detail(state, dev_id, now);
                }
            }
            OverviewFocus::Agents => {
                let agents = state.all_agent_ids();
                if let Some(a) = agents.get(state.overview.agent_selected).cloned() {
                    state.devices.agent = Some(a);
                    state.devices.selected = 0;
                    return switch_tab(state, Tab::Devices, now);
                }
            }
            OverviewFocus::Queue => return switch_tab(state, Tab::Leases, now),
        },
        _ => {}
    }

    match state.overview.focus {
        OverviewFocus::RecentLeases => {
            let len = state.overview_recent_leases().len();
            move_index(&mut state.overview.recent_selected, len, key.code, key.modifiers);
        }
        OverviewFocus::Agents => {
            let len = state.all_agent_ids().len();
            move_index(&mut state.overview.agent_selected, len, key.code, key.modifiers);
        }
        OverviewFocus::Queue => {
            let len = state.data.queue.waiting.len();
            move_index(&mut state.overview.queue_selected, len, key.code, key.modifiers);
        }
    }
    Vec::new()
}

fn handle_devices_key(state: &mut AppState, key: KeyEvent, now: i64) -> Vec<Effect> {
    let rows = state.filtered_devices(now);
    let len = rows.len();
    if state.devices.selected >= len && len > 0 {
        state.devices.selected = len - 1;
    }
    if move_index(&mut state.devices.selected, len, key.code, key.modifiers) {
        return Vec::new();
    }

    let selected_dev = rows
        .get(state.devices.selected)
        .map(|r| (r.device.clone(), r.label.clone()));

    match key.code {
        KeyCode::Char('/') => {
            state.input_mode = InputMode::Search;
            Vec::new()
        }
        KeyCode::Char('p') => {
            state.devices.platform = state.devices.platform.cycle();
            state.devices.selected = 0;
            Vec::new()
        }
        KeyCode::Char('f') => {
            state.devices.status = state.devices.status.cycle();
            state.devices.selected = 0;
            Vec::new()
        }
        KeyCode::Char('a')
            if selected_dev
                .as_ref()
                .is_some_and(|(d, _)| d.lease_id.is_some() && d.info.platform == Platform::Android) =>
        {
            if let Some((dev, _)) = selected_dev {
                return trigger_adb_for_device(state, &dev, now);
            }
            Vec::new()
        }
        KeyCode::Char('s') => {
            state.devices.sort_col = state.devices.sort_col.cycle();
            Vec::new()
        }
        KeyCode::Char('S') => {
            if let Some((dev, label)) = selected_dev {
                return trigger_screenshot(state, &dev, &label, now);
            }
            Vec::new()
        }
        KeyCode::Char('o') => {
            state.devices.sort_dir = state.devices.sort_dir.flip();
            Vec::new()
        }
        KeyCode::Char('c') => {
            state.devices.platform = crate::tui::state::PlatformFilter::All;
            state.devices.agent = None;
            state.devices.status = crate::tui::state::DeviceStatusFilter::All;
            state.devices.search.clear();
            state.devices.selected = 0;
            Vec::new()
        }
        KeyCode::Char('A') => {
            let agents = state.all_agent_ids();
            state.devices.agent = cycle_agent_filter(state.devices.agent.as_deref(), &agents);
            state.devices.selected = 0;
            Vec::new()
        }
        KeyCode::Enter => {
            if let Some((dev, _)) = selected_dev {
                return open_device_detail(state, dev.info.id, now);
            }
            Vec::new()
        }
        KeyCode::Char('l') => {
            let dev_ref = selected_dev.as_ref().map(|(d, _)| d);
            state.modal = Some(Box::new(Modal::NewLease(Box::new(LeaseForm::for_device(dev_ref)))));
            Vec::new()
        }
        KeyCode::Char('e') => {
            if let Some((dev, label)) = selected_dev {
                open_renew_for_device(state, &dev, &label, now);
            }
            Vec::new()
        }
        KeyCode::Char('x') => {
            if let Some((dev, label)) = selected_dev {
                open_release_for_device(state, &dev, &label, false, now);
            }
            Vec::new()
        }
        KeyCode::Char('X') => {
            if let Some((dev, label)) = selected_dev {
                open_release_for_device(state, &dev, &label, true, now);
            }
            Vec::new()
        }
        KeyCode::Char('d') => {
            if let Some((dev, label)) = selected_dev {
                open_disable_for_device(state, &dev, &label, now);
            }
            Vec::new()
        }
        KeyCode::Char('y') => {
            if let Some((dev, _)) = selected_dev {
                return open_access_or_copy_serial(state, &dev);
            }
            Vec::new()
        }
        _ => Vec::new(),
    }
}

fn handle_detail_key(state: &mut AppState, key: KeyEvent, device_id: &str, return_to: Tab, now: i64) -> Vec<Effect> {
    let dev = state.data.devices.iter().find(|d| d.info.id == device_id).cloned();
    let label = state
        .device_labels()
        .get(device_id)
        .cloned()
        .unwrap_or_else(|| device_id.to_string());

    match key.code {
        KeyCode::Esc | KeyCode::Backspace => return switch_tab(state, return_to, now),
        KeyCode::Tab => {
            state.detail.focus = state.detail.focus.next();
            return Vec::new();
        }
        KeyCode::BackTab => {
            state.detail.focus = state.detail.focus.prev();
            return Vec::new();
        }
        KeyCode::Char('l') => {
            state.modal = Some(Box::new(Modal::NewLease(Box::new(LeaseForm::for_device(dev.as_ref())))));
            return Vec::new();
        }
        KeyCode::Char('e') => {
            if let Some(d) = &dev {
                open_renew_for_device(state, d, &label, now);
            }
            return Vec::new();
        }
        KeyCode::Char('x') => {
            if let Some(d) = &dev {
                open_release_for_device(state, d, &label, false, now);
            }
            return Vec::new();
        }
        KeyCode::Char('X') => {
            if let Some(d) = &dev {
                open_release_for_device(state, d, &label, true, now);
            }
            return Vec::new();
        }
        KeyCode::Char('d') => {
            if let Some(d) = &dev {
                open_disable_for_device(state, d, &label, now);
            }
            return Vec::new();
        }
        KeyCode::Char('S') => {
            if let Some(d) = &dev {
                return trigger_screenshot(state, d, &label, now);
            }
            return Vec::new();
        }
        KeyCode::Char('a') => {
            if let Some(d) = &dev {
                return trigger_adb_for_device(state, d, now);
            }
            return Vec::new();
        }
        KeyCode::Char('y') => {
            if let Some(d) = &dev {
                return open_access_or_copy_serial(state, d);
            }
            return Vec::new();
        }
        KeyCode::Char('A') => {
            state.audit.device_filter = Some(device_id.to_string());
            state.audit.lease_filter = None;
            state.audit.selected = 0;
            return switch_tab(state, Tab::Audit, now);
        }
        KeyCode::Enter => match state.detail.focus {
            DetailFocus::Leases => {
                if let Some(lease) = state.detail.leases_30d.get(state.detail.lease_selected).cloned() {
                    if lease.ended_at.is_none() && state.can_manage_lease(&lease) {
                        return vec![Effect::FetchLeaseDetail(lease.id)];
                    }
                    state.leases.pinned_lease = Some(lease.id);
                    state.leases.range = Range::Days30;
                    return switch_tab(state, Tab::Leases, now);
                }
            }
            DetailFocus::Activity => {
                if let Some(entry) = state.detail.audit_recent.get(state.detail.activity_selected).cloned() {
                    state.modal = Some(Box::new(Modal::AuditInspector(AuditInspectorModal {
                        entry,
                        scroll: 0,
                    })));
                }
            }
            DetailFocus::Specs => {}
        },
        _ => {}
    }

    match state.detail.focus {
        DetailFocus::Leases => {
            let len = state.detail.leases_30d.len();
            move_index(&mut state.detail.lease_selected, len, key.code, key.modifiers);
        }
        DetailFocus::Activity => {
            let len = state.detail.audit_recent.len();
            move_index(&mut state.detail.activity_selected, len, key.code, key.modifiers);
        }
        DetailFocus::Specs => match key.code {
            KeyCode::Char('j') | KeyCode::Down => state.detail.scroll_y = state.detail.scroll_y.saturating_add(1),
            KeyCode::Char('k') | KeyCode::Up => state.detail.scroll_y = state.detail.scroll_y.saturating_sub(1),
            KeyCode::PageDown => state.detail.scroll_y = state.detail.scroll_y.saturating_add(8),
            KeyCode::PageUp => state.detail.scroll_y = state.detail.scroll_y.saturating_sub(8),
            _ => {}
        },
    }
    Vec::new()
}

fn handle_leases_key(state: &mut AppState, key: KeyEvent, now: i64) -> Vec<Effect> {
    match key.code {
        KeyCode::Char('/') => {
            state.input_mode = InputMode::Search;
            return Vec::new();
        }
        KeyCode::Char('[') => {
            let prev = state.leases.range.prev();
            if prev != state.leases.range {
                state.leases.range = prev;
                state.leases.selected = 0;
                return fetch_route_data(state, now, true);
            }
            return Vec::new();
        }
        KeyCode::Char(']') => {
            let next = state.leases.range.next();
            if next != state.leases.range {
                state.leases.range = next;
                state.leases.selected = 0;
                return fetch_route_data(state, now, true);
            }
            return Vec::new();
        }
        KeyCode::Char('v') => {
            state.leases.view = state.leases.view.cycle();
            return Vec::new();
        }
        KeyCode::Char('m') => {
            state.leases.scope = state.leases.scope.toggle();
            state.leases.selected = 0;
            return Vec::new();
        }
        KeyCode::Char('f') => {
            state.leases.status = state.leases.status.cycle();
            state.leases.selected = 0;
            return Vec::new();
        }
        KeyCode::Char('c') => {
            state.leases.pinned_lease = None;
            state.leases.search.clear();
            state.leases.status = crate::tui::state::LeaseStateFilter::All;
            state.leases.scope = crate::tui::state::LeaseScope::All;
            state.leases.selected = 0;
            return Vec::new();
        }
        KeyCode::Char('E') => {
            let labels = state.device_labels();
            let filtered: Vec<LeaseView> = state.filtered_leases().into_iter().cloned().collect();
            let csv = format_leases_csv(&filtered, &labels, now);
            let filename = format!("leases-{}.csv", state.leases.range.short_label());
            return vec![Effect::ExportCsv { filename, content: csv }];
        }
        _ => {}
    }

    // Timeline mode has 2D cursor navigation (j/k across devices, h/l across leases).
    if matches!(state.leases.view, LeasesViewMode::Timeline) {
        let dev_len = state.data.devices.len();
        if move_index(&mut state.leases.timeline_device, dev_len, key.code, key.modifiers) {
            state.leases.timeline_lease = 0;
            return Vec::new();
        }
        if matches!(key.code, KeyCode::Char('h') | KeyCode::Left) {
            state.leases.timeline_lease = state.leases.timeline_lease.saturating_sub(1);
            return Vec::new();
        }
        if matches!(key.code, KeyCode::Char('l') | KeyCode::Right) {
            if let Some(dev) = state.data.devices.get(state.leases.timeline_device) {
                let count = LeaseTimeline::leases_for_device(&state.data.leases_tab, &dev.info.id).len();
                if count > 0 {
                    state.leases.timeline_lease = (state.leases.timeline_lease + 1).min(count - 1);
                }
            }
            return Vec::new();
        }
        let selected_lease = state.data.devices.get(state.leases.timeline_device).and_then(|d| {
            let list = LeaseTimeline::leases_for_device(&state.data.leases_tab, &d.info.id);
            let idx = state.leases.timeline_lease.min(list.len().saturating_sub(1));
            list.get(idx).copied().cloned()
        });
        return handle_lease_item_action(state, key.code, selected_lease.as_ref(), now);
    }

    let rows: Vec<LeaseView> = state.filtered_leases().into_iter().cloned().collect();
    let len = rows.len();
    if state.leases.selected >= len && len > 0 {
        state.leases.selected = len - 1;
    }
    if move_index(&mut state.leases.selected, len, key.code, key.modifiers) {
        return Vec::new();
    }
    let selected = rows.get(state.leases.selected);
    handle_lease_item_action(state, key.code, selected, now)
}

fn handle_lease_item_action(state: &mut AppState, code: KeyCode, lease: Option<&LeaseView>, now: i64) -> Vec<Effect> {
    let Some(lease) = lease else {
        return Vec::new();
    };
    let label = state
        .device_labels()
        .get(&lease.device_id)
        .cloned()
        .unwrap_or_else(|| lease.device_name.clone());
    match code {
        KeyCode::Enter => open_device_detail(state, lease.device_id.clone(), now),
        KeyCode::Char('e') => {
            if lease.ended_at.is_some() {
                state.set_toast("Cannot renew an ended lease", Tone::Warning, now);
            } else if !state.can_manage_lease(lease) {
                state.set_toast("Only the holder or an admin can renew this lease", Tone::Warning, now);
            } else {
                state.modal = Some(Box::new(Modal::RenewLease(RenewModal {
                    lease_id: lease.id.clone(),
                    device_label: label,
                    minutes: TextInput::new("60"),
                    error: None,
                })));
            }
            Vec::new()
        }
        KeyCode::Char('x' | 'X') => {
            if lease.ended_at.is_some() {
                state.set_toast("Lease has already ended", Tone::Warning, now);
            } else if !state.can_manage_lease(lease) {
                state.set_toast("Only the holder or an admin can release this lease", Tone::Warning, now);
            } else {
                let is_virtual = state
                    .data
                    .devices
                    .iter()
                    .find(|d| d.info.id == lease.device_id)
                    .is_some_and(|d| d.info.kind == DeviceKind::Virtual);
                let is_revoke = state.my_principal() != Some(lease.principal.as_str());
                state.modal = Some(Box::new(Modal::ReleaseConfirm(ReleaseModal {
                    lease_id: lease.id.clone(),
                    device_label: label,
                    holder: lease.principal.clone(),
                    is_revoke,
                    is_virtual,
                    stop_virtual: is_virtual && matches!(code, KeyCode::Char('X')),
                })));
            }
            Vec::new()
        }
        KeyCode::Char('y') => {
            if lease.ended_at.is_none() && state.can_manage_lease(lease) {
                if lease.access.is_some() {
                    state.modal = Some(Box::new(Modal::LeaseAccess(Box::new(LeaseAccessModal {
                        lease: lease.clone(),
                        reveal_tokens: false,
                        handover: None,
                        handover_loading: false,
                    }))));
                    Vec::new()
                } else {
                    vec![Effect::FetchLeaseDetail(lease.id.clone())]
                }
            } else {
                vec![Effect::CopyClipboard {
                    label: "lease id".into(),
                    text: lease.id.clone(),
                }]
            }
        }
        KeyCode::Char('a') => {
            if let Some(adb) = lease.access.as_ref().and_then(|a| a.adb.clone()) {
                vec![Effect::RunAdbConnect(adb)]
            } else if lease.ended_at.is_none() && lease.platform == Platform::Android && state.can_manage_lease(lease) {
                vec![Effect::FetchLeaseDetail(lease.id.clone())]
            } else {
                state.set_toast("No adb endpoint for this lease", Tone::Warning, now);
                Vec::new()
            }
        }
        _ => Vec::new(),
    }
}

fn handle_usage_key(state: &mut AppState, key: KeyEvent, now: i64) -> Vec<Effect> {
    match key.code {
        KeyCode::Char('[') => {
            let prev = state.usage.range.prev();
            if prev != state.usage.range {
                state.usage.range = prev;
                return fetch_route_data(state, now, true);
            }
            return Vec::new();
        }
        KeyCode::Char(']') => {
            let next = state.usage.range.next();
            if next != state.usage.range {
                state.usage.range = next;
                return fetch_route_data(state, now, true);
            }
            return Vec::new();
        }
        KeyCode::Tab => {
            state.usage.focus = state.usage.focus.next();
            return Vec::new();
        }
        KeyCode::BackTab => {
            state.usage.focus = state.usage.focus.prev();
            return Vec::new();
        }
        KeyCode::Enter if matches!(state.usage.focus, UsageFocus::BusiestDevices) => {
            let target = state
                .data
                .usage_tab
                .as_ref()
                .and_then(|u| u.devices.get(state.usage.device_selected))
                .map(|d| d.device_id.clone());
            if let Some(id) = target {
                return open_device_detail(state, id, now);
            }
            return Vec::new();
        }
        _ => {}
    }

    match state.usage.focus {
        UsageFocus::Overview => match key.code {
            KeyCode::Char('j') | KeyCode::Down => state.usage.scroll_y = state.usage.scroll_y.saturating_add(2),
            KeyCode::Char('k') | KeyCode::Up => state.usage.scroll_y = state.usage.scroll_y.saturating_sub(2),
            KeyCode::PageDown => state.usage.scroll_y = state.usage.scroll_y.saturating_add(10),
            KeyCode::PageUp => state.usage.scroll_y = state.usage.scroll_y.saturating_sub(10),
            KeyCode::Char('g') | KeyCode::Home => state.usage.scroll_y = 0,
            _ => {}
        },
        UsageFocus::TopHolders => {
            let len = state.data.usage_tab.as_ref().map_or(0, |u| u.principals.len());
            move_index(&mut state.usage.holder_selected, len, key.code, key.modifiers);
        }
        UsageFocus::BusiestDevices => {
            let len = state.data.usage_tab.as_ref().map_or(0, |u| u.devices.len());
            move_index(&mut state.usage.device_selected, len, key.code, key.modifiers);
        }
    }
    Vec::new()
}

fn handle_audit_key(state: &mut AppState, key: KeyEvent, now: i64) -> Vec<Effect> {
    let len = state.audit.entries.len();
    if state.audit.selected >= len && len > 0 {
        state.audit.selected = len - 1;
    }
    if move_index(&mut state.audit.selected, len, key.code, key.modifiers) {
        // Trigger automatic cursor pagination near the bottom.
        if state.audit.has_more
            && !state.audit.loading_more
            && len > 0
            && state.audit.selected.saturating_add(10) >= len
            && let Some(oldest) = state.audit.entries.last().map(|e| e.id)
        {
            return vec![fetch_audit_page(state, AuditSlot::TabAppend, Some(oldest))];
        }
        return Vec::new();
    }

    match key.code {
        KeyCode::Char('/') => {
            state.input_mode = InputMode::Search;
            Vec::new()
        }
        KeyCode::Char('f') => {
            state.audit.action = state.audit.action.cycle();
            state.audit.selected = 0;
            vec![fetch_audit_page(state, AuditSlot::TabReplace, None)]
        }
        KeyCode::Char('c') => {
            state.audit.search.clear();
            state.audit.action = crate::tui::state::AuditActionFilter::All;
            state.audit.device_filter = None;
            state.audit.lease_filter = None;
            state.audit.selected = 0;
            vec![fetch_audit_page(state, AuditSlot::TabReplace, None)]
        }
        KeyCode::Char('M') => {
            if state.audit.has_more
                && !state.audit.loading_more
                && let Some(oldest) = state.audit.entries.last().map(|e| e.id)
            {
                return vec![fetch_audit_page(state, AuditSlot::TabAppend, Some(oldest))];
            }
            Vec::new()
        }
        KeyCode::Char('i' | ' ') => {
            if let Some(entry) = state.audit.entries.get(state.audit.selected).cloned() {
                state.modal = Some(Box::new(Modal::AuditInspector(AuditInspectorModal {
                    entry,
                    scroll: 0,
                })));
            }
            Vec::new()
        }
        KeyCode::Enter => {
            if let Some(dev_id) = state
                .audit
                .entries
                .get(state.audit.selected)
                .and_then(|e| e.device_id.clone())
            {
                return open_device_detail(state, dev_id, now);
            }
            Vec::new()
        }
        KeyCode::Char('L') => {
            if let Some(lease_id) = state
                .audit
                .entries
                .get(state.audit.selected)
                .and_then(|e| e.lease_id.clone())
            {
                state.leases.pinned_lease = Some(lease_id);
                state.leases.range = Range::Days90;
                return switch_tab(state, Tab::Leases, now);
            }
            Vec::new()
        }
        KeyCode::Char('o') => {
            if let Some(url) = state
                .data
                .status
                .as_ref()
                .and_then(|s| s.victorialogs.as_ref())
                .and_then(|v| v.explore.clone())
            {
                return vec![Effect::OpenExternal(url)];
            }
            state.set_toast("No Grafana Explore URL configured on hub", Tone::Neutral, now);
            Vec::new()
        }
        _ => Vec::new(),
    }
}

// ---------- Device action helpers ----------

fn open_renew_for_device(state: &mut AppState, dev: &DeviceView, label: &str, now: i64) {
    let Some(lease_id) = dev.lease_id.clone() else {
        state.set_toast("Device is not currently leased", Tone::Warning, now);
        return;
    };
    if !state.can_manage_device_lease(dev) {
        state.set_toast("Only the lease holder or an admin can renew", Tone::Warning, now);
        return;
    }
    state.modal = Some(Box::new(Modal::RenewLease(RenewModal {
        lease_id,
        device_label: label.to_string(),
        minutes: TextInput::new("60"),
        error: None,
    })));
}

fn open_release_for_device(state: &mut AppState, dev: &DeviceView, label: &str, stop_default: bool, now: i64) {
    let Some(lease_id) = dev.lease_id.clone() else {
        state.set_toast("Device is not currently leased", Tone::Warning, now);
        return;
    };
    if !state.can_manage_device_lease(dev) {
        state.set_toast("Only the lease holder or an admin can release", Tone::Warning, now);
        return;
    }
    let holder = dev.leased_by.clone().unwrap_or_default();
    let is_revoke = state.my_principal() != Some(holder.as_str());
    let is_virtual = dev.info.kind == DeviceKind::Virtual;
    state.modal = Some(Box::new(Modal::ReleaseConfirm(ReleaseModal {
        lease_id,
        device_label: label.to_string(),
        holder,
        is_revoke,
        is_virtual,
        stop_virtual: is_virtual && stop_default,
    })));
}

fn open_disable_for_device(state: &mut AppState, dev: &DeviceView, label: &str, now: i64) {
    if !state.is_admin() {
        state.set_toast("Admin role required to enable/disable devices", Tone::Warning, now);
        return;
    }
    state.modal = Some(Box::new(Modal::DisableDevice(DisableModal {
        device_id: dev.info.id.clone(),
        device_label: label.to_string(),
        currently_disabled: dev.disabled,
        note: TextInput::default(),
    })));
}

fn trigger_screenshot(state: &mut AppState, dev: &DeviceView, label: &str, now: i64) -> Vec<Effect> {
    if !state.can_screenshot_device(dev) {
        state.set_toast(
            "Lease the device first (or be an admin) to take a screenshot",
            Tone::Warning,
            now,
        );
        return Vec::new();
    }
    state.set_toast(format!("Capturing screenshot of {label}…"), Tone::Accent, now);
    vec![Effect::SaveScreenshot {
        device_id: dev.info.id.clone(),
        device_label: label.to_string(),
        lease_id: dev.lease_id.clone(),
    }]
}

fn trigger_adb_for_device(state: &mut AppState, dev: &DeviceView, now: i64) -> Vec<Effect> {
    if dev.info.platform != Platform::Android {
        state.set_toast("adb connect is for Android devices only", Tone::Warning, now);
        return Vec::new();
    }
    if !state.can_manage_device_lease(dev) {
        state.set_toast("Lease this Android device first to connect via adb", Tone::Warning, now);
        return Vec::new();
    }
    if let Some(lease_id) = &dev.lease_id {
        if let Some(adb) = state
            .data
            .leases_tab
            .iter()
            .chain(state.data.leases_24h.iter())
            .find(|l| l.id == *lease_id)
            .and_then(|l| l.access.as_ref()?.adb.clone())
        {
            return vec![Effect::RunAdbConnect(adb)];
        }
        return vec![Effect::FetchLeaseDetail(lease_id.clone())];
    }
    Vec::new()
}

fn open_access_or_copy_serial(state: &mut AppState, dev: &DeviceView) -> Vec<Effect> {
    if let Some(lease_id) = &dev.lease_id
        && state.can_manage_device_lease(dev)
    {
        return vec![Effect::FetchLeaseDetail(lease_id.clone())];
    }
    vec![Effect::CopyClipboard {
        label: "serial".into(),
        text: dev.info.serial.clone(),
    }]
}

// ---------- Modal key handling ----------

fn active_lease_input_mut(form: &mut LeaseForm) -> Option<&mut TextInput> {
    match form.focus {
        LeaseField::Device => Some(&mut form.device),
        LeaseField::Model => Some(&mut form.model),
        LeaseField::Os => Some(&mut form.os),
        LeaseField::Minutes => Some(&mut form.minutes),
        LeaseField::Wait => Some(&mut form.wait),
        LeaseField::Purpose => Some(&mut form.purpose),
        _ => None,
    }
}

fn handle_modal_key(state: &mut AppState, key: KeyEvent, now: i64) -> Vec<Effect> {
    let Some(mut modal) = state.modal.take() else {
        return Vec::new();
    };
    let mut keep = true;
    let mut effects = Vec::new();

    match modal.as_mut() {
        Modal::CommandPalette(cp) => match key.code {
            KeyCode::Esc => keep = false,
            KeyCode::Down | KeyCode::Tab => {
                let len = state.command_items(cp.query.value()).len();
                if len > 0 {
                    cp.selected = (cp.selected + 1).min(len - 1);
                }
            }
            KeyCode::Up | KeyCode::BackTab => {
                cp.selected = cp.selected.saturating_sub(1);
            }
            KeyCode::Enter => {
                let items = state.command_items(cp.query.value());
                if let Some(item) = items.get(cp.selected).cloned() {
                    keep = false;
                    effects.extend(execute_command_target(state, item.target, now));
                }
            }
            _ => {
                if apply_text_input_key(&mut cp.query, key) {
                    cp.selected = 0;
                }
            }
        },
        Modal::NewLease(form) => {
            if form.submitting_since.is_some() {
                if matches!(key.code, KeyCode::Esc) {
                    keep = false;
                    state.set_toast("Lease request cancelled", Tone::Warning, now);
                    effects.push(Effect::CancelCreateLease);
                }
            } else {
                match key.code {
                    KeyCode::Esc => keep = false,
                    KeyCode::Tab | KeyCode::Down => form.focus = form.focus.next(),
                    KeyCode::BackTab | KeyCode::Up => form.focus = form.focus.prev(),
                    KeyCode::Char(' ') | KeyCode::Left | KeyCode::Right if !form.focus.is_text() => match form.focus {
                        LeaseField::Platform => form.platform = form.platform.cycle(),
                        LeaseField::Kind => form.kind = form.kind.cycle(),
                        LeaseField::Mode => form.mode = form.mode.cycle(),
                        LeaseField::AgentDevice => form.flags.toggle(LeaseFormFlags::AGENT_DEVICE),
                        LeaseField::Sticky => form.flags.toggle(LeaseFormFlags::STICKY),
                        LeaseField::Ephemeral => form.flags.toggle(LeaseFormFlags::EPHEMERAL),
                        LeaseField::AdbConnect => form.flags.toggle(LeaseFormFlags::ADB_CONNECT),
                        _ => {}
                    },
                    KeyCode::Enter => match form.to_request() {
                        Ok(req) => {
                            form.error = None;
                            form.submitting_since = Some(now);
                            effects.push(Effect::CreateLease {
                                req: Box::new(req),
                                adb_connect: form.flags.has(LeaseFormFlags::ADB_CONNECT),
                            });
                        }
                        Err(err) => form.error = Some(err),
                    },
                    _ => {
                        if let Some(inp) = active_lease_input_mut(form) {
                            apply_text_input_key(inp, key);
                        }
                    }
                }
            }
        }
        Modal::LeaseAccess(acc) => match key.code {
            KeyCode::Esc | KeyCode::Enter => keep = false,
            KeyCode::Char('t') => acc.reveal_tokens = !acc.reveal_tokens,
            KeyCode::Char('c') => {
                effects.push(Effect::CopyClipboard {
                    label: "shell env".into(),
                    text: format_lease_exports(&acc.lease, false),
                });
            }
            KeyCode::Char('x') => {
                if let Some(adb) = acc.lease.access.as_ref().and_then(|a| a.adb.clone()) {
                    effects.push(Effect::CopyClipboard {
                        label: "adb command".into(),
                        text: format!("adb connect {adb}"),
                    });
                }
            }
            KeyCode::Char('a') => {
                if let Some(adb) = acc.lease.access.as_ref().and_then(|a| a.adb.clone()) {
                    effects.push(Effect::RunAdbConnect(adb));
                }
            }
            KeyCode::Char('h') => {
                if !acc.handover_loading {
                    acc.handover_loading = true;
                    effects.push(Effect::HandoverLease {
                        id: acc.lease.id.clone(),
                    });
                }
            }
            KeyCode::Char('H') => {
                if let Some(ho) = &acc.handover {
                    effects.push(Effect::CopyClipboard {
                        label: "handover token".into(),
                        text: ho.token.clone(),
                    });
                }
            }
            _ => {}
        },
        Modal::RenewLease(rm) => match key.code {
            KeyCode::Esc => keep = false,
            KeyCode::Char('1') if rm.minutes.is_empty() => rm.minutes.set("30"),
            KeyCode::Char('2') if rm.minutes.is_empty() => rm.minutes.set("60"),
            KeyCode::Char('3') if rm.minutes.is_empty() => rm.minutes.set("120"),
            KeyCode::Char('4') if rm.minutes.is_empty() => rm.minutes.set("240"),
            KeyCode::Enter => {
                let raw = rm.minutes.value().trim();
                let parsed = if raw.is_empty() {
                    Ok(None)
                } else {
                    raw.parse::<u32>()
                        .map(Some)
                        .map_err(|_| "Enter a positive number of minutes".to_string())
                };
                match parsed {
                    Ok(minutes) => {
                        keep = false;
                        effects.push(Effect::RenewLease {
                            id: rm.lease_id.clone(),
                            minutes,
                        });
                    }
                    Err(e) => rm.error = Some(e),
                }
            }
            _ => {
                apply_text_input_key(&mut rm.minutes, key);
            }
        },
        Modal::ReleaseConfirm(rel) => match key.code {
            KeyCode::Esc | KeyCode::Char('n') => keep = false,
            KeyCode::Char(' ' | 's') if rel.is_virtual => rel.stop_virtual = !rel.stop_virtual,
            KeyCode::Enter | KeyCode::Char('y') => {
                keep = false;
                effects.push(Effect::ReleaseLease {
                    id: rel.lease_id.clone(),
                    stop: rel.stop_virtual,
                });
            }
            _ => {}
        },
        Modal::DisableDevice(dm) => match key.code {
            KeyCode::Esc => keep = false,
            KeyCode::Enter => {
                keep = false;
                if dm.currently_disabled {
                    effects.push(Effect::EnableDevice {
                        id: dm.device_id.clone(),
                    });
                } else {
                    let note = dm.note.value().trim();
                    effects.push(Effect::DisableDevice {
                        id: dm.device_id.clone(),
                        note: (!note.is_empty()).then(|| note.to_string()),
                    });
                }
            }
            _ if !dm.currently_disabled => {
                apply_text_input_key(&mut dm.note, key);
            }
            _ => {}
        },
        Modal::ScreenshotSaved(shot) => match key.code {
            KeyCode::Esc | KeyCode::Enter => keep = false,
            KeyCode::Char('o') => {
                effects.push(Effect::OpenExternal(shot.path.display().to_string()));
            }
            KeyCode::Char('c') => {
                effects.push(Effect::CopyClipboard {
                    label: "screenshot path".into(),
                    text: shot.path.display().to_string(),
                });
            }
            _ => {}
        },
        Modal::AuditInspector(ai) => match key.code {
            KeyCode::Esc | KeyCode::Char('i' | ' ') => keep = false,
            KeyCode::Char('j') | KeyCode::Down => ai.scroll = ai.scroll.saturating_add(1),
            KeyCode::Char('k') | KeyCode::Up => ai.scroll = ai.scroll.saturating_sub(1),
            KeyCode::Char('y') => {
                let text = ai.entry.detail.clone().unwrap_or_else(|| ai.entry.action.clone());
                effects.push(Effect::CopyClipboard {
                    label: "audit detail".into(),
                    text,
                });
            }
            KeyCode::Char('d') => {
                if let Some(dev_id) = ai.entry.device_id.clone() {
                    keep = false;
                    effects.extend(open_device_detail(state, dev_id, now));
                }
            }
            KeyCode::Char('L') => {
                if let Some(lease_id) = ai.entry.lease_id.clone() {
                    keep = false;
                    state.leases.pinned_lease = Some(lease_id);
                    state.leases.range = Range::Days90;
                    effects.extend(switch_tab(state, Tab::Leases, now));
                }
            }
            _ => {}
        },
        Modal::HubSwitcher { selected } => match key.code {
            KeyCode::Esc => keep = false,
            KeyCode::Enter => {
                let idx = (*selected).min(state.hub_profiles.len().saturating_sub(1));
                if let Some(choice) = state.hub_profiles.get(idx).cloned() {
                    keep = false;
                    state.set_toast(format!("Switching hub -> {}…", choice.name), Tone::Accent, now);
                    effects.push(Effect::SwitchHub { name: choice.name });
                }
            }
            KeyCode::Char('a') => {
                keep = false;
                state.modal = Some(Box::new(Modal::JoinHub(JoinHubForm::new())));
            }
            KeyCode::Char('x') | KeyCode::Delete => {
                let idx = (*selected).min(state.hub_profiles.len().saturating_sub(1));
                if let Some(choice) = state.hub_profiles.get(idx).cloned() {
                    if choice.is_local {
                        state.set_toast("Cannot remove built-in local hub", Tone::Warning, now);
                    } else {
                        state.set_toast(format!("Removing hub {}…", choice.name), Tone::Warning, now);
                        effects.push(Effect::RemoveHub { name: choice.name });
                    }
                }
            }
            _ => {
                move_index(selected, state.hub_profiles.len(), key.code, key.modifiers);
            }
        },
        Modal::JoinHub(form) => {
            if form.submitting {
                if matches!(key.code, KeyCode::Esc) {
                    keep = false;
                    let selected = state.hub_profiles.iter().position(|p| p.active).unwrap_or(0);
                    state.modal = Some(Box::new(Modal::HubSwitcher { selected }));
                }
            } else {
                match key.code {
                    KeyCode::Esc => {
                        keep = false;
                        let selected = state.hub_profiles.iter().position(|p| p.active).unwrap_or(0);
                        state.modal = Some(Box::new(Modal::HubSwitcher { selected }));
                    }
                    KeyCode::Tab | KeyCode::Down => form.next_field(),
                    KeyCode::BackTab | KeyCode::Up => form.prev_field(),
                    KeyCode::Enter => {
                        let url = form.url.value().trim().to_string();
                        if url.is_empty() {
                            form.error = Some("Hub URL is required (e.g. https://farm.example.ts.net)".into());
                        } else {
                            let name = {
                                let s = form.name.value().trim();
                                (!s.is_empty()).then(|| s.to_string())
                            };
                            let token_file = {
                                let s = form.token_file.value().trim();
                                (!s.is_empty()).then(|| s.to_string())
                            };
                            form.error = None;
                            form.submitting = true;
                            effects.push(Effect::JoinHub { url, name, token_file });
                        }
                    }
                    _ => {
                        if apply_text_input_key(form.active_input_mut(), key) {
                            form.error = None;
                        }
                    }
                }
            }
        }
        Modal::Help { scroll } => match key.code {
            KeyCode::Esc | KeyCode::Char('?' | 'q') => keep = false,
            KeyCode::Char('j') | KeyCode::Down => *scroll = scroll.saturating_add(1),
            KeyCode::Char('k') | KeyCode::Up => *scroll = scroll.saturating_sub(1),
            KeyCode::PageDown => *scroll = scroll.saturating_add(8),
            KeyCode::PageUp => *scroll = scroll.saturating_sub(8),
            _ => {}
        },
    }

    if keep {
        state.modal = Some(modal);
    }
    effects
}

fn execute_command_target(state: &mut AppState, target: CommandTarget, now: i64) -> Vec<Effect> {
    match target {
        CommandTarget::Tab(tab) => switch_tab(state, tab, now),
        CommandTarget::Device(id) => open_device_detail(state, id, now),
        CommandTarget::Agent(agent_id) => {
            state.devices.agent = Some(agent_id);
            state.devices.selected = 0;
            switch_tab(state, Tab::Devices, now)
        }
        CommandTarget::HubSwitcher => {
            let selected = state.hub_profiles.iter().position(|p| p.active).unwrap_or(0);
            state.modal = Some(Box::new(Modal::HubSwitcher { selected }));
            Vec::new()
        }
        CommandTarget::JoinHub => {
            state.modal = Some(Box::new(Modal::JoinHub(JoinHubForm::new())));
            Vec::new()
        }
        CommandTarget::SwitchHub(name) => {
            state.set_toast(format!("Switching hub -> {name}…"), Tone::Accent, now);
            vec![Effect::SwitchHub { name }]
        }
        CommandTarget::NewLease => {
            state.modal = Some(Box::new(Modal::NewLease(Box::new(LeaseForm::for_device(None)))));
            Vec::new()
        }
        CommandTarget::ReleaseAllMine => {
            let Some(me) = state.my_principal().map(str::to_string) else {
                state.set_toast("Identity not loaded yet", Tone::Warning, now);
                return Vec::new();
            };
            let ids: Vec<String> = state
                .data
                .devices
                .iter()
                .filter(|d| d.leased_by.as_deref() == Some(me.as_str()))
                .filter_map(|d| d.lease_id.clone())
                .collect();
            if ids.is_empty() {
                state.set_toast("You have no active leases", Tone::Neutral, now);
                return Vec::new();
            }
            state.set_toast(
                format!("Releasing {}…", plural(ids.len(), "lease", "leases")),
                Tone::Accent,
                now,
            );
            ids.into_iter()
                .map(|id| Effect::ReleaseLease { id, stop: false })
                .collect()
        }
        CommandTarget::RefreshAll => refresh_active_view(state, now, true),
        CommandTarget::ToggleTheme => {
            state.theme_mode = state.theme_mode.toggled();
            state.set_toast(format!("Theme: {}", state.theme_mode.as_str()), Tone::Accent, now);
            Vec::new()
        }
        CommandTarget::ExportLeasesCsv => {
            let labels = state.device_labels();
            let filtered: Vec<LeaseView> = state.filtered_leases().into_iter().cloned().collect();
            let csv = format_leases_csv(&filtered, &labels, now);
            vec![Effect::ExportCsv {
                filename: format!("leases-{}.csv", state.leases.range.short_label()),
                content: csv,
            }]
        }
        CommandTarget::OpenGrafana(url) => vec![Effect::OpenExternal(url)],
    }
}

// ---------- API & Local responses ----------

fn handle_api_response(state: &mut AppState, resp: ApiResponse, now: i64) -> Vec<Effect> {
    match resp {
        ApiResponse::WhoAmI(gen_id, res) => {
            if state.data.whoami_slot.finish(gen_id, res.is_ok().then_some(now)) {
                match res {
                    Ok(w) => {
                        state.data.whoami = Some(w);
                        state.data.hub_error = None;
                    }
                    Err(e) => state.data.hub_error = Some(e.to_string()),
                }
            }
            Vec::new()
        }
        ApiResponse::Status(gen_id, res) => {
            if state.data.status_slot.finish(gen_id, res.is_ok().then_some(now)) {
                match res {
                    Ok(s) => {
                        state.data.status = Some(s);
                        state.data.hub_error = None;
                    }
                    Err(e) => state.data.hub_error = Some(e.to_string()),
                }
            }
            Vec::new()
        }
        ApiResponse::Queue(gen_id, res) => {
            if state.data.queue_slot.finish(gen_id, res.is_ok().then_some(now))
                && let Ok(q) = res
            {
                state.data.queue = q;
            }
            Vec::new()
        }
        ApiResponse::Devices(gen_id, res) => {
            if state.data.devices_slot.finish(gen_id, res.is_ok().then_some(now)) {
                match res {
                    Ok(ds) => {
                        state.data.devices = ds;
                        state.data.hub_error = None;
                    }
                    Err(e) => state.data.hub_error = Some(e.to_string()),
                }
            }
            Vec::new()
        }
        ApiResponse::Leases(slot, gen_id, res) => {
            let ok = match slot {
                LeasesSlot::Day24h => state.data.leases_24h_slot.finish(gen_id, res.is_ok().then_some(now)),
                LeasesSlot::Days7 => state.data.leases_7d_slot.finish(gen_id, res.is_ok().then_some(now)),
                LeasesSlot::Tab => state.data.leases_tab_slot.finish(gen_id, res.is_ok().then_some(now)),
                LeasesSlot::DeviceDetail => state.detail.leases_slot.finish(gen_id, res.is_ok().then_some(now)),
            };
            if ok {
                match res {
                    Ok(list) => match slot {
                        LeasesSlot::Day24h => state.data.leases_24h = list,
                        LeasesSlot::Days7 => state.data.leases_7d = list,
                        LeasesSlot::Tab => state.data.leases_tab = list,
                        LeasesSlot::DeviceDetail => state.detail.leases_30d = list,
                    },
                    Err(e) => state.set_toast(format!("Load leases failed: {e}"), Tone::Danger, now),
                }
            }
            Vec::new()
        }
        ApiResponse::Usage(slot, gen_id, res) => {
            let ok = match slot {
                UsageSlot::Day24h => state.data.usage_24h_slot.finish(gen_id, res.is_ok().then_some(now)),
                UsageSlot::Day24hPrev => state
                    .data
                    .usage_24h_prev_slot
                    .finish(gen_id, res.is_ok().then_some(now)),
                UsageSlot::Days7 => state.data.usage_7d_slot.finish(gen_id, res.is_ok().then_some(now)),
                UsageSlot::Tab => state.data.usage_tab_slot.finish(gen_id, res.is_ok().then_some(now)),
                UsageSlot::TabPrev => state
                    .data
                    .usage_tab_prev_slot
                    .finish(gen_id, res.is_ok().then_some(now)),
            };
            if ok && let Ok(u) = res {
                match slot {
                    UsageSlot::Day24h => state.data.usage_24h = Some(u),
                    UsageSlot::Day24hPrev => state.data.usage_24h_prev = Some(u),
                    UsageSlot::Days7 => state.data.usage_7d = Some(u),
                    UsageSlot::Tab => state.data.usage_tab = Some(u),
                    UsageSlot::TabPrev => state.data.usage_tab_prev = Some(u),
                }
            }
            Vec::new()
        }
        ApiResponse::Audit(slot, gen_id, res) => {
            match slot {
                AuditSlot::TabReplace | AuditSlot::TabAppend => {
                    if state.audit.slot.finish(gen_id, res.is_ok().then_some(now)) {
                        state.audit.loading_more = false;
                        match res {
                            Ok(rows) => {
                                state.audit.has_more = i64::try_from(rows.len()).unwrap_or(0) >= AUDIT_PAGE_SIZE;
                                if matches!(slot, AuditSlot::TabAppend) {
                                    state.audit.entries.extend(rows);
                                } else {
                                    state.audit.entries = rows;
                                }
                            }
                            Err(e) => state.set_toast(format!("Load audit failed: {e}"), Tone::Danger, now),
                        }
                    }
                }
                AuditSlot::DeviceDetail => {
                    if state.detail.audit_slot.finish(gen_id, res.is_ok().then_some(now))
                        && let Ok(rows) = res
                    {
                        state.detail.audit_recent = rows;
                    }
                }
            }
            Vec::new()
        }
        ApiResponse::LeaseFetched(res) => {
            match res {
                Ok(lease) => {
                    state.modal = Some(Box::new(Modal::LeaseAccess(Box::new(LeaseAccessModal {
                        lease,
                        reveal_tokens: false,
                        handover: None,
                        handover_loading: false,
                    }))));
                }
                Err(e) => state.set_toast(format!("Could not fetch lease: {e}"), Tone::Danger, now),
            }
            Vec::new()
        }
        ApiResponse::LeaseCreated { result, adb_connect } => match result {
            Ok(lease) => {
                let mut effects = refresh_active_view(state, now, true);
                if adb_connect && let Some(adb) = lease.access.as_ref().and_then(|a| a.adb.clone()) {
                    effects.push(Effect::RunAdbConnect(adb));
                }
                state.set_toast(
                    format!("Leased {} ({})", lease.device_name, lease.id),
                    Tone::Success,
                    now,
                );
                state.modal = Some(Box::new(Modal::LeaseAccess(Box::new(LeaseAccessModal {
                    lease,
                    reveal_tokens: false,
                    handover: None,
                    handover_loading: false,
                }))));
                effects
            }
            Err(e) => {
                if let Some(Modal::NewLease(form)) = state.modal.as_deref_mut() {
                    form.submitting_since = None;
                    form.error = Some(e.to_string());
                } else {
                    state.set_toast(format!("Lease failed: {e}"), Tone::Danger, now);
                }
                Vec::new()
            }
        },
        ApiResponse::LeaseRenewed(res) => match res {
            Ok(lease) => {
                state.set_toast(format!("Renewed lease {}", lease.id), Tone::Success, now);
                refresh_active_view(state, now, true)
            }
            Err(e) => {
                state.set_toast(format!("Renew failed: {e}"), Tone::Danger, now);
                Vec::new()
            }
        },
        ApiResponse::LeaseReleased { lease_id, result } => match result {
            Ok(()) => {
                state.set_toast(format!("Released lease {lease_id}"), Tone::Success, now);
                refresh_active_view(state, now, true)
            }
            Err(e) => {
                state.set_toast(format!("Release failed: {e}"), Tone::Danger, now);
                Vec::new()
            }
        },
        ApiResponse::HandoverCreated(res) => {
            if let Some(Modal::LeaseAccess(acc)) = state.modal.as_deref_mut() {
                acc.handover_loading = false;
                match res {
                    Ok(ho) => {
                        acc.handover = Some(ho);
                        state.set_toast("Handover token minted (press H to copy)", Tone::Success, now);
                    }
                    Err(e) => state.set_toast(format!("Handover failed: {e}"), Tone::Danger, now),
                }
            }
            Vec::new()
        }
        ApiResponse::DeviceToggled {
            device_id,
            disabled,
            result,
        } => match result {
            Ok(()) => {
                let verb = if disabled { "Disabled" } else { "Enabled" };
                state.set_toast(format!("{verb} {device_id}"), Tone::Success, now);
                refresh_active_view(state, now, true)
            }
            Err(e) => {
                state.set_toast(format!("Device toggle failed: {e}"), Tone::Danger, now);
                Vec::new()
            }
        },
        ApiResponse::ScreenshotSaved { device_label, result } => {
            match result {
                Ok((path, bytes)) => {
                    state.modal = Some(Box::new(Modal::ScreenshotSaved(ScreenshotModal {
                        device_label,
                        path,
                        bytes,
                    })));
                }
                Err(e) => state.set_toast(format!("Screenshot failed: {e}"), Tone::Danger, now),
            }
            Vec::new()
        }
    }
}

fn handle_local_response(state: &mut AppState, resp: LocalResponse, now: i64) {
    match resp {
        LocalResponse::ClipboardCopied(Ok(lbl)) => state.set_toast(format!("Copied {lbl}"), Tone::Success, now),
        LocalResponse::ClipboardCopied(Err(e)) => state.set_toast(format!("Copy failed: {e}"), Tone::Warning, now),
        LocalResponse::AdbConnected(Ok(msg)) | LocalResponse::ExternalOpened(Ok(msg)) => {
            state.set_toast(msg, Tone::Success, now);
        }
        LocalResponse::AdbConnected(Err(e)) => state.set_toast(format!("adb connect failed: {e}"), Tone::Danger, now),
        LocalResponse::ExternalOpened(Err(e)) => state.set_toast(format!("Open failed: {e}"), Tone::Warning, now),
        LocalResponse::CsvExported(Ok(p)) => state.set_toast(format!("Exported {}", p.display()), Tone::Success, now),
        LocalResponse::CsvExported(Err(e)) => state.set_toast(format!("CSV export failed: {e}"), Tone::Danger, now),
    }
}

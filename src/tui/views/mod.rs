//! Top-level Ratatui view dispatcher, shared header/footer chrome, and toast overlay.

pub mod audit;
pub mod device_detail;
pub mod devices;
pub mod leases;
pub mod modals;
pub mod overview;
pub mod usage;

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Clear, Paragraph};

use crate::tui::metrics::{principal_label, truncate_str};
use crate::tui::state::{AppState, InputMode, OverviewFocus, Route, SseStatus, Tab};
use crate::tui::theme::{Theme, Tone};
use crate::tui::widgets::spinner_frame;

/// Render the entire application frame deterministically at unix timestamp `now`.
pub fn render(frame: &mut Frame<'_>, state: &AppState, now: i64) {
    let area = frame.area();
    if area.width == 0 || area.height == 0 {
        return;
    }
    let theme = state.theme();

    // Very small terminals (< 6 rows): show compact body only without panicking.
    if area.height < 5 {
        render_route(frame, area, state, now, theme);
        return;
    }

    let header_h = if state.data.hub_error.is_some() { 2 } else { 1 };
    let [header_area, body_area, footer_area] =
        Layout::vertical([Constraint::Length(header_h), Constraint::Min(1), Constraint::Length(1)]).areas(area);

    render_header(frame, header_area, state, now, theme);
    render_route(frame, body_area, state, now, theme);
    render_footer(frame, footer_area, state, theme);

    if let Some(modal) = state.modal.as_deref() {
        modals::render_modal(frame, area, state, modal, now, theme);
    }

    if let Some(toast) = &state.toast {
        render_toast(frame, area, &toast.message, toast.tone, theme);
    }
}

fn render_route(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    match &state.route {
        Route::Tab(Tab::Overview) => overview::render(frame, area, state, now, theme),
        Route::Tab(Tab::Devices) => devices::render(frame, area, state, now, theme),
        Route::DeviceDetail { device_id, .. } => device_detail::render(frame, area, state, device_id, now, theme),
        Route::Tab(Tab::Leases) => leases::render(frame, area, state, now, theme),
        Route::Tab(Tab::Usage) => usage::render(frame, area, state, now, theme),
        Route::Tab(Tab::Audit) => audit::render(frame, area, state, now, theme),
    }
}

fn render_header(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    let (bar_area, err_area) = if area.height >= 2 && state.data.hub_error.is_some() {
        let [top, err] = Layout::vertical([Constraint::Length(1), Constraint::Length(1)]).areas(area);
        (top, Some(err))
    } else {
        (area, None)
    };

    let active_tab = state.route.active_tab();
    let total_devices = state.data.devices.len();
    let active_leases = state.data.devices.iter().filter(|d| d.leased_by.is_some()).count();

    let mut left = if state.hub_name.is_empty() || bar_area.width < 50 {
        vec![Span::styled(" farm ", theme.chip_style(Tone::Accent))]
    } else {
        let badge_tone = if state.hub_name.eq_ignore_ascii_case("local") {
            Tone::Neutral
        } else {
            Tone::Success
        };
        vec![
            Span::styled(" farm ", theme.chip_style(Tone::Accent)),
            Span::styled(
                format!("[{}]", truncate_str(&state.hub_name, 14)),
                theme.chip_style(badge_tone),
            ),
        ]
    };
    for tab in Tab::ALL {
        left.push(Span::raw(" "));
        let badge = match tab {
            Tab::Devices if total_devices > 0 => format!(" ({total_devices})"),
            Tab::Leases if active_leases > 0 => format!(" ({active_leases})"),
            _ => String::new(),
        };
        let label = format!("[{}] {}{badge}", tab.number(), tab.title());
        let style = if tab == active_tab {
            theme.tab_active()
        } else {
            theme.tab_inactive()
        };
        left.push(Span::styled(label, style));
    }

    // Right status indicators: SSE/poll status, queue badge, VL backlog, identity, hub version.
    let mut right = Vec::new();
    if let Some(st) = &state.data.status {
        if st.queue > 0 {
            right.push(Span::styled(
                format!(" Q:{} ", st.queue),
                theme.chip_style(Tone::Warning),
            ));
        }
        if let Some(vl) = &st.victorialogs
            && vl.backlog > 0
        {
            right.push(Span::styled(
                format!(" VL:{} ", vl.backlog),
                theme.tone_style(Tone::Warning),
            ));
        }
    }

    let live_span = match state.sse {
        SseStatus::Live => Span::styled("● LIVE ", theme.tone_style(Tone::Success)),
        SseStatus::Connecting => Span::styled(
            format!("{} CONN ", spinner_frame(state.tick)),
            theme.tone_style(Tone::Accent),
        ),
        SseStatus::Reconnecting { .. } => Span::styled(
            format!("{} RECONN ", spinner_frame(state.tick)),
            theme.tone_style(Tone::Warning),
        ),
        SseStatus::PollingOnly => {
            let age = state
                .data
                .devices_slot
                .last_ok_at
                .map_or_else(|| "…".into(), |ts| format!("{}s", (now - ts).max(0)));
            Span::styled(format!("POLL {age} "), theme.muted_style())
        }
    };
    right.push(live_span);

    if state.any_in_flight() {
        right.push(Span::styled(
            format!("{} ", spinner_frame(state.tick)),
            theme.tone_style(Tone::Accent),
        ));
    }

    if let Some(me) = &state.data.whoami {
        let name = me
            .display_name
            .as_deref()
            .unwrap_or_else(|| principal_label(&me.principal));
        let role = if me.admin { " [Admin]" } else { "" };
        right.push(Span::styled(format!("{name}{role} "), theme.text()));
    }
    if let Some(st) = &state.data.status {
        right.push(Span::styled(format!("v{} ", st.version), theme.muted_style()));
    } else if state.data.hub_error.is_some() {
        right.push(Span::styled("UNREACHABLE ", theme.chip_style(Tone::Danger)));
    }

    let left_line = Line::from(left);
    let right_line = Line::from(right);
    let right_w = u16::try_from(right_line.width()).unwrap_or(0);
    let left_w = bar_area.width.saturating_sub(right_w);

    if right_w < bar_area.width && left_w >= 12 {
        let [l_rect, r_rect] =
            Layout::horizontal([Constraint::Length(left_w), Constraint::Length(right_w)]).areas(bar_area);
        frame.render_widget(Paragraph::new(left_line), l_rect);
        frame.render_widget(
            Paragraph::new(right_line).alignment(ratatui::layout::Alignment::Right),
            r_rect,
        );
    } else {
        frame.render_widget(Paragraph::new(left_line), bar_area);
    }

    if let Some(err_rect) = err_area
        && let Some(err) = &state.data.hub_error
    {
        let msg = truncate_str(
            &format!(" Hub unreachable ({}) — {err} · press r to retry ", state.hub_url),
            usize::from(err_rect.width),
        );
        frame.render_widget(
            Paragraph::new(Span::styled(msg, theme.chip_style(Tone::Danger))),
            err_rect,
        );
    }
}

fn render_footer(frame: &mut Frame<'_>, area: Rect, state: &AppState, theme: Theme) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    let hints: &[(&str, &str)] = if matches!(state.input_mode, InputMode::Search) {
        &[("Enter", "apply"), ("Esc", "clear"), ("Ctrl+U", "erase")]
    } else {
        match &state.route {
            Route::Tab(Tab::Overview) if matches!(state.overview.focus, OverviewFocus::Agents) && state.is_admin() => {
                &[
                    ("Tab", "pane"),
                    ("Enter", "open"),
                    ("D", "Drain/Undrain"),
                    ("H", "hubs"),
                    ("p", "platform"),
                    ("A", "agent"),
                    ("n", "lease"),
                    ("Ctrl+K", "palette"),
                    ("?", "help"),
                    ("q", "quit"),
                ]
            }
            Route::Tab(Tab::Overview) => &[
                ("Tab", "pane"),
                ("Enter", "open"),
                ("p", "platform"),
                ("A", "agent"),
                ("n", "lease"),
                ("H", "hubs"),
                ("r", "refresh"),
                ("Ctrl+K", "palette"),
                ("?", "help"),
                ("q", "quit"),
            ],
            Route::Tab(Tab::Devices) => &[
                ("Enter", "detail"),
                ("/", "search"),
                ("p/A/f", "filter"),
                ("s/o", "sort"),
                ("l", "lease"),
                ("e/x", "renew/rel"),
                ("S", "shot"),
                ("d", "admin"),
                ("?", "help"),
            ],
            Route::DeviceDetail { .. } => &[
                ("Esc", "back"),
                ("Tab", "pane"),
                ("l", "lease"),
                ("e/x", "renew/rel"),
                ("a", "adb"),
                ("y", "access"),
                ("S", "shot"),
                ("d", "admin"),
                ("A", "audit"),
            ],
            Route::Tab(Tab::Leases) => &[
                ("[/]", "range"),
                ("v", "table/gantt"),
                ("m", "mine/all"),
                ("f", "status"),
                ("/", "search"),
                ("e/x", "renew/rel"),
                ("y", "access"),
                ("E", "csv"),
                ("?", "help"),
            ],
            Route::Tab(Tab::Usage) => &[
                ("[/]", "range"),
                ("Tab", "section"),
                ("j/k", "scroll/move"),
                ("Enter", "device"),
                ("r", "refresh"),
                ("?", "help"),
            ],
            Route::Tab(Tab::Audit) => &[
                ("/", "search"),
                ("f", "action"),
                ("i", "inspect"),
                ("Enter", "device"),
                ("L", "lease"),
                ("M", "more"),
                ("o", "grafana"),
                ("c", "clear"),
                ("?", "help"),
            ],
        }
    };

    let mut spans = Vec::new();
    for (idx, (k, desc)) in hints.iter().enumerate() {
        if idx > 0 {
            spans.push(Span::styled("  ", theme.muted_style()));
        }
        spans.push(Span::styled(*k, theme.key_hint()));
        spans.push(Span::styled(format!(" {desc}"), theme.muted_style()));
    }
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn render_toast(frame: &mut Frame<'_>, area: Rect, msg: &str, tone: Tone, theme: Theme) {
    if area.width < 14 || area.height < 4 {
        return;
    }
    let max_w = area.width.saturating_sub(4).min(64);
    let text = truncate_str(msg, usize::from(max_w.saturating_sub(4)));
    let w = (u16::try_from(text.chars().count()).unwrap_or(10) + 4).clamp(max_w.min(10), max_w);
    let x = area.x.saturating_add(area.width.saturating_sub(w).saturating_sub(1));
    let y = area.y.saturating_add(area.height.saturating_sub(4));
    let rect = Rect::new(x, y, w, 3);
    frame.render_widget(Clear, rect);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(theme.tone_style(tone))
        .style(theme.modal_bg());
    let inner = block.inner(rect);
    frame.render_widget(block, rect);
    frame.render_widget(Paragraph::new(Span::styled(text, theme.tone_style(tone))), inner);
}

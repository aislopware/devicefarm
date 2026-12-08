//! Drill-down Device Detail view: KPIs (30d), active lease, specs/props, holders, leases & activity.
//!
//! Uses `tui_scrollview::ScrollView` cleanly for the Specs/Props panel on compact terminals.

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect, Size};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Cell, List, ListItem, ListState, Paragraph, Row, Table, TableState, Wrap};
use tui_scrollview::{ScrollView, ScrollViewState};

use crate::proto::{DeviceKind, DeviceView};
use crate::tui::metrics::{
    Range, TimeWindow, audit_action_tone, availability, busy_per_bucket, capabilities_summary, driver_label,
    fmt_date_time, fmt_detail, fmt_duration, fmt_hours, fmt_relative, fmt_share, lease_duration, lease_status_badge,
    lease_within_window, os_label, platform_glyph, principal_label, prop_label, prop_value, starts_per_bucket,
    top_holders_for_leases, truncate_str,
};
use crate::tui::state::{AppState, DetailFocus};
use crate::tui::theme::{Theme, Tone};
use crate::tui::widgets::{KpiSpec, meter_bar, panel_block, render_empty_state, render_kpi_card, status_chip};

pub fn render(frame: &mut Frame<'_>, area: Rect, state: &AppState, device_id: &str, now: i64, theme: Theme) {
    if area.width < 10 || area.height < 6 {
        return;
    }
    let Some(dev) = state.data.devices.iter().find(|d| d.info.id == device_id) else {
        render_empty_state(
            frame,
            area,
            "Unknown device",
            &format!("No agent reports {device_id}. Press Esc to go back."),
            Tone::Warning,
            theme,
        );
        return;
    };

    let labels = state.device_labels();
    let label = labels.get(device_id).map_or(dev.info.name.as_str(), String::as_str);

    let active_h: u16 = if dev.leased_by.is_some() && area.height >= 16 {
        4
    } else {
        0
    };
    let kpi_h: u16 = if area.height >= 14 { 5 } else { 0 };

    let [head_area, kpi_area, active_area, body_area] = Layout::vertical([
        Constraint::Length(2),
        Constraint::Length(kpi_h),
        Constraint::Length(active_h),
        Constraint::Min(3),
    ])
    .areas(area);

    render_header(frame, head_area, dev, label, state, theme);
    if kpi_h > 0 {
        render_kpis(frame, kpi_area, dev, state, now, theme);
    }
    if active_h > 0 {
        render_active_lease(frame, active_area, dev, now, theme);
    }

    if body_area.width >= 96 {
        let [left, right] =
            Layout::horizontal([Constraint::Percentage(62), Constraint::Percentage(38)]).areas(body_area);
        let [leases_area, act_area] =
            Layout::vertical([Constraint::Percentage(55), Constraint::Percentage(45)]).areas(left);
        let [specs_area, holders_area] =
            Layout::vertical([Constraint::Percentage(60), Constraint::Percentage(40)]).areas(right);
        render_leases_table(frame, leases_area, state, now, theme);
        render_activity(frame, act_area, state, now, theme);
        render_specs(frame, specs_area, dev, state, theme);
        render_top_holders(frame, holders_area, state, now, theme);
    } else {
        let [top, bot] = Layout::vertical([Constraint::Percentage(55), Constraint::Percentage(45)]).areas(body_area);
        match state.detail.focus {
            DetailFocus::Leases => {
                render_leases_table(frame, top, state, now, theme);
                render_specs(frame, bot, dev, state, theme);
            }
            DetailFocus::Activity => {
                render_activity(frame, top, state, now, theme);
                render_specs(frame, bot, dev, state, theme);
            }
            DetailFocus::Specs => {
                render_specs(frame, top, dev, state, theme);
                render_top_holders(frame, bot, state, now, theme);
            }
        }
    }
}

fn render_header(frame: &mut Frame<'_>, area: Rect, dev: &DeviceView, label: &str, state: &AppState, theme: Theme) {
    let avail = availability(dev);
    let line1 = Line::from(vec![
        Span::styled("← Devices > ", theme.muted_style()),
        Span::styled(
            platform_glyph(dev.info.platform),
            theme.platform_style(dev.info.platform),
        ),
        Span::raw(" "),
        Span::styled(label, theme.bold()),
        Span::raw(" "),
        status_chip(avail.label(), avail.tone(), theme),
    ]);
    let kind_txt = if dev.info.kind == DeviceKind::Virtual {
        "virtual"
    } else {
        "physical"
    };
    let mut actions = vec!["[l] Lease"];
    if state.can_manage_device_lease(dev) {
        actions.extend(["[e] Renew", "[x] Release", "[y] Access"]);
    }
    if state.can_screenshot_device(dev) {
        actions.push("[S] Shot");
    }
    if state.is_admin() {
        actions.push(if dev.disabled { "[d] Enable" } else { "[d] Disable" });
    }
    let line2 = Line::from(vec![
        Span::styled(
            format!(
                " {} · {} · {kind_txt} · {} · on {}   ",
                dev.info.model,
                os_label(dev.info.platform, &dev.info.os_version),
                driver_label(dev.info.driver),
                dev.agent
            ),
            theme.muted_style(),
        ),
        Span::styled(actions.join(" "), theme.key_hint()),
    ]);
    frame.render_widget(Paragraph::new(vec![line1, line2]), area);
}

#[expect(clippy::cast_precision_loss, reason = "30d device utilization ratio")]
fn render_kpis(frame: &mut Frame<'_>, area: Rect, dev: &DeviceView, state: &AppState, now: i64, theme: Theme) {
    let w = TimeWindow::of(Range::Days30, now);
    let leases = &state.detail.leases_30d;
    let failed = leases
        .iter()
        .filter(|l| l.end_reason.as_deref() == Some("prepare-failed"))
        .count();
    let used: i64 = leases.iter().map(|l| lease_within_window(l, w, now)).sum();
    let served = leases.len().saturating_sub(failed);
    let avg_detail = if served > 0 {
        format!("{} avg/lease", fmt_duration(used / (served as i64)))
    } else {
        "Not leased".into()
    };
    let ranked = top_holders_for_leases(leases, w, now);
    let top_holder_detail = ranked.first().map_or_else(
        || "Nobody yet".into(),
        |(p, s)| format!("Most: {}, {}", principal_label(p), fmt_hours(*s)),
    );
    let top_ratio = ranked
        .first()
        .map_or(0.0, |(_, s)| if used > 0 { *s as f64 / used as f64 } else { 0.0 });
    let busy_share = (used as f64 / w.span() as f64).clamp(0.0, 1.0);
    let last_ended = leases.iter().find(|l| l.ended_at.is_some());
    let busy_detail = if let Some(by) = &dev.leased_by {
        format!("Held by {}", principal_label(by))
    } else if let Some(l) = last_ended {
        format!(
            "Last {} by {}",
            fmt_relative(l.ended_at.unwrap_or(now), now),
            principal_label(&l.principal)
        )
    } else {
        "Not used in 30d".into()
    };

    let spark_starts = starts_per_bucket(leases, w, 30);
    let spark_busy = busy_per_bucket(leases, w, 30, now);

    let cards = [
        KpiSpec {
            title: "Leases (30d)",
            value: leases.len().to_string(),
            trend: None,
            detail: if failed > 0 {
                format!("{failed} failed to prepare")
            } else {
                "Last 30 days".into()
            },
            tone: if failed > 0 { Tone::Warning } else { Tone::Accent },
            progress: None,
            spark: Some(&spark_starts),
        },
        KpiSpec {
            title: "Device Time",
            value: fmt_hours(used),
            trend: None,
            detail: avg_detail,
            tone: Tone::Accent,
            progress: None,
            spark: Some(&spark_busy),
        },
        KpiSpec {
            title: "Holders",
            value: ranked.len().to_string(),
            trend: None,
            detail: top_holder_detail,
            tone: Tone::Accent,
            progress: Some(top_ratio),
            spark: None,
        },
        KpiSpec {
            title: "Busy (30d)",
            value: fmt_share(busy_share),
            trend: None,
            detail: busy_detail,
            tone: Tone::Success,
            progress: Some(busy_share),
            spark: None,
        },
    ];

    let cols: [Rect; 4] = Layout::horizontal([
        Constraint::Ratio(1, 4),
        Constraint::Ratio(1, 4),
        Constraint::Ratio(1, 4),
        Constraint::Ratio(1, 4),
    ])
    .areas(area);
    for (rect, card) in cols.into_iter().zip(cards.iter()) {
        render_kpi_card(frame, rect, card, theme);
    }
}

fn render_active_lease(frame: &mut Frame<'_>, area: Rect, dev: &DeviceView, now: i64, theme: Theme) {
    let Some(by) = &dev.leased_by else {
        return;
    };
    let exp = dev
        .lease_expires_at
        .map_or_else(|| "–".into(), |t| format!("ends {}", fmt_relative(t, now)));
    let block = panel_block(format!(" Leased Now · {exp} "), false, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height == 0 {
        return;
    }
    let since = dev.lease_created_at.map_or_else(
        || "–".into(),
        |t| format!("{} ({})", fmt_date_time(t, now), fmt_duration((now - t).max(0))),
    );
    let line1 = Line::from(vec![
        Span::styled("Holder: ", theme.muted_style()),
        Span::styled(principal_label(by), theme.bold()),
        Span::styled("   Since: ", theme.muted_style()),
        Span::styled(since, theme.text()),
        Span::styled("   Lease: ", theme.muted_style()),
        Span::styled(dev.lease_id.as_deref().unwrap_or("–"), theme.muted_style()),
    ]);
    let line2 = Line::from(vec![
        Span::styled("Purpose: ", theme.muted_style()),
        Span::styled(dev.lease_purpose.as_deref().unwrap_or("No purpose given"), theme.text()),
    ]);
    frame.render_widget(Paragraph::new(vec![line1, line2]), inner);
}

fn render_leases_table(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let focused = matches!(state.detail.focus, DetailFocus::Leases);
    let block = panel_block(
        format!(" Leases (30d · {}) ", state.detail.leases_30d.len()),
        focused,
        theme,
    );
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height < 2 {
        return;
    }
    if state.detail.leases_30d.is_empty() {
        render_empty_state(frame, inner, "No leases in the last 30 days", "", Tone::Neutral, theme);
        return;
    }
    let header = Row::new(["Started", "Held By", "Purpose", "Status", "Duration"])
        .style(theme.bold())
        .height(1);
    let rows: Vec<Row<'_>> = state
        .detail
        .leases_30d
        .iter()
        .map(|l| {
            let (st_lbl, st_tone) = lease_status_badge(l.ended_at, l.end_reason.as_deref());
            let dur = if l.end_reason.as_deref() == Some("prepare-failed") {
                "–".into()
            } else {
                fmt_duration(lease_duration(l, now, false))
            };
            Row::new(vec![
                Cell::from(fmt_date_time(l.created_at, now)),
                Cell::from(truncate_str(principal_label(&l.principal), 16)),
                Cell::from(truncate_str(l.purpose.as_deref().unwrap_or("–"), 24)),
                Cell::from(Line::from(status_chip(st_lbl, st_tone, theme))),
                Cell::from(dur),
            ])
        })
        .collect();
    let widths = [
        Constraint::Length(14),
        Constraint::Length(16),
        Constraint::Min(12),
        Constraint::Length(11),
        Constraint::Length(9),
    ];
    let mut ts = TableState::default().with_selected(Some(
        state
            .detail
            .lease_selected
            .min(state.detail.leases_30d.len().saturating_sub(1)),
    ));
    let table = Table::new(rows, widths)
        .header(header)
        .row_highlight_style(theme.highlight_row())
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(table, inner, &mut ts);
}

fn render_activity(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let focused = matches!(state.detail.focus, DetailFocus::Activity);
    let block = panel_block(
        format!(" Activity ({}) ", state.detail.audit_recent.len()),
        focused,
        theme,
    );
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height == 0 {
        return;
    }
    if state.detail.audit_recent.is_empty() {
        render_empty_state(frame, inner, "No activity recorded yet", "", Tone::Neutral, theme);
        return;
    }
    let items: Vec<ListItem<'_>> = state
        .detail
        .audit_recent
        .iter()
        .map(|e| {
            let tone = audit_action_tone(&e.action);
            let detail = fmt_detail(e.detail.as_deref());
            ListItem::new(Line::from(vec![
                Span::styled(fmt_date_time(e.ts, now), theme.muted_style()),
                Span::raw(" "),
                status_chip(&e.action, tone, theme),
                Span::raw(" "),
                Span::styled(truncate_str(principal_label(&e.principal), 14), theme.text()),
                Span::styled(
                    if detail.is_empty() {
                        String::new()
                    } else {
                        format!(" · {detail}")
                    },
                    theme.muted_style(),
                ),
            ]))
        })
        .collect();
    let mut ls = ListState::default().with_selected(Some(
        state
            .detail
            .activity_selected
            .min(state.detail.audit_recent.len().saturating_sub(1)),
    ));
    let list = List::new(items)
        .highlight_style(theme.highlight_row())
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(list, inner, &mut ls);
}

fn render_specs(frame: &mut Frame<'_>, area: Rect, dev: &DeviceView, state: &AppState, theme: Theme) {
    let focused = matches!(state.detail.focus, DetailFocus::Specs);
    let block = panel_block(" Device Details ", focused, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height == 0 {
        return;
    }

    let mut lines = vec![
        kv("Name", &dev.info.name, theme),
        kv("Model", &dev.info.model, theme),
        kv("System", &os_label(dev.info.platform, &dev.info.os_version), theme),
        kv("Kind", dev.info.kind.as_str(), theme),
        kv("Driver", driver_label(dev.info.driver), theme),
        kv("Serial", &dev.info.serial, theme),
        kv("Agent", &dev.agent, theme),
        kv("Caps", &capabilities_summary(dev.info.capabilities), theme),
    ];
    if let Some(port) = dev.adb_port {
        lines.push(kv("ADB port", &port.to_string(), theme));
    }
    if let Some(cls) = &dev.info.class {
        lines.push(kv("Class", cls, theme));
    }
    if let Some(adv) = &dev.agent_device_version {
        lines.push(kv("agent-dev", adv, theme));
    }
    if !dev.info.tags.is_empty() {
        lines.push(kv("Tags", &dev.info.tags.join(", "), theme));
    }
    for (k, v) in &dev.info.props {
        if k == "udid" || k == "product" {
            continue;
        }
        lines.push(kv(&prop_label(k), &prop_value(k, v), theme));
    }
    if let Some(note) = &dev.info.detail {
        lines.push(kv("Note", note, theme));
    }

    let content_h = u16::try_from(lines.len()).unwrap_or(1).max(1);
    if content_h <= inner.height || inner.width < 4 || inner.height < 2 {
        frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
    } else {
        let content_w = inner.width.saturating_sub(1).max(1);
        let mut sv = ScrollView::new(Size::new(content_w, content_h));
        sv.render_widget(
            Paragraph::new(lines).wrap(Wrap { trim: true }),
            Rect::new(0, 0, content_w, content_h),
        );
        let max_off = content_h.saturating_sub(inner.height);
        let mut sv_state = ScrollViewState::with_offset(Position::new(0, state.detail.scroll_y.min(max_off)));
        frame.render_stateful_widget(sv, inner, &mut sv_state);
    }
}

fn render_top_holders(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let w = TimeWindow::of(Range::Days30, now);
    let ranked = top_holders_for_leases(&state.detail.leases_30d, w, now);
    let block = panel_block(format!(" Who Used It ({}) ", ranked.len()), false, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height == 0 {
        return;
    }
    if ranked.is_empty() {
        render_empty_state(frame, inner, "Nobody in the last 30 days", "", Tone::Neutral, theme);
        return;
    }
    let max_secs = ranked.first().map_or(1, |(_, s)| (*s).max(1));
    let bar_w = usize::from(inner.width.saturating_sub(26)).clamp(4, 18);
    let lines: Vec<Line<'_>> = ranked
        .iter()
        .take(usize::from(inner.height))
        .map(|(p, secs)| {
            Line::from(vec![
                Span::styled(format!("{:<14} ", truncate_str(principal_label(p), 14)), theme.text()),
                Span::styled(meter_bar(*secs, max_secs, bar_w), theme.tone_style(Tone::Accent)),
                Span::styled(format!(" {:>7}", fmt_hours(*secs)), theme.muted_style()),
            ])
        })
        .collect();
    frame.render_widget(Paragraph::new(lines), inner);
}

fn kv(k: &str, v: &str, theme: Theme) -> Line<'static> {
    Line::from(vec![
        Span::styled(format!("{k:<10} "), theme.muted_style()),
        Span::styled(v.to_string(), theme.text()),
    ])
}

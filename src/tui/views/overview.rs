//! Tab 1: Executive Overview (6 KPIs, 24h Utilization Chart, Recent Leases, Agents & Live Queue).

use std::collections::HashSet;

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::{List, ListItem, ListState, Paragraph};

use crate::proto::Platform;
use crate::tui::metrics::{
    Range, TimeWindow, availability, fmt_duration, fmt_hours, fmt_relative, fmt_trend, lease_status_badge, pct_change,
    platform_glyph, plural, principal_label, starts_per_bucket, truncate_str, usage_busy,
};
use crate::tui::state::{AppState, OverviewFocus, PlatformFilter};
use crate::tui::theme::{Theme, Tone};
use crate::tui::widgets::charts::render_utilization_chart;
use crate::tui::widgets::{KpiSpec, panel_block, render_empty_state, render_kpi_card, status_chip};

pub fn render(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    if area.width < 10 || area.height < 6 {
        return;
    }

    let kpi_h: u16 = if area.width >= 100 {
        5
    } else if area.height >= 18 {
        10
    } else {
        4
    };
    let [scope_area, kpi_area, body_area] =
        Layout::vertical([Constraint::Length(1), Constraint::Length(kpi_h), Constraint::Min(1)]).areas(area);

    render_scope_bar(frame, scope_area, state, theme);
    render_kpis(frame, kpi_area, state, now, theme);

    if body_area.width >= 96 {
        let [left, right] =
            Layout::horizontal([Constraint::Percentage(58), Constraint::Percentage(42)]).areas(body_area);
        render_left_chart(frame, left, state, now, theme);
        render_right_column(frame, right, state, now, theme);
    } else if body_area.height >= 12 {
        let [top, bottom] = Layout::vertical([Constraint::Percentage(48), Constraint::Percentage(52)]).areas(body_area);
        render_left_chart(frame, top, state, now, theme);
        render_right_column(frame, bottom, state, now, theme);
    } else {
        render_right_column(frame, body_area, state, now, theme);
    }
}

fn render_scope_bar(frame: &mut Frame<'_>, area: Rect, state: &AppState, theme: Theme) {
    let shown = state.overview_devices();
    let agents = state.all_agent_ids();
    let mut spans = vec![Span::styled(
        format!(
            " {} on {} ",
            plural(shown.len(), "device", "devices"),
            plural(
                if state.overview.agent.is_some() {
                    1
                } else {
                    agents.len()
                },
                "agent",
                "agents"
            )
        ),
        theme.bold(),
    )];
    if state.overview.platform != PlatformFilter::All {
        spans.push(Span::styled(
            format!(" [platform:{}] ", state.overview.platform.label()),
            theme.chip_style(Tone::Accent),
        ));
    }
    if let Some(a) = &state.overview.agent {
        spans.push(Span::styled(format!(" [agent:{a}] "), theme.chip_style(Tone::Accent)));
    }
    if !state.data.queue.waiting.is_empty() {
        spans.push(Span::styled(
            format!(" · {} queued ", state.data.queue.waiting.len()),
            theme.chip_style(Tone::Warning),
        ));
    }
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

#[expect(clippy::cast_precision_loss, reason = "KPI progress ratio")]
fn render_kpis(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let shown = state.overview_devices();
    let total = shown.len();
    let in_use: Vec<_> = shown.iter().filter(|d| d.leased_by.is_some()).collect();
    let free: Vec<_> = shown
        .iter()
        .filter(|d| availability(d) == crate::tui::metrics::Availability::Free)
        .collect();
    let attention: Vec<_> = shown.iter().filter(|d| availability(d).needs_attention()).collect();

    let free_a = free.iter().filter(|d| d.info.platform == Platform::Android).count();
    let free_i = free.iter().filter(|d| d.info.platform == Platform::Ios).count();

    let mut holders_now: Vec<&str> = in_use
        .iter()
        .filter_map(|d| d.leased_by.as_deref().map(principal_label))
        .collect();
    holders_now.sort_unstable();
    holders_now.dedup();
    let in_use_detail = if holders_now.is_empty() {
        "Nobody holds a device".into()
    } else {
        holders_now.join(" · ")
    };

    let labels = state.device_labels();
    let attention_detail = if attention.is_empty() {
        "All reachable".into()
    } else {
        attention
            .iter()
            .take(2)
            .map(|d| {
                let lbl = labels.get(&d.info.id).map_or(d.info.name.as_str(), String::as_str);
                format!("{lbl}: {}", availability(d).label())
            })
            .collect::<Vec<_>>()
            .join(" · ")
    };

    let day = TimeWindow::of(Range::Day24h, now);
    let recent = state.overview_recent_leases();
    let recent_owned: Vec<_> = recent.iter().map(|l| (*l).clone()).collect();
    let spark_starts = starts_per_bucket(&recent_owned, day, 24);
    let recent_holders: HashSet<&str> = recent.iter().map(|l| l.principal.as_str()).collect();
    let recent_failed = recent
        .iter()
        .filter(|l| l.end_reason.as_deref() == Some("prepare-failed"))
        .count();

    let u = state.data.usage_24h.as_ref();
    let u_prev = state.data.usage_24h_prev.as_ref();
    let spark_busy = u.map_or_default(usage_busy);

    let lease_trend = u
        .and_then(|cur| pct_change(i64::from(cur.totals.leases), u_prev.map(|p| i64::from(p.totals.leases))))
        .map(|d| (fmt_trend(d), if d >= 0.0 { Tone::Success } else { Tone::Warning }));
    let time_trend = u
        .and_then(|cur| pct_change(cur.totals.seconds, u_prev.map(|p| p.totals.seconds)))
        .map(|d| (fmt_trend(d), if d >= 0.0 { Tone::Success } else { Tone::Warning }));

    let busiest_detail = u.and_then(|cur| cur.devices.first()).map_or_else(
        || "No device time yet".into(),
        |b| {
            let lbl = labels.get(&b.device_id).map_or(b.device_id.as_str(), String::as_str);
            format!("Busiest: {lbl}")
        },
    );

    let all_agents = state.all_agent_ids();
    let online_agents = state.data.status.as_ref().map_or(0, |s| s.agents.len());
    let drained_agents = state
        .data
        .status
        .as_ref()
        .map_or(0, |s| s.agents.iter().filter(|a| a.drained).count());
    let queue_len = state.data.status.as_ref().map_or(0, |s| s.queue);
    let agents_detail = state.data.status.as_ref().map_or_else(
        || "Waiting for hub…".into(),
        |s| {
            let vl = match &s.victorialogs {
                Some(v) if v.backlog > 0 => format!("VL:{} pending", v.backlog),
                Some(_) => "VL synced".into(),
                None => "local audit".into(),
            };
            if drained_agents > 0 {
                format!("{drained_agents} drained · Q:{queue_len} · {vl}")
            } else {
                format!("Q:{queue_len} · {vl}")
            }
        },
    );

    let ratio = |n: usize| if total == 0 { 0.0 } else { n as f64 / total as f64 };
    let agent_ratio = if all_agents.is_empty() {
        0.0
    } else {
        online_agents as f64 / all_agents.len() as f64
    };

    let cards = [
        KpiSpec {
            title: "In Use",
            value: format!("{} / {total}", in_use.len()),
            trend: None,
            detail: in_use_detail,
            tone: Tone::Accent,
            progress: Some(ratio(in_use.len())),
            spark: None,
        },
        KpiSpec {
            title: "Free Now",
            value: free.len().to_string(),
            trend: None,
            detail: format!("{free_a} Android · {free_i} iOS"),
            tone: Tone::Success,
            progress: Some(ratio(free.len())),
            spark: None,
        },
        KpiSpec {
            title: "Needs a Look",
            value: attention.len().to_string(),
            trend: None,
            detail: attention_detail,
            tone: if attention.is_empty() {
                Tone::Success
            } else {
                Tone::Danger
            },
            progress: Some(ratio(attention.len())),
            spark: None,
        },
        KpiSpec {
            title: "Leases (24h)",
            value: recent.len().to_string(),
            trend: lease_trend,
            detail: format!(
                "{}{}",
                plural(recent_holders.len(), "holder", "holders"),
                if recent_failed > 0 {
                    format!(" · {recent_failed} failed")
                } else {
                    String::new()
                }
            ),
            tone: Tone::Accent,
            progress: None,
            spark: Some(&spark_starts),
        },
        KpiSpec {
            title: "Device Time (24h)",
            value: u.map_or_else(|| "…".into(), |cur| fmt_hours(cur.totals.seconds)),
            trend: time_trend,
            detail: busiest_detail,
            tone: Tone::Accent,
            progress: None,
            spark: Some(&spark_busy),
        },
        KpiSpec {
            title: "Agents Online",
            value: format!("{online_agents} / {}", all_agents.len()),
            trend: None,
            detail: agents_detail,
            tone: if online_agents < all_agents.len() {
                Tone::Warning
            } else {
                Tone::Success
            },
            progress: Some(agent_ratio),
            spark: None,
        },
    ];

    if area.width >= 100 {
        let cols: [Rect; 6] = Layout::horizontal([
            Constraint::Ratio(1, 6),
            Constraint::Ratio(1, 6),
            Constraint::Ratio(1, 6),
            Constraint::Ratio(1, 6),
            Constraint::Ratio(1, 6),
            Constraint::Ratio(1, 6),
        ])
        .areas(area);
        for (rect, card) in cols.into_iter().zip(cards.iter()) {
            render_kpi_card(frame, rect, card, theme);
        }
    } else if area.height >= 8 {
        let [row0, row1] = Layout::vertical([Constraint::Percentage(50), Constraint::Percentage(50)]).areas(area);
        let top_cols: [Rect; 3] = Layout::horizontal([
            Constraint::Ratio(1, 3),
            Constraint::Ratio(1, 3),
            Constraint::Ratio(1, 3),
        ])
        .areas(row0);
        let bot_cols: [Rect; 3] = Layout::horizontal([
            Constraint::Ratio(1, 3),
            Constraint::Ratio(1, 3),
            Constraint::Ratio(1, 3),
        ])
        .areas(row1);
        for (rect, card) in top_cols.into_iter().chain(bot_cols).zip(cards.iter()) {
            render_kpi_card(frame, rect, card, theme);
        }
    } else {
        let cols: [Rect; 3] = Layout::horizontal([
            Constraint::Ratio(1, 3),
            Constraint::Ratio(1, 3),
            Constraint::Ratio(1, 3),
        ])
        .areas(area);
        for (rect, card) in cols.into_iter().zip(cards.iter().take(3)) {
            render_kpi_card(frame, rect, card, theme);
        }
    }
}

fn render_left_chart(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let android_n = state
        .data
        .devices
        .iter()
        .filter(|d| d.info.platform == Platform::Android)
        .count();
    let ios_n = state
        .data
        .devices
        .iter()
        .filter(|d| d.info.platform == Platform::Ios)
        .count();
    render_utilization_chart(
        frame,
        area,
        "Devices in Use (24h)",
        state.data.usage_24h.as_ref(),
        android_n,
        ios_n,
        now,
        theme,
    );
}

fn render_right_column(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let has_queue = !state.data.queue.waiting.is_empty();
    if has_queue && area.height >= 12 {
        let [recent_area, queue_area, agents_area] = Layout::vertical([
            Constraint::Percentage(50),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
        ])
        .areas(area);
        render_recent_leases(frame, recent_area, state, now, theme);
        render_queue_panel(frame, queue_area, state, now, theme);
        render_agents_panel(frame, agents_area, state, theme);
    } else if area.height >= 8 {
        let [recent_area, agents_area] =
            Layout::vertical([Constraint::Percentage(62), Constraint::Percentage(38)]).areas(area);
        render_recent_leases(frame, recent_area, state, now, theme);
        render_agents_panel(frame, agents_area, state, theme);
    } else {
        render_recent_leases(frame, area, state, now, theme);
    }
}

fn render_recent_leases(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let focused = matches!(state.overview.focus, OverviewFocus::RecentLeases);
    let recent = state.overview_recent_leases();
    let block = panel_block(format!(" Recent Leases (24h · {}) ", recent.len()), focused, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 4 || inner.height == 0 {
        return;
    }
    if recent.is_empty() {
        render_empty_state(frame, inner, "No leases in the last 24h", "", Tone::Neutral, theme);
        return;
    }
    let labels = state.device_labels();
    let items: Vec<ListItem<'_>> = recent
        .iter()
        .map(|l| {
            let lbl = labels.get(&l.device_id).map_or(l.device_name.as_str(), String::as_str);
            let (st_label, st_tone) = lease_status_badge(l.ended_at, l.end_reason.as_deref());
            let held = if l.end_reason.as_deref() == Some("prepare-failed") {
                "no device".into()
            } else {
                fmt_duration((l.ended_at.unwrap_or(now) - l.created_at).max(0))
            };
            let line = Line::from(vec![
                Span::styled(platform_glyph(l.platform), theme.platform_style(l.platform)),
                Span::raw(" "),
                Span::styled(truncate_str(lbl, 18), theme.bold()),
                Span::raw(" "),
                Span::styled(truncate_str(principal_label(&l.principal), 14), theme.text()),
                Span::raw(" "),
                status_chip(st_label, st_tone, theme),
                Span::styled(
                    format!(" {} · {held}", fmt_relative(l.created_at, now)),
                    theme.muted_style(),
                ),
            ]);
            ListItem::new(line)
        })
        .collect();
    let mut ls = ListState::default().with_selected(Some(state.overview.recent_selected.min(items.len() - 1)));
    let list = List::new(items)
        .highlight_style(theme.highlight_row())
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(list, inner, &mut ls);
}

fn render_queue_panel(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let focused = matches!(state.overview.focus, OverviewFocus::Queue);
    let waiting = &state.data.queue.waiting;
    let block = panel_block(format!(" Waiting Queue ({}) ", waiting.len()), focused, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 4 || inner.height == 0 {
        return;
    }
    let items: Vec<ListItem<'_>> = waiting
        .iter()
        .map(|q| {
            let target = q
                .device
                .as_deref()
                .or(q.model.as_deref())
                .or(q.platform.as_deref())
                .unwrap_or("any");
            let reason = q.reasons.first().map_or("waiting for free slot", String::as_str);
            let waited = fmt_duration((now - q.queued_at).max(0));
            ListItem::new(Line::from(vec![
                Span::styled(truncate_str(principal_label(&q.principal), 14), theme.bold()),
                Span::styled(format!(" ({target}, {waited}) "), theme.tone_style(Tone::Warning)),
                Span::styled(
                    truncate_str(reason, usize::from(inner.width.saturating_sub(24))),
                    theme.muted_style(),
                ),
            ]))
        })
        .collect();
    let mut ls = ListState::default()
        .with_selected((!items.is_empty()).then(|| state.overview.queue_selected.min(items.len().saturating_sub(1))));
    let list = List::new(items)
        .highlight_style(theme.highlight_row())
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(list, inner, &mut ls);
}

fn render_agents_panel(frame: &mut Frame<'_>, area: Rect, state: &AppState, theme: Theme) {
    let focused = matches!(state.overview.focus, OverviewFocus::Agents);
    let all_ids = state.all_agent_ids();
    let block = panel_block(format!(" Agents ({}) ", all_ids.len()), focused, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 4 || inner.height == 0 {
        return;
    }
    if all_ids.is_empty() {
        render_empty_state(frame, inner, "No agents connected", "", Tone::Neutral, theme);
        return;
    }
    let items: Vec<ListItem<'_>> = all_ids
        .iter()
        .map(|id| {
            let live = state
                .data
                .status
                .as_ref()
                .and_then(|s| s.agents.iter().find(|a| a.id == *id));
            let count = state.data.devices.iter().filter(|d| d.agent == *id).count();
            let spans = if let Some(a) = live {
                let ad = a
                    .agent_device_version
                    .as_deref()
                    .map_or_else(String::new, |v| format!(" · ad {v}"));
                let dot_tone = if a.drained { Tone::Warning } else { Tone::Success };
                let mut row = vec![
                    Span::styled("●", theme.tone_style(dot_tone)),
                    Span::raw(" "),
                    Span::styled(id.as_str(), theme.bold()),
                ];
                if a.drained {
                    row.push(Span::raw(" "));
                    row.push(status_chip("DRAINED", Tone::Warning, theme));
                    if let Some(note) = a.drain_note.as_deref().map(str::trim).filter(|s| !s.is_empty())
                        && inner.width >= 30
                    {
                        let max_note = usize::from(inner.width.saturating_sub(24)).clamp(8, 28);
                        row.push(Span::styled(
                            format!(" ({})", truncate_str(note, max_note)),
                            theme.tone_style(Tone::Warning),
                        ));
                    }
                }
                row.push(Span::styled(
                    format!("  {} · {count} dev{ad}", a.hostname),
                    theme.muted_style(),
                ));
                row
            } else {
                vec![
                    Span::styled("○", theme.tone_style(Tone::Danger)),
                    Span::raw(" "),
                    Span::styled(id.as_str(), theme.bold()),
                    Span::styled(format!("  offline · {count} dev"), theme.muted_style()),
                ]
            };
            ListItem::new(Line::from(spans))
        })
        .collect();
    let mut ls = ListState::default().with_selected(Some(state.overview.agent_selected.min(items.len() - 1)));
    let list = List::new(items)
        .highlight_style(theme.highlight_row())
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(list, inner, &mut ls);
}

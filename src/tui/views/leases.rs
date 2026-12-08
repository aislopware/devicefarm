//! Tab 3: Leases & Gantt Timeline (range switcher, 4 KPIs, live queue, filters, Table / Timeline / Split).

use std::collections::HashSet;

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Cell, Paragraph, Row, Table, TableState};

use crate::proto::LeaseView;
use crate::tui::metrics::{
    Range, TimeWindow, busy_per_bucket, fmt_date_time, fmt_duration, fmt_hours, fmt_percent, fmt_trend, lease_duration,
    lease_status_badge, pct_change, platform_glyph, plural, principal_label, starts_per_bucket, truncate_str,
};
use crate::tui::state::{AppState, InputMode, LeasesViewMode};
use crate::tui::theme::{Theme, Tone};
use crate::tui::widgets::timeline::LeaseTimeline;
use crate::tui::widgets::{KpiSpec, panel_block, render_empty_state, render_kpi_card, status_chip};

pub fn render(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    if area.width < 10 || area.height < 6 {
        return;
    }

    let kpi_h: u16 = if area.height >= 16 { 5 } else { 0 };
    let queue_h: u16 = if !state.data.queue.waiting.is_empty() && area.height >= 18 {
        2
    } else {
        0
    };

    let [bar_area, kpi_area, queue_area, filter_area, main_area, summary_area] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(kpi_h),
        Constraint::Length(queue_h),
        Constraint::Length(1),
        Constraint::Min(3),
        Constraint::Length(1),
    ])
    .areas(area);

    render_range_bar(frame, bar_area, state, theme);
    if kpi_h > 0 {
        render_kpis(frame, kpi_area, state, now, theme);
    }
    if queue_h > 0 {
        render_queue_strip(frame, queue_area, state, now, theme);
    }
    render_filter_bar(frame, filter_area, state, theme);

    let rows = state.filtered_leases();
    let effective_mode = if matches!(state.leases.view, LeasesViewMode::Split) && main_area.height < 16 {
        LeasesViewMode::Table
    } else {
        state.leases.view
    };

    match effective_mode {
        LeasesViewMode::Table => render_table(frame, main_area, &rows, state, now, theme),
        LeasesViewMode::Timeline => render_timeline(frame, main_area, state, now, theme),
        LeasesViewMode::Split => {
            let [top, bot] =
                Layout::vertical([Constraint::Percentage(46), Constraint::Percentage(54)]).areas(main_area);
            render_timeline(frame, top, state, now, theme);
            render_table(frame, bot, &rows, state, now, theme);
        }
    }

    render_summary(frame, summary_area, &rows, now, theme);
}

fn render_range_bar(frame: &mut Frame<'_>, area: Rect, state: &AppState, theme: Theme) {
    let mut spans = vec![Span::styled(" Range: ", theme.muted_style())];
    for r in Range::ALL {
        let style = if r == state.leases.range {
            theme.tab_active()
        } else {
            theme.muted_style()
        };
        spans.push(Span::styled(format!(" {} ", r.short_label()), style));
    }
    spans.push(Span::styled("  │ View: ", theme.muted_style()));
    spans.push(Span::styled(state.leases.view.label(), theme.chip_style(Tone::Accent)));
    spans.push(Span::styled("  │ Scope: ", theme.muted_style()));
    spans.push(Span::styled(state.leases.scope.label(), theme.text()));
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

#[expect(clippy::cast_precision_loss, reason = "failed lease ratio")]
fn render_kpis(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let all = &state.data.leases_tab;
    let w = TimeWindow::of(state.leases.range, now);
    let n = state.leases.range.spark_buckets();
    let active = all.iter().filter(|l| l.ended_at.is_none()).count();
    let failed = all
        .iter()
        .filter(|l| l.end_reason.as_deref() == Some("prepare-failed"))
        .count();
    let holders: HashSet<&str> = all.iter().map(|l| l.principal.as_str()).collect();
    let served: Vec<&LeaseView> = all
        .iter()
        .filter(|l| l.end_reason.as_deref() != Some("prepare-failed"))
        .collect();
    let avg_txt = if served.is_empty() {
        "No leases".into()
    } else {
        let total_dur: i64 = served.iter().map(|l| lease_duration(l, now, true)).sum();
        format!("{} avg/lease", fmt_duration(total_dur / (served.len() as i64)))
    };

    let u = state.data.usage_tab.as_ref();
    let prev = state.data.usage_tab_prev.as_ref();
    let lease_trend = u
        .and_then(|cur| pct_change(i64::from(cur.totals.leases), prev.map(|p| i64::from(p.totals.leases))))
        .map(|d| (fmt_trend(d), if d >= 0.0 { Tone::Success } else { Tone::Warning }));
    let time_trend = u
        .and_then(|cur| pct_change(cur.totals.seconds, prev.map(|p| p.totals.seconds)))
        .map(|d| (fmt_trend(d), if d >= 0.0 { Tone::Success } else { Tone::Warning }));
    let holder_trend = u
        .and_then(|_| pct_change(holders.len() as i64, prev.map(|p| i64::from(p.totals.principals))))
        .map(|d| (fmt_trend(d), if d >= 0.0 { Tone::Success } else { Tone::Warning }));

    let top_holder = u.and_then(|cur| cur.principals.first()).map_or_else(
        || "Nobody yet".into(),
        |p| format!("Most: {}, {}", principal_label(&p.principal), fmt_hours(p.seconds)),
    );

    let spark_starts = starts_per_bucket(all, w, n);
    let spark_busy = busy_per_bucket(all, w, n, now);
    let fail_ratio = if all.is_empty() {
        0.0
    } else {
        failed as f64 / all.len() as f64
    };

    let cards = [
        KpiSpec {
            title: "Leases",
            value: all.len().to_string(),
            trend: lease_trend,
            detail: format!(
                "{}{}",
                state.leases.range.long_label(),
                if active > 0 {
                    format!(" · {active} active")
                } else {
                    String::new()
                }
            ),
            tone: Tone::Accent,
            progress: None,
            spark: Some(&spark_starts),
        },
        KpiSpec {
            title: "Device Time",
            value: u.map_or_else(|| "…".into(), |cur| fmt_hours(cur.totals.seconds)),
            trend: time_trend,
            detail: avg_txt,
            tone: Tone::Accent,
            progress: None,
            spark: Some(&spark_busy),
        },
        KpiSpec {
            title: "Holders",
            value: holders.len().to_string(),
            trend: holder_trend,
            detail: top_holder,
            tone: Tone::Accent,
            progress: None,
            spark: None,
        },
        KpiSpec {
            title: "Failed Prepare",
            value: failed.to_string(),
            trend: None,
            detail: if all.is_empty() {
                "No leases".into()
            } else {
                format!("{} of leases failed", fmt_percent(fail_ratio))
            },
            tone: if failed > 0 { Tone::Danger } else { Tone::Success },
            progress: Some(fail_ratio),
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

fn render_queue_strip(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let lines: Vec<Line<'_>> = state
        .data
        .queue
        .waiting
        .iter()
        .take(usize::from(area.height))
        .map(|q| {
            let reason = q.reasons.first().map_or("waiting for free slot", String::as_str);
            let target = q
                .device
                .as_deref()
                .or(q.model.as_deref())
                .or(q.platform.as_deref())
                .unwrap_or("any");
            Line::from(vec![
                Span::styled(" QUEUED ", theme.chip_style(Tone::Warning)),
                Span::styled(
                    format!(
                        " {} ({target}, {}): ",
                        principal_label(&q.principal),
                        fmt_duration((now - q.queued_at).max(0))
                    ),
                    theme.text(),
                ),
                Span::styled(
                    truncate_str(reason, usize::from(area.width.saturating_sub(36))),
                    theme.muted_style(),
                ),
            ])
        })
        .collect();
    frame.render_widget(Paragraph::new(lines), area);
}

fn render_filter_bar(frame: &mut Frame<'_>, area: Rect, state: &AppState, theme: Theme) {
    let searching = matches!(state.input_mode, InputMode::Search);
    let mut spans = vec![Span::styled(
        if searching { " / " } else { " Search: " },
        if searching {
            theme.chip_style(Tone::Accent)
        } else {
            theme.muted_style()
        },
    )];
    let search_line = state
        .leases
        .search
        .display_line("holder, purpose, device, lease id…", searching, theme);
    spans.extend(search_line.spans);
    spans.push(Span::styled("  │ Status: ", theme.muted_style()));
    spans.push(Span::styled(state.leases.status.label(), theme.text()));
    if let Some(pinned) = &state.leases.pinned_lease {
        spans.push(Span::styled(
            format!("  [lease:{} · c to clear]", truncate_str(pinned, 10)),
            theme.chip_style(Tone::Accent),
        ));
    }
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn render_table(frame: &mut Frame<'_>, area: Rect, rows: &[&LeaseView], state: &AppState, now: i64, theme: Theme) {
    let block = panel_block(format!(" Leases ({}) ", rows.len()), true, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height < 2 {
        return;
    }
    if rows.is_empty() {
        render_empty_state(
            frame,
            inner,
            "No leases match",
            "Try a wider range (]) or clear filters (c).",
            Tone::Neutral,
            theme,
        );
        return;
    }

    let labels = state.device_labels();
    let compact = inner.width < 92;
    let header = if compact {
        Row::new(["Started", "Device", "Holder", "Status"]).style(theme.bold())
    } else {
        Row::new(["Started", "Device", "Lease", "Held By", "Purpose", "Status", "Duration"]).style(theme.bold())
    };

    let table_rows: Vec<Row<'_>> = rows
        .iter()
        .map(|l| {
            let lbl = labels.get(&l.device_id).map_or(l.device_name.as_str(), String::as_str);
            let dev_cell = Line::from(vec![
                Span::styled(platform_glyph(l.platform), theme.platform_style(l.platform)),
                Span::raw(" "),
                Span::styled(truncate_str(lbl, 22), theme.text()),
            ]);
            let (st_lbl, st_tone) = lease_status_badge(l.ended_at, l.end_reason.as_deref());
            let status_cell = Line::from(status_chip(st_lbl, st_tone, theme));
            if compact {
                Row::new(vec![
                    Cell::from(fmt_date_time(l.created_at, now)),
                    Cell::from(dev_cell),
                    Cell::from(truncate_str(principal_label(&l.principal), 14)),
                    Cell::from(status_cell),
                ])
            } else {
                let mut purp = l.purpose.clone().unwrap_or_else(|| "–".into());
                if l.sticky_hit {
                    purp.push_str(" [sticky]");
                }
                let dur = if l.end_reason.as_deref() == Some("prepare-failed") {
                    "–".into()
                } else {
                    fmt_duration(lease_duration(l, now, false))
                };
                Row::new(vec![
                    Cell::from(fmt_date_time(l.created_at, now)),
                    Cell::from(dev_cell),
                    Cell::from(truncate_str(&l.id, 12)).style(theme.muted_style()),
                    Cell::from(truncate_str(principal_label(&l.principal), 16)),
                    Cell::from(truncate_str(&purp, 28)),
                    Cell::from(status_cell),
                    Cell::from(dur),
                ])
            }
        })
        .collect();

    let widths: Vec<Constraint> = if compact {
        vec![
            Constraint::Length(14),
            Constraint::Min(18),
            Constraint::Length(14),
            Constraint::Length(11),
        ]
    } else {
        vec![
            Constraint::Length(14),
            Constraint::Min(20),
            Constraint::Length(12),
            Constraint::Length(16),
            Constraint::Min(18),
            Constraint::Length(11),
            Constraint::Length(9),
        ]
    };

    let mut ts = TableState::default().with_selected(Some(state.leases.selected.min(rows.len().saturating_sub(1))));
    let table = Table::new(table_rows, widths)
        .header(header)
        .row_highlight_style(theme.highlight_row())
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(table, inner, &mut ts);
}

fn render_timeline(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let block = panel_block(
        format!(
            " Lease Timeline ({}) · j/k device · h/l lease ",
            state.leases.range.short_label()
        ),
        true,
        theme,
    );
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 16 || inner.height < 3 {
        return;
    }
    let labels = state.device_labels();
    let window = TimeWindow::of(state.leases.range, now);
    let visible_rows = usize::from(inner.height.saturating_sub(2)).max(1);
    let selected_dev = state
        .leases
        .timeline_device
        .min(state.data.devices.len().saturating_sub(1));
    let scroll_row = if selected_dev >= visible_rows {
        selected_dev.saturating_sub(visible_rows.saturating_sub(1))
    } else {
        0
    };
    let timeline = LeaseTimeline {
        devices: &state.data.devices,
        labels: &labels,
        leases: &state.data.leases_tab,
        window,
        now,
        selected_device: selected_dev,
        selected_lease_idx: state.leases.timeline_lease,
        scroll_row,
        theme,
    };
    frame.render_widget(timeline, inner);
}

fn render_summary(frame: &mut Frame<'_>, area: Rect, rows: &[&LeaseView], now: i64, theme: Theme) {
    let secs: i64 = rows.iter().map(|l| lease_duration(l, now, true)).sum();
    let holders: HashSet<&str> = rows.iter().map(|l| l.principal.as_str()).collect();
    let sticky = rows.iter().filter(|l| l.sticky_hit).count();
    let txt = format!(
        " {} · {} device time · {} · {sticky} sticky",
        plural(rows.len(), "lease", "leases"),
        fmt_hours(secs),
        plural(holders.len(), "holder", "holders"),
    );
    frame.render_widget(Paragraph::new(Span::styled(txt, theme.muted_style())), area);
}

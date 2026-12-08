//! Tab 4: Usage Analytics Dashboard (4 KPIs, Utilization + By Platform, Bar Charts, Top Holders & Busiest Devices).
//!
//! Uses `tui_scrollview::ScrollView` so all sections stay readable even on compact `80x24` terminals.

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect, Size};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Cell, Gauge, Paragraph, Row, Table, TableState};
use tui_scrollview::{ScrollView, ScrollViewState};

use crate::proto::Platform;
use crate::tui::metrics::{
    PrincipalKind, Range, TimeWindow, busy_per_bucket, duration_histogram, fmt_duration, fmt_hours, fmt_percent,
    fmt_relative, fmt_share, fmt_trend, leases_per_bar, median_duration, pct_change, platform_glyph, platform_label,
    plural, principal_kind, principal_label, starts_per_bucket, truncate_str, usage_busy,
};
use crate::tui::state::{AppState, UsageFocus};
use crate::tui::theme::{Theme, Tone};
use crate::tui::widgets::charts::{render_duration_bar_chart, render_leases_bar_chart, render_utilization_chart};
use crate::tui::widgets::{KpiSpec, meter_bar, panel_block, render_empty_state, render_kpi_card};

pub fn render(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    if area.width < 10 || area.height < 6 {
        return;
    }

    let [bar_area, kpi_area, body_area] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(if area.height >= 16 { 5 } else { 0 }),
        Constraint::Min(3),
    ])
    .areas(area);

    render_range_bar(frame, bar_area, state, theme);
    if kpi_area.height > 0 {
        render_kpis(frame, kpi_area, state, now, theme);
    }

    match state.usage.focus {
        UsageFocus::Overview => render_charts_viewport(frame, body_area, state, now, theme),
        UsageFocus::TopHolders | UsageFocus::BusiestDevices => {
            render_rankings_split(frame, body_area, state, now, theme);
        }
    }
}

fn render_range_bar(frame: &mut Frame<'_>, area: Rect, state: &AppState, theme: Theme) {
    let mut spans = vec![Span::styled(" Range: ", theme.muted_style())];
    for r in Range::ALL {
        let style = if r == state.usage.range {
            theme.tab_active()
        } else {
            theme.muted_style()
        };
        spans.push(Span::styled(format!(" {} ", r.short_label()), style));
    }
    spans.push(Span::styled("  │ Section (Tab): ", theme.muted_style()));
    let sec_lbl = match state.usage.focus {
        UsageFocus::Overview => "Charts",
        UsageFocus::TopHolders => "Top Holders",
        UsageFocus::BusiestDevices => "Busiest Devices",
    };
    spans.push(Span::styled(sec_lbl, theme.chip_style(Tone::Accent)));
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn render_kpis(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let w = TimeWindow::of(state.usage.range, now);
    let n = state.usage.range.spark_buckets();
    let list = &state.data.leases_tab;
    let u = state.data.usage_tab.as_ref();
    let prev = state.data.usage_tab_prev.as_ref();

    let spark_busy_u = u.map_or_default(usage_busy);
    let spark_starts = starts_per_bucket(list, w, n);
    let spark_busy_l = busy_per_bucket(list, w, n, now);

    let time_trend = u
        .and_then(|cur| pct_change(cur.totals.seconds, prev.map(|p| p.totals.seconds)))
        .map(|d| (fmt_trend(d), if d >= 0.0 { Tone::Success } else { Tone::Warning }));
    let lease_trend = u
        .and_then(|cur| pct_change(i64::from(cur.totals.leases), prev.map(|p| i64::from(p.totals.leases))))
        .map(|d| (fmt_trend(d), if d >= 0.0 { Tone::Success } else { Tone::Warning }));
    let holder_trend = u
        .and_then(|cur| {
            pct_change(
                i64::from(cur.totals.principals),
                prev.map(|p| i64::from(p.totals.principals)),
            )
        })
        .map(|d| (fmt_trend(d), if d >= 0.0 { Tone::Success } else { Tone::Warning }));

    let holders_detail = u.map_or_else(
        || "…".into(),
        |cur| {
            let ci = cur
                .principals
                .iter()
                .filter(|p| principal_kind(&p.principal) == PrincipalKind::Ci)
                .count();
            let people = cur.principals.len().saturating_sub(ci);
            format!(
                "{} · {}",
                plural(ci, "CI token", "CI tokens"),
                plural(people, "person", "people")
            )
        },
    );

    let sticky = u.map_or(0.0, |cur| {
        if cur.totals.leases == 0 {
            0.0
        } else {
            f64::from(cur.totals.sticky_hits) / f64::from(cur.totals.leases)
        }
    });

    let cards = [
        KpiSpec {
            title: "Device Time",
            value: u.map_or_else(|| "…".into(), |cur| fmt_hours(cur.totals.seconds)),
            trend: time_trend,
            detail: state.usage.range.long_label().into(),
            tone: Tone::Accent,
            progress: None,
            spark: Some(&spark_busy_u),
        },
        KpiSpec {
            title: "Leases",
            value: u.map_or_else(|| "…".into(), |cur| cur.totals.leases.to_string()),
            trend: lease_trend,
            detail: u.map_or_else(
                || "…".into(),
                |cur| {
                    if cur.totals.failed > 0 {
                        format!("{} failed to prepare", cur.totals.failed)
                    } else {
                        "None failed".into()
                    }
                },
            ),
            tone: Tone::Accent,
            progress: None,
            spark: Some(&spark_starts),
        },
        KpiSpec {
            title: "Holders",
            value: u.map_or_else(|| "…".into(), |cur| cur.totals.principals.to_string()),
            trend: holder_trend,
            detail: holders_detail,
            tone: Tone::Accent,
            progress: None,
            spark: Some(&spark_busy_l),
        },
        KpiSpec {
            title: "Same Device",
            value: u.map_or_else(
                || "…".into(),
                |cur| {
                    if cur.totals.leases == 0 {
                        "–".into()
                    } else {
                        fmt_percent(sticky)
                    }
                },
            ),
            trend: None,
            detail: "Sticky hit rate".into(),
            tone: Tone::Success,
            progress: Some(sticky),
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

fn render_charts_viewport(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    if area.width < 12 || area.height < 6 {
        return;
    }

    // If tall enough (>= 22 rows), draw charts directly; on compact viewports use ScrollView.
    if area.height >= 22 {
        let [top_row, bot_row] = Layout::vertical([Constraint::Percentage(52), Constraint::Percentage(48)]).areas(area);
        render_util_and_platform(frame, top_row, state, now, theme);
        render_distributions(frame, bot_row, state, now, theme);
        return;
    }

    // Compact terminal: render a virtual scrollable summary canvas via tui_scrollview.
    let content_w = area.width.saturating_sub(1).max(1);
    let content_h: u16 = 28;
    let mut sv = ScrollView::new(Size::new(content_w, content_h));
    let [p_area, l_area, d_area] =
        Layout::vertical([Constraint::Length(8), Constraint::Length(10), Constraint::Length(10)])
            .areas(Rect::new(0, 0, content_w, content_h));

    // Render platform breakdown + textual summary inside ScrollView buffer.
    let platform_lines = build_platform_lines(state, theme);
    let p_block = panel_block(" By Platform ", false, theme);
    let p_inner = p_block.inner(p_area);
    sv.render_widget(p_block, p_area);
    sv.render_widget(Paragraph::new(platform_lines), p_inner);

    let dur_lines = build_duration_lines(state, now, theme);
    let d_block = panel_block(" Lease Duration Distribution ", false, theme);
    let d_inner = d_block.inner(d_area);
    sv.render_widget(d_block, d_area);
    sv.render_widget(Paragraph::new(dur_lines), d_inner);

    let top_lines = build_top_summary_lines(state, theme);
    let l_block = panel_block(" Top Holders & Busiest Devices (Tab to focus tables) ", false, theme);
    let l_inner = l_block.inner(l_area);
    sv.render_widget(l_block, l_area);
    sv.render_widget(Paragraph::new(top_lines), l_inner);

    let max_off = content_h.saturating_sub(area.height);
    let mut sv_state = ScrollViewState::with_offset(Position::new(0, state.usage.scroll_y.min(max_off)));
    frame.render_stateful_widget(sv, area, &mut sv_state);
}

fn render_util_and_platform(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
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

    if area.width >= 90 {
        let [chart_area, plat_area] =
            Layout::horizontal([Constraint::Percentage(68), Constraint::Percentage(32)]).areas(area);
        render_utilization_chart(
            frame,
            chart_area,
            "Devices in Use",
            state.data.usage_tab.as_ref(),
            android_n,
            ios_n,
            now,
            theme,
        );
        render_by_platform(frame, plat_area, state, android_n, ios_n, theme);
    } else {
        render_utilization_chart(
            frame,
            area,
            "Devices in Use",
            state.data.usage_tab.as_ref(),
            android_n,
            ios_n,
            now,
            theme,
        );
    }
}

#[expect(clippy::cast_precision_loss, reason = "platform busy share gauge")]
fn render_by_platform(
    frame: &mut Frame<'_>,
    area: Rect,
    state: &AppState,
    android_n: usize,
    ios_n: usize,
    theme: Theme,
) {
    let block = panel_block(" By Platform ", false, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 8 || inner.height < 4 {
        return;
    }

    let u = state.data.usage_tab.as_ref();
    let span = u.map_or(1, |cur| (cur.to - cur.from).max(1));
    let android_secs: i64 = u.map_or(0, |cur| cur.series.iter().map(|p| p.android).sum());
    let ios_secs: i64 = u.map_or(0, |cur| cur.series.iter().map(|p| p.ios).sum());
    let android_leases = state
        .data
        .leases_tab
        .iter()
        .filter(|l| l.platform == Platform::Android)
        .count();
    let ios_leases = state
        .data
        .leases_tab
        .iter()
        .filter(|l| l.platform == Platform::Ios)
        .count();

    let rows: [Rect; 4] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Length(1),
    ])
    .areas(inner);

    let android_share = if android_n == 0 {
        0.0
    } else {
        (android_secs as f64 / (android_n as f64 * span as f64)).clamp(0.0, 1.0)
    };
    let ios_share = if ios_n == 0 {
        0.0
    } else {
        (ios_secs as f64 / (ios_n as f64 * span as f64)).clamp(0.0, 1.0)
    };

    frame.render_widget(
        Paragraph::new(Line::from(vec![
            Span::styled(
                platform_glyph(Platform::Android),
                theme.platform_style(Platform::Android),
            ),
            Span::styled(
                format!(
                    " Android · {android_n} dev · {android_leases} leases · {}",
                    fmt_hours(android_secs)
                ),
                theme.text(),
            ),
        ])),
        rows[0],
    );
    frame.render_widget(
        Gauge::default()
            .gauge_style(theme.platform_style(Platform::Android))
            .percent((android_share * 100.0).round() as u16)
            .label(fmt_share(android_share)),
        rows[1],
    );

    frame.render_widget(
        Paragraph::new(Line::from(vec![
            Span::styled(platform_glyph(Platform::Ios), theme.platform_style(Platform::Ios)),
            Span::styled(
                format!(" iOS · {ios_n} dev · {ios_leases} leases · {}", fmt_hours(ios_secs)),
                theme.text(),
            ),
        ])),
        rows[2],
    );
    frame.render_widget(
        Gauge::default()
            .gauge_style(theme.platform_style(Platform::Ios))
            .percent((ios_share * 100.0).round() as u16)
            .label(fmt_share(ios_share)),
        rows[3],
    );
}

fn render_distributions(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let bars = leases_per_bar(&state.data.leases_tab, state.usage.range, now);
    let hist = duration_histogram(&state.data.leases_tab, now);
    let med = median_duration(&state.data.leases_tab, now).map_or_else(|| "–".into(), fmt_duration);
    let leases_title = if state.usage.range == Range::Day24h {
        "Leases per Hour"
    } else {
        "Leases per Day"
    };
    let dur_title = format!("How Long Leases Last (Median {med})");

    if area.width >= 76 {
        let [left, right] = Layout::horizontal([Constraint::Percentage(52), Constraint::Percentage(48)]).areas(area);
        render_leases_bar_chart(frame, left, leases_title, &bars, theme);
        render_duration_bar_chart(frame, right, &dur_title, &hist, theme);
    } else {
        render_duration_bar_chart(frame, area, &dur_title, &hist, theme);
    }
}

fn render_rankings_split(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    if area.width >= 96 {
        let [left, right] = Layout::horizontal([Constraint::Percentage(50), Constraint::Percentage(50)]).areas(area);
        render_top_holders_table(frame, left, state, now, theme);
        render_busiest_devices_table(frame, right, state, theme);
    } else if matches!(state.usage.focus, UsageFocus::TopHolders) {
        render_top_holders_table(frame, area, state, now, theme);
    } else {
        render_busiest_devices_table(frame, area, state, theme);
    }
}

fn render_top_holders_table(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let focused = matches!(state.usage.focus, UsageFocus::TopHolders);
    let principals = state
        .data
        .usage_tab
        .as_ref()
        .map_or(&[][..], |u| u.principals.as_slice());
    let block = panel_block(format!(" Top Holders ({}) ", principals.len()), focused, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 8 || inner.height < 2 {
        return;
    }
    if principals.is_empty() {
        render_empty_state(frame, inner, "Nobody leased a device", "", Tone::Neutral, theme);
        return;
    }
    let max_secs = principals.first().map_or(1, |p| p.seconds.max(1));
    let header = Row::new(["Holder", "Leases", "Sticky", "Time", "Last"])
        .style(theme.bold())
        .height(1);
    let rows: Vec<Row<'_>> = principals
        .iter()
        .map(|p| {
            let sticky = if p.leases == 0 {
                "–".into()
            } else {
                fmt_percent(f64::from(p.sticky_hits) / f64::from(p.leases))
            };
            let bar = meter_bar(p.seconds, max_secs, 8);
            Row::new(vec![
                Cell::from(truncate_str(principal_label(&p.principal), 18)),
                Cell::from(p.leases.to_string()),
                Cell::from(sticky).style(theme.muted_style()),
                Cell::from(format!("{bar} {}", fmt_hours(p.seconds))),
                Cell::from(fmt_relative(p.last_at, now)).style(theme.muted_style()),
            ])
        })
        .collect();
    let widths = [
        Constraint::Min(14),
        Constraint::Length(7),
        Constraint::Length(7),
        Constraint::Length(17),
        Constraint::Length(9),
    ];
    let mut ts = TableState::default().with_selected(Some(
        state.usage.holder_selected.min(principals.len().saturating_sub(1)),
    ));
    let table = Table::new(rows, widths)
        .header(header)
        .row_highlight_style(theme.highlight_row())
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(table, inner, &mut ts);
}

#[expect(clippy::cast_precision_loss, reason = "busiest device share ratio")]
fn render_busiest_devices_table(frame: &mut Frame<'_>, area: Rect, state: &AppState, theme: Theme) {
    let focused = matches!(state.usage.focus, UsageFocus::BusiestDevices);
    let devs = state.data.usage_tab.as_ref().map_or(&[][..], |u| u.devices.as_slice());
    let span = state.data.usage_tab.as_ref().map_or(1, |u| (u.to - u.from).max(1));
    let block = panel_block(format!(" Busiest Devices ({}) ", devs.len()), focused, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 8 || inner.height < 2 {
        return;
    }
    if devs.is_empty() {
        render_empty_state(frame, inner, "No device was leased", "", Tone::Neutral, theme);
        return;
    }
    let labels = state.device_labels();
    let header = Row::new(["Device", "Holders", "Leases", "Busy", "Time"])
        .style(theme.bold())
        .height(1);
    let rows: Vec<Row<'_>> = devs
        .iter()
        .map(|d| {
            let lbl = labels.get(&d.device_id).map_or(d.device_id.as_str(), String::as_str);
            let plat = state
                .data
                .devices
                .iter()
                .find(|x| x.info.id == d.device_id)
                .map(|x| x.info.platform);
            let dev_cell = match plat {
                Some(p) => Line::from(vec![
                    Span::styled(platform_glyph(p), theme.platform_style(p)),
                    Span::raw(" "),
                    Span::styled(truncate_str(lbl, 20), theme.text()),
                ]),
                None => Line::from(truncate_str(lbl, 22)),
            };
            let share = (d.seconds.max(0) as f64 / span as f64).clamp(0.0, 1.0);
            Row::new(vec![
                Cell::from(dev_cell),
                Cell::from(d.principals.to_string()).style(theme.muted_style()),
                Cell::from(d.leases.to_string()),
                Cell::from(fmt_share(share)).style(theme.muted_style()),
                Cell::from(fmt_hours(d.seconds)),
            ])
        })
        .collect();
    let widths = [
        Constraint::Min(18),
        Constraint::Length(8),
        Constraint::Length(7),
        Constraint::Length(7),
        Constraint::Length(9),
    ];
    let mut ts =
        TableState::default().with_selected(Some(state.usage.device_selected.min(devs.len().saturating_sub(1))));
    let table = Table::new(rows, widths)
        .header(header)
        .row_highlight_style(theme.highlight_row())
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(table, inner, &mut ts);
}

#[expect(clippy::cast_precision_loss, reason = "compact scrollview platform share")]
fn build_platform_lines(state: &AppState, theme: Theme) -> Vec<Line<'static>> {
    let u = state.data.usage_tab.as_ref();
    let span = u.map_or(1, |cur| (cur.to - cur.from).max(1));
    let mut out = Vec::new();
    for plat in [Platform::Android, Platform::Ios] {
        let count = state.data.devices.iter().filter(|d| d.info.platform == plat).count();
        let secs: i64 = u.map_or(0, |cur| {
            cur.series
                .iter()
                .map(|p| match plat {
                    Platform::Android => p.android,
                    Platform::Ios => p.ios,
                })
                .sum()
        });
        let share = if count == 0 {
            0.0
        } else {
            (secs as f64 / (count as f64 * span as f64)).clamp(0.0, 1.0)
        };
        let bar = meter_bar((share * 100.0).round() as i64, 100, 16);
        out.push(Line::from(vec![
            Span::styled(platform_glyph(plat), theme.platform_style(plat)),
            Span::styled(
                format!(
                    " {:<8} {bar} {:>6} ({}, {count} dev)",
                    platform_label(plat),
                    fmt_share(share),
                    fmt_hours(secs)
                ),
                theme.text(),
            ),
        ]));
    }
    out
}

fn build_duration_lines(state: &AppState, now: i64, theme: Theme) -> Vec<Line<'static>> {
    let hist = duration_histogram(&state.data.leases_tab, now);
    let max = hist.iter().map(|(_, c)| *c).max().unwrap_or(1).max(1);
    hist.into_iter()
        .map(|(lbl, count)| {
            let bar = meter_bar(count as i64, max as i64, 18);
            Line::from(vec![
                Span::styled(format!(" {lbl:<7} "), theme.muted_style()),
                Span::styled(bar, theme.tone_style(Tone::Accent)),
                Span::styled(format!(" {count}"), theme.text()),
            ])
        })
        .collect()
}

fn build_top_summary_lines(state: &AppState, theme: Theme) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    if let Some(u) = &state.data.usage_tab {
        let labels = state.device_labels();
        for p in u.principals.iter().take(3) {
            lines.push(Line::from(vec![
                Span::styled(" Holder: ", theme.muted_style()),
                Span::styled(
                    format!(
                        "{} · {} leases · {}",
                        principal_label(&p.principal),
                        p.leases,
                        fmt_hours(p.seconds)
                    ),
                    theme.text(),
                ),
            ]));
        }
        for d in u.devices.iter().take(3) {
            let lbl = labels.get(&d.device_id).map_or(d.device_id.as_str(), String::as_str);
            lines.push(Line::from(vec![
                Span::styled(" Device: ", theme.muted_style()),
                Span::styled(
                    format!("{lbl} · {} leases · {}", d.leases, fmt_hours(d.seconds)),
                    theme.text(),
                ),
            ]));
        }
    }
    if lines.is_empty() {
        lines.push(Line::from(Span::styled(
            " No usage records in window",
            theme.muted_style(),
        )));
    }
    lines
}

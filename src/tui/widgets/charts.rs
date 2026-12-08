//! Utilization multi-series chart and grouped lease/duration bar charts.

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::symbols::Marker;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Axis, Bar, BarChart, BarGroup, Chart, Dataset, GraphType, LegendPosition};

use crate::proto::{Platform, Usage};
use crate::tui::metrics::{LeaseBar, fmt_day_short, fmt_percent, fmt_time, utilization_ceiling, utilization_rows};
use crate::tui::theme::{Theme, Tone};
use crate::tui::widgets::{panel_block, render_empty_state};

/// Render the auto-scaled Android + iOS utilization chart (`Devices in Use`).
#[expect(clippy::cast_precision_loss, reason = "unix timestamp coordinates for Ratatui Chart")]
#[expect(clippy::too_many_arguments, reason = "chart rendering parameters")]
pub fn render_utilization_chart(
    frame: &mut Frame<'_>,
    area: Rect,
    title: &str,
    usage: Option<&Usage>,
    android_devices: usize,
    ios_devices: usize,
    now: i64,
    theme: Theme,
) {
    if area.width < 8 || area.height < 4 {
        return;
    }
    let block = panel_block(format!(" {title} "), false, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height < 3 {
        return;
    }

    let Some(u) = usage else {
        render_empty_state(frame, inner, "Loading utilization…", "", Tone::Neutral, theme);
        return;
    };
    if u.series.is_empty() || (android_devices == 0 && ios_devices == 0) {
        render_empty_state(frame, inner, "No utilization data", "", Tone::Neutral, theme);
        return;
    }

    let rows = utilization_rows(u, android_devices, ios_devices, now);
    let top = utilization_ceiling(&rows);
    let android_pts: Vec<(f64, f64)> = rows
        .iter()
        .filter_map(|r| r.android.map(|v| (r.t as f64, v * 100.0)))
        .collect();
    let ios_pts: Vec<(f64, f64)> = rows
        .iter()
        .filter_map(|r| r.ios.map(|v| (r.t as f64, v * 100.0)))
        .collect();

    let mut datasets = Vec::new();
    if android_devices > 0 && !android_pts.is_empty() {
        datasets.push(
            Dataset::default()
                .name("Android")
                .marker(Marker::Braille)
                .graph_type(GraphType::Line)
                .style(theme.platform_style(Platform::Android))
                .data(&android_pts),
        );
    }
    if ios_devices > 0 && !ios_pts.is_empty() {
        datasets.push(
            Dataset::default()
                .name("iOS")
                .marker(Marker::Braille)
                .graph_type(GraphType::Line)
                .style(theme.platform_style(Platform::Ios))
                .data(&ios_pts),
        );
    }
    if datasets.is_empty() {
        render_empty_state(frame, inner, "No series", "", Tone::Neutral, theme);
        return;
    }

    let x_min = u.from as f64;
    let x_max = (u.to.max(u.from + 1)) as f64;
    let multi_day = u.to - u.from > 2 * 86_400;
    let x_mid = u.from + (u.to - u.from) / 2;
    let fmt_tick = |t: i64| if multi_day { fmt_day_short(t) } else { fmt_time(t) };

    let x_labels = vec![
        Span::styled(fmt_tick(u.from), theme.muted_style()),
        Span::styled(fmt_tick(x_mid), theme.muted_style()),
        Span::styled(fmt_tick(u.to), theme.muted_style()),
    ];
    let y_labels = vec![
        Span::styled("0%", theme.muted_style()),
        Span::styled(fmt_percent(top / 2.0), theme.muted_style()),
        Span::styled(fmt_percent(top), theme.muted_style()),
    ];

    let chart = Chart::new(datasets)
        .x_axis(
            Axis::default()
                .style(theme.muted_style())
                .bounds([x_min, x_max])
                .labels(x_labels),
        )
        .y_axis(
            Axis::default()
                .style(theme.muted_style())
                .bounds([0.0, top * 100.0])
                .labels(y_labels),
        )
        .legend_position(Some(LegendPosition::TopRight));
    frame.render_widget(chart, inner);
}

/// Render leases per hour/day as a vertical grouped bar chart (Android vs iOS).
pub fn render_leases_bar_chart(frame: &mut Frame<'_>, area: Rect, title: &str, bars: &[LeaseBar], theme: Theme) {
    if area.width < 8 || area.height < 4 {
        return;
    }
    let block = panel_block(format!(" {title} "), false, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height < 3 {
        return;
    }
    if bars.is_empty() {
        render_empty_state(frame, inner, "No leases in window", "", Tone::Neutral, theme);
        return;
    }

    // Downsample gracefully when there are more bars than columns.
    let max_bars = usize::from(inner.width / 4).max(1);
    let step = bars.len().div_ceil(max_bars).max(1);
    let mut groups: Vec<BarGroup<'_>> = Vec::new();
    for chunk in bars.chunks(step) {
        let Some(first) = chunk.first() else {
            continue;
        };
        let total_a: u64 = chunk.iter().map(|b| b.android).sum();
        let total_i: u64 = chunk.iter().map(|b| b.ios).sum();
        let total = total_a + total_i;
        let bar_color = if total_a >= total_i { theme.android } else { theme.ios };
        let bar = Bar::default()
            .value(total)
            .style(Style::new().fg(bar_color))
            .value_style(theme.text());
        groups.push(BarGroup::with_label(Line::from(first.label.clone()), vec![bar]));
    }

    let chart = BarChart::grouped(groups)
        .bar_width(3)
        .group_gap(1)
        .label_style(theme.muted_style());
    frame.render_widget(chart, inner);
}

/// Render the 6-bucket lease duration histogram (`<1m` .. `>4h`).
pub fn render_duration_bar_chart(
    frame: &mut Frame<'_>,
    area: Rect,
    title: &str,
    buckets: &[(&'static str, u64)],
    theme: Theme,
) {
    if area.width < 8 || area.height < 4 {
        return;
    }
    let block = panel_block(format!(" {title} "), false, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height < 3 {
        return;
    }
    if buckets.iter().all(|(_, c)| *c == 0) {
        render_empty_state(frame, inner, "No completed leases", "", Tone::Neutral, theme);
        return;
    }

    let bars: Vec<Bar<'_>> = buckets
        .iter()
        .map(|(label, count)| {
            Bar::with_label(*label, *count)
                .style(theme.tone_style(Tone::Accent))
                .value_style(theme.text())
        })
        .collect();
    let bar_w = (inner.width / u16::try_from(bars.len().max(1)).unwrap_or(6))
        .saturating_sub(1)
        .clamp(3, 8);
    let chart = BarChart::vertical(bars)
        .bar_width(bar_w)
        .bar_gap(1)
        .label_style(theme.muted_style());
    frame.render_widget(chart, inner);
}

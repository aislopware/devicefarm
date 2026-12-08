//! Tab 2: Full Device Fleet Workbench (search, filters, sortable columns, wide side inspector).

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Cell, Paragraph, Row, Table, TableState, Wrap};

use crate::proto::DeviceKind;
use crate::tui::metrics::{
    capabilities_summary, driver_label, fmt_relative, fmt_share, os_label, platform_glyph, plural, principal_label,
    truncate_str,
};
use crate::tui::state::{AppState, DeviceRow, InputMode};
use crate::tui::theme::{Theme, Tone};
use crate::tui::widgets::{panel_block, render_empty_state, status_chip};

pub fn render(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    if area.width < 10 || area.height < 5 {
        return;
    }

    let [filter_area, main_area, summary_area] =
        Layout::vertical([Constraint::Length(1), Constraint::Min(3), Constraint::Length(1)]).areas(area);

    render_filter_bar(frame, filter_area, state, theme);

    let rows = state.filtered_devices(now);
    let selected_idx = (!rows.is_empty()).then(|| state.devices.selected.min(rows.len().saturating_sub(1)));
    let selected_row = selected_idx.and_then(|i| rows.get(i));

    if main_area.width >= 120 {
        let [table_area, insp_area] =
            Layout::horizontal([Constraint::Min(76), Constraint::Length(38)]).areas(main_area);
        render_table(frame, table_area, &rows, selected_idx, state, now, theme);
        render_inspector(frame, insp_area, selected_row, state, now, theme);
    } else {
        render_table(frame, main_area, &rows, selected_idx, state, now, theme);
    }

    render_summary(frame, summary_area, &rows, state.data.devices.len(), theme);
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
        .devices
        .search
        .display_line("press / to filter…", searching, theme);
    spans.extend(search_line.spans);
    spans.push(Span::styled("  │ ", theme.muted_style()));
    spans.push(Span::styled(
        format!("Platform:{} ", state.devices.platform.label()),
        theme.text(),
    ));
    if let Some(a) = &state.devices.agent {
        spans.push(Span::styled(format!("Agent:{a} "), theme.chip_style(Tone::Accent)));
    }
    spans.push(Span::styled(
        format!("State:{} ", state.devices.status.label()),
        theme.text(),
    ));
    spans.push(Span::styled(
        format!(
            "Sort:{}{}",
            state.devices.sort_col.label(),
            state.devices.sort_dir.arrow()
        ),
        theme.muted_style(),
    ));
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn render_table(
    frame: &mut Frame<'_>,
    area: Rect,
    rows: &[DeviceRow],
    selected_idx: Option<usize>,
    state: &AppState,
    now: i64,
    theme: Theme,
) {
    let block = panel_block(format!(" Devices ({}) ", rows.len()), true, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height < 2 {
        return;
    }
    if rows.is_empty() {
        let title = if state.data.devices.is_empty() {
            "No devices reported"
        } else {
            "No device matches filter"
        };
        let sub = if state.data.devices.is_empty() {
            "Connect an agent or start the local daemon."
        } else {
            "Press c to clear filters."
        };
        render_empty_state(frame, inner, title, sub, Tone::Neutral, theme);
        return;
    }

    let compact = inner.width < 92;
    let header_cells: Vec<&str> = if compact {
        vec!["Device", "OS", "Status", "Held By"]
    } else {
        vec![
            "Device", "System", "Driver", "Agent", "Status", "Held By", "7d", "Busy", "Last",
        ]
    };
    let header = Row::new(header_cells.into_iter().map(|h| Cell::from(h).style(theme.bold()))).height(1);

    let table_rows: Vec<Row<'_>> = rows
        .iter()
        .map(|r| {
            let d = &r.device;
            let dev_cell = Line::from(vec![
                Span::styled(platform_glyph(d.info.platform), theme.platform_style(d.info.platform)),
                Span::raw(" "),
                Span::styled(truncate_str(&r.label, 24), theme.text()),
            ]);
            let status_cell = Line::from(status_chip(r.availability.label(), r.availability.tone(), theme));
            let holder_txt = if let Some(by) = &d.leased_by {
                let exp = d
                    .lease_expires_at
                    .map_or_else(String::new, |t| format!(" ({})", fmt_relative(t, now)));
                truncate_str(&format!("{}{exp}", principal_label(by)), 24)
            } else if r.availability.needs_attention() {
                truncate_str(d.info.detail.as_deref().unwrap_or("–"), 24)
            } else {
                "–".into()
            };

            if compact {
                Row::new(vec![
                    Cell::from(dev_cell),
                    Cell::from(truncate_str(&os_label(d.info.platform, &d.info.os_version), 14)),
                    Cell::from(status_cell),
                    Cell::from(holder_txt),
                ])
            } else {
                let kind_tag = if d.info.kind == DeviceKind::Virtual {
                    " · virt"
                } else {
                    ""
                };
                let sys = truncate_str(
                    &format!("{}{kind_tag}", os_label(d.info.platform, &d.info.os_version)),
                    18,
                );
                let last_txt = if d.leased_by.is_some() {
                    "Now".into()
                } else {
                    r.last_used.map_or_else(|| "–".into(), |ts| fmt_relative(ts, now))
                };
                Row::new(vec![
                    Cell::from(dev_cell),
                    Cell::from(sys),
                    Cell::from(driver_label(d.info.driver)).style(theme.muted_style()),
                    Cell::from(truncate_str(&d.agent, 12)).style(theme.muted_style()),
                    Cell::from(status_cell),
                    Cell::from(holder_txt),
                    Cell::from(r.leases_7d.to_string()),
                    Cell::from(fmt_share(r.busy_7d_ratio)).style(theme.muted_style()),
                    Cell::from(last_txt).style(theme.muted_style()),
                ])
            }
        })
        .collect();

    let widths: Vec<Constraint> = if compact {
        vec![
            Constraint::Percentage(36),
            Constraint::Length(14),
            Constraint::Length(13),
            Constraint::Min(12),
        ]
    } else {
        vec![
            Constraint::Min(22),
            Constraint::Length(18),
            Constraint::Length(7),
            Constraint::Length(12),
            Constraint::Length(13),
            Constraint::Min(18),
            Constraint::Length(4),
            Constraint::Length(6),
            Constraint::Length(9),
        ]
    };

    let mut ts = TableState::default().with_selected(selected_idx);
    let table = Table::new(table_rows, widths)
        .header(header)
        .row_highlight_style(theme.highlight_row())
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(table, inner, &mut ts);
}

fn render_inspector(
    frame: &mut Frame<'_>,
    area: Rect,
    selected: Option<&DeviceRow>,
    state: &AppState,
    now: i64,
    theme: Theme,
) {
    let block = panel_block(" Inspector ", false, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height < 2 {
        return;
    }
    let Some(row) = selected else {
        render_empty_state(frame, inner, "Select a device", "", Tone::Neutral, theme);
        return;
    };
    let d = &row.device;
    let mut lines = vec![
        Line::from(vec![
            Span::styled(platform_glyph(d.info.platform), theme.platform_style(d.info.platform)),
            Span::raw(" "),
            Span::styled(&row.label, theme.bold()),
        ]),
        Line::from(vec![
            status_chip(row.availability.label(), row.availability.tone(), theme),
            Span::styled(
                format!("  {} · {}", os_label(d.info.platform, &d.info.os_version), d.info.kind),
                theme.muted_style(),
            ),
        ]),
        Line::default(),
        kv_line("ID", &d.info.id, theme),
        kv_line("Serial", &d.info.serial, theme),
        kv_line("Model", &d.info.model, theme),
        kv_line("Driver", driver_label(d.info.driver), theme),
        kv_line("Agent", &d.agent, theme),
        kv_line("Caps", &capabilities_summary(d.info.capabilities), theme),
    ];
    if let Some(port) = d.adb_port {
        lines.push(kv_line("ADB port", &port.to_string(), theme));
    }
    if !d.info.tags.is_empty() {
        lines.push(kv_line("Tags", &d.info.tags.join(", "), theme));
    }
    if let Some(detail) = &d.info.detail {
        lines.push(kv_line("Detail", detail, theme));
    }

    if let Some(by) = &d.leased_by {
        lines.push(Line::default());
        lines.push(Line::from(Span::styled("Active Lease", theme.chip_style(Tone::Accent))));
        lines.push(kv_line("Holder", principal_label(by), theme));
        if let Some(exp) = d.lease_expires_at {
            lines.push(kv_line("Expires", &fmt_relative(exp, now), theme));
        }
        if let Some(purp) = &d.lease_purpose {
            lines.push(kv_line("Purpose", purp, theme));
        }
        if let Some(lid) = &d.lease_id {
            lines.push(kv_line("Lease ID", lid, theme));
        }
    }

    lines.push(Line::default());
    let mut actions = vec!["[Enter] Detail", "[l] Lease"];
    if state.can_manage_device_lease(d) {
        actions.extend(["[e] Renew", "[x] Release", "[y] Access"]);
    }
    if state.can_screenshot_device(d) {
        actions.push("[S] Shot");
    }
    if state.is_admin() {
        actions.push(if d.disabled { "[d] Enable" } else { "[d] Disable" });
    }
    lines.push(Line::from(Span::styled(actions.join("  "), theme.muted_style())));

    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
}

fn kv_line(k: &str, v: &str, theme: Theme) -> Line<'static> {
    Line::from(vec![
        Span::styled(format!("{k:<9} "), theme.muted_style()),
        Span::styled(v.to_string(), theme.text()),
    ])
}

fn render_summary(frame: &mut Frame<'_>, area: Rect, rows: &[DeviceRow], total: usize, theme: Theme) {
    let android = rows
        .iter()
        .filter(|r| r.device.info.platform == crate::proto::Platform::Android)
        .count();
    let ios = rows
        .iter()
        .filter(|r| r.device.info.platform == crate::proto::Platform::Ios)
        .count();
    let virt = rows
        .iter()
        .filter(|r| r.device.info.kind == DeviceKind::Virtual)
        .count();
    let shown_txt = if rows.len() == total {
        plural(rows.len(), "device", "devices")
    } else {
        format!("{} of {}", rows.len(), plural(total, "device", "devices"))
    };
    let line = Line::from(vec![Span::styled(
        format!(" {shown_txt} · {android} Android · {ios} iOS · {virt} virtual"),
        theme.muted_style(),
    )]);
    frame.render_widget(Paragraph::new(line), area);
}

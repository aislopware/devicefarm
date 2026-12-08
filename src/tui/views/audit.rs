//! Tab 5: Audit Log (server-side search, action prefix filter, cursor pagination, VL sync status).

use std::collections::HashSet;

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Cell, Paragraph, Row, Table, TableState};

use crate::tui::metrics::{
    audit_action_tone, fmt_date_time, fmt_detail, fmt_relative, platform_glyph, plural, principal_label, truncate_str,
};
use crate::tui::state::{AppState, InputMode};
use crate::tui::theme::{Theme, Tone};
use crate::tui::widgets::{panel_block, render_empty_state, spinner_frame, status_chip};

pub fn render(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    if area.width < 10 || area.height < 5 {
        return;
    }

    let [filter_area, table_area, summary_area] =
        Layout::vertical([Constraint::Length(1), Constraint::Min(3), Constraint::Length(1)]).areas(area);

    render_filter_bar(frame, filter_area, state, theme);
    render_table(frame, table_area, state, now, theme);
    render_summary(frame, summary_area, state, now, theme);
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
        .audit
        .search
        .display_line("who, device, detail, lease id…", searching, theme);
    spans.extend(search_line.spans);
    spans.push(Span::styled("  │ Action: ", theme.muted_style()));
    spans.push(Span::styled(state.audit.action.label(), theme.text()));
    if let Some(dev) = &state.audit.device_filter {
        spans.push(Span::styled(format!("  [dev:{dev}]"), theme.chip_style(Tone::Accent)));
    }
    if let Some(lease) = &state.audit.lease_filter {
        spans.push(Span::styled(
            format!("  [lease:{}]", truncate_str(lease, 8)),
            theme.chip_style(Tone::Accent),
        ));
    }

    let vl_txt = match state.data.status.as_ref().and_then(|s| s.victorialogs.as_ref()) {
        Some(vl) if vl.backlog > 0 => format!("  │ VL: {} waiting", vl.backlog),
        Some(vl) if vl.explore.is_some() => "  │ VL synced [o: Grafana]".into(),
        Some(_) => "  │ VL synced".into(),
        None => "  │ Hub local log".into(),
    };
    spans.push(Span::styled(vl_txt, theme.muted_style()));
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn render_table(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let title = if state.audit.loading_more {
        format!(
            " Audit Log ({}) {} loading older… ",
            state.audit.entries.len(),
            spinner_frame(state.tick)
        )
    } else {
        format!(" Audit Log ({}) ", state.audit.entries.len())
    };
    let block = panel_block(title, true, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height < 2 {
        return;
    }

    if state.audit.entries.is_empty() {
        let title = if state.audit.slot.in_flight {
            "Loading audit log…"
        } else {
            "No audit entries match"
        };
        let sub = if state.audit.slot.in_flight {
            ""
        } else {
            "Press c to clear filters."
        };
        render_empty_state(frame, inner, title, sub, Tone::Neutral, theme);
        return;
    }

    let labels = state.device_labels();
    let compact = inner.width < 96;
    let header = if compact {
        Row::new(["Time", "Action", "Who", "Detail"]).style(theme.bold())
    } else {
        Row::new(["Time", "Action", "Who", "Device", "Detail", "Lease"]).style(theme.bold())
    };

    let rows: Vec<Row<'_>> = state
        .audit
        .entries
        .iter()
        .map(|e| {
            let tone = audit_action_tone(&e.action);
            let action_cell = Line::from(status_chip(&e.action, tone, theme));
            let detail_txt = fmt_detail(e.detail.as_deref());
            let detail_cell = if detail_txt.is_empty() {
                "–".into()
            } else {
                truncate_str(&detail_txt, if compact { 32 } else { 42 })
            };
            let who_txt = truncate_str(principal_label(&e.principal), 16);

            if compact {
                Row::new(vec![
                    Cell::from(fmt_relative(e.ts, now)).style(theme.muted_style()),
                    Cell::from(action_cell),
                    Cell::from(who_txt),
                    Cell::from(detail_cell).style(theme.muted_style()),
                ])
            } else {
                let dev_cell = match &e.device_id {
                    Some(id) => {
                        let lbl = labels.get(id).map_or(id.as_str(), String::as_str);
                        let plat = state
                            .data
                            .devices
                            .iter()
                            .find(|d| d.info.id == *id)
                            .map(|d| d.info.platform);
                        match plat {
                            Some(p) => Line::from(vec![
                                Span::styled(platform_glyph(p), theme.platform_style(p)),
                                Span::raw(" "),
                                Span::styled(truncate_str(lbl, 18), theme.text()),
                            ]),
                            None => Line::from(truncate_str(lbl, 20)),
                        }
                    }
                    None => Line::from(Span::styled("–", theme.muted_style())),
                };
                let lease_txt = e.lease_id.as_deref().map_or_else(|| "–".into(), |l| truncate_str(l, 8));
                Row::new(vec![
                    Cell::from(fmt_date_time(e.ts, now)).style(theme.muted_style()),
                    Cell::from(action_cell),
                    Cell::from(who_txt),
                    Cell::from(dev_cell),
                    Cell::from(detail_cell).style(theme.muted_style()),
                    Cell::from(lease_txt).style(theme.muted_style()),
                ])
            }
        })
        .collect();

    let widths: Vec<Constraint> = if compact {
        vec![
            Constraint::Length(9),
            Constraint::Length(18),
            Constraint::Length(15),
            Constraint::Min(14),
        ]
    } else {
        vec![
            Constraint::Length(14),
            Constraint::Length(20),
            Constraint::Length(16),
            Constraint::Length(20),
            Constraint::Min(18),
            Constraint::Length(9),
        ]
    };

    let mut ts = TableState::default().with_selected(Some(
        state.audit.selected.min(state.audit.entries.len().saturating_sub(1)),
    ));
    let table = Table::new(rows, widths)
        .header(header)
        .row_highlight_style(theme.highlight_row())
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(table, inner, &mut ts);
}

fn render_summary(frame: &mut Frame<'_>, area: Rect, state: &AppState, now: i64, theme: Theme) {
    let entries = &state.audit.entries;
    let people: HashSet<&str> = entries.iter().map(|e| e.principal.as_str()).collect();
    let refusals = entries
        .iter()
        .filter(|e| matches!(audit_action_tone(&e.action), Tone::Danger))
        .count();
    let oldest = entries
        .last()
        .map_or_else(String::new, |e| format!(" · back to {}", fmt_date_time(e.ts, now)));
    let more = if state.audit.has_more {
        ", scroll/M for older"
    } else {
        ""
    };

    let mut spans = vec![Span::styled(
        format!(
            " {}{more} · {}",
            plural(entries.len(), "entry", "entries"),
            plural(people.len(), "principal", "principals"),
        ),
        theme.muted_style(),
    )];
    if refusals > 0 {
        spans.push(Span::styled(
            format!(" · {refusals} refused"),
            theme.chip_style(Tone::Danger),
        ));
    }
    if !oldest.is_empty() {
        spans.push(Span::styled(oldest, theme.muted_style()));
    }
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

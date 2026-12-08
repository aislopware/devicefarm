//! Custom Gantt-style [`LeaseTimeline`] widget: one row per device, colored bars per lease.

use std::collections::HashMap;

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::widgets::Widget;

use crate::proto::{DeviceView, LeaseView};
use crate::tui::metrics::{
    TimeWindow, fmt_date_time, fmt_day_short, fmt_duration, fmt_time, platform_glyph, principal_label, truncate_str,
};
use crate::tui::theme::Theme;

/// Interactive Gantt timeline showing who held each device over `[window.from, window.to)`.
pub struct LeaseTimeline<'a> {
    pub devices: &'a [DeviceView],
    pub labels: &'a HashMap<String, String>,
    pub leases: &'a [LeaseView],
    pub window: TimeWindow,
    pub now: i64,
    pub selected_device: usize,
    pub selected_lease_idx: usize,
    pub scroll_row: usize,
    pub theme: Theme,
}

impl<'a> LeaseTimeline<'a> {
    /// Leases belonging to `device_id`, excluding `prepare-failed`, ordered chronologically.
    pub fn leases_for_device<'b>(leases: &'b [LeaseView], device_id: &str) -> Vec<&'b LeaseView> {
        let mut out: Vec<&'b LeaseView> = leases
            .iter()
            .filter(|l| l.device_id == device_id && l.end_reason.as_deref() != Some("prepare-failed"))
            .collect();
        out.sort_by_key(|l| l.created_at);
        out
    }

    /// Return the currently highlighted lease (if any) for footer detail display & actions.
    pub fn active_selection(&self) -> Option<&'a LeaseView> {
        let dev = self.devices.get(self.selected_device)?;
        let dev_leases = Self::leases_for_device(self.leases, &dev.info.id);
        if dev_leases.is_empty() {
            return None;
        }
        let idx = self.selected_lease_idx.min(dev_leases.len().saturating_sub(1));
        dev_leases.get(idx).copied()
    }

    /// Format a one-line detail tooltip for the currently selected lease bar.
    pub fn selection_summary(&self) -> String {
        if let Some(lease) = self.active_selection() {
            let end_ts = lease.ended_at.unwrap_or(self.now);
            let end_label = if let Some(ended) = lease.ended_at {
                fmt_time(ended)
            } else {
                "now".into()
            };
            let purpose = lease
                .purpose
                .as_deref()
                .filter(|p| !p.is_empty())
                .map_or_else(String::new, |p| format!(" · {p}"));
            format!(
                "{} · {} -> {} ({}){purpose}",
                principal_label(&lease.principal),
                fmt_date_time(lease.created_at, self.now),
                end_label,
                fmt_duration((end_ts - lease.created_at).max(0)),
            )
        } else if let Some(dev) = self.devices.get(self.selected_device) {
            let name = self
                .labels
                .get(&dev.info.id)
                .map_or(dev.info.name.as_str(), String::as_str);
            format!("{name} — no leases in window")
        } else {
            "No devices".into()
        }
    }
}

impl Widget for LeaseTimeline<'_> {
    fn render(self, area: Rect, buf: &mut Buffer) {
        if area.width < 16 || area.height < 3 {
            return;
        }
        let label_w = area.width.clamp(10, 20);
        let track_x = area.x.saturating_add(label_w).saturating_add(1);
        let track_w = area.width.saturating_sub(label_w).saturating_sub(1);
        if track_w < 4 {
            return;
        }

        let span = self.window.span();
        let multi_day = span > 2 * 86_400;
        let x_of = |ts: i64| -> u16 {
            let clamped = ts.clamp(self.window.from, self.window.to) - self.window.from;
            let rel = (clamped.saturating_mul(i64::from(track_w.saturating_sub(1)))) / span;
            let col = u16::try_from(rel).unwrap_or(0).min(track_w.saturating_sub(1));
            track_x.saturating_add(col)
        };

        // Row 0: time axis labels (up to 7 evenly spaced ticks, skipping overlaps).
        let axis_y = area.y;
        let tick_count: i64 = if track_w >= 48 {
            7
        } else if track_w >= 24 {
            4
        } else {
            2
        };
        let mut tick_cols = Vec::new();
        let mut last_end_x = track_x;
        for i in 0..tick_count {
            let ts = self.window.from + (span * i) / (tick_count - 1).max(1);
            let col = x_of(ts);
            tick_cols.push(col);
            let lbl = if multi_day { fmt_day_short(ts) } else { fmt_time(ts) };
            let lbl_w = u16::try_from(lbl.chars().count()).unwrap_or(0);
            let draw_x = if i == tick_count - 1 {
                track_x.saturating_add(track_w).saturating_sub(lbl_w)
            } else {
                col.saturating_sub(lbl_w / 2).max(track_x)
            };
            if i == 0 || draw_x >= last_end_x.saturating_add(1) {
                buf.set_string(draw_x, axis_y, &lbl, self.theme.muted_style());
                last_end_x = draw_x.saturating_add(lbl_w);
            }
        }

        // Device rows: rows 1..area.height-1 (reserve last row for summary bar).
        let body_h = usize::from(area.height.saturating_sub(2));
        let now_col = (self.now >= self.window.from && self.now <= self.window.to).then(|| x_of(self.now));
        let mut leases_by_dev: HashMap<&str, Vec<&LeaseView>> = HashMap::new();
        for l in self.leases {
            if l.end_reason.as_deref() == Some("prepare-failed") {
                continue;
            }
            leases_by_dev.entry(l.device_id.as_str()).or_default().push(l);
        }
        for list in leases_by_dev.values_mut() {
            list.sort_by_key(|l| l.created_at);
        }

        for row_idx in 0..body_h {
            let dev_idx = self.scroll_row + row_idx;
            let Some(dev) = self.devices.get(dev_idx) else {
                break;
            };
            let y = area.y.saturating_add(1).saturating_add(row_idx as u16);
            let is_selected_row = dev_idx == self.selected_device;

            // Device label with platform glyph.
            let glyph = platform_glyph(dev.info.platform);
            buf.set_string(area.x, y, glyph, self.theme.platform_style(dev.info.platform));
            let name = self
                .labels
                .get(&dev.info.id)
                .map_or(dev.info.name.as_str(), String::as_str);
            let name_txt = truncate_str(name, usize::from(label_w.saturating_sub(2)));
            let label_style = if is_selected_row {
                self.theme.highlight_row()
            } else {
                self.theme.text()
            };
            buf.set_string(area.x.saturating_add(2), y, &name_txt, label_style);

            // Background track + vertical tick gridlines.
            let bg_style = self.theme.muted_style();
            for c in track_x..track_x.saturating_add(track_w) {
                if let Some(cell) = buf.cell_mut((c, y)) {
                    cell.set_symbol("·");
                    cell.set_style(bg_style);
                }
            }
            for &tc in &tick_cols {
                if tc > track_x
                    && tc < track_x.saturating_add(track_w).saturating_sub(1)
                    && let Some(cell) = buf.cell_mut((tc, y))
                {
                    cell.set_symbol("│");
                    cell.set_style(bg_style);
                }
            }

            // Lease bars for this device.
            if let Some(dev_leases) = leases_by_dev.get(dev.info.id.as_str()) {
                let sel_bar = self.selected_lease_idx.min(dev_leases.len().saturating_sub(1));
                for (li, lease) in dev_leases.iter().enumerate() {
                    let end = lease.ended_at.unwrap_or(self.now);
                    if end <= self.window.from || lease.created_at >= self.window.to {
                        continue;
                    }
                    let x0 = x_of(lease.created_at);
                    let x1 = x_of(end).max(x0);
                    let is_bar_selected = is_selected_row && li == sel_bar;
                    let bar_color = if lease.ended_at.is_none() {
                        self.theme.lease_bar_active
                    } else {
                        self.theme.lease_bar_ended
                    };
                    let bar_style = if is_bar_selected {
                        self.theme.highlight_row().add_modifier(Modifier::BOLD)
                    } else {
                        ratatui::style::Style::new().fg(bar_color)
                    };
                    let fill_sym = if is_bar_selected { "█" } else { "▓" };
                    let bar_len = usize::from(x1.saturating_sub(x0).saturating_add(1));
                    let holder = principal_label(&lease.principal);
                    let show_holder = bar_len >= 6 && holder.len() + 2 <= bar_len;
                    for col in x0..=x1 {
                        if let Some(cell) = buf.cell_mut((col, y)) {
                            cell.set_symbol(fill_sym);
                            cell.set_style(bar_style);
                        }
                    }
                    if show_holder {
                        let clipped = truncate_str(holder, bar_len.saturating_sub(1));
                        buf.set_string(x0.saturating_add(1), y, &clipped, bar_style);
                    }
                }
            }

            // "Now" cursor marker.
            if let Some(nc) = now_col
                && let Some(cell) = buf.cell_mut((nc, y))
            {
                cell.set_symbol("┃");
                cell.set_style(self.theme.bold());
            }
        }

        // Footer detail bar showing the selected bar's full info.
        let footer_y = area.y.saturating_add(area.height.saturating_sub(1));
        let summary = truncate_str(&self.selection_summary(), usize::from(area.width));
        buf.set_string(area.x, footer_y, &summary, self.theme.bold());
    }
}

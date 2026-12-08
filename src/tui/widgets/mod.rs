//! Reusable Ratatui widgets and pure input helpers.

pub mod charts;
pub mod timeline;

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::Modifier;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Gauge, Paragraph, Sparkline, Wrap};

use crate::tui::metrics::truncate_str;
use crate::tui::theme::{Theme, Tone};

/// Braille loading spinner frames.
pub const SPINNER_FRAMES: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

pub fn spinner_frame(tick: u64) -> &'static str {
    let idx = usize::try_from(tick % (SPINNER_FRAMES.len() as u64)).unwrap_or(0);
    SPINNER_FRAMES.get(idx).copied().unwrap_or("⠋")
}

/// Pure UTF-8 single-line text input with character cursor (zero external crate).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TextInput {
    value: String,
    /// Character index in `0..=value.chars().count()`.
    cursor: usize,
}

impl TextInput {
    pub fn new(initial: impl Into<String>) -> Self {
        let value = initial.into();
        let cursor = value.chars().count();
        Self { value, cursor }
    }

    pub fn value(&self) -> &str {
        &self.value
    }

    pub fn is_empty(&self) -> bool {
        self.value.is_empty()
    }

    pub const fn cursor(&self) -> usize {
        self.cursor
    }

    pub fn set(&mut self, value: impl Into<String>) {
        self.value = value.into();
        self.cursor = self.value.chars().count();
    }

    pub fn clear(&mut self) {
        self.value.clear();
        self.cursor = 0;
    }

    fn byte_index(&self, char_idx: usize) -> usize {
        self.value
            .char_indices()
            .nth(char_idx)
            .map_or(self.value.len(), |(b, _)| b)
    }

    pub fn insert(&mut self, ch: char) {
        if ch.is_control() {
            return;
        }
        let idx = self.byte_index(self.cursor);
        self.value.insert(idx, ch);
        self.cursor += 1;
    }

    pub fn insert_str(&mut self, text: &str) {
        for ch in text.chars() {
            if !ch.is_control() {
                self.insert(ch);
            }
        }
    }

    pub fn backspace(&mut self) {
        if self.cursor == 0 {
            return;
        }
        let end = self.byte_index(self.cursor);
        let start = self.byte_index(self.cursor - 1);
        self.value.drain(start..end);
        self.cursor -= 1;
    }

    pub fn delete(&mut self) {
        let len = self.value.chars().count();
        if self.cursor >= len {
            return;
        }
        let start = self.byte_index(self.cursor);
        let end = self.byte_index(self.cursor + 1);
        self.value.drain(start..end);
    }

    pub fn delete_word_back(&mut self) {
        while self.cursor > 0 {
            let prev = self.value.chars().nth(self.cursor - 1);
            if prev.is_some_and(char::is_whitespace) {
                self.backspace();
            } else {
                break;
            }
        }
        while self.cursor > 0 {
            let prev = self.value.chars().nth(self.cursor - 1);
            if prev.is_some_and(|c| !c.is_whitespace()) {
                self.backspace();
            } else {
                break;
            }
        }
    }

    pub const fn move_left(&mut self) {
        self.cursor = self.cursor.saturating_sub(1);
    }

    pub fn move_right(&mut self) {
        let len = self.value.chars().count();
        if self.cursor < len {
            self.cursor += 1;
        }
    }

    pub const fn move_home(&mut self) {
        self.cursor = 0;
    }

    pub fn move_end(&mut self) {
        self.cursor = self.value.chars().count();
    }

    /// Render the input text with a visible cursor caret when `focused`.
    pub fn display_line<'a>(&'a self, placeholder: &'a str, focused: bool, theme: Theme) -> Line<'a> {
        if self.value.is_empty() && !focused {
            return Line::from(Span::styled(placeholder, theme.muted_style()));
        }
        if !focused {
            return Line::from(Span::styled(self.value.as_str(), theme.text()));
        }
        let split = self.byte_index(self.cursor);
        let before = &self.value[..split];
        let rest = &self.value[split..];
        let mut rest_chars = rest.chars();
        let at_cursor = rest_chars.next().map_or_else(|| " ".to_string(), |c| c.to_string());
        let after = rest_chars.as_str();
        Line::from(vec![
            Span::styled(before.to_string(), theme.text()),
            Span::styled(at_cursor, theme.highlight_row().add_modifier(Modifier::REVERSED)),
            Span::styled(after.to_string(), theme.text()),
        ])
    }
}

/// Compute a centered sub-rectangle clamped safely inside `area` (zero-panic at any size).
pub fn centered_rect(area: Rect, percent_x: u16, percent_y: u16, max_w: u16, max_h: u16) -> Rect {
    if area.width == 0 || area.height == 0 {
        return Rect::default();
    }
    let max_width = u32::from(max_w.min(area.width)).max(1);
    let max_height = u32::from(max_h.min(area.height)).max(1);
    let target_w = ((u32::from(area.width) * u32::from(percent_x)) / 100).clamp(1, max_width) as u16;
    let target_h = ((u32::from(area.height) * u32::from(percent_y)) / 100).clamp(1, max_height) as u16;
    let x = area.x.saturating_add(area.width.saturating_sub(target_w) / 2);
    let y = area.y.saturating_add(area.height.saturating_sub(target_h) / 2);
    Rect::new(x, y, target_w, target_h)
}

/// Standard rounded block with focus-aware border & title styling.
pub fn panel_block<'a>(title: impl Into<Line<'a>>, focused: bool, theme: Theme) -> Block<'a> {
    Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(theme.border_style(focused))
        .title(title.into().style(theme.title_style(focused)))
}

/// Compact KPI summary card with optional trend delta, gauge progress, or sparkline.
pub struct KpiSpec<'a> {
    pub title: &'a str,
    pub value: String,
    pub trend: Option<(String, Tone)>,
    pub detail: String,
    pub tone: Tone,
    pub progress: Option<f64>,
    pub spark: Option<&'a [u64]>,
}

pub fn render_kpi_card(frame: &mut Frame<'_>, area: Rect, spec: &KpiSpec<'_>, theme: Theme) {
    if area.width < 4 || area.height < 3 {
        return;
    }
    let block = panel_block(format!(" {} ", spec.title), false, theme);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width == 0 || inner.height == 0 {
        return;
    }

    let mut value_spans = vec![Span::styled(
        truncate_str(&spec.value, usize::from(inner.width)),
        theme.chip_style(spec.tone),
    )];
    if let Some((trend_text, trend_tone)) = &spec.trend {
        value_spans.push(Span::raw(" "));
        value_spans.push(Span::styled(trend_text.as_str(), theme.tone_style(*trend_tone)));
    }

    if inner.height == 1 {
        frame.render_widget(Paragraph::new(Line::from(value_spans)), inner);
        return;
    }

    if inner.height == 2 {
        let [row0, row1] = Layout::vertical([Constraint::Length(1), Constraint::Length(1)]).areas(inner);
        frame.render_widget(Paragraph::new(Line::from(value_spans)), row0);
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(
                truncate_str(&spec.detail, usize::from(inner.width)),
                theme.muted_style(),
            ))),
            row1,
        );
        return;
    }

    let [row0, row1, row2] =
        Layout::vertical([Constraint::Length(1), Constraint::Length(1), Constraint::Min(1)]).areas(inner);

    frame.render_widget(Paragraph::new(Line::from(value_spans)), row0);

    if let Some(spark) = spec.spark
        && !spark.is_empty()
    {
        let w = Sparkline::default().data(spark).style(theme.tone_style(spec.tone));
        frame.render_widget(w, row1);
    } else if let Some(ratio) = spec.progress {
        let pct = (ratio.clamp(0.0, 1.0) * 100.0).round() as u16;
        let gauge = Gauge::default()
            .gauge_style(theme.tone_style(spec.tone))
            .percent(pct)
            .label("");
        frame.render_widget(gauge, row1);
    }

    frame.render_widget(
        Paragraph::new(Line::from(Span::styled(
            truncate_str(&spec.detail, usize::from(inner.width)),
            theme.muted_style(),
        ))),
        row2,
    );
}

/// Inline Unicode horizontal bar meter (`████░░░░`).
pub fn meter_bar(value: i64, max: i64, width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    let filled = if max <= 0 || value <= 0 {
        0
    } else {
        usize::try_from((value.min(max).saturating_mul(width as i64) + max / 2) / max)
            .unwrap_or(0)
            .min(width)
    };
    format!("{}{}", "█".repeat(filled), "░".repeat(width.saturating_sub(filled)))
}

/// Render a clean centered empty / loading / error placeholder inside `area`.
pub fn render_empty_state(frame: &mut Frame<'_>, area: Rect, title: &str, subtitle: &str, tone: Tone, theme: Theme) {
    if area.width < 4 || area.height == 0 {
        return;
    }
    let lines = if subtitle.is_empty() || area.height < 2 {
        vec![Line::from(Span::styled(title, theme.chip_style(tone)))]
    } else {
        vec![
            Line::from(Span::styled(title, theme.chip_style(tone))),
            Line::from(Span::styled(subtitle, theme.muted_style())),
        ]
    };
    let top_pad = area.height.saturating_sub(u16::try_from(lines.len()).unwrap_or(2)) / 2;
    let target = Rect::new(
        area.x,
        area.y.saturating_add(top_pad),
        area.width,
        area.height.saturating_sub(top_pad),
    );
    frame.render_widget(
        Paragraph::new(lines)
            .alignment(ratatui::layout::Alignment::Center)
            .wrap(Wrap { trim: true }),
        target,
    );
}

/// Build a status badge span (`[Free]`, `[In use]`, etc.).
pub fn status_chip(label: &str, tone: Tone, theme: Theme) -> Span<'static> {
    Span::styled(format!("[{label}]"), theme.chip_style(tone))
}

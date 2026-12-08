//! Semantic color themes for the Ratatui TUI (Dark, Light, and `NO_COLOR` accessible fallback).

use ratatui::style::{Color, Modifier, Style};

use crate::proto::Platform;

/// Active visual theme mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ThemeMode {
    #[default]
    Dark,
    Light,
    NoColor,
}

impl ThemeMode {
    /// Toggle between Dark and Light (leaving `NoColor` intact when explicitly requested).
    #[must_use]
    pub const fn toggled(self) -> Self {
        match self {
            Self::Dark => Self::Light,
            Self::Light => Self::Dark,
            Self::NoColor => Self::NoColor,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dark => "dark",
            Self::Light => "light",
            Self::NoColor => "no-color",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "dark" => Some(Self::Dark),
            "light" => Some(Self::Light),
            "no-color" | "nocolor" | "mono" => Some(Self::NoColor),
            _ => None,
        }
    }
}

/// Resolve the starting theme from CLI override, config file, and `NO_COLOR` env var.
pub fn resolve_theme(cli_override: Option<ThemeMode>, config_theme: Option<&str>, no_color: bool) -> ThemeMode {
    if no_color || std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty()) {
        return ThemeMode::NoColor;
    }
    if let Some(m) = cli_override {
        return m;
    }
    config_theme.and_then(ThemeMode::parse).unwrap_or(ThemeMode::Dark)
}

/// Semantic tone for chips, badges, audit actions, and toasts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tone {
    Accent,
    Success,
    Warning,
    Danger,
    Neutral,
}

/// Concrete palette derived from [`ThemeMode`].
#[derive(Clone, Copy, Debug)]
pub struct Theme {
    pub mode: ThemeMode,
    pub fg: Color,
    pub muted: Color,
    pub bg: Color,
    pub surface: Color,
    pub border: Color,
    pub border_focus: Color,
    pub accent: Color,
    pub success: Color,
    pub warning: Color,
    pub danger: Color,
    pub android: Color,
    pub ios: Color,
    pub selection_bg: Color,
    pub selection_fg: Color,
    pub lease_bar_active: Color,
    pub lease_bar_ended: Color,
}

impl Theme {
    pub const fn from_mode(mode: ThemeMode) -> Self {
        match mode {
            ThemeMode::Dark => Self {
                mode,
                fg: Color::Rgb(232, 236, 244),
                muted: Color::Rgb(138, 148, 166),
                bg: Color::Reset,
                surface: Color::Rgb(26, 30, 39),
                border: Color::Rgb(62, 70, 88),
                border_focus: Color::Rgb(108, 166, 255),
                accent: Color::Rgb(108, 166, 255),
                success: Color::Rgb(74, 210, 134),
                warning: Color::Rgb(245, 190, 79),
                danger: Color::Rgb(242, 102, 114),
                android: Color::Rgb(74, 210, 134),
                ios: Color::Rgb(108, 166, 255),
                selection_bg: Color::Rgb(42, 54, 78),
                selection_fg: Color::Rgb(245, 248, 255),
                lease_bar_active: Color::Rgb(108, 166, 255),
                lease_bar_ended: Color::Rgb(72, 112, 160),
            },
            ThemeMode::Light => Self {
                mode,
                fg: Color::Rgb(24, 28, 36),
                muted: Color::Rgb(100, 110, 128),
                bg: Color::Reset,
                surface: Color::Rgb(240, 243, 248),
                border: Color::Rgb(186, 194, 208),
                border_focus: Color::Rgb(34, 98, 214),
                accent: Color::Rgb(34, 98, 214),
                success: Color::Rgb(20, 138, 72),
                warning: Color::Rgb(178, 112, 10),
                danger: Color::Rgb(196, 42, 56),
                android: Color::Rgb(20, 138, 72),
                ios: Color::Rgb(34, 98, 214),
                selection_bg: Color::Rgb(214, 228, 252),
                selection_fg: Color::Rgb(16, 22, 32),
                lease_bar_active: Color::Rgb(34, 98, 214),
                lease_bar_ended: Color::Rgb(110, 146, 204),
            },
            ThemeMode::NoColor => Self {
                mode,
                fg: Color::Reset,
                muted: Color::Reset,
                bg: Color::Reset,
                surface: Color::Reset,
                border: Color::Reset,
                border_focus: Color::Reset,
                accent: Color::Reset,
                success: Color::Reset,
                warning: Color::Reset,
                danger: Color::Reset,
                android: Color::Reset,
                ios: Color::Reset,
                selection_bg: Color::Reset,
                selection_fg: Color::Reset,
                lease_bar_active: Color::Reset,
                lease_bar_ended: Color::Reset,
            },
        }
    }

    pub const fn text(self) -> Style {
        Style::new().fg(self.fg)
    }

    pub const fn bold(self) -> Style {
        Style::new().fg(self.fg).add_modifier(Modifier::BOLD)
    }

    pub const fn muted_style(self) -> Style {
        if matches!(self.mode, ThemeMode::NoColor) {
            Style::new().add_modifier(Modifier::DIM)
        } else {
            Style::new().fg(self.muted)
        }
    }

    pub const fn border_style(self, focused: bool) -> Style {
        if matches!(self.mode, ThemeMode::NoColor) {
            if focused {
                Style::new().add_modifier(Modifier::BOLD)
            } else {
                Style::new().add_modifier(Modifier::DIM)
            }
        } else if focused {
            Style::new().fg(self.border_focus)
        } else {
            Style::new().fg(self.border)
        }
    }

    pub const fn title_style(self, focused: bool) -> Style {
        if focused {
            Style::new().fg(self.border_focus).add_modifier(Modifier::BOLD)
        } else {
            Style::new().fg(self.fg).add_modifier(Modifier::BOLD)
        }
    }

    pub const fn highlight_row(self) -> Style {
        if matches!(self.mode, ThemeMode::NoColor) {
            Style::new()
                .add_modifier(Modifier::REVERSED)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::new()
                .bg(self.selection_bg)
                .fg(self.selection_fg)
                .add_modifier(Modifier::BOLD)
        }
    }

    pub const fn tab_active(self) -> Style {
        if matches!(self.mode, ThemeMode::NoColor) {
            Style::new()
                .add_modifier(Modifier::REVERSED)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::new()
                .fg(self.accent)
                .add_modifier(Modifier::BOLD)
                .add_modifier(Modifier::UNDERLINED)
        }
    }

    pub const fn tab_inactive(self) -> Style {
        self.muted_style()
    }

    pub const fn tone_color(self, tone: Tone) -> Color {
        match tone {
            Tone::Accent => self.accent,
            Tone::Success => self.success,
            Tone::Warning => self.warning,
            Tone::Danger => self.danger,
            Tone::Neutral => self.muted,
        }
    }

    pub const fn tone_style(self, tone: Tone) -> Style {
        if matches!(self.mode, ThemeMode::NoColor) {
            match tone {
                Tone::Danger | Tone::Accent => Style::new().add_modifier(Modifier::BOLD),
                Tone::Warning => Style::new().add_modifier(Modifier::UNDERLINED),
                Tone::Success => Style::new(),
                Tone::Neutral => Style::new().add_modifier(Modifier::DIM),
            }
        } else {
            Style::new().fg(self.tone_color(tone))
        }
    }

    pub const fn chip_style(self, tone: Tone) -> Style {
        self.tone_style(tone).add_modifier(Modifier::BOLD)
    }

    pub const fn platform_color(self, platform: Platform) -> Color {
        match platform {
            Platform::Android => self.android,
            Platform::Ios => self.ios,
        }
    }

    pub const fn platform_style(self, platform: Platform) -> Style {
        Style::new().fg(self.platform_color(platform))
    }

    pub const fn modal_bg(self) -> Style {
        if matches!(self.mode, ThemeMode::NoColor) {
            Style::new()
        } else {
            Style::new().bg(self.surface).fg(self.fg)
        }
    }

    pub const fn key_hint(self) -> Style {
        Style::new().fg(self.accent).add_modifier(Modifier::BOLD)
    }
}

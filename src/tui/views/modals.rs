//! Centered modal overlays: Command Palette, New Lease, Access/Handover, Renew, Release,
//! Admin Disable/Enable, Screenshot Saved, Audit Detail Inspector, Hub Switcher, Join Hub, and Help.

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect, Size};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Clear, List, ListItem, ListState, Paragraph, Wrap};
use tui_scrollview::{ScrollView, ScrollViewState};

use crate::tui::metrics::{fmt_date_time, fmt_duration, fmt_relative, format_lease_exports, mask_secret, truncate_str};
use crate::tui::state::{
    AppState, AuditInspectorModal, CommandPaletteState, DisableModal, JoinHubForm, LeaseAccessModal, LeaseField,
    LeaseForm, LeaseFormFlags, Modal, ReleaseModal, RenewModal, ScreenshotModal,
};
use crate::tui::theme::{Theme, Tone};
use crate::tui::widgets::{centered_rect, spinner_frame};

pub fn render_modal(frame: &mut Frame<'_>, area: Rect, state: &AppState, modal: &Modal, now: i64, theme: Theme) {
    if area.width < 12 || area.height < 6 {
        return;
    }
    match modal {
        Modal::CommandPalette(cp) => render_command_palette(frame, area, state, cp, theme),
        Modal::NewLease(form) => render_new_lease(frame, area, state, form, now, theme),
        Modal::LeaseAccess(acc) => render_lease_access(frame, area, state, acc, now, theme),
        Modal::RenewLease(rm) => render_renew(frame, area, rm, theme),
        Modal::ReleaseConfirm(rel) => render_release(frame, area, rel, theme),
        Modal::DisableDevice(dm) => render_disable(frame, area, dm, theme),
        Modal::ScreenshotSaved(shot) => render_screenshot(frame, area, shot, theme),
        Modal::AuditInspector(ai) => render_audit_inspector(frame, area, ai, now, theme),
        Modal::HubSwitcher { selected } => render_hub_switcher(frame, area, state, *selected, theme),
        Modal::JoinHub(form) => render_join_hub(frame, area, state, form, theme),
        Modal::Help { scroll } => render_help(frame, area, *scroll, theme),
    }
}

fn modal_shell(frame: &mut Frame<'_>, rect: Rect, title: &str, theme: Theme) -> Rect {
    frame.render_widget(Clear, rect);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(theme.border_style(true))
        .style(theme.modal_bg())
        .title(Span::styled(format!(" {title} "), theme.title_style(true)));
    let inner = block.inner(rect);
    frame.render_widget(block, rect);
    inner
}

fn render_command_palette(frame: &mut Frame<'_>, area: Rect, state: &AppState, cp: &CommandPaletteState, theme: Theme) {
    let rect = centered_rect(area, 70, 65, 76, 22);
    let inner = modal_shell(frame, rect, "Command Palette (Ctrl+K)", theme);
    if inner.width < 8 || inner.height < 3 {
        return;
    }

    let [input_area, list_area, foot_area] =
        Layout::vertical([Constraint::Length(1), Constraint::Min(1), Constraint::Length(1)]).areas(inner);

    let mut prompt_spans = vec![Span::styled("> ", theme.key_hint())];
    prompt_spans.extend(
        cp.query
            .display_line("Search pages, devices, agents, actions…", true, theme)
            .spans,
    );
    frame.render_widget(Paragraph::new(Line::from(prompt_spans)), input_area);

    let items = state.command_items(cp.query.value());
    if items.is_empty() {
        frame.render_widget(
            Paragraph::new(Span::styled("Nothing matches.", theme.muted_style())),
            list_area,
        );
    } else {
        let list_items: Vec<ListItem<'_>> = items
            .iter()
            .map(|it| {
                ListItem::new(Line::from(vec![
                    Span::styled(format!("[{:<7}] ", it.group), theme.muted_style()),
                    Span::styled(truncate_str(&it.title, 34), theme.bold()),
                    Span::styled(format!("  {}", truncate_str(&it.subtitle, 28)), theme.muted_style()),
                ]))
            })
            .collect();
        let mut ls = ListState::default().with_selected(Some(cp.selected.min(items.len() - 1)));
        let list = List::new(list_items)
            .highlight_style(theme.highlight_row())
            .highlight_symbol("▸ ");
        frame.render_stateful_widget(list, list_area, &mut ls);
    }

    frame.render_widget(
        Paragraph::new(Span::styled("Enter open · ↑/↓ move · Esc close", theme.muted_style())),
        foot_area,
    );
}

fn render_new_lease(frame: &mut Frame<'_>, area: Rect, state: &AppState, form: &LeaseForm, now: i64, theme: Theme) {
    let rect = centered_rect(area, 72, 78, 72, 22);
    let inner = modal_shell(frame, rect, "New Lease", theme);
    if inner.width < 10 || inner.height < 4 {
        return;
    }

    if let Some(started_at) = form.submitting_since {
        let elapsed = fmt_duration((now - started_at).max(0));
        let lines = vec![
            Line::default(),
            Line::from(vec![
                Span::styled(
                    format!("{} ", spinner_frame(state.tick)),
                    theme.chip_style(Tone::Accent),
                ),
                Span::styled(format!("Allocating & preparing device… ({elapsed})"), theme.bold()),
            ]),
            Line::default(),
            Line::from(Span::styled(
                "Virtual devices may take 1-2 min on cold boot; queued requests wait up to --wait.",
                theme.muted_style(),
            )),
            Line::default(),
            Line::from(Span::styled("Press Esc to cancel this wait.", theme.key_hint())),
        ];
        frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
        return;
    }

    let check = |bit: u8| if form.flags.has(bit) { "[x]" } else { "[ ]" };
    let mut lines = vec![
        form_row(
            form.focus == LeaseField::Device,
            "Device ID",
            form.device
                .display_line("(optional: auto-allocate)", form.focus == LeaseField::Device, theme),
            theme,
        ),
        form_row(
            form.focus == LeaseField::Platform,
            "Platform",
            Line::from(Span::styled(format!("< {} >", form.platform.label()), theme.text())),
            theme,
        ),
        form_row(
            form.focus == LeaseField::Kind,
            "Kind",
            Line::from(Span::styled(format!("< {} >", form.kind.label()), theme.text())),
            theme,
        ),
        form_row(
            form.focus == LeaseField::Model,
            "Model contains",
            form.model
                .display_line("(any model)", form.focus == LeaseField::Model, theme),
            theme,
        ),
        form_row(
            form.focus == LeaseField::Os,
            "OS / Range",
            form.os
                .display_line("e.g. 18.5 or >=16", form.focus == LeaseField::Os, theme),
            theme,
        ),
        form_row(
            form.focus == LeaseField::Mode,
            "Boot Mode",
            Line::from(Span::styled(format!("< {} >", form.mode.label()), theme.text())),
            theme,
        ),
        form_row(
            form.focus == LeaseField::Minutes,
            "Minutes",
            form.minutes
                .display_line("hub default (60)", form.focus == LeaseField::Minutes, theme),
            theme,
        ),
        form_row(
            form.focus == LeaseField::Wait,
            "Wait (sec)",
            form.wait
                .display_line("0 (fail if busy)", form.focus == LeaseField::Wait, theme),
            theme,
        ),
        form_row(
            form.focus == LeaseField::Purpose,
            "Purpose",
            form.purpose
                .display_line("ticket, PR, manual test…", form.focus == LeaseField::Purpose, theme),
            theme,
        ),
        form_row(
            form.focus == LeaseField::AgentDevice,
            "agent-device",
            Line::from(Span::styled(
                format!("{} Start agent-device proxy", check(LeaseFormFlags::AGENT_DEVICE)),
                theme.text(),
            )),
            theme,
        ),
        form_row(
            form.focus == LeaseField::Sticky,
            "Sticky",
            Line::from(Span::styled(
                format!("{} Prefer last used device", check(LeaseFormFlags::STICKY)),
                theme.text(),
            )),
            theme,
        ),
        form_row(
            form.focus == LeaseField::Ephemeral,
            "Ephemeral",
            Line::from(Span::styled(
                format!("{} Clean virtual state on release", check(LeaseFormFlags::EPHEMERAL)),
                theme.text(),
            )),
            theme,
        ),
        form_row(
            form.focus == LeaseField::AdbConnect,
            "Auto adb connect",
            Line::from(Span::styled(
                format!("{} Run `adb connect` on success", check(LeaseFormFlags::ADB_CONNECT)),
                theme.text(),
            )),
            theme,
        ),
    ];

    if let Some(err) = &form.error {
        lines.push(Line::default());
        lines.push(Line::from(Span::styled(
            format!("Error: {err}"),
            theme.chip_style(Tone::Danger),
        )));
    }
    lines.push(Line::default());
    lines.push(Line::from(Span::styled(
        "Tab/↑↓ move · Space toggle/cycle · Enter submit · Esc cancel",
        theme.muted_style(),
    )));

    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
}

fn form_row<'a>(active: bool, label: &str, value_line: Line<'a>, theme: Theme) -> Line<'a> {
    let prefix = if active { "▸ " } else { "  " };
    let lbl_style = if active { theme.key_hint() } else { theme.muted_style() };
    let mut spans = vec![Span::styled(format!("{prefix}{label:<16} "), lbl_style)];
    spans.extend(value_line.spans);
    Line::from(spans)
}

fn render_lease_access(
    frame: &mut Frame<'_>,
    area: Rect,
    state: &AppState,
    acc: &LeaseAccessModal,
    now: i64,
    theme: Theme,
) {
    let rect = centered_rect(area, 76, 75, 82, 22);
    let inner = modal_shell(frame, rect, &format!("Lease Access · {}", acc.lease.id), theme);
    if inner.width < 10 || inner.height < 4 {
        return;
    }

    let mut lines = vec![
        Line::from(vec![
            Span::styled("Device: ", theme.muted_style()),
            Span::styled(&acc.lease.device_name, theme.bold()),
            Span::styled(
                format!(
                    " ({}) · expires {}",
                    acc.lease.device_id,
                    fmt_relative(acc.lease.expires_at, now)
                ),
                theme.muted_style(),
            ),
        ]),
        Line::default(),
    ];

    let exports = format_lease_exports(&acc.lease, !acc.reveal_tokens);
    for l in exports.lines() {
        lines.push(Line::from(Span::styled(l.to_string(), theme.text())));
    }

    if let Some(access) = &acc.lease.access
        && (access.stream_url.is_some() || access.mjpeg_url.is_some())
    {
        lines.push(Line::default());
        if let Some(u) = &access.stream_url {
            lines.push(Line::from(Span::styled(
                format!("AVCC stream:  {u}"),
                theme.muted_style(),
            )));
        }
        if let Some(u) = &access.mjpeg_url {
            lines.push(Line::from(Span::styled(
                format!("MJPEG stream: {u}"),
                theme.muted_style(),
            )));
        }
    }

    lines.push(Line::default());
    if acc.handover_loading {
        lines.push(Line::from(Span::styled(
            format!("{} Minting scoped handover token…", spinner_frame(state.tick)),
            theme.tone_style(Tone::Accent),
        )));
    } else if let Some(ho) = &acc.handover {
        let shown = if acc.reveal_tokens {
            ho.token.clone()
        } else {
            mask_secret(&ho.token)
        };
        lines.push(Line::from(vec![
            Span::styled("Handover token: ", theme.chip_style(Tone::Success)),
            Span::styled(shown, theme.text()),
            Span::styled(
                format!(" (exp {})", fmt_relative(ho.expires_at, now)),
                theme.muted_style(),
            ),
        ]));
    }

    lines.push(Line::default());
    let mut hints = vec!["[c] Copy env", "[t] Reveal/mask", "[h] Mint handover"];
    if acc.handover.is_some() {
        hints.push("[H] Copy handover");
    }
    if acc.lease.access.as_ref().and_then(|a| a.adb.as_ref()).is_some() {
        hints.extend(["[a] Run adb connect", "[x] Copy adb"]);
    }
    hints.push("[Esc] Close");
    lines.push(Line::from(Span::styled(hints.join("  "), theme.key_hint())));

    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
}

fn render_renew(frame: &mut Frame<'_>, area: Rect, rm: &RenewModal, theme: Theme) {
    let rect = centered_rect(area, 56, 40, 56, 10);
    let inner = modal_shell(frame, rect, "Renew Lease", theme);
    if inner.width < 10 || inner.height < 3 {
        return;
    }

    let mut lines = vec![
        Line::from(vec![
            Span::styled("Device: ", theme.muted_style()),
            Span::styled(&rm.device_label, theme.bold()),
            Span::styled(format!(" ({})", rm.lease_id), theme.muted_style()),
        ]),
        Line::default(),
    ];
    let mut input_spans = vec![Span::styled("Extend by minutes: ", theme.key_hint())];
    input_spans.extend(rm.minutes.display_line("hub default", true, theme).spans);
    lines.push(Line::from(input_spans));
    lines.push(Line::from(Span::styled(
        "Presets (when empty): 1=30m  2=60m  3=120m  4=240m",
        theme.muted_style(),
    )));
    if let Some(err) = &rm.error {
        lines.push(Line::from(Span::styled(err.as_str(), theme.chip_style(Tone::Danger))));
    }
    lines.push(Line::default());
    lines.push(Line::from(Span::styled(
        "Enter confirm · Esc cancel",
        theme.muted_style(),
    )));

    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
}

fn render_release(frame: &mut Frame<'_>, area: Rect, rel: &ReleaseModal, theme: Theme) {
    let rect = centered_rect(area, 58, 42, 60, 11);
    let title = if rel.is_revoke {
        "Revoke Lease (Admin)"
    } else {
        "Release Lease"
    };
    let inner = modal_shell(frame, rect, title, theme);
    if inner.width < 10 || inner.height < 3 {
        return;
    }

    let mut lines = vec![
        Line::from(vec![
            Span::styled("Device: ", theme.muted_style()),
            Span::styled(&rel.device_label, theme.bold()),
        ]),
        Line::from(vec![
            Span::styled("Lease:  ", theme.muted_style()),
            Span::styled(&rel.lease_id, theme.text()),
            Span::styled(format!("  (holder: {})", rel.holder), theme.muted_style()),
        ]),
    ];
    if rel.is_revoke {
        lines.push(Line::default());
        lines.push(Line::from(Span::styled(
            "Warning: This lease belongs to another principal and will be revoked.",
            theme.chip_style(Tone::Warning),
        )));
    }
    if rel.is_virtual {
        let box_str = if rel.stop_virtual { "[x]" } else { "[ ]" };
        lines.push(Line::default());
        lines.push(Line::from(Span::styled(
            format!("{box_str} Also stop virtual device (Space/s to toggle)"),
            theme.text(),
        )));
    }
    lines.push(Line::default());
    lines.push(Line::from(Span::styled(
        "Enter/y confirm · Esc/n cancel",
        theme.key_hint(),
    )));

    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
}

fn render_disable(frame: &mut Frame<'_>, area: Rect, dm: &DisableModal, theme: Theme) {
    let rect = centered_rect(area, 58, 40, 60, 10);
    let title = if dm.currently_disabled {
        "Enable Device (Admin)"
    } else {
        "Disable Device (Admin)"
    };
    let inner = modal_shell(frame, rect, title, theme);
    if inner.width < 10 || inner.height < 3 {
        return;
    }

    let mut lines = vec![
        Line::from(vec![
            Span::styled("Device: ", theme.muted_style()),
            Span::styled(&dm.device_label, theme.bold()),
            Span::styled(format!(" ({})", dm.device_id), theme.muted_style()),
        ]),
        Line::default(),
    ];
    if dm.currently_disabled {
        lines.push(Line::from(Span::styled(
            "Return this device to the available pool and wake waiting lease requests?",
            theme.text(),
        )));
    } else {
        let mut spans = vec![Span::styled("Maintenance note: ", theme.key_hint())];
        spans.extend(dm.note.display_line("(optional reason)", true, theme).spans);
        lines.push(Line::from(spans));
    }
    lines.push(Line::default());
    lines.push(Line::from(Span::styled(
        "Enter confirm · Esc cancel",
        theme.muted_style(),
    )));

    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
}

fn render_screenshot(frame: &mut Frame<'_>, area: Rect, shot: &ScreenshotModal, theme: Theme) {
    let rect = centered_rect(area, 64, 38, 68, 9);
    let inner = modal_shell(frame, rect, "Screenshot Saved", theme);
    if inner.width < 10 || inner.height < 3 {
        return;
    }
    let kb = shot.bytes / 1024;
    let lines = vec![
        Line::from(vec![
            Span::styled("Device: ", theme.muted_style()),
            Span::styled(&shot.device_label, theme.bold()),
            Span::styled(format!("  ({kb} KB)"), theme.muted_style()),
        ]),
        Line::from(vec![
            Span::styled("File:   ", theme.muted_style()),
            Span::styled(shot.path.display().to_string(), theme.text()),
        ]),
        Line::default(),
        Line::from(Span::styled(
            "[o] Open in OS viewer   [c] Copy path   [Esc] Close",
            theme.key_hint(),
        )),
    ];
    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
}

fn render_audit_inspector(frame: &mut Frame<'_>, area: Rect, ai: &AuditInspectorModal, now: i64, theme: Theme) {
    let rect = centered_rect(area, 76, 72, 82, 22);
    let inner = modal_shell(frame, rect, &format!("Audit Entry #{}", ai.entry.id), theme);
    if inner.width < 10 || inner.height < 4 {
        return;
    }

    let [body_area, foot_area] = Layout::vertical([Constraint::Min(2), Constraint::Length(1)]).areas(inner);

    let mut lines = vec![
        Line::from(vec![
            Span::styled("Time:      ", theme.muted_style()),
            Span::styled(
                format!(
                    "{} ({})",
                    fmt_date_time(ai.entry.ts, now),
                    fmt_relative(ai.entry.ts, now)
                ),
                theme.text(),
            ),
        ]),
        Line::from(vec![
            Span::styled("Action:    ", theme.muted_style()),
            Span::styled(&ai.entry.action, theme.bold()),
        ]),
        Line::from(vec![
            Span::styled("Principal: ", theme.muted_style()),
            Span::styled(&ai.entry.principal, theme.text()),
        ]),
        Line::from(vec![
            Span::styled("Node / IP: ", theme.muted_style()),
            Span::styled(
                format!(
                    "{} / {}",
                    ai.entry.node.as_deref().unwrap_or("–"),
                    ai.entry.src_ip.as_deref().unwrap_or("–")
                ),
                theme.text(),
            ),
        ]),
        Line::from(vec![
            Span::styled("Device:    ", theme.muted_style()),
            Span::styled(ai.entry.device_id.as_deref().unwrap_or("–"), theme.text()),
        ]),
        Line::from(vec![
            Span::styled("Lease:     ", theme.muted_style()),
            Span::styled(ai.entry.lease_id.as_deref().unwrap_or("–"), theme.text()),
        ]),
        Line::default(),
        Line::from(Span::styled("Detail:", theme.bold())),
    ];

    if let Some(raw) = &ai.entry.detail {
        let pretty = serde_json::from_str::<serde_json::Value>(raw)
            .ok()
            .and_then(|v| serde_json::to_string_pretty(&v).ok())
            .unwrap_or_else(|| raw.clone());
        for line in pretty.lines() {
            lines.push(Line::from(Span::styled(line.to_string(), theme.text())));
        }
    } else {
        lines.push(Line::from(Span::styled("(none)", theme.muted_style())));
    }

    let content_h = u16::try_from(lines.len()).unwrap_or(1).max(1);
    if content_h <= body_area.height || body_area.width < 4 || body_area.height < 2 {
        frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), body_area);
    } else {
        let content_w = body_area.width.saturating_sub(1).max(1);
        let mut sv = ScrollView::new(Size::new(content_w, content_h));
        sv.render_widget(
            Paragraph::new(lines).wrap(Wrap { trim: false }),
            Rect::new(0, 0, content_w, content_h),
        );
        let max_off = content_h.saturating_sub(body_area.height);
        let mut sv_state = ScrollViewState::with_offset(Position::new(0, ai.scroll.min(max_off)));
        frame.render_stateful_widget(sv, body_area, &mut sv_state);
    }

    frame.render_widget(
        Paragraph::new(Span::styled(
            "j/k scroll · y copy · d device · L lease · Esc close",
            theme.key_hint(),
        )),
        foot_area,
    );
}

fn render_hub_switcher(frame: &mut Frame<'_>, area: Rect, state: &AppState, selected: usize, theme: Theme) {
    let rect = centered_rect(area, 74, 62, 84, 20);
    let title = format!("Hub Switcher · active: {}", truncate_str(&state.hub_name, 20));
    let inner = modal_shell(frame, rect, &title, theme);
    if inner.width < 10 || inner.height < 4 {
        return;
    }

    let [hdr_area, list_area, foot_area] =
        Layout::vertical([Constraint::Length(1), Constraint::Min(1), Constraint::Length(1)]).areas(inner);

    let hdr = truncate_str(
        &format!("Current: {} ({})", state.hub_name, state.hub_url),
        usize::from(hdr_area.width),
    );
    frame.render_widget(Paragraph::new(Span::styled(hdr, theme.muted_style())), hdr_area);

    if state.hub_profiles.is_empty() {
        frame.render_widget(
            Paragraph::new(Span::styled(
                "No hubs configured. Press 'a' to join a remote hub.",
                theme.muted_style(),
            )),
            list_area,
        );
    } else {
        let url_w = usize::from(list_area.width.saturating_sub(32)).clamp(8, 42);
        let list_items: Vec<ListItem<'_>> = state
            .hub_profiles
            .iter()
            .map(|hub| {
                let (marker, marker_tone) = if hub.active {
                    ("● ", Tone::Success)
                } else {
                    ("  ", Tone::Neutral)
                };
                let name_txt = truncate_str(&hub.name, 14);
                let url_txt = truncate_str(&hub.url, url_w);
                let auth_tone = if hub.is_local { Tone::Accent } else { Tone::Neutral };
                ListItem::new(Line::from(vec![
                    Span::styled(marker, theme.tone_style(marker_tone)),
                    Span::styled(format!("{name_txt:<14} "), theme.bold()),
                    Span::styled(url_txt, theme.text()),
                    Span::raw("  "),
                    Span::styled(
                        format!("[{}]", truncate_str(&hub.auth, 12)),
                        theme.tone_style(auth_tone),
                    ),
                ]))
            })
            .collect();
        let sel = selected.min(list_items.len().saturating_sub(1));
        let mut ls = ListState::default().with_selected(Some(sel));
        let list = List::new(list_items)
            .highlight_style(theme.highlight_row())
            .highlight_symbol("▸ ");
        frame.render_stateful_widget(list, list_area, &mut ls);
    }

    let foot = truncate_str(
        "Enter switch · a join new · x/Del remove · j/k move · Esc close",
        usize::from(foot_area.width),
    );
    frame.render_widget(Paragraph::new(Span::styled(foot, theme.key_hint())), foot_area);
}

fn render_join_hub(frame: &mut Frame<'_>, area: Rect, state: &AppState, form: &JoinHubForm, theme: Theme) {
    let rect = centered_rect(area, 72, 56, 76, 15);
    let inner = modal_shell(frame, rect, "Join Remote Hub", theme);
    if inner.width < 10 || inner.height < 4 {
        return;
    }

    if form.submitting {
        let lines = vec![
            Line::default(),
            Line::from(vec![
                Span::styled(
                    format!("{} ", spinner_frame(state.tick)),
                    theme.chip_style(Tone::Accent),
                ),
                Span::styled("Probing hub (/healthz & /v1/whoami)…", theme.bold()),
            ]),
            Line::default(),
            Line::from(Span::styled(
                truncate_str(form.url.value().trim(), usize::from(inner.width)),
                theme.muted_style(),
            )),
            Line::default(),
            Line::from(Span::styled("Press Esc to return to Hub Switcher.", theme.key_hint())),
        ];
        frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
        return;
    }

    let mut lines = vec![
        Line::from(Span::styled(
            "Connect to a remote farm hub and save it in ~/.config/farm/config.toml.",
            theme.muted_style(),
        )),
        Line::default(),
        form_row(
            form.field == 0,
            "Hub URL",
            form.url
                .display_line("https://farm.example.ts.net", form.field == 0, theme),
            theme,
        ),
        form_row(
            form.field == 1,
            "Alias (opt)",
            form.name
                .display_line("(auto-derived from host)", form.field == 1, theme),
            theme,
        ),
        form_row(
            form.field == 2,
            "Token file (opt)",
            form.token_file
                .display_line("(optional, omit for Tailscale)", form.field == 2, theme),
            theme,
        ),
    ];

    if let Some(err) = &form.error {
        lines.push(Line::default());
        lines.push(Line::from(Span::styled(
            format!("Error: {err}"),
            theme.chip_style(Tone::Danger),
        )));
    }

    lines.push(Line::default());
    lines.push(Line::from(Span::styled(
        "Tab/Shift+Tab field · Enter connect & save · Esc back",
        theme.key_hint(),
    )));

    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
}

fn render_help(frame: &mut Frame<'_>, area: Rect, scroll: u16, theme: Theme) {
    let rect = centered_rect(area, 76, 78, 82, 24);
    let inner = modal_shell(frame, rect, "Keybindings & Help", theme);
    if inner.width < 10 || inner.height < 4 {
        return;
    }
    let [body_area, foot_area] = Layout::vertical([Constraint::Min(2), Constraint::Length(1)]).areas(inner);

    let sections: [(&str, &[(&str, &str)]); 4] = [
        (
            "Global",
            &[
                ("1 .. 5", "Switch tab (Overview, Devices, Leases, Usage, Audit)"),
                (
                    "Ctrl+K / :",
                    "Open Command Palette (jump to pages, devices, agents, actions)",
                ),
                ("n", "Open New Lease allocation dialog"),
                ("H", "Open Hub Switcher (switch, join, or remove hubs)"),
                ("r", "Force refresh active view"),
                ("T", "Toggle Dark / Light theme"),
                ("?", "Toggle this Help overlay"),
                ("q / Ctrl+C", "Quit farm TUI"),
            ],
        ),
        (
            "Navigation & Filtering",
            &[
                ("j / k / ↑ / ↓", "Move selection (Ctrl+D/U, PgDn/PgUp, g/G for jumps)"),
                ("Tab / Shift+Tab", "Cycle focused panel / section"),
                ("Enter", "Open Device Detail (or confirm modal)"),
                (
                    "Esc / Backspace",
                    "Close modal / clear search / return from Device Detail",
                ),
                ("/", "Start inline search filter"),
                (
                    "p / A / f / s / o",
                    "Cycle Platform / Agent / Status-Action / Sort / Direction",
                ),
                ("[ / ]", "Step time window (24h / 7d / 30d / 90d)"),
                ("c", "Clear all filters on current tab"),
            ],
        ),
        (
            "Device & Lease Actions",
            &[
                ("l", "Lease selected device"),
                ("e", "Renew active lease"),
                ("x / X", "Release lease (X defaults stop=true on virtual devices)"),
                ("y", "Open Access / Env modal (reveal tokens, mint handover token)"),
                ("a", "Run `adb connect` for active Android lease"),
                ("S", "Capture and save device screenshot"),
                ("d", "Admin: Disable (with note) or Enable device"),
                ("D", "Admin: Drain / Undrain selected agent (Overview Agents pane)"),
                ("v / m / E", "Leases tab: Table/Gantt/Split · Mine/All · Export CSV"),
            ],
        ),
        (
            "Audit Log",
            &[
                ("i / Space", "Inspect full untruncated entry & pretty JSON detail"),
                ("M", "Load older audit entries (auto-loads near bottom)"),
                ("L / Enter", "Jump to referenced Lease / Device"),
                ("o", "Open VictoriaLogs / Grafana Explore URL in browser"),
            ],
        ),
    ];

    let mut lines = Vec::new();
    for (title, pairs) in sections {
        lines.push(Line::from(Span::styled(title, theme.chip_style(Tone::Accent))));
        for (k, desc) in pairs {
            lines.push(Line::from(vec![
                Span::styled(format!("  {k:<18} "), theme.key_hint()),
                Span::styled(*desc, theme.text()),
            ]));
        }
        lines.push(Line::default());
    }

    let content_h = u16::try_from(lines.len()).unwrap_or(1).max(1);
    if content_h <= body_area.height || body_area.width < 4 || body_area.height < 2 {
        frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), body_area);
    } else {
        let content_w = body_area.width.saturating_sub(1).max(1);
        let mut sv = ScrollView::new(Size::new(content_w, content_h));
        sv.render_widget(
            Paragraph::new(lines).wrap(Wrap { trim: true }),
            Rect::new(0, 0, content_w, content_h),
        );
        let max_off = content_h.saturating_sub(body_area.height);
        let mut sv_state = ScrollViewState::with_offset(Position::new(0, scroll.min(max_off)));
        frame.render_stateful_widget(sv, body_area, &mut sv_state);
    }

    frame.render_widget(
        Paragraph::new(Span::styled("j/k scroll · Esc/? close", theme.muted_style())),
        foot_area,
    );
}

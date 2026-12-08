//! Interactive Ratatui terminal management interface (`farm tui` / bare `farm` on TTY).

pub mod metrics;
pub mod state;
pub mod terminal;
pub mod theme;
pub mod update;
pub mod views;
pub mod widgets;
pub mod worker;

use std::io::{self, IsTerminal as _, Write as _};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, ValueEnum};
use crossterm::event::{Event, EventStream};
use futures_util::StreamExt as _;
use tokio::sync::mpsc;

use crate::api::{FarmClient, active_profile_name, load_config};
use crate::tui::state::{AppState, Effect, Msg, Tab, hub_choices_from_config};
use crate::tui::terminal::TerminalGuard;
use crate::tui::theme::{ThemeMode, resolve_theme};
use crate::tui::update::update;
use crate::tui::worker::Worker;
use crate::util::now;

/// Initial tab selection flag for `farm tui --tab ...`.
#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum TabArg {
    Overview,
    Devices,
    Leases,
    Usage,
    Audit,
}

impl From<TabArg> for Tab {
    fn from(value: TabArg) -> Self {
        match value {
            TabArg::Overview => Self::Overview,
            TabArg::Devices => Self::Devices,
            TabArg::Leases => Self::Leases,
            TabArg::Usage => Self::Usage,
            TabArg::Audit => Self::Audit,
        }
    }
}

/// Visual theme override flag for `farm tui --theme ...`.
#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThemeArg {
    Dark,
    Light,
}

impl From<ThemeArg> for ThemeMode {
    fn from(value: ThemeArg) -> Self {
        match value {
            ThemeArg::Dark => Self::Dark,
            ThemeArg::Light => Self::Light,
        }
    }
}

/// CLI arguments for `farm tui`.
#[derive(Args, Debug, Clone)]
pub struct TuiArgs {
    #[arg(long, value_enum, default_value_t = TabArg::Overview)]
    pub tab: TabArg,
    #[arg(long)]
    pub device: Option<String>,
    #[arg(long)]
    pub refresh: Option<u64>,
    #[arg(long, value_enum)]
    pub theme: Option<ThemeArg>,
}

/// Launch the interactive Ratatui TUI against `client` using the active configured profile name.
///
/// Returns exit code `2` cleanly if stdin/stdout is not attached to an interactive TTY.
pub async fn run(client: FarmClient, args: TuiArgs) -> anyhow::Result<ExitCode> {
    let profile_name = active_profile_name(&load_config());
    run_with_profile(client, profile_name, args).await
}

/// Launch the interactive Ratatui TUI against `client` with an explicit active hub `profile_name`.
///
/// Returns exit code `2` cleanly if stdin/stdout is not attached to an interactive TTY.
pub async fn run_with_profile(client: FarmClient, profile_name: String, args: TuiArgs) -> anyhow::Result<ExitCode> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        let _ = io::stderr().write_all(b"farm tui requires an interactive terminal (TTY)\n");
        return Ok(ExitCode::from(2));
    }

    let cfg = load_config();
    let refresh_secs = args.refresh.or(cfg.refresh_secs).unwrap_or(5).max(1);
    let theme_mode = resolve_theme(args.theme.map(ThemeMode::from), cfg.theme.as_deref(), false);
    let hub_url = client.base_url().to_string();
    let hub_profiles = hub_choices_from_config(&cfg, &profile_name, &hub_url);

    let mut guard = TerminalGuard::enter()?;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut worker = Worker::new(client, tx);
    worker.start_sse();

    let mut state = Box::new(
        AppState::new(hub_url, Tab::from(args.tab), args.device, refresh_secs, theme_mode)
            .with_hub_name(profile_name)
            .with_hub_profiles(hub_profiles),
    );

    let init_effects = update(&mut state, Msg::Init, now());
    for eff in init_effects {
        worker.dispatch(eff);
    }

    let mut events = EventStream::new();
    let mut tick_interval = tokio::time::interval(Duration::from_millis(250));
    tick_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();

    let run_result: anyhow::Result<()> = async {
        loop {
            if state.dirty {
                let ts = now();
                guard.terminal_mut().draw(|frame| views::render(frame, &state, ts))?;
                state.dirty = false;
            }
            if state.should_quit {
                break;
            }

            let msg = next_event(
                &mut events,
                &mut rx,
                &mut tick_interval,
                #[cfg(unix)]
                sigterm.as_mut(),
            )
            .await;

            let Some(msg) = msg else {
                break;
            };

            let effects = update(&mut state, msg, now());
            for eff in effects {
                if matches!(eff, Effect::Quit) {
                    state.should_quit = true;
                } else {
                    worker.dispatch(eff);
                }
            }
        }
        Ok(())
    }
    .await;

    guard.restore();
    run_result?;
    Ok(ExitCode::SUCCESS)
}

async fn next_event(
    events: &mut EventStream,
    rx: &mut mpsc::UnboundedReceiver<Msg>,
    tick_interval: &mut tokio::time::Interval,
    #[cfg(unix)] sigterm: Option<&mut tokio::signal::unix::Signal>,
) -> Option<Msg> {
    #[cfg(unix)]
    let term_fut = async {
        match sigterm {
            Some(s) => {
                s.recv().await;
            }
            None => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term_fut = std::future::pending::<()>();

    tokio::select! {
        maybe_ev = events.next() => {
            match maybe_ev {
                Some(Ok(Event::Key(k))) => Some(Msg::Key(k)),
                Some(Ok(Event::Paste(p))) => Some(Msg::Paste(p)),
                Some(Ok(Event::Mouse(m))) => Some(Msg::Mouse(m)),
                Some(Ok(Event::Resize(w, h))) => Some(Msg::Resize(w, h)),
                Some(Ok(_)) => Some(Msg::Tick),
                Some(Err(_)) | None => Some(Msg::QuitSignal),
            }
        }
        maybe_msg = rx.recv() => maybe_msg,
        _ = tick_interval.tick() => Some(Msg::Tick),
        _ = tokio::signal::ctrl_c() => Some(Msg::QuitSignal),
        () = term_fut => Some(Msg::QuitSignal),
    }
}

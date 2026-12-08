//! farm: unified device farm for Android and iOS physical phones, simulators, emulators and vphones.
//!
//! - `farm` / `farm tui`          interactive Ratatui terminal dashboard
//! - `farm hub`                   API, leases, sticky affinity, audit, adb ports, SSE events, streaming
//! - `farm agent`                 device host agent (USB phones, simulators, emulators, vphones)
//! - `farm ls | lease | run | ...` CLI & zero-config local daemon

use std::io::{self, IsTerminal as _, Write as _};
use std::process::ExitCode;

use clap::{CommandFactory as _, Parser, Subcommand};
use farm::tui::{TabArg, TuiArgs};
use farm::{agent, client, hub};

#[derive(Parser)]
#[command(name = "farm", version, about = "Unified Android and iOS device farm")]
struct Cli {
    #[command(flatten)]
    conn: client::Conn,
    #[command(subcommand)]
    cmd: Option<Top>,
}

#[derive(Subcommand)]
enum Top {
    /// Manage hubs, profiles, tokens, and agents, or run the hub server (`farm hub --config ...`).
    #[command(args_conflicts_with_subcommands = true)]
    Hub {
        #[arg(short, long)]
        config: Option<String>,
        #[command(subcommand)]
        action: Option<client::HubCmd>,
    },
    /// Join/leave a hub as a device host agent, manage its service, or run the agent (`farm agent --config ...`).
    #[command(args_conflicts_with_subcommands = true)]
    Agent {
        #[arg(short, long)]
        config: Option<String>,
        #[command(subcommand)]
        action: Option<client::AgentCmd>,
    },
    #[command(flatten)]
    Client(Box<client::Cmd>),
}

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,sqlx=warn,hyper=warn".into()),
        )
        .with_target(false)
        .with_ansi(io::stderr().is_terminal())
        .with_writer(io::stderr)
        .try_init();
}

fn resolve_agent_run_config(explicit: Option<String>) -> String {
    if let Some(cfg) = explicit {
        return cfg;
    }
    if let Ok(path) = farm::local::agent_config_path()
        && path.exists()
    {
        return path.display().to_string();
    }
    "/etc/farm/agent.toml".to_string()
}

#[tokio::main]
async fn main() -> ExitCode {
    farm::util::install_tls_provider();
    let cli = Cli::parse();
    let is_server = matches!(
        cli.cmd.as_ref(),
        Some(
            Top::Hub {
                action: None | Some(client::HubCmd::Serve { .. }),
                ..
            } | Top::Agent {
                action: None | Some(client::AgentCmd::Run { .. }),
                ..
            }
        )
    ) || matches!(
        cli.cmd.as_ref(),
        Some(Top::Client(cmd))
            if matches!(
                cmd.as_ref(),
                client::Cmd::Daemon {
                    action: client::DaemonCmd::Serve { .. }
                }
            )
    );
    if is_server {
        init_tracing();
    }
    match cli.cmd {
        Some(Top::Hub { config, action: None }) => {
            let cfg = config.as_deref().unwrap_or("/etc/farm/hub.toml");
            match hub::run(cfg).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    tracing::error!("{e:#}");
                    ExitCode::FAILURE
                }
            }
        }
        Some(Top::Hub {
            action: Some(client::HubCmd::Serve { config }),
            ..
        }) => match hub::run(&config).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                tracing::error!("{e:#}");
                ExitCode::FAILURE
            }
        },
        Some(Top::Hub {
            action: Some(action), ..
        }) => client::run(cli.conn, client::Cmd::Hub(action)).await,
        Some(Top::Agent { config, action: None }) => {
            let cfg = config.as_deref().unwrap_or("/etc/farm/agent.toml");
            match agent::run(cfg).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    tracing::error!("{e:#}");
                    ExitCode::FAILURE
                }
            }
        }
        Some(Top::Agent {
            action: Some(client::AgentCmd::Run { config }),
            ..
        }) => {
            let cfg = resolve_agent_run_config(config);
            match agent::run(&cfg).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    tracing::error!("{e:#}");
                    ExitCode::FAILURE
                }
            }
        }
        Some(Top::Agent {
            action: Some(action), ..
        }) => client::run(cli.conn, client::Cmd::Agent(action)).await,
        Some(Top::Client(cmd)) => client::run(cli.conn, *cmd).await,
        None => {
            if io::stdin().is_terminal() && io::stdout().is_terminal() && !cli.conn.json {
                let args = TuiArgs {
                    tab: TabArg::Overview,
                    device: None,
                    refresh: None,
                    theme: None,
                };
                client::run(cli.conn, client::Cmd::Tui(args)).await
            } else {
                let mut cmd = Cli::command();
                let mut stderr = io::stderr();
                let _ = cmd.write_help(&mut stderr);
                let _ = stderr.write_all(b"\n");
                ExitCode::from(2)
            }
        }
    }
}

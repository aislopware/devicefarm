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
    /// Run the hub server.
    Hub {
        #[arg(short, long, default_value = "/etc/farm/hub.toml")]
        config: String,
    },
    /// Run a device host agent.
    Agent {
        #[arg(short, long, default_value = "/etc/farm/agent.toml")]
        config: String,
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

#[tokio::main]
async fn main() -> ExitCode {
    farm::util::install_tls_provider();
    let cli = Cli::parse();
    let is_server = matches!(cli.cmd.as_ref(), Some(Top::Hub { .. } | Top::Agent { .. }))
        || matches!(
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
        Some(Top::Hub { config }) => match hub::run(&config).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                tracing::error!("{e:#}");
                ExitCode::FAILURE
            }
        },
        Some(Top::Agent { config }) => match agent::run(&config).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                tracing::error!("{e:#}");
                ExitCode::FAILURE
            }
        },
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

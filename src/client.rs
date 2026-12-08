//! Command-line client for `farm` (humans, CI pipelines, and AI coding agents).

#![allow(clippy::print_stderr, reason = "CLI diagnostics and JSON errors go to stderr")]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::time::Duration;

use clap::{Args, Subcommand};
use futures_util::future::join_all;
use serde::Serialize;
use serde_json::json;

use crate::agent::runner::{CommandRunner as _, CommandSpec, RealRunner};
use crate::api::{
    ApiError, AuditFilter, FarmClient, FarmConfig, HubProfile, HubSource, LeaseListFilter, UsageFilter,
    active_profile_name, config_path, derive_hub_name, load_config_from, masked_config_json, normalize_hub_url,
    resolve_target, resolve_target_with, save_config, validate_hub_name,
};
use crate::doctor::{CheckStatus, run_doctor_with_hub};
use crate::hub::streams::sniff_image_content_type;
use crate::local;
use crate::mcp;
use crate::passthrough::{
    PassthroughError, build_ad_args, disconnect_adb, ensure_adb_connected, exec_ad, exec_adb, exec_simctl,
    is_bridge_adb_target, run_adb_captured, run_simctl_captured,
};
use crate::proto::{DeviceKind, DeviceView, DriverKind, LeaseMode, LeaseRequest, LeaseView, Platform};
use crate::setup::{SetupTarget, instructions_json, instructions_markdown, run_setup_with_mcp};
use crate::tui::{self, TuiArgs};
use crate::util::{fmt_ts, is_loopback_url, local_state_dir};

#[derive(Args, Debug, Clone)]
pub struct Conn {
    /// Hub URL (overrides FARM_HUB and ~/.config/farm/config.toml).
    #[arg(long, env = "FARM_HUB", global = true)]
    pub hub: Option<String>,
    /// Named hub profile (overrides FARM_PROFILE and `current` in ~/.config/farm/config.toml).
    #[arg(long, env = "FARM_PROFILE", global = true)]
    pub profile: Option<String>,
    /// API token (CI); people on Tailscale or loopback need none.
    #[arg(long, env = "FARM_TOKEN", hide_env_values = true, global = true)]
    pub token: Option<String>,
    /// Use (and auto-start if needed) the zero-config local embedded daemon.
    #[arg(long, global = true)]
    pub local: bool,
    /// Print structured JSON output (and JSON errors on stderr).
    #[arg(long, global = true)]
    pub json: bool,
}

#[derive(Subcommand, Debug)]
pub enum Cmd {
    /// Launch the interactive Ratatui terminal dashboard.
    Tui(TuiArgs),
    /// Who the hub thinks you are (with effective lease limits).
    Whoami,
    /// Hub health, connected agents, queue depth, and log shipper status.
    Status,
    /// Virtual simulator/emulator models and runtimes across connected agents.
    Catalog,
    /// Currently waiting lease requests and why each is queued.
    Queue,
    /// List devices.
    Ls(LsArgs),
    /// Detailed device info, capabilities, active lease, and recent history.
    Inspect { device: String },
    /// Lease a device.
    Lease(LeaseArgs),
    /// Lease a device, run a command with exported env + auto-renew, and release on exit.
    Run(RunArgs),
    /// List your leases (or everyone's with --all).
    Leases(LeasesArgs),
    /// Extend an active lease.
    Renew {
        id: String,
        #[arg(short = 'm', long)]
        minutes: Option<u32>,
    },
    /// End a lease ("all" ends all of yours; --run ends all leases & queued waits for a CI run).
    Release(ReleaseArgs),
    /// Mint a single-lease scoped Bearer handover token for a sub-agent.
    Handover {
        id: String,
        #[arg(short = 'm', long)]
        minutes: Option<u32>,
    },
    /// Print shell exports (or JSON map with --json) for a lease (defaults to $FARM_LEASE or single active lease).
    Env { id: Option<String> },
    /// Save a PNG screenshot of a leased device or lease id (defaults to $FARM_LEASE or single active lease).
    Screenshot {
        /// Optional lease id or device id (defaults to $FARM_LEASE or your single active lease).
        target: Option<String>,
        #[arg(short, long, default_value = "screen.png")]
        out: String,
        /// Open the saved screenshot in the system viewer.
        #[arg(long)]
        open: bool,
    },
    /// Fetch recent device logs for an active lease (`adb logcat`, `simctl log show`, or vphone).
    Logs {
        /// Active lease id (defaults to $FARM_LEASE or your single active lease).
        #[arg(long)]
        lease: Option<String>,
        /// Number of trailing log lines to return.
        #[arg(short = 'n', long, default_value_t = 200)]
        lines: u32,
        /// Optional case-insensitive substring filter.
        #[arg(long)]
        filter: Option<String>,
    },
    /// Install an app artifact (`.apk`, `.app`, or `.ipa`) onto an active leased device.
    Install {
        /// Active lease id (defaults to $FARM_LEASE or your single active lease).
        #[arg(long)]
        lease: Option<String>,
        /// Local path to `.apk`, `.app`, or `.ipa`.
        path: PathBuf,
    },
    /// Open a URL or deep link on an active leased device.
    Open {
        /// Active lease id (defaults to $FARM_LEASE or your single active lease).
        #[arg(long)]
        lease: Option<String>,
        /// URL or deep link (e.g. `https://example.com` or `myapp://home`).
        url: String,
    },
    /// Query the audit log.
    Audit(AuditArgs),
    /// Fleet usage analytics.
    Usage(UsageArgs),
    /// Admin: take a device out of rotation.
    Disable { device: String, note: Option<String> },
    /// Admin: return a device to rotation.
    Enable { device: String },
    /// Run a guarded `agent-device` command scoped to an active lease.
    Ad {
        #[arg(long)]
        lease: Option<String>,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
        args: Vec<String>,
    },
    /// Run a guarded `xcrun simctl` command scoped to a local iOS Simulator lease.
    Simctl {
        #[arg(long)]
        lease: Option<String>,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
        args: Vec<String>,
    },
    /// Run a guarded `adb` command scoped to an active Android lease (auto-connects remote bridges).
    Adb {
        #[arg(long)]
        lease: Option<String>,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
        args: Vec<String>,
    },
    /// Manage the zero-config local embedded daemon.
    Daemon {
        #[command(subcommand)]
        action: DaemonCmd,
    },
    /// Manage saved local device baselines.
    Baseline {
        #[command(subcommand)]
        action: BaselineCmd,
    },
    /// Check host toolchains, daemon health, clipboard sync, disk space, and orphans.
    Doctor {
        /// Attempt safe automatic fixes (stale PID cleanup, Simulator.app clipboard sync).
        #[arg(long)]
        fix: bool,
        /// Remove orphaned staging/seed temporary directories.
        #[arg(long)]
        purge_orphans: bool,
    },
    /// Stop local daemon and clean local state (optionally deleting managed virtual devices).
    Nuke {
        #[arg(long)]
        delete_devices: bool,
        #[arg(short, long)]
        platform: Option<String>,
    },
    /// Start the stdio MCP JSON-RPC 2.0 server for AI coding agents.
    Mcp,
    /// Print concise operating instructions for AI coding agents.
    Instructions,
    /// Install the `farm` SKILL.md and print/install MCP setup for Onicode, Claude Code, Codex, and Antigravity.
    Setup {
        /// One or more targets (defaults to all targets).
        #[arg(long, value_enum)]
        target: Vec<SetupTarget>,
        /// Preview paths and snippets without writing files.
        #[arg(long)]
        dry_run: bool,
        /// Also register the `farm` MCP server in each target's MCP configuration file.
        #[arg(long)]
        install_mcp: bool,
    },
    /// Print sha256 of a token read from stdin (for hub.toml config).
    HashToken,
    /// Join a remote hub as a client profile (or as a device host agent with `--as-agent`).
    Join(JoinArgs),
    /// Switch back to local mode, remove a hub profile (`--remove`), or leave as an agent (`--agent`).
    Leave {
        /// Optional profile name to leave or remove.
        name: Option<String>,
        /// Delete the saved hub profile from `~/.config/farm/config.toml`.
        #[arg(long)]
        remove: bool,
        /// Leave as a device host agent (uninstall service and remove `agent.toml`).
        #[arg(long)]
        agent: bool,
        /// Keep `~/.config/farm/agent.toml` when leaving with `--agent`.
        #[arg(long)]
        keep_config: bool,
    },
    /// Switch active hub target (`<profile>` or `local`).
    Use { target: String },
    /// List configured hub profiles (shortcut for `farm hub ls`).
    Hubs {
        /// Probe each hub's `/healthz` and `/v1/status` concurrently.
        #[arg(long)]
        probe: bool,
    },
    /// Inspect and update `~/.config/farm/config.toml` safely (secrets always masked).
    Config {
        #[command(subcommand)]
        action: ConfigCmd,
    },
    /// Dispatched from top-level `farm hub ...` in `src/main.rs`.
    #[command(skip)]
    Hub(HubCmd),
    /// Dispatched from top-level `farm agent ...` in `src/main.rs`.
    #[command(skip)]
    Agent(AgentCmd),
}

#[derive(Args, Debug, Clone)]
pub struct LsArgs {
    #[arg(short, long)]
    pub platform: Option<String>,
    /// real | virtual
    #[arg(long)]
    pub kind: Option<String>,
    /// android-usb | android-emulator | ios-physical | ios-simulator | vphone
    #[arg(long)]
    pub driver: Option<String>,
    #[arg(long)]
    pub agent: Option<String>,
    /// ready | stopped | unavailable | offline | disabled
    #[arg(long)]
    pub state: Option<String>,
    /// Show only free, online, enabled devices.
    #[arg(long)]
    pub free: bool,
    /// Print device ids only, one per line.
    #[arg(short, long)]
    pub quiet: bool,
}

#[derive(Args, Debug, Clone)]
#[expect(clippy::struct_excessive_bools, reason = "CLI selector flags")]
pub struct LeaseSelectorArgs {
    #[arg(short, long)]
    pub platform: Option<String>,
    /// real | virtual
    #[arg(long)]
    pub kind: Option<String>,
    /// android-usb | android-emulator | ios-physical | ios-simulator | vphone
    #[arg(long)]
    pub driver: Option<String>,
    /// Device class (e.g. phone, tablet).
    #[arg(long)]
    pub class: Option<String>,
    /// Substring match on model or name.
    #[arg(short, long)]
    pub model: Option<String>,
    /// OS version or range selector (e.g. 18.5, >=18, 17..19).
    #[arg(long)]
    pub os: Option<String>,
    /// Minimum OS major version.
    #[arg(long)]
    pub min_os: Option<u32>,
    /// Specific device (id, serial, or name).
    #[arg(short, long)]
    pub device: Option<String>,
    /// Boot mode for virtual devices (slim | full).
    #[arg(long)]
    pub mode: Option<String>,
    /// Slim-mode daemon categories to keep enabled (comma-separated or repeatable).
    #[arg(long, value_delimiter = ',')]
    pub except: Vec<String>,
    /// Named baseline snapshot to boot from.
    #[arg(long)]
    pub baseline: Option<String>,
    /// Android system-image tag.
    #[arg(long)]
    pub image_tag: Option<String>,
    /// Required capabilities or device tags (comma-separated or repeatable).
    #[arg(long, value_delimiter = ',')]
    pub requires: Vec<String>,
    /// Device id(s), serial(s), or name(s) to exclude from allocation (comma-separated or repeatable).
    #[arg(long, value_delimiter = ',')]
    pub exclude: Vec<String>,
    /// Destroy/reset virtual device state on release.
    #[arg(long, alias = "clean")]
    pub ephemeral: bool,
    /// Do not prefer the device you used last time.
    #[arg(long)]
    pub no_sticky: bool,
    /// Lease duration in minutes.
    #[arg(short = 't', long)]
    pub minutes: Option<u32>,
    /// Seconds to wait in queue when nothing is free.
    #[arg(short, long)]
    pub wait: Option<u32>,
    /// Fail immediately instead of waiting in queue.
    #[arg(long)]
    pub no_wait: bool,
    /// Free text describing what the lease is for.
    #[arg(long)]
    pub purpose: Option<String>,
    /// CI/session run grouping id (overrides FARM_RUN_ID / CI env detection).
    #[arg(long)]
    pub run: Option<String>,
    /// Human/agent display label for the lease.
    #[arg(long)]
    pub label: Option<String>,
    /// Caller-specified custom lease id.
    #[arg(long)]
    pub lease_id: Option<String>,
    /// Caller requester identity (overrides FARM_AGENT_ID / session env detection).
    #[arg(long)]
    pub agent_id: Option<String>,
    /// Idempotency key for safe retries of POST /v1/leases.
    #[arg(long)]
    pub idempotency_key: Option<String>,
    /// Run `adb connect` for an Android lease.
    #[arg(long)]
    pub connect: bool,
    /// Start a pinned `agent-device` proxy for this lease.
    #[arg(long)]
    pub agent_device: bool,
}

#[derive(Args, Debug, Clone)]
pub struct LeaseArgs {
    #[command(flatten)]
    pub sel: LeaseSelectorArgs,
    /// Print shell exports instead of a summary (`eval "$(farm lease ... --env)"`).
    #[arg(long)]
    pub env: bool,
    /// Stay in foreground, auto-renew every 1/3 TTL, watch parent/--bind-pid, and release on exit.
    #[arg(long)]
    pub hold: bool,
    /// Watch this PID when `--hold` is active (defaults to parent PID).
    #[arg(long)]
    pub bind_pid: Option<u32>,
    /// Return immediately without holding (default unless `--hold` is passed).
    #[arg(long)]
    pub detach: bool,
}

#[derive(Args, Debug, Clone)]
pub struct RunArgs {
    #[command(flatten)]
    pub sel: LeaseSelectorArgs,
    /// Also shut down a virtual device on release.
    #[arg(long)]
    pub stop: bool,
    /// Command and arguments to run against the leased device.
    #[arg(last = true, required = true)]
    pub cmd: Vec<String>,
}

#[derive(Args, Debug, Clone)]
pub struct LeasesArgs {
    /// Include everyone's leases (not just yours).
    #[arg(long)]
    pub all: bool,
    /// Show only active (unended) leases.
    #[arg(long)]
    pub active: bool,
    #[arg(long)]
    pub device: Option<String>,
    #[arg(long)]
    pub principal: Option<String>,
    /// Lookback range (e.g. 24h, 7d, 30d).
    #[arg(long)]
    pub range: Option<String>,
    #[arg(long, default_value_t = 50)]
    pub limit: i64,
    /// Output CSV instead of a table.
    #[arg(long)]
    pub csv: bool,
}

#[derive(Args, Debug, Clone)]
pub struct ReleaseArgs {
    /// Lease id or "all" (optional when `--run` is specified).
    pub id: Option<String>,
    /// Release all leases and cancel queued waits for this run id.
    #[arg(long)]
    pub run: Option<String>,
    /// Also shut down virtual device(s).
    #[arg(long)]
    pub stop: bool,
}

#[derive(Args, Debug, Clone)]
pub struct AuditArgs {
    #[arg(long)]
    pub q: Option<String>,
    #[arg(long)]
    pub action: Option<String>,
    #[arg(long)]
    pub device: Option<String>,
    #[arg(long)]
    pub principal: Option<String>,
    #[arg(long)]
    pub lease: Option<String>,
    #[arg(long)]
    pub before: Option<i64>,
    #[arg(long)]
    pub from: Option<i64>,
    #[arg(long)]
    pub to: Option<i64>,
    #[arg(long, default_value_t = 50)]
    pub limit: i64,
}

#[derive(Args, Debug, Clone)]
pub struct UsageArgs {
    /// Window length when --from/--to are omitted (e.g. 24h, 7d, 30d, 90d).
    #[arg(long, default_value = "7d")]
    pub range: String,
    #[arg(long)]
    pub from: Option<i64>,
    #[arg(long)]
    pub to: Option<i64>,
    #[arg(long)]
    pub bucket: Option<i64>,
}

#[derive(Subcommand, Debug)]
pub enum DaemonCmd {
    /// Start the local embedded daemon if not already running.
    Start,
    /// Stop the local embedded daemon.
    Stop,
    /// Restart the local embedded daemon.
    Restart,
    /// Show local embedded daemon status.
    Status,
    /// Show recent lines from the local daemon log.
    Logs {
        #[arg(short = 'n', long, default_value_t = 100)]
        lines: usize,
    },
    /// Install LaunchAgent (macOS) or systemd user unit (Linux) for the local daemon.
    Install,
    /// Remove the installed user service for the local daemon.
    Uninstall,
    /// Run the embedded local hub+agent in the foreground (used internally by auto-start).
    Serve {
        #[arg(long)]
        port: Option<u16>,
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand, Debug)]
pub enum BaselineCmd {
    /// Save a baseline snapshot from an active lease.
    Save {
        name: String,
        /// Active lease id (defaults to $FARM_LEASE or your single active lease).
        #[arg(long)]
        lease: Option<String>,
    },
    /// List saved baselines and staleness status.
    List,
    /// Remove a saved baseline by name.
    Rm { name: String },
}

/// Client hub join arguments shared by `farm join` and `farm hub join` (`add`).
#[derive(Args, Debug, Clone)]
pub struct ClientJoinArgs {
    /// Hub URL (e.g. `https://farm.example.ts.net`).
    pub url: String,
    /// Profile alias (defaults to clean hostname label derived from URL).
    #[arg(long)]
    pub name: Option<String>,
    /// Path to a file holding the bearer token.
    #[arg(long)]
    pub token_file: Option<String>,
    /// Command and arguments that print the bearer token to stdout.
    #[arg(long, num_args = 1..)]
    pub token_command: Option<Vec<String>>,
    /// Read the bearer token from stdin.
    #[arg(long)]
    pub token_stdin: bool,
    /// Optional human-readable display label for this hub profile.
    #[arg(long)]
    pub label: Option<String>,
    /// Save the profile without setting it as the active hub.
    #[arg(long)]
    pub no_use: bool,
    /// Skip probing `/healthz` and `/v1/whoami` before saving.
    #[arg(long)]
    pub no_verify: bool,
}

/// Top-level `farm join` arguments (client join by default; agent join with `--as-agent`).
#[derive(Args, Debug, Clone)]
#[expect(clippy::struct_excessive_bools, reason = "CLI flags for joining a hub or agent")]
pub struct JoinArgs {
    #[command(flatten)]
    pub client: ClientJoinArgs,
    /// Join this machine as a device host agent (`agent.toml` + optional service install).
    #[arg(long)]
    pub as_agent: bool,
    /// Agent id when `--as-agent` is set (defaults to local hostname).
    #[arg(long)]
    pub id: Option<String>,
    /// Enable physical USB Android discovery (`--as-agent`).
    #[arg(long)]
    pub android: bool,
    /// Disable physical USB Android discovery (`--as-agent`).
    #[arg(long)]
    pub no_android: bool,
    /// Enable Android emulator discovery (`--as-agent`).
    #[arg(long)]
    pub android_emu: bool,
    /// Enable physical USB iOS discovery (`--as-agent`).
    #[arg(long)]
    pub ios: bool,
    /// Enable iOS simulator discovery (`--as-agent`).
    #[arg(long)]
    pub ios_sim: bool,
    /// Output path for generated `agent.toml` (`--as-agent`).
    #[arg(short, long)]
    pub output: Option<PathBuf>,
    /// Install LaunchAgent / systemd user service after generating `agent.toml` (`--as-agent`).
    #[arg(long)]
    pub install: bool,
    /// Preview generated `agent.toml` without writing files (`--as-agent`).
    #[arg(long)]
    pub dry_run: bool,
}

/// Device host agent join arguments (`farm agent join`).
#[derive(Args, Debug, Clone)]
#[expect(clippy::struct_excessive_bools, reason = "CLI flags for joining as a host agent")]
pub struct AgentJoinArgs {
    /// Hub URL (e.g. `https://farm.example.ts.net` or `wss://farm.example.ts.net`).
    pub url: String,
    /// Agent id registered on the hub (defaults to local hostname).
    #[arg(long)]
    pub id: Option<String>,
    /// Path to an existing token file.
    #[arg(long)]
    pub token_file: Option<String>,
    /// Command and arguments that print the agent token to stdout.
    #[arg(long, num_args = 1..)]
    pub token_command: Option<Vec<String>>,
    /// Read the agent token from stdin and save to a `0600` token file.
    #[arg(long)]
    pub token_stdin: bool,
    /// Enable physical USB Android discovery.
    #[arg(long)]
    pub android: bool,
    /// Disable physical USB Android discovery.
    #[arg(long)]
    pub no_android: bool,
    /// Enable Android emulator discovery.
    #[arg(long)]
    pub android_emu: bool,
    /// Enable physical USB iOS discovery.
    #[arg(long)]
    pub ios: bool,
    /// Enable iOS simulator discovery.
    #[arg(long)]
    pub ios_sim: bool,
    /// Output path for `agent.toml` (defaults to `~/.config/farm/agent.toml`).
    #[arg(short, long)]
    pub output: Option<PathBuf>,
    /// Install LaunchAgent (macOS) or systemd user unit (Linux).
    #[arg(long)]
    pub install: bool,
    /// Preview generated `agent.toml` without writing files.
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(Subcommand, Debug)]
pub enum HubTokenCmd {
    /// Generate a random 32-byte token and print its SHA-256 hash and `hub.toml` snippet.
    Create {
        /// Token name (`[[token]]`) or agent id (`[[agent]]`).
        #[arg(long, default_value = "ci")]
        name: String,
        /// Credential kind: `user`, `admin`, `ci`, or `agent`.
        #[arg(long, default_value = "user")]
        kind: String,
        /// Optional concurrent lease cap override (`[[token]]` only).
        #[arg(long)]
        max_leases: Option<usize>,
        /// Optional max lease duration override in minutes (`[[token]]` only).
        #[arg(long)]
        max_minutes: Option<u32>,
    },
}

#[derive(Subcommand, Debug)]
pub enum HubCmd {
    /// Run the hub server.
    Serve {
        #[arg(short, long, default_value = "/etc/farm/hub.toml")]
        config: String,
    },
    /// Generate a documented starter `hub.toml` with a hashed initial agent credential.
    Init {
        #[arg(short, long, default_value = "hub.toml")]
        output: PathBuf,
        #[arg(long, default_value = "127.0.0.1:8780")]
        listen: String,
        #[arg(long, default_value = "farm.db")]
        db: PathBuf,
        #[arg(long)]
        public_url: Option<String>,
        #[arg(long)]
        tailnet_only: bool,
        #[arg(long)]
        admin: Option<String>,
        #[arg(long, default_value = "agent-1")]
        agent_id: String,
        #[arg(long)]
        force: bool,
    },
    /// Join (add) a remote hub profile to `~/.config/farm/config.toml`.
    #[command(visible_alias = "add")]
    Join(ClientJoinArgs),
    /// Switch active hub target (`<profile>` or `local`).
    Use { target: String },
    /// Switch active hub back to `local`, or delete a saved profile with `--remove`.
    Leave {
        name: Option<String>,
        #[arg(long)]
        remove: bool,
    },
    /// List `local` and all configured remote hub profiles.
    #[command(visible_alias = "list")]
    Ls {
        /// Probe each hub's `/healthz` and `/v1/status` concurrently.
        #[arg(long)]
        probe: bool,
    },
    /// Print the active resolved hub name, URL, and source.
    Current,
    /// Generate hashed API or agent token snippets for `hub.toml`.
    Token {
        #[command(subcommand)]
        action: HubTokenCmd,
    },
    /// List connected agents on the active hub (including drain status and device counts).
    Agents,
    /// Admin: place an agent in maintenance drain mode (new leases skip it; active leases continue).
    Drain {
        id: String,
        #[arg(long)]
        note: Option<String>,
    },
    /// Admin: return a drained agent to active lease rotation and wake queued waiters.
    Undrain { id: String },
}

#[derive(Subcommand, Debug)]
pub enum AgentCmd {
    /// Run the device host agent in the foreground.
    Run {
        #[arg(short, long)]
        config: Option<String>,
    },
    /// Join a remote hub as a device host agent (`agent.toml` + `0600` token file + optional service).
    Join(AgentJoinArgs),
    /// Uninstall the host agent service and remove `~/.config/farm/agent.toml` (unless `--keep-config`).
    Leave {
        #[arg(long)]
        keep_config: bool,
    },
    /// Inspect installation and running status of the host agent user service.
    Status,
    /// Install LaunchAgent (macOS) or systemd user unit (Linux) for the host agent.
    Install {
        #[arg(short, long)]
        config: Option<PathBuf>,
    },
    /// Remove the host agent LaunchAgent / systemd user unit.
    Uninstall,
}

#[derive(Subcommand, Debug)]
pub enum ConfigCmd {
    /// Print `~/.config/farm/config.toml` with all plaintext tokens masked.
    Show,
    /// Print the resolved path to `config.toml`.
    Path,
    /// Set a top-level setting (`theme`, `refresh_secs`, `default_minutes`, `current`).
    Set { key: String, value: String },
    /// Clear a top-level setting (`theme`, `refresh_secs`, `default_minutes`, `current`).
    Unset { key: String },
}

// ---------- structured CLI errors ----------

#[derive(Debug)]
struct CliError {
    code: String,
    message: String,
    hint: Option<String>,
    exit_code: u8,
}

impl CliError {
    fn invalid(msg: impl Into<String>) -> Self {
        Self {
            code: "INVALID_REQUEST".into(),
            message: msg.into(),
            hint: None,
            exit_code: 2,
        }
    }

    fn internal(msg: impl Into<String>) -> Self {
        Self {
            code: "ERROR".into(),
            message: msg.into(),
            hint: None,
            exit_code: 1,
        }
    }
}

impl From<ApiError> for CliError {
    fn from(e: ApiError) -> Self {
        let exit_code = e.exit_code();
        Self {
            code: e.code,
            message: e.message,
            hint: e.hint,
            exit_code,
        }
    }
}

impl From<PassthroughError> for CliError {
    fn from(e: PassthroughError) -> Self {
        Self {
            code: e.code.into(),
            message: e.message,
            hint: None,
            exit_code: 2,
        }
    }
}

impl From<anyhow::Error> for CliError {
    fn from(e: anyhow::Error) -> Self {
        Self {
            code: "ERROR".into(),
            message: format!("{e:#}"),
            hint: None,
            exit_code: 1,
        }
    }
}

type CliResult<T> = Result<T, CliError>;

// ---------- pure identity / parsing helpers ----------

/// Resolve requester identity: `--agent-id` > `FARM_AGENT_ID` > `ONICODE_SESSION_ID` >
/// `CLAUDE_CODE_SESSION_ID` > `CODEX_SESSION_ID` > `PI_SESSION_ID` > `pid:<ppid>`.
pub fn resolve_requester(flag: Option<&str>) -> String {
    if let Some(v) = flag.map(str::trim).filter(|s| !s.is_empty()) {
        return v.to_string();
    }
    for var in [
        "FARM_AGENT_ID",
        "ONICODE_SESSION_ID",
        "CLAUDE_CODE_SESSION_ID",
        "CODEX_SESSION_ID",
        "PI_SESSION_ID",
    ] {
        if let Ok(v) = std::env::var(var)
            && !v.trim().is_empty()
        {
            return v.trim().to_string();
        }
    }
    #[cfg(unix)]
    {
        format!("pid:{}", std::os::unix::process::parent_id())
    }
    #[cfg(not(unix))]
    {
        format!("pid:{}", std::process::id())
    }
}

/// Resolve CI/batch run id: `--run` > `FARM_RUN_ID` > `GITHUB_RUN_ID[-GITHUB_RUN_ATTEMPT]` >
/// `CI_PIPELINE_ID`.
pub fn resolve_run_id(flag: Option<&str>) -> Option<String> {
    if let Some(v) = flag.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(v.to_string());
    }
    if let Ok(v) = std::env::var("FARM_RUN_ID")
        && !v.trim().is_empty()
    {
        return Some(v.trim().to_string());
    }
    if let Ok(run_id) = std::env::var("GITHUB_RUN_ID")
        && !run_id.trim().is_empty()
    {
        let base = run_id.trim();
        return Some(match std::env::var("GITHUB_RUN_ATTEMPT") {
            Ok(att) if !att.trim().is_empty() => format!("{base}-{}", att.trim()),
            _ => base.to_string(),
        });
    }
    if let Ok(v) = std::env::var("CI_PIPELINE_ID")
        && !v.trim().is_empty()
    {
        return Some(v.trim().to_string());
    }
    None
}

/// Parse a human duration such as `"24h"`, `"7d"`, `"30m"`, or `"90d"` into seconds.
pub fn parse_range_secs(spec: &str) -> Result<i64, String> {
    let s = spec.trim();
    if s.is_empty() {
        return Err("empty duration range".into());
    }
    let (num_str, mult) = if let Some(n) = s.strip_suffix('d') {
        (n, 86_400_i64)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3_600_i64)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60_i64)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1_i64)
    } else {
        return Err(format!("invalid range `{spec}` (expected e.g. 24h, 7d, 30d)"));
    };
    let n: i64 = num_str
        .parse()
        .map_err(|_| format!("invalid number in range `{spec}`"))?;
    if n <= 0 {
        return Err(format!("range `{spec}` must be positive"));
    }
    n.checked_mul(mult).ok_or_else(|| format!("range `{spec}` overflows"))
}

fn map_passthrough_anyhow(e: anyhow::Error) -> CliError {
    if let Some(pe) = e.downcast_ref::<PassthroughError>() {
        return CliError {
            code: pe.code.into(),
            message: pe.message.clone(),
            hint: None,
            exit_code: 2,
        };
    }
    CliError::from(e)
}

/// Build the full map of environment variables exported for a lease.
///
/// Always exports `FARM_HUB` when `hub_url` is provided, and ONLY exports local agent host
/// properties (`ANDROID_ADB_SERVER_PORT`, `SIMCTL_DEVICE_SET`) when targeting a loopback daemon
/// (and for Android, when NOT using a TCP `host:port` bridge).
pub fn lease_env_map(
    lease: &LeaseView,
    device: Option<&DeviceView>,
    hub_url: Option<&str>,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    if let Some(url) = hub_url.map(str::trim).filter(|s| !s.is_empty()) {
        env.insert("FARM_HUB".into(), url.trim_end_matches('/').to_string());
    }
    env.insert("FARM_LEASE".into(), lease.id.clone());
    env.insert("FARM_DEVICE".into(), lease.device_id.clone());
    if let Some(a) = &lease.access {
        if let Some(adb) = &a.adb {
            env.insert("ANDROID_SERIAL".into(), adb.clone());
        }
        if let Some(u) = &a.agent_device_url {
            env.insert("AGENT_DEVICE_DAEMON_BASE_URL".into(), u.clone());
        }
        if let Some(t) = &a.agent_device_token {
            env.insert("AGENT_DEVICE_DAEMON_AUTH_TOKEN".into(), t.clone());
        }
        if let Some(sel) = &a.device_selector {
            match lease.platform {
                Platform::Ios => {
                    env.insert("E2E_IOS_DEVICE".into(), sel.clone());
                    if device.is_some_and(|d| d.info.driver == Some(DriverKind::IosSimulator)) {
                        env.insert("IOS_SIMULATOR_UDID".into(), sel.clone());
                    }
                }
                Platform::Android => {
                    env.insert("E2E_ANDROID_DEVICE".into(), sel.clone());
                    env.entry("ANDROID_SERIAL".into()).or_insert_with(|| sel.clone());
                }
            }
        }
    }
    let is_local_hub = hub_url.is_some_and(is_loopback_url);
    if is_local_hub && let Some(dev) = device {
        if dev.info.platform == Platform::Ios
            && let Some(set) = dev.info.props.get("simctl_device_set")
        {
            env.insert("SIMCTL_DEVICE_SET".into(), set.clone());
        }
        let is_bridged = env.get("ANDROID_SERIAL").is_some_and(|s| is_bridge_adb_target(s));
        if dev.info.platform == Platform::Android
            && !is_bridged
            && let Some(port) = dev.info.props.get("adb_server_port")
        {
            env.insert("ANDROID_ADB_SERVER_PORT".into(), port.clone());
        }
    }
    env
}

fn format_shell_exports(env: &BTreeMap<String, String>) -> String {
    env.iter()
        .map(|(k, v)| {
            let escaped = v.replace('\'', "'\\''");
            format!("export {k}='{escaped}'")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn ago(ts: i64) -> String {
    let d = ts - crate::util::now();
    let (sign, d) = if d < 0 { ("-", -d) } else { ("", d) };
    if d >= 3600 {
        format!("{sign}{}h{:02}m", d / 3600, d % 3600 / 60)
    } else {
        format!("{sign}{}m", d / 60)
    }
}

fn format_secs(secs: i64) -> String {
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    if h > 0 { format!("{h}h{m:02}m") } else { format!("{m}m") }
}

fn print_json<T: Serialize>(val: &T) -> CliResult<()> {
    let s = serde_json::to_string_pretty(val).map_err(|e| CliError::internal(e.to_string()))?;
    println!("{s}");
    Ok(())
}

fn print_lease(l: &LeaseView) {
    println!(
        "lease {}  {} ({})  {}  expires in {}{}",
        l.id,
        l.device_name,
        l.device_id,
        l.principal,
        ago(l.expires_at),
        if l.sticky_hit {
            "  [same device as last time]"
        } else {
            ""
        }
    );
    if let Some(a) = &l.access {
        if let Some(x) = &a.adb {
            println!("  adb connect {x}");
        }
        if let Some(x) = &a.agent_device_url {
            println!("  agent-device: {x}  (token: farm env {})", l.id);
        }
        if let Some(x) = &a.stream_url {
            println!("  stream: {x}");
        }
    }
}

async fn resolve_client_with_profile(conn: &Conn) -> CliResult<(FarmClient, String)> {
    let resolved = resolve_target(
        conn.hub.as_deref(),
        conn.profile.as_deref(),
        conn.token.as_deref(),
        conn.local,
    )
    .map_err(|e| CliError::invalid(format!("{e:#}")))?;
    if resolved.use_local {
        let (url, tok) = local::ensure_started(&local::paths()).await?;
        return Ok((FarmClient::new(url, Some(tok))?, resolved.name));
    }
    let Some(url) = resolved.url else {
        let (url, tok) = local::ensure_started(&local::paths()).await?;
        return Ok((FarmClient::new(url, Some(tok))?, "local".to_string()));
    };
    Ok((FarmClient::new(url, resolved.token)?, resolved.name))
}

async fn resolve_client(conn: &Conn) -> CliResult<FarmClient> {
    Ok(resolve_client_with_profile(conn).await?.0)
}

fn build_lease_request(sel: &LeaseSelectorArgs) -> CliResult<LeaseRequest> {
    let mode = match &sel.mode {
        Some(m) => Some(
            LeaseMode::parse(m).ok_or_else(|| CliError::invalid(format!("unknown mode `{m}` (use slim or full)")))?,
        ),
        None => None,
    };
    let mut requires = sel.requires.clone();
    if let Some(drv) = &sel.driver {
        let parsed = DriverKind::parse(drv).ok_or_else(|| {
            CliError::invalid(format!(
                "unknown driver `{drv}` (use android-usb, android-emulator, ios-physical, ios-simulator, vphone)"
            ))
        })?;
        requires.push(parsed.as_str().to_string());
    }
    let wait = if sel.no_wait { Some(0) } else { sel.wait };
    Ok(LeaseRequest {
        platform: sel.platform.clone(),
        kind: sel.kind.clone(),
        class: sel.class.clone(),
        model: sel.model.clone(),
        min_os: sel.min_os,
        os: sel.os.clone(),
        device: sel.device.clone(),
        minutes: sel.minutes,
        sticky: Some(!sel.no_sticky),
        wait,
        purpose: sel.purpose.clone().or_else(|| std::env::var("CI_JOB_URL").ok()),
        agent_device: sel.agent_device,
        mode,
        except: sel.except.clone(),
        baseline: sel.baseline.clone(),
        image_tag: sel.image_tag.clone(),
        requires,
        ephemeral: sel.ephemeral,
        run_id: resolve_run_id(sel.run.as_deref()),
        label: sel.label.clone(),
        lease_id: sel.lease_id.clone(),
        requester: Some(resolve_requester(sel.agent_id.as_deref())),
        exclude_devices: sel.exclude.clone(),
    })
}

async fn connect_adb_bridge(target: &str) -> CliResult<()> {
    ensure_adb_connected(&RealRunner, target)
        .await
        .map_err(|e| CliError::internal(format!("adb connect {target}: {e:#}")))
}

async fn pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(unix)]
    {
        tokio::process::Command::new("/bin/kill")
            .args(["-0", &pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await
            .is_ok_and(|s| s.success())
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}

async fn send_sigterm(pid: u32) {
    #[cfg(unix)]
    {
        let _ = tokio::process::Command::new("/bin/kill")
            .args(["-TERM", &pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
    }
}

async fn shutdown_signal() -> u8 {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => 130,
            () = async {
                if let Some(ref mut s) = sigterm {
                    let _ = s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => 143,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        130
    }
}

/// Entry point for all client subcommands; never exits directly, returns semantic [`ExitCode`].
pub async fn run(conn: Conn, cmd: Cmd) -> ExitCode {
    let want_json = conn.json;
    match run_inner(conn, cmd).await {
        Ok(code) => code,
        Err(err) => {
            if want_json {
                let payload = json!({
                    "error": err.message,
                    "code": err.code,
                    "hint": err.hint,
                });
                eprintln!("{payload}");
            } else {
                eprintln!("error ({}): {}", err.code, err.message);
                if let Some(hint) = err.hint {
                    eprintln!("hint: {hint}");
                }
            }
            ExitCode::from(err.exit_code)
        }
    }
}

async fn run_inner(conn: Conn, cmd: Cmd) -> CliResult<ExitCode> {
    let want_json = conn.json;
    match cmd {
        Cmd::HashToken => {
            let mut s = String::new();
            std::io::stdin()
                .read_line(&mut s)
                .map_err(|e| CliError::internal(e.to_string()))?;
            let hash = crate::util::sha256_hex(s.trim());
            if want_json {
                print_json(&json!({ "sha256": hash }))?;
            } else {
                println!("{hash}");
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Instructions => {
            if want_json {
                print_json(&instructions_json())?;
            } else {
                print!("{}", instructions_markdown());
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Setup {
            target,
            dry_run,
            install_mcp,
        } => {
            let results = run_setup_with_mcp(&target, dry_run, install_mcp)?;
            if want_json {
                print_json(&results)?;
            } else {
                for r in &results {
                    let verb = if r.dry_run { "would write" } else { "wrote" };
                    println!("{}: {verb} {}", r.target.as_str(), r.skill_path);
                    if let Some(mcp_path) = &r.mcp_config_path {
                        println!("  mcp config: {verb} {mcp_path}");
                    }
                    if let Some(cli) = &r.mcp_cli_command {
                        println!("  register MCP via CLI: {cli}");
                    }
                    println!("  MCP config snippet ({}):", r.target.as_str());
                    for line in r.mcp_snippet_text.lines() {
                        println!("    {line}");
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Daemon { action } => cmd_daemon(action, want_json).await,
        Cmd::Doctor { fix, purge_orphans } => cmd_doctor(&conn, fix, purge_orphans).await,
        Cmd::Nuke {
            delete_devices,
            platform,
        } => {
            let plat = match platform.as_deref() {
                Some(p) => {
                    Some(Platform::parse(p).ok_or_else(|| CliError::invalid(format!("unknown platform `{p}`")))?)
                }
                None => None,
            };
            let report = local::nuke(&local::paths(), delete_devices, plat).await?;
            if want_json {
                print_json(&report)?;
            } else {
                println!(
                    "stopped_daemon={} removed={} path(s)",
                    report.stopped_daemon,
                    report.removed_paths.len()
                );
                for note in &report.notes {
                    println!("  {note}");
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Tui(args) => {
            let (client, profile_name) = resolve_client_with_profile(&conn).await?;
            Ok(tui::run_with_profile(client, profile_name, args).await?)
        }
        Cmd::Mcp => {
            let client = resolve_client(&conn).await?;
            mcp::run_stdio(client).await?;
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Whoami => {
            let client = resolve_client(&conn).await?;
            let w = client.whoami().await?;
            if want_json {
                print_json(&w)?;
            } else {
                println!(
                    "{} ({})  admin={}  ip={}  limits: max_leases={} default={}m max={}m",
                    w.principal,
                    w.kind,
                    w.admin,
                    w.ip,
                    w.limits.max_leases,
                    w.limits.default_minutes,
                    w.limits.max_minutes
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Status => {
            let client = resolve_client(&conn).await?;
            let st = client.status().await?;
            if want_json {
                print_json(&st)?;
            } else {
                println!(
                    "farm hub v{}  agents={}  queue={}",
                    st.version,
                    st.agents.len(),
                    st.queue
                );
                for a in &st.agents {
                    let drain_suffix = if a.drained {
                        match a.drain_note.as_deref() {
                            Some(note) if !note.is_empty() => format!("  [DRAINED: {note}]"),
                            _ => "  [DRAINED]".into(),
                        }
                    } else {
                        String::new()
                    };
                    println!(
                        "  agent {}  host={}  ver={}  agent-device={}{drain_suffix}",
                        a.id,
                        a.hostname,
                        a.version.as_deref().unwrap_or("-"),
                        a.agent_device_version.as_deref().unwrap_or("-")
                    );
                }
                if let Some(vl) = &st.victorialogs {
                    println!("  victorialogs backlog={}", vl.backlog);
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Catalog => {
            let client = resolve_client(&conn).await?;
            let cat = client.catalog().await?;
            if want_json {
                print_json(&cat)?;
            } else if cat.platforms.is_empty() && cat.templates.is_empty() {
                println!("no virtual device templates advertised");
            } else {
                for p in &cat.platforms {
                    println!("platform: {}", p.platform);
                    for (model, runtimes) in &p.model_runtimes {
                        println!("  {model:<28} os: {}", runtimes.join(", "));
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Queue => {
            let client = resolve_client(&conn).await?;
            let q = client.queue().await?;
            if want_json {
                print_json(&q)?;
            } else if q.waiting.is_empty() {
                println!("queue is empty");
            } else {
                for w in &q.waiting {
                    println!(
                        "{}  {}  platform={}  model={}  queued={}  reasons: {}",
                        w.id,
                        w.principal,
                        w.platform.as_deref().unwrap_or("*"),
                        w.model.as_deref().unwrap_or("*"),
                        fmt_ts(w.queued_at),
                        w.reasons.join("; ")
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Ls(args) => cmd_ls(&conn, args).await,
        Cmd::Inspect { device } => cmd_inspect(&conn, &device).await,
        Cmd::Lease(args) => cmd_lease(&conn, args).await,
        Cmd::Run(args) => cmd_run(&conn, args).await,
        Cmd::Leases(args) => cmd_leases(&conn, args).await,
        Cmd::Renew { id, minutes } => {
            let client = resolve_client(&conn).await?;
            let l = client.renew_lease(&id, minutes).await?;
            if want_json {
                print_json(&l)?;
            } else {
                print_lease(&l);
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Release(args) => cmd_release(&conn, args).await,
        Cmd::Handover { id, minutes } => {
            let client = resolve_client(&conn).await?;
            let resp = client.handover_lease(&id, minutes).await?;
            if want_json {
                print_json(&resp)?;
            } else {
                println!("handover lease={} expires={}", resp.lease_id, fmt_ts(resp.expires_at));
                println!("  token: {}", resp.token);
                if let Some(u) = &resp.agent_device_url {
                    println!("  agent_device_url: {u}");
                }
                if let Some(u) = &resp.stream_url {
                    println!("  stream_url: {u}");
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Env { id } => {
            let client = resolve_client(&conn).await?;
            let l = if let Some(lid) = id.as_deref() {
                client.get_lease(lid).await?
            } else {
                resolve_active_lease(&client, None, None).await?
            };
            let dev = client
                .devices()
                .await
                .ok()
                .and_then(|ds| ds.into_iter().find(|d| d.info.id == l.device_id));
            let map = lease_env_map(&l, dev.as_ref(), Some(client.base_url()));
            if want_json {
                print_json(&map)?;
            } else {
                println!("{}", format_shell_exports(&map));
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Screenshot { target, out, open } => cmd_screenshot(&conn, target.as_deref(), &out, open).await,
        Cmd::Logs { lease, lines, filter } => cmd_logs(&conn, lease.as_deref(), lines, filter.as_deref()).await,
        Cmd::Install { lease, path } => Box::pin(cmd_install(&conn, lease.as_deref(), &path)).await,
        Cmd::Open { lease, url } => Box::pin(cmd_open(&conn, lease.as_deref(), &url)).await,
        Cmd::Audit(args) => cmd_audit(&conn, args).await,
        Cmd::Usage(args) => cmd_usage(&conn, args).await,
        Cmd::Disable { device, note } => {
            let client = resolve_client(&conn).await?;
            client.disable_device(&device, note.as_deref()).await?;
            if want_json {
                print_json(&json!({ "ok": true, "device": device, "disabled": true }))?;
            } else {
                println!("disabled {device}");
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Enable { device } => {
            let client = resolve_client(&conn).await?;
            client.enable_device(&device).await?;
            if want_json {
                print_json(&json!({ "ok": true, "device": device, "disabled": false }))?;
            } else {
                println!("enabled {device}");
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Ad { lease, args } => cmd_ad(&conn, lease.as_deref(), &args).await,
        Cmd::Simctl { lease, args } => cmd_simctl(&conn, lease.as_deref(), &args).await,
        Cmd::Adb { lease, args } => cmd_adb(&conn, lease.as_deref(), &args).await,
        Cmd::Baseline { action } => cmd_baseline(&conn, action).await,
        Cmd::Join(args) => Box::pin(cmd_join(&conn, args)).await,
        Cmd::Leave {
            name,
            remove,
            agent,
            keep_config,
        } => {
            if agent {
                cmd_agent_leave(keep_config, want_json)
            } else {
                cmd_hub_leave(name.as_deref(), remove, want_json)
            }
        }
        Cmd::Use { target } => cmd_hub_use(&target, want_json),
        Cmd::Hubs { probe } => Box::pin(cmd_hub_ls(&conn, probe)).await,
        Cmd::Config { action } => cmd_config(&action, want_json),
        Cmd::Hub(action) => Box::pin(cmd_hub(&conn, action)).await,
        Cmd::Agent(action) => Box::pin(cmd_agent(&conn, action)).await,
    }
}

async fn cmd_ls(conn: &Conn, args: LsArgs) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let mut ds = client.devices().await?;
    if let Some(p) = &args.platform {
        ds.retain(|d| d.info.platform.as_str().eq_ignore_ascii_case(p));
    }
    if let Some(k) = &args.kind {
        let want = DeviceKind::parse(k).ok_or_else(|| CliError::invalid(format!("unknown kind `{k}`")))?;
        ds.retain(|d| d.info.kind == want);
    }
    if let Some(drv) = &args.driver {
        let want = DriverKind::parse(drv).ok_or_else(|| CliError::invalid(format!("unknown driver `{drv}`")))?;
        ds.retain(|d| d.info.driver == Some(want));
    }
    if let Some(agent) = &args.agent {
        ds.retain(|d| d.agent.eq_ignore_ascii_case(agent));
    }
    if let Some(st) = &args.state {
        let low = st.to_ascii_lowercase();
        ds.retain(|d| device_state_label(d) == low);
    }
    if args.free {
        ds.retain(|d| d.online && !d.disabled && d.lease_id.is_none());
    }
    if conn.json {
        print_json(&ds)?;
        return Ok(ExitCode::SUCCESS);
    }
    if args.quiet {
        for d in ds {
            println!("{}", d.info.id);
        }
        return Ok(ExitCode::SUCCESS);
    }
    println!(
        "{:<34} {:<8} {:<16} {:<24} {:<7} {:<12} LEASED BY",
        "DEVICE", "PLATFORM", "DRIVER", "MODEL", "OS", "STATE"
    );
    for d in ds {
        let state = device_state_label(&d);
        let driver = d.info.driver.map_or_else(|| d.info.kind.as_str(), DriverKind::as_str);
        let by = match (&d.leased_by, d.lease_expires_at) {
            (Some(p), Some(t)) => format!("{p} ({})", ago(t)),
            _ => String::new(),
        };
        println!(
            "{:<34} {:<8} {:<16} {:<24} {:<7} {:<12} {}",
            d.info.id,
            d.info.platform.as_str(),
            driver,
            d.info.name.chars().take(24).collect::<String>(),
            d.info.os_version,
            state,
            by
        );
    }
    Ok(ExitCode::SUCCESS)
}

fn device_state_label(d: &DeviceView) -> String {
    if !d.online {
        "offline".into()
    } else if d.disabled {
        "disabled".into()
    } else {
        format!("{:?}", d.info.state).to_lowercase()
    }
}

async fn cmd_inspect(conn: &Conn, device: &str) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let ds = client.devices().await?;
    let dev = ds
        .into_iter()
        .find(|d| d.info.id == device || d.info.serial == device || d.info.name == device)
        .ok_or_else(|| CliError {
            code: "DEVICE_NOT_FOUND".into(),
            message: format!("no device matching `{device}`"),
            hint: Some("run `farm ls` to list known devices".into()),
            exit_code: 10,
        })?;
    let recent_leases = client
        .leases(&LeaseListFilter {
            all: true,
            limit: Some(10),
            device: Some(dev.info.id.clone()),
            ..LeaseListFilter::default()
        })
        .await
        .unwrap_or_default();
    let recent_audit = client
        .audit(&AuditFilter {
            limit: Some(10),
            device: Some(dev.info.id.clone()),
            ..AuditFilter::default()
        })
        .await
        .unwrap_or_default();
    if conn.json {
        print_json(&json!({
            "device": dev,
            "recent_leases": recent_leases,
            "recent_audit": recent_audit,
        }))?;
        return Ok(ExitCode::SUCCESS);
    }
    println!("device:   {} ({})", dev.info.id, dev.info.name);
    println!(
        "platform: {}  kind={}  driver={}  os={}",
        dev.info.platform,
        dev.info.kind,
        dev.info.driver.map_or("-", DriverKind::as_str),
        dev.info.os_version
    );
    println!(
        "state:    {}  agent={}  adb_port={}",
        device_state_label(&dev),
        dev.agent,
        dev.adb_port.map_or_else(|| "-".into(), |p| p.to_string())
    );
    let c = dev.info.capabilities;
    println!(
        "caps:     adb={} agent_device={} stream={} mjpeg={} screenshot={}",
        c.adb, c.agent_device, c.stream, c.mjpeg, c.screenshot
    );
    if let Some(lid) = &dev.lease_id {
        println!(
            "lease:    {} by {} (expires {})",
            lid,
            dev.leased_by.as_deref().unwrap_or("-"),
            dev.lease_expires_at.map_or_else(|| "-".into(), fmt_ts)
        );
    }
    if !dev.info.props.is_empty() {
        println!("props:");
        for (k, v) in &dev.info.props {
            println!("  {k} = {v}");
        }
    }
    if !recent_leases.is_empty() {
        println!("recent leases ({}):", recent_leases.len());
        for l in &recent_leases {
            println!(
                "  {}  {}  {}  {}",
                l.id,
                l.principal,
                fmt_ts(l.created_at),
                l.end_reason.as_deref().unwrap_or("active")
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_lease(conn: &Conn, args: LeaseArgs) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let req = build_lease_request(&args.sel)?;
    let lease = client.create_lease(&req, args.sel.idempotency_key.as_deref()).await?;
    let bridged_adb = lease
        .access
        .as_ref()
        .and_then(|a| a.adb.as_deref())
        .filter(|s| is_bridge_adb_target(s))
        .map(str::to_string);
    if args.sel.connect
        && let Some(adb) = lease.access.as_ref().and_then(|a| a.adb.as_deref())
    {
        connect_adb_bridge(adb).await?;
    }
    let dev = client
        .devices()
        .await
        .ok()
        .and_then(|ds| ds.into_iter().find(|d| d.info.id == lease.device_id));
    if args.env {
        println!(
            "{}",
            format_shell_exports(&lease_env_map(&lease, dev.as_ref(), Some(client.base_url())))
        );
    } else if conn.json {
        print_json(&lease)?;
    } else {
        print_lease(&lease);
    }

    if !args.hold || args.detach {
        return Ok(ExitCode::SUCCESS);
    }

    // Foreground --hold loop: auto-renew every 1/3 TTL, watch parent/--bind-pid, release on exit.
    let ttl_mins = ((lease.expires_at - lease.created_at).max(60) / 60) as u32;
    let renew_every = Duration::from_secs(u64::from(ttl_mins).saturating_mul(20).max(20));
    let watch_pid = args.bind_pid.or_else(|| {
        #[cfg(unix)]
        {
            Some(std::os::unix::process::parent_id())
        }
        #[cfg(not(unix))]
        {
            None
        }
    });

    let mut renew_tick = tokio::time::interval(renew_every);
    renew_tick.tick().await; // consume immediate first tick
    let mut pid_tick = tokio::time::interval(Duration::from_secs(2));
    let mut lease_lost = false;

    loop {
        tokio::select! {
            _ = shutdown_signal() => break,
            _ = renew_tick.tick() => {
                match client.renew_lease(&lease.id, Some(ttl_mins)).await {
                    Ok(_) => {}
                    Err(e) if e.is_not_found() || e.is_gone() => {
                        eprintln!("lease {} was lost ({})", lease.id, e.message);
                        lease_lost = true;
                        break;
                    }
                    Err(e) => {
                        eprintln!("warn: renew {} failed: {e}", lease.id);
                    }
                }
            }
            _ = pid_tick.tick() => {
                if let Some(pid) = watch_pid
                    && !pid_alive(pid).await
                {
                    break;
                }
            }
        }
    }

    if !lease_lost {
        let _ = client.release_lease(&lease.id, false).await;
    }
    if let Some(adb) = bridged_adb.as_deref() {
        disconnect_adb(&RealRunner, adb).await;
    }
    Ok(if lease_lost {
        ExitCode::from(14)
    } else {
        ExitCode::SUCCESS
    })
}

async fn cmd_run(conn: &Conn, args: RunArgs) -> CliResult<ExitCode> {
    let Some((prog, prog_args)) = args.cmd.split_first() else {
        return Err(CliError::invalid("expected command after `--`"));
    };
    let client = resolve_client(conn).await?;
    let req = build_lease_request(&args.sel)?;
    let lease = client.create_lease(&req, args.sel.idempotency_key.as_deref()).await?;

    let bridged_adb = lease
        .access
        .as_ref()
        .and_then(|a| a.adb.as_deref())
        .filter(|s| is_bridge_adb_target(s))
        .map(str::to_string);
    if let Some(adb) = lease.access.as_ref().and_then(|a| a.adb.as_deref()) {
        if args.sel.connect {
            if let Err(e) = connect_adb_bridge(adb).await {
                let _ = client.release_lease(&lease.id, args.stop).await;
                return Err(e);
            }
        } else if is_bridge_adb_target(adb)
            && let Err(e) = connect_adb_bridge(adb).await
        {
            eprintln!("warn: automatic adb connect {adb} skipped: {}", e.message);
        }
    }

    let dev = client
        .devices()
        .await
        .ok()
        .and_then(|ds| ds.into_iter().find(|d| d.info.id == lease.device_id));
    let env_map = lease_env_map(&lease, dev.as_ref(), Some(client.base_url()));

    let mut command = tokio::process::Command::new(prog);
    command
        .args(prog_args)
        .envs(&env_map)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    let mut child = match command.spawn() {
        Ok(c) => c,
        Err(e) => {
            let _ = client.release_lease(&lease.id, args.stop).await;
            if let Some(adb) = bridged_adb.as_deref() {
                disconnect_adb(&RealRunner, adb).await;
            }
            return Err(CliError::internal(format!("spawn `{prog}`: {e}")));
        }
    };

    // Background auto-renew every 1/3 TTL.
    let ttl_mins = ((lease.expires_at - lease.created_at).max(60) / 60) as u32;
    let renew_every = Duration::from_secs(u64::from(ttl_mins).saturating_mul(20).max(20));
    let (lost_tx, mut lost_rx) = tokio::sync::oneshot::channel::<()>();
    let renew_client = client.clone();
    let renew_id = lease.id.clone();
    let renew_task = tokio::spawn(async move {
        let mut tick = tokio::time::interval(renew_every);
        tick.tick().await;
        loop {
            tick.tick().await;
            match renew_client.renew_lease(&renew_id, Some(ttl_mins)).await {
                Ok(_) => {}
                Err(e) if e.is_not_found() || e.is_gone() => {
                    let _ = lost_tx.send(());
                    break;
                }
                Err(e) => {
                    eprintln!("warn: auto-renew {renew_id} failed: {e}");
                }
            }
        }
    });

    let exit_code = tokio::select! {
        status = child.wait() => {
            match status {
                Ok(s) => ExitCode::from(s.code().unwrap_or(1) as u8),
                Err(_) => ExitCode::from(1),
            }
        }
        sig_code = shutdown_signal() => {
            if let Some(pid) = child.id() {
                send_sigterm(pid).await;
            }
            if tokio::time::timeout(Duration::from_secs(5), child.wait()).await.is_err() {
                let _ = child.kill().await;
            }
            ExitCode::from(sig_code)
        }
        _ = &mut lost_rx => {
            eprintln!("error: lease {} was lost while command was running", lease.id);
            if let Some(pid) = child.id() {
                send_sigterm(pid).await;
            }
            let _ = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
            let _ = child.kill().await;
            ExitCode::from(14)
        }
    };

    renew_task.abort();
    let _ = client.release_lease(&lease.id, args.stop).await;
    if let Some(adb) = bridged_adb.as_deref() {
        disconnect_adb(&RealRunner, adb).await;
    }
    Ok(exit_code)
}

async fn cmd_leases(conn: &Conn, args: LeasesArgs) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let from = match &args.range {
        Some(r) => {
            let secs = parse_range_secs(r).map_err(CliError::invalid)?;
            Some(crate::util::now() - secs)
        }
        None => None,
    };
    let mut ls = client
        .leases(&LeaseListFilter {
            all: args.all || args.principal.is_some() || args.device.is_some() || from.is_some(),
            limit: Some(args.limit),
            from,
            to: None,
            principal: args.principal,
            device: args.device,
        })
        .await?;
    if args.active {
        ls.retain(|l| l.ended_at.is_none());
    }
    if conn.json {
        print_json(&ls)?;
        return Ok(ExitCode::SUCCESS);
    }
    if args.csv {
        println!("id,device_id,platform,principal,created_at,expires_at,ended_at,end_reason,run_id");
        for l in ls {
            println!(
                "{},{},{},{},{},{},{},{},{}",
                l.id,
                l.device_id,
                l.platform,
                l.principal,
                l.created_at,
                l.expires_at,
                l.ended_at.map_or_else(String::new, |t| t.to_string()),
                l.end_reason.unwrap_or_default(),
                l.run_id.unwrap_or_default()
            );
        }
        return Ok(ExitCode::SUCCESS);
    }
    println!("{:<13} {:<30} {:<26} {:<19} STATE", "LEASE", "DEVICE", "WHO", "CREATED");
    for l in ls {
        let st = match (&l.ended_at, &l.end_reason) {
            (Some(_), r) => r.clone().unwrap_or_else(|| "ended".into()),
            (None, _) => format!("active, {} left", ago(l.expires_at)),
        };
        println!(
            "{:<13} {:<30} {:<26} {:<19} {}",
            l.id,
            l.device_id,
            l.principal,
            fmt_ts(l.created_at),
            st
        );
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_release(conn: &Conn, args: ReleaseArgs) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    if let Some(run_id) = args.run {
        let bridged_targets: Vec<String> = client
            .leases(&LeaseListFilter::default())
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|l| l.ended_at.is_none() && l.run_id.as_deref() == Some(run_id.as_str()))
            .filter_map(|l| l.access.and_then(|a| a.adb))
            .filter(|adb| is_bridge_adb_target(adb))
            .collect();
        let res = client.release_run(&run_id, args.stop).await?;
        for addr in bridged_targets {
            disconnect_adb(&RealRunner, &addr).await;
        }
        if conn.json {
            print_json(&res)?;
        } else {
            println!(
                "released {} lease(s) and cancelled {} waiter(s) for run {}",
                res.released_leases.len(),
                res.cancelled_waiters,
                res.run_id
            );
        }
        return Ok(ExitCode::SUCCESS);
    }
    let Some(id) = args.id else {
        return Err(CliError::invalid("pass a lease id, `all`, or `--run <run-id>`"));
    };
    let targets: Vec<(String, Option<String>)> = if id == "all" {
        client
            .leases(&LeaseListFilter::default())
            .await?
            .into_iter()
            .filter(|l| l.ended_at.is_none())
            .map(|l| {
                let adb = l.access.and_then(|a| a.adb).filter(|s| is_bridge_adb_target(s));
                (l.id, adb)
            })
            .collect()
    } else {
        let adb = client
            .get_lease(&id)
            .await
            .ok()
            .and_then(|l| l.access.and_then(|a| a.adb))
            .filter(|s| is_bridge_adb_target(s));
        vec![(id, adb)]
    };
    let mut released = Vec::with_capacity(targets.len());
    for (lid, bridged_adb) in targets {
        client.release_lease(&lid, args.stop).await?;
        if let Some(addr) = bridged_adb.as_deref() {
            disconnect_adb(&RealRunner, addr).await;
        }
        released.push(lid);
    }
    if conn.json {
        print_json(&json!({ "released": released }))?;
    } else {
        for lid in released {
            println!("released {lid}");
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_screenshot(conn: &Conn, target: Option<&str>, out: &str, open: bool) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let (bytes, resolved_target, lease_id, device_id) = if let Some(t) = target.map(str::trim).filter(|s| !s.is_empty())
    {
        match client.lease_screenshot(t).await {
            Ok(b) => {
                let dev_id = client.get_lease(t).await.ok().map(|l| l.device_id);
                (b, t.to_string(), Some(t.to_string()), dev_id)
            }
            Err(e) if e.is_not_found() => {
                let b = client.screenshot(t).await?;
                (b, t.to_string(), None, Some(t.to_string()))
            }
            Err(e) => return Err(e.into()),
        }
    } else {
        let lease = resolve_active_lease(&client, None, None).await?;
        let b = client.lease_screenshot(&lease.id).await?;
        let target_id = lease.id.clone();
        (b, target_id, Some(lease.id), Some(lease.device_id))
    };
    let content_type = sniff_image_content_type(&bytes);
    std::fs::write(out, &bytes).map_err(|e| CliError::internal(format!("write {out}: {e}")))?;
    if open {
        let opener = if cfg!(target_os = "macos") { "open" } else { "xdg-open" };
        let _ = tokio::process::Command::new(opener).arg(out).spawn();
    }
    if conn.json {
        print_json(&json!({
            "path": out,
            "bytes": bytes.len(),
            "content_type": content_type,
            "target": resolved_target,
            "device_id": device_id,
            "lease_id": lease_id,
        }))?;
    } else {
        println!("{out}");
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_logs(conn: &Conn, lease_id: Option<&str>, lines: u32, filter: Option<&str>) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let lease = resolve_active_lease(&client, lease_id, None).await?;
    let logs = client.lease_logs(&lease.id, lines, filter).await?;
    if conn.json {
        print_json(&json!({
            "lease_id": lease.id,
            "device_id": lease.device_id,
            "lines": lines,
            "filter": filter,
            "logs": logs,
        }))?;
    } else {
        print!("{logs}");
        if !logs.is_empty() && !logs.ends_with('\n') {
            println!();
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_audit(conn: &Conn, args: AuditArgs) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let es = client
        .audit(&AuditFilter {
            limit: Some(args.limit),
            principal: args.principal,
            device: args.device,
            lease: args.lease,
            action: args.action,
            before: args.before,
            from: args.from,
            to: args.to,
            q: args.q,
        })
        .await?;
    if conn.json {
        print_json(&es)?;
        return Ok(ExitCode::SUCCESS);
    }
    for e in es.iter().rev() {
        println!(
            "{}  {:<26} {:<16} {:<30} {}",
            fmt_ts(e.ts),
            e.principal,
            e.action,
            e.device_id.as_deref().unwrap_or("-"),
            e.detail.as_deref().unwrap_or("")
        );
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_usage(conn: &Conn, args: UsageArgs) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let now_ts = crate::util::now();
    let to = args.to.unwrap_or(now_ts + 1);
    let from = if let Some(f) = args.from {
        f
    } else {
        let span = parse_range_secs(&args.range).map_err(CliError::invalid)?;
        to - span
    };
    let u = client
        .usage(&UsageFilter {
            from: Some(from),
            to: Some(to),
            bucket: args.bucket,
        })
        .await?;
    if conn.json {
        print_json(&u)?;
        return Ok(ExitCode::SUCCESS);
    }
    println!(
        "usage {} .. {}  leases={}  time={}  principals={}  sticky={}  failed={}",
        fmt_ts(u.from),
        fmt_ts(u.to),
        u.totals.leases,
        format_secs(u.totals.seconds),
        u.totals.principals,
        u.totals.sticky_hits,
        u.totals.failed
    );
    if !u.devices.is_empty() {
        println!("\nTop devices:");
        for d in u.devices.iter().take(15) {
            println!(
                "  {:<34} {:>8}  {:>4} leases  {:>3} users",
                d.device_id,
                format_secs(d.seconds),
                d.leases,
                d.principals
            );
        }
    }
    if !u.principals.is_empty() {
        println!("\nTop principals:");
        for p in u.principals.iter().take(15) {
            println!(
                "  {:<34} {:>8}  {:>4} leases  {:>3} sticky",
                p.principal,
                format_secs(p.seconds),
                p.leases,
                p.sticky_hits
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn resolve_active_lease(
    client: &FarmClient,
    lease_flag: Option<&str>,
    platform: Option<Platform>,
) -> CliResult<LeaseView> {
    let explicit = lease_flag
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            std::env::var("FARM_LEASE")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        });
    if let Some(id) = explicit {
        let l = client.get_lease(&id).await?;
        if l.ended_at.is_some() {
            return Err(CliError {
                code: "LEASE_ENDED".into(),
                message: format!("lease {id} has already ended"),
                hint: None,
                exit_code: 14,
            });
        }
        return Ok(l);
    }
    let mut active: Vec<LeaseView> = client
        .leases(&LeaseListFilter::default())
        .await?
        .into_iter()
        .filter(|l| l.ended_at.is_none() && platform.is_none_or(|p| l.platform == p))
        .collect();
    if active.len() == 1 {
        return Ok(active.remove(0));
    }
    if active.is_empty() {
        return Err(CliError {
            code: "LEASE_NOT_FOUND".into(),
            message: "no active matching lease found".into(),
            hint: Some("acquire a lease with `farm lease` or pass `--lease <id>`".into()),
            exit_code: 10,
        });
    }
    Err(CliError::invalid(
        "multiple active leases exist; pass `--lease <id>` or set FARM_LEASE",
    ))
}

fn is_local_ios_simulator(client: &FarmClient, lease: &LeaseView, dev: Option<&DeviceView>) -> bool {
    if lease.platform != Platform::Ios || !is_loopback_url(client.base_url()) {
        return false;
    }
    dev.is_some_and(|d| {
        d.info.driver == Some(DriverKind::IosSimulator)
            || (d.info.driver.is_none() && d.info.kind == DeviceKind::Virtual && !d.info.id.starts_with("ios-vphone-"))
    })
}

fn resolve_local_simctl_target(
    client: &FarmClient,
    lease: &LeaseView,
    dev: Option<&DeviceView>,
) -> CliResult<(String, Option<String>)> {
    if !is_loopback_url(client.base_url()) {
        return Err(CliError {
            code: "INVALID_REQUEST".into(),
            message: "`farm simctl` only works against a local macOS simulator daemon".into(),
            hint: Some("use `farm ad -- <args...>` for remote iOS devices".into()),
            exit_code: 2,
        });
    }
    if !is_local_ios_simulator(client, lease, dev) {
        return Err(CliError {
            code: "INVALID_REQUEST".into(),
            message: format!(
                "device `{}` is not a local iOS Simulator (`simctl` cannot target physical iPhones or vphones)",
                lease.device_id
            ),
            hint: Some("use `farm ad -- <args...>` (with `--agent-device`) instead".into()),
            exit_code: 2,
        });
    }
    let udid = lease
        .access
        .as_ref()
        .and_then(|a| a.device_selector.as_deref())
        .or_else(|| dev.map(|d| d.info.serial.as_str()))
        .unwrap_or(&lease.device_id)
        .to_string();
    let device_set = dev.and_then(|d| d.info.props.get("simctl_device_set").cloned());
    Ok((udid, device_set))
}

async fn resolve_adb_target(
    client: &FarmClient,
    lease: &LeaseView,
    dev: Option<&DeviceView>,
) -> CliResult<(String, Option<u16>)> {
    let serial = lease
        .access
        .as_ref()
        .and_then(|a| a.adb.as_deref().or(a.device_selector.as_deref()))
        .or_else(|| dev.map(|d| d.info.serial.as_str()))
        .unwrap_or(&lease.device_id)
        .to_string();
    if is_bridge_adb_target(&serial) {
        connect_adb_bridge(&serial).await?;
        return Ok((serial, None));
    }
    let adb_port = if is_loopback_url(client.base_url()) {
        dev.and_then(|d| d.info.props.get("adb_server_port"))
            .and_then(|p| p.parse::<u16>().ok())
    } else {
        None
    };
    Ok((serial, adb_port))
}

fn ad_state_dir(lease_id: &str) -> CliResult<String> {
    let dir = std::env::temp_dir().join(format!("farm-ad-{lease_id}"));
    std::fs::create_dir_all(&dir).map_err(|e| CliError::internal(format!("create {}: {e}", dir.display())))?;
    Ok(dir.display().to_string())
}

fn require_agent_device_access(lease: &LeaseView) -> CliResult<(&str, &str)> {
    let access = lease.access.as_ref().ok_or_else(|| CliError {
        code: "AGENT_DEVICE_DISABLED".into(),
        message: format!("lease {} has no active access endpoints", lease.id),
        hint: Some("create the lease with `--agent-device`".into()),
        exit_code: 2,
    })?;
    let base_url = access
        .agent_device_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| CliError {
            code: "AGENT_DEVICE_DISABLED".into(),
            message: format!("lease {} was not created with `--agent-device` enabled", lease.id),
            hint: Some("re-lease with `farm lease --agent-device`".into()),
            exit_code: 2,
        })?;
    let auth_token = access
        .agent_device_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| CliError {
            code: "AGENT_DEVICE_DISABLED".into(),
            message: format!("lease {} is missing its agent-device bearer token", lease.id),
            hint: Some("re-lease with `farm lease --agent-device`".into()),
            exit_code: 2,
        })?;
    Ok((base_url, auth_token))
}

async fn cmd_ad(conn: &Conn, lease_id: Option<&str>, args: &[String]) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let lease = resolve_active_lease(&client, lease_id, None).await?;
    let (base_url, auth_token) = require_agent_device_access(&lease)?;
    let state_dir = ad_state_dir(&lease.id)?;
    exec_ad(&lease.id, &state_dir, base_url, auth_token, args)
        .await
        .map_err(map_passthrough_anyhow)
}

async fn cmd_simctl(conn: &Conn, lease_id: Option<&str>, args: &[String]) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let lease = resolve_active_lease(&client, lease_id, Some(Platform::Ios)).await?;
    let dev = client
        .devices()
        .await
        .ok()
        .and_then(|ds| ds.into_iter().find(|d| d.info.id == lease.device_id));
    let (udid, device_set) = resolve_local_simctl_target(&client, &lease, dev.as_ref())?;
    exec_simctl(&udid, device_set.as_deref(), args)
        .await
        .map_err(map_passthrough_anyhow)
}

async fn cmd_adb(conn: &Conn, lease_id: Option<&str>, args: &[String]) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let lease = resolve_active_lease(&client, lease_id, Some(Platform::Android)).await?;
    let dev = client
        .devices()
        .await
        .ok()
        .and_then(|ds| ds.into_iter().find(|d| d.info.id == lease.device_id));
    let (serial, adb_port) = resolve_adb_target(&client, &lease, dev.as_ref()).await?;
    exec_adb(&serial, adb_port, args).await.map_err(map_passthrough_anyhow)
}

async fn cmd_install(conn: &Conn, lease_id: Option<&str>, path: &Path) -> CliResult<ExitCode> {
    if !path.exists() {
        return Err(CliError::invalid(format!(
            "app path `{}` does not exist",
            path.display()
        )));
    }
    let path_str = path.display().to_string();
    let client = resolve_client(conn).await?;
    let lease = resolve_active_lease(&client, lease_id, None).await?;
    let dev = client
        .devices()
        .await
        .ok()
        .and_then(|ds| ds.into_iter().find(|d| d.info.id == lease.device_id));

    match lease.platform {
        Platform::Android => {
            let (serial, adb_port) = resolve_adb_target(&client, &lease, dev.as_ref()).await?;
            let out = run_adb_captured(
                &RealRunner,
                &serial,
                adb_port,
                &["install".into(), "-r".into(), path_str.clone()],
            )
            .await
            .map_err(map_passthrough_anyhow)?;
            if !out.success() {
                let msg = out.stderr_str().trim().to_string();
                let fallback = out.stdout_str().trim().to_string();
                return Err(CliError::internal(format!(
                    "adb install failed ({}): {}",
                    out.status,
                    if msg.is_empty() { fallback } else { msg }
                )));
            }
            if conn.json {
                print_json(&json!({
                    "ok": true,
                    "lease_id": lease.id,
                    "device_id": lease.device_id,
                    "platform": lease.platform,
                    "method": "adb",
                    "path": path_str,
                    "stdout": out.stdout_str().trim(),
                }))?;
            } else {
                println!("installed {path_str} on {} via adb", lease.device_id);
            }
            Ok(ExitCode::SUCCESS)
        }
        Platform::Ios if is_local_ios_simulator(&client, &lease, dev.as_ref()) => {
            let (udid, device_set) = resolve_local_simctl_target(&client, &lease, dev.as_ref())?;
            let out = run_simctl_captured(
                &RealRunner,
                &udid,
                device_set.as_deref(),
                &["install".into(), path_str.clone()],
            )
            .await
            .map_err(map_passthrough_anyhow)?;
            if !out.success() {
                return Err(CliError::internal(format!(
                    "simctl install failed ({}): {}",
                    out.status,
                    out.stderr_str().trim()
                )));
            }
            if conn.json {
                print_json(&json!({
                    "ok": true,
                    "lease_id": lease.id,
                    "device_id": lease.device_id,
                    "platform": lease.platform,
                    "method": "simctl",
                    "path": path_str,
                }))?;
            } else {
                println!("installed {path_str} on {} via simctl", lease.device_id);
            }
            Ok(ExitCode::SUCCESS)
        }
        Platform::Ios => {
            let (base_url, auth_token) = require_agent_device_access(&lease)?;
            let state_dir = ad_state_dir(&lease.id)?;
            let ad_args = build_ad_args(&lease.id, &state_dir, &["install".into(), path_str.clone()])?;
            let spec = CommandSpec::new("agent-device")
                .args(ad_args)
                .env("AGENT_DEVICE_DAEMON_BASE_URL", base_url)
                .env("AGENT_DEVICE_DAEMON_AUTH_TOKEN", auth_token)
                .timeout(Duration::from_secs(300));
            match RealRunner.run(spec).await {
                Ok(out) if out.success() => {
                    if conn.json {
                        print_json(&json!({
                            "ok": true,
                            "lease_id": lease.id,
                            "device_id": lease.device_id,
                            "platform": lease.platform,
                            "method": "agent-device",
                            "path": path_str,
                            "stdout": out.stdout_str().trim(),
                        }))?;
                    } else {
                        println!("installed {path_str} on {} via agent-device", lease.device_id);
                    }
                    Ok(ExitCode::SUCCESS)
                }
                Ok(out) => {
                    let err_txt = out.stderr_str().trim().to_string();
                    let stdout_txt = out.stdout_str().trim().to_string();
                    Err(CliError::internal(format!(
                        "agent-device install failed ({}): {}",
                        out.status,
                        if err_txt.is_empty() { stdout_txt } else { err_txt }
                    )))
                }
                Err(_) => {
                    // Fallback to direct HTTP JSON-RPC when `agent-device` CLI is not installed locally.
                    let access = lease
                        .access
                        .as_ref()
                        .ok_or_else(|| CliError::invalid("missing lease access"))?;
                    let rpc_res = client
                        .agent_device_rpc(
                            access,
                            "agent_device.command",
                            json!({
                                "command": "install",
                                "positionals": [path_str],
                                "flags": {},
                            }),
                        )
                        .await
                        .map_err(|mut e| {
                            if e.hint.is_none() {
                                e.hint = Some(
                                    "install `agent-device` locally to upload local .ipa/.app files to remote iOS hosts"
                                        .into(),
                                );
                            }
                            CliError::from(e)
                        })?;
                    if conn.json {
                        print_json(&json!({
                            "ok": true,
                            "lease_id": lease.id,
                            "device_id": lease.device_id,
                            "platform": lease.platform,
                            "method": "agent-device-rpc",
                            "path": path_str,
                            "result": rpc_res,
                        }))?;
                    } else {
                        println!("installed {path_str} on {} via agent-device RPC", lease.device_id);
                    }
                    Ok(ExitCode::SUCCESS)
                }
            }
        }
    }
}

async fn cmd_open(conn: &Conn, lease_id: Option<&str>, url: &str) -> CliResult<ExitCode> {
    let clean_url = url.trim();
    if clean_url.is_empty() || clean_url.chars().any(char::is_control) {
        return Err(CliError::invalid(
            "URL must be non-empty and contain no control characters",
        ));
    }
    let client = resolve_client(conn).await?;
    let lease = resolve_active_lease(&client, lease_id, None).await?;
    let dev = client
        .devices()
        .await
        .ok()
        .and_then(|ds| ds.into_iter().find(|d| d.info.id == lease.device_id));

    match lease.platform {
        Platform::Android => {
            let (serial, adb_port) = resolve_adb_target(&client, &lease, dev.as_ref()).await?;
            let out = run_adb_captured(
                &RealRunner,
                &serial,
                adb_port,
                &[
                    "shell".into(),
                    "am".into(),
                    "start".into(),
                    "-a".into(),
                    "android.intent.action.VIEW".into(),
                    "-d".into(),
                    clean_url.to_string(),
                ],
            )
            .await
            .map_err(map_passthrough_anyhow)?;
            if !out.success() {
                return Err(CliError::internal(format!(
                    "adb open URL failed ({}): {}",
                    out.status,
                    out.stderr_str().trim()
                )));
            }
            if conn.json {
                print_json(&json!({
                    "ok": true,
                    "lease_id": lease.id,
                    "device_id": lease.device_id,
                    "platform": lease.platform,
                    "method": "adb",
                    "url": clean_url,
                    "stdout": out.stdout_str().trim(),
                }))?;
            } else {
                println!("opened {clean_url} on {} via adb", lease.device_id);
            }
            Ok(ExitCode::SUCCESS)
        }
        Platform::Ios if is_local_ios_simulator(&client, &lease, dev.as_ref()) => {
            let (udid, device_set) = resolve_local_simctl_target(&client, &lease, dev.as_ref())?;
            let out = run_simctl_captured(
                &RealRunner,
                &udid,
                device_set.as_deref(),
                &["openurl".into(), clean_url.to_string()],
            )
            .await
            .map_err(map_passthrough_anyhow)?;
            if !out.success() {
                return Err(CliError::internal(format!(
                    "simctl openurl failed ({}): {}",
                    out.status,
                    out.stderr_str().trim()
                )));
            }
            if conn.json {
                print_json(&json!({
                    "ok": true,
                    "lease_id": lease.id,
                    "device_id": lease.device_id,
                    "platform": lease.platform,
                    "method": "simctl",
                    "url": clean_url,
                }))?;
            } else {
                println!("opened {clean_url} on {} via simctl", lease.device_id);
            }
            Ok(ExitCode::SUCCESS)
        }
        Platform::Ios => {
            let _ = require_agent_device_access(&lease)?;
            let access = lease
                .access
                .as_ref()
                .ok_or_else(|| CliError::invalid("missing lease access"))?;
            let rpc_res = client
                .agent_device_rpc(
                    access,
                    "agent_device.command",
                    json!({
                        "command": "open",
                        "positionals": [clean_url],
                        "flags": {},
                    }),
                )
                .await?;
            if conn.json {
                print_json(&json!({
                    "ok": true,
                    "lease_id": lease.id,
                    "device_id": lease.device_id,
                    "platform": lease.platform,
                    "method": "agent-device-rpc",
                    "url": clean_url,
                    "result": rpc_res,
                }))?;
            } else {
                println!("opened {clean_url} on {} via agent-device RPC", lease.device_id);
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}

async fn cmd_daemon(action: DaemonCmd, want_json: bool) -> CliResult<ExitCode> {
    let paths = local::paths();
    match action {
        DaemonCmd::Start => {
            let (url, _tok) = local::ensure_started(&paths).await?;
            if want_json {
                print_json(&json!({ "running": true, "hub_url": url }))?;
            } else {
                println!("local daemon running at {url}");
            }
            Ok(ExitCode::SUCCESS)
        }
        DaemonCmd::Stop => {
            let stopped = local::stop(&paths).await?;
            if want_json {
                print_json(&json!({ "stopped": stopped }))?;
            } else if stopped {
                println!("stopped local daemon");
            } else {
                println!("local daemon was not running");
            }
            Ok(ExitCode::SUCCESS)
        }
        DaemonCmd::Restart => {
            let _ = local::stop(&paths).await?;
            let (url, _tok) = local::ensure_started(&paths).await?;
            if want_json {
                print_json(&json!({ "restarted": true, "hub_url": url }))?;
            } else {
                println!("restarted local daemon at {url}");
            }
            Ok(ExitCode::SUCCESS)
        }
        DaemonCmd::Status => {
            let st = local::status(&paths).await?;
            if want_json {
                print_json(&st)?;
            } else {
                println!(
                    "running={}  pid={}  url={}  data={}",
                    st.running,
                    st.pid.map_or_else(|| "-".into(), |p| p.to_string()),
                    st.hub_url.as_deref().unwrap_or("-"),
                    st.data_dir
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        DaemonCmd::Logs { lines } => {
            let text = local::read_logs(&paths, lines)?;
            if want_json {
                print_json(&json!({ "log_file": paths.log_file.display().to_string(), "text": text }))?;
            } else {
                print!("{text}");
            }
            Ok(ExitCode::SUCCESS)
        }
        DaemonCmd::Install => {
            let svc = local::install_service(&paths)?;
            if want_json {
                print_json(&json!({ "installed": svc.display().to_string() }))?;
            } else {
                println!("installed user service: {}", svc.display());
            }
            Ok(ExitCode::SUCCESS)
        }
        DaemonCmd::Uninstall => {
            let removed = local::uninstall_service(&paths)?;
            if want_json {
                print_json(&json!({ "removed": removed }))?;
            } else if removed {
                println!("uninstalled local daemon user service");
            } else {
                println!("no user service installed");
            }
            Ok(ExitCode::SUCCESS)
        }
        DaemonCmd::Serve { port, data_dir } => {
            local::serve_embedded(port, data_dir).await?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

async fn cmd_baseline(conn: &Conn, action: BaselineCmd) -> CliResult<ExitCode> {
    let paths = local::paths();
    match action {
        BaselineCmd::List => {
            let list = local::list_baselines(&paths).await?;
            if conn.json {
                print_json(&list)?;
            } else if list.is_empty() {
                println!("no saved baselines");
            } else {
                println!(
                    "{:<24} {:<8} {:<24} {:<8} {:<19} STATUS",
                    "NAME", "PLATFORM", "MODEL", "OS", "CREATED"
                );
                for b in list {
                    let st = if b.stale {
                        format!("stale ({})", b.reason.as_deref().unwrap_or("runtime changed"))
                    } else {
                        "ok".into()
                    };
                    println!(
                        "{:<24} {:<8} {:<24} {:<8} {:<19} {}",
                        b.name,
                        b.platform,
                        b.model,
                        b.os,
                        fmt_ts(b.created_at),
                        st
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        BaselineCmd::Save { name, lease } => {
            let client = resolve_client(conn).await?;
            let l = resolve_active_lease(&client, lease.as_deref(), None).await?;
            let dev = client
                .devices()
                .await
                .ok()
                .and_then(|ds| ds.into_iter().find(|d| d.info.id == l.device_id));
            let model = dev
                .as_ref()
                .map_or_else(|| l.device_name.clone(), |d| d.info.model.clone());
            let os = dev.as_ref().map_or_default(|d| d.info.os_version.clone());
            let info = local::save_baseline(&paths, &name, l.platform, &l.device_id, &model, &os).await?;
            if conn.json {
                print_json(&info)?;
            } else {
                println!(
                    "saved baseline `{}` ({} {} {})",
                    info.name, info.platform, info.model, info.os
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        BaselineCmd::Rm { name } => {
            let removed = local::remove_baseline(&paths, &name).await?;
            if conn.json {
                print_json(&json!({ "name": name, "removed": removed }))?;
            } else if removed {
                println!("removed baseline `{name}`");
            } else {
                println!("baseline `{name}` not found");
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}

async fn cmd_doctor(conn: &Conn, fix: bool, purge_orphans: bool) -> CliResult<ExitCode> {
    let runner = RealRunner;
    let paths = local::paths();
    let hub_client = resolve_target(
        conn.hub.as_deref(),
        conn.profile.as_deref(),
        conn.token.as_deref(),
        conn.local,
    )
    .ok()
    .and_then(|resolved| {
        if resolved.use_local && !local::is_running(&paths) {
            return None;
        }
        let url = resolved.url?;
        FarmClient::new(url, resolved.token).ok()
    });
    let report = run_doctor_with_hub(&runner, &paths, hub_client.as_ref(), fix, purge_orphans).await?;
    if conn.json {
        print_json(&report)?;
    } else {
        for c in &report.checks {
            let badge = match c.status {
                CheckStatus::Ok => "OK  ",
                CheckStatus::Warn => "WARN",
                CheckStatus::Fail => "FAIL",
                CheckStatus::Skip => "SKIP",
            };
            println!("[{badge}] {:<24} {}", c.name, c.detail);
            if let Some(fix_hint) = &c.fix {
                println!("       fix: {fix_hint}");
            }
        }
        if !report.purged.is_empty() {
            println!("purged {} orphaned path(s)", report.purged.len());
        }
    }
    Ok(if report.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    })
}

// ---------- multi-hub, agent join/leave, and config subcommands ----------

fn load_config_strict() -> CliResult<FarmConfig> {
    let Some(path) = config_path() else {
        return Ok(FarmConfig::default());
    };
    load_config_from(&path).map_err(|e| CliError::invalid(format!("{e:#}")))
}

fn read_token_from_stdin() -> CliResult<String> {
    let mut raw = String::new();
    std::io::stdin()
        .read_to_string(&mut raw)
        .map_err(|e| CliError::internal(format!("read token from stdin: {e}")))?;
    let trimmed = raw.trim().to_string();
    if trimmed.is_empty() {
        return Err(CliError::invalid("stdin token is empty"));
    }
    Ok(trimmed)
}

fn detect_hostname() -> String {
    if let Ok(out) = std::process::Command::new("hostname")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        && out.status.success()
    {
        let h = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if !h.is_empty() {
            return h;
        }
    }
    std::env::var("HOSTNAME")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "agent".to_string())
}

fn profile_auth_kind(p: &HubProfile) -> &'static str {
    if p.token_file.as_deref().is_some_and(|s| !s.trim().is_empty()) {
        "token-file"
    } else if p.token_command.as_ref().is_some_and(|c| !c.is_empty()) {
        "token-cmd"
    } else if p.token.as_deref().is_some_and(|s| !s.trim().is_empty()) {
        "token"
    } else {
        "tailscale"
    }
}

fn hub_source_label(source: &HubSource) -> String {
    match source {
        HubSource::Flag => "flag (--hub)".into(),
        HubSource::Env => "env (FARM_HUB)".into(),
        HubSource::Profile(name) => format!("profile ({name})"),
        HubSource::LegacyConfig => "config (legacy hub)".into(),
        HubSource::Local => "local daemon".into(),
    }
}

fn validate_agent_hub_url(raw: &str) -> CliResult<String> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed
        .strip_prefix("wss://")
        .or_else(|| trimmed.strip_prefix("WSS://"))
    {
        normalize_hub_url(&format!("https://{rest}")).map_err(|e| CliError::invalid(format!("{e:#}")))?;
        return Ok(trimmed.to_string());
    }
    if let Some(rest) = trimmed.strip_prefix("ws://").or_else(|| trimmed.strip_prefix("WS://")) {
        normalize_hub_url(&format!("http://{rest}")).map_err(|e| CliError::invalid(format!("{e:#}")))?;
        return Ok(trimmed.to_string());
    }
    normalize_hub_url(trimmed).map_err(|e| CliError::invalid(format!("{e:#}")))
}

fn toml_quote(s: &str) -> String {
    toml::Value::String(s.to_string()).to_string()
}

fn profile_not_found(name: &str) -> CliError {
    CliError {
        code: "PROFILE_NOT_FOUND".into(),
        message: format!("unknown hub profile `{name}`"),
        hint: Some("run `farm hub ls` to list configured profiles or `farm join <url>` to add one".into()),
        exit_code: 10,
    }
}

async fn cmd_join(conn: &Conn, args: JoinArgs) -> CliResult<ExitCode> {
    if args.as_agent {
        let agent_args = AgentJoinArgs {
            url: args.client.url,
            id: args.id.or(args.client.name),
            token_file: args.client.token_file,
            token_command: args.client.token_command,
            token_stdin: args.client.token_stdin,
            android: args.android,
            no_android: args.no_android,
            android_emu: args.android_emu,
            ios: args.ios,
            ios_sim: args.ios_sim,
            output: args.output,
            install: args.install,
            dry_run: args.dry_run,
        };
        return cmd_agent_join(conn, agent_args);
    }
    cmd_hub_join(conn, args.client).await
}

async fn cmd_hub(conn: &Conn, action: HubCmd) -> CliResult<ExitCode> {
    let want_json = conn.json;
    match action {
        HubCmd::Serve { config } => {
            crate::hub::run(&config).await?;
            Ok(ExitCode::SUCCESS)
        }
        HubCmd::Init {
            output,
            listen,
            db,
            public_url,
            tailnet_only,
            admin,
            agent_id,
            force,
        } => cmd_hub_init(
            &HubInitArgs {
                output,
                listen,
                db,
                public_url,
                tailnet_only,
                admin,
                agent_id,
                force,
            },
            want_json,
        ),
        HubCmd::Join(args) => cmd_hub_join(conn, args).await,
        HubCmd::Use { target } => cmd_hub_use(&target, want_json),
        HubCmd::Leave { name, remove } => cmd_hub_leave(name.as_deref(), remove, want_json),
        HubCmd::Ls { probe } => cmd_hub_ls(conn, probe).await,
        HubCmd::Current => cmd_hub_current(conn),
        HubCmd::Token { action } => cmd_hub_token(&action, want_json),
        HubCmd::Agents => cmd_hub_agents(conn).await,
        HubCmd::Drain { id, note } => cmd_hub_drain(conn, &id, note.as_deref()).await,
        HubCmd::Undrain { id } => cmd_hub_undrain(conn, &id).await,
    }
}

struct HubInitArgs {
    output: PathBuf,
    listen: String,
    db: PathBuf,
    public_url: Option<String>,
    tailnet_only: bool,
    admin: Option<String>,
    agent_id: String,
    force: bool,
}

fn cmd_hub_init(args: &HubInitArgs, want_json: bool) -> CliResult<ExitCode> {
    if args.output.exists() && !args.force {
        return Err(CliError::invalid(format!(
            "{} already exists (pass --force to overwrite)",
            args.output.display()
        )));
    }
    let agent_id = args.agent_id.trim();
    if agent_id.is_empty() {
        return Err(CliError::invalid("agent id cannot be empty"));
    }
    let raw_token = crate::util::token(32);
    let token_sha256 = crate::util::sha256_hex(&raw_token);
    let rendered = local::render_hub_config_toml(
        &args.listen,
        &args.db,
        args.public_url.as_deref(),
        args.tailnet_only,
        args.admin.as_deref(),
        Some(agent_id),
        Some(&token_sha256),
    );
    if let Some(parent) = args.output.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| CliError::internal(format!("create {}: {e}", parent.display())))?;
    }
    std::fs::write(&args.output, &rendered)
        .map_err(|e| CliError::internal(format!("write {}: {e}", args.output.display())))?;

    if want_json {
        print_json(&json!({
            "config_path": args.output.display().to_string(),
            "listen": args.listen,
            "db": args.db.display().to_string(),
            "public_url": args.public_url,
            "tailnet_only": args.tailnet_only,
            "agent_id": agent_id,
            "agent_token": raw_token,
            "agent_token_sha256": token_sha256,
        }))?;
    } else {
        let join_url = args
            .public_url
            .as_deref()
            .map_or_else(|| format!("http://{}", args.listen), str::to_string);
        println!("wrote {}", args.output.display());
        println!("  initial agent id:    {agent_id}");
        println!("  initial agent token: {raw_token}");
        println!("  (save this token now — only its SHA-256 hash is stored in hub.toml)");
        println!("\nnext steps:");
        println!("  farm hub serve --config {}", args.output.display());
        println!("  printf '%s\\n' '<token>' | farm agent join {join_url} --id {agent_id} --token-stdin --install");
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_hub_join(conn: &Conn, args: ClientJoinArgs) -> CliResult<ExitCode> {
    let url = normalize_hub_url(&args.url).map_err(|e| CliError::invalid(format!("{e:#}")))?;
    let alias = if let Some(name) = args.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        validate_hub_name(name).map_err(|e| CliError::invalid(format!("{e:#}")))?;
        name.to_string()
    } else {
        let derived = derive_hub_name(&url);
        validate_hub_name(&derived).map_err(|e| CliError::invalid(format!("{e:#}")))?;
        derived
    };

    let (token, token_file, token_command) = if let Some(tf) = args.token_file.filter(|s| !s.trim().is_empty()) {
        (None, Some(tf), None)
    } else if let Some(cmd) = args.token_command.filter(|c| !c.is_empty()) {
        (None, None, Some(cmd))
    } else if args.token_stdin {
        (Some(read_token_from_stdin()?), None, None)
    } else if let Some(tok) = conn.token.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        (Some(tok.to_string()), None, None)
    } else {
        (None, None, None)
    };

    let profile = HubProfile {
        url: url.clone(),
        token,
        token_file,
        token_command,
        label: args.label.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()),
    };
    let auth_kind = profile_auth_kind(&profile);

    let verified_whoami = if args.no_verify {
        None
    } else {
        let mut probe_cfg = FarmConfig::default();
        probe_cfg.hubs.insert(alias.clone(), profile.clone());
        let local_dir = local_state_dir();
        let resolved = resolve_target_with(
            &probe_cfg,
            None,
            Some(&alias),
            None,
            false,
            None,
            None,
            None,
            local_dir.as_deref(),
        )
        .map_err(|e| CliError::invalid(format!("{e:#}")))?;
        let client = FarmClient::new(url.clone(), resolved.token)?;
        if let Err(mut e) = client.healthz().await {
            if e.hint.is_none() {
                e.hint = Some("verify the hub URL or pass --no-verify to save offline".into());
            }
            return Err(e.into());
        }
        match client.whoami().await {
            Ok(w) => Some(w),
            Err(mut e) => {
                if e.hint.is_none() {
                    e.hint = Some("provide --token/--token-file/--token-command or pass --no-verify".into());
                }
                return Err(e.into());
            }
        }
    };

    let mut cfg = load_config_strict()?;
    cfg.hubs.insert(alias.clone(), profile);
    if !args.no_use {
        cfg.current = Some(alias.clone());
    }
    let saved_path = save_config(&cfg)?;

    if conn.json {
        print_json(&json!({
            "name": alias,
            "url": url,
            "active": !args.no_use,
            "auth": auth_kind,
            "verified": !args.no_verify,
            "whoami": verified_whoami,
            "config_path": saved_path.display().to_string(),
        }))?;
    } else {
        let active_tag = if args.no_use { "" } else { "  [active]" };
        println!("joined hub {alias} ({url})  auth={auth_kind}{active_tag}");
        if let Some(w) = &verified_whoami {
            println!("  authenticated as {} ({}, admin={})", w.principal, w.kind, w.admin);
        }
        println!("  saved: {}", saved_path.display());
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_hub_use(target: &str, want_json: bool) -> CliResult<ExitCode> {
    let target = target.trim();
    if target.is_empty() {
        return Err(CliError::invalid(
            "hub target cannot be empty (use a profile name or `local`)",
        ));
    }
    let mut cfg = load_config_strict()?;
    if target.eq_ignore_ascii_case("local") {
        cfg.current = Some("local".into());
        let saved = save_config(&cfg)?;
        if want_json {
            print_json(&json!({
                "current": "local",
                "use_local": true,
                "config_path": saved.display().to_string(),
            }))?;
        } else {
            println!("switched active hub to local");
        }
        return Ok(ExitCode::SUCCESS);
    }

    let Some(prof) = cfg.hubs.get(target) else {
        return Err(profile_not_found(target));
    };
    let url = prof.url.clone();
    cfg.current = Some(target.to_string());
    let saved = save_config(&cfg)?;
    if want_json {
        print_json(&json!({
            "current": target,
            "url": url,
            "use_local": false,
            "config_path": saved.display().to_string(),
        }))?;
    } else {
        println!("switched active hub to {target} ({url})");
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_hub_leave(name: Option<&str>, remove: bool, want_json: bool) -> CliResult<ExitCode> {
    let mut cfg = load_config_strict()?;
    if remove {
        let target = if let Some(n) = name.map(str::trim).filter(|s| !s.is_empty()) {
            n.to_string()
        } else {
            let curr = active_profile_name(&cfg);
            if curr == "local" || !cfg.hubs.contains_key(&curr) {
                return Err(CliError::invalid(
                    "no active remote hub profile to remove; specify `<name> --remove`",
                ));
            }
            curr
        };
        if target.eq_ignore_ascii_case("local") {
            return Err(CliError::invalid("cannot remove the built-in `local` target"));
        }
        if cfg.hubs.remove(&target).is_none() {
            return Err(profile_not_found(&target));
        }
        if cfg.current.as_deref() == Some(target.as_str()) {
            cfg.current = Some("local".into());
        }
        let saved = save_config(&cfg)?;
        let current = active_profile_name(&cfg);
        if want_json {
            print_json(&json!({
                "removed": target,
                "current": current,
                "config_path": saved.display().to_string(),
            }))?;
        } else {
            println!("removed hub profile `{target}` (active: {current})");
        }
        return Ok(ExitCode::SUCCESS);
    }

    let left = if let Some(n) = name.map(str::trim).filter(|s| !s.is_empty()) {
        if !n.eq_ignore_ascii_case("local") && !cfg.hubs.contains_key(n) {
            return Err(profile_not_found(n));
        }
        n.to_string()
    } else {
        active_profile_name(&cfg)
    };
    cfg.current = Some("local".into());
    let saved = save_config(&cfg)?;
    if want_json {
        print_json(&json!({
            "left": left,
            "removed": false,
            "current": "local",
            "config_path": saved.display().to_string(),
        }))?;
    } else if left == "local" {
        println!("already using local daemon");
    } else {
        println!("left hub `{left}` -> active hub is now local (profile kept; pass `--remove` to delete)");
    }
    Ok(ExitCode::SUCCESS)
}

#[derive(Serialize)]
struct HubProbeInfo {
    reachable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    agents: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    devices: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Serialize)]
struct HubListRow {
    name: String,
    active: bool,
    is_local: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    auth: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    probe: Option<HubProbeInfo>,
}

async fn probe_one_hub(url: Option<String>, token: Option<String>, is_local: bool) -> HubProbeInfo {
    let Some(base) = url else {
        return HubProbeInfo {
            reachable: false,
            version: None,
            agents: None,
            devices: None,
            error: Some(if is_local {
                "daemon stopped".into()
            } else {
                "no URL configured".into()
            }),
        };
    };
    let client = match FarmClient::new(base, token) {
        Ok(c) => c,
        Err(e) => {
            return HubProbeInfo {
                reachable: false,
                version: None,
                agents: None,
                devices: None,
                error: Some(e.message),
            };
        }
    };
    let res = tokio::time::timeout(Duration::from_secs(4), async {
        if let Err(e) = client.healthz().await {
            return HubProbeInfo {
                reachable: false,
                version: None,
                agents: None,
                devices: None,
                error: Some(e.message),
            };
        }
        match client.status().await {
            Ok(st) => {
                let devices = client.devices().await.ok().as_ref().map(Vec::len);
                HubProbeInfo {
                    reachable: true,
                    version: Some(st.version),
                    agents: Some(st.agents.len()),
                    devices,
                    error: None,
                }
            }
            Err(e) => HubProbeInfo {
                reachable: true,
                version: None,
                agents: None,
                devices: None,
                error: Some(e.message),
            },
        }
    })
    .await;
    res.unwrap_or_else(|_| HubProbeInfo {
        reachable: false,
        version: None,
        agents: None,
        devices: None,
        error: Some("timeout".into()),
    })
}

async fn cmd_hub_ls(conn: &Conn, probe: bool) -> CliResult<ExitCode> {
    let cfg = load_config_strict()?;
    let local_dir = local_state_dir();
    let active_name = resolve_target(
        conn.hub.as_deref(),
        conn.profile.as_deref(),
        conn.token.as_deref(),
        conn.local,
    )
    .map_or_else(|_| active_profile_name(&cfg), |r| r.name);

    let local_resolved = resolve_target_with(
        &cfg,
        None,
        Some("local"),
        None,
        true,
        None,
        None,
        None,
        local_dir.as_deref(),
    )
    .ok();
    let local_url = local_resolved.as_ref().and_then(|r| r.url.clone());
    let local_tok = local_resolved.and_then(|r| r.token);

    let mut entries: Vec<(HubListRow, Option<String>)> = Vec::with_capacity(cfg.hubs.len() + 1);
    entries.push((
        HubListRow {
            name: "local".into(),
            active: active_name == "local",
            is_local: true,
            url: local_url,
            auth: "local".into(),
            label: Some("local embedded daemon".into()),
            probe: None,
        },
        local_tok,
    ));

    for (name, prof) in &cfg.hubs {
        let tok = resolve_target_with(
            &cfg,
            None,
            Some(name),
            None,
            false,
            None,
            None,
            None,
            local_dir.as_deref(),
        )
        .ok()
        .and_then(|r| r.token);
        entries.push((
            HubListRow {
                name: name.clone(),
                active: active_name == *name,
                is_local: false,
                url: Some(prof.url.clone()),
                auth: profile_auth_kind(prof).into(),
                label: prof.label.clone(),
                probe: None,
            },
            tok,
        ));
    }

    if probe {
        let futs: Vec<_> = entries
            .iter()
            .map(|(row, tok)| probe_one_hub(row.url.clone(), tok.clone(), row.is_local))
            .collect();
        let results = join_all(futs).await;
        for ((row, _), p) in entries.iter_mut().zip(results) {
            row.probe = Some(p);
        }
    }

    let rows: Vec<HubListRow> = entries.into_iter().map(|(r, _)| r).collect();
    if conn.json {
        print_json(&rows)?;
        return Ok(ExitCode::SUCCESS);
    }

    if probe {
        println!(
            "  {:<18} {:<34} {:<10} {:<12} {:<8} {:<7} DEVICES",
            "NAME", "URL", "AUTH", "STATUS", "VERSION", "AGENTS"
        );
        for r in &rows {
            let mark = if r.active { "*" } else { " " };
            let url = r.url.as_deref().unwrap_or("(auto-start)");
            let (st, ver, ag, dev) = match &r.probe {
                Some(p) if p.reachable && p.error.is_none() => (
                    "online".to_string(),
                    p.version.as_deref().unwrap_or("-").to_string(),
                    p.agents.map_or_else(|| "-".into(), |n| n.to_string()),
                    p.devices.map_or_else(|| "-".into(), |n| n.to_string()),
                ),
                Some(p) if p.reachable => (
                    format!("auth ({})", p.error.as_deref().unwrap_or("error")),
                    "-".into(),
                    "-".into(),
                    "-".into(),
                ),
                Some(p) => (
                    p.error.as_deref().unwrap_or("offline").to_string(),
                    "-".into(),
                    "-".into(),
                    "-".into(),
                ),
                None => ("-".into(), "-".into(), "-".into(), "-".into()),
            };
            println!(
                "{mark} {:<18} {url:<34} {:<10} {st:<12} {ver:<8} {ag:<7} {dev}",
                r.name, r.auth
            );
        }
    } else {
        println!("  {:<18} {:<38} {:<12} LABEL", "NAME", "URL", "AUTH");
        for r in &rows {
            let mark = if r.active { "*" } else { " " };
            let url = r.url.as_deref().unwrap_or("(auto-start)");
            println!(
                "{mark} {:<18} {url:<38} {:<12} {}",
                r.name,
                r.auth,
                r.label.as_deref().unwrap_or("")
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_hub_current(conn: &Conn) -> CliResult<ExitCode> {
    let resolved = resolve_target(
        conn.hub.as_deref(),
        conn.profile.as_deref(),
        conn.token.as_deref(),
        conn.local,
    )
    .map_err(|e| CliError::invalid(format!("{e:#}")))?;
    if conn.json {
        print_json(&json!({
            "name": resolved.name,
            "url": resolved.url,
            "source": resolved.source,
            "use_local": resolved.use_local,
            "has_token": resolved.token.is_some(),
        }))?;
    } else {
        let url_disp = resolved.url.as_deref().unwrap_or("(auto-start local daemon)");
        println!(
            "{}  url={url_disp}  source={}",
            resolved.name,
            hub_source_label(&resolved.source)
        );
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_hub_token(action: &HubTokenCmd, want_json: bool) -> CliResult<ExitCode> {
    let HubTokenCmd::Create {
        name,
        kind,
        max_leases,
        max_minutes,
    } = action;
    let clean_name = name.trim();
    if clean_name.is_empty() {
        return Err(CliError::invalid("token name cannot be empty"));
    }
    let kind_low = kind.trim().to_ascii_lowercase();
    if !matches!(kind_low.as_str(), "user" | "admin" | "ci" | "agent") {
        return Err(CliError::invalid(format!(
            "unknown token kind `{kind}` (expected user, admin, ci, or agent)"
        )));
    }
    let raw_token = crate::util::token(32);
    let sha256 = crate::util::sha256_hex(&raw_token);

    let mut snippet = String::new();
    if kind_low == "agent" {
        let _ = writeln!(snippet, "[[agent]]");
        let _ = writeln!(snippet, "id = {}", toml_quote(clean_name));
        let _ = writeln!(snippet, "token_sha256 = {}", toml_quote(&sha256));
    } else {
        let is_admin = kind_low == "admin";
        let _ = writeln!(snippet, "[[token]]");
        let _ = writeln!(snippet, "name = {}", toml_quote(clean_name));
        let _ = writeln!(snippet, "sha256 = {}", toml_quote(&sha256));
        let _ = writeln!(snippet, "admin = {is_admin}");
        let _ = writeln!(snippet, "role = {}", toml_quote(&kind_low));
        if let Some(ml) = max_leases {
            let _ = writeln!(snippet, "max_leases = {ml}");
        }
        if let Some(mm) = max_minutes {
            let _ = writeln!(snippet, "max_minutes = {mm}");
        }
    }

    if want_json {
        print_json(&json!({
            "name": clean_name,
            "kind": kind_low,
            "token": raw_token,
            "sha256": sha256,
            "toml": snippet,
        }))?;
    } else {
        println!("token (save now — never stored in plaintext):");
        println!("  {raw_token}");
        println!("sha256:");
        println!("  {sha256}");
        println!("\nAdd to hub.toml:\n{snippet}");
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_hub_agents(conn: &Conn) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    let st = client.status().await?;
    let devs = client.devices().await.unwrap_or_default();

    if conn.json {
        let items: Vec<_> = st
            .agents
            .iter()
            .map(|a| {
                let total = devs.iter().filter(|d| d.agent == a.id).count();
                let online = devs.iter().filter(|d| d.agent == a.id && d.online).count();
                json!({
                    "id": a.id,
                    "hostname": a.hostname,
                    "version": a.version,
                    "agent_device_version": a.agent_device_version,
                    "capabilities": a.capabilities,
                    "drained": a.drained,
                    "drain_note": a.drain_note,
                    "devices": total,
                    "online_devices": online,
                })
            })
            .collect();
        print_json(&items)?;
        return Ok(ExitCode::SUCCESS);
    }

    if st.agents.is_empty() {
        println!("no agents connected");
        return Ok(ExitCode::SUCCESS);
    }

    println!(
        "{:<18} {:<24} {:<8} {:<10} {:<9} {:<24} STATUS",
        "AGENT", "HOSTNAME", "VERSION", "AGENT-DEV", "DEVICES", "CAPABILITIES"
    );
    for a in &st.agents {
        let total = devs.iter().filter(|d| d.agent == a.id).count();
        let online = devs.iter().filter(|d| d.agent == a.id && d.online).count();
        let mut caps = Vec::new();
        if a.capabilities.adb {
            caps.push("adb");
        }
        if a.capabilities.agent_device {
            caps.push("ad");
        }
        if a.capabilities.stream {
            caps.push("stream");
        }
        if a.capabilities.mjpeg {
            caps.push("mjpeg");
        }
        if a.capabilities.screenshot {
            caps.push("shot");
        }
        let caps_str = if caps.is_empty() {
            "-".to_string()
        } else {
            caps.join(",")
        };
        let status = if a.drained {
            match a.drain_note.as_deref() {
                Some(note) if !note.is_empty() => format!("DRAINED ({note})"),
                _ => "DRAINED".into(),
            }
        } else {
            "active".into()
        };
        println!(
            "{:<18} {:<24} {:<8} {:<10} {:<9} {caps_str:<24} {status}",
            a.id,
            a.hostname.chars().take(24).collect::<String>(),
            a.version.as_deref().unwrap_or("-"),
            a.agent_device_version.as_deref().unwrap_or("-"),
            format!("{online}/{total}"),
        );
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_hub_drain(conn: &Conn, id: &str, note: Option<&str>) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    client.drain_agent(id, note).await?;
    if conn.json {
        print_json(&json!({ "ok": true, "agent": id, "drained": true, "note": note }))?;
    } else if let Some(n) = note.filter(|s| !s.trim().is_empty()) {
        println!("drained agent `{id}` ({n})");
    } else {
        println!("drained agent `{id}`");
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_hub_undrain(conn: &Conn, id: &str) -> CliResult<ExitCode> {
    let client = resolve_client(conn).await?;
    client.undrain_agent(id).await?;
    if conn.json {
        print_json(&json!({ "ok": true, "agent": id, "drained": false }))?;
    } else {
        println!("undrained agent `{id}`");
    }
    Ok(ExitCode::SUCCESS)
}

async fn cmd_agent(conn: &Conn, action: AgentCmd) -> CliResult<ExitCode> {
    let want_json = conn.json;
    match action {
        AgentCmd::Run { config } => {
            let cfg_path = match config {
                Some(c) => c,
                None => match local::agent_config_path() {
                    Ok(p) if p.exists() => p.display().to_string(),
                    _ => "/etc/farm/agent.toml".to_string(),
                },
            };
            crate::agent::run(&cfg_path).await?;
            Ok(ExitCode::SUCCESS)
        }
        AgentCmd::Join(args) => cmd_agent_join(conn, args),
        AgentCmd::Leave { keep_config } => cmd_agent_leave(keep_config, want_json),
        AgentCmd::Status => cmd_agent_status(want_json),
        AgentCmd::Install { config } => cmd_agent_install(config, want_json),
        AgentCmd::Uninstall => cmd_agent_uninstall(want_json),
    }
}

fn cmd_agent_join(conn: &Conn, args: AgentJoinArgs) -> CliResult<ExitCode> {
    let hub_url = validate_agent_hub_url(&args.url)?;
    let agent_id = args
        .id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(detect_hostname, str::to_string);

    let explicit_drivers = args.android || args.android_emu || args.ios || args.ios_sim;
    let (enable_android, enable_android_emu, enable_ios, enable_ios_sim) = if explicit_drivers {
        (
            args.android && !args.no_android,
            args.android_emu,
            args.ios,
            args.ios_sim,
        )
    } else {
        (
            !args.no_android,
            !args.no_android,
            cfg!(target_os = "macos"),
            cfg!(target_os = "macos"),
        )
    };

    let (token_file_path, token_command) = if let Some(tf) = args.token_file.filter(|s| !s.trim().is_empty()) {
        (Some(PathBuf::from(tf)), None)
    } else if let Some(cmd) = args.token_command.filter(|c| !c.is_empty()) {
        (None, Some(cmd))
    } else if args.token_stdin {
        let raw = read_token_from_stdin()?;
        if args.dry_run {
            let preview = crate::util::config_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join("tokens")
                .join(format!("agent-{agent_id}.token"));
            (Some(preview), None)
        } else {
            (Some(local::write_agent_token_file(&agent_id, &raw)?), None)
        }
    } else if let Some(raw) = conn.token.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        if args.dry_run {
            let preview = crate::util::config_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join("tokens")
                .join(format!("agent-{agent_id}.token"));
            (Some(preview), None)
        } else {
            (Some(local::write_agent_token_file(&agent_id, raw)?), None)
        }
    } else if args.dry_run {
        (None, None)
    } else {
        return Err(CliError::invalid(
            "agent join requires --token-file, --token-command, --token-stdin, or --token",
        ));
    };

    let out_path = match args.output {
        Some(p) => p,
        None => local::agent_config_path()?,
    };
    let rendered = local::render_agent_config_toml(
        &hub_url,
        &agent_id,
        token_file_path.as_deref(),
        token_command.as_deref(),
        enable_android,
        enable_android_emu,
        enable_ios,
        enable_ios_sim,
    );

    if args.dry_run {
        if conn.json {
            print_json(&json!({
                "dry_run": true,
                "agent_id": agent_id,
                "config_path": out_path.display().to_string(),
                "token_file": token_file_path.as_ref().map(|p| p.display().to_string()),
                "install": args.install,
                "toml": rendered,
            }))?;
        } else {
            println!("# dry-run: would write {}\n{rendered}", out_path.display());
        }
        return Ok(ExitCode::SUCCESS);
    }

    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| CliError::internal(format!("create {}: {e}", parent.display())))?;
    }
    std::fs::write(&out_path, &rendered)
        .map_err(|e| CliError::internal(format!("write {}: {e}", out_path.display())))?;

    let service_path = if args.install {
        Some(local::install_agent_service(&out_path)?)
    } else {
        None
    };

    if conn.json {
        print_json(&json!({
            "agent_id": agent_id,
            "config_path": out_path.display().to_string(),
            "token_file": token_file_path.as_ref().map(|p| p.display().to_string()),
            "service_path": service_path.as_ref().map(|p| p.display().to_string()),
        }))?;
    } else {
        println!("wrote agent config: {}", out_path.display());
        if let Some(tf) = &token_file_path {
            println!("  token file: {}", tf.display());
        }
        if let Some(svc) = &service_path {
            println!("  installed service: {}", svc.display());
        } else {
            println!("  run in foreground: farm agent run --config {}", out_path.display());
            println!(
                "  or install service: farm agent install --config {}",
                out_path.display()
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_agent_leave(keep_config: bool, want_json: bool) -> CliResult<ExitCode> {
    let service_removed = local::uninstall_agent_service()?;
    let cfg_path = local::agent_config_path()?;
    let config_removed = if !keep_config && cfg_path.exists() {
        std::fs::remove_file(&cfg_path)
            .map_err(|e| CliError::internal(format!("remove {}: {e}", cfg_path.display())))?;
        true
    } else {
        false
    };
    if want_json {
        print_json(&json!({
            "service_removed": service_removed,
            "config_removed": config_removed,
            "config_path": cfg_path.display().to_string(),
        }))?;
    } else {
        println!("agent leave complete: service_removed={service_removed}  config_removed={config_removed}");
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_agent_status(want_json: bool) -> CliResult<ExitCode> {
    let st = local::agent_service_status();
    if want_json {
        print_json(&st)?;
    } else {
        println!(
            "installed={}  running={}  pid={}  config={}  service={}",
            st.installed,
            st.running,
            st.pid.map_or_else(|| "-".into(), |p| p.to_string()),
            st.config_path.as_deref().unwrap_or("-"),
            st.service_path.as_deref().unwrap_or("-"),
        );
        if let Some(log) = &st.log_file {
            println!("  log={log}");
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_agent_install(config: Option<PathBuf>, want_json: bool) -> CliResult<ExitCode> {
    let cfg_path = match config {
        Some(p) => p,
        None => local::agent_config_path()?,
    };
    if !cfg_path.exists() {
        return Err(CliError::invalid(format!(
            "agent config {} does not exist (run `farm agent join` first)",
            cfg_path.display()
        )));
    }
    let svc = local::install_agent_service(&cfg_path)?;
    if want_json {
        print_json(&json!({
            "installed": svc.display().to_string(),
            "config": cfg_path.display().to_string(),
        }))?;
    } else {
        println!("installed host agent service: {}", svc.display());
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_agent_uninstall(want_json: bool) -> CliResult<ExitCode> {
    let removed = local::uninstall_agent_service()?;
    if want_json {
        print_json(&json!({ "removed": removed }))?;
    } else if removed {
        println!("uninstalled host agent service");
    } else {
        println!("no host agent service installed");
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_config(action: &ConfigCmd, want_json: bool) -> CliResult<ExitCode> {
    match action {
        ConfigCmd::Show => {
            let cfg = load_config_strict()?;
            let masked = masked_config_json(&cfg);
            if want_json {
                print_json(&masked)?;
            } else {
                if let Some(p) = config_path() {
                    println!("# {}", p.display());
                }
                let pretty = serde_json::to_string_pretty(&masked).map_err(|e| CliError::internal(e.to_string()))?;
                println!("{pretty}");
            }
            Ok(ExitCode::SUCCESS)
        }
        ConfigCmd::Path => {
            let p = config_path()
                .ok_or_else(|| CliError::internal("cannot determine config path (HOME/XDG_CONFIG_HOME not set)"))?;
            if want_json {
                print_json(&json!({ "path": p.display().to_string(), "exists": p.exists() }))?;
            } else {
                println!("{}", p.display());
            }
            Ok(ExitCode::SUCCESS)
        }
        ConfigCmd::Set { key, value } => {
            let mut cfg = load_config_strict()?;
            let val = value.trim();
            match key.trim() {
                "theme" => {
                    let low = val.to_ascii_lowercase();
                    if !matches!(low.as_str(), "dark" | "light" | "auto") {
                        return Err(CliError::invalid(format!(
                            "invalid theme `{value}` (expected dark, light, or auto)"
                        )));
                    }
                    cfg.theme = Some(low);
                }
                "refresh_secs" => {
                    let secs: u64 =
                        val.parse().ok().filter(|n| *n >= 1).ok_or_else(|| {
                            CliError::invalid(format!("invalid refresh_secs `{value}` (expected >= 1)"))
                        })?;
                    cfg.refresh_secs = Some(secs);
                }
                "default_minutes" => {
                    let mins: u32 = val.parse().ok().filter(|n| *n >= 1).ok_or_else(|| {
                        CliError::invalid(format!("invalid default_minutes `{value}` (expected >= 1)"))
                    })?;
                    cfg.default_minutes = Some(mins);
                }
                "current" => {
                    if !val.eq_ignore_ascii_case("local") && !cfg.hubs.contains_key(val) {
                        return Err(profile_not_found(val));
                    }
                    cfg.current = Some(if val.eq_ignore_ascii_case("local") {
                        "local".to_string()
                    } else {
                        val.to_string()
                    });
                }
                other => {
                    return Err(CliError::invalid(format!(
                        "unknown config key `{other}` (supported: theme, refresh_secs, default_minutes, current)"
                    )));
                }
            }
            let saved = save_config(&cfg)?;
            if want_json {
                print_json(&json!({
                    "key": key.trim(),
                    "value": val,
                    "config_path": saved.display().to_string(),
                }))?;
            } else {
                println!("set {} = {val}", key.trim());
            }
            Ok(ExitCode::SUCCESS)
        }
        ConfigCmd::Unset { key } => {
            let mut cfg = load_config_strict()?;
            match key.trim() {
                "theme" => cfg.theme = None,
                "refresh_secs" => cfg.refresh_secs = None,
                "default_minutes" => cfg.default_minutes = None,
                "current" => cfg.current = None,
                other => {
                    return Err(CliError::invalid(format!(
                        "unknown config key `{other}` (supported: theme, refresh_secs, default_minutes, current)"
                    )));
                }
            }
            let saved = save_config(&cfg)?;
            if want_json {
                print_json(&json!({
                    "unset": key.trim(),
                    "config_path": saved.display().to_string(),
                }))?;
            } else {
                println!("unset {}", key.trim());
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{CommandFactory as _, Parser};

    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        _conn: Conn,
        #[command(subcommand)]
        cmd: Cmd,
    }

    #[derive(Parser)]
    struct FullCli {
        #[command(flatten)]
        _conn: Conn,
        #[command(subcommand)]
        top: TestTop,
    }

    #[derive(Subcommand)]
    enum TestTop {
        #[command(args_conflicts_with_subcommands = true)]
        Hub {
            #[arg(short, long)]
            config: Option<String>,
            #[command(subcommand)]
            action: Option<HubCmd>,
        },
        #[command(args_conflicts_with_subcommands = true)]
        Agent {
            #[arg(short, long)]
            config: Option<String>,
            #[command(subcommand)]
            action: Option<AgentCmd>,
        },
        #[command(flatten)]
        Client(Box<Cmd>),
    }

    fn parse_args(argv: &[&str]) -> Cmd {
        match TestCli::try_parse_from(argv) {
            Ok(parsed) => parsed.cmd,
            Err(e) => panic!("failed to parse {argv:?}: {e}"),
        }
    }

    #[test]
    fn cli_command_tree_has_no_clap_conflicts() {
        TestCli::command().debug_assert();
        FullCli::command().debug_assert();
    }

    #[test]
    fn multi_hub_and_agent_subcommands_parse_cleanly() {
        // Backwards-compatible hub & agent --config forms
        let parsed = FullCli::try_parse_from(["farm", "hub", "--config", "/etc/farm/hub.toml"]).unwrap();
        assert!(matches!(
            parsed.top,
            TestTop::Hub {
                config: Some(ref c),
                action: None
            } if c == "/etc/farm/hub.toml"
        ));
        let parsed = FullCli::try_parse_from(["farm", "agent", "--config", "/etc/farm/agent.toml"]).unwrap();
        assert!(matches!(
            parsed.top,
            TestTop::Agent {
                config: Some(ref c),
                action: None
            } if c == "/etc/farm/agent.toml"
        ));

        // New hub subcommands (including `add` alias and `list` alias)
        assert!(matches!(
            FullCli::try_parse_from([
                "farm",
                "hub",
                "add",
                "https://farm.example.ts.net",
                "--name",
                "office",
                "--token",
                "tok",
                "--no-verify"
            ])
            .unwrap()
            .top,
            TestTop::Hub {
                action: Some(HubCmd::Join(_)),
                ..
            }
        ));
        assert!(matches!(
            FullCli::try_parse_from(["farm", "hub", "list", "--probe"]).unwrap().top,
            TestTop::Hub {
                action: Some(HubCmd::Ls { probe: true }),
                ..
            }
        ));
        assert!(matches!(
            FullCli::try_parse_from(["farm", "hub", "drain", "agent-1", "--note", "maintenance"])
                .unwrap()
                .top,
            TestTop::Hub {
                action: Some(HubCmd::Drain { ref id, note: Some(ref n) }),
                ..
            } if id == "agent-1" && n == "maintenance"
        ));
        assert!(matches!(
            FullCli::try_parse_from(["farm", "hub", "undrain", "agent-1"])
                .unwrap()
                .top,
            TestTop::Hub {
                action: Some(HubCmd::Undrain { ref id }),
                ..
            } if id == "agent-1"
        ));
        assert!(matches!(
            FullCli::try_parse_from(["farm", "hub", "token", "create", "--name", "lab-mac", "--kind", "agent"])
                .unwrap()
                .top,
            TestTop::Hub {
                action: Some(HubCmd::Token {
                    action: HubTokenCmd::Create { .. }
                }),
                ..
            }
        ));

        // Top-level shortcuts
        assert!(matches!(
            parse_args(&[
                "farm",
                "join",
                "https://farm.example.ts.net",
                "--as-agent",
                "--id",
                "lab-mac",
                "--token-stdin",
                "--install"
            ]),
            Cmd::Join(JoinArgs {
                as_agent: true,
                install: true,
                ..
            })
        ));
        assert!(matches!(
            parse_args(&["farm", "use", "office"]),
            Cmd::Use { ref target } if target == "office"
        ));
        assert!(matches!(
            parse_args(&["farm", "leave", "office", "--remove"]),
            Cmd::Leave {
                name: Some(ref n),
                remove: true,
                agent: false,
                ..
            } if n == "office"
        ));
        assert!(matches!(
            parse_args(&["farm", "hubs", "--probe"]),
            Cmd::Hubs { probe: true }
        ));
        assert!(matches!(
            parse_args(&["farm", "config", "set", "theme", "dark"]),
            Cmd::Config {
                action: ConfigCmd::Set { ref key, ref value }
            } if key == "theme" && value == "dark"
        ));
    }

    #[test]
    fn simctl_and_adb_accept_with_or_without_double_dash_and_preserve_flags() {
        let Cmd::Simctl { lease, args } = parse_args(&["farm", "simctl", "io", "booted", "screenshot", "out.png"])
        else {
            panic!("expected Cmd::Simctl");
        };
        assert_eq!(lease, None);
        assert_eq!(args, vec!["io", "booted", "screenshot", "out.png"]);

        let Cmd::Simctl { lease, args } = parse_args(&[
            "farm",
            "simctl",
            "--lease",
            "foo",
            "io",
            "booted",
            "screenshot",
            "out.png",
        ]) else {
            panic!("expected Cmd::Simctl");
        };
        assert_eq!(lease.as_deref(), Some("foo"));
        assert_eq!(args, vec!["io", "booted", "screenshot", "out.png"]);

        let Cmd::Simctl { lease, args } = parse_args(&["farm", "simctl", "--", "--set", "/tmp", "boot", "UDID"]) else {
            panic!("expected Cmd::Simctl");
        };
        assert_eq!(lease, None);
        assert_eq!(args, vec!["--set", "/tmp", "boot", "UDID"]);

        let Cmd::Simctl { lease, args } = parse_args(&["farm", "simctl", "--set", "/tmp", "boot", "UDID"]) else {
            panic!("expected Cmd::Simctl");
        };
        assert_eq!(lease, None);
        assert_eq!(args, vec!["--set", "/tmp", "boot", "UDID"]);

        let Cmd::Adb { lease, args } = parse_args(&["farm", "adb", "shell", "getprop", "ro.build.version.release"])
        else {
            panic!("expected Cmd::Adb");
        };
        assert_eq!(lease, None);
        assert_eq!(args, vec!["shell", "getprop", "ro.build.version.release"]);

        let Cmd::Adb { lease, args } = parse_args(&["farm", "adb", "--lease", "bar", "--", "-s", "other", "shell"])
        else {
            panic!("expected Cmd::Adb");
        };
        assert_eq!(lease.as_deref(), Some("bar"));
        assert_eq!(args, vec!["-s", "other", "shell"]);

        let Cmd::Adb { lease, args } = parse_args(&["farm", "adb", "-P", "5037", "shell", "id"]) else {
            panic!("expected Cmd::Adb");
        };
        assert_eq!(lease, None);
        assert_eq!(args, vec!["-P", "5037", "shell", "id"]);
    }

    #[test]
    fn new_agent_cli_subcommands_and_flags_parse_cleanly() {
        let Cmd::Ad { lease, args } = parse_args(&["farm", "ad", "--lease", "l-1", "--", "snapshot", "--json"]) else {
            panic!("expected Cmd::Ad");
        };
        assert_eq!(lease.as_deref(), Some("l-1"));
        assert_eq!(args, vec!["snapshot", "--json"]);

        let Cmd::Logs { lease, lines, filter } =
            parse_args(&["farm", "logs", "--lease", "l-2", "-n", "50", "--filter", "crash"])
        else {
            panic!("expected Cmd::Logs");
        };
        assert_eq!(lease.as_deref(), Some("l-2"));
        assert_eq!(lines, 50);
        assert_eq!(filter.as_deref(), Some("crash"));

        let Cmd::Install { lease, path } = parse_args(&["farm", "install", "/tmp/app.apk"]) else {
            panic!("expected Cmd::Install");
        };
        assert_eq!(lease, None);
        assert_eq!(path, PathBuf::from("/tmp/app.apk"));

        let Cmd::Open { lease, url } = parse_args(&["farm", "open", "--lease", "l-3", "https://example.com"]) else {
            panic!("expected Cmd::Open");
        };
        assert_eq!(lease.as_deref(), Some("l-3"));
        assert_eq!(url, "https://example.com");

        assert!(matches!(
            parse_args(&["farm", "screenshot", "-o", "s.png"]),
            Cmd::Screenshot { target: None, ref out, .. } if out == "s.png"
        ));
        assert!(matches!(parse_args(&["farm", "env"]), Cmd::Env { id: None }));
        assert!(matches!(
            parse_args(&["farm", "setup", "--target", "antigravity", "--install-mcp", "--dry-run"]),
            Cmd::Setup { ref target, dry_run: true, install_mcp: true } if target == &[SetupTarget::Antigravity]
        ));
        let Cmd::Lease(l_args) = parse_args(&["farm", "lease", "-p", "android", "--exclude", "dev-1,dev-2"]) else {
            panic!("expected Cmd::Lease");
        };
        assert_eq!(l_args.sel.exclude, vec!["dev-1", "dev-2"]);
        let Cmd::Run(r_args) = parse_args(&["farm", "run", "-p", "ios", "--exclude", "dev-9", "--", "echo", "ok"])
        else {
            panic!("expected Cmd::Run");
        };
        assert_eq!(r_args.sel.exclude, vec!["dev-9"]);
    }

    #[test]
    fn lease_env_map_exports_farm_hub_and_never_leaks_remote_host_props() {
        use crate::proto::{Access, DeviceCapabilities, DeviceInfo, DeviceState};

        let mut android_props = BTreeMap::new();
        android_props.insert("adb_server_port".into(), "5038".into());
        let android_dev = DeviceView {
            info: DeviceInfo {
                id: "android-emu-1".into(),
                platform: Platform::Android,
                kind: DeviceKind::Virtual,
                driver: Some(DriverKind::AndroidEmulator),
                serial: "emulator-5586".into(),
                model: "Pixel 9".into(),
                name: "Pixel_9".into(),
                os_version: "15".into(),
                class: Some("phone".into()),
                state: DeviceState::Ready,
                detail: None,
                tags: Vec::new(),
                capabilities: DeviceCapabilities::default(),
                props: android_props,
            },
            agent: "agent-1".into(),
            online: true,
            disabled: false,
            adb_port: Some(15001),
            leased_by: None,
            lease_id: None,
            lease_expires_at: None,
            lease_created_at: None,
            lease_purpose: None,
            agent_device_version: None,
        };
        let remote_lease = LeaseView {
            id: "l-rem".into(),
            device_id: "android-emu-1".into(),
            platform: Platform::Android,
            device_name: "Pixel_9".into(),
            principal: "alice".into(),
            purpose: None,
            run_id: None,
            label: None,
            created_at: 1,
            expires_at: 61,
            ended_at: None,
            end_reason: None,
            sticky_hit: false,
            access: Some(Access {
                adb: Some("farm.example.com:15001".into()),
                device_selector: Some("farm.example.com:15001".into()),
                ..Access::default()
            }),
        };
        let remote_env = lease_env_map(&remote_lease, Some(&android_dev), Some("https://farm.example.com/"));
        assert_eq!(
            remote_env.get("FARM_HUB").map(String::as_str),
            Some("https://farm.example.com")
        );
        assert_eq!(
            remote_env.get("ANDROID_SERIAL").map(String::as_str),
            Some("farm.example.com:15001")
        );
        assert!(!remote_env.contains_key("ANDROID_ADB_SERVER_PORT"));

        // Local loopback non-bridge Android emulator DOES export ANDROID_ADB_SERVER_PORT.
        let local_emu_lease = LeaseView {
            access: Some(Access {
                adb: None,
                device_selector: Some("emulator-5586".into()),
                ..Access::default()
            }),
            ..remote_lease
        };
        let local_env = lease_env_map(&local_emu_lease, Some(&android_dev), Some("http://127.0.0.1:8780"));
        assert_eq!(
            local_env.get("FARM_HUB").map(String::as_str),
            Some("http://127.0.0.1:8780")
        );
        assert_eq!(
            local_env.get("ANDROID_ADB_SERVER_PORT").map(String::as_str),
            Some("5038")
        );

        // Remote iOS Simulator NEVER leaks remote SIMCTL_DEVICE_SET; local loopback DOES.
        let mut sim_props = BTreeMap::new();
        sim_props.insert("simctl_device_set".into(), "/Users/host/Library/set".into());
        let sim_dev = DeviceView {
            info: DeviceInfo {
                id: "ios-sim-1".into(),
                platform: Platform::Ios,
                kind: DeviceKind::Virtual,
                driver: Some(DriverKind::IosSimulator),
                serial: "11111111-1111-4111-8111-111111111111".into(),
                model: "iPhone 16".into(),
                name: "iPhone 16".into(),
                os_version: "18.5".into(),
                class: Some("phone".into()),
                state: DeviceState::Ready,
                detail: None,
                tags: Vec::new(),
                capabilities: DeviceCapabilities::default(),
                props: sim_props,
            },
            ..android_dev
        };
        let sim_lease = LeaseView {
            id: "l-ios".into(),
            device_id: "ios-sim-1".into(),
            platform: Platform::Ios,
            device_name: "iPhone 16".into(),
            access: Some(Access {
                device_selector: Some("11111111-1111-4111-8111-111111111111".into()),
                ..Access::default()
            }),
            ..local_emu_lease
        };
        let remote_sim_env = lease_env_map(&sim_lease, Some(&sim_dev), Some("https://farm.example.com"));
        assert!(!remote_sim_env.contains_key("SIMCTL_DEVICE_SET"));
        let local_sim_env = lease_env_map(&sim_lease, Some(&sim_dev), Some("http://127.0.0.1:8780"));
        assert_eq!(
            local_sim_env.get("SIMCTL_DEVICE_SET").map(String::as_str),
            Some("/Users/host/Library/set")
        );
    }
}

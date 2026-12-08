//! Safe guarded `simctl` and `adb` passthrough wrappers for active leases.
//!
//! Ensures AI agents and scripts can invoke standard Apple/Android device tools
//! scoped strictly to their leased device without escaping to other devices,
//! wiping shared state, or killing shared servers.

use std::fmt;
use std::process::{ExitCode, Stdio};

use anyhow::Context as _;

use crate::agent::runner::{CommandOutput, CommandRunner, CommandSpec};

/// Refusal error produced when caller arguments attempt a blocked or unsafe operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PassthroughError {
    pub code: &'static str,
    pub message: String,
}

impl PassthroughError {
    fn blocked(msg: impl Into<String>) -> Self {
        Self {
            code: "PASSTHROUGH_BLOCKED",
            message: msg.into(),
        }
    }

    fn invalid(msg: impl Into<String>) -> Self {
        Self {
            code: "INVALID_REQUEST",
            message: msg.into(),
        }
    }
}

impl fmt::Display for PassthroughError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for PassthroughError {}

/// Returns true if `s` looks like a standard 36-char UUID (`8-4-4-4-12` hex digits).
fn looks_like_udid(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (idx, b) in bytes.iter().enumerate() {
        let is_dash = matches!(idx, 8 | 13 | 18 | 23);
        if (is_dash && *b != b'-') || (!is_dash && !b.is_ascii_hexdigit()) {
            return false;
        }
    }
    true
}

const SIMCTL_BLOCKED_SUBCOMMANDS: &[&str] = &[
    "create",
    "clone",
    "delete",
    "erase",
    "pair",
    "unpair",
    "pair_activate",
    "runtime",
    "upgrade",
    "list",
];

/// Subcommands whose own options may precede the `<device>` positional argument.
fn simctl_option_prefixes(subcmd: &str) -> &'static [&'static str] {
    match subcmd {
        "launch" => &[
            "--console",
            "--console-pty",
            "--terminate-running-process",
            "--wait-for-debugger",
            "--stdout",
            "--stderr",
        ],
        "spawn" => &["--standalone"],
        "bootstatus" => &["-b", "-d"],
        _ => &[],
    }
}

/// Build safe arguments to pass to `xcrun simctl ...` scoped strictly to `udid`.
///
/// Blocks `--set` / `--profiles` overrides, destructive or cross-device subcommands
/// (`create`, `clone`, `delete`, `erase`, `pair`, `unpair`, `runtime`, `list`),
/// `shutdown all` / `boot all` / `booted`, and targeting any other simulator UDID.
/// Automatically injects `--set <device_set>` when isolated and targets `udid`.
pub fn build_simctl_args(
    udid: &str,
    device_set: Option<&str>,
    user_args: &[String],
) -> Result<Vec<String>, PassthroughError> {
    let udid = udid.trim();
    if udid.is_empty() {
        return Err(PassthroughError::invalid("simulator UDID is empty"));
    }
    if user_args.is_empty() {
        return Err(PassthroughError::invalid("expected a simctl subcommand after `--`"));
    }

    // Reject global flag overrides or `--` smuggling before the subcommand.
    let first = user_args[0].as_str();
    if first == "--set" || first.starts_with("--set=") || first == "--profiles" || first.starts_with("--profiles=") {
        return Err(PassthroughError::blocked(
            "`--set` and `--profiles` overrides are blocked; farm manages the simulator device set",
        ));
    }
    if first.starts_with('-') {
        return Err(PassthroughError::blocked(format!(
            "global simctl flag `{first}` before subcommand is not allowed"
        )));
    }

    let subcmd = first.to_ascii_lowercase();
    if SIMCTL_BLOCKED_SUBCOMMANDS.contains(&subcmd.as_str()) {
        return Err(PassthroughError::blocked(format!(
            "simctl subcommand `{first}` is blocked to protect shared simulators"
        )));
    }

    let rest = &user_args[1..];

    // Check every argument for `--set` smuggling or foreign UDIDs.
    for arg in rest {
        if arg == "--set" || arg.starts_with("--set=") {
            return Err(PassthroughError::blocked(
                "`--set` override is not allowed in simctl arguments",
            ));
        }
        if looks_like_udid(arg) && !arg.eq_ignore_ascii_case(udid) {
            return Err(PassthroughError::blocked(format!(
                "targeting simulator UDID `{arg}` is blocked (lease owns `{udid}`)"
            )));
        }
    }

    // Explicitly block `shutdown all` / `boot all` / `booted` anywhere in boot/shutdown.
    if matches!(subcmd.as_str(), "shutdown" | "boot") {
        for arg in rest {
            if arg.eq_ignore_ascii_case("all") || arg.eq_ignore_ascii_case("booted") {
                return Err(PassthroughError::blocked(format!(
                    "`simctl {first} {arg}` is blocked; target only the leased device"
                )));
            }
        }
    }

    // Determine where `<device>` belongs in `rest` (after subcommand-specific leading flags).
    let allowed_opts = simctl_option_prefixes(&subcmd);
    let mut insert_idx = 0;
    while insert_idx < rest.len() {
        let tok = rest[insert_idx].as_str();
        if tok == "--" {
            return Err(PassthroughError::blocked("`--` before device selector is not allowed"));
        }
        let matches_opt = allowed_opts
            .iter()
            .any(|opt| tok == *opt || tok.starts_with(&format!("{opt}=")));
        if matches_opt {
            insert_idx += 1;
            // `--stdout <path>` / `--stderr <path>` consume a separate value token.
            if matches!(tok, "--stdout" | "--stderr") && insert_idx < rest.len() {
                insert_idx += 1;
            }
        } else {
            break;
        }
    }

    // Check device slot token for `all` / `booted` or already-matching UDID.
    let mut skip_existing_udid = false;
    if let Some(dev_tok) = rest.get(insert_idx) {
        if dev_tok.eq_ignore_ascii_case("all") || dev_tok.eq_ignore_ascii_case("booted") {
            return Err(PassthroughError::blocked(format!(
                "device selector `{dev_tok}` is blocked; farm automatically targets `{udid}`"
            )));
        }
        if dev_tok.eq_ignore_ascii_case(udid) {
            skip_existing_udid = true;
        }
    }

    let mut out = Vec::with_capacity(user_args.len() + 4);
    if let Some(set) = device_set.map(str::trim).filter(|s| !s.is_empty()) {
        out.push("--set".into());
        out.push(set.into());
    }
    out.push(first.into());
    out.extend(rest[..insert_idx].iter().cloned());
    out.push(udid.into());
    let tail_start = if skip_existing_udid { insert_idx + 1 } else { insert_idx };
    out.extend(rest[tail_start..].iter().cloned());
    Ok(out)
}

const ADB_BLOCKED_GLOBAL_PREFIXES: &[&str] = &[
    "-s",
    "-t",
    "-d",
    "-e",
    "-H",
    "-P",
    "-L",
    "--serial",
    "--transport",
    "--usb",
    "--emulator",
    "--host",
    "--port",
];

const ADB_BLOCKED_SUBCOMMANDS: &[&str] = &[
    "kill-server",
    "start-server",
    "disconnect",
    "connect",
    "reconnect",
    "usb",
    "tcpip",
    "root",
    "unroot",
    "devices",
    "track-devices",
    "mdns",
    "pair",
    "keygen",
    "sideload",
];

const EMU_SNAPSHOT_WRITE_VERBS: &[&str] = &["save", "delete", "del", "pull", "push"];

fn is_blocked_adb_global(arg: &str) -> bool {
    ADB_BLOCKED_GLOBAL_PREFIXES.iter().any(|pref| {
        if pref.starts_with("--") {
            arg == *pref || arg.starts_with(&format!("{pref}="))
        } else {
            arg == *pref || (arg.starts_with(pref) && arg.len() > pref.len())
        }
    })
}

/// Build safe arguments to pass to `adb ...` scoped strictly to `serial` (and optional `adb_port`).
///
/// Blocks transport/server targeting flags (`-s`, `-t`, `-d`, `-e`, `-H`, `-P`, `-L`),
/// server/transport lifecycle verbs (`kill-server`, `start-server`, `connect`, `disconnect`,
/// `reconnect`, `usb`, `tcpip`, `root`, `unroot`), `emu kill`, and mutating
/// `emu avd snapshot` verbs (`save`, `delete`, `del`, `pull`, `push`).
pub fn build_adb_args(
    serial: &str,
    adb_port: Option<u16>,
    user_args: &[String],
) -> Result<Vec<String>, PassthroughError> {
    let serial = serial.trim();
    if serial.is_empty() {
        return Err(PassthroughError::invalid("adb serial is empty"));
    }
    if user_args.is_empty() {
        return Err(PassthroughError::invalid("expected an adb subcommand after `--`"));
    }

    let first = user_args[0].as_str();
    if is_blocked_adb_global(first) {
        return Err(PassthroughError::blocked(format!(
            "adb targeting/server flag `{first}` is blocked; farm selects the leased device"
        )));
    }
    if first.starts_with('-') {
        return Err(PassthroughError::blocked(format!(
            "global adb flag `{first}` before subcommand is not allowed"
        )));
    }

    let subcmd = first.to_ascii_lowercase();
    if ADB_BLOCKED_SUBCOMMANDS.contains(&subcmd.as_str()) {
        return Err(PassthroughError::blocked(format!(
            "adb subcommand `{first}` is blocked to protect shared devices and the ADB server"
        )));
    }

    if subcmd == "emu" {
        let emu_sub = user_args.get(1).map(|s| s.to_ascii_lowercase());
        if emu_sub.as_deref() == Some("kill") {
            return Err(PassthroughError::blocked(
                "`adb emu kill` is blocked; release the lease with `farm release` instead",
            ));
        }
        if emu_sub.as_deref() == Some("avd")
            && user_args.get(2).is_some_and(|s| s.eq_ignore_ascii_case("snapshot"))
            && let Some(verb) = user_args.get(3)
            && EMU_SNAPSHOT_WRITE_VERBS.contains(&verb.to_ascii_lowercase().as_str())
        {
            return Err(PassthroughError::blocked(format!(
                "`adb emu avd snapshot {verb}` is blocked; use `farm baseline` instead"
            )));
        }
    }

    let mut out = Vec::with_capacity(user_args.len() + 4);
    if let Some(port) = adb_port {
        out.push("-P".into());
        out.push(port.to_string());
    }
    out.push("-s".into());
    out.push(serial.into());
    out.extend(user_args.iter().cloned());
    Ok(out)
}

/// Execute a guarded `xcrun simctl` command with inherited stdio and return its `ExitCode`.
pub async fn exec_simctl(udid: &str, device_set: Option<&str>, user_args: &[String]) -> anyhow::Result<ExitCode> {
    let args = build_simctl_args(udid, device_set, user_args)?;
    let status = tokio::process::Command::new("xcrun")
        .arg("simctl")
        .args(&args)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
        .await
        .context("spawn xcrun simctl")?;
    Ok(ExitCode::from(status.code().unwrap_or(1) as u8))
}

/// Execute a guarded `adb` command with inherited stdio and return its `ExitCode`.
pub async fn exec_adb(serial: &str, adb_port: Option<u16>, user_args: &[String]) -> anyhow::Result<ExitCode> {
    let args = build_adb_args(serial, adb_port, user_args)?;
    let status = tokio::process::Command::new("adb")
        .args(&args)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
        .await
        .context("spawn adb")?;
    Ok(ExitCode::from(status.code().unwrap_or(1) as u8))
}

/// Execute a guarded `xcrun simctl` command via [`CommandRunner`] capturing stdout/stderr.
pub async fn run_simctl_captured(
    runner: &dyn CommandRunner,
    udid: &str,
    device_set: Option<&str>,
    user_args: &[String],
) -> anyhow::Result<CommandOutput> {
    let args = build_simctl_args(udid, device_set, user_args)?;
    let spec = CommandSpec::new("xcrun").arg("simctl").args(args);
    runner.run(spec).await
}

/// Execute a guarded `adb` command via [`CommandRunner`] capturing stdout/stderr.
pub async fn run_adb_captured(
    runner: &dyn CommandRunner,
    serial: &str,
    adb_port: Option<u16>,
    user_args: &[String],
) -> anyhow::Result<CommandOutput> {
    let args = build_adb_args(serial, adb_port, user_args)?;
    let spec = CommandSpec::new("adb").args(args);
    runner.run(spec).await
}

//! Safe guarded `simctl`, `adb`, and `agent-device` passthrough wrappers for active leases.
//!
//! Ensures AI agents and scripts can invoke standard Apple/Android device tools
//! scoped strictly to their leased device without escaping to other devices,
//! wiping shared state, or killing shared servers.

use std::fmt;
use std::process::{ExitCode, Stdio};
use std::time::Duration;

use anyhow::{Context as _, bail};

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

    fn exec_failed(msg: impl Into<String>) -> Self {
        Self {
            code: "PASSTHROUGH_EXEC_FAILED",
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

/// Returns `true` when `serial` is a TCP `host:port` ADB bridge target (rather than a direct USB/emulator serial).
pub fn is_bridge_adb_target(serial: &str) -> bool {
    serial.contains(':')
}

/// Connect the local `adb` daemon to a remote/bridged `host:port` ADB target.
///
/// Uses a 15s timeout and fails cleanly when `adb connect` exits non-zero or reports
/// connection failure text (`cannot connect`, `unable to connect`, `failed to connect`,
/// or `failed to authenticate`) on stdout/stderr.
pub async fn ensure_adb_connected(runner: &dyn CommandRunner, addr: &str) -> anyhow::Result<()> {
    let addr = addr.trim();
    if addr.is_empty() {
        bail!("adb bridge target address is empty");
    }
    let spec = CommandSpec::new("adb")
        .args(["connect", addr])
        .timeout(Duration::from_secs(15));
    let out = runner.run(spec).await.with_context(|| format!("adb connect {addr}"))?;
    let stdout = out.stdout_str();
    let stderr = out.stderr_str();
    let combined = format!("{stdout}\n{stderr}").to_ascii_lowercase();
    let failed_output = combined.contains("cannot connect")
        || combined.contains("unable to connect")
        || combined.contains("failed to connect")
        || combined.contains("failed to authenticate");
    if !out.success() || failed_output {
        let detail = [stdout.trim(), stderr.trim()]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("; ");
        if detail.is_empty() {
            bail!("adb connect {addr} failed (exit {})", out.status);
        }
        bail!("adb connect {addr} failed: {detail}");
    }
    Ok(())
}

/// Best-effort `adb disconnect <addr>` (5s timeout, ignores errors) to prevent stale `offline` bridge entries.
pub async fn disconnect_adb(runner: &dyn CommandRunner, addr: &str) {
    let addr = addr.trim();
    if addr.is_empty() || !is_bridge_adb_target(addr) {
        return;
    }
    let spec = CommandSpec::new("adb")
        .args(["disconnect", addr])
        .timeout(Duration::from_secs(5));
    let _ = runner.run(spec).await;
}

const AD_BLOCKED_SUBCOMMANDS: &[&str] = &[
    "connect",
    "disconnect",
    "daemon",
    "proxy",
    "serve",
    "doctor",
    "setup",
    "upgrade",
];

const AD_BLOCKED_LONG_FLAGS: &[&str] = &[
    "--daemon-base-url",
    "--daemon-auth-token",
    "--session",
    "--state-dir",
    "--udid",
    "--serial",
    "--device",
    "--ios-simulator-device-set",
    "--platform",
];

const AD_BLOCKED_SHORT_FLAGS: &[&str] = &["-s", "-u"];

fn is_blocked_ad_flag(arg: &str) -> bool {
    let low = arg.to_ascii_lowercase();
    if AD_BLOCKED_LONG_FLAGS
        .iter()
        .any(|flag| low == *flag || low.strip_prefix(flag).is_some_and(|rest| rest.starts_with('=')))
    {
        return true;
    }
    AD_BLOCKED_SHORT_FLAGS.iter().any(|flag| {
        arg == *flag
            || arg.strip_prefix(flag).is_some_and(|rest| rest.starts_with('='))
            || (!arg.starts_with("--") && arg.starts_with(flag) && arg.len() > flag.len())
    })
}

/// Build safe arguments to pass to `agent-device ...` scoped strictly to `lease_id` and `state_dir`.
///
/// Rejects empty arguments, meta/proxy-escape subcommands (`connect`, `disconnect`, `daemon`,
/// `proxy`, `serve`, `doctor`, `setup`, `upgrade`), and target/auth override flags anywhere before
/// `--`. Injects `["--session", "farm-<lease_id>", "--state-dir", state_dir]` before the user's
/// subcommand and arguments.
pub fn build_ad_args(lease_id: &str, state_dir: &str, user_args: &[String]) -> Result<Vec<String>, PassthroughError> {
    let lease_id = lease_id.trim();
    if lease_id.is_empty() {
        return Err(PassthroughError::invalid("lease id is empty"));
    }
    let state_dir = state_dir.trim();
    if state_dir.is_empty() {
        return Err(PassthroughError::invalid("agent-device state directory is empty"));
    }
    if user_args.is_empty() {
        return Err(PassthroughError::invalid(
            "expected an agent-device subcommand after `--`",
        ));
    }

    let first = user_args[0].as_str();
    if is_blocked_ad_flag(first) {
        return Err(PassthroughError::blocked(format!(
            "agent-device flag `{first}` is blocked; farm manages session, state dir, device targeting, and auth"
        )));
    }
    if first == "--" {
        return Err(PassthroughError::blocked(
            "`--` before agent-device subcommand is not allowed",
        ));
    }
    if first.starts_with('-') {
        return Err(PassthroughError::blocked(format!(
            "global agent-device flag `{first}` before subcommand is not allowed"
        )));
    }

    let subcmd = first.to_ascii_lowercase();
    if AD_BLOCKED_SUBCOMMANDS.contains(&subcmd.as_str()) {
        return Err(PassthroughError::blocked(format!(
            "agent-device subcommand `{first}` is blocked to protect shared hosts and proxy sessions"
        )));
    }

    for arg in &user_args[1..] {
        if arg == "--" {
            break;
        }
        if is_blocked_ad_flag(arg) {
            return Err(PassthroughError::blocked(format!(
                "agent-device flag `{arg}` is blocked; farm manages session, state dir, device targeting, and auth"
            )));
        }
    }

    let mut out = Vec::with_capacity(user_args.len() + 4);
    out.push("--session".into());
    out.push(format!("farm-{lease_id}"));
    out.push("--state-dir".into());
    out.push(state_dir.into());
    out.extend(user_args.iter().cloned());
    Ok(out)
}

/// Execute a guarded `agent-device` command with inherited stdio and return its `ExitCode`.
pub async fn exec_ad(
    lease_id: &str,
    state_dir: &str,
    base_url: &str,
    auth_token: &str,
    user_args: &[String],
) -> anyhow::Result<ExitCode> {
    let base_url = base_url.trim();
    if base_url.is_empty() {
        return Err(PassthroughError::invalid("agent-device base URL is empty").into());
    }
    let auth_token = auth_token.trim();
    if auth_token.is_empty() {
        return Err(PassthroughError::invalid("agent-device auth token is empty").into());
    }
    let args = build_ad_args(lease_id, state_dir, user_args)?;
    let _ = tokio::fs::create_dir_all(state_dir).await;
    let status = tokio::process::Command::new("agent-device")
        .args(&args)
        .env("AGENT_DEVICE_DAEMON_BASE_URL", base_url)
        .env("AGENT_DEVICE_DAEMON_AUTH_TOKEN", auth_token)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
        .await
        .context("spawn agent-device")?;
    Ok(ExitCode::from(status.code().unwrap_or(1) as u8))
}

/// Execute a guarded `agent-device` command via [`CommandRunner`] capturing stdout/stderr (180s timeout).
pub async fn run_ad_captured(
    runner: &dyn CommandRunner,
    lease_id: &str,
    state_dir: &str,
    base_url: &str,
    auth_token: &str,
    user_args: &[String],
) -> Result<CommandOutput, PassthroughError> {
    let base_url = base_url.trim();
    if base_url.is_empty() {
        return Err(PassthroughError::invalid("agent-device base URL is empty"));
    }
    let auth_token = auth_token.trim();
    if auth_token.is_empty() {
        return Err(PassthroughError::invalid("agent-device auth token is empty"));
    }
    let args = build_ad_args(lease_id, state_dir, user_args)?;
    let spec = CommandSpec::new("agent-device")
        .args(args)
        .env("AGENT_DEVICE_DAEMON_BASE_URL", base_url)
        .env("AGENT_DEVICE_DAEMON_AUTH_TOKEN", auth_token)
        .timeout(Duration::from_secs(180));
    runner
        .run(spec)
        .await
        .map_err(|e| PassthroughError::exec_failed(format!("{e:#}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::runner::FakeRunner;

    fn sv(xs: &[&str]) -> Vec<String> {
        xs.iter().copied().map(str::to_string).collect()
    }

    #[test]
    fn bridge_target_detection() {
        assert!(is_bridge_adb_target("100.64.0.10:15001"));
        assert!(is_bridge_adb_target("farm.example.com:15001"));
        assert!(is_bridge_adb_target("[::1]:15001"));
        assert!(!is_bridge_adb_target("R5CR123456"));
        assert!(!is_bridge_adb_target("emulator-5586"));
        assert!(!is_bridge_adb_target(""));
    }

    #[test]
    fn build_ad_args_security_and_injection() {
        let ok = build_ad_args("lease-42", "/tmp/farm-ad-lease-42", &sv(&["snapshot", "-i", "--json"])).unwrap();
        assert_eq!(
            ok,
            sv(&[
                "--session",
                "farm-lease-42",
                "--state-dir",
                "/tmp/farm-ad-lease-42",
                "snapshot",
                "-i",
                "--json"
            ])
        );

        // Flags after `--` are literal positional arguments (e.g. typing `--session`).
        let literal_after_dash = build_ad_args(
            "lease-42",
            "/tmp/farm-ad-lease-42",
            &sv(&["type", "--", "--session", "-s", "--platform=macos"]),
        )
        .unwrap();
        assert_eq!(literal_after_dash[4], "type");
        assert_eq!(literal_after_dash[6], "--session");

        // Non-blocked flags starting with `--s` or `--u` are allowed.
        assert!(build_ad_args("lease-42", "/tmp/st", &sv(&["scroll", "down", "--settle"])).is_ok());

        // Empty inputs rejected.
        assert!(build_ad_args("", "/tmp/st", &sv(&["snapshot"])).is_err());
        assert!(build_ad_args("lease-42", " ", &sv(&["snapshot"])).is_err());
        assert!(build_ad_args("lease-42", "/tmp/st", &[]).is_err());

        // Meta / escape subcommands rejected.
        for sub in [
            "connect",
            "disconnect",
            "daemon",
            "proxy",
            "serve",
            "doctor",
            "setup",
            "upgrade",
            "DAEMON",
        ] {
            let err = build_ad_args("lease-42", "/tmp/st", &sv(&[sub])).unwrap_err();
            assert_eq!(err.code, "PASSTHROUGH_BLOCKED", "subcommand {sub}");
        }

        // Target / auth override flags rejected anywhere before `--`.
        for blocked in [
            &["--daemon-base-url", "http://evil", "snapshot"][..],
            &["snapshot", "--daemon-base-url=http://evil"][..],
            &["snapshot", "--daemon-auth-token", "tok"][..],
            &["snapshot", "--daemon-auth-token=tok"][..],
            &["snapshot", "--session", "other"][..],
            &["snapshot", "--session=other"][..],
            &["snapshot", "--state-dir", "/evil"][..],
            &["snapshot", "--state-dir=/evil"][..],
            &["snapshot", "--udid", "123"][..],
            &["snapshot", "--udid=123"][..],
            &["snapshot", "--serial", "abc"][..],
            &["snapshot", "--serial=abc"][..],
            &["snapshot", "--device", "iPhone"][..],
            &["snapshot", "--device=iPhone"][..],
            &["snapshot", "--ios-simulator-device-set", "/evil"][..],
            &["snapshot", "--ios-simulator-device-set=/evil"][..],
            &["snapshot", "--platform", "macos"][..],
            &["snapshot", "--platform=macos"][..],
            &["snapshot", "-s", "other"][..],
            &["snapshot", "-s=other"][..],
            &["snapshot", "-sother"][..],
            &["snapshot", "-u", "123"][..],
            &["snapshot", "-u=123"][..],
            &["snapshot", "-u123"][..],
            &["--", "daemon"][..],
            &["--json", "daemon"][..],
        ] {
            let err = build_ad_args("lease-42", "/tmp/st", &sv(blocked)).unwrap_err();
            assert_eq!(err.code, "PASSTHROUGH_BLOCKED", "args {blocked:?}");
        }
    }

    #[tokio::test]
    async fn ensure_adb_connected_and_disconnect_and_run_ad_captured() {
        let runner = FakeRunner::new();
        runner.push_ok(b"connected to 100.64.0.10:15001\n".to_vec());
        ensure_adb_connected(&runner, "100.64.0.10:15001").await.unwrap();

        runner.push_ok(b"cannot connect to 100.64.0.10:15001: Connection refused\n".to_vec());
        assert!(ensure_adb_connected(&runner, "100.64.0.10:15001").await.is_err());

        runner.push_ok(b"unable to connect to 100.64.0.10:15001:15001\n".to_vec());
        assert!(ensure_adb_connected(&runner, "100.64.0.10:15001").await.is_err());

        runner.push_ok(b"failed to connect to '100.64.0.10:15001'\n".to_vec());
        assert!(ensure_adb_connected(&runner, "100.64.0.10:15001").await.is_err());

        // Best-effort disconnect ignores errors and skips non-bridge targets.
        runner.push_fail(1, b"error: no such device\n".to_vec());
        disconnect_adb(&runner, "100.64.0.10:15001").await;
        disconnect_adb(&runner, "USB_SERIAL_ONLY").await;

        runner.push_ok(b"{\"ok\":true}\n".to_vec());
        let out = run_ad_captured(
            &runner,
            "l-9",
            "/tmp/farm-ad-l-9",
            "https://farm.example.com/v1/leases/l-9/agent-device",
            "tok-secret",
            &sv(&["snapshot", "--json"]),
        )
        .await
        .unwrap();
        assert!(out.success());

        let recorded = runner.recorded();
        let last = recorded.last().unwrap();
        assert_eq!(last.program, "agent-device");
        assert_eq!(last.timeout, Some(Duration::from_secs(180)));
        assert_eq!(
            last.args,
            sv(&[
                "--session",
                "farm-l-9",
                "--state-dir",
                "/tmp/farm-ad-l-9",
                "snapshot",
                "--json"
            ])
        );
        assert!(last.env.contains(&(
            "AGENT_DEVICE_DAEMON_BASE_URL".into(),
            "https://farm.example.com/v1/leases/l-9/agent-device".into()
        )));
        assert!(
            last.env
                .contains(&("AGENT_DEVICE_DAEMON_AUTH_TOKEN".into(), "tok-secret".into()))
        );
    }
}

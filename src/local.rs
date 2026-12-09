//! Zero-config local embedded daemon (`farm daemon ...`), baseline snapshot management
//! (`farm baseline ...`), user service installation (LaunchAgent / systemd user unit),
//! and local state cleanup (`farm nuke`).
//!
//! When no remote hub is configured, CLI commands auto-start a single loopback process
//! (`127.0.0.1:<port>`) hosting both the hub and a local agent for USB Android/iOS devices,
//! iOS simulators, and Android emulators — completely zero-config.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};

use crate::agent::agentdevice::AgentDeviceConfig;
use crate::agent::android::AndroidConfig;
use crate::agent::android_emu::{AdbServerRecord, AndroidEmuConfig, is_own_adb_server_cmdline};
use crate::agent::health::CapacityConfig;
use crate::agent::ios::IosConfig;
use crate::agent::ios_sim::IosSimConfig;
use crate::agent::{self, AgentConfig};
use crate::hub::{self, AgentCred, HubConfig, TokenCred};
use crate::proto::Platform;

const LAUNCHD_LABEL: &str = "io.aislopware.farm.local";
const SYSTEMD_UNIT_NAME: &str = "farm-local.service";
const AGENT_LAUNCHD_LABEL: &str = "io.aislopware.farm.agent";
const AGENT_SYSTEMD_UNIT_NAME: &str = "farm-agent.service";

/// All on-disk paths owned by the zero-config local embedded daemon.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalPaths {
    pub root: PathBuf,
    pub db_path: PathBuf,
    pub url_file: PathBuf,
    pub token_file: PathBuf,
    pub pid_file: PathBuf,
    pub log_file: PathBuf,
    pub ios_set: PathBuf,
    pub android_home: PathBuf,
    pub baselines_dir: PathBuf,
    pub seeds_dir: PathBuf,
}

/// Build a [`LocalPaths`] layout rooted at `root`.
pub fn paths_for_root(root: PathBuf) -> LocalPaths {
    LocalPaths {
        db_path: root.join("farm.db"),
        url_file: root.join("local.url"),
        token_file: root.join("local.token"),
        pid_file: root.join("daemon.pid"),
        log_file: root.join("daemon.log"),
        ios_set: root.join("ios").join("devices"),
        android_home: root.join("android"),
        baselines_dir: root.join("baselines"),
        seeds_dir: root.join("seeds"),
        root,
    }
}

/// Resolve the default local daemon paths (`FARM_HOME` > `FARM_STATE_DIR` > `$HOME/.farm` > `.farm`).
pub fn paths() -> LocalPaths {
    let root = std::env::var("FARM_HOME")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(PathBuf::from)
        .or_else(crate::util::local_state_dir)
        .unwrap_or_else(|| PathBuf::from(".farm"));
    paths_for_root(root)
}

/// Current status of the local embedded daemon.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalDaemonStatus {
    pub running: bool,
    pub pid: Option<u32>,
    pub hub_url: Option<String>,
    pub data_dir: String,
    pub log_file: String,
}

/// Metadata for a saved local virtual-device baseline snapshot.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BaselineInfo {
    pub name: String,
    pub platform: Platform,
    pub model: String,
    pub os: String,
    pub created_at: i64,
    pub stale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Status of the user-level host agent background service (LaunchAgent / systemd user unit).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AgentServiceStatus {
    pub installed: bool,
    pub running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
}

/// Report returned by [`nuke`].
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct NukeReport {
    pub stopped_daemon: bool,
    pub removed_paths: Vec<String>,
    pub notes: Vec<String>,
}

fn read_trimmed(path: &Path) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn read_pid(paths: &LocalPaths) -> Option<u32> {
    read_trimmed(&paths.pid_file)?.parse::<u32>().ok().filter(|p| *p > 0)
}

fn pid_is_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(unix)]
    {
        std::process::Command::new("/bin/kill")
            .args(["-0", &pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        false
    }
}

/// Check whether the local daemon recorded in `paths.pid_file` is currently alive.
pub fn is_running(paths: &LocalPaths) -> bool {
    read_pid(paths).is_some_and(pid_is_alive)
}

fn write_file_atomic(path: &Path, content: &str, secret: bool) -> Result<()> {
    static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .map_or_else(|| "file".to_string(), |n| n.to_string_lossy().into_owned());
    let tmp = path.with_file_name(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
    {
        use std::io::Write as _;
        let mut opts = std::fs::OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        if secret {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        #[cfg(not(unix))]
        let _ = secret;
        let mut f = opts.open(&tmp).with_context(|| format!("open {}", tmp.display()))?;
        f.write_all(content.as_bytes())
            .with_context(|| format!("write {}", tmp.display()))?;
        f.sync_all().ok();
    }
    #[cfg(unix)]
    if secret {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("chmod 0600 {}", tmp.display()))?;
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("rename {} -> {}", tmp.display(), path.display()));
    }
    Ok(())
}

async fn healthz_ok(http: &reqwest::Client, url: &str) -> bool {
    let endpoint = format!("{}/healthz", url.trim_end_matches('/'));
    http.get(endpoint)
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .is_ok_and(|r| r.status().is_success())
}

/// Ensure the local embedded daemon is running and healthy, spawning it detached if needed.
///
/// Returns `(hub_url, token)`.
pub async fn ensure_started(paths: &LocalPaths) -> Result<(String, String)> {
    crate::util::install_tls_provider();
    let http = reqwest::Client::new();

    if let (Some(url), Some(tok)) = (read_trimmed(&paths.url_file), read_trimmed(&paths.token_file))
        && healthz_ok(&http, &url).await
    {
        return Ok((url, tok));
    }

    if !is_running(paths) {
        let _ = std::fs::remove_file(&paths.pid_file);
        let _ = std::fs::remove_file(&paths.url_file);

        std::fs::create_dir_all(&paths.root).with_context(|| format!("create {}", paths.root.display()))?;
        let log_file = {
            let mut opts = std::fs::OpenOptions::new();
            opts.create(true).append(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                opts.mode(0o600);
            }
            opts.open(&paths.log_file)
                .with_context(|| format!("open {}", paths.log_file.display()))?
        };
        let log_err = log_file.try_clone().context("clone daemon log fd")?;
        let exe = std::env::current_exe().context("resolve current executable")?;
        let mut cmd = std::process::Command::new(exe);
        cmd.args(["daemon", "serve", "--data-dir"])
            .arg(&paths.root)
            .stdin(Stdio::null())
            .stdout(log_file)
            .stderr(log_err);
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt as _;
            cmd.process_group(0);
        }
        let _child = cmd.spawn().context("spawn local farm daemon")?;
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        if let (Some(url), Some(tok)) = (read_trimmed(&paths.url_file), read_trimmed(&paths.token_file))
            && healthz_ok(&http, &url).await
        {
            return Ok((url, tok));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    bail!(
        "local farm daemon did not become healthy within 20s (inspect {})",
        paths.log_file.display()
    );
}

fn find_on_path(bin: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn auto_agent_device_config(paths: &LocalPaths) -> Option<AgentDeviceConfig> {
    let bin = find_on_path("agent-device")?;
    let path_env = std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());
    Some(AgentDeviceConfig {
        bin: bin.display().to_string(),
        cwd: None,
        path: path_env,
        virtual_path_prefix: None,
        state_root: paths.root.join("agent-device").join("state").display().to_string(),
        log_dir: paths.root.join("agent-device").join("logs").display().to_string(),
        port_base: 4800,
        env: std::collections::BTreeMap::new(),
    })
}

async fn wait_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            () = async {
                if let Some(ref mut s) = sigterm {
                    let _ = s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Run the embedded local hub + in-process agent in the foreground.
pub async fn serve_embedded(port: Option<u16>, data_dir: Option<PathBuf>) -> Result<()> {
    crate::util::install_tls_provider();
    let paths = data_dir.map_or_else(paths, paths_for_root);
    for dir in [
        &paths.root,
        &paths.ios_set,
        &paths.android_home,
        &paths.baselines_dir,
        &paths.seeds_dir,
    ] {
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    }

    let bind_addr = format!("127.0.0.1:{}", port.unwrap_or(0));
    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .with_context(|| format!("bind {bind_addr}"))?;
    let bound_port = listener.local_addr()?.port();
    let hub_url = format!("http://127.0.0.1:{bound_port}");
    let ws_url = format!("ws://127.0.0.1:{bound_port}");

    let admin_token = read_trimmed(&paths.token_file).unwrap_or_else(|| crate::util::token(32));
    write_file_atomic(&paths.token_file, &format!("{admin_token}\n"), true)?;

    let agent_token = crate::util::token(32);
    let hub_cfg = HubConfig {
        listen: format!("127.0.0.1:{bound_port}"),
        db: paths.db_path.display().to_string(),
        adb_port_base: 15001,
        tailscale_socket: String::new(),
        public_url: Some(hub_url.clone()),
        admins: vec!["local".into()],
        allow_users: Vec::new(),
        allow_tags: Vec::new(),
        default_minutes: 60,
        max_minutes_user: 1440,
        max_minutes_ci: 1440,
        max_leases_user: 64,
        max_leases_ci: 64,
        sticky_days: 14,
        expire_every_secs: 10,
        agents: vec![AgentCred {
            id: "local".into(),
            token_sha256: crate::util::sha256_hex(&agent_token),
        }],
        tokens: vec![TokenCred {
            name: "local".into(),
            sha256: crate::util::sha256_hex(&admin_token),
            admin: true,
            role: Some("admin".into()),
            max_leases: Some(64),
            max_minutes: Some(1440),
        }],
        proxy_listen: None,
        metrics_listen: None,
        tailnet_only: true,
        victorialogs: None,
        releases: None,
    };

    let ios_device_set = std::env::var("FARM_IOS_DEVICE_SET")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    let ios_sim_cfg = cfg!(target_os = "macos").then(|| IosSimConfig {
        enabled: true,
        device_set: ios_device_set,
        baselines_dir: Some(paths.baselines_dir.clone()),
        seeds_dir: Some(paths.seeds_dir.clone()),
        ..IosSimConfig::default()
    });
    let ios_cfg = cfg!(target_os = "macos").then(|| IosConfig {
        enabled: true,
        real: true,
        vphone: false,
        ..IosConfig::default()
    });
    let android_emu_cfg = AndroidEmuConfig {
        enabled: true,
        avd_home: None,
        crash_db_dir: Some(paths.android_home.clone()),
        ..AndroidEmuConfig::default()
    };

    let agent_cfg = AgentConfig {
        hub: ws_url,
        id: "local".into(),
        token: Some(agent_token),
        token_file: None,
        token_command: None,
        android: Some(AndroidConfig::default()),
        android_emu: Some(android_emu_cfg),
        ios: ios_cfg,
        ios_sim: ios_sim_cfg,
        agent_device: auto_agent_device_config(&paths),
        capacity: CapacityConfig::default(),
        tags: vec!["local".into()],
        health_disk_paths: Vec::new(),
    };

    let my_pid = std::process::id();
    write_file_atomic(&paths.pid_file, &format!("{my_pid}\n"), false)?;
    write_file_atomic(&paths.url_file, &format!("{hub_url}\n"), false)?;

    tracing::info!(pid = my_pid, %hub_url, data_dir = %paths.root.display(), "starting local embedded farm daemon");

    let mut hub_task = tokio::spawn(hub::serve(hub_cfg, listener));
    let agent_task = tokio::spawn(agent::run_config(agent_cfg));

    let hub_result = tokio::select! {
        res = &mut hub_task => Some(res),
        () = wait_shutdown_signal() => {
            tracing::info!("local embedded farm daemon shutting down");
            None
        }
    };

    agent_task.abort();
    hub_task.abort();

    if read_pid(&paths) == Some(my_pid) {
        let _ = std::fs::remove_file(&paths.pid_file);
        let _ = std::fs::remove_file(&paths.url_file);
    }

    match hub_result {
        Some(Ok(res)) => res,
        Some(Err(join_err)) => Err(anyhow!("embedded hub task failed: {join_err}")),
        None => Ok(()),
    }
}

/// Stop the local embedded daemon (SIGTERM, escalating to SIGKILL after 5s).
pub async fn stop(paths: &LocalPaths) -> Result<bool> {
    let Some(pid) = read_pid(paths) else {
        let _ = std::fs::remove_file(&paths.pid_file);
        let _ = std::fs::remove_file(&paths.url_file);
        return Ok(false);
    };
    if !pid_is_alive(pid) {
        let _ = std::fs::remove_file(&paths.pid_file);
        let _ = std::fs::remove_file(&paths.url_file);
        return Ok(false);
    }

    #[cfg(unix)]
    {
        let _ = tokio::process::Command::new("/bin/kill")
            .args(["-TERM", &pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline {
            if !pid_is_alive(pid) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if pid_is_alive(pid) {
            let _ = tokio::process::Command::new("/bin/kill")
                .args(["-KILL", &pid.to_string()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    let _ = std::fs::remove_file(&paths.pid_file);
    let _ = std::fs::remove_file(&paths.url_file);
    Ok(true)
}

/// Inspect the local embedded daemon status.
pub async fn status(paths: &LocalPaths) -> Result<LocalDaemonStatus> {
    crate::util::install_tls_provider();
    let pid = read_pid(paths).filter(|p| pid_is_alive(*p));
    let url = read_trimmed(&paths.url_file);
    let healthy = match &url {
        Some(u) => healthz_ok(&reqwest::Client::new(), u).await,
        None => false,
    };
    let running = pid.is_some() || healthy;
    Ok(LocalDaemonStatus {
        running,
        pid,
        hub_url: if running { url } else { None },
        data_dir: paths.root.display().to_string(),
        log_file: paths.log_file.display().to_string(),
    })
}

/// Render a macOS `launchd` LaunchAgent plist for the local embedded daemon.
pub fn render_launchd_plist(exe: &Path, paths: &LocalPaths) -> String {
    let exe_str = xml_escape(&exe.display().to_string());
    let data_dir = xml_escape(&paths.root.display().to_string());
    let log = xml_escape(&paths.log_file.display().to_string());
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \
         \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n\
         <plist version=\"1.0\">\n\
         <dict>\n\
         \t<key>Label</key>\n\
         \t<string>{LAUNCHD_LABEL}</string>\n\
         \t<key>ProgramArguments</key>\n\
         \t<array>\n\
         \t\t<string>{exe_str}</string>\n\
         \t\t<string>daemon</string>\n\
         \t\t<string>serve</string>\n\
         \t\t<string>--data-dir</string>\n\
         \t\t<string>{data_dir}</string>\n\
         \t</array>\n\
         \t<key>RunAtLoad</key>\n\
         \t<true/>\n\
         \t<key>KeepAlive</key>\n\
         \t<true/>\n\
         \t<key>StandardOutPath</key>\n\
         \t<string>{log}</string>\n\
         \t<key>StandardErrorPath</key>\n\
         \t<string>{log}</string>\n\
         </dict>\n\
         </plist>\n"
    )
}

/// Render a Linux `systemd --user` service unit for the local embedded daemon.
pub fn render_systemd_unit(exe: &Path, paths: &LocalPaths) -> String {
    format!(
        "[Unit]\n\
         Description=farm local embedded device daemon\n\
         After=network.target\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart=\"{}\" daemon serve --data-dir \"{}\"\n\
         Restart=on-failure\n\
         RestartSec=3\n\
         StandardOutput=append:{}\n\
         StandardError=append:{}\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        exe.display(),
        paths.root.display(),
        paths.log_file.display(),
        paths.log_file.display()
    )
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

fn service_file_path() -> Result<PathBuf> {
    let home = std::env::var("HOME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .ok_or_else(|| anyhow!("HOME is not set"))?;
    if cfg!(target_os = "macos") {
        Ok(PathBuf::from(home)
            .join("Library")
            .join("LaunchAgents")
            .join(format!("{LAUNCHD_LABEL}.plist")))
    } else {
        Ok(PathBuf::from(home)
            .join(".config")
            .join("systemd")
            .join("user")
            .join(SYSTEMD_UNIT_NAME))
    }
}

/// Install a user LaunchAgent (macOS) or `systemd --user` unit (Linux) for the local daemon.
pub fn install_service(paths: &LocalPaths) -> Result<PathBuf> {
    let exe = std::env::current_exe().context("resolve current executable")?;
    let target = service_file_path()?;
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    std::fs::create_dir_all(&paths.root).with_context(|| format!("create {}", paths.root.display()))?;

    let body = if cfg!(target_os = "macos") {
        render_launchd_plist(&exe, paths)
    } else {
        render_systemd_unit(&exe, paths)
    };
    std::fs::write(&target, body).with_context(|| format!("write {}", target.display()))?;

    if cfg!(target_os = "macos") {
        let _ = std::process::Command::new("launchctl")
            .args(["unload", &target.display().to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = std::process::Command::new("launchctl")
            .args(["load", "-w", &target.display().to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    } else {
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "enable", "--now", SYSTEMD_UNIT_NAME])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    Ok(target)
}

/// Remove the user LaunchAgent (macOS) or `systemd --user` unit (Linux).
pub fn uninstall_service(_paths: &LocalPaths) -> Result<bool> {
    let target = service_file_path()?;
    if !target.exists() {
        return Ok(false);
    }
    if cfg!(target_os = "macos") {
        let _ = std::process::Command::new("launchctl")
            .args(["unload", "-w", &target.display().to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    } else {
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "disable", "--now", SYSTEMD_UNIT_NAME])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    std::fs::remove_file(&target).with_context(|| format!("remove {}", target.display()))?;
    if !cfg!(target_os = "macos") {
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    Ok(true)
}

/// Read the last `tail_lines` lines from `paths.log_file` (empty string if log does not exist).
pub fn read_logs(paths: &LocalPaths, tail_lines: usize) -> Result<String> {
    if !paths.log_file.exists() {
        return Ok(String::new());
    }
    let raw = std::fs::read_to_string(&paths.log_file).with_context(|| format!("read {}", paths.log_file.display()))?;
    if tail_lines == 0 {
        return Ok(raw);
    }
    let lines: Vec<&str> = raw.lines().collect();
    let start = lines.len().saturating_sub(tail_lines);
    let mut out = lines[start..].join("\n");
    if !out.is_empty() {
        out.push('\n');
    }
    Ok(out)
}

/// Validate a baseline name to prevent path traversal or invalid filenames.
pub fn validate_baseline_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 64 {
        bail!("baseline name `{name}` must be 1..=64 characters");
    }
    let bytes = name.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        bail!("baseline name `{name}` must start with an ASCII letter or digit");
    }
    if name.contains("..") {
        bail!("baseline name `{name}` must not contain `..`");
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        bail!("baseline name `{name}` may only contain ASCII letters, digits, `-`, `_`, and `.`");
    }
    Ok(())
}

/// Mark baselines stale when their recorded OS/runtime version is absent from installed runtimes.
pub fn mark_stale_baselines(
    baselines: &mut [BaselineInfo],
    installed_ios_versions: &[String],
    installed_android_apis: &[String],
) {
    for b in baselines {
        if b.stale || b.os.is_empty() {
            continue;
        }
        match b.platform {
            Platform::Ios if !installed_ios_versions.is_empty() && !installed_ios_versions.contains(&b.os) => {
                b.stale = true;
                b.reason = Some(format!("iOS runtime {} is no longer installed", b.os));
            }
            Platform::Android if !installed_android_apis.is_empty() && !installed_android_apis.contains(&b.os) => {
                b.stale = true;
                b.reason = Some(format!("Android runtime {} is no longer installed", b.os));
            }
            _ => {}
        }
    }
}

/// List saved local baselines from `paths.baselines_dir`, sorted by name.
#[expect(
    clippy::unused_async,
    reason = "public local baseline API is async for future runtime probing"
)]
pub async fn list_baselines(paths: &LocalPaths) -> Result<Vec<BaselineInfo>> {
    if !paths.baselines_dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in std::fs::read_dir(&paths.baselines_dir)
        .with_context(|| format!("read {}", paths.baselines_dir.display()))?
        .flatten()
    {
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let meta_path = dir.join("meta.json");
        let Ok(raw) = std::fs::read_to_string(&meta_path) else {
            continue;
        };
        let Ok(info) = serde_json::from_str::<BaselineInfo>(&raw) else {
            continue;
        };
        out.push(info);
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

/// Save a local baseline snapshot (metadata plus APFS copy of iOS simulator `data/` when available).
pub async fn save_baseline(
    paths: &LocalPaths,
    name: &str,
    platform: Platform,
    device_id: &str,
    model: &str,
    os: &str,
) -> Result<BaselineInfo> {
    validate_baseline_name(name)?;
    let dir = paths.baselines_dir.join(name);
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;

    if platform == Platform::Ios {
        let udid = device_id.strip_prefix("ios-sim-").unwrap_or(device_id);
        let candidates = [
            paths.ios_set.join(udid).join("data"),
            std::env::var("HOME").map_or_default(|h| {
                PathBuf::from(h)
                    .join("Library/Developer/CoreSimulator/Devices")
                    .join(udid)
                    .join("data")
            }),
        ];
        if let Some(src) = candidates.into_iter().find(|p| p.is_dir()) {
            let dst = dir.join("data");
            if dst.exists() {
                let _ = std::fs::remove_dir_all(&dst);
            }
            let fast = tokio::process::Command::new("/bin/cp")
                .args(["-cR", &src.display().to_string(), &dst.display().to_string()])
                .status()
                .await
                .is_ok_and(|s| s.success());
            if !fast {
                let _ = tokio::process::Command::new("/bin/cp")
                    .args(["-R", &src.display().to_string(), &dst.display().to_string()])
                    .status()
                    .await;
            }
        }
    }

    let info = BaselineInfo {
        name: name.to_string(),
        platform,
        model: model.to_string(),
        os: os.to_string(),
        created_at: crate::util::now(),
        stale: false,
        reason: None,
    };
    let json = serde_json::to_string_pretty(&info)?;
    write_file_atomic(&dir.join("meta.json"), &json, false)?;
    Ok(info)
}

/// Remove a saved local baseline by name. Returns `true` if it existed and was deleted.
#[expect(
    clippy::unused_async,
    reason = "public local baseline API is async for symmetry with save/list"
)]
pub async fn remove_baseline(paths: &LocalPaths, name: &str) -> Result<bool> {
    validate_baseline_name(name)?;
    let dir = paths.baselines_dir.join(name);
    if !dir.exists() {
        return Ok(false);
    }
    std::fs::remove_dir_all(&dir).with_context(|| format!("remove {}", dir.display()))?;
    Ok(true)
}

async fn stop_isolated_adb_if_recorded(paths: &LocalPaths) -> bool {
    let candidates = [
        paths.android_home.join("adb-server.json"),
        paths.android_home.join("avd").join("adb-server.json"),
    ];
    let Some(rec_path) = candidates.into_iter().find(|p| p.is_file()) else {
        return false;
    };
    let Ok(raw) = std::fs::read_to_string(&rec_path) else {
        return false;
    };
    let Ok(rec) = serde_json::from_str::<AdbServerRecord>(&raw) else {
        let _ = std::fs::remove_file(&rec_path);
        return false;
    };
    let ps = tokio::process::Command::new("/bin/ps")
        .args(["-p", &rec.pid.to_string(), "-o", "args="])
        .output()
        .await;
    let Ok(out) = ps else {
        return false;
    };
    let cmdline = String::from_utf8_lossy(&out.stdout);
    if !out.status.success() || !is_own_adb_server_cmdline(&cmdline, rec.port) {
        let _ = std::fs::remove_file(&rec_path);
        return false;
    }
    let _ = tokio::process::Command::new("/bin/kill")
        .args(["-TERM", &rec.pid.to_string()])
        .status()
        .await;
    let _ = std::fs::remove_file(&rec_path);
    true
}

fn remove_path_if_exists(path: &Path, removed: &mut Vec<String>) {
    if !path.exists() {
        return;
    }
    let ok = if path.is_dir() {
        std::fs::remove_dir_all(path).is_ok()
    } else {
        std::fs::remove_file(path).is_ok()
    };
    if ok {
        removed.push(path.display().to_string());
    }
}

/// Stop the local daemon and clean local state, optionally deleting managed virtual devices.
pub async fn nuke(paths: &LocalPaths, delete_devices: bool, platform: Option<Platform>) -> Result<NukeReport> {
    let stopped_daemon = stop(paths).await?;
    let mut removed_paths = Vec::new();
    let mut notes = Vec::new();

    if stopped_daemon {
        notes.push("stopped local farm daemon".into());
    }

    if platform.is_none() {
        for p in [
            paths.db_path.clone(),
            PathBuf::from(format!("{}-wal", paths.db_path.display())),
            PathBuf::from(format!("{}-shm", paths.db_path.display())),
            paths.url_file.clone(),
            paths.pid_file.clone(),
            paths.log_file.clone(),
            paths.seeds_dir.clone(),
            paths.root.join("tmp"),
            paths.root.join("agent-device"),
        ] {
            remove_path_if_exists(&p, &mut removed_paths);
        }
    }

    if delete_devices {
        if matches!(platform, None | Some(Platform::Ios)) && paths.ios_set.exists() {
            if cfg!(target_os = "macos") {
                let set = paths.ios_set.display().to_string();
                let _ = tokio::process::Command::new("/usr/bin/xcrun")
                    .args(["simctl", "--set", &set, "shutdown", "all"])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .await;
                let _ = tokio::process::Command::new("/usr/bin/xcrun")
                    .args(["simctl", "--set", &set, "delete", "all"])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .await;
            }
            remove_path_if_exists(&paths.ios_set, &mut removed_paths);
            notes.push("removed managed iOS simulator device set".into());
        }

        if matches!(platform, None | Some(Platform::Android)) {
            if stop_isolated_adb_if_recorded(paths).await {
                notes.push("stopped isolated Android ADB server".into());
            }
            if paths.android_home.exists() {
                remove_path_if_exists(&paths.android_home, &mut removed_paths);
                notes.push("removed managed Android emulator state".into());
            }
        }

        if platform.is_none() && paths.baselines_dir.exists() {
            remove_path_if_exists(&paths.baselines_dir, &mut removed_paths);
            notes.push("removed saved local baselines".into());
        }
    } else if platform.is_some() {
        notes.push("pass --delete-devices to also remove managed virtual devices for this platform".into());
    }

    Ok(NukeReport {
        stopped_daemon,
        removed_paths,
        notes,
    })
}

// ---------- host agent join/leave & hub config init helpers ----------

fn toml_quote(s: &str) -> String {
    toml::Value::String(s.to_string()).to_string()
}

fn toml_string_array(items: &[String]) -> String {
    let vals = items.iter().map(|s| toml::Value::String(s.clone())).collect();
    toml::Value::Array(vals).to_string()
}

fn normalize_agent_ws_base(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    let converted = if let Some(rest) = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("HTTPS://"))
    {
        format!("wss://{rest}")
    } else if let Some(rest) = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("HTTP://"))
    {
        format!("ws://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("WSS://") {
        format!("wss://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("WS://") {
        format!("ws://{rest}")
    } else {
        trimmed.to_string()
    };
    let base = converted
        .strip_suffix("/agent/connect")
        .or_else(|| converted.strip_suffix("/v1/agent/ws"))
        .unwrap_or(&converted);
    base.trim_end_matches('/').to_string()
}

fn sanitize_agent_filename(agent_id: &str) -> String {
    let mut out = String::with_capacity(agent_id.len().min(64));
    let mut last_dash = false;
    for ch in agent_id.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            out.push(ch.to_ascii_lowercase());
            last_dash = false;
        } else if !last_dash && !out.is_empty() {
            out.push('-');
            last_dash = true;
        }
        if out.len() >= 64 {
            break;
        }
    }
    let clean = out.trim_matches('-').to_string();
    if clean.is_empty() { "default".to_string() } else { clean }
}

/// Path to `~/.config/farm/agent.toml` (respecting `XDG_CONFIG_HOME`).
pub fn agent_config_path() -> Result<PathBuf> {
    let dir = crate::util::config_dir()
        .ok_or_else(|| anyhow!("cannot determine agent config path (HOME/XDG_CONFIG_HOME not set)"))?;
    Ok(dir.join("agent.toml"))
}

/// Persist an agent bearer token to `~/.config/farm/tokens/agent-<sanitized>.token` with mode `0600`.
pub fn write_agent_token_file(agent_id: &str, token: &str) -> Result<PathBuf> {
    let trimmed = token.trim();
    if trimmed.is_empty() {
        bail!("agent token cannot be empty");
    }
    let dir = crate::util::config_dir()
        .ok_or_else(|| anyhow!("cannot determine token directory (HOME/XDG_CONFIG_HOME not set)"))?
        .join("tokens");
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
    }
    let path = dir.join(format!("agent-{}.token", sanitize_agent_filename(agent_id)));
    write_file_atomic(&path, &format!("{trimmed}\n"), true)?;
    Ok(path)
}

/// Render a clean `agent.toml` for connecting a device host to a remote hub.
///
/// Converts `https://` -> `wss://` and `http://` -> `ws://` (base WebSocket URL matching
/// `AgentConfig::hub`, to which the agent appends `/agent/connect` and `/agent/stream/{id}`).
/// Never embeds a plaintext token; configures `token_file` and/or `token_command`.
#[allow(
    clippy::fn_params_excessive_bools,
    clippy::too_many_arguments,
    reason = "explicit per-driver toggles and auth options for generated agent.toml"
)]
pub fn render_agent_config_toml(
    hub_ws_url: &str,
    agent_id: &str,
    token_file: Option<&Path>,
    token_command: Option<&[String]>,
    enable_android: bool,
    enable_android_emu: bool,
    enable_ios: bool,
    enable_ios_sim: bool,
) -> String {
    let ws_base = normalize_agent_ws_base(hub_ws_url);
    let mut out = String::new();
    let _ = writeln!(out, "# farm host agent configuration");
    let _ = writeln!(out, "hub = {}", toml_quote(&ws_base));
    let _ = writeln!(out, "id = {}", toml_quote(agent_id.trim()));
    if let Some(tf) = token_file {
        let _ = writeln!(out, "token_file = {}", toml_quote(&tf.display().to_string()));
    }
    if let Some(cmd) = token_command.filter(|c| !c.is_empty()) {
        let _ = writeln!(out, "token_command = {}", toml_string_array(cmd));
    }
    if token_file.is_none() && token_command.is_none_or(<[String]>::is_empty) {
        let _ = writeln!(
            out,
            "# Set either token_file or token_command (never embed plaintext tokens):"
        );
        let _ = writeln!(out, "# token_file = \"/path/to/agent.token\"");
        let _ = writeln!(
            out,
            "# token_command = [\"security\", \"find-generic-password\", \"-s\", \"farm-agent\", \"-w\"]"
        );
    }

    let _ = writeln!(out);
    let _ = writeln!(out, "[android]");
    let _ = writeln!(out, "enabled = {enable_android}");

    let _ = writeln!(out);
    let _ = writeln!(out, "[android_emu]");
    let _ = writeln!(out, "enabled = {enable_android_emu}");

    let _ = writeln!(out);
    let _ = writeln!(out, "[ios]");
    let _ = writeln!(out, "enabled = {enable_ios}");
    let _ = writeln!(out, "real = {enable_ios}");
    let _ = writeln!(out, "vphone = false");

    let _ = writeln!(out);
    let _ = writeln!(out, "[ios_sim]");
    let _ = writeln!(out, "enabled = {enable_ios_sim}");
    out
}

/// Render a macOS `launchd` LaunchAgent plist for a remote host agent (`farm agent --config ...`).
pub fn render_agent_launchd_plist(exe: &Path, config: &Path, log: &Path) -> String {
    let exe_str = xml_escape(&exe.display().to_string());
    let cfg_str = xml_escape(&config.display().to_string());
    let log_str = xml_escape(&log.display().to_string());
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \
         \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n\
         <plist version=\"1.0\">\n\
         <dict>\n\
         \t<key>Label</key>\n\
         \t<string>{AGENT_LAUNCHD_LABEL}</string>\n\
         \t<key>ProgramArguments</key>\n\
         \t<array>\n\
         \t\t<string>{exe_str}</string>\n\
         \t\t<string>agent</string>\n\
         \t\t<string>--config</string>\n\
         \t\t<string>{cfg_str}</string>\n\
         \t</array>\n\
         \t<key>RunAtLoad</key>\n\
         \t<true/>\n\
         \t<key>KeepAlive</key>\n\
         \t<true/>\n\
         \t<key>StandardOutPath</key>\n\
         \t<string>{log_str}</string>\n\
         \t<key>StandardErrorPath</key>\n\
         \t<string>{log_str}</string>\n\
         </dict>\n\
         </plist>\n"
    )
}

/// Render a Linux `systemd --user` service unit for a remote host agent (`farm agent --config ...`).
pub fn render_agent_systemd_unit(exe: &Path, config: &Path) -> String {
    format!(
        "[Unit]\n\
         Description=farm remote device host agent\n\
         After=network-online.target\n\
         Wants=network-online.target\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart=\"{}\" agent --config \"{}\"\n\
         Restart=always\n\
         RestartSec=3\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        exe.display(),
        config.display()
    )
}

fn agent_service_file_path() -> Result<PathBuf> {
    if cfg!(target_os = "macos") {
        let home = std::env::var("HOME")
            .ok()
            .filter(|h| !h.trim().is_empty())
            .ok_or_else(|| anyhow!("HOME is not set"))?;
        Ok(PathBuf::from(home)
            .join("Library")
            .join("LaunchAgents")
            .join(format!("{AGENT_LAUNCHD_LABEL}.plist")))
    } else {
        let base = std::env::var("XDG_CONFIG_HOME")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var("HOME")
                    .ok()
                    .filter(|h| !h.trim().is_empty())
                    .map(|h| PathBuf::from(h).join(".config"))
            })
            .ok_or_else(|| anyhow!("HOME/XDG_CONFIG_HOME is not set"))?;
        Ok(base.join("systemd").join("user").join(AGENT_SYSTEMD_UNIT_NAME))
    }
}

fn agent_log_path() -> PathBuf {
    paths().root.join("agent.log")
}

/// Install a user LaunchAgent (macOS) or `systemd --user` unit (Linux) for the host agent.
pub fn install_agent_service(config: &Path) -> Result<PathBuf> {
    let exe = std::env::current_exe().context("resolve current executable")?;
    let target = agent_service_file_path()?;
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }

    let body = if cfg!(target_os = "macos") {
        let log = agent_log_path();
        if let Some(parent) = log.parent() {
            std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
        }
        render_agent_launchd_plist(&exe, config, &log)
    } else {
        render_agent_systemd_unit(&exe, config)
    };
    std::fs::write(&target, body).with_context(|| format!("write {}", target.display()))?;

    if cfg!(target_os = "macos") {
        let _ = std::process::Command::new("launchctl")
            .args(["unload", &target.display().to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = std::process::Command::new("launchctl")
            .args(["load", "-w", &target.display().to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    } else {
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "enable", "--now", AGENT_SYSTEMD_UNIT_NAME])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    Ok(target)
}

/// Remove the user LaunchAgent (macOS) or `systemd --user` unit (Linux) for the host agent.
pub fn uninstall_agent_service() -> Result<bool> {
    let target = agent_service_file_path()?;
    if !target.exists() {
        return Ok(false);
    }
    if cfg!(target_os = "macos") {
        let _ = std::process::Command::new("launchctl")
            .args(["unload", "-w", &target.display().to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    } else {
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "disable", "--now", AGENT_SYSTEMD_UNIT_NAME])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    std::fs::remove_file(&target).with_context(|| format!("remove {}", target.display()))?;
    if !cfg!(target_os = "macos") {
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    Ok(true)
}

fn parse_launchctl_pid(stdout: &str) -> Option<u32> {
    for line in stdout.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("\"PID\"")
            && let Some((_, val)) = rest.split_once('=')
        {
            let digits = val.trim().trim_end_matches(';').trim();
            if let Ok(pid) = digits.parse::<u32>()
                && pid > 0
            {
                return Some(pid);
            }
        }
    }
    None
}

/// Inspect the installation and running state of the user-level host agent service.
pub fn agent_service_status() -> AgentServiceStatus {
    let service_path = agent_service_file_path().ok();
    let installed = service_path.as_ref().is_some_and(|p| p.exists());
    let config_path = agent_config_path()
        .ok()
        .filter(|p| p.exists())
        .map(|p| p.display().to_string());
    let log_file = cfg!(target_os = "macos").then(|| agent_log_path().display().to_string());

    let (running, pid) = if !installed {
        (false, None)
    } else if cfg!(target_os = "macos") {
        let out = std::process::Command::new("launchctl")
            .args(["list", AGENT_LAUNCHD_LABEL])
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .ok();
        match out {
            Some(o) if o.status.success() => {
                let p = parse_launchctl_pid(&String::from_utf8_lossy(&o.stdout));
                (p.is_some(), p)
            }
            _ => (false, None),
        }
    } else {
        let active = std::process::Command::new("systemctl")
            .args(["--user", "is-active", AGENT_SYSTEMD_UNIT_NAME])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        let pid = if active {
            std::process::Command::new("systemctl")
                .args(["--user", "show", "-p", "MainPID", "--value", AGENT_SYSTEMD_UNIT_NAME])
                .stdin(Stdio::null())
                .stderr(Stdio::null())
                .output()
                .ok()
                .and_then(|o| String::from_utf8(o.stdout).ok())
                .and_then(|s| s.trim().parse::<u32>().ok())
                .filter(|p| *p > 0)
        } else {
            None
        };
        (active, pid)
    };

    AgentServiceStatus {
        installed,
        running,
        service_path: service_path.map(|p| p.display().to_string()),
        config_path,
        log_file,
        pid,
    }
}

/// Render a documented starter `hub.toml` for `farm hub init`.
pub fn render_hub_config_toml(
    listen: &str,
    db: &Path,
    public_url: Option<&str>,
    tailnet_only: bool,
    admin_user: Option<&str>,
    initial_agent_id: Option<&str>,
    initial_agent_token_sha256: Option<&str>,
) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# farm hub configuration (generated by `farm hub init`)");
    let _ = writeln!(out, "listen = {}", toml_quote(listen.trim()));
    let _ = writeln!(out, "db = {}", toml_quote(&db.display().to_string()));
    let _ = writeln!(out, "adb_port_base = 15001");
    let _ = writeln!(out, "tailnet_only = {tailnet_only}");

    if let Some(url) = public_url.map(str::trim).filter(|u| !u.is_empty()) {
        let _ = writeln!(out, "public_url = {}", toml_quote(url));
    } else {
        let _ = writeln!(out, "# public_url = \"https://farm.example.com\"");
    }
    let _ = writeln!(out, "# proxy_listen = \"127.0.0.1:8781\"");

    let _ = writeln!(out);
    let _ = writeln!(out, "# Access control & lease defaults");
    if let Some(admin) = admin_user.map(str::trim).filter(|u| !u.is_empty()) {
        let _ = writeln!(out, "admins = [{}]", toml_quote(admin));
    } else {
        let _ = writeln!(out, "admins = [] # e.g. [\"alice@example.com\"]");
    }
    let _ = writeln!(out, "default_minutes = 60");
    let _ = writeln!(out, "max_minutes_user = 480");
    let _ = writeln!(out, "max_minutes_ci = 180");
    let _ = writeln!(out, "max_leases_user = 2");
    let _ = writeln!(out, "max_leases_ci = 10");
    let _ = writeln!(out, "sticky_days = 14");

    let _ = writeln!(out);
    let _ = writeln!(out, "# Device host agents (hash tokens with `farm hash-token`)");
    if let (Some(aid), Some(hash)) = (
        initial_agent_id.map(str::trim).filter(|s| !s.is_empty()),
        initial_agent_token_sha256.map(str::trim).filter(|s| !s.is_empty()),
    ) {
        let _ = writeln!(out, "[[agent]]");
        let _ = writeln!(out, "id = {}", toml_quote(aid));
        let _ = writeln!(out, "token_sha256 = {}", toml_quote(hash));
    } else {
        let _ = writeln!(out, "# [[agent]]");
        let _ = writeln!(out, "# id = \"lab-host-1\"");
        let _ = writeln!(out, "# token_sha256 = \"<sha256-hex-from-farm-hash-token>\"");
    }

    let _ = writeln!(out);
    let _ = writeln!(out, "# API / CI bearer tokens (optional; Tailscale peers need none)");
    let _ = writeln!(out, "# [[token]]");
    let _ = writeln!(out, "# name = \"ci\"");
    let _ = writeln!(out, "# sha256 = \"<sha256-hex-from-farm-hash-token>\"");
    let _ = writeln!(out, "# admin = false");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_agent_config_toml_parses_and_normalizes_urls() {
        let tf = PathBuf::from("/tmp/agent-mac.token");
        let rendered = render_agent_config_toml(
            "https://farm.example.com/",
            "mac-mini",
            Some(&tf),
            None,
            true,
            false,
            true,
            true,
        );
        assert!(!rendered.contains("\ntoken ="));
        let parsed: AgentConfig = toml::from_str(&rendered).unwrap();
        assert_eq!(parsed.hub, "wss://farm.example.com");
        assert_eq!(parsed.id, "mac-mini");
        assert_eq!(parsed.token, None);
        assert_eq!(parsed.token_file.as_deref(), Some("/tmp/agent-mac.token"));
        assert!(parsed.android.unwrap().enabled);
        assert!(!parsed.android_emu.unwrap().enabled);
        let ios = parsed.ios.unwrap();
        assert!(ios.enabled);
        assert!(!ios.vphone);
        assert!(parsed.ios_sim.unwrap().enabled);

        let cmd = vec![
            "security".to_string(),
            "find-generic-password".to_string(),
            "-s".to_string(),
            "farm-agent".to_string(),
            "-w".to_string(),
        ];
        let rendered_http = render_agent_config_toml(
            "http://10.0.0.5:8780/v1/agent/ws",
            "linux-box",
            None,
            Some(&cmd),
            true,
            true,
            false,
            false,
        );
        let parsed_http: AgentConfig = toml::from_str(&rendered_http).unwrap();
        assert_eq!(parsed_http.hub, "ws://10.0.0.5:8780");
        assert_eq!(parsed_http.token_command, Some(cmd));
        assert!(!parsed_http.ios.unwrap().enabled);

        let rendered_conn = render_agent_config_toml(
            "wss://hub.example.com/agent/connect/",
            "host-2",
            None,
            None,
            false,
            false,
            false,
            false,
        );
        let parsed_conn: AgentConfig = toml::from_str(&rendered_conn).unwrap();
        assert_eq!(parsed_conn.hub, "wss://hub.example.com");
    }

    #[test]
    fn render_agent_service_templates_and_pid_parser() {
        let plist = render_agent_launchd_plist(
            Path::new("/usr/local/bin/farm"),
            Path::new("/Users/test/.config/farm/agent.toml"),
            Path::new("/Users/test/.farm/agent.log"),
        );
        assert!(plist.contains(AGENT_LAUNCHD_LABEL));
        assert!(plist.contains("<string>agent</string>"));
        assert!(plist.contains("<string>--config</string>"));
        assert!(plist.contains("/Users/test/.config/farm/agent.toml"));

        let unit = render_agent_systemd_unit(Path::new("/usr/local/bin/farm"), Path::new("/etc/farm/agent.toml"));
        assert!(unit.contains("ExecStart=\"/usr/local/bin/farm\" agent --config \"/etc/farm/agent.toml\""));
        assert!(unit.contains("Restart=always"));

        assert_eq!(parse_launchctl_pid("{\n\t\"PID\" = 4219;\n};\n"), Some(4219));
        assert_eq!(parse_launchctl_pid("{\n\t\"LastExitStatus\" = 0;\n};\n"), None);
    }

    #[test]
    fn render_hub_config_toml_parses_as_hub_config() {
        let minimal = render_hub_config_toml(
            "0.0.0.0:8780",
            Path::new("/var/lib/farm/farm.db"),
            None,
            true,
            None,
            None,
            None,
        );
        let parsed_min: HubConfig = toml::from_str(&minimal).unwrap();
        assert_eq!(parsed_min.listen, "0.0.0.0:8780");
        assert_eq!(parsed_min.db, "/var/lib/farm/farm.db");
        assert!(parsed_min.tailnet_only);
        assert_eq!(parsed_min.admins, Vec::<String>::new());
        assert_eq!(parsed_min.agents.len(), 0);

        let full = render_hub_config_toml(
            "127.0.0.1:8780",
            Path::new("/tmp/farm.db"),
            Some("https://farm.example.com"),
            false,
            Some("alice@example.com"),
            Some("lab-host-1"),
            Some("deadbeef"),
        );
        let parsed_full: HubConfig = toml::from_str(&full).unwrap();
        assert_eq!(parsed_full.public_url.as_deref(), Some("https://farm.example.com"));
        assert!(!parsed_full.tailnet_only);
        assert_eq!(parsed_full.admins, vec!["alice@example.com"]);
        assert_eq!(parsed_full.agents.len(), 1);
        assert_eq!(parsed_full.agents[0].id, "lab-host-1");
        assert_eq!(parsed_full.agents[0].token_sha256, "deadbeef");
    }

    #[test]
    fn sanitize_agent_filename_is_safe() {
        assert_eq!(sanitize_agent_filename("Mac Mini #1 / lab"), "mac-mini-1-lab");
        assert_eq!(sanitize_agent_filename("../etc/passwd"), "etc-passwd");
        assert_eq!(sanitize_agent_filename("///"), "default");
    }
}

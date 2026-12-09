//! First-class Android Emulator + isolated private ADB server driver.
//!
//! - Supervises a dedicated private ADB server (default port `5038`, refusing `5037`) with
//!   `ADB_EMU=0 ADB_USB=0 ADB_MDNS=0 ADB_REJECT_KILL_SERVER=1 ADB_LOCAL_TRANSPORT_MAX_PORT=5683`
//!   and PID + argv verification before reaping.
//! - Discovers AVDs and installed SDK system images, launches emulators with quickboot-safe flags
//!   (`-feature -WiFiPacketStream`, `-no-snapshot-save`, `-crash-report-mode never`, isolated crash DB),
//!   and enforces strict boot readiness (`sys.boot_completed=1`, `init.svc.bootanim=stopped`,
//!   `pm path android`).
//! - Bridges `StreamKind::Adb` directly against the emulator's ADB server so remote `adb connect`
//!   works seamlessly even on Play Store (`ro.adb.secure=1`) images!

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot};

use super::runner::{CommandRunner, CommandSpec, RealRunner};
use crate::proto::{
    CatalogTemplate, DeviceCapabilities, DeviceInfo, DeviceKind, DeviceState, DriverKind, LeaseOptions, Platform,
};

/// Shared default ADB server port used by Android Studio and user shells; must never be hijacked.
pub const SHARED_ADB_PORT: u16 = 5037;
/// Default isolated ADB server port managed for emulators.
pub const DEFAULT_ISOLATED_ADB_PORT: u16 = 5038;
const CONSOLE_PORT_MIN: u16 = 5586;
const CONSOLE_PORT_MAX: u16 = 5682;

/// Configuration for the Android Emulator driver.
#[expect(clippy::struct_excessive_bools, reason = "TOML driver configuration flags")]
#[derive(Clone, Debug, Deserialize)]
pub struct AndroidEmuConfig {
    #[serde(default = "yes")]
    pub enabled: bool,
    /// Path to `adb` binary (auto-detected from `ANDROID_HOME` / `PATH` when unset).
    #[serde(default)]
    pub adb_bin: Option<String>,
    /// Path to `emulator` binary (auto-detected from `ANDROID_HOME` / `PATH` when unset).
    #[serde(default)]
    pub emulator_bin: Option<String>,
    /// Path to `avdmanager` binary (auto-detected when unset).
    #[serde(default)]
    pub avdmanager_bin: Option<String>,
    /// Isolated private ADB server port (default `5038`; port `5037` is refused).
    #[serde(default = "d_adb_port")]
    pub adb_server_port: u16,
    /// Directory storing managed AVDs and ADB server metadata.
    #[serde(default)]
    pub avd_home: Option<PathBuf>,
    /// Directory storing isolated crash reporting DB (`ANDROID_EMU_CRASH_REPORTING_DATABASE`).
    #[serde(default)]
    pub crash_db_dir: Option<PathBuf>,
    /// Run emulators headless (`-no-window`).
    #[serde(default = "yes")]
    pub headless: bool,
    /// Emulator GPU mode (`auto`, `host`, `swiftshader_indirect`, `off`, etc.).
    #[serde(default = "d_gpu")]
    pub gpu: String,
    /// Enable audio output (default false).
    #[serde(default)]
    pub audio: bool,
    /// Play boot animation (default false for faster startup).
    #[serde(default)]
    pub boot_animation: bool,
    /// Optional explicit CPU core count passed as `-cores <n>`.
    #[serde(default)]
    pub cores: Option<u32>,
    /// Boot readiness timeout in seconds (default 300s).
    #[serde(default = "d_boot_timeout")]
    pub boot_timeout_secs: u64,
    /// Also discover existing user AVDs and running emulators on the shared ADB server (`5037`).
    #[serde(default = "yes")]
    pub adopt_existing: bool,
    /// AVD names or serials (globs) to exclude from discovery.
    #[serde(default)]
    pub exclude: Vec<String>,
}

fn yes() -> bool {
    true
}
fn d_adb_port() -> u16 {
    DEFAULT_ISOLATED_ADB_PORT
}
fn d_gpu() -> String {
    "auto".into()
}
fn d_boot_timeout() -> u64 {
    300
}

impl Default for AndroidEmuConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            adb_bin: None,
            emulator_bin: None,
            avdmanager_bin: None,
            adb_server_port: DEFAULT_ISOLATED_ADB_PORT,
            avd_home: None,
            crash_db_dir: None,
            headless: true,
            gpu: d_gpu(),
            audio: false,
            boot_animation: false,
            cores: None,
            boot_timeout_secs: d_boot_timeout(),
            adopt_existing: true,
            exclude: Vec::new(),
        }
    }
}

/// On-disk record of the isolated ADB server process we spawned (used for safe PID+argv reaping).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdbServerRecord {
    pub pid: u32,
    pub port: u16,
    pub started_at: i64,
}

/// Validate that `port` is a non-privileged TCP port and NOT the shared `5037` ADB server port.
pub fn validate_adb_server_port(port: u16) -> Result<u16> {
    if port < 1024 {
        bail!("invalid isolated adb_server_port {port}: must be in 1024..=65535");
    }
    if port == SHARED_ADB_PORT {
        bail!(
            "refusing adb_server_port {SHARED_ADB_PORT}: port {SHARED_ADB_PORT} belongs to the shared host adb server"
        );
    }
    Ok(port)
}

/// Containment environment variables for the isolated private ADB server.
pub fn isolated_adb_env(port: u16) -> Vec<(String, String)> {
    vec![
        ("ADB_EMU".into(), "0".into()),
        ("ADB_USB".into(), "0".into()),
        ("ADB_MDNS".into(), "0".into()),
        ("ADB_REJECT_KILL_SERVER".into(), "1".into()),
        ("ADB_LOCAL_TRANSPORT_MAX_PORT".into(), "5683".into()),
        ("ANDROID_ADB_SERVER_PORT".into(), port.to_string()),
    ]
}

/// Verify that a process command line belongs to our isolated `adb -P <port> nodaemon server`.
///
/// Prevents killing an unrelated process if a PID from a stale record was recycled by the OS.
pub fn is_own_adb_server_cmdline(cmdline: &str, port: u16) -> bool {
    let tokens: Vec<&str> = cmdline.split_whitespace().collect();
    if tokens.is_empty() {
        return false;
    }
    let has_adb_bin = tokens.iter().any(|tok| {
        let base = tok.rsplit(['/', '\\']).next().unwrap_or(tok);
        base.eq_ignore_ascii_case("adb") || base.eq_ignore_ascii_case("adb.exe")
    });
    let port_str = port.to_string();
    let has_port = tokens.windows(2).any(|w| w[0] == "-P" && w[1] == port_str);
    let has_nodaemon = tokens.contains(&"nodaemon");
    has_adb_bin && has_port && has_nodaemon
}

/// Build safe emulator launch flags for `avd_name` on `console_port`.
pub fn emulator_launch_args(
    avd_name: &str,
    console_port: u16,
    cfg: &AndroidEmuConfig,
    snapshot: Option<&str>,
) -> Vec<String> {
    let mut args = vec![
        "-avd".into(),
        avd_name.into(),
        "-port".into(),
        console_port.to_string(),
        "-no-snapshot-save".into(),
        // Prevents cloned snapshots from colliding on netsimd's shared Wi-Fi MAC network.
        "-feature".into(),
        "-WiFiPacketStream".into(),
        "-crash-report-mode".into(),
        "never".into(),
    ];
    if cfg.headless {
        args.push("-no-window".into());
    }
    if !cfg.audio {
        args.push("-no-audio".into());
    }
    if !cfg.boot_animation {
        args.push("-no-boot-anim".into());
    }
    if !cfg.gpu.is_empty() && cfg.gpu != "auto" {
        args.push("-gpu".into());
        args.push(cfg.gpu.clone());
    }
    if let Some(cores) = cfg.cores
        && cores > 0
    {
        args.push("-cores".into());
        args.push(cores.to_string());
    }
    if let Some(snap) = snapshot {
        args.push("-snapshot".into());
        args.push(snap.into());
    }
    args
}

/// Build isolated environment variables for launching an emulator.
pub fn emulator_launch_env(cfg: &AndroidEmuConfig, avd_home: &Path, crash_db: &Path) -> Vec<(String, String)> {
    vec![
        ("ANDROID_ADB_SERVER_PORT".into(), cfg.adb_server_port.to_string()),
        ("ANDROID_AVD_HOME".into(), avd_home.display().to_string()),
        (
            "ANDROID_EMU_CRASH_REPORTING_DATABASE".into(),
            crash_db.display().to_string(),
        ),
    ]
}

/// Strict readiness check for a booted Android emulator (especially after snapshot restore).
pub fn is_boot_ready(boot_completed: &str, bootanim: &str, pm_path_android: &str) -> bool {
    let completed = boot_completed.trim() == "1";
    let anim = bootanim.trim();
    let anim_done = anim.is_empty() || anim == "stopped";
    let pm_ok = pm_path_android.contains("package:");
    completed && anim_done && pm_ok
}

/// Parse `emulator -list-avds` stdout, filtering diagnostic `INFO |` / `WARNING |` lines.
pub fn parse_avd_list(stdout: &str) -> Vec<String> {
    stdout
        .lines()
        .map(str::trim)
        .filter(|l| {
            !l.is_empty()
                && !l.starts_with("INFO")
                && !l.starts_with("WARNING")
                && !l.starts_with("ERROR")
                && !l.contains(' ')
        })
        .map(str::to_string)
        .collect()
}

/// Parse `adb devices` stdout into `(serial, state)` pairs.
pub fn parse_adb_devices_output(stdout: &str) -> Vec<(String, String)> {
    stdout
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("List of devices") && !l.starts_with('*'))
        .filter_map(|l| {
            let mut it = l.split_whitespace();
            Some((it.next()?.to_string(), it.next()?.to_string()))
        })
        .collect()
}

/// Extract `(model, api_level, image_tag)` from an AVD `config.ini` file.
pub fn parse_avd_config_ini(ini: &str) -> (String, String, Option<String>) {
    let mut model = String::new();
    let mut api = String::new();
    let mut tag = None;

    for line in ini.lines() {
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let val = v.trim();
        match key {
            "hw.device.name" => {
                model = val.to_string();
            }
            "image.sysdir.1" => {
                // Example: system-images/android-35/google_apis_playstore/arm64-v8a/
                let parts: Vec<&str> = val.split(['/', '\\']).filter(|p| !p.is_empty()).collect();
                if let Some(pos) = parts.iter().position(|p| p.starts_with("android-")) {
                    if let Some(rest) = parts[pos].strip_prefix("android-") {
                        api = rest.to_string();
                    }
                    if let Some(t) = parts.get(pos + 1) {
                        tag = Some((*t).to_string());
                    }
                }
            }
            _ => {}
        }
    }
    (model, api, tag)
}

/// Extract `"WxH"` display resolution from `hw.lcd.width` / `hw.lcd.height` in an AVD `config.ini`.
pub fn parse_avd_screen_size(ini: &str) -> Option<String> {
    let mut w: Option<u32> = None;
    let mut h: Option<u32> = None;
    for line in ini.lines() {
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        match k.trim() {
            "hw.lcd.width" => w = v.trim().parse::<u32>().ok().filter(|&n| n > 0),
            "hw.lcd.height" => h = v.trim().parse::<u32>().ok().filter(|&n| n > 0),
            _ => {}
        }
    }
    Some(format!("{}x{}", w?, h?))
}

/// Discover installed Android SDK system images under `<sdk_root>/system-images`.
pub fn scan_system_images(sdk_root: &Path, agent_id: &str) -> Vec<CatalogTemplate> {
    let mut out = Vec::new();
    let sys_dir = sdk_root.join("system-images");
    let Ok(apis) = std::fs::read_dir(sys_dir) else {
        return out;
    };
    for api_ent in apis.flatten() {
        let api_name = api_ent.file_name().to_string_lossy().to_string();
        let Some(os_version) = api_name.strip_prefix("android-").map(str::to_string) else {
            continue;
        };
        let Ok(tags) = std::fs::read_dir(api_ent.path()) else {
            continue;
        };
        for tag_ent in tags.flatten() {
            if !tag_ent.path().is_dir() {
                continue;
            }
            let tag = tag_ent.file_name().to_string_lossy().to_string();
            let Ok(abis) = std::fs::read_dir(tag_ent.path()) else {
                continue;
            };
            for abi_ent in abis.flatten() {
                if !abi_ent.path().is_dir() {
                    continue;
                }
                let abi = abi_ent.file_name().to_string_lossy().to_string();
                let model = format!("Pixel ({tag})");
                out.push(CatalogTemplate {
                    id: format!("android-emu:{os_version}:{tag}:{abi}"),
                    platform: Platform::Android,
                    driver: DriverKind::AndroidEmulator,
                    model,
                    class: Some("phone".into()),
                    os_version: os_version.clone(),
                    image_tag: Some(tag.clone()),
                    agents: vec![agent_id.to_string()],
                });
            }
        }
    }
    out.sort_by(|a, b| a.id.cmp(&b.id));
    out
}

/// Detect the Android SDK root from `ANDROID_HOME`, `ANDROID_SDK_ROOT`, or standard OS defaults.
pub fn detect_sdk_root() -> Option<PathBuf> {
    for var in ["ANDROID_HOME", "ANDROID_SDK_ROOT"] {
        if let Ok(v) = std::env::var(var)
            && !v.trim().is_empty()
        {
            let p = PathBuf::from(v);
            if p.is_dir() {
                return Some(p);
            }
        }
    }
    let home = std::env::var("HOME").ok()?;
    for rel in ["Library/Android/sdk", "Android/Sdk"] {
        let p = PathBuf::from(&home).join(rel);
        if p.is_dir() {
            return Some(p);
        }
    }
    None
}

fn resolve_sdk_bin(configured: Option<&str>, sdk_rel: &str, fallback: &str) -> String {
    if let Some(bin) = configured
        && !bin.trim().is_empty()
    {
        return bin.to_string();
    }
    if let Some(root) = detect_sdk_root() {
        let candidate = root.join(sdk_rel);
        if candidate.is_file() {
            return candidate.display().to_string();
        }
    }
    fallback.to_string()
}

/// First-class Android Emulator + isolated ADB server driver.
pub struct AndroidEmu {
    cfg: AndroidEmuConfig,
    runner: Arc<dyn CommandRunner>,
    agent_id: String,
    adb_bin: String,
    emulator_bin: String,
    /// Active running emulators keyed by device id -> `(adb_server_port, serial)`.
    running_serials: Mutex<HashMap<String, (u16, String)>>,
    /// Ephemeral leases that should stop the emulator on release.
    ephemeral_leases: Mutex<HashSet<String>>,
    /// Serialize boots so console port allocation never races.
    boot_lock: Mutex<()>,
}

impl AndroidEmu {
    pub fn new(cfg: AndroidEmuConfig, agent_id: String) -> Self {
        Self::with_runner(cfg, Arc::new(RealRunner), agent_id)
    }

    pub fn with_runner(cfg: AndroidEmuConfig, runner: Arc<dyn CommandRunner>, agent_id: String) -> Self {
        let adb_bin = resolve_sdk_bin(cfg.adb_bin.as_deref(), "platform-tools/adb", "adb");
        let emulator_bin = resolve_sdk_bin(cfg.emulator_bin.as_deref(), "emulator/emulator", "emulator");
        Self {
            cfg,
            runner,
            agent_id,
            adb_bin,
            emulator_bin,
            running_serials: Mutex::default(),
            ephemeral_leases: Mutex::default(),
            boot_lock: Mutex::new(()),
        }
    }

    pub fn adb_server_port(&self) -> u16 {
        self.cfg.adb_server_port
    }

    pub fn adb_bin(&self) -> &str {
        &self.adb_bin
    }

    fn avd_home(&self) -> PathBuf {
        if let Some(dir) = &self.cfg.avd_home {
            return dir.clone();
        }
        std::env::var("ANDROID_AVD_HOME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var("HOME")
                    .ok()
                    .map(|h| PathBuf::from(h).join(".android/avd"))
            })
            .unwrap_or_else(|| PathBuf::from(".android/avd"))
    }

    fn state_dir(&self) -> PathBuf {
        self.cfg.crash_db_dir.clone().unwrap_or_else(|| self.avd_home())
    }

    fn crash_db_path(&self) -> PathBuf {
        self.state_dir().join("emu-crash.db")
    }

    fn adb_record_path(&self) -> PathBuf {
        self.state_dir().join("adb-server.json")
    }

    /// Ensure the isolated private ADB server is listening on `cfg.adb_server_port` (never `5037`).
    pub async fn ensure_adb_server(&self) -> Result<()> {
        let port = validate_adb_server_port(self.cfg.adb_server_port)?;
        if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return Ok(());
        }

        let state_dir = self.state_dir();
        std::fs::create_dir_all(&state_dir)?;
        let log_path = state_dir.join("adb-server.log");
        let log_file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&log_path)
            .with_context(|| format!("open {}", log_path.display()))?;

        let mut cmd = tokio::process::Command::new(&self.adb_bin);
        cmd.args(["-P", &port.to_string(), "nodaemon", "server"])
            .envs(isolated_adb_env(port))
            .stdin(std::process::Stdio::null())
            .stdout(log_file.try_clone()?)
            .stderr(log_file)
            .kill_on_drop(false);
        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = cmd
            .spawn()
            .with_context(|| format!("spawn isolated adb server on :{port}"))?;
        let pid = child.id().unwrap_or(0);
        let rec = AdbServerRecord {
            pid,
            port,
            started_at: crate::util::now(),
        };
        if let Ok(json) = serde_json::to_string_pretty(&rec) {
            let _ = std::fs::write(self.adb_record_path(), json);
        }
        tokio::spawn(async move {
            let _ = child.wait().await;
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while tokio::time::Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
                tracing::info!(port, pid, "isolated adb server listening");
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        bail!("isolated adb server did not start on :{port} within 10s");
    }

    /// Safely stop the isolated ADB server only after verifying PID + argv match our server.
    pub async fn stop_adb_server(&self) -> Result<bool> {
        let path = self.adb_record_path();
        let Ok(raw) = std::fs::read_to_string(&path) else {
            return Ok(false);
        };
        let Ok(rec) = serde_json::from_str::<AdbServerRecord>(&raw) else {
            return Ok(false);
        };
        let ps = self
            .runner
            .run(
                CommandSpec::new("/bin/ps")
                    .args(["-p", &rec.pid.to_string(), "-o", "args="])
                    .timeout(Duration::from_secs(5)),
            )
            .await?;
        let cmdline = ps.stdout_str();
        if !ps.success() || !is_own_adb_server_cmdline(&cmdline, rec.port) {
            let _ = std::fs::remove_file(&path);
            return Ok(false);
        }
        let _ = self
            .runner
            .run(
                CommandSpec::new("/bin/kill")
                    .args(["-TERM", &rec.pid.to_string()])
                    .timeout(Duration::from_secs(5)),
            )
            .await;
        let _ = std::fs::remove_file(&path);
        Ok(true)
    }

    async fn adb_run(&self, port: u16, args: &[&str], timeout: Duration) -> Result<super::runner::CommandOutput> {
        let port_str = port.to_string();
        let mut spec = CommandSpec::new(&self.adb_bin)
            .args(["-P", &port_str])
            .args(args.iter().copied())
            .env("ANDROID_ADB_SERVER_PORT", &port_str)
            .timeout(timeout);
        if port != SHARED_ADB_PORT {
            for (k, v) in isolated_adb_env(port) {
                spec = spec.env(k, v);
            }
        }
        self.runner.run(spec).await
    }

    async fn running_on_port(&self, port: u16) -> Vec<(String, String)> {
        let Ok(out) = self.adb_run(port, &["devices"], Duration::from_secs(5)).await else {
            return Vec::new();
        };
        if !out.success() {
            return Vec::new();
        }
        parse_adb_devices_output(&out.stdout_str())
            .into_iter()
            .filter(|(serial, _)| serial.starts_with("emulator-"))
            .collect()
    }

    async fn avd_name_for_serial(&self, port: u16, serial: &str) -> Option<String> {
        let out = self
            .adb_run(port, &["-s", serial, "emu", "avd", "name"], Duration::from_secs(5))
            .await
            .ok()?;
        if !out.success() {
            return None;
        }
        out.stdout_str()
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty() && *l != "OK")
            .map(str::to_string)
    }

    fn read_avd_facts(&self, avd_name: &str) -> (String, String, Option<String>, Option<String>) {
        let ini_path = self.avd_home().join(format!("{avd_name}.avd")).join("config.ini");
        std::fs::read_to_string(ini_path).ok().map_or_else(
            || (avd_name.to_string(), String::new(), None, None),
            |s| {
                let (m, a, t) = parse_avd_config_ini(&s);
                let screen = parse_avd_screen_size(&s);
                (m, a, t, screen)
            },
        )
    }

    /// Discover running emulators, stopped AVDs, and installed SDK system images.
    pub async fn scan(&self) -> (Vec<DeviceInfo>, Vec<CatalogTemplate>) {
        let mut devices = Vec::new();
        let mut seen_avds: HashSet<String> = HashSet::new();
        let mut running_map: HashMap<String, (u16, String)> = HashMap::new();

        let mut ports = Vec::new();
        if validate_adb_server_port(self.cfg.adb_server_port).is_ok() {
            ports.push(self.cfg.adb_server_port);
        }
        if self.cfg.adopt_existing {
            ports.push(SHARED_ADB_PORT);
        }

        for port in ports {
            for (serial, raw_state) in self.running_on_port(port).await {
                if self.cfg.exclude.iter().any(|g| crate::util::glob_match(g, &serial)) {
                    continue;
                }
                let avd = self
                    .avd_name_for_serial(port, &serial)
                    .await
                    .unwrap_or_else(|| serial.clone());
                if self.cfg.exclude.iter().any(|g| crate::util::glob_match(g, &avd)) {
                    continue;
                }
                let id = format!("android-emu-{avd}");
                if !seen_avds.insert(avd.clone()) {
                    continue;
                }
                let (state, detail) = match raw_state.as_str() {
                    "device" => (DeviceState::Ready, None),
                    other => (DeviceState::Unavailable, Some(other.to_string())),
                };
                let (mut model, mut os_version, image_tag, screen) = self.read_avd_facts(&avd);
                let mut props = BTreeMap::new();
                props.insert("avd".into(), avd.clone());
                props.insert("adb_server_port".into(), port.to_string());
                if let Some(tag) = &image_tag {
                    props.insert("image_tag".into(), tag.clone());
                }
                if let Some(sz) = screen {
                    props.insert("screen".into(), sz);
                }
                if state == DeviceState::Ready
                    && let Ok(out) = self
                        .adb_run(
                            port,
                            &["-s", &serial, "shell", "getprop", "ro.build.version.release"],
                            Duration::from_secs(5),
                        )
                        .await
                    && out.success()
                {
                    let rel = out.stdout_str().trim().to_string();
                    if !rel.is_empty() {
                        os_version = rel;
                    }
                }
                if model.is_empty() {
                    model.clone_from(&avd);
                }
                let mut tags = vec!["emulator".to_string()];
                if let Some(tag) = image_tag {
                    tags.push(tag);
                }
                running_map.insert(id.clone(), (port, serial.clone()));
                devices.push(DeviceInfo {
                    id,
                    platform: Platform::Android,
                    kind: DeviceKind::Virtual,
                    driver: Some(DriverKind::AndroidEmulator),
                    serial,
                    model,
                    name: avd,
                    os_version,
                    class: Some("phone".into()),
                    state,
                    detail,
                    tags,
                    capabilities: DeviceCapabilities {
                        adb: true,
                        agent_device: false,
                        stream: true,
                        mjpeg: true,
                        screenshot: true,
                    },
                    props,
                });
            }
        }

        // Also list stopped AVDs via `emulator -list-avds`.
        let avd_home = self.avd_home();
        let list_spec = CommandSpec::new(&self.emulator_bin)
            .arg("-list-avds")
            .env("ANDROID_AVD_HOME", avd_home.display().to_string())
            .timeout(Duration::from_secs(10));
        if let Ok(out) = self.runner.run(list_spec).await
            && out.success()
        {
            for avd in parse_avd_list(&out.stdout_str()) {
                if seen_avds.contains(&avd) || self.cfg.exclude.iter().any(|g| crate::util::glob_match(g, &avd)) {
                    continue;
                }
                seen_avds.insert(avd.clone());
                let (mut model, os_version, image_tag, screen) = self.read_avd_facts(&avd);
                if model.is_empty() {
                    model.clone_from(&avd);
                }
                let mut props = BTreeMap::new();
                props.insert("avd".into(), avd.clone());
                props.insert("adb_server_port".into(), self.cfg.adb_server_port.to_string());
                if let Some(sz) = screen {
                    props.insert("screen".into(), sz);
                }
                let mut tags = vec!["emulator".to_string()];
                if let Some(tag) = image_tag {
                    props.insert("image_tag".into(), tag.clone());
                    tags.push(tag);
                }
                devices.push(DeviceInfo {
                    id: format!("android-emu-{avd}"),
                    platform: Platform::Android,
                    kind: DeviceKind::Virtual,
                    driver: Some(DriverKind::AndroidEmulator),
                    serial: avd.clone(),
                    model,
                    name: avd,
                    os_version,
                    class: Some("phone".into()),
                    state: DeviceState::Stopped,
                    detail: None,
                    tags,
                    capabilities: DeviceCapabilities {
                        adb: true,
                        agent_device: false,
                        stream: true,
                        mjpeg: true,
                        screenshot: true,
                    },
                    props,
                });
            }
        }

        *self.running_serials.lock().await = running_map;
        devices.sort_by(|a, b| a.id.cmp(&b.id));

        let templates = detect_sdk_root().map_or_default(|root| scan_system_images(&root, &self.agent_id));
        (devices, templates)
    }

    async fn allocate_console_port(&self) -> Result<u16> {
        let used: HashSet<u16> = self
            .running_serials
            .lock()
            .await
            .values()
            .filter_map(|(_, s)| s.strip_prefix("emulator-").and_then(|p| p.parse::<u16>().ok()))
            .collect();
        let mut port = CONSOLE_PORT_MIN;
        while port <= CONSOLE_PORT_MAX {
            if !used.contains(&port)
                && std::net::TcpListener::bind(("127.0.0.1", port)).is_ok()
                && std::net::TcpListener::bind(("127.0.0.1", port + 1)).is_ok()
            {
                return Ok(port);
            }
            port = port.saturating_add(2);
        }
        bail!("no free Android emulator console port in {CONSOLE_PORT_MIN}..={CONSOLE_PORT_MAX}");
    }

    /// Resolve the active `(adb_server_port, emulator_serial)` for a device.
    pub async fn active_target(&self, d: &DeviceInfo) -> (u16, String) {
        if let Some((port, serial)) = self.running_serials.lock().await.get(&d.id) {
            return (*port, serial.clone());
        }
        let port = d
            .props
            .get("adb_server_port")
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(self.cfg.adb_server_port);
        (port, d.serial.clone())
    }

    /// Prepare an emulator for a lease: ensure isolated ADB server, boot if stopped, wait for strict
    /// boot readiness (`sys.boot_completed=1`, `bootanim=stopped`, `pm path android`), and wake screen.
    pub async fn prepare(&self, d: &DeviceInfo, lease_id: &str, options: &LeaseOptions) -> Result<()> {
        if options.ephemeral {
            self.ephemeral_leases.lock().await.insert(lease_id.to_string());
        }

        let (port, serial) = if d.state == DeviceState::Ready {
            self.active_target(d).await
        } else {
            let _guard = self.boot_lock.lock().await;
            self.ensure_adb_server().await?;
            let console_port = self.allocate_console_port().await?;
            let serial = format!("emulator-{console_port}");
            let avd_name = d.props.get("avd").map_or(d.name.as_str(), String::as_str);
            let avd_home = self.avd_home();
            let crash_db = self.crash_db_path();
            let args = emulator_launch_args(avd_name, console_port, &self.cfg, options.baseline.as_deref());
            let env = emulator_launch_env(&self.cfg, &avd_home, &crash_db);

            let state_dir = self.state_dir();
            std::fs::create_dir_all(&state_dir)?;
            let log_path = state_dir.join(format!("emulator-{avd_name}.log"));
            let log = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&log_path)
                .with_context(|| format!("open {}", log_path.display()))?;

            let mut cmd = tokio::process::Command::new(&self.emulator_bin);
            cmd.args(&args)
                .envs(env)
                .stdin(std::process::Stdio::null())
                .stdout(log.try_clone()?)
                .stderr(log)
                .kill_on_drop(false);
            #[cfg(unix)]
            cmd.process_group(0);

            let mut child = cmd.spawn().with_context(|| format!("spawn emulator for {avd_name}"))?;
            tokio::spawn(async move {
                let _ = child.wait().await;
            });

            self.wait_until_ready(self.cfg.adb_server_port, &serial, console_port)
                .await?;
            self.running_serials
                .lock()
                .await
                .insert(d.id.clone(), (self.cfg.adb_server_port, serial.clone()));
            (self.cfg.adb_server_port, serial)
        };

        let _ = self
            .adb_run(
                port,
                &["-s", &serial, "shell", "svc", "power", "stayon", "true"],
                Duration::from_secs(10),
            )
            .await;
        let _ = self
            .adb_run(
                port,
                &["-s", &serial, "shell", "input", "keyevent", "KEYCODE_WAKEUP"],
                Duration::from_secs(10),
            )
            .await;
        let _ = self
            .adb_run(
                port,
                &["-s", &serial, "shell", "wm", "dismiss-keyguard"],
                Duration::from_secs(10),
            )
            .await;
        Ok(())
    }

    async fn wait_until_ready(&self, adb_port: u16, serial: &str, console_port: u16) -> Result<()> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(self.cfg.boot_timeout_secs.max(30));
        let started = tokio::time::Instant::now();
        while tokio::time::Instant::now() < deadline {
            if started.elapsed() >= Duration::from_secs(5) {
                let _ = register_emulator_with_adb(adb_port, console_port + 1).await;
            }
            let bc = self
                .adb_run(
                    adb_port,
                    &["-s", serial, "shell", "getprop", "sys.boot_completed"],
                    Duration::from_secs(10),
                )
                .await;
            if let Ok(bc_out) = bc
                && bc_out.success()
                && bc_out.stdout_str().trim() == "1"
            {
                let anim = self
                    .adb_run(
                        adb_port,
                        &["-s", serial, "shell", "getprop", "init.svc.bootanim"],
                        Duration::from_secs(10),
                    )
                    .await
                    .map_or_default(|o| o.stdout_str().into_owned());
                let pm = self
                    .adb_run(
                        adb_port,
                        &["-s", serial, "shell", "pm", "path", "android"],
                        Duration::from_secs(10),
                    )
                    .await
                    .map_or_default(|o| o.stdout_str().into_owned());
                if is_boot_ready("1", &anim, &pm) {
                    return Ok(());
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        bail!(
            "emulator {serial} did not finish booting within {}s",
            self.cfg.boot_timeout_secs
        );
    }

    /// Reboot an emulator under an active lease (used by crash recovery).
    pub async fn reboot(&self, d: &DeviceInfo) -> Result<()> {
        let (port, serial) = self.active_target(d).await;
        let _ = self
            .adb_run(port, &["-s", &serial, "emu", "kill"], Duration::from_secs(15))
            .await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut stopped = d.clone();
        stopped.state = DeviceState::Stopped;
        self.prepare(&stopped, "", &LeaseOptions::default()).await
    }

    /// Release a leased emulator: clears forwards/reverses and shuts down if `stop` or ephemeral.
    pub async fn release(&self, d: &DeviceInfo, lease_id: &str, stop: bool) {
        let ephemeral = self.ephemeral_leases.lock().await.remove(lease_id);
        let (port, serial) = self.active_target(d).await;
        let _ = self
            .adb_run(
                port,
                &["-s", &serial, "forward", "--remove-all"],
                Duration::from_secs(5),
            )
            .await;
        let _ = self
            .adb_run(
                port,
                &["-s", &serial, "reverse", "--remove-all"],
                Duration::from_secs(5),
            )
            .await;
        if stop || ephemeral {
            let _ = self
                .adb_run(port, &["-s", &serial, "emu", "kill"], Duration::from_secs(20))
                .await;
            self.running_serials.lock().await.remove(&d.id);
        }
    }

    /// Capture a PNG screenshot from the emulator via `adb exec-out screencap -p`.
    pub async fn screenshot(&self, d: &DeviceInfo) -> Result<Vec<u8>> {
        let (port, serial) = self.active_target(d).await;
        let out = self
            .adb_run(
                port,
                &["-s", &serial, "exec-out", "screencap", "-p"],
                Duration::from_secs(15),
            )
            .await
            .context("emulator screencap")?;
        if !out.success() || out.stdout.is_empty() {
            bail!("emulator screencap failed: {}", out.stderr_str().trim());
        }
        Ok(out.stdout)
    }

    /// Capture recent emulator logcat output (`adb -P <port> -s <serial> logcat -d -t <lines>`).
    pub async fn logs(&self, d: &DeviceInfo, lines: u32, filter: Option<&str>) -> Result<String> {
        let limit = lines.clamp(1, 10_000);
        let limit_str = limit.to_string();
        let (port, serial) = self.active_target(d).await;
        let out = self
            .adb_run(
                port,
                &["-s", &serial, "logcat", "-d", "-t", &limit_str],
                Duration::from_secs(20),
            )
            .await
            .context("emulator logcat")?;
        if !out.success() {
            bail!("emulator logcat failed: {}", out.stderr_str().trim());
        }
        Ok(super::stream::filter_and_cap_logs(
            &out.stdout_str(),
            limit,
            filter,
            super::stream::MAX_LOGS_BYTES,
        ))
    }

    /// Serve the adbd wire bridge for an emulator, routing to whichever ADB server port owns it.
    pub async fn serve_adb_bridge<S>(&self, io: S, d: &DeviceInfo) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Send + 'static,
    {
        let (port, serial) = self.active_target(d).await;
        let addr = format!("127.0.0.1:{port}");
        if addr == crate::adb::server() {
            crate::adb::serve_bridge(io, serial).await
        } else {
            serve_bridge_on_addr(io, addr, serial).await
        }
    }
}

/// Announce an emulator's ADB port to an isolated ADB server with `ADB_EMU=0`.
async fn register_emulator_with_adb(adb_server_port: u16, emu_adb_port: u16) -> Result<()> {
    let mut s = TcpStream::connect(("127.0.0.1", adb_server_port)).await?;
    send_adb_req(&mut s, &format!("host:emulator:{emu_adb_port}")).await
}

// ---------------- Isolated ADB server wire bridge ----------------

const A_CNXN: u32 = 0x4e58_4e43;
const A_OPEN: u32 = 0x4e45_504f;
const A_OKAY: u32 = 0x5941_4b4f;
const A_CLSE: u32 = 0x4553_4c43;
const A_WRTE: u32 = 0x4554_5257;
const A_VERSION: u32 = 0x0100_0001;
const MAX_PAYLOAD: u32 = 256 * 1024;

async fn send_adb_req(s: &mut TcpStream, req: &str) -> Result<()> {
    s.write_all(format!("{:04x}{req}", req.len()).as_bytes()).await?;
    let mut status = [0u8; 4];
    s.read_exact(&mut status).await?;
    match &status {
        b"OKAY" => Ok(()),
        b"FAIL" => {
            let msg = read_adb_hex_string(s).await.unwrap_or_default();
            bail!("adb: {req}: {msg}")
        }
        other => bail!("adb: {req}: unexpected status {:?}", String::from_utf8_lossy(other)),
    }
}

async fn read_adb_hex_string(s: &mut TcpStream) -> Result<String> {
    let mut len = [0u8; 4];
    s.read_exact(&mut len).await?;
    let n = usize::from_str_radix(std::str::from_utf8(&len)?, 16)?;
    let mut buf = vec![0u8; n];
    s.read_exact(&mut buf).await?;
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

async fn open_adb_service(addr: &str, serial: &str, service: &str) -> Result<TcpStream> {
    let mut s = TcpStream::connect(addr).await.context("connect isolated adb server")?;
    send_adb_req(&mut s, &format!("host:transport:{serial}")).await?;
    send_adb_req(&mut s, service).await?;
    Ok(s)
}

async fn host_adb_query(addr: &str, req: &str) -> Result<String> {
    let mut s = TcpStream::connect(addr).await.context("connect isolated adb server")?;
    send_adb_req(&mut s, req).await?;
    read_adb_hex_string(&mut s).await
}

struct EmuMsg {
    cmd: u32,
    arg0: u32,
    arg1: u32,
    data: Vec<u8>,
}

async fn read_emu_msg<R: AsyncRead + Unpin>(r: &mut R, max: u32) -> Result<EmuMsg> {
    let mut h = [0u8; 24];
    r.read_exact(&mut h).await?;
    let (cmd, arg0, arg1, len) = crate::adb::parse_header(&h, max)?;
    let mut data = vec![0u8; len as usize];
    r.read_exact(&mut data).await?;
    Ok(EmuMsg { cmd, arg0, arg1, data })
}

struct EmuStream {
    remote_id: u32,
    to_dev: mpsc::Sender<Vec<u8>>,
    window: Arc<Semaphore>,
    abort: Option<tokio::task::AbortHandle>,
    accepted: Option<oneshot::Sender<u32>>,
}

struct EmuBridge {
    addr: String,
    serial: String,
    max_payload: u32,
    out: mpsc::Sender<Vec<u8>>,
    streams: Arc<Mutex<HashMap<u32, EmuStream>>>,
    next_id: AtomicU32,
    reverses: Mutex<HashMap<String, tokio::task::AbortHandle>>,
}

impl EmuBridge {
    fn new_id(&self) -> u32 {
        loop {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    async fn add_stream(
        &self,
        local_id: u32,
        remote_id: u32,
        accepted: Option<oneshot::Sender<u32>>,
    ) -> (mpsc::Receiver<Vec<u8>>, Arc<Semaphore>) {
        let (tx, rx) = mpsc::channel(16);
        let window = Arc::new(Semaphore::new(1));
        self.streams.lock().await.insert(
            local_id,
            EmuStream {
                remote_id,
                to_dev: tx,
                window: window.clone(),
                abort: None,
                accepted,
            },
        );
        (rx, window)
    }

    async fn set_abort(&self, local_id: u32, h: tokio::task::AbortHandle) {
        if let Some(st) = self.streams.lock().await.get_mut(&local_id) {
            st.abort = Some(h);
        }
    }

    async fn reverse_forward(self: &Arc<Self>, rest: &str, remote_id: u32) {
        let (norebind, rule) = match rest.strip_prefix("norebind:") {
            Some(r) => (true, r),
            None => (false, rest),
        };
        let Some((spec_dev, spec_client)) = rule.split_once(';') else {
            let _ = self.out.send(crate::adb::encode(A_CLSE, 0, remote_id, &[])).await;
            return;
        };
        let Ok(listener) = tokio::net::TcpListener::bind("127.0.0.1:0").await else {
            let _ = self.out.send(crate::adb::encode(A_CLSE, 0, remote_id, &[])).await;
            return;
        };
        let port = listener.local_addr().map_or(0, |a| a.port());
        let me = self.clone();
        let client_spec = spec_client.to_string();
        let acceptor = tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                let me2 = me.clone();
                let spec = client_spec.clone();
                tokio::spawn(async move { me2.reverse_conn(sock, spec).await });
            }
        });
        if let Some(old) = self
            .reverses
            .lock()
            .await
            .insert(spec_dev.to_string(), acceptor.abort_handle())
        {
            old.abort();
        }
        let service = format!(
            "reverse:forward:{}{spec_dev};tcp:{port}",
            if norebind { "norebind:" } else { "" }
        );
        self.clone().open_from_client(service, remote_id).await;
    }

    async fn reverse_conn(self: Arc<Self>, sock: TcpStream, spec_client: String) {
        let local_id = self.new_id();
        let (tx, rx) = oneshot::channel();
        let (to_dev, window) = self.add_stream(local_id, 0, Some(tx)).await;
        let mut svc = spec_client.into_bytes();
        svc.push(0);
        if self
            .out
            .send(crate::adb::encode(A_OPEN, local_id, 0, &svc))
            .await
            .is_err()
        {
            return;
        }
        let Ok(Ok(remote_id)) = tokio::time::timeout(Duration::from_secs(15), rx).await else {
            self.streams.lock().await.remove(&local_id);
            return;
        };
        let me = self.clone();
        let h = tokio::spawn(async move { me.pump_stream(sock, local_id, remote_id, to_dev, window).await });
        self.set_abort(local_id, h.abort_handle()).await;
    }

    async fn open_from_client(self: Arc<Self>, service: String, remote_id: u32) {
        let local_id = self.new_id();
        let (to_dev, window) = self.add_stream(local_id, remote_id, None).await;
        let me = self.clone();
        let h = tokio::spawn(async move {
            let Ok(sock) = open_adb_service(&me.addr, &me.serial, &service).await else {
                me.streams.lock().await.remove(&local_id);
                let _ = me.out.send(crate::adb::encode(A_CLSE, 0, remote_id, &[])).await;
                return;
            };
            if me
                .out
                .send(crate::adb::encode(A_OKAY, local_id, remote_id, &[]))
                .await
                .is_err()
            {
                return;
            }
            me.pump_stream(sock, local_id, remote_id, to_dev, window).await;
        });
        self.set_abort(local_id, h.abort_handle()).await;
    }

    async fn pump_stream(
        &self,
        sock: TcpStream,
        local_id: u32,
        remote_id: u32,
        mut to_dev: mpsc::Receiver<Vec<u8>>,
        window: Arc<Semaphore>,
    ) {
        let _ = sock.set_nodelay(true);
        let (mut srd, mut swr) = sock.into_split();
        let up = tokio::spawn(async move {
            while let Some(buf) = to_dev.recv().await {
                if swr.write_all(&buf).await.is_err() {
                    return;
                }
            }
            let _ = swr.shutdown().await;
        });
        let mut buf = vec![0u8; self.max_payload as usize];
        loop {
            let n = match srd.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            let Ok(permit) = window.acquire().await else { break };
            permit.forget();
            if self
                .out
                .send(crate::adb::encode(A_WRTE, local_id, remote_id, &buf[..n]))
                .await
                .is_err()
            {
                break;
            }
        }
        up.abort();
        if self.streams.lock().await.remove(&local_id).is_some() {
            let _ = self
                .out
                .send(crate::adb::encode(A_CLSE, local_id, remote_id, &[]))
                .await;
        }
    }
}

async fn serve_bridge_on_addr<S>(io: S, addr: String, serial: String) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (mut rd, mut wr) = tokio::io::split(io);
    let (out_tx, mut out_rx) = mpsc::channel::<Vec<u8>>(64);
    let writer = tokio::spawn(async move {
        while let Some(buf) = out_rx.recv().await {
            if wr.write_all(&buf).await.is_err() {
                break;
            }
        }
        let _ = wr.shutdown().await;
    });

    let first = read_emu_msg(&mut rd, MAX_PAYLOAD).await?;
    if first.cmd != A_CNXN {
        bail!("expected CNXN, got {:#x}", first.cmd);
    }
    let max_payload = first.arg1.clamp(4096, MAX_PAYLOAD);
    let feats: Vec<String> = host_adb_query(&addr, &format!("host-serial:{serial}:features"))
        .await
        .map_err(|e| anyhow!("features of {serial} on {addr}: {e}"))?
        .split(',')
        .map(str::trim)
        .filter(|f| !f.is_empty() && *f != "delayed_ack")
        .map(str::to_string)
        .collect();
    let banner = format!("device::ro.product.model=emulator;features={}", feats.join(","));
    out_tx
        .send(crate::adb::encode(A_CNXN, A_VERSION, max_payload, banner.as_bytes()))
        .await?;

    let b = Arc::new(EmuBridge {
        addr: addr.clone(),
        serial: serial.clone(),
        max_payload,
        out: out_tx,
        streams: Arc::default(),
        next_id: AtomicU32::new(1),
        reverses: Mutex::default(),
    });

    while let Ok(m) = read_emu_msg(&mut rd, max_payload).await {
        match m.cmd {
            A_OPEN => {
                let service = String::from_utf8_lossy(&m.data).trim_end_matches('\0').to_string();
                match service.strip_prefix("reverse:forward:") {
                    Some(rest) => b.reverse_forward(rest, m.arg0).await,
                    None => b.clone().open_from_client(service, m.arg0).await,
                }
            }
            A_WRTE => {
                let local_id = m.arg1;
                let s = b
                    .streams
                    .lock()
                    .await
                    .get(&local_id)
                    .map(|s| (s.to_dev.clone(), s.remote_id));
                if let Some((tx, remote_id)) = s
                    && tx.send(m.data).await.is_ok()
                {
                    let _ = b.out.send(crate::adb::encode(A_OKAY, local_id, remote_id, &[])).await;
                }
            }
            A_OKAY => {
                if let Some(s) = b.streams.lock().await.get_mut(&m.arg1) {
                    match s.accepted.take() {
                        Some(tx) => {
                            s.remote_id = m.arg0;
                            let _ = tx.send(m.arg0);
                        }
                        None => s.window.add_permits(1),
                    }
                }
            }
            A_CLSE => {
                if let Some(st) = b.streams.lock().await.remove(&m.arg1)
                    && let Some(a) = st.abort
                {
                    a.abort();
                }
            }
            _ => {}
        }
    }

    for (_, st) in b.streams.lock().await.drain() {
        if let Some(a) = st.abort {
            a.abort();
        }
    }
    let revs: Vec<(String, tokio::task::AbortHandle)> = b.reverses.lock().await.drain().collect();
    for (spec, h) in revs {
        h.abort();
        if let Ok(mut s) = open_adb_service(&addr, &serial, &format!("reverse:killforward:{spec}")).await {
            let mut sink = Vec::new();
            let _ = tokio::time::timeout(Duration::from_secs(2), s.read_to_end(&mut sink)).await;
        }
    }
    drop(b);
    let _ = tokio::time::timeout(Duration::from_secs(2), writer).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::runner::{CommandOutput, FakeRunner};

    #[tokio::test]
    async fn android_emu_logs_uses_isolated_adb_port() {
        let runner = Arc::new(FakeRunner::new());
        runner.on_prefix(
            "adb",
            &["-P", "5038", "-s", "emulator-5586", "logcat", "-d", "-t", "25"],
            CommandOutput::ok("I/Sys: boot ok\nW/App: slow frame\n"),
        );
        let cfg = AndroidEmuConfig {
            adb_bin: Some("adb".into()),
            adb_server_port: 5038,
            ..AndroidEmuConfig::default()
        };
        let drv = AndroidEmu::with_runner(cfg, runner, "agent-emu".into());
        let mut props = BTreeMap::new();
        props.insert("adb_server_port".into(), "5038".into());
        let dev = DeviceInfo {
            id: "android-emu-Pixel_9".into(),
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
            props,
        };
        let out = drv.logs(&dev, 25, Some("SLOW")).await.unwrap();
        assert_eq!(out, "W/App: slow frame\n");
    }
}

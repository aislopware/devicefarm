//! Physical Android phones on the local adb server: discovery, lease preparation, optional
//! clean-slate package teardown, screenshots, and release tidy-up.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use serde::Deserialize;
use tokio::sync::Mutex;

use super::Agent;
use super::android_emu::parse_adb_devices_output;
use super::runner::{CommandRunner, CommandSpec, RealRunner};
use crate::adb;
use crate::proto::{DeviceCapabilities, DeviceInfo, DeviceKind, DeviceState, DriverKind, Platform};

#[derive(Debug, Deserialize, Clone)]
pub struct AndroidConfig {
    #[serde(default = "yes")]
    pub enabled: bool,
    /// Serials (globs) to leave out of the farm.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Packages to force-stop when a lease ends (globs are not supported; exact names).
    #[serde(default)]
    pub stop_on_release: Vec<String>,
    /// Opt-in clean-slate mode: snapshot third-party packages on lease start and uninstall any
    /// packages installed during the lease on release.
    #[serde(default)]
    pub clean_apps_on_release: bool,
    /// Include network-attached `ip:port` Android devices in addition to USB devices.
    #[serde(default)]
    pub network_devices: bool,
    /// Optional explicit `adb` binary path (uses direct TCP adb protocol when omitted).
    #[serde(default)]
    pub adb_bin: Option<String>,
}

fn yes() -> bool {
    true
}

impl Default for AndroidConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            exclude: Vec::new(),
            stop_on_release: Vec::new(),
            clean_apps_on_release: false,
            network_devices: false,
            adb_bin: None,
        }
    }
}

/// Parse `getprop` stdout (`[key]: [value]` lines) into a key-value map.
pub fn parse_getprop(out: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for line in out.lines() {
        if let Some((k, v)) = line.split_once("]: [") {
            map.insert(
                k.trim_start_matches('[').to_string(),
                v.trim_end_matches(']').to_string(),
            );
        }
    }
    map
}

/// Parse `pm list packages -3` stdout into a sorted, deduplicated list of package names.
pub fn parse_third_party_packages(out: &str) -> Vec<String> {
    let mut pkgs: Vec<String> = out
        .lines()
        .map(str::trim)
        .filter_map(|line| line.strip_prefix("package:").or((!line.is_empty()).then_some(line)))
        .map(str::trim)
        .filter(|pkg| !pkg.is_empty() && !pkg.contains(char::is_whitespace))
        .map(str::to_string)
        .collect();
    pkgs.sort();
    pkgs.dedup();
    pkgs
}

/// Return sorted package names present in `after` that were not present in `before`.
pub fn diff_installed_packages(before: &[String], after: &[String]) -> Vec<String> {
    let known: HashSet<&str> = before.iter().map(String::as_str).collect();
    let mut added: Vec<String> = after
        .iter()
        .filter(|pkg| !known.contains(pkg.as_str()))
        .cloned()
        .collect();
    added.sort();
    added.dedup();
    added
}

/// getprop facts change rarely: cache them per serial.
#[derive(Clone)]
struct Facts {
    model: String,
    name: String,
    os: String,
    class: String,
    props: BTreeMap<String, String>,
    at: Instant,
}

pub struct Android {
    cfg: AndroidConfig,
    runner: Arc<dyn CommandRunner>,
    use_tcp_adb: bool,
    facts: Mutex<HashMap<String, Facts>>,
    pkg_snapshots: Mutex<HashMap<String, Vec<String>>>,
}

impl Android {
    pub fn new(cfg: AndroidConfig) -> Self {
        let use_tcp_adb = cfg.adb_bin.is_none();
        Self {
            cfg,
            runner: Arc::new(RealRunner),
            use_tcp_adb,
            facts: Mutex::default(),
            pkg_snapshots: Mutex::default(),
        }
    }

    pub fn with_runner(cfg: AndroidConfig, runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            cfg,
            runner,
            use_tcp_adb: false,
            facts: Mutex::default(),
            pkg_snapshots: Mutex::default(),
        }
    }

    pub fn adb_bin(&self) -> &str {
        self.cfg.adb_bin.as_deref().unwrap_or("adb")
    }

    /// Rescan as soon as adb reports a device change.
    pub fn spawn_tracker(&self, agent: Arc<Agent>) {
        if !self.use_tcp_adb {
            return;
        }
        tokio::spawn(async move {
            loop {
                let (tx, mut rx) = tokio::sync::mpsc::channel(8);
                let t = tokio::spawn(adb::track_devices(tx));
                while rx.recv().await.is_some() {
                    agent.rescan.notify_one();
                }
                let _ = t.await;
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        });
    }

    async fn list_devices(&self) -> Result<Vec<(String, String)>> {
        if self.use_tcp_adb {
            return adb::devices().await;
        }
        let out = self
            .runner
            .run(
                CommandSpec::new(self.adb_bin())
                    .arg("devices")
                    .timeout(Duration::from_secs(5)),
            )
            .await?;
        if !out.success() {
            bail!("adb devices failed: {}", out.stderr_str().trim());
        }
        Ok(parse_adb_devices_output(&out.stdout_str()))
    }

    async fn shell(&self, serial: &str, cmd: &str) -> Result<String> {
        if self.use_tcp_adb {
            return adb::shell(serial, cmd).await;
        }
        let out = self
            .runner
            .run(
                CommandSpec::new(self.adb_bin())
                    .args(["-s", serial, "shell", cmd])
                    .timeout(Duration::from_secs(15)),
            )
            .await?;
        if !out.success() {
            bail!("adb shell failed: {}", out.stderr_str().trim());
        }
        Ok(out.stdout_str().trim().to_string())
    }

    async fn exec_out(&self, serial: &str, cmd: &str) -> Result<Vec<u8>> {
        if self.use_tcp_adb {
            return adb::exec_out(serial, cmd).await;
        }
        let out = self
            .runner
            .run(
                CommandSpec::new(self.adb_bin())
                    .args(["-s", serial, "exec-out", cmd])
                    .timeout(Duration::from_secs(15)),
            )
            .await?;
        if !out.success() || out.stdout.is_empty() {
            bail!("adb exec-out failed: {}", out.stderr_str().trim());
        }
        Ok(out.stdout)
    }

    async fn clear_forwards(&self, serial: &str) {
        if self.use_tcp_adb {
            let _ = adb::host_query(&format!("host-serial:{serial}:killforward-all")).await;
            if let Ok(mut c) = adb::open_service(serial, "reverse:killforward-all").await {
                use tokio::io::AsyncReadExt as _;
                let mut sink = Vec::new();
                let _ = tokio::time::timeout(Duration::from_secs(2), c.read_to_end(&mut sink)).await;
            }
            return;
        }
        let _ = self
            .runner
            .run(
                CommandSpec::new(self.adb_bin())
                    .args(["-s", serial, "forward", "--remove-all"])
                    .timeout(Duration::from_secs(5)),
            )
            .await;
        let _ = self
            .runner
            .run(
                CommandSpec::new(self.adb_bin())
                    .args(["-s", serial, "reverse", "--remove-all"])
                    .timeout(Duration::from_secs(5)),
            )
            .await;
    }

    async fn facts(&self, serial: &str) -> Option<Facts> {
        if let Some(f) = self.facts.lock().await.get(serial)
            && f.at.elapsed() < Duration::from_secs(600)
        {
            return Some(f.clone());
        }
        let out = self.shell(serial, "getprop").await.ok()?;
        let p = parse_getprop(&out);
        let g = |k: &str| p.get(k).cloned().unwrap_or_default();
        let maker = g("ro.product.manufacturer");
        let model = g("ro.product.model");
        let mut props = BTreeMap::new();
        for (k, key) in [
            ("abi", "ro.product.cpu.abi"),
            ("sdk", "ro.build.version.sdk"),
            ("build", "ro.build.display.id"),
        ] {
            if let Some(v) = p.get(key) {
                props.insert(k.to_string(), v.clone());
            }
        }
        if let Ok(sz) = self.shell(serial, "wm size").await
            && let Some(v) = sz.lines().last().and_then(|l| l.rsplit(": ").next())
        {
            props.insert("screen".into(), v.to_string());
        }
        let class = if g("ro.build.characteristics").to_ascii_lowercase().contains("tablet") {
            "tablet"
        } else {
            "phone"
        };
        let f = Facts {
            name: format!("{maker} {model}").trim().to_string(),
            model,
            os: g("ro.build.version.release"),
            class: class.to_string(),
            props,
            at: Instant::now(),
        };
        self.facts.lock().await.insert(serial.to_string(), f.clone());
        Some(f)
    }

    pub async fn scan(&self) -> Vec<DeviceInfo> {
        let list = match self.list_devices().await {
            Ok(l) => l,
            Err(e) => {
                tracing::debug!("adb devices: {e:#}");
                return Vec::new();
            }
        };
        let mut out = Vec::new();
        for (serial, st) in list {
            // Emulators belong to the dedicated AndroidEmu driver; network transports are opt-in.
            if serial.starts_with("emulator-")
                || (!self.cfg.network_devices && serial.contains(':'))
                || self.cfg.exclude.iter().any(|g| crate::util::glob_match(g, &serial))
            {
                continue;
            }
            let (state, detail) = match st.as_str() {
                "device" => (DeviceState::Ready, None),
                other => (DeviceState::Unavailable, Some(other.to_string())),
            };
            let f = if state == DeviceState::Ready {
                self.facts(&serial).await
            } else {
                None
            };
            let mut props = f.as_ref().map_or_default(|f| f.props.clone());
            if state == DeviceState::Ready
                && let Ok(b) = self.shell(&serial, "dumpsys battery | grep -m1 level").await
                && let Some(v) = b.rsplit(':').next()
            {
                props.insert("battery".into(), v.trim().to_string());
            }
            out.push(DeviceInfo {
                id: format!("android-{serial}"),
                platform: Platform::Android,
                kind: DeviceKind::Real,
                driver: Some(DriverKind::AndroidUsb),
                model: f.as_ref().map_or_default(|f| f.model.clone()),
                name: f.as_ref().map_or_else(|| serial.clone(), |f| f.name.clone()),
                os_version: f.as_ref().map_or_default(|f| f.os.clone()),
                class: Some(f.as_ref().map_or_else(|| "phone".into(), |f| f.class.clone())),
                serial,
                state,
                detail,
                tags: Vec::new(),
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
        out
    }

    /// Wake the phone, keep it awake on USB, dismiss a swipe lock screen, and optionally snapshot
    /// third-party installed packages for clean-slate teardown.
    pub async fn prepare(&self, d: &DeviceInfo) -> Result<()> {
        let s = &d.serial;
        self.shell(s, "svc power stayon usb").await?;
        self.shell(s, "input keyevent KEYCODE_WAKEUP").await?;
        let _ = self.shell(s, "wm dismiss-keyguard").await;
        if self.cfg.clean_apps_on_release
            && let Ok(out) = self.shell(s, "pm list packages -3").await
        {
            let before = parse_third_party_packages(&out);
            self.pkg_snapshots.lock().await.insert(s.clone(), before);
        }
        Ok(())
    }

    /// Back to the home screen; stop configured apps; optionally uninstall newly added packages.
    pub async fn release(&self, d: &DeviceInfo) {
        let s = &d.serial;
        for p in &self.cfg.stop_on_release {
            let _ = self.shell(s, &format!("am force-stop {p}")).await;
        }
        if self.cfg.clean_apps_on_release
            && let Some(before) = self.pkg_snapshots.lock().await.remove(s)
            && let Ok(out) = self.shell(s, "pm list packages -3").await
        {
            let after = parse_third_party_packages(&out);
            for pkg in diff_installed_packages(&before, &after) {
                let _ = self.shell(s, &format!("pm uninstall {pkg}")).await;
            }
        }
        let _ = self.shell(s, "input keyevent KEYCODE_HOME").await;
        self.clear_forwards(s).await;
    }

    /// Capture a PNG screenshot via `screencap -p`.
    pub async fn screenshot(&self, d: &DeviceInfo) -> Result<Vec<u8>> {
        self.exec_out(&d.serial, "screencap -p").await
    }

    /// Capture recent Android logcat output (`logcat -d -t <lines>`), filtered and capped at 1 MiB.
    pub async fn logs(&self, d: &DeviceInfo, lines: u32, filter: Option<&str>) -> Result<String> {
        let limit = lines.clamp(1, 10_000);
        let raw = if self.use_tcp_adb {
            let cmd = format!("logcat -d -t {limit}");
            let bytes = tokio::time::timeout(Duration::from_secs(20), adb::exec_out(&d.serial, &cmd))
                .await
                .map_err(|_| anyhow::anyhow!("adb logcat timed out"))??;
            String::from_utf8_lossy(&bytes).into_owned()
        } else {
            let limit_str = limit.to_string();
            let out = self
                .runner
                .run(
                    CommandSpec::new(self.adb_bin())
                        .args(["-s", &d.serial, "logcat", "-d", "-t", &limit_str])
                        .timeout(Duration::from_secs(20)),
                )
                .await?;
            if !out.success() {
                bail!("adb logcat failed: {}", out.stderr_str().trim());
            }
            out.stdout_str().into_owned()
        };
        Ok(super::stream::filter_and_cap_logs(
            &raw,
            limit,
            filter,
            super::stream::MAX_LOGS_BYTES,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::runner::{CommandOutput, FakeRunner};

    #[tokio::test]
    async fn android_logs_invokes_logcat_and_filters() {
        let runner = Arc::new(FakeRunner::new());
        runner.on_prefix(
            "adb",
            &["-s", "SER01", "logcat", "-d", "-t", "50"],
            CommandOutput::ok("I/App: started\nE/App: NullPointerException\nD/App: done\n"),
        );
        let drv = Android::with_runner(AndroidConfig::default(), runner.clone());
        let dev = DeviceInfo {
            id: "android-SER01".into(),
            platform: Platform::Android,
            kind: DeviceKind::Real,
            driver: Some(DriverKind::AndroidUsb),
            serial: "SER01".into(),
            model: "Pixel".into(),
            name: "Pixel".into(),
            os_version: "15".into(),
            class: Some("phone".into()),
            state: DeviceState::Ready,
            detail: None,
            tags: Vec::new(),
            capabilities: DeviceCapabilities::default(),
            props: BTreeMap::new(),
        };
        let filtered = drv.logs(&dev, 50, Some("nullpointer")).await.unwrap();
        assert_eq!(filtered, "E/App: NullPointerException\n");
    }
}

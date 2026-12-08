//! iOS on macOS: real iPhones/iPads on USB (CoreDevice via `devicectl`) and virtual `vphone` VMs.
//!
//! vphones are booted on demand with `<vphone_home>/bin/vphone-up` and marked leased in
//! `<vphone_home>/state/<name>.{lease,holder}`, so external watchdogs leave farm leases alone.
//! A vphone leased externally shows up here as unavailable.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine as _;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::Mutex;

use super::ios_sim::classify_ios_model;
use super::runner::{CommandRunner, CommandSpec, RealRunner};
use crate::proto::{DeviceCapabilities, DeviceInfo, DeviceKind, DeviceState, DriverKind, Platform};
use crate::util::now;

#[expect(clippy::struct_excessive_bools, reason = "TOML config flags")]
#[derive(Debug, Deserialize, Clone)]
pub struct IosConfig {
    #[serde(default = "yes")]
    pub enabled: bool,
    #[serde(default = "yes")]
    pub real: bool,
    #[serde(default = "yes")]
    pub vphone: bool,
    /// Path to vphone root (containing `bin/` and `state/`; defaults to `~/vphone`).
    pub vphone_home: Option<String>,
    /// Path to vphone machines directory (defaults to `~/.vphone/machines`).
    pub vphone_machines: Option<String>,
    /// Device UDIDs or vphone names (globs) to leave out.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Optional wrapper command prefix for invoking `vphone-up`/`vphone-down` (the script invocation
    /// is passed as one trailing argument).
    #[serde(default)]
    pub vphone_wrapper: Vec<String>,
    /// Opt-in clean-slate mode for physical iOS devices: snapshot non-Apple app bundle IDs on
    /// lease start and uninstall any newly installed apps on release.
    #[serde(default)]
    pub clean_apps_on_release: bool,
}

fn yes() -> bool {
    true
}

impl Default for IosConfig {
    fn default() -> Self {
        Self {
            enabled: cfg!(target_os = "macos"),
            real: true,
            vphone: false,
            vphone_home: None,
            vphone_machines: None,
            exclude: Vec::new(),
            vphone_wrapper: Vec::new(),
            clean_apps_on_release: false,
        }
    }
}

fn home() -> String {
    std::env::var("HOME").unwrap_or_else(|_| "/".into())
}

/// One CoreDevice entry parsed from `xcrun devicectl list devices --json-output`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoreDevice {
    pub udid: String,
    pub name: String,
    pub reality: String,
    pub product: String,
    pub marketing: String,
    pub os: String,
    pub paired: bool,
    pub transport: Option<String>,
    pub boot: Option<String>,
    pub dev_mode: String,
}

/// Parse `xcrun devicectl list devices --json-output` JSON payload.
pub fn parse_devicectl_devices_json(raw: &[u8]) -> Result<Vec<CoreDevice>> {
    let json: Value = serde_json::from_slice(raw).context("parse devicectl devices json")?;
    let s = |v: &Value, p: &str| v.pointer(p).and_then(Value::as_str).map(str::to_string);
    let list = json
        .pointer("/result/devices")
        .and_then(Value::as_array)
        .map_or_default(|a| {
            a.iter()
                .filter_map(|d| {
                    Some(CoreDevice {
                        udid: s(d, "/hardwareProperties/udid")?,
                        name: s(d, "/deviceProperties/name").unwrap_or_default(),
                        reality: s(d, "/hardwareProperties/reality").unwrap_or_default(),
                        product: s(d, "/hardwareProperties/productType").unwrap_or_default(),
                        marketing: s(d, "/hardwareProperties/marketingName").unwrap_or_default(),
                        os: s(d, "/deviceProperties/osVersionNumber").unwrap_or_default(),
                        paired: s(d, "/connectionProperties/pairingState").as_deref() == Some("paired"),
                        transport: s(d, "/connectionProperties/transportType"),
                        boot: s(d, "/deviceProperties/bootState"),
                        dev_mode: s(d, "/deviceProperties/developerModeStatus").unwrap_or_default(),
                    })
                })
                .collect()
        });
    Ok(list)
}

/// Parse `xcrun devicectl device info apps --json-output` JSON into sorted non-Apple bundle IDs.
pub fn parse_devicectl_apps_json(raw: &[u8]) -> Vec<String> {
    let Ok(json) = serde_json::from_slice::<Value>(raw) else {
        return Vec::new();
    };
    let mut ids: Vec<String> = json
        .pointer("/result/apps")
        .and_then(Value::as_array)
        .map_or_default(|apps| {
            apps.iter()
                .filter(|a| !a.get("internal").and_then(Value::as_bool).unwrap_or(false))
                .filter_map(|a| a.get("bundleIdentifier").and_then(Value::as_str))
                .filter(|id| !id.is_empty() && !id.starts_with("com.apple."))
                .map(str::to_string)
                .collect()
        });
    ids.sort();
    ids.dedup();
    ids
}

/// Return sorted bundle IDs present in `after` that were not present in `before`.
pub fn diff_bundle_ids(before: &[String], after: &[String]) -> Vec<String> {
    let known: HashSet<&str> = before.iter().map(String::as_str).collect();
    let mut added: Vec<String> = after
        .iter()
        .filter(|id| !known.contains(id.as_str()))
        .cloned()
        .collect();
    added.sort();
    added.dedup();
    added
}

pub struct Ios {
    cfg: IosConfig,
    runner: Arc<dyn CommandRunner>,
    vp: PathBuf,
    machines: PathBuf,
    http: reqwest::Client,
    /// vphone names this agent holds a lease on.
    leased: Mutex<HashSet<String>>,
    /// Serialize boots: vphone-up makes RAM room and must not race itself.
    boot: Mutex<()>,
    /// Last good devicectl answer, used for a short while when a call fails.
    last_cd: Mutex<Option<(Instant, Vec<CoreDevice>)>>,
    /// Snapshot of non-Apple bundle IDs per physical UDID for opt-in clean-slate teardown.
    app_snapshots: Mutex<HashMap<String, Vec<String>>>,
}

impl Ios {
    pub fn new(cfg: IosConfig) -> Self {
        Self::with_runner(cfg, Arc::new(RealRunner))
    }

    pub fn with_runner(cfg: IosConfig, runner: Arc<dyn CommandRunner>) -> Self {
        crate::util::install_tls_provider();
        let vp = PathBuf::from(cfg.vphone_home.clone().unwrap_or_else(|| format!("{}/vphone", home())));
        let machines = PathBuf::from(
            cfg.vphone_machines
                .clone()
                .unwrap_or_else(|| format!("{}/.vphone/machines", home())),
        );
        Self {
            cfg,
            runner,
            vp,
            machines,
            http: reqwest::Client::new(),
            leased: Mutex::default(),
            boot: Mutex::new(()),
            last_cd: Mutex::default(),
            app_snapshots: Mutex::default(),
        }
    }

    async fn coredevices(&self) -> Vec<CoreDevice> {
        match self.coredevices_now().await {
            Some(v) => {
                *self.last_cd.lock().await = Some((Instant::now(), v.clone()));
                v
            }
            None => match &*self.last_cd.lock().await {
                Some((at, v)) if at.elapsed() < Duration::from_secs(120) => v.clone(),
                _ => Vec::new(),
            },
        }
    }

    async fn coredevices_now(&self) -> Option<Vec<CoreDevice>> {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let tmp = std::env::temp_dir().join(format!("farm-devicectl-{}-{n}.json", std::process::id()));
        let tmp_str = tmp.display().to_string();
        let out = self
            .runner
            .run(
                CommandSpec::new("/usr/bin/xcrun")
                    .args(["devicectl", "list", "devices", "--quiet", "--json-output", &tmp_str])
                    .timeout(Duration::from_secs(20)),
            )
            .await
            .ok();
        let raw = out.filter(super::runner::CommandOutput::success).and_then(|o| {
            std::fs::read(&tmp)
                .ok()
                .filter(|b| !b.is_empty())
                .or_else(|| (!o.stdout.is_empty()).then_some(o.stdout))
        });
        let _ = std::fs::remove_file(&tmp);
        let Some(raw) = raw else {
            tracing::debug!("devicectl list devices unavailable");
            return None;
        };
        match parse_devicectl_devices_json(&raw) {
            Ok(list) => Some(list),
            Err(e) => {
                tracing::warn!("parse devicectl devices: {e:#}");
                None
            }
        }
    }

    async fn list_installed_apps(&self, udid: &str) -> Option<Vec<String>> {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let tmp = std::env::temp_dir().join(format!("farm-devicectl-apps-{}-{n}.json", std::process::id()));
        let tmp_str = tmp.display().to_string();
        let out = self
            .runner
            .run(
                CommandSpec::new("/usr/bin/xcrun")
                    .args([
                        "devicectl",
                        "device",
                        "info",
                        "apps",
                        "--device",
                        udid,
                        "--quiet",
                        "--json-output",
                        &tmp_str,
                    ])
                    .timeout(Duration::from_secs(30)),
            )
            .await
            .ok();
        let raw = out.filter(super::runner::CommandOutput::success).and_then(|o| {
            std::fs::read(&tmp)
                .ok()
                .filter(|b| !b.is_empty())
                .or_else(|| (!o.stdout.is_empty()).then_some(o.stdout))
        });
        let _ = std::fs::remove_file(&tmp);
        raw.map(|b| parse_devicectl_apps_json(&b))
    }

    fn vp_spec(&self, script: &str, name: &str, timeout: Duration) -> CommandSpec {
        let path = self.vp.join("bin").join(script);
        if let Some((w, rest)) = self.cfg.vphone_wrapper.split_first() {
            CommandSpec::new(w.replace('~', &home()))
                .args(rest.iter().map(String::as_str))
                .arg(format!("{} {name}", path.display()))
                .timeout(timeout)
        } else {
            CommandSpec::new(path.display().to_string()).arg(name).timeout(timeout)
        }
    }

    fn state_file(&self, name: &str, ext: &str) -> PathBuf {
        self.vp.join("state").join(format!("{name}.{ext}"))
    }

    fn read_state(&self, name: &str, ext: &str) -> String {
        std::fs::read_to_string(self.state_file(name, ext)).map_or_default(|s| s.trim().to_string())
    }

    fn vphone_names(&self) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(&self.machines).map_or_default(|rd| {
            rd.flatten()
                .filter(|e| e.path().join("config.plist").exists())
                .filter_map(|e| e.file_name().into_string().ok())
                .filter(|n| !n.starts_with('.'))
                .collect()
        });
        v.retain(|n| !self.cfg.exclude.iter().any(|g| crate::util::glob_match(g, n)));
        v.sort();
        v
    }

    async fn vphone_running(&self, name: &str) -> bool {
        let pat = format!("vphone-vm.*{}/", self.machines.join(name).display());
        self.runner
            .run(
                CommandSpec::new("/usr/bin/pgrep")
                    .args(["-f", &pat])
                    .timeout(Duration::from_secs(5)),
            )
            .await
            .is_ok_and(|o| o.success())
    }

    async fn rpc(&self, name: &str, method: &str, params: Value, timeout: Duration) -> Result<Value> {
        let port = self.read_state(name, "port");
        if port.is_empty() {
            bail!("{name} has no API port yet");
        }
        let r: Value = self
            .http
            .post(format!("http://127.0.0.1:{port}/v1/rpc"))
            .bearer_auth(self.read_state(name, "token"))
            .timeout(timeout)
            .json(&serde_json::json!({ "method": method, "params": params }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        r.get("result")
            .cloned()
            .ok_or_else(|| anyhow!("{method}: {}", r.get("error").unwrap_or(&Value::Null)))
    }

    /// Mark a vphone leased for external watchdogs (refreshed while the lease lasts).
    fn mark(&self, name: &str, holder: &str) {
        let _ = std::fs::write(self.state_file(name, "holder"), format!("farm:{holder}"));
        let _ = std::fs::write(self.state_file(name, "lease"), (now() + 900).to_string());
        let _ = std::fs::write(self.state_file(name, "last"), now().to_string());
    }

    fn unmark(&self, name: &str) {
        let _ = std::fs::remove_file(self.state_file(name, "lease"));
        let _ = std::fs::remove_file(self.state_file(name, "holder"));
    }

    pub async fn scan(&self) -> Vec<DeviceInfo> {
        let cds = self.coredevices().await;
        let mut out = Vec::new();
        if self.cfg.real {
            for c in cds.iter().filter(|c| c.reality == "physical") {
                if self
                    .cfg
                    .exclude
                    .iter()
                    .any(|g| crate::util::glob_match(g, &c.udid) || crate::util::glob_match(g, &c.name))
                {
                    continue;
                }
                let (state, detail) = if !c.paired {
                    (
                        DeviceState::Unavailable,
                        Some("not paired (trust this Mac on the phone)".to_string()),
                    )
                } else if c.transport.is_none() {
                    (DeviceState::Unavailable, Some("not connected".to_string()))
                } else if c.boot.as_deref().is_some_and(|b| b != "booted") {
                    (DeviceState::Unavailable, c.boot.clone())
                } else {
                    (DeviceState::Ready, None)
                };
                let mut props = BTreeMap::new();
                props.insert("product".into(), c.product.clone());
                props.insert("developer_mode".into(), c.dev_mode.clone());
                if let Some(t) = &c.transport {
                    props.insert("transport".into(), t.clone());
                }
                let model = if c.marketing.is_empty() {
                    c.product.clone()
                } else {
                    c.marketing.clone()
                };
                out.push(DeviceInfo {
                    id: format!("ios-{}", c.udid),
                    platform: Platform::Ios,
                    kind: DeviceKind::Real,
                    driver: Some(DriverKind::IosPhysical),
                    serial: c.udid.clone(),
                    class: Some(classify_ios_model(&model).to_string()),
                    model,
                    name: c.name.clone(),
                    os_version: c.os.clone(),
                    state,
                    detail,
                    tags: Vec::new(),
                    capabilities: DeviceCapabilities {
                        adb: false,
                        agent_device: false,
                        stream: false,
                        mjpeg: true,
                        screenshot: true,
                    },
                    props,
                });
            }
        }
        if self.cfg.vphone {
            let by_name: HashMap<&str, &CoreDevice> = cds
                .iter()
                .filter(|c| c.reality == "virtual")
                .map(|c| (c.name.as_str(), c))
                .collect();
            let leased = self.leased.lock().await.clone();
            for name in self.vphone_names() {
                if leased.contains(&name) {
                    let holder = self.read_state(&name, "holder");
                    self.mark(&name, holder.strip_prefix("farm:").unwrap_or(&holder));
                }
                let running = self.vphone_running(&name).await;
                let other_holder = {
                    let until: i64 = self.read_state(&name, "lease").parse().unwrap_or(0);
                    let h = self.read_state(&name, "holder");
                    (until > now() && !h.is_empty() && !h.starts_with("farm:")).then_some(h)
                };
                let (state, detail) = if let Some(h) = other_holder {
                    (DeviceState::Unavailable, Some(format!("leased externally by {h}")))
                } else if !running {
                    (DeviceState::Stopped, None)
                } else if self
                    .rpc(&name, "device.info", serde_json::json!({}), Duration::from_secs(4))
                    .await
                    .is_ok()
                {
                    (DeviceState::Ready, None)
                } else {
                    (DeviceState::Unavailable, Some("starting or stopping".into()))
                };
                let c = by_name.get(name.as_str());
                let mut props = BTreeMap::new();
                if let Some(c) = c {
                    props.insert("udid".into(), c.udid.clone());
                    props.insert("product".into(), c.product.clone());
                }
                props.insert("running".into(), running.to_string());
                out.push(DeviceInfo {
                    id: format!("ios-vphone-{name}"),
                    platform: Platform::Ios,
                    kind: DeviceKind::Virtual,
                    driver: Some(DriverKind::Vphone),
                    serial: name.clone(),
                    model: c.map_or_else(|| "vphone".into(), |c| c.product.clone()),
                    name: name.clone(),
                    os_version: c.map_or_default(|c| c.os.clone()),
                    class: Some("phone".into()),
                    state,
                    detail,
                    tags: vec!["vphone".into()],
                    capabilities: DeviceCapabilities {
                        adb: false,
                        agent_device: false,
                        stream: true,
                        mjpeg: true,
                        screenshot: true,
                    },
                    props,
                });
            }
        }
        out
    }

    pub async fn prepare(&self, d: &DeviceInfo, _lease_id: &str, holder: &str) -> Result<()> {
        if d.kind == DeviceKind::Real {
            if d.state != DeviceState::Ready {
                bail!("{} is not ready: {}", d.name, d.detail.as_deref().unwrap_or("?"));
            }
            if self.cfg.clean_apps_on_release
                && let Some(before) = self.list_installed_apps(&d.serial).await
            {
                self.app_snapshots.lock().await.insert(d.serial.clone(), before);
            }
            return Ok(());
        }
        let name = &d.serial;
        self.leased.lock().await.insert(name.clone());
        self.mark(name, holder);
        if !self.vphone_running(name).await {
            let _g = self.boot.lock().await;
            if !self.vphone_running(name).await {
                let out = self
                    .runner
                    .run(self.vp_spec("vphone-up", name, Duration::from_secs(360)))
                    .await
                    .context("run vphone-up")?;
                if !out.success() {
                    self.leased.lock().await.remove(name);
                    self.unmark(name);
                    bail!("vphone-up {name}: {}", out.stdout_str().trim());
                }
            }
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
        loop {
            if self
                .rpc(name, "device.info", serde_json::json!({}), Duration::from_secs(8))
                .await
                .is_ok()
            {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                bail!("{name} did not answer within 300 s");
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        let _ = self
            .rpc(name, "screen.unlock", serde_json::json!({}), Duration::from_secs(30))
            .await;
        Ok(())
    }

    pub async fn release(&self, d: &DeviceInfo, stop: bool) {
        if d.kind == DeviceKind::Real {
            if self.cfg.clean_apps_on_release
                && let Some(before) = self.app_snapshots.lock().await.remove(&d.serial)
                && let Some(after) = self.list_installed_apps(&d.serial).await
            {
                for bundle_id in diff_bundle_ids(&before, &after) {
                    let _ = self
                        .runner
                        .run(
                            CommandSpec::new("/usr/bin/xcrun")
                                .args([
                                    "devicectl",
                                    "device",
                                    "uninstall",
                                    "app",
                                    "--device",
                                    &d.serial,
                                    &bundle_id,
                                ])
                                .timeout(Duration::from_secs(60)),
                        )
                        .await;
                }
            }
            return;
        }
        let name = &d.serial;
        self.leased.lock().await.remove(name);
        self.unmark(name);
        if stop {
            let _ = self
                .runner
                .run(self.vp_spec("vphone-down", name, Duration::from_secs(120)))
                .await;
        }
    }

    async fn capture_real_screenshot(&self, udid: &str) -> Result<Vec<u8>> {
        static SHOT_N: AtomicU64 = AtomicU64::new(0);
        let n = SHOT_N.fetch_add(1, Ordering::Relaxed);
        let tmp = std::env::temp_dir().join(format!("farm-ios-shot-{}-{n}.png", std::process::id()));
        let _guard = TempFileGuard(tmp.clone());
        let tmp_str = tmp.display().to_string();

        let devicectl_out = self
            .runner
            .run(
                CommandSpec::new("/usr/bin/xcrun")
                    .args([
                        "devicectl",
                        "device",
                        "capture",
                        "screenshot",
                        "--device",
                        udid,
                        "--destination",
                        &tmp_str,
                    ])
                    .timeout(Duration::from_secs(25)),
            )
            .await;

        let devicectl_err = match devicectl_out {
            Ok(out) if out.success() => {
                if let Some(bytes) = read_screenshot_bytes(&tmp, &out.stdout) {
                    return Ok(bytes);
                }
                "devicectl succeeded but produced no valid PNG/JPEG screenshot".to_string()
            }
            Ok(out) => {
                let stderr = out.stderr_str().trim().to_string();
                let stdout = out.stdout_str().trim().to_string();
                if !stderr.is_empty() {
                    stderr
                } else if !stdout.is_empty() {
                    stdout
                } else {
                    format!("exit status {}", out.status)
                }
            }
            Err(e) => format!("{e:#}"),
        };

        let _ = std::fs::remove_file(&tmp);

        let fallback_out = self
            .runner
            .run(
                CommandSpec::new("idevicescreenshot")
                    .args(["-u", udid, &tmp_str])
                    .timeout(Duration::from_secs(15)),
            )
            .await;

        match fallback_out {
            Ok(out) if out.success() => {
                if let Some(bytes) = read_screenshot_bytes(&tmp, &out.stdout) {
                    return Ok(bytes);
                }
                bail!(
                    "real iOS screenshot failed (devicectl: {devicectl_err}; idevicescreenshot produced no valid image)"
                )
            }
            Ok(out) => {
                let fb_err = out.stderr_str().trim().to_string();
                bail!("real iOS screenshot failed (devicectl: {devicectl_err}; idevicescreenshot: {fb_err})")
            }
            Err(e) => {
                bail!("real iOS screenshot failed (devicectl: {devicectl_err}; idevicescreenshot: {e:#})")
            }
        }
    }

    pub async fn screenshot(&self, d: &DeviceInfo) -> Result<Vec<u8>> {
        if d.kind == DeviceKind::Real {
            return self.capture_real_screenshot(&d.serial).await;
        }
        let r = self
            .rpc(
                &d.serial,
                "screen.screenshot",
                serde_json::json!({}),
                Duration::from_secs(30),
            )
            .await?;
        let data = r
            .get("data")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("no image data"))?;
        Ok(base64::engine::general_purpose::STANDARD.decode(data)?)
    }

    /// Best-effort log capture for vphones (via RPC) or an actionable explanation when host log
    /// capture requires `agent-device`.
    pub async fn logs(&self, d: &DeviceInfo, lines: u32, filter: Option<&str>) -> Result<String> {
        let limit = lines.clamp(1, 10_000);
        if d.kind == DeviceKind::Virtual {
            if let Ok(r) = self
                .rpc(
                    &d.serial,
                    "device.logs",
                    serde_json::json!({ "lines": limit }),
                    Duration::from_secs(10),
                )
                .await
                && let Some(raw) = r
                    .as_str()
                    .or_else(|| r.get("logs").and_then(Value::as_str))
                    .or_else(|| r.get("text").and_then(Value::as_str))
            {
                return Ok(super::stream::filter_and_cap_logs(
                    raw,
                    limit,
                    filter,
                    super::stream::MAX_LOGS_BYTES,
                ));
            }
            return Ok(format!(
                "Direct host log capture is not supported by vphone {} ({}); use `agent-device` for iOS logs.\n",
                d.name, d.serial
            ));
        }
        Ok(format!(
            "Direct host log capture is not available for physical iOS device {} ({}); use `agent-device` or `xcrun devicectl` on the host.\n",
            d.name, d.serial
        ))
    }
}

struct TempFileGuard(PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn is_png_or_jpeg(bytes: &[u8]) -> bool {
    const PNG_MAGIC: &[u8] = b"\x89PNG\r\n\x1a\n";
    const JPEG_MAGIC: &[u8] = &[0xff, 0xd8, 0xff];
    bytes.starts_with(PNG_MAGIC) || bytes.starts_with(JPEG_MAGIC)
}

fn read_screenshot_bytes(path: &std::path::Path, stdout: &[u8]) -> Option<Vec<u8>> {
    if let Ok(bytes) = std::fs::read(path)
        && is_png_or_jpeg(&bytes)
    {
        return Some(bytes);
    }
    is_png_or_jpeg(stdout).then(|| stdout.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::runner::FakeRunner;

    #[tokio::test]
    async fn ios_logs_returns_actionable_message_for_physical_and_vphone_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = IosConfig {
            vphone_home: Some(dir.path().display().to_string()),
            vphone_machines: Some(dir.path().display().to_string()),
            ..IosConfig::default()
        };
        let drv = Ios::with_runner(cfg, Arc::new(FakeRunner::new()));

        let physical = DeviceInfo {
            id: "ios-00008030-000E441C0A98802E".into(),
            platform: Platform::Ios,
            kind: DeviceKind::Real,
            driver: Some(DriverKind::IosPhysical),
            serial: "00008030-000E441C0A98802E".into(),
            model: "iPhone 15".into(),
            name: "Lab iPhone".into(),
            os_version: "18.5".into(),
            class: Some("phone".into()),
            state: DeviceState::Ready,
            detail: None,
            tags: Vec::new(),
            capabilities: DeviceCapabilities::default(),
            props: BTreeMap::new(),
        };
        let msg = drv.logs(&physical, 100, None).await.unwrap();
        assert!(msg.contains("agent-device"));

        let vphone = DeviceInfo {
            id: "ios-vphone-vm-1".into(),
            kind: DeviceKind::Virtual,
            driver: Some(DriverKind::Vphone),
            serial: "vm-1".into(),
            name: "vm-1".into(),
            ..physical
        };
        let vp_msg = drv.logs(&vphone, 100, None).await.unwrap();
        assert!(vp_msg.contains("agent-device"));
    }
}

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
                        stream: true,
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
                let mut device_info_val = None;
                let (state, detail) = if let Some(h) = other_holder {
                    (DeviceState::Unavailable, Some(format!("leased externally by {h}")))
                } else if !running {
                    (DeviceState::Stopped, None)
                } else if let Ok(info) = self
                    .rpc(&name, "device.info", serde_json::json!({}), Duration::from_secs(4))
                    .await
                {
                    device_info_val = Some(info);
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
                if let Some((w, h)) = device_info_val.as_ref().and_then(parse_vphone_screen_dimensions) {
                    props.insert("screen".into(), format!("{w}x{h}"));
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

    async fn capture_vphone_screenshot(&self, name: &str) -> Result<Vec<u8>> {
        let r = self
            .rpc(
                name,
                "screen.screenshot",
                serde_json::json!({}),
                Duration::from_secs(30),
            )
            .await?;
        let data = r
            .get("data")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("no image data"))?;
        let bytes = base64::engine::general_purpose::STANDARD.decode(data)?;
        if bytes.is_empty() {
            bail!("vphone screen.screenshot returned empty image");
        }
        Ok(bytes)
    }

    async fn convert_to_png(&self, raw: Vec<u8>) -> Result<Vec<u8>> {
        static CONV_N: AtomicU64 = AtomicU64::new(0);
        if is_png(&raw) {
            return Ok(raw);
        }
        let n = CONV_N.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let in_path = std::env::temp_dir().join(format!("farm-ios-conv-in-{pid}-{n}.img"));
        let out_path = std::env::temp_dir().join(format!("farm-ios-conv-out-{pid}-{n}.png"));
        let _in_guard = TempFileGuard(in_path.clone());
        let _out_guard = TempFileGuard(out_path.clone());
        std::fs::write(&in_path, &raw).context("write temp image for PNG conversion")?;
        let in_str = in_path.display().to_string();
        let out_str = out_path.display().to_string();
        let out = self
            .runner
            .run(
                CommandSpec::new("/usr/bin/sips")
                    .args(["-s", "format", "png", &in_str, "--out", &out_str])
                    .timeout(Duration::from_secs(15)),
            )
            .await
            .context("convert iOS screenshot to PNG via sips")?;
        if !out.success() {
            let stderr = out.stderr_str().trim().to_string();
            bail!("sips PNG conversion failed: {stderr}");
        }
        if let Some(png) = read_png_bytes(&out_path, &out.stdout) {
            return Ok(png);
        }
        bail!("sips PNG conversion produced no valid PNG bytes")
    }

    /// Capture a PNG screenshot for `d` (transcoding JPEG/TIFF via `/usr/bin/sips` when needed).
    pub async fn screenshot(&self, d: &DeviceInfo) -> Result<Vec<u8>> {
        let raw = if d.kind == DeviceKind::Real {
            self.capture_real_screenshot(&d.serial).await?
        } else {
            self.capture_vphone_screenshot(&d.serial).await?
        };
        self.convert_to_png(raw).await
    }

    /// Capture one live stream frame for `d` (preserving JPEG/PNG natively; converting TIFF if needed).
    pub async fn live_frame(&self, d: &DeviceInfo) -> Result<Vec<u8>> {
        let raw = if d.kind == DeviceKind::Real {
            self.capture_real_screenshot(&d.serial).await?
        } else {
            self.capture_vphone_screenshot(&d.serial).await?
        };
        if is_png_or_jpeg(&raw) {
            Ok(raw)
        } else {
            self.convert_to_png(raw).await
        }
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

const PNG_MAGIC: &[u8] = b"\x89PNG\r\n\x1a\n";
const JPEG_MAGIC: &[u8] = &[0xff, 0xd8, 0xff];
const TIFF_LE_MAGIC: &[u8] = b"II*\x00";
const TIFF_BE_MAGIC: &[u8] = b"MM\x00*";

/// Returns `true` when `bytes` begins with the 8-byte PNG signature.
pub fn is_png(bytes: &[u8]) -> bool {
    bytes.starts_with(PNG_MAGIC)
}

fn is_png_or_jpeg(bytes: &[u8]) -> bool {
    is_png(bytes) || bytes.starts_with(JPEG_MAGIC)
}

fn is_supported_image(bytes: &[u8]) -> bool {
    is_png_or_jpeg(bytes) || bytes.starts_with(TIFF_LE_MAGIC) || bytes.starts_with(TIFF_BE_MAGIC)
}

fn read_screenshot_bytes(path: &std::path::Path, stdout: &[u8]) -> Option<Vec<u8>> {
    if let Ok(bytes) = std::fs::read(path)
        && is_supported_image(&bytes)
    {
        return Some(bytes);
    }
    is_supported_image(stdout).then(|| stdout.to_vec())
}

fn read_png_bytes(path: &std::path::Path, stdout: &[u8]) -> Option<Vec<u8>> {
    if let Ok(bytes) = std::fs::read(path)
        && is_png(&bytes)
    {
        return Some(bytes);
    }
    is_png(stdout).then(|| stdout.to_vec())
}

/// Extract screen `(width, height)` from a `vphone` `device.info` JSON payload when present.
pub fn parse_vphone_screen_dimensions(info: &Value) -> Option<(u32, u32)> {
    let parse_pair = |obj: &serde_json::Map<String, Value>, w_key: &str, h_key: &str| {
        let w = obj
            .get(w_key)
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())?;
        let h = obj
            .get(h_key)
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())?;
        (w > 0 && h > 0).then_some((w, h))
    };
    let obj = info.as_object()?;
    if let Some(s) = obj.get("screen").and_then(Value::as_str)
        && let Some((ws, hs)) = s.split_once('x').or_else(|| s.split_once('X'))
        && let (Ok(w), Ok(h)) = (ws.trim().parse::<u32>(), hs.trim().parse::<u32>())
        && w > 0
        && h > 0
    {
        return Some((w, h));
    }
    for (wk, hk) in [
        ("screenWidth", "screenHeight"),
        ("screen_width", "screen_height"),
        ("width", "height"),
    ] {
        if let Some(dims) = parse_pair(obj, wk, hk) {
            return Some(dims);
        }
    }
    for nested_key in ["display", "screen"] {
        if let Some(nested) = obj.get(nested_key).and_then(Value::as_object)
            && let Some(dims) = parse_pair(nested, "width", "height")
        {
            return Some(dims);
        }
    }
    None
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

    #[test]
    fn parse_vphone_screen_dimensions_handles_multiple_shapes() {
        assert_eq!(
            parse_vphone_screen_dimensions(&serde_json::json!({ "screen": "1179x2556" })),
            Some((1179, 2556))
        );
        assert_eq!(
            parse_vphone_screen_dimensions(&serde_json::json!({ "screenWidth": 1290, "screenHeight": 2796 })),
            Some((1290, 2796))
        );
        assert_eq!(
            parse_vphone_screen_dimensions(&serde_json::json!({ "display": { "width": 1024, "height": 1366 } })),
            Some((1024, 1366))
        );
        assert_eq!(parse_vphone_screen_dimensions(&serde_json::json!({})), None);
    }

    #[tokio::test]
    async fn ios_vphone_screenshot_transcodes_jpeg_to_png_while_live_frame_keeps_jpeg() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        use crate::agent::runner::{CommandOutput, CommandRunner, CommandSpec};

        struct SipsRunner {
            png: Vec<u8>,
            calls: std::sync::atomic::AtomicUsize,
        }
        impl CommandRunner for SipsRunner {
            fn run(&self, spec: CommandSpec) -> crate::agent::runner::RunnerFuture<'_> {
                Box::pin(async move {
                    self.calls.fetch_add(1, Ordering::Relaxed);
                    assert_eq!(spec.program, "/usr/bin/sips");
                    let out_path = spec
                        .args
                        .windows(2)
                        .find_map(|w| (w[0] == "--out").then(|| PathBuf::from(&w[1])))
                        .unwrap();
                    std::fs::write(&out_path, &self.png)?;
                    Ok(CommandOutput::ok(Vec::new()))
                })
            }
        }

        let jpeg = vec![
            0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0x00, 0xff, 0xd9,
        ];
        let png = b"\x89PNG\r\n\x1a\nFAKE_PNG_CONVERTED".to_vec();

        // Spin up a tiny loopback RPC responder mimicking a vphone returning JPEG from screen.screenshot.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let b64_jpeg = base64::engine::general_purpose::STANDARD.encode(&jpeg);
        let rpc_task = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let body = serde_json::json!({ "result": { "data": b64_jpeg } }).to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::write(state_dir.join("vm-1.port"), port.to_string()).unwrap();
        std::fs::write(state_dir.join("vm-1.token"), "vp-tok").unwrap();

        let runner = Arc::new(SipsRunner {
            png: png.clone(),
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let cfg = IosConfig {
            vphone_home: Some(dir.path().display().to_string()),
            vphone_machines: Some(dir.path().display().to_string()),
            ..IosConfig::default()
        };
        let drv = Ios::with_runner(cfg, runner.clone());
        let vphone = DeviceInfo {
            id: "ios-vphone-vm-1".into(),
            platform: Platform::Ios,
            kind: DeviceKind::Virtual,
            driver: Some(DriverKind::Vphone),
            serial: "vm-1".into(),
            model: "vphone".into(),
            name: "vm-1".into(),
            os_version: "18.5".into(),
            class: Some("phone".into()),
            state: DeviceState::Ready,
            detail: None,
            tags: vec!["vphone".into()],
            capabilities: DeviceCapabilities::default(),
            props: BTreeMap::new(),
        };

        // live_frame keeps JPEG natively without invoking sips.
        let frame = drv.live_frame(&vphone).await.unwrap();
        assert_eq!(frame, jpeg);
        assert_eq!(runner.calls.load(Ordering::Relaxed), 0);

        // screenshot guarantees PNG bytes by transcoding via sips.
        let shot = drv.screenshot(&vphone).await.unwrap();
        assert_eq!(shot, png);
        assert!(is_png(&shot));
        assert_eq!(runner.calls.load(Ordering::Relaxed), 1);

        let _ = rpc_task.await;
    }
}

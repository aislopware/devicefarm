//! The agent: runs next to the devices, reports them to the hub, prepares them for leases,
//! monitors host memory/crash health, and serves the data streams the hub asks for (adbd bridge,
//! agent-device proxy, screenshots, MJPEG/video, and interactive input).
//!
//! It only dials out (control WebSocket + one WebSocket per stream), so device hosts need no
//! inbound ports.

pub mod agentdevice;
pub mod android;
pub mod android_emu;
pub mod health;
pub mod ios;
pub mod ios_sim;
pub mod runner;
pub mod stream;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use futures_util::{SinkExt as _, StreamExt as _};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::{Mutex, Notify, mpsc};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};

use crate::proto::{
    AgentMsg, CatalogTemplate, DeviceCapabilities, DeviceInfo, DeviceKind, DriverKind, HostDisk, HostHealth, HubMsg,
    LeaseOptions, Platform, StreamKind,
};

#[derive(Debug, Deserialize, Clone)]
pub struct AgentConfig {
    /// `ws://hub:8780` (or `wss://...`).
    pub hub: String,
    pub id: String,
    /// The agent token, or a file holding it.
    pub token: Option<String>,
    /// May use `${CREDENTIALS_DIRECTORY}` (systemd `LoadCredentialEncrypted`).
    pub token_file: Option<String>,
    /// A command that prints the token, e.g. `["security", "find-generic-password", "-s", "farm-agent", "-w"]`.
    pub token_command: Option<Vec<String>>,
    #[serde(default)]
    pub android: Option<android::AndroidConfig>,
    #[serde(default)]
    pub android_emu: Option<android_emu::AndroidEmuConfig>,
    #[serde(default)]
    pub ios: Option<ios::IosConfig>,
    #[serde(default)]
    pub ios_sim: Option<ios_sim::IosSimConfig>,
    #[serde(default)]
    pub agent_device: Option<agentdevice::AgentDeviceConfig>,
    #[serde(default)]
    pub capacity: health::CapacityConfig,
    /// Optional tags appended to every device reported by this agent.
    #[serde(default)]
    pub tags: Vec<String>,
    /// Filesystem paths monitored for host disk telemetry (defaults to `["/"]`).
    #[serde(default)]
    pub health_disk_paths: Vec<String>,
}

pub struct Agent {
    pub cfg: AgentConfig,
    token: String,
    runner: Arc<dyn runner::CommandRunner>,
    android: Option<android::Android>,
    android_emu: Option<android_emu::AndroidEmu>,
    ios: Option<ios::Ios>,
    ios_sim: Option<ios_sim::IosSim>,
    ad: Option<agentdevice::AgentDeviceMgr>,
    inventory: Mutex<HashMap<String, DeviceInfo>>,
    out: Mutex<Option<mpsc::Sender<AgentMsg>>>,
    pub rescan: Notify,
    /// `lease_id -> device_id`, for leases this agent is serving.
    leases: Mutex<HashMap<String, String>>,
    /// One scan at a time.
    scanning: Mutex<()>,
    /// Crash-recovery state machine for leased virtual devices.
    health_tracker: Mutex<health::LeaseHealthTracker>,
    /// Host memory pressure hysteresis tracker.
    pressure_tracker: Mutex<health::MemoryPressureTracker>,
    /// Cached `(width, height)` probed from captured frames for devices without `props["screen"]`.
    screen_dims: Mutex<HashMap<String, (u32, u32)>>,
    /// Most recent host resource snapshot reported to the hub.
    host_health: Mutex<Option<HostHealth>>,
}

fn effective_driver(d: &DeviceInfo) -> DriverKind {
    if let Some(drv) = d.driver {
        return drv;
    }
    match (d.platform, d.kind) {
        (Platform::Android, DeviceKind::Real) => DriverKind::AndroidUsb,
        (Platform::Android, DeviceKind::Virtual) => DriverKind::AndroidEmulator,
        (Platform::Ios, DeviceKind::Real) => DriverKind::IosPhysical,
        (Platform::Ios, DeviceKind::Virtual) => DriverKind::Vphone,
    }
}

fn resolve_agent_token(cfg: &AgentConfig) -> Result<String> {
    let token = if let Some(t) = &cfg.token {
        t.clone()
    } else if let Some(f) = &cfg.token_file {
        let f = crate::util::credential_path(f);
        std::fs::read_to_string(&f)
            .with_context(|| format!("read {f}"))?
            .trim()
            .to_string()
    } else if let Some([cmd, args @ ..]) = cfg.token_command.as_deref() {
        let out = std::process::Command::new(cmd)
            .args(args)
            .output()
            .with_context(|| format!("run {cmd}"))?;
        if !out.status.success() {
            return Err(anyhow!(
                "token_command failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        String::from_utf8(out.stdout)?.trim().to_string()
    } else {
        return Err(anyhow!("agent config needs token, token_file or token_command"));
    };
    if token.is_empty() {
        return Err(anyhow!("agent token is empty"));
    }
    Ok(token)
}

pub async fn run(config_path: &str) -> Result<()> {
    let cfg: AgentConfig =
        toml::from_str(&std::fs::read_to_string(config_path).with_context(|| format!("read {config_path}"))?)?;
    run_config(cfg).await
}

/// Run an agent from an in-memory [`AgentConfig`] using production host drivers.
pub async fn run_config(cfg: AgentConfig) -> Result<()> {
    run_inner(cfg, Arc::new(runner::RealRunner), true).await
}

/// Run an agent from an in-memory [`AgentConfig`] with an injected [`runner::CommandRunner`]
/// (used by embedded local daemon mode and deterministic tests).
pub async fn run_with_config(cfg: AgentConfig, cmd_runner: Arc<dyn runner::CommandRunner>) -> Result<()> {
    run_inner(cfg, cmd_runner, false).await
}

async fn run_inner(cfg: AgentConfig, cmd_runner: Arc<dyn runner::CommandRunner>, use_tcp_android: bool) -> Result<()> {
    crate::util::install_tls_provider();
    let token = resolve_agent_token(&cfg)?;
    let agent_id = cfg.id.clone();

    let android = cfg.android.clone().filter(|a| a.enabled).map(|a| {
        if use_tcp_android {
            android::Android::new(a)
        } else {
            android::Android::with_runner(a, cmd_runner.clone())
        }
    });
    let android_emu = cfg
        .android_emu
        .clone()
        .filter(|e| e.enabled)
        .map(|e| android_emu::AndroidEmu::with_runner(e, cmd_runner.clone(), agent_id.clone()));
    let ios = cfg
        .ios
        .clone()
        .filter(|i| i.enabled)
        .map(|i| ios::Ios::with_runner(i, cmd_runner.clone()));
    let ios_sim = cfg
        .ios_sim
        .clone()
        .filter(|s| s.enabled)
        .map(|s| ios_sim::IosSim::with_runner(s, cmd_runner.clone(), agent_id.clone()));
    let ad = cfg
        .agent_device
        .clone()
        .map(|a| agentdevice::AgentDeviceMgr::with_runner(a, cmd_runner.clone()));

    let agent = Arc::new(Agent {
        cfg,
        token,
        runner: cmd_runner,
        android,
        android_emu,
        ios,
        ios_sim,
        ad,
        inventory: Mutex::default(),
        out: Mutex::default(),
        rescan: Notify::new(),
        leases: Mutex::default(),
        scanning: Mutex::default(),
        health_tracker: Mutex::default(),
        pressure_tracker: Mutex::default(),
        screen_dims: Mutex::default(),
        host_health: Mutex::default(),
    });

    if let Some(ad) = &agent.ad {
        ad.cleanup_stale().await;
    }
    if let Some(a) = &agent.android {
        a.spawn_tracker(agent.clone());
    }

    // Inventory loop: scan on change notifications and every 15s; send when changed or every 60s.
    let inv_agent = agent.clone();
    tokio::spawn(async move {
        let mut last_sent = String::new();
        let mut last_at: Option<Instant> = None;
        loop {
            let (devices, catalog) = inv_agent.scan().await;
            let json = serde_json::to_string(&(&devices, &catalog)).unwrap_or_default();
            if inventory_due(json != last_sent, last_at, Instant::now())
                && inv_agent.send(AgentMsg::Inventory { devices, catalog }).await
            {
                last_sent = json;
                last_at = Some(Instant::now());
            }
            tokio::select! {
                () = inv_agent.rescan.notified() => tokio::time::sleep(Duration::from_millis(500)).await,
                () = tokio::time::sleep(Duration::from_secs(15)) => {}
            }
        }
    });

    // Health & memory-pressure monitoring loop.
    let health_agent = agent.clone();
    tokio::spawn(async move {
        let mut last_step = health::PressureStep::None;
        let mut last_sent: Option<Instant> = None;
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            health_agent.check_health(&mut last_step, &mut last_sent).await;
        }
    });

    let mut backoff = 1;
    loop {
        match agent.clone().session().await {
            Ok(()) => backoff = 1,
            Err(e) => tracing::warn!("hub session: {e:#}"),
        }
        *agent.out.lock().await = None;
        tokio::time::sleep(Duration::from_secs(backoff)).await;
        backoff = next_backoff(backoff);
    }
}

/// Send the inventory when it changed, and at least once a minute so a restarted hub catches up.
pub fn inventory_due(changed: bool, last_at: Option<Instant>, now: Instant) -> bool {
    changed || last_at.is_none_or(|t| now.saturating_duration_since(t) > Duration::from_secs(60))
}

/// Seconds to wait before reconnecting to the hub after `secs`: doubling, capped at 30.
pub fn next_backoff(secs: u64) -> u64 {
    secs.saturating_mul(2).min(30)
}

impl Agent {
    async fn send(&self, m: AgentMsg) -> bool {
        let tx = self.out.lock().await.clone();
        match tx {
            Some(tx) => tx.send(m).await.is_ok(),
            None => false,
        }
    }

    async fn log_hub(&self, level: &str, message: String) {
        let _ = self
            .send(AgentMsg::Log {
                device_id: None,
                message: format!("[{level}] {message}"),
            })
            .await;
    }

    async fn sample_disks(&self) -> Vec<HostDisk> {
        let paths: Vec<&str> = if self.cfg.health_disk_paths.is_empty() {
            vec!["/"]
        } else {
            self.cfg.health_disk_paths.iter().map(String::as_str).collect()
        };
        let mut disks = Vec::with_capacity(paths.len());
        for p in paths {
            if let Some((total_bytes, available_bytes)) = health::disk_usage_bytes(&*self.runner, Path::new(p)).await {
                disks.push(HostDisk {
                    path: p.to_string(),
                    total_bytes,
                    available_bytes,
                });
            }
        }
        disks
    }

    async fn collect_host_health(&self, mem: Option<health::MemorySample>, step: health::PressureStep) -> HostHealth {
        HostHealth {
            memory_total_bytes: mem.map(|m| m.total_bytes),
            memory_available_bytes: mem.map(|m| m.available_bytes),
            memory_pressure: step.as_u8(),
            disks: self.sample_disks().await,
        }
    }

    async fn check_health(&self, last_step: &mut health::PressureStep, last_sent: &mut Option<Instant>) {
        let sample = health::sample_host_memory(&*self.runner).await;
        let mut step_changed = false;
        if let Some(sample) = sample {
            let step = {
                let mut tracker = self.pressure_tracker.lock().await;
                tracker.observe(sample, crate::util::now())
            };
            if step != *last_step {
                *last_step = step;
                step_changed = true;
                let msg = format!(
                    "host memory pressure transitioned to {step:?} ({}% available)",
                    sample.available_percent()
                );
                match step {
                    health::PressureStep::None => tracing::info!("{msg}"),
                    health::PressureStep::WarmingPaused => tracing::warn!("{msg}"),
                    health::PressureStep::NewDevicesPaused => tracing::error!("{msg}"),
                }
                let level = match step {
                    health::PressureStep::None => "info",
                    health::PressureStep::WarmingPaused => "warn",
                    health::PressureStep::NewDevicesPaused => "error",
                };
                self.log_hub(level, msg).await;
            }
        }
        if step_changed || last_sent.is_none_or(|t| t.elapsed() >= Duration::from_secs(30)) {
            let health = self.collect_host_health(sample, *last_step).await;
            *self.host_health.lock().await = Some(health.clone());
            if self.send(AgentMsg::HostHealth { health }).await {
                *last_sent = Some(Instant::now());
            }
        }

        let active: Vec<(String, String)> = self
            .leases
            .lock()
            .await
            .iter()
            .map(|(lid, did)| (lid.clone(), did.clone()))
            .collect();
        if active.is_empty() {
            return;
        }

        let snapshot = self.inventory.lock().await.clone();
        for (lease_id, device_id) in active {
            let Some(dev) = snapshot.get(&device_id) else {
                continue;
            };
            let drv = effective_driver(dev);
            if !matches!(drv, DriverKind::IosSimulator | DriverKind::AndroidEmulator) {
                continue;
            }
            let action = {
                let mut tracker = self.health_tracker.lock().await;
                tracker.observe(&lease_id, dev.state)
            };
            match action {
                health::HealthAction::None => {}
                health::HealthAction::Reboot { attempt } => {
                    tracing::warn!(%lease_id, %device_id, attempt, "leased virtual device stopped; auto-rebooting");
                    self.log_hub(
                        "warn",
                        format!("leased device {device_id} stopped; reboot attempt {attempt}"),
                    )
                    .await;
                    let res = match drv {
                        DriverKind::IosSimulator => match &self.ios_sim {
                            Some(s) => s.reboot(dev).await,
                            None => Err(anyhow!("ios_sim driver unavailable")),
                        },
                        DriverKind::AndroidEmulator => match &self.android_emu {
                            Some(e) => e.reboot(dev).await,
                            None => Err(anyhow!("android_emu driver unavailable")),
                        },
                        _ => Ok(()),
                    };
                    if let Err(e) = res {
                        tracing::warn!(%lease_id, %device_id, "auto-reboot failed: {e:#}");
                    }
                    self.rescan.notify_one();
                }
                health::HealthAction::DeviceLost => {
                    tracing::error!(%lease_id, %device_id, "leased virtual device lost after recovery attempts");
                    self.log_hub(
                        "error",
                        format!("leased device {device_id} (lease {lease_id}) lost after recovery attempts"),
                    )
                    .await;
                    self.health_tracker.lock().await.remove(&lease_id);
                }
            }
        }
    }

    async fn scan(&self) -> (Vec<DeviceInfo>, Vec<CatalogTemplate>) {
        let _g = self.scanning.lock().await;
        let mut all = Vec::new();
        let mut catalog = Vec::new();

        if let Some(a) = &self.android {
            all.extend(a.scan().await);
        }
        if let Some(e) = &self.android_emu {
            let (devs, tmpls) = e.scan().await;
            all.extend(devs);
            catalog.extend(tmpls);
        }
        if let Some(i) = &self.ios {
            all.extend(i.scan().await);
        }
        if let Some(s) = &self.ios_sim {
            let (devs, tmpls) = s.scan().await;
            all.extend(devs);
            catalog.extend(tmpls);
        }

        let has_ad = self.ad.is_some();
        let cached_dims = self.screen_dims.lock().await.clone();
        for d in &mut all {
            if has_ad {
                d.capabilities.agent_device = true;
            }
            if !d.props.contains_key("screen")
                && let Some((w, h)) = cached_dims.get(&d.id)
            {
                d.props.insert("screen".into(), format!("{w}x{h}"));
            }
            for tag in &self.cfg.tags {
                if !d.tags.contains(tag) {
                    d.tags.push(tag.clone());
                }
            }
        }

        all.sort_by(|a, b| a.id.cmp(&b.id));
        catalog.sort_by(|a, b| a.id.cmp(&b.id));
        let mut inv = self.inventory.lock().await;
        inv.clear();
        for d in &all {
            inv.insert(d.id.clone(), d.clone());
        }
        (all, catalog)
    }

    async fn device(&self, id: &str) -> Result<DeviceInfo> {
        if let Some(d) = self.inventory.lock().await.get(id) {
            return Ok(d.clone());
        }
        let _ = self.scan().await;
        self.inventory
            .lock()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow!("device {id} is not on this agent"))
    }

    fn request(&self, path: &str) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request> {
        let mut req = format!("{}{}", self.cfg.hub.trim_end_matches('/'), path).into_client_request()?;
        req.headers_mut()
            .insert("authorization", format!("Bearer {}", self.token).parse()?);
        Ok(req)
    }

    fn aggregated_capabilities(&self) -> DeviceCapabilities {
        let has_android = self.android.is_some() || self.android_emu.is_some();
        let has_any = has_android || self.ios.is_some() || self.ios_sim.is_some();
        DeviceCapabilities {
            adb: has_android,
            agent_device: self.ad.is_some(),
            stream: has_any,
            mjpeg: has_any,
            screenshot: true,
        }
    }

    async fn session(self: Arc<Self>) -> Result<()> {
        let (ws, _) = tokio_tungstenite::connect_async(self.request("/agent/connect")?)
            .await
            .context("connect hub")?;
        tracing::info!("connected to {}", self.cfg.hub);
        let (mut sink, mut stream) = ws.split();
        let (tx, mut rx) = mpsc::channel::<AgentMsg>(64);
        *self.out.lock().await = Some(tx.clone());
        let hostname = self
            .runner
            .run(runner::CommandSpec::new("hostname").timeout(Duration::from_secs(5)))
            .await
            .map_or_else(|_| String::new(), |o| o.stdout_str().trim().to_string());
        let agent_device_version = match &self.ad {
            Some(ad) => ad.version().await,
            None => None,
        };
        let (devices, catalog) = self.scan().await;
        tx.send(AgentMsg::Hello {
            agent_id: self.cfg.id.clone(),
            hostname,
            version: env!("CARGO_PKG_VERSION").into(),
            agent_device_version,
            capabilities: self.aggregated_capabilities(),
            catalog: catalog.clone(),
        })
        .await?;
        self.rescan.notify_one();
        let writer = tokio::spawn(async move {
            while let Some(m) = rx.recv().await {
                let Ok(t) = serde_json::to_string(&m) else { continue };
                if sink.send(Message::Text(t.into())).await.is_err() {
                    break;
                }
            }
        });
        tx.send(AgentMsg::Inventory { devices, catalog }).await?;
        let initial_health = {
            let cached = self.host_health.lock().await.clone();
            if let Some(h) = cached {
                h
            } else {
                let mem = health::sample_host_memory(&*self.runner).await;
                let h = self.collect_host_health(mem, health::PressureStep::None).await;
                *self.host_health.lock().await = Some(h.clone());
                h
            }
        };
        tx.send(AgentMsg::HostHealth { health: initial_health }).await?;

        while let Ok(Some(msg)) = tokio::time::timeout(Duration::from_secs(90), stream.next()).await {
            let text = match msg? {
                Message::Text(t) => t.to_string(),
                Message::Close(_) => break,
                _ => continue,
            };
            let m: HubMsg = match serde_json::from_str(&text) {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!("bad hub message: {e}");
                    continue;
                }
            };
            let me = self.clone();
            tokio::spawn(async move {
                if let Err(e) = me.handle(m).await {
                    tracing::warn!("{e:#}");
                }
            });
        }
        writer.abort();
        Err(anyhow!("hub closed the session"))
    }

    async fn record_frame_dimensions(&self, device_id: &str, bytes: &[u8]) {
        if let Some(dims) = stream::parse_image_dimensions(bytes) {
            self.screen_dims.lock().await.insert(device_id.to_string(), dims);
        }
    }

    async fn resolve_device_for_input(&self, mut d: DeviceInfo) -> DeviceInfo {
        if stream::parse_screen_dimensions_from_prop(&d).is_some() {
            return d;
        }
        let cached = self.screen_dims.lock().await.get(&d.id).copied();
        let probed = if cached.is_some() {
            cached
        } else if let Ok(Ok(frame)) = tokio::time::timeout(Duration::from_secs(5), self.capture_live_frame(&d)).await {
            stream::parse_image_dimensions(&frame)
        } else {
            None
        };
        if let Some((w, h)) = probed {
            d.props.insert("screen".into(), format!("{w}x{h}"));
        }
        d
    }

    async fn capture_screenshot(&self, d: &DeviceInfo) -> Result<Vec<u8>> {
        let bytes = match effective_driver(d) {
            DriverKind::AndroidUsb => match &self.android {
                Some(a) => a.screenshot(d).await,
                None => crate::adb::exec_out(&d.serial, "screencap -p").await,
            },
            DriverKind::AndroidEmulator => match &self.android_emu {
                Some(e) => e.screenshot(d).await,
                None => Err(anyhow!("android emulator driver is not enabled on this agent")),
            },
            DriverKind::IosSimulator => match &self.ios_sim {
                Some(s) => s.screenshot(d).await,
                None => Err(anyhow!("iOS simulator driver is not enabled on this agent")),
            },
            DriverKind::IosPhysical | DriverKind::Vphone => match &self.ios {
                Some(i) => i.screenshot(d).await,
                None => Err(anyhow!("iOS is not enabled on this agent")),
            },
        }?;
        self.record_frame_dimensions(&d.id, &bytes).await;
        Ok(bytes)
    }

    async fn capture_live_frame(&self, d: &DeviceInfo) -> Result<Vec<u8>> {
        let bytes = match effective_driver(d) {
            DriverKind::IosSimulator => match &self.ios_sim {
                Some(s) => s.screenshot_jpeg(d).await?,
                None => self.capture_screenshot(d).await?,
            },
            DriverKind::IosPhysical | DriverKind::Vphone => match &self.ios {
                Some(i) => i.live_frame(d).await?,
                None => self.capture_screenshot(d).await?,
            },
            _ => return self.capture_screenshot(d).await,
        };
        self.record_frame_dimensions(&d.id, &bytes).await;
        Ok(bytes)
    }

    async fn capture_logs(&self, d: &DeviceInfo, lines: u32, filter: Option<&str>) -> Result<String> {
        let limit = lines.clamp(1, 10_000);
        match effective_driver(d) {
            DriverKind::AndroidUsb => {
                if let Some(a) = &self.android {
                    a.logs(d, limit, filter).await
                } else {
                    let cmd = format!("logcat -d -t {limit}");
                    let bytes = tokio::time::timeout(Duration::from_secs(20), crate::adb::exec_out(&d.serial, &cmd))
                        .await
                        .map_err(|_| anyhow!("adb logcat timed out"))??;
                    Ok(stream::filter_and_cap_logs(
                        &String::from_utf8_lossy(&bytes),
                        limit,
                        filter,
                        stream::MAX_LOGS_BYTES,
                    ))
                }
            }
            DriverKind::AndroidEmulator => match &self.android_emu {
                Some(e) => e.logs(d, limit, filter).await,
                None => Err(anyhow!("android emulator driver is not enabled on this agent")),
            },
            DriverKind::IosSimulator => match &self.ios_sim {
                Some(s) => s.logs(d, limit, filter).await,
                None => Err(anyhow!("iOS simulator driver is not enabled on this agent")),
            },
            DriverKind::IosPhysical | DriverKind::Vphone => match &self.ios {
                Some(i) => i.logs(d, limit, filter).await,
                None => Err(anyhow!("iOS is not enabled on this agent")),
            },
        }
    }

    async fn handle(self: Arc<Self>, m: HubMsg) -> Result<()> {
        match m {
            HubMsg::LeaseStart {
                lease_id,
                device_id,
                holder,
                options,
            } => {
                let res = self.lease_start(&lease_id, &device_id, &holder, &options).await;
                let (ok, error, tok) = match res {
                    Ok(tok) => (true, None, tok),
                    Err(e) => (false, Some(format!("{e:#}")), None),
                };
                tracing::info!(
                    %lease_id,
                    %device_id,
                    %holder,
                    ok,
                    "lease start {}",
                    error.as_deref().unwrap_or("")
                );
                self.send(AgentMsg::LeaseReady {
                    lease_id,
                    ok,
                    error,
                    agent_device_token: tok,
                })
                .await;
                self.rescan.notify_one();
            }
            HubMsg::LeaseEnd {
                lease_id,
                device_id,
                reason,
                stop,
            } => {
                tracing::info!(%lease_id, %device_id, %reason, "lease end");
                self.leases.lock().await.remove(&lease_id);
                self.health_tracker.lock().await.remove(&lease_id);
                if let Some(ad) = &self.ad {
                    ad.stop(&lease_id).await;
                }
                if let Ok(d) = self.device(&device_id).await {
                    match effective_driver(&d) {
                        DriverKind::AndroidUsb => {
                            if let Some(a) = &self.android {
                                a.release(&d).await;
                            }
                        }
                        DriverKind::AndroidEmulator => {
                            if let Some(e) = &self.android_emu {
                                e.release(&d, &lease_id, stop).await;
                            }
                        }
                        DriverKind::IosSimulator => {
                            if let Some(s) = &self.ios_sim {
                                s.release(&d, &lease_id, stop).await;
                            }
                        }
                        DriverKind::IosPhysical | DriverKind::Vphone => {
                            if let Some(i) = &self.ios {
                                i.release(&d, stop).await;
                            }
                        }
                    }
                }
                self.rescan.notify_one();
            }
            HubMsg::OpenStream {
                stream_id,
                device_id,
                kind,
            } => {
                Box::pin(self.handle_open_stream(stream_id, device_id, kind)).await?;
            }
        }
        Ok(())
    }

    async fn handle_open_stream(self: Arc<Self>, stream_id: String, device_id: String, kind: StreamKind) -> Result<()> {
        let (ws, _) = tokio_tungstenite::connect_async(self.request(&format!("/agent/stream/{stream_id}"))?).await?;
        let d = self.device(&device_id).await?;
        match kind {
            StreamKind::Adb => {
                let (a, b) = tokio::io::duplex(512 * 1024);
                tokio::spawn(pump(ws, a));
                if effective_driver(&d) == DriverKind::AndroidEmulator
                    && let Some(e) = &self.android_emu
                {
                    Box::pin(e.serve_adb_bridge(b, &d)).await?;
                } else {
                    Box::pin(crate::adb::serve_bridge(b, d.serial.clone())).await?;
                }
            }
            StreamKind::Screenshot => {
                let img = self.capture_screenshot(&d).await?;
                let (mut sink, _) = ws.split();
                for chunk in img.chunks(1 << 20) {
                    sink.send(Message::Binary(chunk.to_vec().into())).await?;
                }
                sink.send(Message::Close(None)).await?;
            }
            StreamKind::AgentDevice { lease_id } => {
                let port = match &self.ad {
                    Some(ad) => ad.port(&lease_id).await,
                    None => None,
                }
                .ok_or_else(|| anyhow!("lease {lease_id} has no agent-device proxy here"))?;
                let sock = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
                pump(ws, sock).await;
            }
            StreamKind::Mjpeg { .. } => {
                let me = self.clone();
                let dev = d.clone();
                let capture: stream::FrameCaptureFn<'_> = Box::new(move || {
                    let me = me.clone();
                    let dev = dev.clone();
                    Box::pin(async move { me.capture_live_frame(&dev).await })
                });
                stream::serve_mjpeg(ws, capture).await?;
            }
            StreamKind::Video { .. } => {
                let me = self.clone();
                let dev = d.clone();
                let capture: stream::FrameCaptureFn<'_> = Box::new(move || {
                    let me = me.clone();
                    let dev = dev.clone();
                    Box::pin(async move { me.capture_live_frame(&dev).await })
                });
                stream::serve_video(ws, capture).await?;
            }
            StreamKind::Input { .. } => {
                let d = self.resolve_device_for_input(d).await;
                let (adb_bin, adb_port) = if effective_driver(&d) == DriverKind::AndroidEmulator {
                    match &self.android_emu {
                        Some(e) => (e.adb_bin().to_string(), Some(e.active_target(&d).await.0)),
                        None => (
                            "adb".to_string(),
                            d.props.get("adb_server_port").and_then(|s| s.parse().ok()),
                        ),
                    }
                } else {
                    let bin = self
                        .android
                        .as_ref()
                        .map_or_else(|| "adb".to_string(), |a| a.adb_bin().to_string());
                    (bin, None)
                };
                Box::pin(stream::serve_input(ws, &d, &adb_bin, adb_port, self.runner.clone())).await?;
            }
            StreamKind::Logs { lines, filter, .. } => {
                let (mut sink, _) = ws.split();
                match self.capture_logs(&d, lines, filter.as_deref()).await {
                    Ok(text) => {
                        for chunk in text.as_bytes().chunks(64 * 1024) {
                            sink.send(Message::Binary(chunk.to_vec().into())).await?;
                        }
                        sink.send(Message::Close(None)).await?;
                    }
                    Err(e) => {
                        let msg = format!("{e:#}");
                        let mut end = msg.len().min(120);
                        while end > 0 && !msg.is_char_boundary(end) {
                            end -= 1;
                        }
                        let _ = sink
                            .send(Message::Close(Some(CloseFrame {
                                code: CloseCode::Error,
                                reason: msg[..end].to_string().into(),
                            })))
                            .await;
                        return Err(e);
                    }
                }
            }
        }
        Ok(())
    }

    async fn lease_start(
        &self,
        lease_id: &str,
        device_id: &str,
        holder: &str,
        options: &LeaseOptions,
    ) -> Result<Option<String>> {
        let d = self.device(device_id).await?;
        let already = self
            .leases
            .lock()
            .await
            .insert(lease_id.into(), device_id.into())
            .is_some();
        self.health_tracker.lock().await.remove(lease_id);

        match effective_driver(&d) {
            DriverKind::AndroidUsb => {
                self.android
                    .as_ref()
                    .ok_or_else(|| anyhow!("android disabled"))?
                    .prepare(&d)
                    .await?;
            }
            DriverKind::AndroidEmulator => {
                self.android_emu
                    .as_ref()
                    .ok_or_else(|| anyhow!("android emulator driver disabled"))?
                    .prepare(&d, lease_id, options)
                    .await?;
            }
            DriverKind::IosSimulator => {
                self.ios_sim
                    .as_ref()
                    .ok_or_else(|| anyhow!("iOS simulator driver disabled"))?
                    .prepare(&d, lease_id, options)
                    .await?;
            }
            DriverKind::IosPhysical | DriverKind::Vphone => {
                self.ios
                    .as_ref()
                    .ok_or_else(|| anyhow!("ios disabled"))?
                    .prepare(&d, lease_id, holder)
                    .await?;
            }
        }
        if !options.agent_device {
            return Ok(None);
        }
        let ad = self
            .ad
            .as_ref()
            .ok_or_else(|| anyhow!("agent-device is not set up on this agent"))?;
        if already && let Some(t) = ad.token(lease_id).await {
            return Ok(Some(t));
        }
        Ok(Some(ad.start(lease_id, &d).await?))
    }
}

/// Copy bytes both ways between a hub stream WebSocket and a byte stream.
pub async fn pump<S, IO>(ws: tokio_tungstenite::WebSocketStream<S>, io: IO)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    IO: AsyncRead + AsyncWrite + Send + 'static,
{
    let (mut sink, mut stream) = ws.split();
    let (mut rd, mut wr) = tokio::io::split(io);
    let up = async move {
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            match rd.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if sink.send(Message::Binary(buf[..n].to_vec().into())).await.is_err() {
                        break;
                    }
                }
            }
        }
        let _ = sink.send(Message::Close(None)).await;
    };
    let down = async move {
        while let Some(Ok(m)) = stream.next().await {
            match m {
                Message::Binary(b) => {
                    if wr.write_all(&b).await.is_err() {
                        break;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        let _ = wr.shutdown().await;
    };
    tokio::select! {
        () = up => {},
        () = down => {},
    }
}

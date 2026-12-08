//! One `agent-device proxy` per lease that asks for it.
//! The proxy listens on 127.0.0.1 only; the hub reaches it through a stream and the caller
//! authenticates with the lease's own token, which the proxy checks.
//!
//! The daemon state dir is per device, not per lease, so the XCUITest runner built for a device
//! is reused by the next lease of that device (sticky leases skip the slow first build).

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use serde::Deserialize;
use tokio::process::Command;
use tokio::sync::Mutex;

use super::runner::{CommandRunner, CommandSpec, RealRunner};
use crate::proto::{DeviceInfo, DeviceKind, Platform};

#[derive(Debug, Deserialize, Clone)]
pub struct AgentDeviceConfig {
    /// The agent-device executable.
    pub bin: String,
    /// Working dir for the proxy (where its node_modules live).
    pub cwd: Option<String>,
    /// PATH for the proxy (node first).
    pub path: String,
    /// Directories put in front of PATH for virtual iOS devices (e.g. vphone xcodebuild/xcrun shims).
    #[serde(default)]
    pub virtual_path_prefix: Option<String>,
    /// Root of per-device daemon state dirs.
    pub state_root: String,
    pub log_dir: String,
    #[serde(default = "port_base")]
    pub port_base: u16,
    /// Extra environment for the proxy.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

fn port_base() -> u16 {
    4800
}

/// Sanitize a device id for safe use as a single path component.
pub fn sanitize_id(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Extract a non-empty version string from `agent-device --version` stdout.
pub fn parse_agent_device_version(stdout: &str) -> Option<String> {
    let trimmed = stdout.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

struct Proxy {
    pid: u32,
    port: u16,
    token: String,
    state: PathBuf,
    path: String,
}

pub struct AgentDeviceMgr {
    cfg: AgentDeviceConfig,
    runner: Arc<dyn CommandRunner>,
    procs: Mutex<HashMap<String, Proxy>>,
}

impl AgentDeviceMgr {
    pub fn new(cfg: AgentDeviceConfig) -> Self {
        Self::with_runner(cfg, Arc::new(RealRunner))
    }

    pub fn with_runner(cfg: AgentDeviceConfig, runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            cfg,
            runner,
            procs: Mutex::default(),
        }
    }

    pub async fn version(&self) -> Option<String> {
        let mut spec = CommandSpec::new(&self.cfg.bin)
            .arg("--version")
            .env_clear()
            .timeout(Duration::from_secs(5));
        for (k, v) in self.base_env(&self.cfg.path) {
            spec = spec.env(k, v);
        }
        let out = self.runner.run(spec).await.ok()?;
        if !out.success() {
            return None;
        }
        parse_agent_device_version(&out.stdout_str())
    }

    fn base_env(&self, path: &str) -> Vec<(String, String)> {
        let mut env = vec![
            ("HOME".to_string(), std::env::var("HOME").unwrap_or_default()),
            ("USER".to_string(), std::env::var("USER").unwrap_or_default()),
            ("PATH".to_string(), path.to_string()),
        ];
        env.extend(self.cfg.env.iter().map(|(k, v)| (k.clone(), v.clone())));
        env
    }

    async fn daemon_stop(&self, state: &Path, path: &str) {
        if !state.is_dir() {
            return;
        }
        let mut spec = CommandSpec::new(&self.cfg.bin)
            .args(["daemon", "stop", "--clean", "--state-dir", &state.display().to_string()])
            .env_clear()
            .timeout(Duration::from_secs(120));
        for (k, v) in self.base_env(path) {
            spec = spec.env(k, v);
        }
        let _ = self.runner.run(spec).await;
        // A job that died mid-recording leaves its session open, and the next daemon would resume it.
        let _ = std::fs::remove_dir_all(state.join("sessions"));
    }

    /// Proxies left by a previous run of the agent: kill them and clean their daemons.
    pub async fn cleanup_stale(&self) {
        let Ok(rd) = std::fs::read_dir(&self.cfg.state_root) else {
            return;
        };
        for e in rd.flatten() {
            let dir = e.path();
            let pidf = dir.join("farm-proxy.pid");
            if let Ok(pid) = std::fs::read_to_string(&pidf) {
                if let Ok(pid) = pid.trim().parse::<i32>() {
                    let _ = self
                        .runner
                        .run(
                            CommandSpec::new("/bin/kill")
                                .args(["-TERM", &format!("-{pid}")])
                                .timeout(Duration::from_secs(5)),
                        )
                        .await;
                }
                let _ = std::fs::remove_file(&pidf);
                let path =
                    std::fs::read_to_string(dir.join("farm-proxy.path")).unwrap_or_else(|_| self.cfg.path.clone());
                self.daemon_stop(&dir, path.trim()).await;
                tracing::info!("cleaned stale agent-device state {}", dir.display());
            }
        }
    }

    pub async fn port(&self, lease_id: &str) -> Option<u16> {
        self.procs.lock().await.get(lease_id).map(|p| p.port)
    }

    pub async fn token(&self, lease_id: &str) -> Option<String> {
        self.procs.lock().await.get(lease_id).map(|p| p.token.clone())
    }

    fn free_port(&self, used: &[u16]) -> Option<u16> {
        (self.cfg.port_base..self.cfg.port_base.saturating_add(200))
            .find(|p| !used.contains(p) && std::net::TcpListener::bind(("127.0.0.1", *p)).is_ok())
    }

    pub async fn start(&self, lease_id: &str, d: &DeviceInfo) -> Result<String> {
        self.stop(lease_id).await;
        let used: Vec<u16> = self.procs.lock().await.values().map(|p| p.port).collect();
        let port = self
            .free_port(&used)
            .ok_or_else(|| anyhow!("no free port for agent-device"))?;
        let token = crate::util::token(24);
        let state = PathBuf::from(&self.cfg.state_root).join(sanitize_id(&d.id));
        std::fs::create_dir_all(&state)?;
        // An earlier lease's daemon on this device may still hold sessions.
        let path = match (&self.cfg.virtual_path_prefix, d.platform, d.kind) {
            (Some(pre), Platform::Ios, DeviceKind::Virtual) => format!("{pre}:{}", self.cfg.path),
            _ => self.cfg.path.clone(),
        };
        self.daemon_stop(&state, &path).await;
        std::fs::create_dir_all(&self.cfg.log_dir)?;
        let log_path = PathBuf::from(&self.cfg.log_dir).join(format!("ad-{}.log", sanitize_id(&d.id)));
        let log = {
            let mut opts = std::fs::OpenOptions::new();
            opts.create(true).write(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                // It prints the token: owner-only.
                opts.mode(0o600);
            }
            opts.open(&log_path)?
        };
        let mut cmd = Command::new(&self.cfg.bin);
        cmd.args([
            "proxy",
            "--host",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--daemon-auth-token",
            &token,
            "--state-dir",
        ])
        .arg(&state)
        .env_clear()
        .envs(self.base_env(&path))
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        .kill_on_drop(false);
        #[cfg(unix)]
        cmd.process_group(0);
        if let Some(cwd) = &self.cfg.cwd {
            cmd.current_dir(cwd);
        }
        let mut child = cmd.spawn()?;
        let pid = child.id().unwrap_or(0);
        std::fs::write(state.join("farm-proxy.pid"), pid.to_string())?;
        std::fs::write(state.join("farm-proxy.path"), &path)?;
        tokio::spawn(async move {
            let _ = child.wait().await;
        });
        self.procs.lock().await.insert(
            lease_id.into(),
            Proxy {
                pid,
                port,
                token: token.clone(),
                state: state.clone(),
                path,
            },
        );
        let http = reqwest::Client::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while tokio::time::Instant::now() < deadline {
            if let Ok(r) = http
                .get(format!("http://127.0.0.1:{port}/health"))
                .timeout(Duration::from_secs(5))
                .send()
                .await
                && r.status().is_success()
            {
                tracing::info!("agent-device proxy for {} on :{port} (pid {pid})", d.id);
                return Ok(token);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        self.stop(lease_id).await;
        bail!("agent-device proxy did not start (log {})", log_path.display())
    }

    pub async fn stop(&self, lease_id: &str) {
        let Some(p) = self.procs.lock().await.remove(lease_id) else {
            return;
        };
        if p.pid > 0 {
            let _ = self
                .runner
                .run(
                    CommandSpec::new("/bin/kill")
                        .args(["-TERM", &format!("-{}", p.pid)])
                        .timeout(Duration::from_secs(5)),
                )
                .await;
        }
        let _ = std::fs::remove_file(p.state.join("farm-proxy.pid"));
        self.daemon_stop(&p.state, &p.path).await;
        tracing::info!("agent-device proxy for lease {lease_id} stopped");
    }
}

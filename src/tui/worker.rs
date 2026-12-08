//! Asynchronous side-effect worker & SSE supervisor for the Ratatui TUI.
//!
//! Spawns all HTTP requests, SSE subscriptions, and local subprocesses off the UI loop
//! and delivers results back via `mpsc::UnboundedSender<Msg>`.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use futures_util::StreamExt as _;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use crate::api::{
    FarmClient, HubProfile, SseMessage, active_profile_name, derive_hub_name, load_config, normalize_hub_url,
    resolve_target_with, save_config, validate_hub_name,
};
use crate::tui::state::{ApiResponse, Effect, HubChoice, LocalResponse, Msg, SseStatus, hub_choices_from_config};
use crate::tui::terminal::copy_to_clipboard;

const SSE_IDLE_TIMEOUT: Duration = Duration::from_secs(45);
const SSE_BACKOFF_SECS: [u64; 5] = [1, 2, 5, 15, 30];

/// Executes [`Effect`]s asynchronously against [`FarmClient`] and the local OS.
pub struct Worker {
    client: Arc<RwLock<FarmClient>>,
    tx: mpsc::UnboundedSender<Msg>,
    lease_create_abort: Option<AbortHandle>,
    sse_abort: Arc<Mutex<Option<AbortHandle>>>,
    hub_op_abort: Option<AbortHandle>,
}

impl Worker {
    pub fn new(client: FarmClient, tx: mpsc::UnboundedSender<Msg>) -> Self {
        Self {
            client: Arc::new(RwLock::new(client)),
            tx,
            lease_create_abort: None,
            sse_abort: Arc::new(Mutex::new(None)),
            hub_op_abort: None,
        }
    }

    fn current_client(&self) -> FarmClient {
        self.client.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Start (or restart) the real-time SSE supervisor (`GET /v1/events`) with automatic backoff & polling fallback.
    pub fn start_sse(&mut self) {
        let client = self.current_client();
        restart_sse_supervisor(&self.sse_abort, client, self.tx.clone());
    }

    /// Dispatch one side effect without blocking the caller.
    pub fn dispatch(&mut self, effect: Effect) {
        let client = self.current_client();
        let tx = self.tx.clone();
        match effect {
            Effect::FetchWhoAmI(gen_id) => {
                tokio::spawn(async move {
                    let res = client.whoami().await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::WhoAmI(gen_id, res))));
                });
            }
            Effect::FetchStatus(gen_id) => {
                tokio::spawn(async move {
                    let res = client.status().await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::Status(gen_id, res))));
                });
            }
            Effect::FetchQueue(gen_id) => {
                tokio::spawn(async move {
                    let res = client.queue().await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::Queue(gen_id, res))));
                });
            }
            Effect::FetchDevices(gen_id) => {
                tokio::spawn(async move {
                    let res = client.devices().await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::Devices(gen_id, res))));
                });
            }
            Effect::FetchLeases { slot, gen_id, filter } => {
                tokio::spawn(async move {
                    let res = client.leases(&filter).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::Leases(slot, gen_id, res))));
                });
            }
            Effect::FetchUsage { slot, gen_id, filter } => {
                tokio::spawn(async move {
                    let res = client.usage(&filter).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::Usage(slot, gen_id, res))));
                });
            }
            Effect::FetchAudit { slot, gen_id, filter } => {
                tokio::spawn(async move {
                    let res = client.audit(&filter).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::Audit(slot, gen_id, res))));
                });
            }
            Effect::FetchLeaseDetail(id) => {
                tokio::spawn(async move {
                    let res = client.get_lease(&id).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::LeaseFetched(res))));
                });
            }
            Effect::CreateLease { req, adb_connect } => {
                if let Some(prev) = self.lease_create_abort.take() {
                    prev.abort();
                }
                let handle = tokio::spawn(async move {
                    let result = client.create_lease(&req, None).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::LeaseCreated { result, adb_connect })));
                });
                self.lease_create_abort = Some(handle.abort_handle());
            }
            Effect::CancelCreateLease => {
                if let Some(prev) = self.lease_create_abort.take() {
                    prev.abort();
                }
            }
            Effect::RenewLease { id, minutes } => {
                tokio::spawn(async move {
                    let res = client.renew_lease(&id, minutes).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::LeaseRenewed(res))));
                });
            }
            Effect::ReleaseLease { id, stop } => {
                tokio::spawn(async move {
                    let result = client.release_lease(&id, stop).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::LeaseReleased { lease_id: id, result })));
                });
            }
            Effect::HandoverLease { id } => {
                tokio::spawn(async move {
                    let res = client.handover_lease(&id, None).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::HandoverCreated(res))));
                });
            }
            Effect::DisableDevice { id, note } => {
                tokio::spawn(async move {
                    let result = client.disable_device(&id, note.as_deref()).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::DeviceToggled {
                        device_id: id,
                        disabled: true,
                        result,
                    })));
                });
            }
            Effect::EnableDevice { id } => {
                tokio::spawn(async move {
                    let result = client.enable_device(&id).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::DeviceToggled {
                        device_id: id,
                        disabled: false,
                        result,
                    })));
                });
            }
            Effect::SaveScreenshot {
                device_id,
                device_label,
                lease_id,
            } => {
                tokio::spawn(async move {
                    let result = capture_and_save_screenshot(&client, &device_id, lease_id.as_deref()).await;
                    let _ = tx.send(Msg::Api(Box::new(ApiResponse::ScreenshotSaved {
                        device_label,
                        result,
                    })));
                });
            }
            Effect::CopyClipboard { label, text } => {
                tokio::spawn(async move {
                    let res = copy_to_clipboard(&text).await.map(|()| label);
                    let _ = tx.send(Msg::Local(LocalResponse::ClipboardCopied(res)));
                });
            }
            Effect::RunAdbConnect(target) => {
                tokio::spawn(async move {
                    let res = run_adb_connect(&target).await;
                    let _ = tx.send(Msg::Local(LocalResponse::AdbConnected(res)));
                });
            }
            Effect::OpenExternal(target) => {
                tokio::spawn(async move {
                    let res = open_external(&target).await;
                    let _ = tx.send(Msg::Local(LocalResponse::ExternalOpened(res)));
                });
            }
            Effect::ExportCsv { filename, content } => {
                tokio::spawn(async move {
                    let path = PathBuf::from(&filename);
                    let res = tokio::fs::write(&path, content.as_bytes())
                        .await
                        .map(|()| path)
                        .map_err(|e| e.to_string());
                    let _ = tx.send(Msg::Local(LocalResponse::CsvExported(res)));
                });
            }
            Effect::SwitchHub { name } => {
                if let Some(prev) = self.hub_op_abort.take() {
                    prev.abort();
                }
                let client_lock = Arc::clone(&self.client);
                let sse_abort = Arc::clone(&self.sse_abort);
                let handle = tokio::spawn(async move {
                    handle_switch_hub(&name, &client_lock, &sse_abort, &tx).await;
                });
                self.hub_op_abort = Some(handle.abort_handle());
            }
            Effect::JoinHub { url, name, token_file } => {
                if let Some(prev) = self.hub_op_abort.take() {
                    prev.abort();
                }
                let client_lock = Arc::clone(&self.client);
                let sse_abort = Arc::clone(&self.sse_abort);
                let handle = tokio::spawn(async move {
                    handle_join_hub(
                        &url,
                        name.as_deref(),
                        token_file.as_deref(),
                        &client_lock,
                        &sse_abort,
                        &tx,
                    )
                    .await;
                });
                self.hub_op_abort = Some(handle.abort_handle());
            }
            Effect::RemoveHub { name } => {
                if let Some(prev) = self.hub_op_abort.take() {
                    prev.abort();
                }
                let client_lock = Arc::clone(&self.client);
                let sse_abort = Arc::clone(&self.sse_abort);
                let handle = tokio::spawn(async move {
                    handle_remove_hub(&name, &client_lock, &sse_abort, &tx).await;
                });
                self.hub_op_abort = Some(handle.abort_handle());
            }
            Effect::DrainAgent { id, drain, note } => {
                tokio::spawn(async move {
                    let result = if drain {
                        client.drain_agent(&id, note.as_deref()).await
                    } else {
                        client.undrain_agent(&id).await
                    };
                    let _ = tx.send(Msg::AgentDrainDone {
                        id,
                        drained: drain,
                        result,
                    });
                });
            }
            Effect::Quit => {}
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let prev_sse = {
            let mut guard = self.sse_abort.lock().unwrap_or_else(PoisonError::into_inner);
            guard.take()
        };
        if let Some(h) = prev_sse {
            h.abort();
        }
        if let Some(h) = self.lease_create_abort.take() {
            h.abort();
        }
        if let Some(h) = self.hub_op_abort.take() {
            h.abort();
        }
    }
}

fn read_client_url(client_lock: &RwLock<FarmClient>) -> String {
    client_lock
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .base_url()
        .to_string()
}

fn restart_sse_supervisor(sse_abort: &Mutex<Option<AbortHandle>>, client: FarmClient, tx: mpsc::UnboundedSender<Msg>) {
    let handle = tokio::spawn(async move {
        run_sse_supervisor(client, tx).await;
    });
    let prev = {
        let mut guard = sse_abort.lock().unwrap_or_else(PoisonError::into_inner);
        guard.replace(handle.abort_handle())
    };
    if let Some(h) = prev {
        h.abort();
    }
}

fn swap_hub_live(
    client_lock: &RwLock<FarmClient>,
    sse_abort: &Mutex<Option<AbortHandle>>,
    tx: &mpsc::UnboundedSender<Msg>,
    new_client: FarmClient,
) {
    {
        let mut guard = client_lock.write().unwrap_or_else(PoisonError::into_inner);
        *guard = new_client.clone();
    }
    restart_sse_supervisor(sse_abort, new_client, tx.clone());
}

fn expand_token_file_path(raw: &str) -> PathBuf {
    let cred = crate::util::credential_path(raw);
    if let Some(rest) = cred.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(cred)
}

async fn handle_switch_hub(
    name: &str,
    client_lock: &RwLock<FarmClient>,
    sse_abort: &Mutex<Option<AbortHandle>>,
    tx: &mpsc::UnboundedSender<Msg>,
) {
    match switch_hub_inner(name).await {
        Ok((target_name, url, new_client, profiles)) => {
            swap_hub_live(client_lock, sse_abort, tx, new_client);
            let _ = tx.send(Msg::HubSwitched {
                name: target_name,
                url,
                profiles,
            });
        }
        Err(err) => {
            let cfg = load_config();
            let cur_url = read_client_url(client_lock);
            let active = active_profile_name(&cfg);
            let profiles = hub_choices_from_config(&cfg, &active, &cur_url);
            let _ = tx.send(Msg::HubProfilesUpdated {
                profiles,
                toast: Some(format!("Switch hub failed: {err}")),
            });
        }
    }
}

async fn switch_hub_inner(name: &str) -> Result<(String, String, FarmClient, Vec<HubChoice>), String> {
    if name.eq_ignore_ascii_case("local") {
        let (url, token) = crate::local::ensure_started(&crate::local::paths())
            .await
            .map_err(|e| format!("start local daemon: {e}"))?;
        let new_client = FarmClient::new(url.clone(), Some(token)).map_err(|e| e.to_string())?;
        let mut cfg = load_config();
        cfg.current = Some("local".to_string());
        save_config(&cfg).map_err(|e| format!("save config: {e}"))?;
        let profiles = hub_choices_from_config(&cfg, "local", &url);
        return Ok(("local".to_string(), url, new_client, profiles));
    }

    let mut cfg = load_config();
    let cfg_clone = cfg.clone();
    let profile_name = name.to_string();
    let resolved = tokio::task::spawn_blocking(move || {
        let local_dir = crate::util::local_state_dir();
        resolve_target_with(
            &cfg_clone,
            None,
            Some(&profile_name),
            None,
            false,
            None,
            None,
            None,
            local_dir.as_deref(),
        )
    })
    .await
    .map_err(|e| format!("resolve hub profile: {e}"))?
    .map_err(|e| e.to_string())?;

    let url = resolved
        .url
        .ok_or_else(|| format!("hub profile `{name}` has no URL configured"))?;
    let new_client = FarmClient::new(url.clone(), resolved.token).map_err(|e| e.to_string())?;
    cfg.current = Some(resolved.name.clone());
    save_config(&cfg).map_err(|e| format!("save config: {e}"))?;
    let profiles = hub_choices_from_config(&cfg, &resolved.name, &url);
    Ok((resolved.name, url, new_client, profiles))
}

async fn handle_join_hub(
    raw_url: &str,
    raw_name: Option<&str>,
    raw_token_file: Option<&str>,
    client_lock: &RwLock<FarmClient>,
    sse_abort: &Mutex<Option<AbortHandle>>,
    tx: &mpsc::UnboundedSender<Msg>,
) {
    match join_hub_inner(raw_url, raw_name, raw_token_file).await {
        Ok((alias, normalized_url, new_client, profiles)) => {
            swap_hub_live(client_lock, sse_abort, tx, new_client);
            let _ = tx.send(Msg::HubSwitched {
                name: alias,
                url: normalized_url,
                profiles,
            });
        }
        Err(err) => {
            let _ = tx.send(Msg::JoinHubFailed(err));
        }
    }
}

async fn join_hub_inner(
    raw_url: &str,
    raw_name: Option<&str>,
    raw_token_file: Option<&str>,
) -> Result<(String, String, FarmClient, Vec<HubChoice>), String> {
    let normalized_url = normalize_hub_url(raw_url).map_err(|e| e.to_string())?;
    let alias = raw_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| derive_hub_name(&normalized_url), str::to_string);
    validate_hub_name(&alias).map_err(|e| e.to_string())?;

    let clean_token_file = raw_token_file
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let token = if let Some(ref tf) = clean_token_file {
        let path = expand_token_file_path(tf);
        let raw = tokio::fs::read_to_string(&path)
            .await
            .map_err(|e| format!("read token file `{}`: {e}", path.display()))?;
        let trimmed = raw.trim().to_string();
        if trimmed.is_empty() {
            return Err(format!("token file `{}` is empty", path.display()));
        }
        Some(trimmed)
    } else {
        None
    };

    let new_client = FarmClient::new(normalized_url.clone(), token).map_err(|e| e.to_string())?;
    let healthy = new_client
        .healthz()
        .await
        .map_err(|e| format!("hub /healthz failed: {e}"))?;
    if !healthy {
        return Err("hub /healthz returned non-success status".to_string());
    }
    let _whoami = new_client
        .whoami()
        .await
        .map_err(|e| format!("hub /v1/whoami failed: {e}"))?;

    let mut cfg = load_config();
    cfg.hubs.insert(
        alias.clone(),
        HubProfile {
            url: normalized_url.clone(),
            token: None,
            token_file: clean_token_file,
            token_command: None,
            label: None,
        },
    );
    cfg.current = Some(alias.clone());
    save_config(&cfg).map_err(|e| format!("save config: {e}"))?;
    let profiles = hub_choices_from_config(&cfg, &alias, &normalized_url);
    Ok((alias, normalized_url, new_client, profiles))
}

async fn handle_remove_hub(
    name: &str,
    client_lock: &RwLock<FarmClient>,
    sse_abort: &Mutex<Option<AbortHandle>>,
    tx: &mpsc::UnboundedSender<Msg>,
) {
    if name.eq_ignore_ascii_case("local") {
        let cfg = load_config();
        let cur_url = read_client_url(client_lock);
        let active = active_profile_name(&cfg);
        let profiles = hub_choices_from_config(&cfg, &active, &cur_url);
        let _ = tx.send(Msg::HubProfilesUpdated {
            profiles,
            toast: Some("Cannot remove built-in local hub".to_string()),
        });
        return;
    }

    let mut cfg = load_config();
    let removed = cfg.hubs.remove(name).is_some();
    let was_current = cfg.current.as_deref() == Some(name);
    if was_current {
        cfg.current = Some("local".to_string());
    }
    if let Err(e) = save_config(&cfg) {
        let cur_url = read_client_url(client_lock);
        let active = active_profile_name(&cfg);
        let profiles = hub_choices_from_config(&cfg, &active, &cur_url);
        let _ = tx.send(Msg::HubProfilesUpdated {
            profiles,
            toast: Some(format!("Remove hub failed: {e}")),
        });
        return;
    }

    if was_current {
        match crate::local::ensure_started(&crate::local::paths()).await {
            Ok((url, tok)) => match FarmClient::new(url.clone(), Some(tok)) {
                Ok(new_client) => {
                    let profiles = hub_choices_from_config(&cfg, "local", &url);
                    swap_hub_live(client_lock, sse_abort, tx, new_client);
                    let _ = tx.send(Msg::HubSwitched {
                        name: "local".to_string(),
                        url,
                        profiles,
                    });
                }
                Err(e) => {
                    let profiles = hub_choices_from_config(&cfg, "local", "");
                    let _ = tx.send(Msg::HubProfilesUpdated {
                        profiles,
                        toast: Some(format!("Removed hub {name}; local client failed: {e}")),
                    });
                }
            },
            Err(e) => {
                let profiles = hub_choices_from_config(&cfg, "local", "");
                let _ = tx.send(Msg::HubProfilesUpdated {
                    profiles,
                    toast: Some(format!("Removed hub {name}; switch to local failed: {e}")),
                });
            }
        }
        return;
    }

    let cur_url = read_client_url(client_lock);
    let active = active_profile_name(&cfg);
    let profiles = hub_choices_from_config(&cfg, &active, &cur_url);
    let toast = if removed {
        Some(format!("Removed hub {name}"))
    } else {
        Some(format!("Hub {name} not found in config"))
    };
    let _ = tx.send(Msg::HubProfilesUpdated { profiles, toast });
}

async fn run_sse_supervisor(client: FarmClient, tx: mpsc::UnboundedSender<Msg>) {
    let mut attempt: u32 = 0;
    let mut last_event_id: Option<String> = None;

    loop {
        if tx.is_closed() {
            return;
        }
        match client.events_stream(last_event_id.as_deref()).await {
            Ok(mut stream) => {
                attempt = 0;
                if tx.send(Msg::SseStatus(SseStatus::Live)).is_err() {
                    return;
                }
                loop {
                    let next = tokio::time::timeout(SSE_IDLE_TIMEOUT, stream.next()).await;
                    match next {
                        Ok(Some(Ok(SseMessage::Event { id, event }))) => {
                            if id.is_some() {
                                last_event_id = id;
                            }
                            if tx.send(Msg::SseEvent(event)).is_err() {
                                return;
                            }
                        }
                        Ok(Some(Ok(SseMessage::Lagged { skipped }))) => {
                            if tx.send(Msg::SseLagged(skipped)).is_err() {
                                return;
                            }
                        }
                        Ok(Some(Err(_)) | None) | Err(_) => break,
                    }
                }
            }
            Err(err) if err.status == 404 || err.status == 405 => {
                // Older hub without `/v1/events`: switch permanently to polling mode.
                let _ = tx.send(Msg::SseStatus(SseStatus::PollingOnly));
                return;
            }
            Err(_) => {}
        }

        attempt = attempt.saturating_add(1);
        if tx.send(Msg::SseStatus(SseStatus::Reconnecting { attempt })).is_err() {
            return;
        }
        let idx = usize::try_from(attempt.saturating_sub(1))
            .unwrap_or(SSE_BACKOFF_SECS.len() - 1)
            .min(SSE_BACKOFF_SECS.len() - 1);
        let delay = SSE_BACKOFF_SECS.get(idx).copied().unwrap_or(30);
        tokio::time::sleep(Duration::from_secs(delay)).await;
    }
}

async fn capture_and_save_screenshot(
    client: &FarmClient,
    device_id: &str,
    lease_id: Option<&str>,
) -> Result<(PathBuf, usize), String> {
    let bytes = match lease_id {
        Some(lid) => match client.lease_screenshot(lid).await {
            Ok(b) => b,
            Err(_) => client.screenshot(device_id).await.map_err(|e| e.to_string())?,
        },
        None => client.screenshot(device_id).await.map_err(|e| e.to_string())?,
    };
    if bytes.is_empty() {
        return Err("hub returned empty screenshot".into());
    }
    let ext = if bytes.starts_with(&[0xff, 0xd8]) { "jpg" } else { "png" };
    let dir = std::env::temp_dir().join("farm-screenshots");
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|e| format!("create screenshot dir: {e}"))?;
    let safe_id: String = device_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let filename = format!("{safe_id}-{}.{ext}", crate::util::now());
    let path = dir.join(filename);
    let len = bytes.len();
    tokio::fs::write(&path, &bytes)
        .await
        .map_err(|e| format!("write screenshot: {e}"))?;
    Ok((path, len))
}

async fn run_adb_connect(target: &str) -> Result<String, String> {
    let out = tokio::process::Command::new("adb")
        .args(["connect", target])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .map_err(|e| format!("spawn adb: {e}"))?;
    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
    if out.status.success() && stdout.contains("connected to") {
        Ok(stdout)
    } else if !stderr.is_empty() {
        Err(stderr)
    } else if !stdout.is_empty() {
        Err(stdout)
    } else {
        Err(format!("adb connect {target} failed"))
    }
}

async fn open_external(target: &str) -> Result<String, String> {
    let cmd = if cfg!(target_os = "macos") { "open" } else { "xdg-open" };
    let status = tokio::process::Command::new(cmd)
        .arg(target)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map_err(|e| format!("spawn {cmd}: {e}"))?;
    if status.success() {
        Ok(format!("Opened {target}"))
    } else {
        Err(format!("{cmd} exited with status {status}"))
    }
}

//! Asynchronous side-effect worker & SSE supervisor for the Ratatui TUI.
//!
//! Spawns all HTTP requests, SSE subscriptions, and local subprocesses off the UI loop
//! and delivers results back via `mpsc::UnboundedSender<Msg>`.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use futures_util::StreamExt as _;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use crate::api::{FarmClient, SseMessage};
use crate::tui::state::{ApiResponse, Effect, LocalResponse, Msg, SseStatus};
use crate::tui::terminal::copy_to_clipboard;

const SSE_IDLE_TIMEOUT: Duration = Duration::from_secs(45);
const SSE_BACKOFF_SECS: [u64; 5] = [1, 2, 5, 15, 30];

/// Executes [`Effect`]s asynchronously against [`FarmClient`] and the local OS.
pub struct Worker {
    client: FarmClient,
    tx: mpsc::UnboundedSender<Msg>,
    lease_create_abort: Option<AbortHandle>,
    sse_abort: Option<AbortHandle>,
}

impl Worker {
    pub const fn new(client: FarmClient, tx: mpsc::UnboundedSender<Msg>) -> Self {
        Self {
            client,
            tx,
            lease_create_abort: None,
            sse_abort: None,
        }
    }

    /// Start the real-time SSE supervisor (`GET /v1/events`) with automatic backoff & polling fallback.
    pub fn start_sse(&mut self) {
        if let Some(prev) = self.sse_abort.take() {
            prev.abort();
        }
        let client = self.client.clone();
        let tx = self.tx.clone();
        let handle = tokio::spawn(async move {
            run_sse_supervisor(client, tx).await;
        });
        self.sse_abort = Some(handle.abort_handle());
    }

    /// Dispatch one side effect without blocking the caller.
    pub fn dispatch(&mut self, effect: Effect) {
        let client = self.client.clone();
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
            Effect::Quit => {}
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(h) = self.sse_abort.take() {
            h.abort();
        }
        if let Some(h) = self.lease_create_abort.take() {
            h.abort();
        }
    }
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

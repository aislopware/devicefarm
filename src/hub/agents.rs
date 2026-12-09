//! Agent side of the hub: the control WebSocket (inventory, lease events) and data streams.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::{Result, anyhow};
use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

use super::identity::Principal;
use super::{AgentConn, DevEntry, Hub};
use crate::proto::{AgentMsg, CatalogTemplate, DeviceInfo, DeviceState, HubEvent, HubMsg, Platform, StreamKind};
use crate::util::{sha256_hex, short_id};

struct PendingStreamGuard {
    hub: Arc<Hub>,
    stream_id: Option<String>,
}

impl Drop for PendingStreamGuard {
    fn drop(&mut self) {
        if let Some(id) = self.stream_id.take() {
            if let Ok(mut map) = self.hub.pending_streams.try_lock() {
                map.remove(&id);
            } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let hub = self.hub.clone();
                handle.spawn(async move {
                    hub.pending_streams.lock().await.remove(&id);
                });
            }
        }
    }
}

impl Hub {
    pub fn agent_for_token(&self, bearer: Option<&str>) -> Option<String> {
        let h = sha256_hex(bearer?);
        self.cfg
            .agents
            .iter()
            .find(|a| a.token_sha256 == h)
            .map(|a| a.id.clone())
    }

    pub async fn agent_session(self: Arc<Self>, agent_id: String, ws: WebSocket) {
        let (mut sink, mut stream) = ws.split();
        let (tx, mut rx) = mpsc::channel::<HubMsg>(64);
        let conn_id = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let writer = tokio::spawn(async move {
            let mut ping = tokio::time::interval(Duration::from_secs(20));
            loop {
                tokio::select! {
                    m = rx.recv() => {
                        let Some(m) = m else { break };
                        let Ok(txt) = serde_json::to_string(&m) else { continue };
                        if sink.send(Message::Text(txt.into())).await.is_err() { break; }
                    }
                    _ = ping.tick() => {
                        if sink.send(Message::Ping(axum::body::Bytes::default())).await.is_err() { break; }
                    }
                }
            }
        });

        let mut registered = false;
        while let Ok(Some(Ok(msg))) = tokio::time::timeout(Duration::from_secs(90), stream.next()).await {
            let text = match msg {
                Message::Text(t) => t.to_string(),
                Message::Close(_) => break,
                _ => continue,
            };
            let m: AgentMsg = match serde_json::from_str(&text) {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!(agent = %agent_id, "bad message: {e}");
                    continue;
                }
            };
            match m {
                AgentMsg::Hello {
                    hostname,
                    version,
                    agent_device_version,
                    capabilities,
                    catalog,
                    ..
                } => {
                    let (drained, drain_note) = match self.drained_agents.lock().await.get(&agent_id) {
                        Some(note) => (true, note.clone()),
                        None => (false, None),
                    };
                    self.agents.lock().await.insert(
                        agent_id.clone(),
                        AgentConn {
                            tx: tx.clone(),
                            hostname: hostname.clone(),
                            version: version.clone(),
                            agent_device_version,
                            capabilities,
                            catalog,
                            conn_id,
                            drained,
                            drain_note,
                            host_health: None,
                        },
                    );
                    registered = true;
                    self.audit_sys(
                        "agent.connect",
                        None,
                        None,
                        Some(format!("{agent_id} on {hostname}, farm {version}")),
                    )
                    .await;
                    self.emit(HubEvent::AgentChanged {
                        agent_id: agent_id.clone(),
                        online: true,
                    });
                    // Re-announce active leases so a restarted agent reopens their access.
                    self.replay_leases(&agent_id).await;
                }
                AgentMsg::Inventory { devices, catalog } if registered => {
                    if let Err(e) = self.apply_inventory(&agent_id, devices, catalog).await {
                        tracing::error!("inventory from {agent_id}: {e:#}");
                    }
                }
                AgentMsg::LeaseReady {
                    lease_id,
                    ok,
                    error,
                    agent_device_token,
                } => {
                    let waiter = self.pending_ready.lock().await.remove(&lease_id);
                    match waiter {
                        Some(w) => {
                            let _ = w.send(AgentMsg::LeaseReady {
                                lease_id,
                                ok,
                                error,
                                agent_device_token,
                            });
                        }
                        // A replayed lease (agent restarted): its agent-device proxy has a new token.
                        None if ok && agent_device_token.is_some() => {
                            let _ = sqlx::query(
                                "UPDATE leases SET agent_device_token = ? WHERE id = ? AND ended_at IS NULL",
                            )
                            .bind(&agent_device_token)
                            .bind(&lease_id)
                            .execute(&self.db)
                            .await;
                        }
                        None if !ok => {
                            tracing::warn!(
                                agent = %agent_id,
                                %lease_id,
                                "replayed lease failed: {}",
                                error.unwrap_or_default()
                            );
                        }
                        None => {}
                    }
                }
                AgentMsg::Log { device_id, message } => {
                    tracing::info!(agent = %agent_id, device = ?device_id, "{message}");
                }
                AgentMsg::HostHealth { health } if registered => {
                    if let Some(conn) = self.agents.lock().await.get_mut(&agent_id) {
                        conn.host_health = Some(health);
                    }
                }
                // Inventory / HostHealth before Hello: ignore until the agent introduces itself.
                AgentMsg::Inventory { .. } | AgentMsg::HostHealth { .. } => {}
            }
        }
        writer.abort();
        let mut agents = self.agents.lock().await;
        if agents.get(&agent_id).map(|a| a.conn_id) == Some(conn_id) {
            agents.remove(&agent_id);
            drop(agents);
            // Audit first: whoever sees the devices offline can then find why in the audit log.
            let gone: Vec<String> = self
                .devices
                .read()
                .await
                .iter()
                .filter(|(_, d)| d.agent == agent_id && d.online)
                .map(|(id, _)| id.clone())
                .collect();
            self.audit_sys(
                "agent.disconnect",
                None,
                None,
                Some(format!("{agent_id}; {} device(s) offline", gone.len())),
            )
            .await;
            self.emit(HubEvent::AgentChanged {
                agent_id: agent_id.clone(),
                online: false,
            });
            for (id, d) in self.devices.write().await.iter_mut() {
                if gone.contains(id) {
                    d.online = false;
                }
            }
            for id in gone {
                self.emit(HubEvent::DeviceChanged { device_id: id });
            }
        }
    }

    async fn replay_leases(&self, agent_id: &str) {
        let ids: Vec<String> = self
            .devices
            .read()
            .await
            .iter()
            .filter(|(_, d)| d.agent == agent_id)
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            if let Some(l) = self.active_lease_for_device(&id).await {
                let options = serde_json::from_str(&l.options).unwrap_or_default();
                self.send_to_device_agent(
                    &id,
                    HubMsg::LeaseStart {
                        lease_id: l.id.clone(),
                        device_id: id.clone(),
                        holder: l.principal.clone(),
                        options,
                    },
                )
                .await;
            }
        }
    }

    async fn apply_inventory(
        self: &Arc<Self>,
        agent_id: &str,
        devices: Vec<DeviceInfo>,
        catalog: Vec<CatalogTemplate>,
    ) -> Result<()> {
        if !catalog.is_empty()
            && let Some(conn) = self.agents.lock().await.get_mut(agent_id)
        {
            conn.catalog = catalog;
        }
        let t = self.now();
        let mut seen = HashSet::new();
        let mut changes = Vec::new();
        let mut new_ports = Vec::new();
        for info in devices {
            seen.insert(info.id.clone());
            sqlx::query(
                "INSERT INTO devices (id, platform, kind, serial, model, name, os_version, agent_id, first_seen, last_seen)
                 VALUES (?,?,?,?,?,?,?,?,?,?)
                 ON CONFLICT(id) DO UPDATE SET model = excluded.model, name = excluded.name, os_version = excluded.os_version,
                     agent_id = excluded.agent_id, last_seen = excluded.last_seen",
            )
            .bind(&info.id)
            .bind(info.platform.as_str())
            .bind(info.kind.as_str())
            .bind(&info.serial)
            .bind(&info.model)
            .bind(&info.name)
            .bind(&info.os_version)
            .bind(agent_id)
            .bind(t)
            .bind(t)
            .execute(&self.db)
            .await?;
            let mut port: Option<i64> = sqlx::query_scalar("SELECT adb_port FROM devices WHERE id = ?")
                .bind(&info.id)
                .fetch_one(&self.db)
                .await?;
            if port.is_none() && info.platform == Platform::Android {
                let p: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(adb_port), ?) + 1 FROM devices")
                    .bind(i64::from(self.cfg.adb_port_base) - 1)
                    .fetch_one(&self.db)
                    .await?;
                sqlx::query("UPDATE devices SET adb_port = ? WHERE id = ?")
                    .bind(p)
                    .bind(&info.id)
                    .execute(&self.db)
                    .await?;
                port = Some(p);
                new_ports.push((info.id.clone(), p as u16));
            }
            let mut devs = self.devices.write().await;
            if let Some(d) = devs.get_mut(&info.id) {
                if !d.online || d.info.state != info.state {
                    changes.push((info.id.clone(), info.state, info.detail.clone()));
                }
                d.online = true;
                d.agent = agent_id.to_string();
                d.adb_port = port.map(|p| p as u16);
                d.info = info;
            } else {
                changes.push((info.id.clone(), info.state, info.detail.clone()));
                devs.insert(
                    info.id.clone(),
                    DevEntry {
                        info,
                        agent: agent_id.to_string(),
                        online: true,
                        disabled: false,
                        adb_port: port.map(|p| p as u16),
                    },
                );
            }
        }
        for (id, d) in self.devices.write().await.iter_mut() {
            if d.agent == agent_id && d.online && !seen.contains(id) {
                d.online = false;
                changes.push((id.clone(), DeviceState::Unavailable, Some("gone from agent".into())));
            }
        }
        for (id, p) in new_ports {
            self.ensure_adb_listener(id, p).await;
        }
        for (id, state, detail) in &changes {
            self.audit_sys(
                "device.state",
                Some(id),
                None,
                Some(format!("{state:?}{}", detail.as_deref().map_or_default(|d| format!(": {d}"))).to_lowercase()),
            )
            .await;
            self.emit(HubEvent::DeviceChanged { device_id: id.clone() });
        }
        if !changes.is_empty() {
            self.dispatch_waiters().await;
        }
        Ok(())
    }

    /// Ask the device's agent to dial back a data stream of `kind`.
    pub async fn open_stream(self: &Arc<Self>, device_id: &str, kind: StreamKind) -> Result<WebSocket> {
        let stream_id = short_id();
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.pending_streams.lock().await.insert(stream_id.clone(), tx);
        let mut guard = PendingStreamGuard {
            hub: self.clone(),
            stream_id: Some(stream_id.clone()),
        };
        let sent = self
            .send_to_device_agent(
                device_id,
                HubMsg::OpenStream {
                    stream_id: stream_id.clone(),
                    device_id: device_id.into(),
                    kind,
                },
            )
            .await;
        if !sent {
            self.pending_streams.lock().await.remove(&stream_id);
            guard.stream_id = None;
            return Err(anyhow!("the agent of {device_id} is offline"));
        }
        if let Ok(Ok(ws)) = tokio::time::timeout(Duration::from_secs(20), rx).await {
            guard.stream_id = None;
            Ok(ws)
        } else {
            self.pending_streams.lock().await.remove(&stream_id);
            guard.stream_id = None;
            Err(anyhow!("agent did not open the stream"))
        }
    }

    pub async fn accept_stream(&self, stream_id: &str, ws: WebSocket) {
        if let Some(tx) = self.pending_streams.lock().await.remove(stream_id) {
            let _ = tx.send(ws);
        }
    }

    async fn agent_known(&self, id: &str) -> bool {
        if self.cfg.agents.iter().any(|a| a.id == id) {
            return true;
        }
        if self.agents.lock().await.contains_key(id) {
            return true;
        }
        if self.drained_agents.lock().await.contains_key(id) {
            return true;
        }
        self.devices.read().await.values().any(|d| d.agent == id)
    }

    /// Place an agent into drain mode so new leases skip its devices while existing leases continue.
    ///
    /// Returns `false` if `id` is not a known agent.
    pub async fn drain_agent(self: &Arc<Self>, id: &str, note: Option<String>, actor: Option<&Principal>) -> bool {
        if !self.agent_known(id).await {
            return false;
        }
        let note = note.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        self.drained_agents.lock().await.insert(id.to_string(), note.clone());
        let online = {
            let mut agents = self.agents.lock().await;
            if let Some(conn) = agents.get_mut(id) {
                conn.drained = true;
                conn.drain_note.clone_from(&note);
                true
            } else {
                false
            }
        };
        let detail = match &note {
            Some(n) => Some(format!("{id}: {n}")),
            None => Some(id.to_string()),
        };
        match actor {
            Some(p) => self.audit(p, "agent.drain", None, None, detail).await,
            None => self.audit_sys("agent.drain", None, None, detail).await,
        }
        self.emit(HubEvent::AgentChanged {
            agent_id: id.to_string(),
            online,
        });
        true
    }

    /// Return a drained agent to active lease rotation and wake any queued waiters.
    ///
    /// Returns `false` if `id` is not a known agent.
    pub async fn undrain_agent(self: &Arc<Self>, id: &str, actor: Option<&Principal>) -> bool {
        if !self.agent_known(id).await {
            return false;
        }
        self.drained_agents.lock().await.remove(id);
        let online = {
            let mut agents = self.agents.lock().await;
            if let Some(conn) = agents.get_mut(id) {
                conn.drained = false;
                conn.drain_note = None;
                true
            } else {
                false
            }
        };
        let detail = Some(id.to_string());
        match actor {
            Some(p) => self.audit(p, "agent.undrain", None, None, detail).await,
            None => self.audit_sys("agent.undrain", None, None, detail).await,
        }
        self.emit(HubEvent::AgentChanged {
            agent_id: id.to_string(),
            online,
        });
        self.dispatch_waiters().await;
        true
    }
}

/// Copy bytes both ways between a stream WebSocket and a byte stream until either side ends.
pub async fn pump<S: AsyncRead + AsyncWrite + Send + 'static>(ws: WebSocket, io: S) {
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

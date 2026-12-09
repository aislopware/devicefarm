//! One TCP port per Android device for `adb connect`. Each connection is checked against the
//! device's active lease, then piped to the agent's adbd bridge for that phone.

use super::Hub;
use super::agents::pump;
use crate::proto::StreamKind;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};

/// Once a minute per (who, what): adb clients retry a dropped `adb connect` every second, and
/// agent-device clients make many requests per session.
pub fn first_denial(who: &str, device: &str) -> bool {
    static SEEN: OnceLock<Mutex<HashMap<(String, String), Instant>>> = OnceLock::new();
    let mut m = SEEN
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let now = Instant::now();
    m.retain(|_, t| now.duration_since(*t) < Duration::from_secs(60));
    let key = (who.to_string(), device.to_string());
    if m.contains_key(&key) {
        return false;
    }
    m.insert(key, now);
    true
}

impl Hub {
    pub async fn ensure_adb_listener(self: &Arc<Self>, device_id: String, port: u16) {
        let mut l = self.adb_listeners.lock().await;
        if l.contains_key(&port) {
            return;
        }
        let host = self
            .cfg
            .listen
            .rsplit_once(':')
            .map_or_else(|| "0.0.0.0".into(), |(h, _)| h.to_string());
        let listener = match TcpListener::bind((host.as_str(), port)).await {
            Ok(x) => x,
            Err(e) => {
                tracing::error!("adb port {port} for {device_id}: {e}");
                return;
            }
        };
        tracing::info!("adb port {port} -> {device_id}");
        let hub = self.clone();
        let h = tokio::spawn(async move {
            loop {
                let Ok((sock, peer)) = listener.accept().await else {
                    continue;
                };
                let hub = hub.clone();
                let device_id = device_id.clone();
                tokio::spawn(async move { hub.adb_conn(device_id, sock, peer).await });
            }
        });
        l.insert(port, h.abort_handle());
    }

    async fn adb_conn(self: Arc<Self>, device_id: String, sock: TcpStream, peer: std::net::SocketAddr) {
        if !self.reachable(peer.ip()) {
            return;
        }
        let _ = sock.set_nodelay(true);
        let lease = self.active_lease_for_device(&device_id).await;
        let who = self.principal(peer.ip(), None).await;
        let p = match super::adb_principal(who, lease.as_ref(), peer.ip()) {
            Ok(p) => p,
            Err(e) => {
                self.metrics.record_auth_denied("adb");
                if first_denial(&peer.ip().to_string(), &device_id) {
                    self.audit_sys("adb.denied", Some(&device_id), None, Some(format!("{peer}: {e}")))
                        .await;
                }
                return;
            }
        };
        let Some(lease) = lease else {
            self.metrics.record_auth_denied("adb");
            if first_denial(&p.name, &device_id) {
                self.audit(&p, "adb.denied", Some(&device_id), None, Some("no active lease".into()))
                    .await;
            }
            return;
        };
        if !self.may_use(&lease, &p) {
            self.metrics.record_auth_denied("adb");
            if first_denial(&p.name, &device_id) {
                self.audit(
                    &p,
                    "adb.denied",
                    Some(&device_id),
                    Some(&lease.id),
                    Some(format!("leased by {}", lease.principal)),
                )
                .await;
            }
            return;
        }
        let ws = match self.open_stream(&device_id, StreamKind::Adb).await {
            Ok(ws) => ws,
            Err(e) => {
                tracing::warn!("adb {device_id}: {e:#}");
                return;
            }
        };
        self.audit(&p, "adb.connect", Some(&device_id), Some(&lease.id), None)
            .await;
        let task = tokio::spawn(pump(ws, sock));
        self.lease_conns
            .lock()
            .await
            .entry(lease.id.clone())
            .or_default()
            .push(task.abort_handle());
        let _ = task.await;
    }
}

//! The hub: device registry, leases (sticky, queued, expiring), audit log, access endpoints.

pub mod adbports;
pub mod adpolicy;
pub mod agents;
pub mod alloc;
pub mod api;
pub mod identity;
pub mod metrics;
pub mod proxyproto;
pub mod releases;
pub mod stats;
pub mod streams;
pub mod vlogs;

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use axum::extract::ws::WebSocket;
use axum::http::HeaderMap;
use identity::Principal;
use serde::Deserialize;
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use tokio::sync::{Mutex, RwLock, broadcast, mpsc, oneshot, watch};

use crate::proto::{
    Access, AgentMsg, CatalogTemplate, DeviceCapabilities, DeviceInfo, DeviceKind, DeviceState, HubEvent, HubMsg,
    LeaseLimits, LeaseOptions, LeaseRequest, LeaseView, Platform,
};
use crate::util::{Clock, SystemClock, split_host};

/// Axum request extension indicating whether the request arrived via the `proxy_listen` listener
/// (e.g. `tailscale serve` TLS terminator with PROXY protocol v2).
#[derive(Clone, Copy, Debug, Default)]
pub struct ViaProxy(pub bool);

#[derive(Debug, Deserialize, Clone)]
pub struct HubConfig {
    #[serde(default = "d_listen")]
    pub listen: String,
    #[serde(default = "d_db")]
    pub db: String,
    #[serde(default = "d_adb_base")]
    pub adb_port_base: u16,
    #[serde(default = "d_ts_sock")]
    pub tailscale_socket: String,
    /// Optional canonical external URL (e.g. `https://farm.example.com`) used when building access URLs.
    #[serde(default)]
    pub public_url: Option<String>,
    #[serde(default)]
    pub admins: Vec<String>,
    #[serde(default)]
    pub allow_users: Vec<String>,
    #[serde(default)]
    pub allow_tags: Vec<String>,
    #[serde(default = "d_default_min")]
    pub default_minutes: u32,
    #[serde(default = "d_max_user")]
    pub max_minutes_user: u32,
    #[serde(default = "d_max_ci")]
    pub max_minutes_ci: u32,
    #[serde(default = "d_leases_user")]
    pub max_leases_user: u32,
    #[serde(default = "d_leases_ci")]
    pub max_leases_ci: u32,
    /// How long a sticky preference lasts (days since last use).
    #[serde(default = "d_sticky_days")]
    pub sticky_days: u32,
    /// How often to look for expired leases.
    #[serde(default = "d_expire_every")]
    pub expire_every_secs: u64,
    #[serde(default, rename = "agent")]
    pub agents: Vec<AgentCred>,
    #[serde(default, rename = "token")]
    pub tokens: Vec<TokenCred>,
    /// A loopback address for `tailscale serve` to forward HTTPS to, with PROXY protocol v2.
    pub proxy_listen: Option<String>,
    /// Optional address for a dedicated Prometheus `/metrics` (and `/healthz`) HTTP listener,
    /// e.g. `"127.0.0.1:9180"`. Bypasses the tailnet/auth gate; bind loopback or a private interface.
    #[serde(default)]
    pub metrics_listen: Option<String>,
    /// Serve only loopback and tailnet peers (API and adb ports); drop everyone else.
    #[serde(default)]
    pub tailnet_only: bool,
    /// Ship the audit trail to VictoriaLogs.
    pub victorialogs: Option<vlogs::VlogsConfig>,
    /// Hand out the CLI's latest release at `/install.sh` and `/dl/`.
    pub releases: Option<releases::ReleasesConfig>,
}

fn d_listen() -> String {
    "0.0.0.0:8780".into()
}
fn d_db() -> String {
    "/var/lib/farm/farm.db".into()
}
fn d_adb_base() -> u16 {
    15001
}
fn d_ts_sock() -> String {
    "/var/run/tailscale/tailscaled.sock".into()
}
fn d_default_min() -> u32 {
    60
}
fn d_max_user() -> u32 {
    480
}
fn d_max_ci() -> u32 {
    180
}
fn d_leases_user() -> u32 {
    2
}
fn d_leases_ci() -> u32 {
    10
}
fn d_expire_every() -> u64 {
    10
}
fn d_sticky_days() -> u32 {
    14
}

#[derive(Debug, Deserialize, Clone)]
pub struct AgentCred {
    pub id: String,
    pub token_sha256: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct TokenCred {
    pub name: String,
    pub sha256: String,
    #[serde(default)]
    pub admin: bool,
    /// Optional explicit role exposed on `/v1/identity` (e.g. `"agent"`, `"admin"`, `"ci"`).
    #[serde(default)]
    pub role: Option<String>,
    /// Optional per-token concurrent lease cap override.
    #[serde(default)]
    pub max_leases: Option<u32>,
    /// Optional per-token max lease duration override (minutes).
    #[serde(default)]
    pub max_minutes: Option<u32>,
}

#[derive(sqlx::FromRow)]
struct DeviceRow {
    id: String,
    platform: String,
    kind: String,
    serial: String,
    model: String,
    name: String,
    os_version: String,
    agent_id: String,
    adb_port: Option<i64>,
    disabled: bool,
}

/// Loopback or a Tailscale address (IPv4-mapped IPv6 counts as its IPv4).
pub fn tailnet_or_local(ip: IpAddr) -> bool {
    let ip = match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 @ IpAddr::V4(_) => v4,
    };
    ip.is_loopback() || identity::is_tailnet(&ip)
}

/// Who is on the other end of an adb port. adb carries no token, so a caller without a Tailscale
/// identity is let in only as the holder of a token lease, from the address that lease was made from.
pub fn adb_principal<E>(who: Result<Principal, E>, lease: Option<&LeaseRow>, peer: IpAddr) -> Result<Principal, E> {
    who.or_else(|e| match lease {
        Some(l)
            if l.principal_kind == identity::Kind::Token.as_str()
                && l.node_id.is_none()
                && l.bound_ip.as_deref() == Some(peer.to_string().as_str()) =>
        {
            Ok(Principal::anonymous_for(&l.principal, peer))
        }
        _ => Err(e),
    })
}

/// May `p` use the access endpoints (adb port, agent-device, screenshot, stream, renew, release) of `lease`?
pub fn may_use(lease: &LeaseRow, p: &Principal) -> bool {
    use identity::Kind;
    if let Some(handover_id) = &p.handover_lease_id {
        return handover_id == &lease.id && lease.ended_at.is_none();
    }
    if p.admin {
        return true;
    }
    match p.kind {
        // A person from any of their machines; a token holder from anywhere (the token is the
        // identity). The adb ports, which carry no token, admit only the address a token lease was
        // made from (Principal::anonymous_for).
        Kind::User | Kind::Token => p.name == lease.principal,
        // A tagged node (CI runner): that node only.
        Kind::Tagged => p.name == lease.principal && lease.node_id.is_some() && lease.node_id == p.node_id,
        Kind::Local => false,
    }
}

pub struct DevEntry {
    pub info: DeviceInfo,
    pub agent: String,
    pub online: bool,
    pub disabled: bool,
    pub adb_port: Option<u16>,
}

pub struct AgentConn {
    pub tx: mpsc::Sender<HubMsg>,
    pub hostname: String,
    pub version: String,
    pub agent_device_version: Option<String>,
    pub capabilities: DeviceCapabilities,
    pub catalog: Vec<CatalogTemplate>,
    pub conn_id: u64,
    pub drained: bool,
    pub drain_note: Option<String>,
    pub host_health: Option<crate::proto::HostHealth>,
}

pub struct Waiter {
    pub ticket: u64,
    pub id: String,
    pub queued_at: i64,
    pub wait_seconds: u32,
    pub principal: Principal,
    pub req: LeaseRequest,
    pub tx: oneshot::Sender<String>,
}

/// Scoped single-lease bearer credential minted by `POST /v1/leases/{id}/handover`.
#[derive(Clone, Debug)]
pub struct HandoverToken {
    pub lease_id: String,
    pub principal: String,
    pub expires_at: i64,
}

/// Remembered `Idempotency-Key` response mapping for `POST /v1/leases`.
#[derive(Clone, Debug)]
pub struct IdempotencyEntry {
    pub lease_id: String,
    pub expires_at: i64,
}

/// Lease row as the hub uses it.
#[derive(Clone, Debug, sqlx::FromRow)]
pub struct LeaseRow {
    pub id: String,
    pub device_id: String,
    pub principal: String,
    pub principal_kind: String,
    pub node_id: Option<String>,
    pub node_name: Option<String>,
    pub bound_ip: Option<String>,
    pub purpose: Option<String>,
    pub options: String,
    pub agent_device_token: Option<String>,
    pub sticky_hit: i64,
    pub created_at: i64,
    pub expires_at: i64,
    pub ended_at: Option<i64>,
    pub end_reason: Option<String>,
}

pub struct Hub {
    pub cfg: HubConfig,
    pub db: SqlitePool,
    pub clock: Arc<dyn Clock>,
    pub devices: RwLock<HashMap<String, DevEntry>>,
    pub agents: Mutex<HashMap<String, AgentConn>>,
    /// Agents placed in maintenance drain (`agent_id -> optional note`); survives reconnects.
    pub drained_agents: Mutex<HashMap<String, Option<String>>>,
    pub pending_streams: Mutex<HashMap<String, oneshot::Sender<WebSocket>>>,
    pub pending_ready: Mutex<HashMap<String, oneshot::Sender<AgentMsg>>>,
    pub waiters: Mutex<Vec<Waiter>>,
    pub alloc_lock: Mutex<()>,
    pub whois_cache: Mutex<HashMap<IpAddr, (i64, Option<identity::WhoIs>)>>,
    /// Open adb client connections per lease, closed when the lease ends.
    pub lease_conns: Mutex<HashMap<String, Vec<tokio::task::AbortHandle>>>,
    pub adb_listeners: Mutex<HashMap<u16, tokio::task::AbortHandle>>,
    pub next_ticket: AtomicU64,
    pub next_conn: AtomicU64,
    pub next_event_id: AtomicU64,
    /// Real-time hub event bus for SSE `/v1/events`.
    pub events: broadcast::Sender<(u64, HubEvent)>,
    /// Single-lease scoped handover bearer tokens (key = sha256(token)).
    pub handover_tokens: Mutex<HashMap<String, HandoverToken>>,
    /// Idempotency keys for `POST /v1/leases` (key = `"{principal}:{idempotency_key}"`).
    pub idempotency: Mutex<HashMap<String, IdempotencyEntry>>,
    /// Cancellation notifications for active video/MJPEG/input streams per lease.
    pub lease_stream_cancels: Mutex<HashMap<String, watch::Sender<Option<String>>>>,
    /// Unified `/v1/agent-device` session bindings (key = `"{principal}:{session}"` -> `lease_id`).
    pub unified_sessions: Mutex<HashMap<String, String>>,
    /// Woken on every audit entry (the VictoriaLogs shipper waits on it).
    pub audit_added: tokio::sync::Notify,
    /// Unix timestamp when this hub process started.
    pub started_at: i64,
    /// Process-lifetime metrics counters exposed on `/metrics`.
    pub metrics: Arc<metrics::HubMetrics>,
}

pub async fn run(config_path: &str) -> Result<()> {
    let cfg: HubConfig =
        toml::from_str(&std::fs::read_to_string(config_path).with_context(|| format!("read {config_path}"))?)?;
    let listener = tokio::net::TcpListener::bind(&cfg.listen)
        .await
        .with_context(|| format!("bind {}", cfg.listen))?;
    serve(cfg, listener).await
}

/// Run the hub on an already bound listener (tests bind port 0).
pub async fn serve(cfg: HubConfig, listener: tokio::net::TcpListener) -> Result<()> {
    crate::util::install_tls_provider();
    let hub = Hub::open(cfg.clone()).await?;
    hub.start_shipping();

    // Expire leases.
    let every = cfg.expire_every_secs.max(1);
    let h = hub.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(every)).await;
            if let Err(e) = h.expire_leases().await {
                tracing::error!("expire: {e:#}");
            }
        }
    });

    let base_app = api::router(hub.clone());
    if let Some(addr) = &cfg.proxy_listen {
        let l = tokio::net::TcpListener::bind(addr).await?;
        // A PROXY header can claim any address: only local processes, already trusted, may send one.
        anyhow::ensure!(
            l.local_addr()?.ip().is_loopback(),
            "proxy_listen must be a loopback address"
        );
        let l = proxyproto::ProxyListener::new(l)?;
        tracing::info!("hub listening on {addr} (PROXY protocol)");
        let proxy_app = base_app.clone().layer(axum::Extension(ViaProxy(true)));
        let svc = proxy_app.into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move {
            if let Err(e) = axum::serve(axum::serve::ListenerExt::tap_io(l, |_| {}), svc).await {
                tracing::error!("proxy listener: {e}");
            }
        });
    }
    if let Some(addr) = &cfg.metrics_listen {
        let l = tokio::net::TcpListener::bind(addr)
            .await
            .with_context(|| format!("bind metrics_listen {addr}"))?;
        tracing::info!("metrics listening on {addr}");
        let app = metrics::router(hub.clone());
        tokio::spawn(async move {
            if let Err(e) = axum::serve(l, app).await {
                tracing::error!("metrics listener: {e}");
            }
        });
    }
    tracing::info!("hub listening on {}", cfg.listen);
    let direct_app = base_app.layer(axum::Extension(ViaProxy(false)));
    axum::serve(listener, direct_app.into_make_service_with_connect_info::<SocketAddr>()).await?;
    Ok(())
}

impl Hub {
    /// Open the database and load the known devices (all offline until their agent reports).
    pub async fn open(cfg: HubConfig) -> Result<Arc<Self>> {
        Self::open_with_clock(cfg, Arc::new(SystemClock)).await
    }

    /// Open the hub with an injectable [`Clock`] (used for deterministic time tests).
    pub async fn open_with_clock(cfg: HubConfig, clock: Arc<dyn Clock>) -> Result<Arc<Self>> {
        let db = if cfg.db == ":memory:" {
            static MEM_ID: AtomicU64 = AtomicU64::new(1);
            let id = MEM_ID.fetch_add(1, Ordering::Relaxed);
            let uri = format!("sqlite:file:farm_mem_{id}?mode=memory&cache=shared");
            let opts = uri.parse::<SqliteConnectOptions>()?.foreign_keys(true);
            SqlitePoolOptions::new()
                .min_connections(2)
                .max_connections(8)
                .idle_timeout(None)
                .max_lifetime(None)
                .connect_with(opts)
                .await?
        } else {
            if let Some(dir) = std::path::Path::new(&cfg.db).parent()
                && !dir.as_os_str().is_empty()
            {
                std::fs::create_dir_all(dir).ok();
            }
            let opts = SqliteConnectOptions::new()
                .filename(&cfg.db)
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Wal)
                .foreign_keys(true);
            SqlitePoolOptions::new().max_connections(8).connect_with(opts).await?
        };
        sqlx::migrate!("./migrations").run(&db).await?;

        let (events, _) = broadcast::channel(256);
        let started_at = clock.now_unix();
        let hub = Arc::new(Self {
            cfg,
            db,
            clock,
            devices: RwLock::default(),
            agents: Mutex::default(),
            drained_agents: Mutex::default(),
            pending_streams: Mutex::default(),
            pending_ready: Mutex::default(),
            waiters: Mutex::default(),
            alloc_lock: Mutex::default(),
            whois_cache: Mutex::default(),
            lease_conns: Mutex::default(),
            adb_listeners: Mutex::default(),
            next_ticket: AtomicU64::new(1),
            next_conn: AtomicU64::new(1),
            next_event_id: AtomicU64::new(1),
            events,
            handover_tokens: Mutex::default(),
            idempotency: Mutex::default(),
            lease_stream_cancels: Mutex::default(),
            unified_sessions: Mutex::default(),
            audit_added: tokio::sync::Notify::new(),
            started_at,
            metrics: Arc::new(metrics::HubMetrics::default()),
        });
        hub.load_devices().await?;
        hub.audit_sys(
            "hub.start",
            None,
            None,
            Some(format!("farm {}", env!("CARGO_PKG_VERSION"))),
        )
        .await;

        Ok(hub)
    }

    pub fn now(&self) -> i64 {
        self.clock.now_unix()
    }

    pub fn emit(&self, ev: HubEvent) {
        let id = self.next_event_id.fetch_add(1, Ordering::Relaxed);
        let _ = self.events.send((id, ev));
    }

    /// Effective lease limits for `p`.
    pub fn limits_for(&self, p: &Principal) -> LeaseLimits {
        let max_leases = if p.is_handover() {
            0
        } else if let Some(m) = p.max_leases_override {
            m as usize
        } else if p.admin {
            u32::MAX as usize
        } else if p.is_ci() {
            self.cfg.max_leases_ci as usize
        } else {
            self.cfg.max_leases_user as usize
        };
        let max_minutes = if let Some(m) = p.max_minutes_override {
            m
        } else if p.admin {
            24 * 60
        } else if p.is_ci() {
            self.cfg.max_minutes_ci
        } else {
            self.cfg.max_minutes_user
        };
        let default_minutes = self.cfg.default_minutes.min(max_minutes.max(1));
        LeaseLimits {
            max_leases,
            default_minutes,
            max_minutes,
        }
    }

    /// Merge device capabilities with agent-level defaults for older agents.
    pub fn effective_capabilities(d: &DevEntry, agent_caps: Option<DeviceCapabilities>) -> DeviceCapabilities {
        let mut caps = d.info.capabilities;
        if caps.is_empty() {
            caps.adb = d.info.platform == Platform::Android;
            caps.screenshot = true;
        }
        if let Some(ac) = agent_caps {
            caps.agent_device |= ac.agent_device;
        }
        caps
    }

    /// Resolve the external HTTP/HTTPS base URL for building access and upload URLs.
    ///
    /// Precedence:
    /// 1. Configured `public_url` in `hub.toml`.
    /// 2. `X-Forwarded-Proto` + `X-Forwarded-Host` (when `via_proxy`) or `Host` header.
    /// 3. `https://` when `via_proxy` is true or host has no explicit port (except loopback),
    ///    `http://` otherwise. Default ports (`:80` on `http`, `:443` on `https`) are omitted.
    pub fn public_base_url(&self, headers: &HeaderMap, via_proxy: bool) -> Option<String> {
        if let Some(ref u) = self.cfg.public_url {
            let trimmed = u.trim().trim_end_matches('/');
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
        let raw_host = if via_proxy {
            headers.get("x-forwarded-host").or_else(|| headers.get("host"))
        } else {
            headers.get("host")
        }?
        .to_str()
        .ok()?
        .split(',')
        .next()?
        .trim();
        if raw_host.is_empty() {
            return None;
        }
        let (host, port) = split_host(raw_host);
        let fwd_proto = headers
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(',').next())
            .map(|s| s.trim().to_ascii_lowercase());
        let scheme = match fwd_proto.as_deref() {
            Some("https") => "https",
            Some("http") => "http",
            _ if via_proxy || port == Some("443") => "https",
            _ if port.is_none() && !is_loopback_host(host) => "https",
            _ => "http",
        };
        let authority = match (scheme, port) {
            ("https", Some("443") | None) | ("http", Some("80") | None) | (_, None) => host.to_string(),
            (_, Some(p)) => format!("{host}:{p}"),
        };
        Some(format!("{scheme}://{authority}"))
    }

    /// Subscribe to end-of-lease cancellation for a live stream (video, MJPEG, WS input).
    pub async fn stream_cancel_rx(&self, lease_id: &str) -> watch::Receiver<Option<String>> {
        let mut map = self.lease_stream_cancels.lock().await;
        map.entry(lease_id.to_string())
            .or_insert_with(|| watch::channel(None).0)
            .subscribe()
    }

    async fn load_devices(self: &Arc<Self>) -> Result<()> {
        let rows: Vec<DeviceRow> = sqlx::query_as(
            "SELECT id, platform, kind, serial, model, name, os_version, agent_id, adb_port, disabled FROM devices",
        )
        .fetch_all(&self.db)
        .await?;
        let mut devs = self.devices.write().await;
        for DeviceRow {
            id,
            platform,
            kind,
            serial,
            model,
            name,
            os_version: os,
            agent_id: agent,
            adb_port: port,
            disabled,
        } in rows
        {
            let platform = Platform::parse(&platform).unwrap_or(Platform::Android);
            let kind = if kind == "virtual" {
                DeviceKind::Virtual
            } else {
                DeviceKind::Real
            };
            let info = DeviceInfo {
                id: id.clone(),
                platform,
                kind,
                driver: None,
                serial,
                model,
                name,
                os_version: os,
                class: None,
                state: DeviceState::Unavailable,
                detail: Some("agent offline".into()),
                tags: Vec::new(),
                capabilities: DeviceCapabilities::default(),
                props: BTreeMap::default(),
            };
            devs.insert(
                id,
                DevEntry {
                    info,
                    agent,
                    online: false,
                    disabled,
                    adb_port: port.map(|p| p as u16),
                },
            );
        }
        drop(devs);
        // adb ports are always bound, so `adb connect` gets a clean refusal instead of a timeout.
        let ports: Vec<(String, u16)> = self
            .devices
            .read()
            .await
            .iter()
            .filter_map(|(id, d)| d.adb_port.map(|p| (id.clone(), p)))
            .collect();
        for (id, p) in ports {
            self.ensure_adb_listener(id, p).await;
        }
        Ok(())
    }

    // ---------- audit ----------

    pub async fn audit(
        &self,
        p: &Principal,
        action: &str,
        device: Option<&str>,
        lease: Option<&str>,
        detail: Option<String>,
    ) {
        let r = sqlx::query(
            "INSERT INTO audit (ts, principal, node, src_ip, action, device_id, lease_id, detail) VALUES (?,?,?,?,?,?,?,?)",
        )
        .bind(self.now())
        .bind(&p.name)
        .bind(&p.node_name)
        .bind(p.ip.to_string())
        .bind(action)
        .bind(device)
        .bind(lease)
        .bind(detail)
        .execute(&self.db)
        .await;
        match r {
            Ok(res) => {
                self.emit(HubEvent::AuditAdded {
                    id: res.last_insert_rowid(),
                    action: action.to_string(),
                });
            }
            Err(e) => tracing::error!("audit insert: {e}"),
        }
        self.audit_added.notify_one();
    }

    pub async fn audit_sys(&self, action: &str, device: Option<&str>, lease: Option<&str>, detail: Option<String>) {
        if let Ok(res) =
            sqlx::query("INSERT INTO audit (ts, principal, action, device_id, lease_id, detail) VALUES (?,?,?,?,?,?)")
                .bind(self.now())
                .bind("system")
                .bind(action)
                .bind(device)
                .bind(lease)
                .bind(detail)
                .execute(&self.db)
                .await
        {
            self.emit(HubEvent::AuditAdded {
                id: res.last_insert_rowid(),
                action: action.to_string(),
            });
        }
        self.audit_added.notify_one();
    }

    // ---------- leases ----------

    pub async fn active_lease_for_device(&self, device_id: &str) -> Option<LeaseRow> {
        sqlx::query_as::<_, LeaseRow>("SELECT * FROM leases WHERE device_id = ? AND ended_at IS NULL")
            .bind(device_id)
            .fetch_optional(&self.db)
            .await
            .ok()
            .flatten()
    }

    pub async fn lease(&self, id: &str) -> Option<LeaseRow> {
        sqlx::query_as::<_, LeaseRow>("SELECT * FROM leases WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.db)
            .await
            .ok()
            .flatten()
    }

    /// May this peer talk to the hub at all (`tailnet_only`)?
    pub fn reachable(&self, ip: IpAddr) -> bool {
        !self.cfg.tailnet_only || tailnet_or_local(ip)
    }

    pub fn may_use(&self, lease: &LeaseRow, p: &Principal) -> bool {
        let _ = self;
        may_use(lease, p)
    }

    pub async fn end_lease(
        self: &Arc<Self>,
        lease: &LeaseRow,
        reason: &str,
        actor: Option<&Principal>,
        stop: bool,
    ) -> Result<()> {
        let t = self.now();
        let res = sqlx::query("UPDATE leases SET ended_at = ?, end_reason = ? WHERE id = ? AND ended_at IS NULL")
            .bind(t)
            .bind(reason)
            .bind(&lease.id)
            .execute(&self.db)
            .await?;
        if res.rows_affected() == 0 {
            return Ok(()); // already ended
        }
        self.metrics.record_lease_ended(reason);
        sqlx::query(
            "INSERT INTO affinity (principal, device_id, last_used, uses, seconds) VALUES (?,?,?,1,?)
             ON CONFLICT(principal, device_id) DO UPDATE SET last_used = excluded.last_used,
                 uses = uses + 1, seconds = seconds + excluded.seconds",
        )
        .bind(&lease.principal)
        .bind(&lease.device_id)
        .bind(t)
        .bind((t - lease.created_at).max(0))
        .execute(&self.db)
        .await?;

        // Tear down open adb connections, live video/MJPEG/input streams, handover tokens and unified sessions.
        if let Some(conns) = self.lease_conns.lock().await.remove(&lease.id) {
            for c in conns {
                c.abort();
            }
        }
        if let Some(cancel_tx) = self.lease_stream_cancels.lock().await.remove(&lease.id) {
            let _ = cancel_tx.send(Some(reason.to_string()));
        }
        self.handover_tokens.lock().await.retain(|_, v| v.lease_id != lease.id);
        self.unified_sessions.lock().await.retain(|_, lid| lid != &lease.id);

        let detail = Some(format!("{reason}; held {}s", t - lease.created_at));
        match actor {
            Some(p) => {
                self.audit(p, "lease.release", Some(&lease.device_id), Some(&lease.id), detail)
                    .await;
            }
            None => {
                self.audit_sys(
                    &format!("lease.{reason}"),
                    Some(&lease.device_id),
                    Some(&lease.id),
                    detail,
                )
                .await;
            }
        }
        self.emit(HubEvent::LeaseChanged {
            lease_id: lease.id.clone(),
            device_id: lease.device_id.clone(),
            action: reason.to_string(),
        });
        self.send_to_device_agent(
            &lease.device_id,
            HubMsg::LeaseEnd {
                lease_id: lease.id.clone(),
                device_id: lease.device_id.clone(),
                reason: reason.into(),
                stop,
            },
        )
        .await;
        self.dispatch_waiters().await;
        Ok(())
    }

    pub async fn expire_leases(self: &Arc<Self>) -> Result<()> {
        let due: Vec<LeaseRow> = sqlx::query_as("SELECT * FROM leases WHERE ended_at IS NULL AND expires_at <= ?")
            .bind(self.now())
            .fetch_all(&self.db)
            .await?;
        for l in due {
            self.end_lease(&l, "expired", None, false).await?;
        }
        Ok(())
    }

    pub async fn send_to_device_agent(&self, device_id: &str, msg: HubMsg) -> bool {
        let Some(agent) = self.devices.read().await.get(device_id).map(|d| d.agent.clone()) else {
            return false;
        };
        let tx = self.agents.lock().await.get(&agent).map(|a| a.tx.clone());
        match tx {
            Some(tx) => tx.send(msg).await.is_ok(),
            None => false,
        }
    }

    pub async fn lease_view(&self, l: &LeaseRow, base_url: Option<&str>) -> LeaseView {
        let opts: LeaseOptions = serde_json::from_str(&l.options).unwrap_or_default();
        let (platform, device_name, adb_port, serial, agent_id, caps) = {
            let devs = self.devices.read().await;
            let d = devs.get(&l.device_id);
            let platform = d.map_or(Platform::Android, |d| d.info.platform);
            let device_name = d.map_or_default(|d| d.info.name.clone());
            let adb_port = d.and_then(|d| d.adb_port);
            let serial = d.map(|d| d.info.serial.clone());
            let agent_id = d.map(|d| d.agent.clone());
            let caps = d.map(|d| (d.info.capabilities, d.info.platform));
            (platform, device_name, adb_port, serial, agent_id, caps)
        };
        let agent_caps = if let Some(ref aid) = agent_id {
            self.agents.lock().await.get(aid).map(|a| a.capabilities)
        } else {
            None
        };
        let effective_caps = match caps {
            Some((mut c, pl)) => {
                if c.is_empty() {
                    c.adb = pl == Platform::Android;
                    c.screenshot = true;
                }
                if let Some(ac) = agent_caps {
                    c.agent_device |= ac.agent_device;
                }
                c
            }
            None => DeviceCapabilities::default(),
        };

        let access = if l.ended_at.is_none() {
            base_url.map(|base| {
                let base = base.trim_end_matches('/');
                let host = extract_host_from_base(base);
                let ws_base = base
                    .strip_prefix("https://")
                    .map(|rest| format!("wss://{rest}"))
                    .or_else(|| base.strip_prefix("http://").map(|rest| format!("ws://{rest}")))
                    .unwrap_or_else(|| format!("ws://{host}"));
                Access {
                    adb: adb_port
                        .filter(|_| platform == Platform::Android)
                        .map(|p| format!("{host}:{p}")),
                    agent_device_url: opts
                        .agent_device
                        .then(|| format!("{base}/v1/leases/{}/agent-device", l.id)),
                    agent_device_token: if opts.agent_device {
                        l.agent_device_token.clone()
                    } else {
                        None
                    },
                    device_selector: serial.as_ref().map(|ser| match platform {
                        Platform::Android => adb_port.map_or_else(|| ser.clone(), |p| format!("{host}:{p}")),
                        Platform::Ios => ser.clone(),
                    }),
                    stream_url: effective_caps
                        .stream
                        .then(|| format!("{base}/v1/leases/{}/stream", l.id)),
                    mjpeg_url: effective_caps
                        .mjpeg
                        .then(|| format!("{base}/v1/leases/{}/stream.mjpeg", l.id)),
                    input_ws_url: (effective_caps.stream || effective_caps.mjpeg)
                        .then(|| format!("{ws_base}/v1/leases/{}/input", l.id)),
                    screenshot_url: Some(format!("{base}/v1/leases/{}/screenshot", l.id)),
                }
            })
        } else {
            None
        };
        LeaseView {
            id: l.id.clone(),
            device_id: l.device_id.clone(),
            platform,
            device_name,
            principal: l.principal.clone(),
            purpose: l.purpose.clone(),
            run_id: opts.run_id,
            label: opts.label,
            created_at: l.created_at,
            expires_at: l.expires_at,
            ended_at: l.ended_at,
            end_reason: l.end_reason.clone(),
            sticky_hit: l.sticky_hit != 0,
            access,
        }
    }
}

fn is_loopback_host(host: &str) -> bool {
    matches!(
        host.to_ascii_lowercase().as_str(),
        "127.0.0.1" | "localhost" | "[::1]" | "::1"
    )
}

fn extract_host_from_base(base: &str) -> &str {
    let rest = base
        .strip_prefix("https://")
        .or_else(|| base.strip_prefix("http://"))
        .unwrap_or(base);
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, _) = split_host(authority);
    host
}

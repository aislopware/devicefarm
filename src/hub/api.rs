//! HTTP API, SSE event stream, unified `agent-device` front, and agent WebSocket endpoints.

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{ConnectInfo, Extension, Path, Query, State};
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::broadcast::error::RecvError;

use super::alloc::AllocError;
use super::identity::{AuthError, Principal};
use super::streams::{
    MAX_RPC_BYTES, bridge_input_ws, capture_device_screenshot, forward_to_lease_proxy, image_response,
    screenshot_via_agent_device, serve_avcc_stream, serve_mjpeg_stream,
};
use super::{HandoverToken, Hub, IdempotencyEntry, LeaseRow, ViaProxy};
use crate::proto::{
    AgentMsg, AgentStatus, ApiErrorBody, AuditEntry, CatalogPlatform, CatalogTemplate, CatalogView, DeviceKind,
    DeviceState, DeviceView, HandoverResponse, HubEvent, HubMsg, IdentityView, LeaseMode, LeaseOptions, LeaseRequest,
    LeaseView, Platform, QueueView, ReleaseRunResponse, StatusView, VlogsStatus, WhoAmI,
};
use crate::util::{sha256_hex, token};

type S = State<Arc<Hub>>;

/// Structured API error returned as `{"error": "...", "code": "...", "hint"?: "..."}`.
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub msg: String,
    pub hint: Option<String>,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ApiErrorBody {
                error: self.msg,
                code: Some(self.code.to_string()),
                hint: self.hint,
            }),
        )
            .into_response()
    }
}

pub fn err(status: StatusCode, code: &'static str, msg: impl Into<String>) -> ApiError {
    ApiError {
        status,
        code,
        msg: msg.into(),
        hint: None,
    }
}

pub fn err_hint(status: StatusCode, code: &'static str, msg: impl Into<String>, hint: impl Into<String>) -> ApiError {
    ApiError {
        status,
        code,
        msg: msg.into(),
        hint: Some(hint.into()),
    }
}

type R<T> = Result<T, ApiError>;

/// Drop-guard that cleans up an allocated lease if the HTTP request is cancelled mid-prepare.
struct PrepareGuard {
    hub: Arc<Hub>,
    lease: Option<LeaseRow>,
}

impl PrepareGuard {
    fn new(hub: Arc<Hub>, lease: LeaseRow) -> Self {
        Self {
            hub,
            lease: Some(lease),
        }
    }

    fn disarm(&mut self) {
        self.lease = None;
    }
}

impl Drop for PrepareGuard {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            let hub = self.hub.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    hub.pending_ready.lock().await.remove(&lease.id);
                    let _ = hub.end_lease(&lease, "prepare-cancelled", None, false).await;
                });
            }
        }
    }
}

/// `tailnet_only`: answer nobody outside loopback and the tailnet, before any other handling.
async fn tailnet_gate(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    req: Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    if hub.reachable(peer.ip()) {
        next.run(req).await
    } else {
        err(
            StatusCode::FORBIDDEN,
            "TAILNET_ONLY",
            "hub accepts connections from loopback and tailnet peers only",
        )
        .into_response()
    }
}

pub fn router(hub: Arc<Hub>) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/install.sh", get(install_script))
        .route("/dl/{file}", get(download))
        .route("/v1/whoami", get(whoami))
        .route("/v1/identity", get(identity))
        .route("/v1/status", get(status))
        .route("/v1/catalog", get(catalog))
        .route("/v1/queue", get(queue))
        .route("/v1/events", get(events))
        .route("/v1/devices", get(devices))
        .route("/v1/devices/{id}/screenshot", get(device_screenshot))
        .route("/v1/devices/{id}/disable", post(disable))
        .route("/v1/devices/{id}/enable", post(enable))
        .route("/v1/agents/{id}/drain", post(drain_agent))
        .route("/v1/agents/{id}/undrain", post(undrain_agent))
        .route("/v1/leases", get(leases).post(create_lease).delete(release_run))
        .route("/v1/leases/{id}", get(get_lease).delete(release))
        .route("/v1/leases/{id}/renew", post(renew))
        .route("/v1/leases/{id}/handover", post(handover))
        .route("/v1/leases/{id}/screenshot", get(lease_screenshot))
        .route("/v1/leases/{id}/stream", get(lease_stream))
        .route("/v1/leases/{id}/stream.mjpeg", get(lease_mjpeg))
        .route("/v1/leases/{id}/input", get(lease_input))
        .route("/v1/leases/{id}/agent-device", any(agent_device_root))
        .route("/v1/leases/{id}/agent-device/{*rest}", any(agent_device))
        .route("/v1/agent-device", any(unified_agent_device_root))
        .route("/v1/agent-device/{*rest}", any(unified_agent_device))
        .route("/v1/audit", get(audit))
        .route("/v1/stats/usage", get(usage))
        .route("/agent/connect", get(agent_connect))
        .route("/agent/stream/{id}", get(agent_stream))
        .fallback(not_found)
        .layer(axum::middleware::from_fn_with_state(hub.clone(), tailnet_gate))
        .with_state(hub)
}

async fn not_found() -> ApiError {
    err(StatusCode::NOT_FOUND, "NOT_FOUND", "endpoint not found")
}

/// The CLI's install script. Anyone the gate lets in may install the CLI; using it needs access.
async fn install_script(State(hub): S, via_proxy: Option<Extension<ViaProxy>>, h: HeaderMap) -> Response {
    let vp = via_proxy.is_some_and(|e| e.0.0);
    let base = hub.public_base_url(&h, vp);
    super::releases::script(base.as_deref(), host_of(&h).as_deref())
}

async fn download(State(hub): S, Path(file): Path<String>) -> Response {
    super::releases::download(hub.cfg.releases.as_ref(), &file).await
}

fn bearer(h: &HeaderMap) -> Option<&str> {
    let raw = h.get(header::AUTHORIZATION)?.to_str().ok()?.trim();
    raw.strip_prefix("Bearer ")
        .or_else(|| raw.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn ad_token(h: &HeaderMap) -> Option<&str> {
    bearer(h).or_else(|| {
        h.get("x-agent-device-token")?
            .to_str()
            .ok()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    })
}

fn host_of(h: &HeaderMap) -> Option<String> {
    h.get(header::HOST)?.to_str().ok().map(str::to_string)
}

fn base_url_of(hub: &Hub, h: &HeaderMap, via_proxy: Option<Extension<ViaProxy>>) -> Option<String> {
    let vp = via_proxy.is_some_and(|e| e.0.0);
    hub.public_base_url(h, vp)
}

fn map_auth_err(e: AuthError) -> ApiError {
    match e {
        AuthError::Unauthorized(m) => err(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", m),
        AuthError::Forbidden(m) => err(StatusCode::FORBIDDEN, "FORBIDDEN", m),
    }
}

async fn who(hub: &Arc<Hub>, peer: SocketAddr, h: &HeaderMap) -> R<Principal> {
    hub.principal(peer.ip(), bearer(h)).await.map_err(map_auth_err)
}

fn reject_handover(p: &Principal) -> R<()> {
    if p.is_handover() {
        return Err(err(
            StatusCode::FORBIDDEN,
            "HANDOVER_RESTRICTED",
            "handover token is scoped to a single lease",
        ));
    }
    Ok(())
}

/// Authorize a lease-scoped endpoint (`screenshot`, `stream`, `stream.mjpeg`, `input`).
/// Accepts the lease's `agent_device_token` OR a valid hub/handover principal permitted to use `lease`.
async fn authorize_lease_access(
    hub: &Arc<Hub>,
    peer: SocketAddr,
    h: &HeaderMap,
    query_token: Option<&str>,
    id: &str,
) -> R<LeaseRow> {
    let lease = hub
        .lease(id)
        .await
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "LEASE_NOT_FOUND", "no such lease"))?;
    if lease.ended_at.is_some() {
        return Err(err(StatusCode::GONE, "LEASE_ENDED", "lease has ended"));
    }
    let tok = ad_token(h).or_else(|| query_token.map(str::trim).filter(|s| !s.is_empty()));
    if let (Some(sent), Some(want)) = (tok, lease.agent_device_token.as_deref())
        && sha256_hex(sent) == sha256_hex(want)
    {
        return Ok(lease);
    }
    let p = hub.principal(peer.ip(), tok).await.map_err(map_auth_err)?;
    if !hub.may_use(&lease, &p) {
        return Err(err(
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            format!("lease {id} belongs to {}", lease.principal),
        ));
    }
    Ok(lease)
}

async fn status(State(hub): S, ConnectInfo(peer): ConnectInfo<SocketAddr>, h: HeaderMap) -> R<Json<StatusView>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    let drained_map = hub.drained_agents.lock().await.clone();
    let mut agents: Vec<AgentStatus> = hub
        .agents
        .lock()
        .await
        .iter()
        .map(|(id, a)| {
            let (drained, drain_note) = if a.drained {
                (true, a.drain_note.clone())
            } else if let Some(note) = drained_map.get(id) {
                (true, note.clone())
            } else {
                (false, None)
            };
            AgentStatus {
                id: id.clone(),
                hostname: a.hostname.clone(),
                version: Some(a.version.clone()),
                agent_device_version: a.agent_device_version.clone(),
                capabilities: a.capabilities,
                drained,
                drain_note,
            }
        })
        .collect();
    agents.sort_by(|a, b| a.id.cmp(&b.id));
    let victorialogs = match &hub.cfg.victorialogs {
        Some(v) => Some(VlogsStatus {
            backlog: hub.ship_backlog().await,
            explore: v.grafana.as_deref().map(|g| super::vlogs::explore_url(g, &v.app)),
        }),
        None => None,
    };
    Ok(Json(StatusView {
        version: env!("CARGO_PKG_VERSION").into(),
        agents,
        queue: hub.queue_len().await,
        victorialogs,
    }))
}

async fn whoami(State(hub): S, ConnectInfo(peer): ConnectInfo<SocketAddr>, h: HeaderMap) -> R<Json<WhoAmI>> {
    let p = who(&hub, peer, &h).await?;
    let limits = hub.limits_for(&p);
    Ok(Json(WhoAmI {
        principal: p.name,
        kind: p.kind.as_str().into(),
        display_name: p.display_name,
        node: p.node_name,
        ip: p.ip.to_string(),
        admin: p.admin,
        limits,
    }))
}

async fn identity(State(hub): S, ConnectInfo(peer): ConnectInfo<SocketAddr>, h: HeaderMap) -> R<Json<IdentityView>> {
    let p = who(&hub, peer, &h).await?;
    let limits = hub.limits_for(&p);
    let role = p.role_str().to_string();
    Ok(Json(IdentityView {
        name: p.name.clone(),
        role,
        principal: p.name,
        display_name: p.display_name,
        admin: p.admin,
        limits,
    }))
}

async fn catalog(State(hub): S, ConnectInfo(peer): ConnectInfo<SocketAddr>, h: HeaderMap) -> R<Json<CatalogView>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;

    let mut templates_by_id: BTreeMap<String, CatalogTemplate> = BTreeMap::new();
    let mut platforms_map: BTreeMap<&'static str, CatalogPlatform> = BTreeMap::new();

    {
        let agents = hub.agents.lock().await;
        for (agent_id, conn) in agents.iter() {
            for tpl in &conn.catalog {
                let entry = templates_by_id
                    .entry(tpl.id.clone())
                    .or_insert_with(|| CatalogTemplate {
                        agents: Vec::new(),
                        ..tpl.clone()
                    });
                if !entry.agents.contains(agent_id) {
                    entry.agents.push(agent_id.clone());
                }
                add_to_catalog_platform(
                    &mut platforms_map,
                    tpl.platform,
                    &tpl.model,
                    &tpl.os_version,
                    tpl.class.as_deref(),
                    agent_id,
                );
            }
        }
    }

    // Also reflect online virtual devices in platforms_map so catalog is useful immediately.
    {
        let devs = hub.devices.read().await;
        for d in devs.values() {
            if d.online && !d.disabled && d.info.kind == DeviceKind::Virtual {
                add_to_catalog_platform(
                    &mut platforms_map,
                    d.info.platform,
                    &d.info.model,
                    &d.info.os_version,
                    d.info.class.as_deref(),
                    &d.agent,
                );
            }
        }
    }

    let mut templates: Vec<CatalogTemplate> = templates_by_id.into_values().collect();
    for t in &mut templates {
        t.agents.sort();
    }
    let mut platforms: Vec<CatalogPlatform> = platforms_map.into_values().collect();
    for pl in &mut platforms {
        for v in pl.model_runtimes.values_mut() {
            v.sort();
            v.dedup();
        }
        for v in pl.model_workers.values_mut() {
            v.sort();
            v.dedup();
        }
    }
    Ok(Json(CatalogView { platforms, templates }))
}

fn add_to_catalog_platform(
    map: &mut BTreeMap<&'static str, CatalogPlatform>,
    platform: Platform,
    model: &str,
    os_version: &str,
    class: Option<&str>,
    agent_id: &str,
) {
    let entry = map.entry(platform.as_str()).or_insert_with(|| CatalogPlatform {
        platform,
        model_runtimes: BTreeMap::new(),
        model_classes: BTreeMap::new(),
        model_workers: BTreeMap::new(),
        virtual_devices: true,
    });
    let runtimes = entry.model_runtimes.entry(model.to_string()).or_default();
    if !os_version.is_empty() && !runtimes.iter().any(|r| r == os_version) {
        runtimes.push(os_version.to_string());
    }
    if let Some(c) = class {
        entry
            .model_classes
            .entry(model.to_string())
            .or_insert_with(|| c.to_string());
    }
    let workers = entry.model_workers.entry(model.to_string()).or_default();
    if !workers.iter().any(|w| w == agent_id) {
        workers.push(agent_id.to_string());
    }
}

async fn queue(State(hub): S, ConnectInfo(peer): ConnectInfo<SocketAddr>, h: HeaderMap) -> R<Json<QueueView>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    Ok(Json(hub.queue_view().await))
}

fn event_name(ev: &HubEvent) -> &'static str {
    match ev {
        HubEvent::DeviceChanged { .. } => "device_changed",
        HubEvent::LeaseChanged { .. } => "lease_changed",
        HubEvent::AgentChanged { .. } => "agent_changed",
        HubEvent::QueueChanged { .. } => "queue_changed",
        HubEvent::AuditAdded { .. } => "audit_added",
    }
}

async fn events(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
) -> R<Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    let rx = hub.events.subscribe();
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        match rx.recv().await {
            Ok((id, ev)) => {
                let event = Event::default()
                    .id(id.to_string())
                    .event(event_name(&ev))
                    .json_data(&ev)
                    .unwrap_or_else(|_| Event::default().data("{}"));
                Some((Ok(event), rx))
            }
            Err(RecvError::Lagged(skipped)) => {
                let event = Event::default()
                    .event("lagged")
                    .data(json!({ "skipped": skipped }).to_string());
                Some((Ok(event), rx))
            }
            Err(RecvError::Closed) => None,
        }
    });
    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("keepalive")))
}

async fn devices(State(hub): S, ConnectInfo(peer): ConnectInfo<SocketAddr>, h: HeaderMap) -> R<Json<Vec<DeviceView>>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    let active: Vec<(String, String, String, i64, i64, Option<String>)> = sqlx::query_as(
        "SELECT device_id, id, principal, expires_at, created_at, purpose FROM leases WHERE ended_at IS NULL",
    )
    .fetch_all(&hub.db)
    .await
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "DB_ERROR", e.to_string()))?;

    let agent_meta: HashMap<String, (crate::proto::DeviceCapabilities, Option<String>)> = hub
        .agents
        .lock()
        .await
        .iter()
        .map(|(id, a)| (id.clone(), (a.capabilities, a.agent_device_version.clone())))
        .collect();

    let devs = hub.devices.read().await;
    let mut out: Vec<DeviceView> = devs
        .values()
        .map(|d| {
            let l = active.iter().find(|a| a.0 == d.info.id);
            let meta = agent_meta.get(&d.agent);
            let mut info = d.info.clone();
            info.capabilities = Hub::effective_capabilities(d, meta.map(|m| m.0));
            DeviceView {
                info,
                agent: d.agent.clone(),
                online: d.online,
                disabled: d.disabled,
                adb_port: d.adb_port,
                leased_by: l.map(|l| l.2.clone()),
                lease_id: l.map(|l| l.1.clone()),
                lease_expires_at: l.map(|l| l.3),
                lease_created_at: l.map(|l| l.4),
                lease_purpose: l.and_then(|l| l.5.clone()),
                agent_device_version: meta.and_then(|m| m.1.clone()),
            }
        })
        .collect();
    out.sort_by(|a, b| {
        (a.info.platform.as_str(), a.adb_port, &a.info.name).cmp(&(b.info.platform.as_str(), b.adb_port, &b.info.name))
    });
    Ok(Json(out))
}

#[derive(Deserialize)]
struct NoteBody {
    note: Option<String>,
}

async fn set_disabled(
    hub: Arc<Hub>,
    peer: SocketAddr,
    h: HeaderMap,
    id: String,
    disabled: bool,
    note: Option<String>,
) -> R<Json<Value>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    if !p.admin {
        return Err(err(StatusCode::FORBIDDEN, "ADMIN_ONLY", "admins only"));
    }
    let mut devs = hub.devices.write().await;
    let d = devs
        .get_mut(&id)
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "DEVICE_NOT_FOUND", "no such device"))?;
    d.disabled = disabled;
    drop(devs);
    sqlx::query("UPDATE devices SET disabled = ?, note = ? WHERE id = ?")
        .bind(i64::from(disabled))
        .bind(&note)
        .bind(&id)
        .execute(&hub.db)
        .await
        .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "DB_ERROR", e.to_string()))?;
    hub.audit(
        &p,
        if disabled { "device.disable" } else { "device.enable" },
        Some(&id),
        None,
        note,
    )
    .await;
    hub.emit(HubEvent::DeviceChanged { device_id: id });
    if !disabled {
        hub.dispatch_waiters().await;
    }
    Ok(Json(json!({ "ok": true })))
}

async fn disable(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
    body: Option<Json<NoteBody>>,
) -> R<Json<Value>> {
    set_disabled(hub, peer, h, id, true, body.and_then(|b| b.0.note)).await
}

async fn enable(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> R<Json<Value>> {
    set_disabled(hub, peer, h, id, false, None).await
}

async fn drain_agent(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
    body: Option<Json<NoteBody>>,
) -> R<StatusCode> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    if !p.admin {
        return Err(err(StatusCode::FORBIDDEN, "ADMIN_ONLY", "admins only"));
    }
    let note = body.and_then(|b| b.0.note);
    if !hub.drain_agent(&id, note, Some(&p)).await {
        return Err(err(StatusCode::NOT_FOUND, "AGENT_NOT_FOUND", "no such agent"));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn undrain_agent(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> R<StatusCode> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    if !p.admin {
        return Err(err(StatusCode::FORBIDDEN, "ADMIN_ONLY", "admins only"));
    }
    if !hub.undrain_agent(&id, Some(&p)).await {
        return Err(err(StatusCode::NOT_FOUND, "AGENT_NOT_FOUND", "no such agent"));
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct LeaseQuery {
    all: Option<bool>,
    limit: Option<i64>,
    /// With `all`: leases overlapping `[from, to)` (unix seconds).
    from: Option<i64>,
    to: Option<i64>,
    principal: Option<String>,
    device: Option<String>,
}

async fn leases(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    via_proxy: Option<Extension<ViaProxy>>,
    h: HeaderMap,
    Query(q): Query<LeaseQuery>,
) -> R<Json<Vec<LeaseView>>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    let limit = q.limit.unwrap_or(50).clamp(1, 5000);
    let rows: Vec<LeaseRow> = if q.all.unwrap_or(false) {
        sqlx::query_as(
            "SELECT * FROM leases
             WHERE (?1 IS NULL OR COALESCE(ended_at, ?5) > ?1) AND (?2 IS NULL OR created_at < ?2)
               AND (?3 IS NULL OR principal = ?3) AND (?4 IS NULL OR device_id = ?4)
             ORDER BY created_at DESC LIMIT ?6",
        )
        .bind(q.from)
        .bind(q.to)
        .bind(&q.principal)
        .bind(&q.device)
        .bind(hub.now())
        .bind(limit)
        .fetch_all(&hub.db)
        .await
    } else {
        sqlx::query_as(
            "SELECT * FROM leases WHERE principal = ? ORDER BY ended_at IS NOT NULL, created_at DESC LIMIT ?",
        )
        .bind(&p.name)
        .bind(limit)
        .fetch_all(&hub.db)
        .await
    }
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "DB_ERROR", e.to_string()))?;
    let base = base_url_of(&hub, &h, via_proxy);
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let mine = hub.may_use(&r, &p);
        out.push(hub.lease_view(&r, if mine { base.as_deref() } else { None }).await);
    }
    Ok(Json(out))
}

/// Allocate a lease and wait for its agent to prepare the device, with cancel-safe cleanup.
async fn create_and_prepare_lease(hub: &Arc<Hub>, p: &Principal, req: LeaseRequest) -> R<LeaseRow> {
    let lease = hub.allocate(p, req.clone()).await.map_err(|e| match e {
        AllocError::Invalid(m) => err(StatusCode::BAD_REQUEST, "INVALID_REQUEST", m),
        AllocError::Limit(m) => err_hint(
            StatusCode::TOO_MANY_REQUESTS,
            "LIMIT_REACHED",
            m,
            "release an existing lease with `farm release <id>` before creating another",
        ),
        AllocError::NoneFree(m) => err_hint(
            StatusCode::SERVICE_UNAVAILABLE,
            "NONE_FREE",
            m,
            "retry with `wait` or inspect active leases via `GET /v1/devices`",
        ),
        AllocError::Conflict { message, code } => err(StatusCode::CONFLICT, code, message),
        AllocError::Internal(m) => err(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", m),
    })?;
    let mut guard = PrepareGuard::new(hub.clone(), lease.clone());
    hub.audit(
        p,
        "lease.create",
        Some(&lease.device_id),
        Some(&lease.id),
        Some(
            json!({
                "request": req,
                "sticky_hit": lease.sticky_hit != 0,
                "minutes": (lease.expires_at - lease.created_at) / 60,
            })
            .to_string(),
        ),
    )
    .await;

    let (tx, rx) = tokio::sync::oneshot::channel();
    hub.pending_ready.lock().await.insert(lease.id.clone(), tx);
    let virtual_stopped = hub
        .devices
        .read()
        .await
        .get(&lease.device_id)
        .is_some_and(|d| d.info.state == DeviceState::Stopped);
    let options: LeaseOptions = serde_json::from_str(&lease.options).unwrap_or_default();
    let sent = hub
        .send_to_device_agent(
            &lease.device_id,
            HubMsg::LeaseStart {
                lease_id: lease.id.clone(),
                device_id: lease.device_id.clone(),
                holder: p.name.clone(),
                options,
            },
        )
        .await;
    let wait = if virtual_stopped { 480 } else { 120 };
    let outcome = if sent {
        match tokio::time::timeout(Duration::from_secs(wait), rx).await {
            Ok(Ok(AgentMsg::LeaseReady {
                ok: true,
                agent_device_token,
                ..
            })) => Ok(agent_device_token),
            Ok(Ok(AgentMsg::LeaseReady { error, .. })) => Err(error.unwrap_or_else(|| "agent failed".into())),
            _ => Err(format!("agent did not prepare the device within {wait}s")),
        }
    } else {
        Err("the device's agent is offline".into())
    };
    hub.pending_ready.lock().await.remove(&lease.id);
    guard.disarm();
    match outcome {
        Ok(tok) => {
            if tok.is_some() {
                let _ = sqlx::query("UPDATE leases SET agent_device_token = ? WHERE id = ?")
                    .bind(&tok)
                    .bind(&lease.id)
                    .execute(&hub.db)
                    .await;
            }
            hub.emit(HubEvent::LeaseChanged {
                lease_id: lease.id.clone(),
                device_id: lease.device_id.clone(),
                action: "created".into(),
            });
            Ok(hub.lease(&lease.id).await.unwrap_or(lease))
        }
        Err(e) => {
            let _ = hub.end_lease(&lease, "prepare-failed", None, false).await;
            Err(err(
                StatusCode::BAD_GATEWAY,
                "PREPARE_FAILED",
                format!("{}: {e}", lease.device_id),
            ))
        }
    }
}

async fn create_lease(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    via_proxy: Option<Extension<ViaProxy>>,
    h: HeaderMap,
    Json(req): Json<LeaseRequest>,
) -> R<Json<LeaseView>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    let base = base_url_of(&hub, &h, via_proxy);

    let idem_key = h
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .map(|k| format!("{}:{k}", p.name));

    if let Some(ref key) = idem_key {
        let existing_id = {
            let mut map = hub.idempotency.lock().await;
            let now_ts = hub.now();
            map.retain(|_, v| v.expires_at > now_ts);
            map.get(key).map(|e| e.lease_id.clone())
        };
        if let Some(lid) = existing_id
            && let Some(l) = hub.lease(&lid).await
        {
            return Ok(Json(hub.lease_view(&l, base.as_deref()).await));
        }
    }

    let lease = create_and_prepare_lease(&hub, &p, req).await?;
    if let Some(key) = idem_key {
        hub.idempotency.lock().await.insert(
            key,
            IdempotencyEntry {
                lease_id: lease.id.clone(),
                expires_at: hub.now() + 3600,
            },
        );
    }
    Ok(Json(hub.lease_view(&lease, base.as_deref()).await))
}

#[derive(Deserialize)]
struct ReleaseRunQuery {
    run: Option<String>,
    stop: Option<bool>,
}

async fn release_run(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Query(q): Query<ReleaseRunQuery>,
) -> R<Json<ReleaseRunResponse>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    let run_id = q
        .run
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            err(
                StatusCode::BAD_REQUEST,
                "INVALID_REQUEST",
                "query parameter `run` is required",
            )
        })?
        .to_string();

    let rows: Vec<LeaseRow> = if p.admin {
        sqlx::query_as("SELECT * FROM leases WHERE ended_at IS NULL AND json_extract(options, '$.run_id') = ?")
            .bind(&run_id)
            .fetch_all(&hub.db)
            .await
    } else {
        sqlx::query_as(
            "SELECT * FROM leases WHERE ended_at IS NULL AND principal = ? AND json_extract(options, '$.run_id') = ?",
        )
        .bind(&p.name)
        .bind(&run_id)
        .fetch_all(&hub.db)
        .await
    }
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "DB_ERROR", e.to_string()))?;

    let stop = q.stop.unwrap_or(false);
    let mut released_leases = Vec::with_capacity(rows.len());
    for l in rows {
        let reason = if p.name == l.principal { "released" } else { "revoked" };
        hub.end_lease(&l, reason, Some(&p), stop)
            .await
            .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "DB_ERROR", e.to_string()))?;
        released_leases.push(l.id);
    }
    let cancelled_waiters = hub.cancel_waiters_for_run(&p, &run_id).await;
    Ok(Json(ReleaseRunResponse {
        run_id,
        released_leases,
        cancelled_waiters,
    }))
}

async fn get_lease(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    via_proxy: Option<Extension<ViaProxy>>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> R<Json<LeaseView>> {
    let p = who(&hub, peer, &h).await?;
    let l = hub
        .lease(&id)
        .await
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "LEASE_NOT_FOUND", "no such lease"))?;
    if p.is_handover() && !hub.may_use(&l, &p) {
        return Err(err(
            StatusCode::FORBIDDEN,
            "HANDOVER_RESTRICTED",
            "handover token may only inspect its own lease",
        ));
    }
    let mine = hub.may_use(&l, &p);
    let base = if mine { base_url_of(&hub, &h, via_proxy) } else { None };
    Ok(Json(hub.lease_view(&l, base.as_deref()).await))
}

#[derive(Deserialize)]
struct ReleaseQuery {
    stop: Option<bool>,
}

async fn release(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<ReleaseQuery>,
) -> R<Json<Value>> {
    let p = who(&hub, peer, &h).await?;
    let l = hub
        .lease(&id)
        .await
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "LEASE_NOT_FOUND", "no such lease"))?;
    if !hub.may_use(&l, &p) {
        return Err(err(
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            format!("lease {id} belongs to {}", l.principal),
        ));
    }
    let reason = if p.name == l.principal { "released" } else { "revoked" };
    hub.end_lease(&l, reason, Some(&p), q.stop.unwrap_or(false))
        .await
        .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "DB_ERROR", e.to_string()))?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct RenewBody {
    minutes: Option<u32>,
}

async fn renew_lease_inner(hub: &Arc<Hub>, p: &Principal, l: &LeaseRow, minutes: Option<u32>) -> R<LeaseRow> {
    if l.ended_at.is_some() {
        return Err(err(StatusCode::GONE, "LEASE_ENDED", "lease has ended"));
    }
    if !hub.may_use(l, p) {
        return Err(err(
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            format!("lease {} belongs to {}", l.id, l.principal),
        ));
    }
    let mins = hub.clamp_minutes(p, minutes);
    let expires = hub.now() + i64::from(mins) * 60;
    sqlx::query("UPDATE leases SET expires_at = ? WHERE id = ?")
        .bind(expires)
        .bind(&l.id)
        .execute(&hub.db)
        .await
        .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "DB_ERROR", e.to_string()))?;
    hub.audit(
        p,
        "lease.renew",
        Some(&l.device_id),
        Some(&l.id),
        Some(format!("+{mins}m")),
    )
    .await;
    hub.emit(HubEvent::LeaseChanged {
        lease_id: l.id.clone(),
        device_id: l.device_id.clone(),
        action: "renewed".into(),
    });
    Ok(hub.lease(&l.id).await.unwrap_or_else(|| l.clone()))
}

async fn renew(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    via_proxy: Option<Extension<ViaProxy>>,
    h: HeaderMap,
    Path(id): Path<String>,
    body: Option<Json<RenewBody>>,
) -> R<Json<LeaseView>> {
    let p = who(&hub, peer, &h).await?;
    let l = hub
        .lease(&id)
        .await
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "LEASE_NOT_FOUND", "no such lease"))?;
    let updated = renew_lease_inner(&hub, &p, &l, body.and_then(|b| b.0.minutes)).await?;
    let base = base_url_of(&hub, &h, via_proxy);
    Ok(Json(hub.lease_view(&updated, base.as_deref()).await))
}

#[derive(Deserialize)]
struct HandoverBody {
    minutes: Option<u32>,
}

async fn handover(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    via_proxy: Option<Extension<ViaProxy>>,
    h: HeaderMap,
    Path(id): Path<String>,
    body: Option<Json<HandoverBody>>,
) -> R<Json<HandoverResponse>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    let l = hub
        .lease(&id)
        .await
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "LEASE_NOT_FOUND", "no such lease"))?;
    if l.ended_at.is_some() {
        return Err(err(StatusCode::GONE, "LEASE_ENDED", "lease has ended"));
    }
    if !hub.may_use(&l, &p) {
        return Err(err(
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            format!("lease {id} belongs to {}", l.principal),
        ));
    }
    let expires_at = match body.and_then(|b| b.0.minutes) {
        Some(m) => (hub.now() + i64::from(m.max(1)) * 60).min(l.expires_at),
        None => l.expires_at,
    };
    let raw_tok = token(32);
    let hash = sha256_hex(&raw_tok);
    hub.handover_tokens.lock().await.insert(
        hash,
        HandoverToken {
            lease_id: l.id.clone(),
            principal: l.principal.clone(),
            expires_at,
        },
    );
    hub.audit(
        &p,
        "lease.handover",
        Some(&l.device_id),
        Some(&l.id),
        Some(format!("expires_at={expires_at}")),
    )
    .await;
    let base = base_url_of(&hub, &h, via_proxy);
    let view = hub.lease_view(&l, base.as_deref()).await;
    let access = view.access.unwrap_or_default();
    Ok(Json(HandoverResponse {
        lease_id: l.id,
        token: raw_tok,
        expires_at,
        agent_device_url: access.agent_device_url,
        stream_url: access.stream_url,
        mjpeg_url: access.mjpeg_url,
        input_ws_url: access.input_ws_url,
    }))
}

async fn device_screenshot(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> R<Response> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    let l = hub.active_lease_for_device(&id).await;
    let allowed = p.admin || l.as_ref().is_some_and(|l| hub.may_use(l, &p));
    if !allowed {
        return Err(err(StatusCode::FORBIDDEN, "LEASE_REQUIRED", "lease the device first"));
    }
    match capture_device_screenshot(&hub, &id).await {
        Ok(img) => Ok(image_response(img)),
        Err(first_err) => {
            if let Some(lease) = l
                && lease.agent_device_token.is_some()
                && let Ok(img) = screenshot_via_agent_device(&hub, &lease).await
            {
                return Ok(image_response(img));
            }
            Err(first_err)
        }
    }
}

#[derive(Deserialize)]
struct LeaseAccessQuery {
    #[allow(dead_code)]
    format: Option<String>,
    token: Option<String>,
}

async fn lease_screenshot(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<LeaseAccessQuery>,
) -> R<Response> {
    let lease = authorize_lease_access(&hub, peer, &h, q.token.as_deref(), &id).await?;
    match capture_device_screenshot(&hub, &lease.device_id).await {
        Ok(img) => Ok(image_response(img)),
        Err(first_err) => {
            if lease.agent_device_token.is_some() {
                return screenshot_via_agent_device(&hub, &lease).await.map(image_response);
            }
            Err(first_err)
        }
    }
}

async fn lease_stream(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<LeaseAccessQuery>,
) -> R<Response> {
    let lease = authorize_lease_access(&hub, peer, &h, q.token.as_deref(), &id).await?;
    serve_avcc_stream(&hub, &lease).await
}

async fn lease_mjpeg(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<LeaseAccessQuery>,
) -> R<Response> {
    let lease = authorize_lease_access(&hub, peer, &h, q.token.as_deref(), &id).await?;
    serve_mjpeg_stream(&hub, &lease).await
}

async fn lease_input(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<LeaseAccessQuery>,
    ws: WebSocketUpgrade,
) -> R<Response> {
    let lease = authorize_lease_access(&hub, peer, &h, q.token.as_deref(), &id).await?;
    Ok(ws
        .max_message_size(4 << 20)
        .on_upgrade(move |socket| bridge_input_ws(hub, lease, socket)))
}

async fn agent_device_root(
    st: S,
    ci: ConnectInfo<SocketAddr>,
    vp: Option<Extension<ViaProxy>>,
    Path(id): Path<String>,
    req: Request<Body>,
) -> R<Response> {
    proxy_agent_device(st.0, ci.0, vp, id, String::new(), req).await
}

async fn agent_device(
    st: S,
    ci: ConnectInfo<SocketAddr>,
    vp: Option<Extension<ViaProxy>>,
    Path((id, rest)): Path<(String, String)>,
    req: Request<Body>,
) -> R<Response> {
    proxy_agent_device(st.0, ci.0, vp, id, rest, req).await
}

/// Forward an `agent-device` client's HTTP request to the lease's proxy on the device's host.
async fn proxy_agent_device(
    hub: Arc<Hub>,
    peer: SocketAddr,
    via_proxy: Option<Extension<ViaProxy>>,
    id: String,
    rest: String,
    req: Request<Body>,
) -> R<Response> {
    let l = hub
        .lease(&id)
        .await
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "LEASE_NOT_FOUND", "no such lease"))?;
    if l.ended_at.is_some() {
        return Err(err(StatusCode::GONE, "LEASE_ENDED", "lease has ended"));
    }
    let sent_raw = ad_token(req.headers());
    let sent_hash = sent_raw.map(sha256_hex);
    let want_hash = l.agent_device_token.as_deref().map(sha256_hex);
    let lease_token_ok = sent_hash.is_some() && sent_hash == want_hash;
    let handover_ok = if !lease_token_ok && let Some(ref h) = sent_hash {
        let now_ts = hub.now();
        hub.handover_tokens
            .lock()
            .await
            .get(h)
            .is_some_and(|ht| ht.lease_id == l.id && ht.expires_at > now_ts)
    } else {
        false
    };
    if !lease_token_ok && !handover_ok {
        if super::adbports::first_denial(&peer.ip().to_string(), &format!("ad:{id}")) {
            hub.audit_sys(
                "agent_device.denied",
                Some(&l.device_id),
                Some(&id),
                Some(format!("{peer}: bad or missing lease token")),
            )
            .await;
        }
        return Err(err(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "send the lease's agent-device or handover token as Bearer",
        ));
    }
    if super::adbports::first_denial(&peer.ip().to_string(), &format!("ad-ok:{id}")) {
        let p = hub.principal(peer.ip(), None).await.ok();
        let who_str = p
            .as_ref()
            .map_or_else(|| format!("{} by token", l.principal), |p| p.name.clone());
        hub.audit_sys(
            "agent_device.connect",
            Some(&l.device_id),
            Some(&id),
            Some(format!("{who_str} from {peer}")),
        )
        .await;
    }
    let public_base = base_url_of(&hub, req.headers(), via_proxy);
    let mount_prefix = format!("/v1/leases/{id}/agent-device");
    forward_to_lease_proxy(&hub, &l, &rest, req, public_base.as_deref(), &mount_prefix).await
}

// ---------- unified /v1/agent-device front ----------

async fn unified_agent_device_root(
    st: S,
    ci: ConnectInfo<SocketAddr>,
    vp: Option<Extension<ViaProxy>>,
    req: Request<Body>,
) -> R<Response> {
    unified_agent_device_inner(st.0, ci.0, vp, String::new(), req).await
}

async fn unified_agent_device(
    st: S,
    ci: ConnectInfo<SocketAddr>,
    vp: Option<Extension<ViaProxy>>,
    Path(rest): Path<String>,
    req: Request<Body>,
) -> R<Response> {
    unified_agent_device_inner(st.0, ci.0, vp, rest, req).await
}

async fn unified_agent_device_inner(
    hub: Arc<Hub>,
    peer: SocketAddr,
    via_proxy: Option<Extension<ViaProxy>>,
    rest: String,
    req: Request<Body>,
) -> R<Response> {
    let p = hub
        .principal(peer.ip(), ad_token(req.headers()))
        .await
        .map_err(map_auth_err)?;
    reject_handover(&p)?;
    let public_base = base_url_of(&hub, req.headers(), via_proxy);

    if req.method() == Method::GET && (rest.is_empty() || rest == "health") {
        return Ok(Json(json!({
            "ok": true,
            "service": "farm",
            "version": env!("CARGO_PKG_VERSION"),
            "rpcProtocolVersion": 3,
            "capabilities": ["checked-rpc"],
        }))
        .into_response());
    }

    if req.method() == Method::POST && matches!(rest.as_str(), "rpc" | "rpc/checked") {
        return handle_unified_rpc(&hub, &p, &rest, req, public_base.as_deref()).await;
    }

    // Non-RPC proxy paths (upload/preflight, upload/direct/{id}, artifacts/{id}).
    let lease = resolve_unified_http_lease(&hub, &p, req.uri(), req.headers()).await?;
    forward_to_lease_proxy(&hub, &lease, &rest, req, public_base.as_deref(), "/v1/agent-device").await
}

fn jsonrpc_ok(id: &Value, result: &Value) -> Response {
    Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    }))
    .into_response()
}

fn jsonrpc_err(id: &Value, code: i64, message: impl Into<String>) -> Response {
    Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into(),
        }
    }))
    .into_response()
}

async fn handle_unified_rpc(
    hub: &Arc<Hub>,
    p: &Principal,
    rest: &str,
    req: Request<Body>,
    public_base: Option<&str>,
) -> R<Response> {
    let (parts, body) = req.into_parts();
    let raw = axum::body::to_bytes(body, MAX_RPC_BYTES)
        .await
        .map_err(|e| err(StatusCode::PAYLOAD_TOO_LARGE, "BODY_TOO_LARGE", e.to_string()))?;
    let val: Value = serde_json::from_slice(&raw)
        .map_err(|e| err(StatusCode::BAD_REQUEST, "BAD_JSON", format!("bad JSON-RPC: {e}")))?;
    let rpc_id = val.get("id").cloned().unwrap_or(Value::Null);
    let method = val
        .get("method")
        .and_then(Value::as_str)
        .ok_or_else(|| err(StatusCode::BAD_REQUEST, "BAD_JSON", "missing JSON-RPC method"))?;
    let params = val.get("params").cloned().unwrap_or_else(|| json!({}));

    match method {
        "agent_device.lease.allocate" | "agent-device.lease.allocate" => {
            let lease_req = lease_request_from_rpc_params(&params);
            match create_and_prepare_lease(hub, p, lease_req).await {
                Ok(lease) => {
                    if let Some(session) = rpc_session(&params) {
                        hub.unified_sessions
                            .lock()
                            .await
                            .insert(format!("{}:{session}", p.name), lease.id.clone());
                    }
                    let view = hub.lease_view(&lease, public_base).await;
                    Ok(jsonrpc_ok(
                        &rpc_id,
                        &json!({
                            "leaseId": view.id,
                            "deviceId": view.device_id,
                            "platform": view.platform,
                            "deviceName": view.device_name,
                            "expiresAt": view.expires_at,
                            "access": view.access,
                        }),
                    ))
                }
                Err(api_err) => Ok(jsonrpc_err(&rpc_id, -32000, api_err.msg)),
            }
        }
        "agent_device.lease.heartbeat" | "agent-device.lease.heartbeat" => {
            let Some(lease) = resolve_unified_rpc_lease(hub, p, &params).await else {
                return Ok(jsonrpc_err(&rpc_id, -32001, "no matching active lease"));
            };
            let mins = params.get("minutes").and_then(Value::as_u64).map(|m| m as u32);
            match renew_lease_inner(hub, p, &lease, mins).await {
                Ok(updated) => Ok(jsonrpc_ok(
                    &rpc_id,
                    &json!({
                        "ok": true,
                        "leaseId": updated.id,
                        "expiresAt": updated.expires_at,
                    }),
                )),
                Err(api_err) => Ok(jsonrpc_err(&rpc_id, -32000, api_err.msg)),
            }
        }
        "agent_device.lease.release" | "agent-device.lease.release" => {
            let Some(lease) = resolve_unified_rpc_lease(hub, p, &params).await else {
                return Ok(jsonrpc_err(&rpc_id, -32001, "no matching active lease"));
            };
            if !hub.may_use(&lease, p) {
                return Ok(jsonrpc_err(&rpc_id, -32003, "lease belongs to another principal"));
            }
            let stop = params.get("stop").and_then(Value::as_bool).unwrap_or(false);
            let reason = if p.name == lease.principal {
                "released"
            } else {
                "revoked"
            };
            match hub.end_lease(&lease, reason, Some(p), stop).await {
                Ok(()) => Ok(jsonrpc_ok(&rpc_id, &json!({ "ok": true, "leaseId": lease.id }))),
                Err(e) => Ok(jsonrpc_err(&rpc_id, -32000, e.to_string())),
            }
        }
        "agent_device.command" | "agent-device.command" => {
            let cmd = params.get("command").and_then(Value::as_str).unwrap_or_default();
            let lease = match resolve_unified_rpc_lease(hub, p, &params).await {
                Some(l) => l,
                None if cmd == "open" => {
                    let lease_req = lease_request_from_command_flags(&params);
                    let l = create_and_prepare_lease(hub, p, lease_req).await?;
                    if let Some(session) = rpc_session(&params) {
                        hub.unified_sessions
                            .lock()
                            .await
                            .insert(format!("{}:{session}", p.name), l.id.clone());
                    }
                    l
                }
                None => {
                    return Ok(jsonrpc_err(
                        &rpc_id,
                        -32001,
                        "no active lease bound to this session; allocate a lease or call `open` first",
                    ));
                }
            };
            if !hub.may_use(&lease, p) {
                return Ok(jsonrpc_err(&rpc_id, -32003, "lease belongs to another principal"));
            }
            let forwarded_req = Request::from_parts(parts, Body::from(raw));
            let resp =
                forward_to_lease_proxy(hub, &lease, rest, forwarded_req, public_base, "/v1/agent-device").await?;
            if cmd == "close" {
                let _ = hub.end_lease(&lease, "released", Some(p), false).await;
            }
            Ok(resp)
        }
        other => Ok(jsonrpc_err(
            &rpc_id,
            -32601,
            format!("method {other} is not supported on /v1/agent-device"),
        )),
    }
}

fn rpc_session(params: &Value) -> Option<&str> {
    params
        .get("session")
        .or_else(|| params.get("flags").and_then(|f| f.get("session")))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn rpc_lease_id(params: &Value) -> Option<&str> {
    params
        .get("leaseId")
        .or_else(|| params.get("lease_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

async fn resolve_unified_rpc_lease(hub: &Hub, p: &Principal, params: &Value) -> Option<LeaseRow> {
    if let Some(lid) = rpc_lease_id(params) {
        return hub.lease(lid).await.filter(|l| l.ended_at.is_none());
    }
    if let Some(session) = rpc_session(params) {
        let key = format!("{}:{session}", p.name);
        let mapped = hub.unified_sessions.lock().await.get(&key).cloned();
        if let Some(lid) = mapped
            && let Some(l) = hub.lease(&lid).await.filter(|l| l.ended_at.is_none())
        {
            return Some(l);
        }
    }
    single_active_ad_lease(hub, p).await
}

async fn resolve_unified_http_lease(
    hub: &Hub,
    p: &Principal,
    uri: &axum::http::Uri,
    headers: &HeaderMap,
) -> R<LeaseRow> {
    let query_lid = uri.query().and_then(|q| {
        q.split('&').find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            matches!(k, "leaseId" | "lease_id").then_some(v)
        })
    });
    let header_lid = headers
        .get("x-farm-lease-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(lid) = query_lid.or(header_lid) {
        let l = hub
            .lease(lid)
            .await
            .ok_or_else(|| err(StatusCode::NOT_FOUND, "LEASE_NOT_FOUND", "no such lease"))?;
        if l.ended_at.is_some() {
            return Err(err(StatusCode::GONE, "LEASE_ENDED", "lease has ended"));
        }
        if !hub.may_use(&l, p) {
            return Err(err(
                StatusCode::FORBIDDEN,
                "FORBIDDEN",
                "lease belongs to another principal",
            ));
        }
        return Ok(l);
    }
    if let Some(session) = headers
        .get("x-agent-device-session")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let key = format!("{}:{session}", p.name);
        let mapped = hub.unified_sessions.lock().await.get(&key).cloned();
        if let Some(lid) = mapped
            && let Some(l) = hub.lease(&lid).await.filter(|l| l.ended_at.is_none())
        {
            return Ok(l);
        }
    }
    single_active_ad_lease(hub, p).await.ok_or_else(|| {
        err(
            StatusCode::BAD_REQUEST,
            "LEASE_AMBIGUOUS",
            "specify leaseId query param or x-farm-lease-id header",
        )
    })
}

async fn single_active_ad_lease(hub: &Hub, p: &Principal) -> Option<LeaseRow> {
    let rows: Vec<LeaseRow> = sqlx::query_as(
        "SELECT * FROM leases WHERE principal = ? AND ended_at IS NULL AND agent_device_token IS NOT NULL
         ORDER BY created_at DESC LIMIT 2",
    )
    .bind(&p.name)
    .fetch_all(&hub.db)
    .await
    .ok()?;
    if rows.len() == 1 { rows.into_iter().next() } else { None }
}

fn lease_request_from_rpc_params(params: &Value) -> LeaseRequest {
    let str_opt = |k1: &str, k2: &str| {
        params
            .get(k1)
            .or_else(|| params.get(k2))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let vec_str = |k: &str| {
        params
            .get(k)
            .and_then(Value::as_array)
            .map_or_default(|arr| arr.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
    };
    LeaseRequest {
        platform: str_opt("platform", "platform"),
        kind: str_opt("kind", "kind"),
        class: str_opt("class", "deviceClass"),
        model: str_opt("model", "model"),
        min_os: params
            .get("minOs")
            .or_else(|| params.get("min_os"))
            .and_then(Value::as_u64)
            .map(|v| v as u32),
        os: str_opt("os", "runtime"),
        device: str_opt("device", "deviceId").or_else(|| str_opt("udid", "serial")),
        minutes: params
            .get("minutes")
            .or_else(|| params.get("ttlMinutes"))
            .and_then(Value::as_u64)
            .map(|v| v as u32),
        sticky: params.get("sticky").and_then(Value::as_bool),
        wait: params
            .get("wait")
            .or_else(|| params.get("waitSeconds"))
            .and_then(Value::as_u64)
            .map(|v| v as u32),
        purpose: str_opt("purpose", "purpose"),
        agent_device: true,
        mode: str_opt("mode", "mode").and_then(|m| LeaseMode::parse(&m)),
        except: vec_str("except"),
        baseline: str_opt("baseline", "baseline"),
        image_tag: str_opt("imageTag", "image_tag"),
        requires: vec_str("requires"),
        ephemeral: params.get("ephemeral").and_then(Value::as_bool).unwrap_or(false),
        run_id: str_opt("runId", "run_id"),
        label: str_opt("label", "label"),
        lease_id: str_opt("leaseId", "lease_id"),
        requester: str_opt("requester", "requester"),
    }
}

fn lease_request_from_command_flags(params: &Value) -> LeaseRequest {
    let flags = params.get("flags").unwrap_or(&Value::Null);
    let fstr = |k: &str| flags.get(k).and_then(Value::as_str).map(str::to_string);
    LeaseRequest {
        platform: fstr("platform"),
        device: fstr("udid").or_else(|| fstr("serial")).or_else(|| fstr("device")),
        model: fstr("model"),
        os: fstr("os"),
        agent_device: true,
        purpose: rpc_session(params).map(|s| format!("agent-device:{s}")),
        ..LeaseRequest::default()
    }
}

// ---------- audit, agent WS, usage ----------

#[derive(Deserialize)]
struct AuditQuery {
    limit: Option<i64>,
    principal: Option<String>,
    device: Option<String>,
    lease: Option<String>,
    /// Prefix, e.g. `lease.` or `adb.denied`.
    action: Option<String>,
    /// Entries older than this id (paging backwards).
    before: Option<i64>,
    /// Time window, unix seconds.
    from: Option<i64>,
    to: Option<i64>,
    /// Substring of principal, device, lease, address or detail.
    q: Option<String>,
}

async fn audit(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Query(q): Query<AuditQuery>,
) -> R<Json<Vec<AuditEntry>>> {
    // Everyone on the farm (except scoped handover tokens) may read the whole trail.
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    let like = q.q.as_deref().filter(|x| !x.is_empty()).map(|x| {
        let esc = x.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_");
        format!("%{esc}%")
    });
    let rows: Vec<AuditEntry> = sqlx::query_as(
        "SELECT id, ts, principal, node, src_ip, action, device_id, lease_id, detail FROM audit
         WHERE (?1 IS NULL OR principal = ?1) AND (?2 IS NULL OR device_id = ?2) AND (?3 IS NULL OR lease_id = ?3)
           AND (?4 IS NULL OR action LIKE ?4 || '%')
           AND (?5 IS NULL OR id < ?5) AND (?6 IS NULL OR ts >= ?6) AND (?7 IS NULL OR ts < ?7)
           AND (?8 IS NULL OR principal LIKE ?8 ESCAPE '\\' OR device_id LIKE ?8 ESCAPE '\\'
                OR lease_id LIKE ?8 ESCAPE '\\' OR src_ip LIKE ?8 ESCAPE '\\' OR detail LIKE ?8 ESCAPE '\\')
         ORDER BY id DESC LIMIT ?9",
    )
    .bind(q.principal)
    .bind(q.device)
    .bind(q.lease)
    .bind(q.action)
    .bind(q.before)
    .bind(q.from)
    .bind(q.to)
    .bind(like)
    .bind(q.limit.unwrap_or(100).clamp(1, 5000))
    .fetch_all(&hub.db)
    .await
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "DB_ERROR", e.to_string()))?;
    Ok(Json(rows))
}

async fn agent_connect(State(hub): S, h: HeaderMap, ws: WebSocketUpgrade) -> R<Response> {
    let agent = hub
        .agent_for_token(bearer(&h))
        .ok_or_else(|| err(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "bad agent token"))?;
    Ok(ws
        .max_message_size(16 << 20)
        .on_upgrade(move |s| hub.agent_session(agent, s)))
}

async fn agent_stream(State(hub): S, h: HeaderMap, Path(id): Path<String>, ws: WebSocketUpgrade) -> R<Response> {
    hub.agent_for_token(bearer(&h))
        .ok_or_else(|| err(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "bad agent token"))?;
    Ok(ws
        .max_message_size(64 << 20)
        .on_upgrade(move |s| async move { hub.accept_stream(&id, s).await }))
}

#[derive(Deserialize)]
struct UsageQuery {
    from: Option<i64>,
    to: Option<i64>,
    bucket: Option<i64>,
}

/// Usage of the farm over a window (default: the last 7 days).
async fn usage(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Query(q): Query<UsageQuery>,
) -> R<Json<super::stats::Usage>> {
    let p = who(&hub, peer, &h).await?;
    reject_handover(&p)?;
    let t = hub.now();
    // The window is [from, to): by default it ends just after now, so this second's leases count.
    let to = q.to.unwrap_or(t + 1);
    let from = q.from.unwrap_or(t - 7 * 86400);
    if from >= to || to - from > 400 * 86400 {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "INVALID_RANGE",
            "need from < to, at most 400 days apart",
        ));
    }
    let bucket = super::stats::bucket_for(from, to, q.bucket);
    let spans: Vec<super::stats::Span> = sqlx::query_as(
        "SELECT device_id, principal, principal_kind, created_at, ended_at, sticky_hit, end_reason FROM leases
         WHERE created_at < ?2 AND COALESCE(ended_at, ?3) >= ?1",
    )
    .bind(from)
    .bind(to)
    .bind(t)
    .fetch_all(&hub.db)
    .await
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "DB_ERROR", e.to_string()))?;
    let platforms: HashMap<String, Platform> = hub
        .devices
        .read()
        .await
        .iter()
        .map(|(id, d)| (id.clone(), d.info.platform))
        .collect();
    Ok(Json(super::stats::usage(&spans, &platforms, from, to, bucket, t)))
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use tower::ServiceExt as _;

    use super::*;
    use crate::api::FarmClient;
    use crate::hub::{AgentConn, AgentCred, DevEntry, HubConfig, TokenCred};
    use crate::proto::{DeviceCapabilities, DeviceInfo};

    fn test_hub_config(admin_tok: &str, user_tok: &str, agent_tok: &str) -> HubConfig {
        HubConfig {
            listen: "127.0.0.1:0".into(),
            db: ":memory:".into(),
            adb_port_base: 26001,
            tailscale_socket: String::new(),
            public_url: Some("http://127.0.0.1:8780".into()),
            admins: Vec::new(),
            allow_users: Vec::new(),
            allow_tags: Vec::new(),
            default_minutes: 30,
            max_minutes_user: 120,
            max_minutes_ci: 120,
            max_leases_user: 4,
            max_leases_ci: 4,
            sticky_days: 14,
            expire_every_secs: 60,
            agents: vec![
                AgentCred {
                    id: "agent-a".into(),
                    token_sha256: sha256_hex(agent_tok),
                },
                AgentCred {
                    id: "agent-b".into(),
                    token_sha256: sha256_hex("agent-b-secret"),
                },
            ],
            tokens: vec![
                TokenCred {
                    name: "admin-user".into(),
                    sha256: sha256_hex(admin_tok),
                    admin: true,
                    role: Some("admin".into()),
                    max_leases: None,
                    max_minutes: None,
                },
                TokenCred {
                    name: "ci-user".into(),
                    sha256: sha256_hex(user_tok),
                    admin: false,
                    role: Some("ci".into()),
                    max_leases: None,
                    max_minutes: None,
                },
            ],
            proxy_listen: None,
            tailnet_only: true,
            victorialogs: None,
            releases: None,
        }
    }

    async fn register_fake_agent_and_device(
        hub: &Arc<Hub>,
        agent_id: &str,
        dev_id: &str,
    ) -> tokio::sync::mpsc::Receiver<HubMsg> {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let (drained, drain_note) = match hub.drained_agents.lock().await.get(agent_id) {
            Some(n) => (true, n.clone()),
            None => (false, None),
        };
        hub.agents.lock().await.insert(
            agent_id.into(),
            AgentConn {
                tx,
                hostname: format!("{agent_id}.example.com"),
                version: "0.1.0".into(),
                agent_device_version: None,
                capabilities: DeviceCapabilities {
                    adb: true,
                    screenshot: true,
                    ..DeviceCapabilities::default()
                },
                catalog: Vec::new(),
                conn_id: hub.next_conn.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                drained,
                drain_note,
            },
        );
        let now_ts = hub.now();
        sqlx::query(
            "INSERT INTO devices (id, platform, kind, serial, model, name, os_version, agent_id, first_seen, last_seen)
             VALUES (?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(id) DO UPDATE SET agent_id = excluded.agent_id, last_seen = excluded.last_seen",
        )
        .bind(dev_id)
        .bind("android")
        .bind("real")
        .bind(dev_id)
        .bind("Pixel 9")
        .bind(dev_id)
        .bind("15")
        .bind(agent_id)
        .bind(now_ts)
        .bind(now_ts)
        .execute(&hub.db)
        .await
        .unwrap();
        hub.devices.write().await.insert(
            dev_id.into(),
            DevEntry {
                info: DeviceInfo {
                    id: dev_id.into(),
                    platform: Platform::Android,
                    kind: DeviceKind::Real,
                    driver: None,
                    serial: dev_id.into(),
                    model: "Pixel 9".into(),
                    name: dev_id.into(),
                    os_version: "15".into(),
                    class: Some("phone".into()),
                    state: DeviceState::Ready,
                    detail: None,
                    tags: Vec::new(),
                    capabilities: DeviceCapabilities {
                        adb: true,
                        screenshot: true,
                        ..DeviceCapabilities::default()
                    },
                    props: BTreeMap::new(),
                },
                agent: agent_id.into(),
                online: true,
                disabled: false,
                adb_port: None,
            },
        );
        rx
    }

    fn loopback_req(method: Method, uri: &str, token_opt: Option<&str>, body: Option<String>) -> Request<Body> {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(tok) = token_opt {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
        }
        if body.is_some() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        let mut req = builder.body(body.map_or_else(Body::empty, Body::from)).unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 40000)));
        req
    }

    #[tokio::test]
    async fn drain_and_undrain_endpoints_authz_status_alloc_queue_and_client() {
        let admin_tok = "adm-tok";
        let user_tok = "usr-tok";
        let hub = Hub::open(test_hub_config(admin_tok, user_tok, "ag-tok")).await.unwrap();
        let _rx_a = register_fake_agent_and_device(&hub, "agent-a", "android-a1").await;
        let _rx_b = register_fake_agent_and_device(&hub, "agent-b", "android-b1").await;

        let app = router(hub.clone());

        // Non-admin -> 403 ADMIN_ONLY
        let resp = app
            .clone()
            .oneshot(loopback_req(
                Method::POST,
                "/v1/agents/agent-a/drain",
                Some(user_tok),
                Some(r#"{"note":"maint"}"#.into()),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        let bytes = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
        let body: ApiErrorBody = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body.code.as_deref(), Some("ADMIN_ONLY"));

        // Unknown agent -> 404 AGENT_NOT_FOUND (drain & undrain)
        let resp = app
            .clone()
            .oneshot(loopback_req(
                Method::POST,
                "/v1/agents/does-not-exist/drain",
                Some(admin_tok),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let resp = app
            .clone()
            .oneshot(loopback_req(
                Method::POST,
                "/v1/agents/does-not-exist/undrain",
                Some(admin_tok),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        // Non-admin undrain -> 403 ADMIN_ONLY
        let resp = app
            .clone()
            .oneshot(loopback_req(
                Method::POST,
                "/v1/agents/agent-a/undrain",
                Some(user_tok),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        // Active lease on agent-a before drain must survive draining!
        let admin_p = hub
            .principal(IpAddr::V4(Ipv4Addr::LOCALHOST), Some(admin_tok))
            .await
            .unwrap();
        let existing_lease = hub
            .allocate(
                &admin_p,
                LeaseRequest {
                    device: Some("android-a1".into()),
                    ..LeaseRequest::default()
                },
            )
            .await
            .ok()
            .unwrap();
        assert_eq!(existing_lease.device_id, "android-a1");

        // Handover token scoped to that real active lease -> 403 HANDOVER_RESTRICTED
        let handover_raw = "handover-secret-1";
        hub.handover_tokens.lock().await.insert(
            sha256_hex(handover_raw),
            HandoverToken {
                lease_id: existing_lease.id.clone(),
                principal: existing_lease.principal.clone(),
                expires_at: hub.now() + 600,
            },
        );
        let resp = app
            .clone()
            .oneshot(loopback_req(
                Method::POST,
                "/v1/agents/agent-a/drain",
                Some(handover_raw),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        let bytes = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
        let body: ApiErrorBody = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body.code.as_deref(), Some("HANDOVER_RESTRICTED"));

        // Admin drains agent-a with note -> 204 No Content
        let mut events_rx = hub.events.subscribe();
        let resp = app
            .clone()
            .oneshot(loopback_req(
                Method::POST,
                "/v1/agents/agent-a/drain",
                Some(admin_tok),
                Some(r#"{"note":"OS upgrade"}"#.into()),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);

        // Existing lease is still active (ended_at IS NULL)
        let still_live = hub.lease(&existing_lease.id).await.unwrap();
        assert!(still_live.ended_at.is_none());

        // Event emitted
        let mut saw_agent_changed = false;
        while let Ok((_, ev)) = events_rx.try_recv() {
            if matches!(ev, HubEvent::AgentChanged { ref agent_id, online: true } if agent_id == "agent-a") {
                saw_agent_changed = true;
            }
        }
        assert!(saw_agent_changed);

        // GET /v1/status shows drained = true & drain_note = "OS upgrade"
        let resp = app
            .clone()
            .oneshot(loopback_req(Method::GET, "/v1/status", Some(admin_tok), None))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
        let st: StatusView = serde_json::from_slice(&bytes).unwrap();
        let a_st = st.agents.iter().find(|a| a.id == "agent-a").unwrap();
        assert!(a_st.drained);
        assert_eq!(a_st.drain_note.as_deref(), Some("OS upgrade"));
        let b_st = st.agents.iter().find(|a| a.id == "agent-b").unwrap();
        assert!(!b_st.drained);
        assert_eq!(b_st.drain_note, None);

        // Release existing lease on android-a1; android-a1 is free, yet allocation MUST skip drained agent-a
        hub.end_lease(&still_live, "released", Some(&admin_p), false)
            .await
            .unwrap();
        let alloc_on_a = hub
            .allocate(
                &admin_p,
                LeaseRequest {
                    device: Some("android-a1".into()),
                    ..LeaseRequest::default()
                },
            )
            .await;
        assert!(matches!(alloc_on_a, Err(AllocError::NoneFree(_))));

        // Unconstrained allocation picks android-b1 on undrained agent-b
        let picked_b = hub.allocate(&admin_p, LeaseRequest::default()).await.ok().unwrap();
        assert_eq!(picked_b.device_id, "android-b1");

        // Simulate agent-a disconnect + reconnect: drained state survives in drained_agents
        hub.agents.lock().await.remove("agent-a");
        let _rx_a2 = register_fake_agent_and_device(&hub, "agent-a", "android-a1").await;
        assert!(hub.agents.lock().await.get("agent-a").unwrap().drained);
        assert_eq!(
            hub.agents.lock().await.get("agent-a").unwrap().drain_note.as_deref(),
            Some("OS upgrade")
        );

        // Queue a waiter targeting android-a1; queue_view must report "agent 'agent-a' is drained"
        let hub_wait = hub.clone();
        let admin_wait = admin_p.clone();
        let waiter_task = tokio::spawn(async move {
            hub_wait
                .allocate(
                    &admin_wait,
                    LeaseRequest {
                        device: Some("android-a1".into()),
                        wait: Some(10),
                        ..LeaseRequest::default()
                    },
                )
                .await
        });
        for _ in 0..50 {
            if hub.queue_len().await > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let qv = hub.queue_view().await;
        assert_eq!(qv.waiting.len(), 1);
        assert!(
            qv.waiting[0]
                .reasons
                .iter()
                .any(|r| r.contains("agent 'agent-a' is drained")),
            "expected drained reason in {:?}",
            qv.waiting[0].reasons
        );

        // Bind a real loopback listener and test FarmClient::drain_agent / undrain_agent end-to-end!
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_app = router(hub.clone()).layer(Extension(ViaProxy(false)));
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, server_app.into_make_service_with_connect_info::<SocketAddr>()).await;
        });

        let client = FarmClient::new(format!("http://{addr}"), Some(admin_tok.into())).unwrap();
        client.drain_agent("agent-b", Some("cable check")).await.unwrap();
        let st2 = client.status().await.unwrap();
        assert!(st2.agents.iter().find(|a| a.id == "agent-b").unwrap().drained);

        // Undrain agent-a via FarmClient -> wakes up queued waiter immediately!
        client.undrain_agent("agent-a").await.unwrap();
        let woke = tokio::time::timeout(Duration::from_secs(3), waiter_task)
            .await
            .unwrap()
            .unwrap()
            .ok()
            .unwrap();
        assert_eq!(woke.device_id, "android-a1");

        // Audit log contains agent.drain and agent.undrain
        let actions: Vec<(String,)> = sqlx::query_as("SELECT action FROM audit WHERE action LIKE 'agent.%'")
            .fetch_all(&hub.db)
            .await
            .unwrap();
        assert!(actions.iter().any(|(a,)| a == "agent.drain"));
        assert!(actions.iter().any(|(a,)| a == "agent.undrain"));

        server.abort();
    }
}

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
    MAX_RPC_BYTES, bridge_input_ws, capture_device_screenshot, capture_lease_logs, forward_to_lease_proxy,
    image_response, is_png, screenshot_via_agent_device, serve_avcc_stream, serve_mjpeg_stream,
    validate_rpc_protocol_header,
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
        .route("/v1/leases/{id}/logs", get(lease_logs))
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
        virtual_devices: None,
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
    let dev_meta = hub
        .devices
        .read()
        .await
        .get(&lease.device_id)
        .map(|d| (d.agent.clone(), d.info.platform, d.info.kind));
    match outcome {
        Ok(tok) => {
            if let Some((_, platform, kind)) = dev_meta {
                hub.metrics.record_lease_created(platform, kind);
            }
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
            if let Some((agent, platform, kind)) = dev_meta {
                hub.metrics.record_prepare_failure(&agent, platform, kind);
            }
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
    let want_png = q.format.as_deref().is_some_and(|f| f.eq_ignore_ascii_case("png"));
    match capture_device_screenshot(&hub, &lease.device_id).await {
        Ok(img) if !want_png || is_png(&img) => Ok(image_response(img)),
        Ok(_) => {
            if lease.agent_device_token.is_some()
                && let Ok(ad_img) = screenshot_via_agent_device(&hub, &lease).await
                && is_png(&ad_img)
            {
                return Ok(image_response(ad_img));
            }
            Err(err(
                StatusCode::BAD_GATEWAY,
                "SCREENSHOT_NOT_PNG",
                "device screenshot was not PNG; upgrade the device agent or omit format=png",
            ))
        }
        Err(first_err) => {
            if lease.agent_device_token.is_some() {
                let img = screenshot_via_agent_device(&hub, &lease).await?;
                if want_png && !is_png(&img) {
                    return Err(err(
                        StatusCode::BAD_GATEWAY,
                        "SCREENSHOT_NOT_PNG",
                        "agent-device screenshot was not PNG",
                    ));
                }
                return Ok(image_response(img));
            }
            Err(first_err)
        }
    }
}

#[derive(Deserialize)]
struct LeaseLogsQuery {
    lines: Option<u32>,
    filter: Option<String>,
    token: Option<String>,
}

async fn lease_logs(
    State(hub): S,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<LeaseLogsQuery>,
) -> R<Response> {
    let lease = authorize_lease_access(&hub, peer, &h, q.token.as_deref(), &id).await?;
    let lines = q.lines.unwrap_or(200).clamp(1, 10_000);
    let filter = q
        .filter
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let text = capture_lease_logs(&hub, &lease, lines, filter).await?;
    Ok((
        [
            (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        text,
    )
        .into_response())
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
    if req.method() == Method::GET && rest == "health" {
        if l.agent_device_token.is_none() {
            return Err(err(
                StatusCode::BAD_REQUEST,
                "AGENT_DEVICE_DISABLED",
                "lease was not created with agent_device enabled",
            ));
        }
        return Ok(Json(json!({
            "ok": true,
            "service": "agent-device-proxy",
            "rpcProtocolVersion": 3,
            "capabilities": ["checked-rpc"],
        }))
        .into_response());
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
        hub.metrics.record_auth_denied("agent_device");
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
    let public_base = base_url_of(&hub, req.headers(), via_proxy);
    let is_direct_transfer = rest.starts_with("upload/direct/") || rest.starts_with("artifacts/");
    if is_direct_transfer
        && let Some(tok) = ad_token(req.headers())
        && let Some(lease) =
            lease_for_agent_device_token(&hub, tok, unified_hinted_lease_id(req.uri(), req.headers())).await
    {
        return forward_to_lease_proxy(&hub, &lease, &rest, req, public_base.as_deref(), "/v1/agent-device").await;
    }

    let p = hub
        .principal(peer.ip(), ad_token(req.headers()))
        .await
        .map_err(map_auth_err)?;
    reject_handover(&p)?;

    if req.method() == Method::GET && (rest.is_empty() || rest == "health") {
        return Ok(Json(json!({
            "ok": true,
            "service": "agent-device-proxy",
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

fn unified_lease_object(view: &LeaseView) -> Value {
    json!({
        "leaseId": view.id,
        "deviceId": view.device_id,
        "deviceKey": view.device_id,
        "platform": view.platform,
        "deviceName": view.device_name,
        "expiresAt": view.expires_at,
    })
}

async fn handle_unified_rpc(
    hub: &Arc<Hub>,
    p: &Principal,
    rest: &str,
    req: Request<Body>,
    public_base: Option<&str>,
) -> R<Response> {
    let (parts, body) = req.into_parts();
    if rest == "rpc/checked" {
        validate_rpc_protocol_header(&parts.headers)?;
    }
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
                    let lease_obj = unified_lease_object(&view);
                    Ok(jsonrpc_ok(
                        &rpc_id,
                        &json!({
                            "ok": true,
                            "data": {
                                "lease": lease_obj,
                                "reused": false,
                            },
                            "leaseId": view.id,
                            "deviceId": view.device_id,
                            "deviceKey": view.device_id,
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
                Ok(updated) => {
                    let view = hub.lease_view(&updated, public_base).await;
                    let lease_obj = unified_lease_object(&view);
                    Ok(jsonrpc_ok(
                        &rpc_id,
                        &json!({
                            "ok": true,
                            "data": {
                                "lease": lease_obj,
                                "reused": true,
                            },
                            "leaseId": view.id,
                            "deviceId": view.device_id,
                            "deviceKey": view.device_id,
                            "platform": view.platform,
                            "expiresAt": view.expires_at,
                        }),
                    ))
                }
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
            let view = hub.lease_view(&lease, public_base).await;
            let lease_obj = unified_lease_object(&view);
            match hub.end_lease(&lease, reason, Some(p), stop).await {
                Ok(()) => Ok(jsonrpc_ok(
                    &rpc_id,
                    &json!({
                        "ok": true,
                        "data": {
                            "lease": lease_obj,
                            "reused": false,
                            "released": true,
                        },
                        "leaseId": lease.id,
                        "deviceId": lease.device_id,
                    }),
                )),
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

fn unified_hinted_lease_id<'a>(uri: &'a axum::http::Uri, headers: &'a HeaderMap) -> Option<&'a str> {
    let query_lid = uri.query().and_then(|q| {
        q.split('&').find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            let clean = v.trim();
            (matches!(k, "leaseId" | "lease_id") && !clean.is_empty()).then_some(clean)
        })
    });
    let header_lid = headers
        .get("x-agent-device-lease-id")
        .or_else(|| headers.get("x-farm-lease-id"))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    query_lid.or(header_lid)
}

async fn lease_for_agent_device_token(hub: &Hub, sent_token: &str, hinted_lease_id: Option<&str>) -> Option<LeaseRow> {
    let sent_hash = sha256_hex(sent_token);
    if let Some(lid) = hinted_lease_id {
        let l = hub.lease(lid).await?;
        if l.ended_at.is_none()
            && l.agent_device_token
                .as_deref()
                .is_some_and(|want| sha256_hex(want) == sent_hash)
        {
            return Some(l);
        }
        return None;
    }
    let rows: Vec<LeaseRow> =
        sqlx::query_as("SELECT * FROM leases WHERE ended_at IS NULL AND agent_device_token IS NOT NULL")
            .fetch_all(&hub.db)
            .await
            .ok()?;
    rows.into_iter().find(|l| {
        l.agent_device_token
            .as_deref()
            .is_some_and(|want| sha256_hex(want) == sent_hash)
    })
}

async fn resolve_unified_http_lease(
    hub: &Hub,
    p: &Principal,
    uri: &axum::http::Uri,
    headers: &HeaderMap,
) -> R<LeaseRow> {
    if let Some(lid) = unified_hinted_lease_id(uri, headers) {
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
            "specify leaseId query param or x-agent-device-lease-id / x-farm-lease-id header",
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
        exclude_devices: {
            let mut ex = vec_str("excludeDevices");
            if ex.is_empty() {
                ex = vec_str("exclude_devices");
            }
            ex
        },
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
            metrics_listen: None,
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
                host_health: None,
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

    #[tokio::test]
    async fn exclude_devices_catalog_pin_health_and_unified_lease_envelope() {
        let admin_tok = "adm-tok-2";
        let user_tok = "usr-tok-2";
        let hub = Hub::open(test_hub_config(admin_tok, user_tok, "ag-tok-2"))
            .await
            .unwrap();
        let mut rx_a = register_fake_agent_and_device(&hub, "agent-a", "android-a1").await;
        let mut rx_b = register_fake_agent_and_device(&hub, "agent-b", "android-b1").await;

        // Add an isolated iOS Simulator and a vphone (without UDID) on agent-a.
        let mut sim_props = BTreeMap::new();
        sim_props.insert("udid".into(), "11111111-1111-4111-8111-111111111111".into());
        sim_props.insert("simctl_device_set".into(), "/var/lib/farm/ios/devices".into());
        let sim_dev = DeviceInfo {
            id: "ios-sim-11111111-1111-4111-8111-111111111111".into(),
            platform: Platform::Ios,
            kind: DeviceKind::Virtual,
            driver: Some(crate::proto::DriverKind::IosSimulator),
            serial: "11111111-1111-4111-8111-111111111111".into(),
            model: "iPhone 16".into(),
            name: "iPhone 16".into(),
            os_version: "18.5".into(),
            class: Some("phone".into()),
            state: DeviceState::Ready,
            detail: None,
            tags: vec!["simulator".into()],
            capabilities: DeviceCapabilities {
                agent_device: true,
                screenshot: true,
                ..DeviceCapabilities::default()
            },
            props: sim_props,
        };
        let vphone_dev = DeviceInfo {
            id: "ios-vphone-vm-01".into(),
            platform: Platform::Ios,
            kind: DeviceKind::Virtual,
            driver: Some(crate::proto::DriverKind::Vphone),
            serial: "vm-01".into(),
            model: "vphone".into(),
            name: "vm-01".into(),
            os_version: "18.5".into(),
            class: Some("phone".into()),
            state: DeviceState::Ready,
            detail: None,
            tags: vec!["vphone".into()],
            capabilities: DeviceCapabilities {
                agent_device: true,
                screenshot: true,
                ..DeviceCapabilities::default()
            },
            props: BTreeMap::new(),
        };
        for dev in [&sim_dev, &vphone_dev] {
            let now_ts = hub.now();
            sqlx::query(
                "INSERT INTO devices (id, platform, kind, serial, model, name, os_version, agent_id, first_seen, last_seen)
                 VALUES (?,?,?,?,?,?,?,?,?,?)",
            )
            .bind(&dev.id)
            .bind(dev.platform.as_str())
            .bind(dev.kind.as_str())
            .bind(&dev.serial)
            .bind(&dev.model)
            .bind(&dev.name)
            .bind(&dev.os_version)
            .bind("agent-a")
            .bind(now_ts)
            .bind(now_ts)
            .execute(&hub.db)
            .await
            .unwrap();
            hub.devices.write().await.insert(
                dev.id.clone(),
                DevEntry {
                    info: dev.clone(),
                    agent: "agent-a".into(),
                    online: true,
                    disabled: false,
                    adb_port: None,
                },
            );
        }

        // Auto-answer LeaseStart from both fake agents.
        let h_a = hub.clone();
        let t_a = tokio::spawn(async move {
            while let Some(msg) = rx_a.recv().await {
                if let HubMsg::LeaseStart { lease_id, .. } = msg
                    && let Some(tx) = h_a.pending_ready.lock().await.remove(&lease_id)
                {
                    let _ = tx.send(AgentMsg::LeaseReady {
                        lease_id: lease_id.clone(),
                        ok: true,
                        error: None,
                        agent_device_token: Some(format!("ad-tok-{lease_id}")),
                    });
                }
            }
        });
        let h_b = hub.clone();
        let t_b = tokio::spawn(async move {
            while let Some(msg) = rx_b.recv().await {
                if let HubMsg::LeaseStart { lease_id, .. } = msg
                    && let Some(tx) = h_b.pending_ready.lock().await.remove(&lease_id)
                {
                    let _ = tx.send(AgentMsg::LeaseReady {
                        lease_id: lease_id.clone(),
                        ok: true,
                        error: None,
                        agent_device_token: Some(format!("ad-tok-{lease_id}")),
                    });
                }
            }
        });

        let app = router(hub.clone());

        // 1. GET /v1/catalog omits "virtualDevices" when true (Option::None).
        let cat_resp = app
            .clone()
            .oneshot(loopback_req(Method::GET, "/v1/catalog", Some(user_tok), None))
            .await
            .unwrap();
        assert_eq!(cat_resp.status(), StatusCode::OK);
        let cat_json: Value =
            serde_json::from_slice(&axum::body::to_bytes(cat_resp.into_body(), 16384).await.unwrap()).unwrap();
        let ios_cat = cat_json["platforms"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["platform"] == "ios")
            .unwrap();
        assert!(
            ios_cat.get("virtualDevices").is_none(),
            "virtualDevices must be omitted when true: {ios_cat}"
        );
        // Explicitly false still serializes as `"virtualDevices": false`.
        let physical_only = CatalogPlatform {
            platform: Platform::Ios,
            model_runtimes: BTreeMap::new(),
            model_classes: BTreeMap::new(),
            model_workers: BTreeMap::new(),
            virtual_devices: Some(false),
        };
        assert_eq!(serde_json::to_value(&physical_only).unwrap()["virtualDevices"], false);

        // 2. exclude_devices skips excluded device during allocation and reports reason in queue_view.
        let p_user = hub
            .principal(IpAddr::V4(Ipv4Addr::LOCALHOST), Some(user_tok))
            .await
            .unwrap();
        let l1 = hub
            .allocate(
                &p_user,
                LeaseRequest {
                    platform: Some("android".into()),
                    exclude_devices: vec!["android-a1".into()],
                    ..LeaseRequest::default()
                },
            )
            .await
            .ok()
            .unwrap();
        assert_eq!(l1.device_id, "android-b1");

        // Excluding both android devices while waiting records "excluded by request" in queue_view.
        let hub_q = hub.clone();
        let p_q = p_user.clone();
        let q_task = tokio::spawn(async move {
            hub_q
                .allocate(
                    &p_q,
                    LeaseRequest {
                        platform: Some("android".into()),
                        exclude_devices: vec!["android-a1".into(), "android-b1".into()],
                        wait: Some(5),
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
                .any(|r| r == "android-a1: excluded by request"),
            "expected excluded reason in {:?}",
            qv.waiting[0].reasons
        );
        q_task.abort();
        hub.end_lease(&l1, "released", Some(&p_user), false).await.unwrap();

        // 3. pin_for_lease sets iosSimulatorDeviceSet for isolated simulator and None udid for vphone.
        let sim_lease = hub
            .allocate(
                &p_user,
                LeaseRequest {
                    device: Some(sim_dev.id.clone()),
                    ..LeaseRequest::default()
                },
            )
            .await
            .ok()
            .unwrap();
        let sim_pin = super::super::streams::pin_for_lease(&hub, &sim_lease)
            .await
            .ok()
            .unwrap();
        assert_eq!(
            sim_pin.udid_or_serial.as_deref(),
            Some("11111111-1111-4111-8111-111111111111")
        );
        assert_eq!(
            sim_pin.ios_simulator_device_set.as_deref(),
            Some("/var/lib/farm/ios/devices")
        );
        let vp_lease = hub
            .allocate(
                &p_user,
                LeaseRequest {
                    device: Some(vphone_dev.id.clone()),
                    ..LeaseRequest::default()
                },
            )
            .await
            .ok()
            .unwrap();
        let vp_pin = super::super::streams::pin_for_lease(&hub, &vp_lease)
            .await
            .ok()
            .unwrap();
        assert_eq!(vp_pin.udid_or_serial, None);
        assert_eq!(vp_pin.name, "vm-01");
        assert_eq!(vp_pin.ios_simulator_device_set, None);

        // 4. Unauthenticated per-lease GET /v1/leases/{id}/agent-device/health:
        //    - 400 AGENT_DEVICE_DISABLED when the lease was created without agent_device
        //    - 200 OK while active with an agent_device_token
        //    - 410 GONE after the lease ends.
        let lh_disabled = app
            .clone()
            .oneshot(loopback_req(
                Method::GET,
                &format!("/v1/leases/{}/agent-device/health", vp_lease.id),
                None,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(lh_disabled.status(), StatusCode::BAD_REQUEST);
        let lh_dis_err: ApiErrorBody =
            serde_json::from_slice(&axum::body::to_bytes(lh_disabled.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(lh_dis_err.code.as_deref(), Some("AGENT_DEVICE_DISABLED"));

        sqlx::query("UPDATE leases SET agent_device_token = ? WHERE id = ?")
            .bind("ad-tok-sim-health")
            .bind(&sim_lease.id)
            .execute(&hub.db)
            .await
            .unwrap();

        let lh = app
            .clone()
            .oneshot(loopback_req(
                Method::GET,
                &format!("/v1/leases/{}/agent-device/health", sim_lease.id),
                None,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(lh.status(), StatusCode::OK);
        let lh_json: Value =
            serde_json::from_slice(&axum::body::to_bytes(lh.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(lh_json["ok"], true);
        assert_eq!(lh_json["service"], "agent-device-proxy");
        assert_eq!(lh_json["rpcProtocolVersion"], 3);

        hub.end_lease(&sim_lease, "released", Some(&p_user), false)
            .await
            .unwrap();
        hub.end_lease(&vp_lease, "released", Some(&p_user), false)
            .await
            .unwrap();

        let lh_gone = app
            .clone()
            .oneshot(loopback_req(
                Method::GET,
                &format!("/v1/leases/{}/agent-device/health", sim_lease.id),
                None,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(lh_gone.status(), StatusCode::GONE);

        // 5. Unified GET /v1/agent-device/health returns service="agent-device-proxy".
        let uh = app
            .clone()
            .oneshot(loopback_req(
                Method::GET,
                "/v1/agent-device/health",
                Some(user_tok),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(uh.status(), StatusCode::OK);
        let uh_json: Value =
            serde_json::from_slice(&axum::body::to_bytes(uh.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(uh_json["service"], "agent-device-proxy");

        // Enable agent_device capability on agent-a so unified lease.allocate (`agent_device: true`) selects it.
        hub.agents
            .lock()
            .await
            .get_mut("agent-a")
            .unwrap()
            .capabilities
            .agent_device = true;

        // 6. Unified lease.allocate / heartbeat / release return BOTH data.lease envelope AND flat fields.
        let alloc_resp = app
            .clone()
            .oneshot(loopback_req(
                Method::POST,
                "/v1/agent-device/rpc/checked",
                Some(user_tok),
                Some(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "agent_device.lease.allocate",
                        "params": { "platform": "android", "session": "s-env" }
                    })
                    .to_string(),
                ),
            ))
            .await
            .unwrap();
        assert_eq!(alloc_resp.status(), StatusCode::OK);
        let alloc_j: Value =
            serde_json::from_slice(&axum::body::to_bytes(alloc_resp.into_body(), 16384).await.unwrap()).unwrap();
        assert_eq!(alloc_j["result"]["ok"], true);
        assert_eq!(alloc_j["result"]["data"]["reused"], false);
        let lid = alloc_j["result"]["leaseId"].as_str().unwrap().to_string();
        assert_eq!(alloc_j["result"]["data"]["lease"]["leaseId"], lid);
        assert_eq!(
            alloc_j["result"]["data"]["lease"]["deviceId"],
            alloc_j["result"]["deviceId"]
        );
        assert_eq!(
            alloc_j["result"]["data"]["lease"]["deviceKey"],
            alloc_j["result"]["deviceId"]
        );
        assert_eq!(alloc_j["result"]["data"]["lease"]["platform"], "android");

        let hb_resp = app
            .clone()
            .oneshot(loopback_req(
                Method::POST,
                "/v1/agent-device/rpc",
                Some(user_tok),
                Some(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "agent_device.lease.heartbeat",
                        "params": { "session": "s-env", "minutes": 20 }
                    })
                    .to_string(),
                ),
            ))
            .await
            .unwrap();
        let hb_j: Value =
            serde_json::from_slice(&axum::body::to_bytes(hb_resp.into_body(), 16384).await.unwrap()).unwrap();
        assert_eq!(hb_j["result"]["ok"], true);
        assert_eq!(hb_j["result"]["leaseId"], lid);
        assert_eq!(hb_j["result"]["data"]["lease"]["leaseId"], lid);
        assert_eq!(hb_j["result"]["data"]["reused"], true);

        let rel_resp = app
            .clone()
            .oneshot(loopback_req(
                Method::POST,
                "/v1/agent-device/rpc",
                Some(user_tok),
                Some(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "agent_device.lease.release",
                        "params": { "session": "s-env" }
                    })
                    .to_string(),
                ),
            ))
            .await
            .unwrap();
        let rel_j: Value =
            serde_json::from_slice(&axum::body::to_bytes(rel_resp.into_body(), 16384).await.unwrap()).unwrap();
        assert_eq!(rel_j["result"]["ok"], true);
        assert_eq!(rel_j["result"]["leaseId"], lid);
        assert_eq!(rel_j["result"]["data"]["lease"]["leaseId"], lid);
        assert_eq!(rel_j["result"]["data"]["released"], true);

        t_a.abort();
        t_b.abort();
    }

    #[tokio::test]
    async fn streams_checked_rpc_rewrite_unified_uploads_screenshot_mjpeg_logs_and_client_rpc() {
        use base64::Engine as _;
        use futures_util::{SinkExt as _, StreamExt as _};
        use tokio_tungstenite::tungstenite::Message as WsMsg;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

        let admin_tok = "adm-tok-3";
        let user_tok = "usr-tok-3";
        let agent_a_tok = "ag-tok-3";
        let agent_b_tok = "agent-b-secret";
        let mut cfg = test_hub_config(admin_tok, user_tok, agent_a_tok);
        cfg.public_url = None;
        let hub = Hub::open(cfg).await.unwrap();
        let rx_a = register_fake_agent_and_device(&hub, "agent-a", "android-a1").await;
        let rx_b = register_fake_agent_and_device(&hub, "agent-b", "android-b1").await;

        // agent-a runs old agent-device 0.21.44 (no /rpc/checked); agent-b runs 0.21.47 (supports /rpc/checked).
        hub.agents.lock().await.get_mut("agent-a").unwrap().agent_device_version = Some("0.21.44".into());
        hub.agents.lock().await.get_mut("agent-b").unwrap().agent_device_version = Some("0.21.47".into());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_app = router(hub.clone()).layer(Extension(ViaProxy(false)));
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, server_app.into_make_service_with_connect_info::<SocketAddr>()).await;
        });

        let png_bytes: Vec<u8> = b"\x89PNG\r\n\x1a\nFAKE_PNG_PAYLOAD_1234567890".to_vec();
        let jpeg_bytes: Vec<u8> = vec![0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 0x4a, 0x46, 0x49, 0x46];
        let png_b64 = base64::engine::general_purpose::STANDARD.encode(&png_bytes);
        let screenshot_mode = Arc::new(std::sync::atomic::AtomicU8::new(0)); // 0=imageBase64, 1=artifactId

        let spawn_agent = |mut rx: tokio::sync::mpsc::Receiver<HubMsg>,
                           hub_c: Arc<Hub>,
                           agent_tok: String,
                           png: Vec<u8>,
                           jpg: Vec<u8>,
                           b64: String,
                           mode: Arc<std::sync::atomic::AtomicU8>| {
            let ws_base = format!("ws://{addr}");
            tokio::spawn(async move {
                while let Some(msg) = rx.recv().await {
                    match msg {
                        HubMsg::LeaseStart { lease_id, .. } => {
                            if let Some(tx) = hub_c.pending_ready.lock().await.remove(&lease_id) {
                                let _ = tx.send(AgentMsg::LeaseReady {
                                    lease_id: lease_id.clone(),
                                    ok: true,
                                    error: None,
                                    agent_device_token: Some(format!("proxy-{lease_id}")),
                                });
                            }
                        }
                        HubMsg::OpenStream { stream_id, kind, .. } => {
                            let url = format!("{ws_base}/agent/stream/{stream_id}");
                            let tok = agent_tok.clone();
                            let png_c = png.clone();
                            let jpg_c = jpg.clone();
                            let b64_c = b64.clone();
                            let mode_c = mode.clone();
                            tokio::spawn(async move {
                                let mut req = url.into_client_request().unwrap();
                                req.headers_mut()
                                    .insert(header::AUTHORIZATION, format!("Bearer {tok}").parse().unwrap());
                                let Ok((mut ws, _)) = tokio_tungstenite::connect_async(req).await else {
                                    return;
                                };
                                match kind {
                                    crate::proto::StreamKind::Screenshot => {
                                        // Return empty so hub falls back to screenshot_via_agent_device!
                                        let _ = ws.send(WsMsg::Close(None)).await;
                                    }
                                    crate::proto::StreamKind::Logs { lines, filter, .. } => {
                                        let sample = format!(
                                            "I/App: lines={lines}\nE/App: filter={}\n",
                                            filter.as_deref().unwrap_or("none")
                                        );
                                        let _ = ws.send(WsMsg::Binary(sample.into_bytes().into())).await;
                                        let _ = ws.send(WsMsg::Close(None)).await;
                                    }
                                    crate::proto::StreamKind::Mjpeg { .. } => {
                                        let f1 = crate::agent::stream::encode_len_prefixed(&png_c);
                                        let f2 = crate::agent::stream::encode_len_prefixed(&jpg_c);
                                        let _ = ws.send(WsMsg::Binary(f1.into())).await;
                                        let _ = ws.send(WsMsg::Binary(f2.into())).await;
                                        let _ = ws.send(WsMsg::Close(None)).await;
                                    }
                                    crate::proto::StreamKind::AgentDevice { .. } => {
                                        let mut raw = Vec::new();
                                        while let Some(Ok(m)) = ws.next().await {
                                            if let WsMsg::Binary(b) = m {
                                                raw.extend_from_slice(&b);
                                                if let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                                                    let hdr_str = String::from_utf8_lossy(&raw[..hdr_end]).to_string();
                                                    let cl: usize = hdr_str
                                                        .lines()
                                                        .find_map(|l| {
                                                            let (k, v) = l.split_once(':')?;
                                                            k.eq_ignore_ascii_case("content-length")
                                                                .then(|| v.trim().parse().ok())?
                                                        })
                                                        .unwrap_or(0);
                                                    if raw.len() >= hdr_end + 4 + cl {
                                                        let req_line = hdr_str.lines().next().unwrap_or("");
                                                        let path = req_line.split_whitespace().nth(1).unwrap_or("/");
                                                        let body = &raw[hdr_end + 4..hdr_end + 4 + cl];
                                                        let parsed: Value =
                                                            serde_json::from_slice(body).unwrap_or(Value::Null);
                                                        let cmd = parsed
                                                            .pointer("/params/command")
                                                            .and_then(Value::as_str)
                                                            .unwrap_or("");
                                                        let (ctype, resp_body) = if path
                                                            .contains("/artifacts/art-shot-1")
                                                        {
                                                            ("image/png", png_c.clone())
                                                        } else if cmd == "screenshot" {
                                                            let m = mode_c.load(std::sync::atomic::Ordering::Relaxed);
                                                            let body = if m == 0 {
                                                                json!({
                                                                    "jsonrpc": "2.0",
                                                                    "id": 1,
                                                                    "result": { "data": { "imageBase64": b64_c } }
                                                                })
                                                            } else {
                                                                json!({
                                                                    "jsonrpc": "2.0",
                                                                    "id": 1,
                                                                    "result": { "data": { "artifactId": "art-shot-1" } }
                                                                })
                                                            };
                                                            ("application/json", serde_json::to_vec(&body).unwrap())
                                                        } else if cmd == "fail_rpc" {
                                                            (
                                                                "application/json",
                                                                serde_json::to_vec(&json!({
                                                                    "jsonrpc": "2.0",
                                                                    "id": 1,
                                                                    "error": { "code": -32000, "message": "boom" }
                                                                }))
                                                                .unwrap(),
                                                            )
                                                        } else {
                                                            (
                                                                "application/json",
                                                                serde_json::to_vec(&json!({
                                                                    "jsonrpc": "2.0",
                                                                    "id": 1,
                                                                    "result": { "seenPath": path, "seenBodyLen": body.len() }
                                                                }))
                                                                .unwrap(),
                                                            )
                                                        };
                                                        let resp = format!(
                                                            "HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                                            resp_body.len()
                                                        );
                                                        let mut out = resp.into_bytes();
                                                        out.extend_from_slice(&resp_body);
                                                        let _ = ws.send(WsMsg::Binary(out.into())).await;
                                                        let _ = ws.send(WsMsg::Close(None)).await;
                                                        break;
                                                    }
                                                }
                                            } else if matches!(m, WsMsg::Close(_)) {
                                                break;
                                            }
                                        }
                                    }
                                    _ => {
                                        let _ = ws.send(WsMsg::Close(None)).await;
                                    }
                                }
                            });
                        }
                        HubMsg::LeaseEnd { .. } => {}
                    }
                }
            })
        };

        let ta = spawn_agent(
            rx_a,
            hub.clone(),
            agent_a_tok.into(),
            png_bytes.clone(),
            jpeg_bytes.clone(),
            png_b64.clone(),
            screenshot_mode.clone(),
        );
        let tb = spawn_agent(
            rx_b,
            hub.clone(),
            agent_b_tok.into(),
            png_bytes.clone(),
            jpeg_bytes.clone(),
            png_b64.clone(),
            screenshot_mode.clone(),
        );

        let client = FarmClient::new(format!("http://{addr}"), Some(user_tok.into())).unwrap();
        let lease_a = client
            .create_lease(
                &LeaseRequest {
                    device: Some("android-a1".into()),
                    agent_device: true,
                    ..LeaseRequest::default()
                },
                None,
            )
            .await
            .unwrap();
        let lease_b = client
            .create_lease(
                &LeaseRequest {
                    device: Some("android-b1".into()),
                    agent_device: true,
                    ..LeaseRequest::default()
                },
                None,
            )
            .await
            .unwrap();

        let access_a = lease_a.access.as_ref().unwrap();
        let access_b = lease_b.access.as_ref().unwrap();
        let http = reqwest::Client::new();

        // 1. /rpc/checked rewrites -> /agent-device/rpc for agent-a (0.21.44), preserves /rpc/checked for agent-b (0.21.47).
        let rpc_body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "agent_device.command",
            "params": { "command": "snapshot", "flags": {} }
        });
        let r_old: Value = http
            .post(format!("{}/rpc/checked", access_a.agent_device_url.as_deref().unwrap()))
            .bearer_auth(access_a.agent_device_token.as_deref().unwrap())
            .header("x-agent-device-rpc-protocol", "3")
            .json(&rpc_body)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(r_old["result"]["seenPath"], "/agent-device/rpc");

        let r_new: Value = http
            .post(format!("{}/rpc/checked", access_b.agent_device_url.as_deref().unwrap()))
            .bearer_auth(access_b.agent_device_token.as_deref().unwrap())
            .header("x-agent-device-rpc-protocol", "3")
            .json(&rpc_body)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(r_new["result"]["seenPath"], "/agent-device/rpc/checked");

        // Invalid x-agent-device-rpc-protocol header is rejected at the hub with 400.
        let r_bad = http
            .post(format!("{}/rpc/checked", access_a.agent_device_url.as_deref().unwrap()))
            .bearer_auth(access_a.agent_device_token.as_deref().unwrap())
            .header("x-agent-device-rpc-protocol", "2")
            .json(&rpc_body)
            .send()
            .await
            .unwrap();
        assert_eq!(r_bad.status(), reqwest::StatusCode::BAD_REQUEST);

        // 2. Unified /v1/agent-device/upload/direct/* works with >1 lease via x-agent-device-lease-id AND via lease.agent_device_token!
        let up_hub: Value = http
            .put(format!("http://{addr}/v1/agent-device/upload/direct/up-1"))
            .bearer_auth(user_tok)
            .header("x-agent-device-lease-id", &lease_b.id)
            .body("hello-apk")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(up_hub["result"]["seenPath"], "/agent-device/upload/direct/up-1");
        assert_eq!(up_hub["result"]["seenBodyLen"], 9);

        let up_lease_tok: Value = http
            .put(format!("http://{addr}/v1/agent-device/upload/direct/up-2"))
            .bearer_auth(access_a.agent_device_token.as_deref().unwrap())
            .body("abc")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(up_lease_tok["result"]["seenPath"], "/agent-device/upload/direct/up-2");

        // Artifact download via lease.agent_device_token on unified endpoint also succeeds.
        let art_bytes = http
            .get(format!("http://{addr}/v1/agent-device/artifacts/art-shot-1"))
            .header("x-agent-device-token", access_a.agent_device_token.as_deref().unwrap())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(art_bytes.as_ref(), png_bytes.as_slice());

        // 3. screenshot_via_agent_device handles both imageBase64 (mode 0) and artifactId fetch (mode 1)!
        screenshot_mode.store(0, std::sync::atomic::Ordering::Relaxed);
        let shot_b64 = client.lease_screenshot(&lease_a.id).await.unwrap();
        assert_eq!(shot_b64, png_bytes);

        screenshot_mode.store(1, std::sync::atomic::Ordering::Relaxed);
        let shot_art = client.lease_screenshot(&lease_a.id).await.unwrap();
        assert_eq!(shot_art, png_bytes);

        // 4. serve_mjpeg_stream sniffs PNG vs JPEG per frame!
        let mjpeg_raw = http
            .get(format!("http://{addr}/v1/leases/{}/stream.mjpeg", lease_a.id))
            .bearer_auth(user_tok)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let mjpeg_str = String::from_utf8_lossy(&mjpeg_raw);
        assert!(mjpeg_str.contains("Content-Type: image/png\r\n"), "got: {mjpeg_str}");
        assert!(mjpeg_str.contains("Content-Type: image/jpeg\r\n"), "got: {mjpeg_str}");

        // 5. GET /v1/leases/{id}/logs + FarmClient::lease_logs!
        let logs = client.lease_logs(&lease_a.id, 123, Some("CRASH")).await.unwrap();
        assert!(logs.contains("lines=123"));
        assert!(logs.contains("filter=CRASH"));

        // 6. FarmClient::agent_device_rpc direct HTTP JSON-RPC (no local agent-device CLI)!
        let rpc_res = client
            .agent_device_rpc(
                access_a,
                "agent_device.command",
                json!({ "command": "snapshot", "flags": {} }),
            )
            .await
            .unwrap();
        assert_eq!(rpc_res["seenPath"], "/agent-device/rpc");

        let rpc_err = client
            .agent_device_rpc(
                access_a,
                "agent_device.command",
                json!({ "command": "fail_rpc", "flags": {} }),
            )
            .await
            .unwrap_err();
        assert_eq!(rpc_err.code, "JSONRPC_-32000");
        assert_eq!(rpc_err.message, "boom");

        let no_ad_err = client
            .agent_device_rpc(&crate::proto::Access::default(), "agent_device.command", json!({}))
            .await
            .unwrap_err();
        assert_eq!(no_ad_err.code, "AGENT_DEVICE_DISABLED");

        ta.abort();
        tb.abort();
        server.abort();
    }
}

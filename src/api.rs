//! Shared typed HTTP + SSE client for the hub API (used by CLI, TUI, MCP and tests).

use std::fmt;
use std::path::PathBuf;
use std::pin::Pin;
use std::time::Duration;

use futures_util::{Stream, StreamExt};
use reqwest::{Method, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sse_stream::SseByteStream;

use crate::proto::{
    ApiErrorBody, AuditEntry, CatalogView, DeviceView, HandoverResponse, HubEvent, IdentityView, LeaseRequest,
    LeaseView, QueueView, ReleaseRunResponse, StatusView, Usage, WhoAmI,
};
use crate::util::{config_dir, install_tls_provider, is_loopback_url, local_state_dir, urlencode};

/// User-level client configuration (`~/.config/farm/config.toml`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FarmConfig {
    pub hub: Option<String>,
    pub token: Option<String>,
    pub token_file: Option<String>,
    pub theme: Option<String>,
    pub refresh_secs: Option<u64>,
    pub default_minutes: Option<u32>,
}

/// Path to `~/.config/farm/config.toml` (or `$XDG_CONFIG_HOME/farm/config.toml`).
pub fn config_path() -> Option<PathBuf> {
    config_dir().map(|d| d.join("config.toml"))
}

/// Load `~/.config/farm/config.toml` if it exists; returns defaults on missing or invalid file.
pub fn load_config() -> FarmConfig {
    let Some(path) = config_path() else {
        return FarmConfig::default();
    };
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| toml::from_str(&s).ok())
        .unwrap_or_default()
}

fn non_empty(s: Option<&str>) -> Option<String> {
    s.map(str::trim).filter(|v| !v.is_empty()).map(str::to_string)
}

fn read_trimmed(path: PathBuf) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Resolve the hub base URL: `--hub` > `FARM_HUB` > `~/.config/farm/config.toml` > `~/.farm/local.url`.
pub fn resolve_hub(flag: Option<&str>) -> Option<String> {
    let raw = non_empty(flag)
        .or_else(|| non_empty(std::env::var("FARM_HUB").ok().as_deref()))
        .or_else(|| {
            let cfg = load_config();
            non_empty(cfg.hub.as_deref())
        })
        .or_else(|| local_state_dir().and_then(|d| read_trimmed(d.join("local.url"))));
    raw.map(|u| u.trim_end_matches('/').to_string())
}

/// Resolve the bearer token: `--token` > `FARM_TOKEN` > config `token`/`token_file` >
/// `~/.farm/local.token` (only when `hub_url` points to loopback).
pub fn resolve_token(flag: Option<&str>, hub_url: &str) -> Option<String> {
    if let Some(t) = non_empty(flag) {
        return Some(t);
    }
    if let Some(t) = non_empty(std::env::var("FARM_TOKEN").ok().as_deref()) {
        return Some(t);
    }
    let cfg = load_config();
    if let Some(t) = non_empty(cfg.token.as_deref()) {
        return Some(t);
    }
    if let Some(file) = non_empty(cfg.token_file.as_deref()) {
        let expanded = crate::util::credential_path(&file);
        if let Some(t) = read_trimmed(PathBuf::from(expanded)) {
            return Some(t);
        }
    }
    if is_loopback_url(hub_url)
        && let Some(dir) = local_state_dir()
    {
        return read_trimmed(dir.join("local.token"));
    }
    None
}

/// Structured error returned by [`FarmClient`].
#[derive(Clone, Debug, Serialize)]
pub struct ApiError {
    /// HTTP status code, or `0` for local transport / configuration failures.
    pub status: u16,
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl ApiError {
    pub fn transport(msg: impl Into<String>) -> Self {
        Self {
            status: 0,
            code: "TRANSPORT_ERROR".into(),
            message: msg.into(),
            hint: None,
        }
    }

    pub fn config(msg: impl Into<String>, hint: impl Into<String>) -> Self {
        Self {
            status: 0,
            code: "CONFIG_ERROR".into(),
            message: msg.into(),
            hint: Some(hint.into()),
        }
    }

    pub fn is_not_found(&self) -> bool {
        self.status == 404
    }

    pub fn is_unauthorized(&self) -> bool {
        self.status == 401
    }

    pub fn is_gone(&self) -> bool {
        self.status == 410 || self.code == "LEASE_ENDED"
    }

    /// Semantic CLI exit code for automation and agent callers.
    pub fn exit_code(&self) -> u8 {
        match (self.status, self.code.as_str()) {
            (0, "CONFIG_ERROR") | (400, _) => 2,
            (0, _) => 16,
            (401, _) | (_, "UNAUTHORIZED") => 12,
            (403, _) | (_, "FORBIDDEN" | "ADMIN_ONLY" | "HANDOVER_RESTRICTED") => 13,
            (404, _) | (_, "NOT_FOUND" | "LEASE_NOT_FOUND" | "DEVICE_NOT_FOUND") => 10,
            (409 | 410, _) | (_, "LEASE_ENDED" | "LEASE_ID_IN_USE") => 14,
            (429 | 503, _) | (_, "LIMIT_REACHED" | "NONE_FREE") => 11,
            _ => 1,
        }
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.status > 0 {
            write!(f, "{} ({}): {}", self.status, self.code, self.message)?;
        } else {
            write!(f, "{}: {}", self.code, self.message)?;
        }
        if let Some(hint) = &self.hint {
            write!(f, " (hint: {hint})")?;
        }
        Ok(())
    }
}

impl std::error::Error for ApiError {}

/// Filter parameters for `GET /v1/leases`.
#[derive(Clone, Debug, Default)]
pub struct LeaseListFilter {
    pub all: bool,
    pub limit: Option<i64>,
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub principal: Option<String>,
    pub device: Option<String>,
}

/// Filter parameters for `GET /v1/audit`.
#[derive(Clone, Debug, Default)]
pub struct AuditFilter {
    pub limit: Option<i64>,
    pub principal: Option<String>,
    pub device: Option<String>,
    pub lease: Option<String>,
    pub action: Option<String>,
    pub before: Option<i64>,
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub q: Option<String>,
}

/// Filter parameters for `GET /v1/stats/usage`.
#[derive(Clone, Debug, Default)]
pub struct UsageFilter {
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub bucket: Option<i64>,
}

/// Decoded event from `GET /v1/events`.
#[derive(Clone, Debug)]
pub enum SseMessage {
    Event { id: Option<String>, event: HubEvent },
    Lagged { skipped: u64 },
}

/// Boxed async stream of hub SSE events.
pub type EventStream = Pin<Box<dyn Stream<Item = Result<SseMessage, ApiError>> + Send>>;

/// Typed HTTP + SSE client for a `farm` hub.
#[derive(Clone, Debug)]
pub struct FarmClient {
    http: reqwest::Client,
    stream_http: reqwest::Client,
    base: String,
    token: Option<String>,
}

impl FarmClient {
    pub fn new(base: impl Into<String>, token: Option<String>) -> Result<Self, ApiError> {
        install_tls_provider();
        let base = base.into().trim().trim_end_matches('/').to_string();
        if base.is_empty() {
            return Err(ApiError::config(
                "hub URL is empty",
                "pass --hub <url>, set FARM_HUB, or configure hub in ~/.config/farm/config.toml",
            ));
        }
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| ApiError::transport(format!("build http client: {e}")))?;
        let stream_http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| ApiError::transport(format!("build stream http client: {e}")))?;
        Ok(Self {
            http,
            stream_http,
            base,
            token: token.filter(|t| !t.trim().is_empty()),
        })
    }

    /// Construct a client using standard `--hub`/`FARM_HUB`/config/local-daemon resolution.
    pub fn from_env(hub: Option<&str>, token: Option<&str>) -> Result<Self, ApiError> {
        let Some(base) = resolve_hub(hub) else {
            return Err(ApiError::config(
                "no hub URL configured",
                "pass --hub <url>, set FARM_HUB, or add `hub = \"https://...\"` to ~/.config/farm/config.toml",
            ));
        };
        let tok = resolve_token(token, &base);
        Self::new(base, tok)
    }

    pub fn base_url(&self) -> &str {
        &self.base
    }

    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    fn attach_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.token {
            Some(tok) => req.bearer_auth(tok),
            None => req,
        }
    }

    async fn parse_error(resp: Response) -> ApiError {
        let status = resp.status();
        let raw = resp.text().await.unwrap_or_default();
        if let Ok(body) = serde_json::from_str::<ApiErrorBody>(&raw) {
            return ApiError {
                status: status.as_u16(),
                code: body.code.unwrap_or_else(|| default_code_for_status(status).to_string()),
                message: body.error,
                hint: body.hint,
            };
        }
        ApiError {
            status: status.as_u16(),
            code: default_code_for_status(status).to_string(),
            message: if raw.trim().is_empty() {
                status.to_string()
            } else {
                raw.trim().to_string()
            },
            hint: None,
        }
    }

    /// Execute an idempotent `GET` with 1 automatic retry on transient transport/5xx errors.
    async fn send_get(&self, path: &str) -> Result<Response, ApiError> {
        let url = self.url(path);
        for attempt in 0..2 {
            let res = self.attach_auth(self.http.get(&url)).send().await;
            match res {
                Ok(resp) if resp.status().is_success() => return Ok(resp),
                Ok(resp) => {
                    let retryable = matches!(
                        resp.status(),
                        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT
                    );
                    if retryable && attempt == 0 {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                    return Err(Self::parse_error(resp).await);
                }
                Err(e) if attempt == 0 && (e.is_connect() || e.is_timeout()) => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Err(e) => return Err(ApiError::transport(format!("GET {url}: {e}"))),
            }
        }
        Err(ApiError::transport(format!("GET {url}: retry exhausted")))
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, ApiError> {
        let resp = self.send_get(path).await?;
        resp.json::<T>()
            .await
            .map_err(|e| ApiError::transport(format!("decode {path}: {e}")))
    }

    async fn request_json<B: Serialize, T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        idempotency_key: Option<&str>,
        long_timeout: Option<Duration>,
    ) -> Result<T, ApiError> {
        let client = if long_timeout.is_some() {
            &self.stream_http
        } else {
            &self.http
        };
        let url = self.url(path);
        let mut req = self.attach_auth(client.request(method.clone(), &url));
        if let Some(dur) = long_timeout {
            req = req.timeout(dur);
        }
        if let Some(key) = idempotency_key {
            req = req.header("Idempotency-Key", key);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| ApiError::transport(format!("{method} {url}: {e}")))?;
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        resp.json::<T>()
            .await
            .map_err(|e| ApiError::transport(format!("decode {path}: {e}")))
    }

    // ---------- public API methods ----------

    pub async fn healthz(&self) -> Result<bool, ApiError> {
        let resp = self.send_get("/healthz").await?;
        Ok(resp.status().is_success())
    }

    pub async fn whoami(&self) -> Result<WhoAmI, ApiError> {
        self.get_json("/v1/whoami").await
    }

    pub async fn identity(&self) -> Result<IdentityView, ApiError> {
        self.get_json("/v1/identity").await
    }

    pub async fn status(&self) -> Result<StatusView, ApiError> {
        self.get_json("/v1/status").await
    }

    pub async fn catalog(&self) -> Result<CatalogView, ApiError> {
        self.get_json("/v1/catalog").await
    }

    pub async fn queue(&self) -> Result<QueueView, ApiError> {
        self.get_json("/v1/queue").await
    }

    pub async fn devices(&self) -> Result<Vec<DeviceView>, ApiError> {
        self.get_json("/v1/devices").await
    }

    pub async fn leases(&self, filter: &LeaseListFilter) -> Result<Vec<LeaseView>, ApiError> {
        let mut qs = Vec::new();
        if filter.all {
            qs.push("all=true".to_string());
        }
        if let Some(limit) = filter.limit {
            qs.push(format!("limit={limit}"));
        }
        if let Some(from) = filter.from {
            qs.push(format!("from={from}"));
        }
        if let Some(to) = filter.to {
            qs.push(format!("to={to}"));
        }
        if let Some(ref p) = filter.principal {
            qs.push(format!("principal={}", urlencode(p)));
        }
        if let Some(ref d) = filter.device {
            qs.push(format!("device={}", urlencode(d)));
        }
        let path = if qs.is_empty() {
            "/v1/leases".to_string()
        } else {
            format!("/v1/leases?{}", qs.join("&"))
        };
        self.get_json(&path).await
    }

    pub async fn get_lease(&self, id: &str) -> Result<LeaseView, ApiError> {
        self.get_json(&format!("/v1/leases/{}", urlencode(id))).await
    }

    pub async fn create_lease(&self, req: &LeaseRequest, idempotency_key: Option<&str>) -> Result<LeaseView, ApiError> {
        let timeout_secs = u64::from(req.wait.unwrap_or(0)) + 540;
        self.request_json(
            Method::POST,
            "/v1/leases",
            Some(req),
            idempotency_key,
            Some(Duration::from_secs(timeout_secs)),
        )
        .await
    }

    pub async fn renew_lease(&self, id: &str, minutes: Option<u32>) -> Result<LeaseView, ApiError> {
        let body = json!({ "minutes": minutes });
        self.request_json(
            Method::POST,
            &format!("/v1/leases/{}/renew", urlencode(id)),
            Some(&body),
            None,
            None,
        )
        .await
    }

    pub async fn release_lease(&self, id: &str, stop: bool) -> Result<(), ApiError> {
        let path = if stop {
            format!("/v1/leases/{}?stop=true", urlencode(id))
        } else {
            format!("/v1/leases/{}", urlencode(id))
        };
        let _: Value = self
            .request_json::<(), Value>(Method::DELETE, &path, None, None, None)
            .await?;
        Ok(())
    }

    pub async fn release_run(&self, run_id: &str, stop: bool) -> Result<ReleaseRunResponse, ApiError> {
        let path = if stop {
            format!("/v1/leases?run={}&stop=true", urlencode(run_id))
        } else {
            format!("/v1/leases?run={}", urlencode(run_id))
        };
        self.request_json::<(), ReleaseRunResponse>(Method::DELETE, &path, None, None, None)
            .await
    }

    pub async fn handover_lease(&self, id: &str, minutes: Option<u32>) -> Result<HandoverResponse, ApiError> {
        let body = json!({ "minutes": minutes });
        self.request_json(
            Method::POST,
            &format!("/v1/leases/{}/handover", urlencode(id)),
            Some(&body),
            None,
            None,
        )
        .await
    }

    pub async fn disable_device(&self, id: &str, note: Option<&str>) -> Result<(), ApiError> {
        let body = json!({ "note": note });
        let _: Value = self
            .request_json(
                Method::POST,
                &format!("/v1/devices/{}/disable", urlencode(id)),
                Some(&body),
                None,
                None,
            )
            .await?;
        Ok(())
    }

    pub async fn enable_device(&self, id: &str) -> Result<(), ApiError> {
        let _: Value = self
            .request_json::<(), Value>(
                Method::POST,
                &format!("/v1/devices/{}/enable", urlencode(id)),
                None,
                None,
                None,
            )
            .await?;
        Ok(())
    }

    pub async fn screenshot(&self, device_id: &str) -> Result<Vec<u8>, ApiError> {
        let resp = self
            .send_get(&format!("/v1/devices/{}/screenshot", urlencode(device_id)))
            .await?;
        resp.bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| ApiError::transport(format!("read screenshot: {e}")))
    }

    pub async fn lease_screenshot(&self, lease_id: &str) -> Result<Vec<u8>, ApiError> {
        let resp = self
            .send_get(&format!("/v1/leases/{}/screenshot?format=png", urlencode(lease_id)))
            .await?;
        resp.bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| ApiError::transport(format!("read lease screenshot: {e}")))
    }

    pub async fn audit(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>, ApiError> {
        let mut qs = Vec::new();
        if let Some(limit) = filter.limit {
            qs.push(format!("limit={limit}"));
        }
        if let Some(ref p) = filter.principal {
            qs.push(format!("principal={}", urlencode(p)));
        }
        if let Some(ref d) = filter.device {
            qs.push(format!("device={}", urlencode(d)));
        }
        if let Some(ref l) = filter.lease {
            qs.push(format!("lease={}", urlencode(l)));
        }
        if let Some(ref a) = filter.action {
            qs.push(format!("action={}", urlencode(a)));
        }
        if let Some(before) = filter.before {
            qs.push(format!("before={before}"));
        }
        if let Some(from) = filter.from {
            qs.push(format!("from={from}"));
        }
        if let Some(to) = filter.to {
            qs.push(format!("to={to}"));
        }
        if let Some(ref q) = filter.q {
            qs.push(format!("q={}", urlencode(q)));
        }
        let path = if qs.is_empty() {
            "/v1/audit".to_string()
        } else {
            format!("/v1/audit?{}", qs.join("&"))
        };
        self.get_json(&path).await
    }

    pub async fn usage(&self, filter: &UsageFilter) -> Result<Usage, ApiError> {
        let mut qs = Vec::new();
        if let Some(from) = filter.from {
            qs.push(format!("from={from}"));
        }
        if let Some(to) = filter.to {
            qs.push(format!("to={to}"));
        }
        if let Some(bucket) = filter.bucket {
            qs.push(format!("bucket={bucket}"));
        }
        let path = if qs.is_empty() {
            "/v1/stats/usage".to_string()
        } else {
            format!("/v1/stats/usage?{}", qs.join("&"))
        };
        self.get_json(&path).await
    }

    /// Subscribe to real-time hub state change events via `GET /v1/events` (SSE).
    pub async fn events_stream(&self, last_event_id: Option<&str>) -> Result<EventStream, ApiError> {
        let url = self.url("/v1/events");
        let mut req = self
            .attach_auth(self.stream_http.get(&url))
            .header("Accept", "text/event-stream");
        if let Some(id) = last_event_id {
            req = req.header("Last-Event-ID", id);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| ApiError::transport(format!("GET {url}: {e}")))?;
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        let raw_stream = SseByteStream::new(resp.bytes_stream());
        let mapped = raw_stream.filter_map(|item| async move {
            match item {
                Err(e) => Some(Err(ApiError::transport(format!("sse stream: {e}")))),
                Ok(ev) => {
                    let data = ev.data?;
                    if ev.event.as_deref() == Some("lagged") {
                        let skipped = serde_json::from_str::<Value>(&data)
                            .ok()
                            .and_then(|v| v.get("skipped").and_then(Value::as_u64))
                            .unwrap_or(0);
                        return Some(Ok(SseMessage::Lagged { skipped }));
                    }
                    match serde_json::from_str::<HubEvent>(&data) {
                        Ok(event) => Some(Ok(SseMessage::Event { id: ev.id, event })),
                        Err(_) => None,
                    }
                }
            }
        });
        Ok(Box::pin(mapped))
    }
}

fn default_code_for_status(status: StatusCode) -> &'static str {
    match status {
        StatusCode::BAD_REQUEST => "INVALID_REQUEST",
        StatusCode::UNAUTHORIZED => "UNAUTHORIZED",
        StatusCode::FORBIDDEN => "FORBIDDEN",
        StatusCode::NOT_FOUND => "NOT_FOUND",
        StatusCode::CONFLICT => "CONFLICT",
        StatusCode::GONE => "GONE",
        StatusCode::TOO_MANY_REQUESTS => "LIMIT_REACHED",
        StatusCode::SERVICE_UNAVAILABLE => "NONE_FREE",
        StatusCode::BAD_GATEWAY => "BAD_GATEWAY",
        StatusCode::GATEWAY_TIMEOUT => "TIMEOUT",
        _ => "HTTP_ERROR",
    }
}

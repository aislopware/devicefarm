//! Lease-scoped media streams (AVCC video, MJPEG, interactive WS input),
//! screenshot capture (with `agent-device` fallback), and `agent-device` HTTP proxy forwarding.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::agents::pump;
use super::api::{ApiError, err};
use super::{Hub, LeaseRow};
use crate::proto::{DeviceKind, DriverKind, Platform, StreamKind};

/// Max JSON-RPC request size accepted by `agent-device` proxy endpoints (64 MiB).
pub const MAX_RPC_BYTES: usize = 64 << 20;
/// Max device log capture payload collected from an agent (1 MiB).
pub const MAX_LOGS_BYTES: usize = 1 << 20;
const MAX_FRAME_BYTES: usize = 16 << 20;
const MAX_PREFLIGHT_RESP_BYTES: usize = 1 << 20;

fn looks_like_ios_udid(raw: &str) -> bool {
    let s = raw.trim();
    if s.is_empty() || s.starts_with('-') || s.ends_with('-') || s.contains("--") {
        return false;
    }
    let mut hex_count = 0usize;
    for b in s.bytes() {
        if b.is_ascii_hexdigit() {
            hex_count += 1;
        } else if b != b'-' {
            return false;
        }
    }
    hex_count >= 24
}

fn parse_semver_triple(raw: &str) -> Option<(u32, u32, u32)> {
    let start = raw.find(|c: char| c.is_ascii_digit())?;
    let tail = &raw[start..];
    let end = tail
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(tail.len());
    let mut parts = tail[..end].split('.').filter(|p| !p.is_empty());
    let major: u32 = parts.next()?.parse().ok()?;
    let minor: u32 = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    let patch: u32 = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    Some((major, minor, patch))
}

/// Returns `true` when an agent's reported `agent-device` version supports `/rpc/checked` (`>= 0.21.46`).
pub fn agent_device_supports_checked_rpc(version: Option<&str>) -> bool {
    version
        .and_then(parse_semver_triple)
        .is_some_and(|triple| triple >= (0, 21, 46))
}

/// Validate an optional `x-agent-device-rpc-protocol` header on `/rpc/checked` requests at the hub.
pub fn validate_rpc_protocol_header(headers: &HeaderMap) -> Result<(), ApiError> {
    let Some(val) = headers.get("x-agent-device-rpc-protocol") else {
        return Ok(());
    };
    let raw = val.to_str().map_err(|_| {
        err(
            StatusCode::BAD_REQUEST,
            "UNSUPPORTED_RPC_PROTOCOL",
            "x-agent-device-rpc-protocol header is not valid UTF-8",
        )
    })?;
    let trimmed = raw.trim();
    if trimmed != "3" {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "UNSUPPORTED_RPC_PROTOCOL",
            format!("unsupported x-agent-device-rpc-protocol `{trimmed}`; hub supports protocol version 3"),
        ));
    }
    Ok(())
}

/// Build the `adpolicy::Pin` for a lease's target device.
pub async fn pin_for_lease(hub: &Hub, lease: &LeaseRow) -> Result<super::adpolicy::Pin, ApiError> {
    let devs = hub.devices.read().await;
    let d = devs
        .get(&lease.device_id)
        .ok_or_else(|| err(StatusCode::GONE, "DEVICE_GONE", "device is gone"))?;
    let udid_or_serial = match (d.info.platform, d.info.kind) {
        (Platform::Ios, DeviceKind::Virtual) => d
            .info
            .props
            .get("udid")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                if d.info.driver == Some(DriverKind::Vphone) {
                    None
                } else {
                    looks_like_ios_udid(&d.info.serial).then(|| d.info.serial.clone())
                }
            }),
        _ => Some(d.info.serial.clone()),
    };
    let ios_simulator_device_set = (d.info.platform == Platform::Ios)
        .then(|| {
            d.info
                .props
                .get("simctl_device_set")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .flatten();
    Ok(super::adpolicy::Pin {
        platform: d.info.platform,
        udid_or_serial,
        name: d.info.name.clone(),
        ios_simulator_device_set,
    })
}

/// Forward an HTTP request through the lease's `StreamKind::AgentDevice` tunnel.
///
/// - Pins BOTH `POST rpc` and `POST rpc/checked` via `adpolicy::pin_rpc` (up to 64 MiB).
/// - Injects the lease's real `agent_device_token` as `Authorization: Bearer ...` and
///   `x-agent-device-token` so handover tokens and unified `/v1/agent-device` callers work seamlessly.
/// - Rewrites `upload.url` in `POST upload/preflight` JSON responses to point back at
///   `{public_base}{mount_prefix}/upload/direct/{uploadId}{query}`.
pub async fn forward_to_lease_proxy(
    hub: &Arc<Hub>,
    lease: &LeaseRow,
    rest: &str,
    req: Request<Body>,
    public_base: Option<&str>,
    mount_prefix: &str,
) -> Result<Response, ApiError> {
    let proxy_token = lease.agent_device_token.as_deref().ok_or_else(|| {
        err(
            StatusCode::BAD_REQUEST,
            "AGENT_DEVICE_DISABLED",
            "lease was not created with agent_device enabled",
        )
    })?;

    if rest == "rpc/checked" && req.method() == Method::POST {
        validate_rpc_protocol_header(req.headers())?;
    }

    let upstream_rest = if rest == "rpc/checked" && req.method() == Method::POST {
        let agent_id = hub.devices.read().await.get(&lease.device_id).map(|d| d.agent.clone());
        let ad_ver = match agent_id {
            Some(ref aid) => hub
                .agents
                .lock()
                .await
                .get(aid)
                .and_then(|a| a.agent_device_version.clone()),
            None => None,
        };
        if agent_device_supports_checked_rpc(ad_ver.as_deref()) {
            rest
        } else {
            "rpc"
        }
    } else {
        rest
    };

    let ws = hub
        .open_stream(
            &lease.device_id,
            StreamKind::AgentDevice {
                lease_id: lease.id.clone(),
            },
        )
        .await
        .map_err(|e| err(StatusCode::BAD_GATEWAY, "AGENT_OFFLINE", e.to_string()))?;
    let (a, b) = tokio::io::duplex(256 * 1024);
    tokio::spawn(pump(ws, a));
    let (mut sender, conn) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(b))
        .await
        .map_err(|e| err(StatusCode::BAD_GATEWAY, "PROXY_HANDSHAKE", e.to_string()))?;
    tokio::spawn(conn);

    let (mut parts, mut body) = req.into_parts();
    let is_rpc = matches!(rest, "rpc" | "rpc/checked") && parts.method == Method::POST;
    if is_rpc {
        let pin = pin_for_lease(hub, lease).await?;
        let raw = axum::body::to_bytes(body, MAX_RPC_BYTES)
            .await
            .map_err(|e| err(StatusCode::PAYLOAD_TOO_LARGE, "BODY_TOO_LARGE", e.to_string()))?;
        let pinned = match super::adpolicy::pin_rpc(&raw, &pin) {
            Ok(b) => b,
            Err(e) => {
                hub.audit_sys(
                    "agent_device.refused",
                    Some(&lease.device_id),
                    Some(&lease.id),
                    Some(e.clone()),
                )
                .await;
                return Err(err(StatusCode::FORBIDDEN, "RPC_REFUSED", e));
            }
        };
        parts.headers.insert(header::CONTENT_LENGTH, pinned.len().into());
        body = Body::from(pinned);
    }

    let is_preflight = rest == "upload/preflight" && parts.method == Method::POST;
    let q = parts.uri.query().map_or_default(|q| format!("?{q}"));
    let path = if upstream_rest.is_empty() {
        format!("/agent-device{q}")
    } else {
        format!("/agent-device/{upstream_rest}{q}")
    };
    parts.uri = path
        .parse()
        .map_err(|_| err(StatusCode::BAD_REQUEST, "BAD_PATH", "bad path"))?;
    parts
        .headers
        .insert(header::HOST, HeaderValue::from_static("127.0.0.1"));
    if let Ok(auth_val) = HeaderValue::from_str(&format!("Bearer {proxy_token}")) {
        parts.headers.insert(header::AUTHORIZATION, auth_val);
    }
    if let Ok(tok_val) = HeaderValue::from_str(proxy_token) {
        parts.headers.insert("x-agent-device-token", tok_val);
    }
    for hop in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "transfer-encoding",
        "te",
        "trailer",
        "upgrade",
    ] {
        parts.headers.remove(hop);
    }

    let resp = sender
        .send_request(Request::from_parts(parts, body))
        .await
        .map_err(|e| err(StatusCode::BAD_GATEWAY, "PROXY_UPSTREAM", e.to_string()))?;

    let (mut resp_parts, resp_body) = resp.into_parts();
    if is_preflight
        && resp_parts.status.is_success()
        && let Some(base) = public_base
    {
        let raw = axum::body::to_bytes(Body::new(resp_body), MAX_PREFLIGHT_RESP_BYTES)
            .await
            .map_err(|e| err(StatusCode::BAD_GATEWAY, "PROXY_UPSTREAM", e.to_string()))?;
        let rewritten = rewrite_preflight_upload_url(&raw, base, mount_prefix);
        resp_parts.headers.remove(header::TRANSFER_ENCODING);
        resp_parts
            .headers
            .insert(header::CONTENT_LENGTH, rewritten.len().into());
        return Ok(Response::from_parts(resp_parts, Body::from(rewritten)));
    }
    Ok(Response::from_parts(resp_parts, Body::new(resp_body)))
}

/// Rewrite `upload.url` in an `agent-device` `/upload/preflight` JSON response to route
/// through the hub's external URL and mount prefix, stripping internal proxy auth headers
/// from `upload.headers` so the proxy's internal token is never leaked.
pub fn rewrite_preflight_upload_url(raw: &[u8], public_base: &str, mount_prefix: &str) -> Vec<u8> {
    let Ok(mut val) = serde_json::from_slice::<Value>(raw) else {
        return raw.to_vec();
    };
    let Some(obj) = val.as_object_mut() else {
        return raw.to_vec();
    };
    let upload_id = obj.get("uploadId").and_then(Value::as_str).map(str::to_string);
    let Some(upload_obj) = obj.get_mut("upload").and_then(Value::as_object_mut) else {
        return raw.to_vec();
    };
    let mut modified = false;
    if let Some(headers_obj) = upload_obj.get_mut("headers").and_then(Value::as_object_mut) {
        let before = headers_obj.len();
        headers_obj.retain(|k, _| {
            !matches!(
                k.to_ascii_lowercase().as_str(),
                "authorization" | "x-agent-device-token" | "x-auth-token" | "proxy-authorization"
            )
        });
        if headers_obj.len() != before {
            modified = true;
        }
    }
    if let Some(orig_url) = upload_obj.get("url").and_then(Value::as_str) {
        let query = orig_url.split_once('?').map_or("", |(_, q)| q);
        let id_from_url = orig_url
            .split('?')
            .next()
            .and_then(|p| p.rsplit("/upload/direct/").next())
            .filter(|s| !s.is_empty() && !s.contains("://"));
        if let Some(uid) = upload_id.as_deref().or(id_from_url) {
            let base = public_base.trim_end_matches('/');
            let prefix = mount_prefix.trim_end_matches('/');
            let new_url = if query.is_empty() {
                format!("{base}{prefix}/upload/direct/{uid}")
            } else {
                format!("{base}{prefix}/upload/direct/{uid}?{query}")
            };
            upload_obj.insert("url".into(), Value::String(new_url));
            modified = true;
        }
    }
    if !modified {
        return raw.to_vec();
    }
    serde_json::to_vec(&val).unwrap_or_else(|_| raw.to_vec())
}

/// Capture a screenshot via `StreamKind::Screenshot` from the device's agent.
pub async fn capture_device_screenshot(hub: &Arc<Hub>, device_id: &str) -> Result<Vec<u8>, ApiError> {
    let ws = hub
        .open_stream(device_id, StreamKind::Screenshot)
        .await
        .map_err(|e| err(StatusCode::BAD_GATEWAY, "AGENT_OFFLINE", e.to_string()))?;
    let (_, mut rx) = ws.split();
    let mut img = Vec::new();
    let read = async {
        while let Some(Ok(m)) = rx.next().await {
            match m {
                Message::Binary(b) => img.extend_from_slice(&b),
                Message::Close(_) => break,
                _ => {}
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(45), read).await.map_err(|_| {
        err(
            StatusCode::GATEWAY_TIMEOUT,
            "SCREENSHOT_TIMEOUT",
            "screenshot timed out",
        )
    })?;
    if img.is_empty() {
        return Err(err(StatusCode::BAD_GATEWAY, "EMPTY_SCREENSHOT", "empty screenshot"));
    }
    Ok(img)
}

/// Capture recent device logs via `StreamKind::Logs` from the device's agent (capped at 1 MiB).
pub async fn capture_lease_logs(
    hub: &Arc<Hub>,
    lease: &LeaseRow,
    lines: u32,
    filter: Option<String>,
) -> Result<String, ApiError> {
    let ws = hub
        .open_stream(
            &lease.device_id,
            StreamKind::Logs {
                lease_id: lease.id.clone(),
                lines,
                filter,
            },
        )
        .await
        .map_err(|e| err(StatusCode::BAD_GATEWAY, "AGENT_OFFLINE", e.to_string()))?;
    let (_, mut rx) = ws.split();
    let mut buf = Vec::new();
    let mut close_error: Option<String> = None;
    let read = async {
        while let Some(Ok(m)) = rx.next().await {
            match m {
                Message::Binary(b) => {
                    let remaining = MAX_LOGS_BYTES.saturating_sub(buf.len());
                    if remaining == 0 {
                        break;
                    }
                    let take = b.len().min(remaining);
                    buf.extend_from_slice(&b[..take]);
                }
                Message::Text(t) => {
                    let b = t.as_bytes();
                    let remaining = MAX_LOGS_BYTES.saturating_sub(buf.len());
                    if remaining == 0 {
                        break;
                    }
                    let take = b.len().min(remaining);
                    buf.extend_from_slice(&b[..take]);
                }
                Message::Close(Some(cf)) if cf.code != 1000 => {
                    if !cf.reason.is_empty() {
                        close_error = Some(cf.reason.to_string());
                    }
                    break;
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), read).await.map_err(|_| {
        err(
            StatusCode::GATEWAY_TIMEOUT,
            "LOGS_TIMEOUT",
            "device log capture timed out",
        )
    })?;
    if let Some(reason) = close_error
        && buf.is_empty()
    {
        return Err(err(StatusCode::BAD_GATEWAY, "LOGS_FAILED", reason));
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

/// Fallback screenshot via a lease's active `agent-device` proxy (essential for real iPhones
/// when `StreamKind::Screenshot` is not supported natively by the agent).
pub async fn screenshot_via_agent_device(hub: &Arc<Hub>, lease: &LeaseRow) -> Result<Vec<u8>, ApiError> {
    let rpc = json!({
        "jsonrpc": "2.0",
        "id": "farm-screenshot",
        "method": "agent_device.command",
        "params": {
            "command": "screenshot",
            "positionals": [],
            "flags": {}
        }
    });
    let body_bytes = serde_json::to_vec(&rpc)
        .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", e.to_string()))?;
    let req = Request::builder()
        .method(Method::POST)
        .uri("/rpc")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body_bytes))
        .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", e.to_string()))?;
    let resp = forward_to_lease_proxy(
        hub,
        lease,
        "rpc",
        req,
        None,
        &format!("/v1/leases/{}/agent-device", lease.id),
    )
    .await?;
    if !resp.status().is_success() {
        return Err(err(
            StatusCode::BAD_GATEWAY,
            "SCREENSHOT_FAILED",
            format!("agent-device screenshot returned {}", resp.status()),
        ));
    }
    let raw = axum::body::to_bytes(resp.into_body(), MAX_FRAME_BYTES)
        .await
        .map_err(|e| err(StatusCode::BAD_GATEWAY, "SCREENSHOT_FAILED", e.to_string()))?;
    let val: Value =
        serde_json::from_slice(&raw).map_err(|e| err(StatusCode::BAD_GATEWAY, "SCREENSHOT_FAILED", e.to_string()))?;

    let result = val.get("result").unwrap_or(&val);
    if let Some(b64) = find_base64_image(result)
        && let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(b64.trim())
        && !decoded.is_empty()
    {
        return Ok(decoded);
    }
    if let Some(artifact_path) = find_artifact_path(result) {
        let rest_full = artifact_path
            .trim_start_matches('/')
            .trim_start_matches("agent-device/");
        let (rest_path, rest_uri) = match rest_full.split_once('?') {
            Some((p, q)) => (p, format!("/{p}?{q}")),
            None => (rest_full, format!("/{rest_full}")),
        };
        let get_req = Request::builder()
            .method(Method::GET)
            .uri(rest_uri)
            .body(Body::empty())
            .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", e.to_string()))?;
        let art_resp = forward_to_lease_proxy(
            hub,
            lease,
            rest_path,
            get_req,
            None,
            &format!("/v1/leases/{}/agent-device", lease.id),
        )
        .await?;
        if art_resp.status().is_success() {
            let bytes = axum::body::to_bytes(art_resp.into_body(), MAX_FRAME_BYTES)
                .await
                .map_err(|e| err(StatusCode::BAD_GATEWAY, "SCREENSHOT_FAILED", e.to_string()))?;
            if !bytes.is_empty() {
                return Ok(bytes.to_vec());
            }
        }
    }
    Err(err(
        StatusCode::BAD_GATEWAY,
        "SCREENSHOT_FAILED",
        "agent-device screenshot response did not contain image bytes or artifact link",
    ))
}

fn find_base64_image(v: &Value) -> Option<&str> {
    let obj = v.as_object()?;
    for key in ["imageBase64", "base64", "png", "image", "data"] {
        if let Some(s) = obj.get(key).and_then(Value::as_str) {
            let clean = s
                .strip_prefix("data:image/png;base64,")
                .or_else(|| s.strip_prefix("data:image/jpeg;base64,"))
                .unwrap_or(s);
            if clean.len() > 32 {
                return Some(clean);
            }
        }
    }
    if let Some(data) = obj.get("data") {
        return find_base64_image(data);
    }
    None
}

fn safe_artifact_id(raw: &str) -> Option<&str> {
    let id = raw.trim();
    if id.is_empty()
        || id.contains('/')
        || id.contains('\\')
        || id.contains("..")
        || id.contains('?')
        || id.contains('#')
        || id.chars().any(char::is_whitespace)
    {
        return None;
    }
    Some(id)
}

fn find_artifact_path(v: &Value) -> Option<String> {
    let obj = v.as_object()?;
    for key in ["artifactUrl", "url", "downloadPath", "artifactPath"] {
        if let Some(s) = obj.get(key).and_then(Value::as_str)
            && let Some(idx) = s.find("/artifacts/")
        {
            return Some(s[idx..].to_string());
        }
    }
    if let Some(id) = obj.get("artifactId").and_then(Value::as_str).and_then(safe_artifact_id) {
        return Some(format!("/artifacts/{id}"));
    }
    if let Some(artifacts) = obj.get("artifacts").and_then(Value::as_array) {
        for item in artifacts {
            if let Some(p) = find_artifact_path(item) {
                return Some(p);
            }
            if let Some(id) = item
                .get("artifactId")
                .or_else(|| item.get("id"))
                .and_then(Value::as_str)
                .and_then(safe_artifact_id)
            {
                return Some(format!("/artifacts/{id}"));
            }
        }
    }
    if let Some(data) = obj.get("data") {
        return find_artifact_path(data);
    }
    None
}

/// Returns `true` when `bytes` begins with the 8-byte PNG signature.
pub fn is_png(bytes: &[u8]) -> bool {
    bytes.starts_with(b"\x89PNG\r\n\x1a\n")
}

/// Sniff JPEG vs PNG content type from image magic bytes.
pub fn sniff_image_content_type(bytes: &[u8]) -> &'static str {
    if bytes.starts_with(&[0xff, 0xd8]) {
        "image/jpeg"
    } else {
        "image/png"
    }
}

/// Format an image response with accurate `Content-Type` and `Cache-Control: no-store`.
pub fn image_response(bytes: Vec<u8>) -> Response {
    let ctype = sniff_image_content_type(&bytes);
    (
        [(header::CONTENT_TYPE, ctype), (header::CACHE_CONTROL, "no-store")],
        bytes,
    )
        .into_response()
}

/// Encode a `serve-sim` tag-7 end chunk: `[u32 BE len][7u8][{"reason":"..."}]`.
pub fn encode_avcc_end_frame(reason: &str) -> Vec<u8> {
    let payload = json!({ "reason": reason }).to_string();
    let total_len = 1 + payload.len();
    let mut out = Vec::with_capacity(4 + total_len);
    out.extend_from_slice(&(total_len as u32).to_be_bytes());
    out.push(7u8);
    out.extend_from_slice(payload.as_bytes());
    out
}

/// Stream framed AVCC video from `StreamKind::Video` to an HTTP client, emitting a `serve-sim`
/// tag-7 end chunk if the lease ends while streaming.
pub async fn serve_avcc_stream(hub: &Arc<Hub>, lease: &LeaseRow) -> Result<Response, ApiError> {
    let ws = hub
        .open_stream(
            &lease.device_id,
            StreamKind::Video {
                lease_id: lease.id.clone(),
            },
        )
        .await
        .map_err(|e| err(StatusCode::BAD_GATEWAY, "STREAM_UNAVAILABLE", e.to_string()))?;
    let mut cancel_rx = hub.stream_cancel_rx(&lease.id).await;
    let (tx, rx) = mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(32);

    tokio::spawn(async move {
        let (_, mut agent_rx) = ws.split();
        loop {
            tokio::select! {
                changed = cancel_rx.changed() => {
                    let reason = if changed.is_ok() {
                        cancel_rx.borrow().clone().unwrap_or_else(|| "ended".into())
                    } else {
                        "ended".into()
                    };
                    let _ = tx.send(Ok(axum::body::Bytes::from(encode_avcc_end_frame(&reason)))).await;
                    break;
                }
                msg = agent_rx.next() => {
                    match msg {
                        Some(Ok(Message::Binary(b))) => {
                            if tx.send(Ok(b)).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                        Some(Ok(_)) => {}
                    }
                }
            }
        }
    });

    let stream = futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) });
    let mut resp = Body::from_stream(stream).into_response();
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    Ok(resp)
}

/// Stream length-prefixed JPEG frames from `StreamKind::Mjpeg` as HTTP
/// `multipart/x-mixed-replace; boundary=frame`.
pub async fn serve_mjpeg_stream(hub: &Arc<Hub>, lease: &LeaseRow) -> Result<Response, ApiError> {
    let ws = hub
        .open_stream(
            &lease.device_id,
            StreamKind::Mjpeg {
                lease_id: lease.id.clone(),
            },
        )
        .await
        .map_err(|e| err(StatusCode::BAD_GATEWAY, "STREAM_UNAVAILABLE", e.to_string()))?;
    let mut cancel_rx = hub.stream_cancel_rx(&lease.id).await;
    let (tx, rx) = mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(16);

    tokio::spawn(async move {
        let (_, mut agent_rx) = ws.split();
        let mut buf = Vec::<u8>::new();
        loop {
            tokio::select! {
                _ = cancel_rx.changed() => break,
                msg = agent_rx.next() => {
                    match msg {
                        Some(Ok(Message::Binary(b))) => {
                            buf.extend_from_slice(&b);
                            while let Some(frame) = take_len_prefixed(&mut buf) {
                                let ctype = sniff_image_content_type(&frame);
                                let header = format!(
                                    "--frame\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\n\r\n",
                                    frame.len()
                                );
                                let mut part = Vec::with_capacity(header.len() + frame.len() + 2);
                                part.extend_from_slice(header.as_bytes());
                                part.extend_from_slice(&frame);
                                part.extend_from_slice(b"\r\n");
                                if tx.send(Ok(axum::body::Bytes::from(part))).await.is_err() {
                                    return;
                                }
                            }
                            if buf.len() > MAX_FRAME_BYTES + 4 {
                                break;
                            }
                        }
                        Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                        Some(Ok(_)) => {}
                    }
                }
            }
        }
    });

    let stream = futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) });
    let mut resp = Body::from_stream(stream).into_response();
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("multipart/x-mixed-replace; boundary=frame"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(resp)
}

/// Bridge a client WebSocket (`WS /v1/leases/{id}/input`) to the agent's `StreamKind::Input`
/// stream using length-prefixed `[u32 BE len][payload]` framing. Closes the client WebSocket
/// with code `4001` when the lease ends.
pub async fn bridge_input_ws(hub: Arc<Hub>, lease: LeaseRow, mut client_ws: WebSocket) {
    let agent_ws = match hub
        .open_stream(
            &lease.device_id,
            StreamKind::Input {
                lease_id: lease.id.clone(),
            },
        )
        .await
    {
        Ok(ws) => ws,
        Err(e) => {
            let _ = client_ws
                .send(Message::Close(Some(CloseFrame {
                    code: 1011,
                    reason: e.to_string().into(),
                })))
                .await;
            return;
        }
    };
    let mut cancel_rx = hub.stream_cancel_rx(&lease.id).await;
    let (mut client_tx, mut client_rx) = client_ws.split();
    let (mut agent_tx, mut agent_rx) = agent_ws.split();
    let mut agent_buf = Vec::<u8>::new();

    loop {
        tokio::select! {
            changed = cancel_rx.changed() => {
                let reason = if changed.is_ok() {
                    cancel_rx.borrow().clone().unwrap_or_else(|| "lease ended".into())
                } else {
                    "lease ended".into()
                };
                let _ = client_tx
                    .send(Message::Close(Some(CloseFrame {
                        code: 4001,
                        reason: reason.into(),
                    })))
                    .await;
                let _ = agent_tx.send(Message::Close(None)).await;
                break;
            }
            cmsg = client_rx.next() => {
                match cmsg {
                    Some(Ok(Message::Binary(b))) => {
                        let framed = encode_len_prefixed(&b);
                        if agent_tx.send(Message::Binary(framed.into())).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Text(t))) => {
                        let framed = encode_len_prefixed(t.as_bytes());
                        if agent_tx.send(Message::Binary(framed.into())).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        let _ = agent_tx.send(Message::Close(None)).await;
                        break;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
            amsg = agent_rx.next() => {
                match amsg {
                    Some(Ok(Message::Binary(b))) => {
                        agent_buf.extend_from_slice(&b);
                        while let Some(frame) = take_len_prefixed(&mut agent_buf) {
                            if client_tx.send(Message::Binary(frame.into())).await.is_err() {
                                return;
                            }
                        }
                        if agent_buf.len() > MAX_FRAME_BYTES + 4 {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        let _ = client_tx.send(Message::Close(None)).await;
                        break;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
        }
    }
}

fn encode_len_prefixed(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn take_len_prefixed(buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    if buf.len() < 4 {
        return None;
    }
    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if len > MAX_FRAME_BYTES || buf.len() < 4 + len {
        return None;
    }
    let frame = buf[4..4 + len].to_vec();
    buf.drain(..4 + len);
    Some(frame)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ios_udid_heuristic_distinguishes_uuids_and_vphone_names() {
        assert!(looks_like_ios_udid("11111111-2222-4333-8444-555555555555"));
        assert!(looks_like_ios_udid("00008030-000E441C0A98802E"));
        assert!(looks_like_ios_udid("0123456789abcdef0123456789abcdef01234567"));
        assert!(!looks_like_ios_udid("vphone-1"));
        assert!(!looks_like_ios_udid("ip16-ios272"));
        assert!(!looks_like_ios_udid("short-1234"));
        assert!(!looks_like_ios_udid(""));
    }

    #[test]
    fn checked_rpc_version_and_protocol_header_checks() {
        assert!(!agent_device_supports_checked_rpc(None));
        assert!(!agent_device_supports_checked_rpc(Some("")));
        assert!(!agent_device_supports_checked_rpc(Some("0.21.44")));
        assert!(!agent_device_supports_checked_rpc(Some("0.21.45")));
        assert!(agent_device_supports_checked_rpc(Some("0.21.46")));
        assert!(agent_device_supports_checked_rpc(Some("0.21.47")));
        assert!(agent_device_supports_checked_rpc(Some("agent-device 0.22.0")));
        assert!(agent_device_supports_checked_rpc(Some("1.0.0")));

        let empty = HeaderMap::new();
        assert!(validate_rpc_protocol_header(&empty).is_ok());

        let mut ok = HeaderMap::new();
        ok.insert("x-agent-device-rpc-protocol", HeaderValue::from_static("3"));
        assert!(validate_rpc_protocol_header(&ok).is_ok());

        let mut bad = HeaderMap::new();
        bad.insert("x-agent-device-rpc-protocol", HeaderValue::from_static("2"));
        let e = validate_rpc_protocol_header(&bad).unwrap_err();
        assert_eq!(e.status, StatusCode::BAD_REQUEST);
        assert_eq!(e.code, "UNSUPPORTED_RPC_PROTOCOL");
    }

    #[test]
    fn rewrite_preflight_strips_internal_proxy_auth_headers() {
        let raw = json!({
            "uploadId": "up-42",
            "upload": {
                "url": "http://127.0.0.1:4801/agent-device/upload/direct/up-42?sig=xyz",
                "headers": {
                    "Authorization": "Bearer internal-proxy-secret",
                    "x-agent-device-token": "internal-proxy-secret",
                    "X-Auth-Token": "internal-proxy-secret",
                    "content-type": "application/octet-stream",
                    "x-upload-id": "up-42"
                }
            }
        });
        let out: Value = serde_json::from_slice(&rewrite_preflight_upload_url(
            &serde_json::to_vec(&raw).unwrap(),
            "https://farm.example.com/",
            "/v1/agent-device",
        ))
        .unwrap();
        assert_eq!(
            out["upload"]["url"],
            "https://farm.example.com/v1/agent-device/upload/direct/up-42?sig=xyz"
        );
        let hdrs = out["upload"]["headers"].as_object().unwrap();
        assert!(!hdrs.contains_key("Authorization"));
        assert!(!hdrs.contains_key("x-agent-device-token"));
        assert!(!hdrs.contains_key("X-Auth-Token"));
        assert_eq!(
            hdrs.get("content-type").and_then(Value::as_str),
            Some("application/octet-stream")
        );
        assert_eq!(hdrs.get("x-upload-id").and_then(Value::as_str), Some("up-42"));
        assert!(!out.to_string().contains("internal-proxy-secret"));
    }

    #[test]
    fn screenshot_extractors_handle_image_base64_and_artifact_id() {
        let payload = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk";
        let v1 = json!({ "data": { "imageBase64": format!("data:image/png;base64,{payload}") } });
        assert_eq!(find_base64_image(&v1), Some(payload));

        let v2 = json!({ "data": { "artifactId": "art-789" } });
        assert_eq!(find_artifact_path(&v2).as_deref(), Some("/artifacts/art-789"));

        let v3 = json!({ "artifacts": [{ "id": "shot-01" }] });
        assert_eq!(find_artifact_path(&v3).as_deref(), Some("/artifacts/shot-01"));

        let traversal = json!({ "artifactId": "../etc/passwd" });
        assert_eq!(find_artifact_path(&traversal), None);

        assert_eq!(sniff_image_content_type(&[0xff, 0xd8, 0xff, 0xe0]), "image/jpeg");
        assert_eq!(sniff_image_content_type(b"\x89PNG\r\n\x1a\n"), "image/png");
    }
}

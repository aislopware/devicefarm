//! Lease-scoped media streams (AVCC video, MJPEG, interactive WS input),
//! screenshot capture (with `agent-device` fallback), and `agent-device` HTTP proxy forwarding.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use axum::http::{HeaderValue, Method, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::agents::pump;
use super::api::{ApiError, err};
use super::{Hub, LeaseRow};
use crate::proto::{DeviceKind, Platform, StreamKind};

/// Max JSON-RPC request size accepted by `agent-device` proxy endpoints (64 MiB).
pub const MAX_RPC_BYTES: usize = 64 << 20;
const MAX_FRAME_BYTES: usize = 16 << 20;
const MAX_PREFLIGHT_RESP_BYTES: usize = 1 << 20;

/// Build the `adpolicy::Pin` for a lease's target device.
pub async fn pin_for_lease(hub: &Hub, lease: &LeaseRow) -> Result<super::adpolicy::Pin, ApiError> {
    let devs = hub.devices.read().await;
    let d = devs
        .get(&lease.device_id)
        .ok_or_else(|| err(StatusCode::GONE, "DEVICE_GONE", "device is gone"))?;
    Ok(super::adpolicy::Pin {
        platform: d.info.platform,
        udid_or_serial: match (d.info.platform, d.info.kind) {
            (Platform::Ios, DeviceKind::Virtual) => d
                .info
                .props
                .get("udid")
                .cloned()
                .or_else(|| Some(d.info.serial.clone())),
            _ => Some(d.info.serial.clone()),
        },
        name: d.info.name.clone(),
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
    let path = if rest.is_empty() {
        format!("/agent-device{q}")
    } else {
        format!("/agent-device/{rest}{q}")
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
/// through the hub's external URL and mount prefix.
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
    let Some(orig_url) = upload_obj.get("url").and_then(Value::as_str) else {
        return raw.to_vec();
    };
    let query = orig_url.split_once('?').map_or("", |(_, q)| q);
    let id_from_url = orig_url
        .split('?')
        .next()
        .and_then(|p| p.rsplit("/upload/direct/").next())
        .filter(|s| !s.is_empty() && !s.contains("://"));
    let Some(uid) = upload_id.as_deref().or(id_from_url) else {
        return raw.to_vec();
    };
    let base = public_base.trim_end_matches('/');
    let prefix = mount_prefix.trim_end_matches('/');
    let new_url = if query.is_empty() {
        format!("{base}{prefix}/upload/direct/{uid}")
    } else {
        format!("{base}{prefix}/upload/direct/{uid}?{query}")
    };
    upload_obj.insert("url".into(), Value::String(new_url));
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
    tokio::time::timeout(Duration::from_secs(20), read).await.map_err(|_| {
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
        let rest = artifact_path
            .trim_start_matches('/')
            .trim_start_matches("agent-device/");
        let get_req = Request::builder()
            .method(Method::GET)
            .uri(format!("/{rest}"))
            .body(Body::empty())
            .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", e.to_string()))?;
        let art_resp = forward_to_lease_proxy(
            hub,
            lease,
            rest,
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
    for key in ["base64", "png", "image", "data"] {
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

fn find_artifact_path(v: &Value) -> Option<&str> {
    let obj = v.as_object()?;
    for key in ["artifactUrl", "url", "downloadPath", "artifactPath"] {
        if let Some(s) = obj.get(key).and_then(Value::as_str)
            && s.contains("/artifacts/")
        {
            return Some(s.find("/artifacts/").map_or(s, |idx| &s[idx..]));
        }
    }
    if let Some(artifacts) = obj.get("artifacts").and_then(Value::as_array) {
        for item in artifacts {
            if let Some(p) = find_artifact_path(item) {
                return Some(p);
            }
            if let Some(id) = item
                .get("id")
                .or_else(|| item.get("artifactId"))
                .and_then(Value::as_str)
            {
                let _ = id;
            }
        }
    }
    if let Some(data) = obj.get("data") {
        return find_artifact_path(data);
    }
    None
}

/// Format an image response with accurate `Content-Type` and `Cache-Control: no-store`.
pub fn image_response(bytes: Vec<u8>) -> Response {
    let ctype = if bytes.starts_with(&[0xff, 0xd8]) {
        "image/jpeg"
    } else {
        "image/png"
    };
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
                                let header = format!(
                                    "--frame\r\nContent-Type: image/jpeg\r\nContent-Length: {}\r\n\r\n",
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

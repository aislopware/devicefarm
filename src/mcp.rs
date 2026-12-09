//! Slim stdio Model Context Protocol (MCP `2025-11-25`) JSON-RPC 2.0 server (`farm mcp`).
//!
//! Exposes 6 core device-farm tools (`list_devices`, `lease_device`, `release_device`,
//! `screenshot_device`, `agent_device`, `run_on_device`) with minimal schema overhead.
//! Executes requests concurrently over stdio, supports `notifications/cancelled` and
//! `notifications/progress`, auto-renews MCP-held leases every 1/3 TTL, and releases
//! all held leases (plus disconnects bridged ADB targets) on stdin EOF or signal.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::Duration;

use base64::Engine as _;
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use crate::agent::runner::{CommandRunner, RealRunner};
use crate::api::FarmClient;
use crate::passthrough::{
    disconnect_adb, ensure_adb_connected, is_bridge_adb_target, run_ad_captured, run_adb_captured, run_simctl_captured,
};
use crate::proto::{DeviceKind, DeviceView, DriverKind, LeaseMode, LeaseRequest, LeaseView, Platform};
use crate::util::{is_loopback_url, now};

const PROTOCOL_VERSION_LATEST: &str = "2025-11-25";
const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

const VALID_LOG_LEVELS: &[&str] = &[
    "debug",
    "info",
    "notice",
    "warning",
    "error",
    "critical",
    "alert",
    "emergency",
];

const AD_RPC_BLOCKED_COMMANDS: &[&str] = &[
    "connect",
    "disconnect",
    "daemon",
    "proxy",
    "serve",
    "doctor",
    "setup",
    "upgrade",
];

#[derive(Clone, Debug)]
struct HeldLease {
    lease: LeaseView,
    ttl_minutes: u32,
    last_renewed: i64,
}

struct InFlightEntry {
    cancelled: Arc<AtomicBool>,
    abort: Option<AbortHandle>,
}

/// Shared state for an MCP session (safe to clone across concurrent JSON-RPC request tasks).
#[derive(Clone)]
pub struct McpState {
    client: FarmClient,
    runner: Arc<dyn CommandRunner>,
    held: Arc<StdMutex<HashMap<String, HeldLease>>>,
    initialized: Arc<AtomicBool>,
    log_level: Arc<StdMutex<String>>,
    outbound: Option<mpsc::UnboundedSender<Value>>,
    in_flight: Arc<StdMutex<HashMap<String, InFlightEntry>>>,
}

impl McpState {
    pub fn new(client: FarmClient) -> Self {
        Self::with_runner(client, Arc::new(RealRunner))
    }

    pub fn with_runner(client: FarmClient, runner: Arc<dyn CommandRunner>) -> Self {
        Self::with_runner_and_outbound(client, runner, None)
    }

    fn with_runner_and_outbound(
        client: FarmClient,
        runner: Arc<dyn CommandRunner>,
        outbound: Option<mpsc::UnboundedSender<Value>>,
    ) -> Self {
        Self {
            client,
            runner,
            held: Arc::new(StdMutex::new(HashMap::new())),
            initialized: Arc::new(AtomicBool::new(false)),
            log_level: Arc::new(StdMutex::new("info".to_string())),
            outbound,
            in_flight: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    pub fn held_lease_ids(&self) -> impl Future<Output = Vec<String>> {
        std::future::ready(self.held_lease_ids_sync())
    }

    fn held_lease_ids_sync(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        ids.sort();
        ids
    }

    fn track_lease(&self, lease: LeaseView) {
        let ttl_minutes = ((lease.expires_at - lease.created_at).max(60) / 60) as u32;
        let id = lease.id.clone();
        self.held.lock().unwrap_or_else(PoisonError::into_inner).insert(
            id,
            HeldLease {
                lease,
                ttl_minutes,
                last_renewed: now(),
            },
        );
    }

    fn get_held_lease(&self, lease_id: &str) -> Option<HeldLease> {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(lease_id)
            .cloned()
    }

    fn untrack_lease(&self, lease_id: &str) -> Option<HeldLease> {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(lease_id)
    }

    fn held_snapshot(&self) -> Vec<HeldLease> {
        let mut entries: Vec<HeldLease> = self
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        entries.sort_by(|a, b| a.lease.id.cmp(&b.lease.id));
        entries
    }

    fn take_all_held(&self) -> Vec<HeldLease> {
        let mut map = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        map.drain().map(|(_, v)| v).collect()
    }

    fn set_log_level(&self, level: &str) {
        let mut guard = self.log_level.lock().unwrap_or_else(PoisonError::into_inner);
        guard.clear();
        guard.push_str(level);
    }

    fn emit_progress(&self, token: Option<&Value>, progress: u64, total: Option<u64>, message: &str) {
        let Some(tx) = &self.outbound else {
            return;
        };
        let Some(tok) = token.filter(|v| !v.is_null()) else {
            return;
        };
        let mut params = json!({
            "progressToken": tok,
            "progress": progress,
            "message": message,
        });
        if let Some(t) = total
            && let Some(obj) = params.as_object_mut()
        {
            obj.insert("total".into(), json!(t));
        }
        let _ = tx.send(json!({
            "jsonrpc": "2.0",
            "method": "notifications/progress",
            "params": params,
        }));
    }

    fn begin_in_flight(&self, id_key: String) -> Arc<AtomicBool> {
        let cancelled = Arc::new(AtomicBool::new(false));
        let entry = InFlightEntry {
            cancelled: cancelled.clone(),
            abort: None,
        };
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id_key, entry);
        cancelled
    }

    fn attach_in_flight_abort(&self, id_key: &str, cancelled: &Arc<AtomicBool>, abort: AbortHandle) {
        let mut map = self.in_flight.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = map.get_mut(id_key)
            && Arc::ptr_eq(&entry.cancelled, cancelled)
        {
            if entry.cancelled.load(Ordering::SeqCst) {
                abort.abort();
                map.remove(id_key);
            } else {
                entry.abort = Some(abort);
            }
        } else if cancelled.load(Ordering::SeqCst) {
            abort.abort();
        }
    }

    fn finish_in_flight(&self, id_key: &str, cancelled: &Arc<AtomicBool>) {
        let mut map = self.in_flight.lock().unwrap_or_else(PoisonError::into_inner);
        if map
            .get(id_key)
            .is_some_and(|entry| Arc::ptr_eq(&entry.cancelled, cancelled))
        {
            map.remove(id_key);
        }
    }

    fn cancel_request(&self, request_id: &Value) {
        let key = canonical_id_key(request_id);
        let removed = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&key);
        if let Some(entry) = removed {
            entry.cancelled.store(true, Ordering::SeqCst);
            if let Some(handle) = entry.abort {
                handle.abort();
            }
        }
    }

    fn abort_all_in_flight(&self) {
        let entries: Vec<InFlightEntry> = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
            .map(|(_, v)| v)
            .collect();
        for entry in entries {
            entry.cancelled.store(true, Ordering::SeqCst);
            if let Some(handle) = entry.abort {
                handle.abort();
            }
        }
    }

    async fn disconnect_lease_adb(&self, lease: &LeaseView) {
        if lease.platform == Platform::Android
            && let Some(addr) = lease.access.as_ref().and_then(|a| a.adb.as_deref())
            && is_bridge_adb_target(addr)
        {
            disconnect_adb(self.runner.as_ref(), addr).await;
        }
    }

    /// Best-effort release of every active lease acquired during this MCP session,
    /// including `adb disconnect` for bridged Android targets.
    pub async fn release_all(&self) {
        let entries = self.take_all_held();
        for entry in entries {
            if let Err(e) = self.client.release_lease(&entry.lease.id, false).await {
                tracing::warn!(lease_id = %entry.lease.id, "mcp release on shutdown failed: {e}");
            }
            self.disconnect_lease_adb(&entry.lease).await;
        }
    }
}

fn due_for_renewal(held: &StdMutex<HashMap<String, HeldLease>>, now_ts: i64) -> Vec<(String, u32)> {
    held.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter_map(|(id, h)| {
            let interval = (i64::from(h.ttl_minutes.max(3)) * 60) / 3;
            (now_ts - h.last_renewed >= interval).then(|| (id.clone(), h.ttl_minutes))
        })
        .collect()
}

fn canonical_id_key(id: &Value) -> String {
    serde_json::to_string(id).unwrap_or_else(|_| id.to_string())
}

fn negotiate_protocol_version(requested: Option<&str>) -> &'static str {
    if let Some(req) = requested {
        for &ver in SUPPORTED_PROTOCOL_VERSIONS {
            if ver == req {
                return ver;
            }
        }
    }
    PROTOCOL_VERSION_LATEST
}

fn rpc_ok(id: &Value, result: &Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

fn rpc_err(id: &Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into(),
        }
    })
}

fn tool_structured(payload: &Value, is_error: bool) -> Value {
    let text = serde_json::to_string_pretty(payload).unwrap_or_else(|_| payload.to_string());
    json!({
        "content": [{ "type": "text", "text": text }],
        "structuredContent": payload,
        "isError": is_error,
    })
}

fn tool_text_ok(payload: &Value) -> Value {
    tool_structured(payload, false)
}

fn tool_text_err(message: impl Into<String>) -> Value {
    json!({
        "content": [{ "type": "text", "text": message.into() }],
        "isError": true,
    })
}

fn annotations_read_only() -> Value {
    json!({
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
        "openWorldHint": false,
    })
}

#[derive(Clone, Copy)]
enum MutationKind {
    Create,
    DeviceAction,
    Release,
    Exec,
}

fn annotations_mutating(kind: MutationKind) -> Value {
    let (destructive, idempotent, open_world) = match kind {
        MutationKind::Create => (false, false, false),
        MutationKind::DeviceAction => (false, false, true),
        MutationKind::Release => (true, true, false),
        MutationKind::Exec => (true, false, true),
    };
    json!({
        "readOnlyHint": false,
        "destructiveHint": destructive,
        "idempotentHint": idempotent,
        "openWorldHint": open_world,
    })
}

fn tool_def(name: &str, description: &str, annotations: Value, input_schema: Value) -> Value {
    let mut obj = Map::new();
    obj.insert("name".into(), Value::String(name.to_string()));
    obj.insert("description".into(), Value::String(description.to_string()));
    obj.insert("inputSchema".into(), input_schema);
    obj.insert("annotations".into(), annotations);
    Value::Object(obj)
}

fn tool_definitions() -> Value {
    Value::Array(vec![
        tool_def(
            "list_devices",
            "List Android/iOS devices and active MCP leases.",
            annotations_read_only(),
            json!({
                "type": "object",
                "properties": {
                    "platform": { "type": "string", "enum": ["android", "ios"] },
                    "kind": { "type": "string", "enum": ["real", "virtual"] },
                    "free_only": { "type": "boolean" }
                }
            }),
        ),
        tool_def(
            "lease_device",
            "Lease a device exclusively (auto-renews, releases on close; agent_device defaults true).",
            annotations_mutating(MutationKind::Create),
            json!({
                "type": "object",
                "properties": {
                    "platform": { "type": "string", "enum": ["android", "ios"] },
                    "kind": { "type": "string", "enum": ["real", "virtual"] },
                    "driver": { "type": "string", "enum": ["android-usb", "android-emulator", "ios-physical", "ios-simulator", "vphone"] },
                    "device": { "type": "string" },
                    "model": { "type": "string" },
                    "os": { "type": "string" },
                    "minutes": { "type": "integer" },
                    "wait": { "type": "integer" },
                    "exclude_devices": { "type": "array", "items": { "type": "string" } },
                    "agent_device": { "type": "boolean" }
                }
            }),
        ),
        tool_def(
            "release_device",
            "Release a lease (default: single held lease, or 'all') and disconnect ADB.",
            annotations_mutating(MutationKind::Release),
            json!({
                "type": "object",
                "properties": {
                    "lease_id": { "type": "string" },
                    "stop": { "type": "boolean" }
                }
            }),
        ),
        tool_def(
            "screenshot_device",
            "Capture a device screenshot as an inline image (default: single held lease).",
            annotations_read_only(),
            json!({
                "type": "object",
                "properties": {
                    "lease_id": { "type": "string" },
                    "device_id": { "type": "string" }
                }
            }),
        ),
        tool_def(
            "agent_device",
            "Drive UI over HTTP RPC (open, snapshot, tap, type, home, back, apps, install); no local agent-device CLI needed.",
            annotations_mutating(MutationKind::DeviceAction),
            json!({
                "type": "object",
                "properties": {
                    "lease_id": { "type": "string" },
                    "command": { "type": "string" },
                    "positionals": { "type": "array", "items": { "type": "string" } },
                    "flags": { "type": "object" }
                }
            }),
        ),
        tool_def(
            "run_on_device",
            "Run guarded adb, local simctl, or agent-device command on a leased device.",
            annotations_mutating(MutationKind::Exec),
            json!({
                "type": "object",
                "required": ["tool", "args"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "tool": { "type": "string", "enum": ["adb", "simctl", "agent-device"] },
                    "args": { "type": "array", "items": { "type": "string" } }
                }
            }),
        ),
    ])
}

enum ParsedLine {
    Ignore,
    Error(Value),
    Notification { method: String, params: Value },
    Request { id: Value, method: String, params: Value },
}

fn parse_rpc_line(line: &str) -> ParsedLine {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return ParsedLine::Ignore;
    }
    let val: Value = match serde_json::from_str(trimmed) {
        Ok(v) => v,
        Err(e) => return ParsedLine::Error(rpc_err(&Value::Null, -32700, format!("parse error: {e}"))),
    };
    let Some(obj) = val.as_object() else {
        return ParsedLine::Error(rpc_err(&Value::Null, -32600, "JSON-RPC request must be an object"));
    };
    let id_opt = obj.get("id").cloned();
    let Some(method) = obj.get("method").and_then(Value::as_str).map(str::to_string) else {
        return match id_opt {
            Some(id) => ParsedLine::Error(rpc_err(&id, -32600, "missing method")),
            None => ParsedLine::Ignore,
        };
    };
    let params = obj.get("params").cloned().unwrap_or_else(|| json!({}));
    match id_opt {
        Some(id) => ParsedLine::Request { id, method, params },
        None => ParsedLine::Notification { method, params },
    }
}

fn handle_notification(state: &McpState, method: &str, params: &Value) {
    match method {
        "notifications/initialized" => {
            state.initialized.store(true, Ordering::SeqCst);
        }
        "notifications/cancelled" => {
            if let Some(req_id) = params.get("requestId") {
                state.cancel_request(req_id);
            }
        }
        _ => {}
    }
}

/// Handle fast, non-I/O JSON-RPC methods inline; returns `None` for I/O-bound methods.
fn handle_sync_request(state: &McpState, id: &Value, method: &str, params: &Value) -> Option<Value> {
    match method {
        "initialize" => {
            state.initialized.store(true, Ordering::SeqCst);
            let requested = params.get("protocolVersion").and_then(Value::as_str);
            let version = negotiate_protocol_version(requested);
            Some(rpc_ok(
                id,
                &json!({
                    "protocolVersion": version,
                    "capabilities": {
                        "tools": { "listChanged": false },
                        "logging": {}
                    },
                    "serverInfo": {
                        "name": "farm",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "instructions": crate::setup::mcp_instructions()
                }),
            ))
        }
        "ping" => Some(rpc_ok(id, &json!({}))),
        "logging/setLevel" => {
            let Some(level) = params.get("level").and_then(Value::as_str) else {
                return Some(rpc_err(id, -32602, "logging/setLevel requires params.level"));
            };
            let normalized = level.trim().to_ascii_lowercase();
            if !VALID_LOG_LEVELS.contains(&normalized.as_str()) {
                return Some(rpc_err(
                    id,
                    -32602,
                    format!("invalid log level `{level}` (expected RFC 5424 severity)"),
                ));
            }
            state.set_log_level(&normalized);
            Some(rpc_ok(id, &json!({})))
        }
        "tools/list" => Some(rpc_ok(id, &json!({ "tools": tool_definitions() }))),
        _ => None,
    }
}

async fn dispatch_rpc_request(state: &McpState, id: &Value, method: &str, params: &Value) -> Value {
    if let Some(resp) = handle_sync_request(state, id, method, params) {
        return resp;
    }
    match method {
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return rpc_err(id, -32602, "tools/call requires params.name");
            };
            let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            let progress_token = params.pointer("/_meta/progressToken").cloned();
            let result = Box::pin(dispatch_tool(state, name, &args, progress_token.as_ref())).await;
            rpc_ok(id, &result)
        }
        other => rpc_err(id, -32601, format!("method not found: {other}")),
    }
}

/// Pure JSON-RPC 2.0 line handler (unit- and fuzz-testable without spawning stdio).
///
/// Returns `None` for blank lines or JSON-RPC notifications (requests without `id`).
pub async fn handle_rpc(state: &mut McpState, line: &str) -> Option<Value> {
    match parse_rpc_line(line) {
        ParsedLine::Ignore => None,
        ParsedLine::Error(err_val) => Some(err_val),
        ParsedLine::Notification { method, params } => {
            handle_notification(state, &method, &params);
            None
        }
        ParsedLine::Request { id, method, params } => {
            Some(Box::pin(dispatch_rpc_request(state, &id, &method, &params)).await)
        }
    }
}

async fn dispatch_tool(state: &McpState, name: &str, args: &Value, progress_token: Option<&Value>) -> Value {
    match name {
        "list_devices" => tool_list_devices(state, args).await,
        "lease_device" => tool_lease_device(state, args, progress_token).await,
        "release_device" => tool_release_device(state, args).await,
        "screenshot_device" => tool_screenshot_device(state, args).await,
        "agent_device" => tool_agent_device(state, args).await,
        "run_on_device" => tool_run_on_device(state, args).await,
        other => tool_text_err(format!("unknown tool: {other}")),
    }
}

fn resolve_lease_id(state: &McpState, args: &Value, tool_name: &str) -> Result<String, String> {
    if let Some(lid) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Ok(lid.to_string());
    }
    let held = state.held_lease_ids_sync();
    match held.as_slice() {
        [only] => Ok(only.clone()),
        [] => Err(format!(
            "{tool_name} requires `lease_id` (no active MCP lease; call `lease_device` first)"
        )),
        many => Err(format!(
            "{tool_name} requires `lease_id` (multiple active MCP leases: {})",
            many.join(", ")
        )),
    }
}

async fn run_with_progress<T, F>(
    state: &McpState,
    progress_token: Option<&Value>,
    start_msg: &str,
    tick_msg: &str,
    fut: F,
) -> T
where
    F: Future<Output = T>,
{
    state.emit_progress(progress_token, 0, Some(100), start_msg);
    if progress_token.is_none() || state.outbound.is_none() {
        return fut.await;
    }
    tokio::pin!(fut);
    let mut interval = tokio::time::interval(Duration::from_secs(3));
    interval.tick().await;
    let mut pct = 10_u64;
    loop {
        tokio::select! {
            res = &mut fut => return res,
            _ = interval.tick() => {
                state.emit_progress(progress_token, pct, Some(100), tick_msg);
                pct = (pct + 10).min(90);
            }
        }
    }
}

fn ad_state_dir(lease_id: &str) -> String {
    let safe: String = lease_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    std::env::temp_dir()
        .join(format!("farm-ad-{safe}"))
        .display()
        .to_string()
}

async fn lookup_device(state: &McpState, device_id: &str) -> Option<DeviceView> {
    state
        .client
        .devices()
        .await
        .ok()
        .and_then(|ds| ds.into_iter().find(|d| d.info.id == device_id))
}

struct AndroidAdbTarget {
    serial: String,
    adb_port: Option<u16>,
}

async fn resolve_android_adb_target(
    state: &McpState,
    lease: &LeaseView,
    dev: Option<&DeviceView>,
) -> Result<AndroidAdbTarget, String> {
    if lease.platform != Platform::Android {
        return Err("adb can only run on Android leases".into());
    }
    let serial = lease
        .access
        .as_ref()
        .and_then(|a| a.adb.as_deref().or(a.device_selector.as_deref()))
        .or_else(|| dev.map(|d| d.info.serial.as_str()))
        .unwrap_or(&lease.device_id)
        .to_string();
    let adb_port = if is_bridge_adb_target(&serial) {
        ensure_adb_connected(state.runner.as_ref(), &serial)
            .await
            .map_err(|e| format!("adb connect to bridge {serial} failed: {e:#}"))?;
        None
    } else if is_loopback_url(state.client.base_url()) {
        dev.and_then(|d| d.info.props.get("adb_server_port"))
            .and_then(|p| p.parse::<u16>().ok())
    } else {
        None
    };
    Ok(AndroidAdbTarget { serial, adb_port })
}

struct LocalSimctlTarget {
    udid: String,
    device_set: Option<String>,
}

fn resolve_local_simctl_target(
    state: &McpState,
    lease: &LeaseView,
    dev: Option<&DeviceView>,
) -> Result<LocalSimctlTarget, String> {
    if lease.platform != Platform::Ios {
        return Err("simctl can only run on iOS leases".into());
    }
    if !is_loopback_url(state.client.base_url()) {
        return Err(
            "simctl is only available on a local macOS hub (current hub is remote); use the `agent_device` tool instead"
                .into(),
        );
    }
    let driver = dev.and_then(|d| d.info.driver);
    if driver != Some(DriverKind::IosSimulator) {
        let drv_label = driver.map_or("unknown", DriverKind::as_str);
        return Err(format!(
            "simctl only supports local iOS Simulators (device `{}` has driver `{drv_label}`); use the `agent_device` tool instead",
            lease.device_id
        ));
    }
    let udid = lease
        .access
        .as_ref()
        .and_then(|a| a.device_selector.as_deref())
        .or_else(|| dev.map(|d| d.info.serial.as_str()))
        .unwrap_or(&lease.device_id)
        .to_string();
    let device_set = dev
        .and_then(|d| d.info.props.get("simctl_device_set"))
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Ok(LocalSimctlTarget { udid, device_set })
}

fn parse_u32_arg(args: &Value, key: &str) -> Option<u32> {
    args.get(key)
        .and_then(Value::as_u64)
        .map(|v| u32::try_from(v).unwrap_or(u32::MAX))
}

fn parse_string_vec_arg(args: &Value, key: &str) -> Vec<String> {
    args.get(key)
        .and_then(Value::as_array)
        .map_or_default(|arr| arr.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
}

// ---------------- Tool implementations ----------------

async fn tool_list_devices(state: &McpState, args: &Value) -> Value {
    let platform_filter = args.get("platform").and_then(Value::as_str);
    let kind_filter = if let Some(raw) = args.get("kind").and_then(Value::as_str) {
        let Some(k) = DeviceKind::parse(raw) else {
            return tool_text_err(format!("unknown kind `{raw}` (use real or virtual)"));
        };
        Some(k)
    } else {
        None
    };
    let driver_filter = if let Some(raw) = args.get("driver").and_then(Value::as_str) {
        let Some(d) = DriverKind::parse(raw) else {
            return tool_text_err(format!(
                "unknown driver `{raw}` (use android-usb, android-emulator, ios-physical, ios-simulator, vphone)"
            ));
        };
        Some(d)
    } else {
        None
    };
    let free_only = args.get("free_only").and_then(Value::as_bool).unwrap_or(false);

    let devices = match state.client.devices().await {
        Ok(mut d) => {
            if let Some(p) = platform_filter {
                d.retain(|dev| dev.info.platform.as_str().eq_ignore_ascii_case(p));
            }
            if let Some(k) = kind_filter {
                d.retain(|dev| dev.info.kind == k);
            }
            if let Some(drv) = driver_filter {
                d.retain(|dev| dev.info.driver == Some(drv));
            }
            if free_only {
                d.retain(|dev| dev.online && !dev.disabled && dev.lease_id.is_none());
            }
            d
        }
        Err(e) => return tool_text_err(format!("list_devices failed: {e}")),
    };
    let total = devices.len();
    let free = devices
        .iter()
        .filter(|d| d.online && !d.disabled && d.lease_id.is_none())
        .count();
    let leased = devices.iter().filter(|d| d.lease_id.is_some()).count();
    let offline = devices.iter().filter(|d| !d.online).count();
    tool_text_ok(&json!({
        "devices": devices,
        "held_lease_ids": state.held_lease_ids_sync(),
        "summary": {
            "total": total,
            "free": free,
            "leased": leased,
            "offline": offline,
        }
    }))
}

fn parse_lease_request(args: &Value) -> Result<LeaseRequest, String> {
    let s = |k: &str| {
        args.get(k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    };
    let platform = match s("platform") {
        Some(raw) => {
            let parsed =
                Platform::parse(&raw).ok_or_else(|| format!("unknown platform `{raw}` (use android or ios)"))?;
            Some(parsed.as_str().to_string())
        }
        None => None,
    };
    let kind = match s("kind") {
        Some(raw) => {
            let parsed =
                DeviceKind::parse(&raw).ok_or_else(|| format!("unknown kind `{raw}` (use real or virtual)"))?;
            Some(parsed.as_str().to_string())
        }
        None => None,
    };
    let mode = match s("mode") {
        Some(raw) => Some(LeaseMode::parse(&raw).ok_or_else(|| format!("unknown mode `{raw}` (use slim or full)"))?),
        None => None,
    };
    let mut requires = parse_string_vec_arg(args, "requires");
    if let Some(drv) = s("driver") {
        let parsed = DriverKind::parse(&drv).ok_or_else(|| {
            format!("unknown driver `{drv}` (use android-usb, android-emulator, ios-physical, ios-simulator, vphone)")
        })?;
        let drv_str = parsed.as_str().to_string();
        if !requires.iter().any(|r| r.eq_ignore_ascii_case(&drv_str)) {
            requires.push(drv_str);
        }
    }
    Ok(LeaseRequest {
        platform,
        kind,
        class: s("class"),
        model: s("model"),
        min_os: parse_u32_arg(args, "min_os"),
        os: s("os"),
        device: s("device"),
        minutes: parse_u32_arg(args, "minutes"),
        sticky: args.get("sticky").and_then(Value::as_bool),
        wait: parse_u32_arg(args, "wait"),
        purpose: s("purpose").or_else(|| Some("mcp".into())),
        agent_device: args.get("agent_device").and_then(Value::as_bool).unwrap_or(true),
        mode,
        except: parse_string_vec_arg(args, "except"),
        baseline: s("baseline"),
        image_tag: s("image_tag"),
        requires,
        ephemeral: args.get("ephemeral").and_then(Value::as_bool).unwrap_or(false),
        run_id: s("run_id"),
        label: s("label"),
        lease_id: s("lease_id"),
        requester: Some("mcp".into()),
        exclude_devices: parse_string_vec_arg(args, "exclude_devices"),
    })
}

async fn tool_lease_device(state: &McpState, args: &Value, progress_token: Option<&Value>) -> Value {
    let req = match parse_lease_request(args) {
        Ok(r) => r,
        Err(msg) => return tool_text_err(msg),
    };
    let idem_key = args
        .get("idempotency_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let res = run_with_progress(
        state,
        progress_token,
        "Requesting device lease from hub...",
        "Waiting for device allocation or boot...",
        state.client.create_lease(&req, idem_key),
    )
    .await;

    match res {
        Ok(lease) => {
            state.emit_progress(
                progress_token,
                100,
                Some(100),
                &format!("Acquired lease {} on {}", lease.id, lease.device_id),
            );
            state.track_lease(lease.clone());
            tool_text_ok(&serde_json::to_value(&lease).unwrap_or_else(|_| json!({})))
        }
        Err(e) => {
            let defaulted_ad = args.get("agent_device").is_none();
            if defaulted_ad && e.message.to_ascii_lowercase().contains("agent-device") {
                tool_text_err(format!(
                    "lease_device failed: {e} (hint: retry with agent_device=false if the target host does not have agent-device configured)"
                ))
            } else {
                tool_text_err(format!("lease_device failed: {e}"))
            }
        }
    }
}

async fn tool_release_device(state: &McpState, args: &Value) -> Value {
    let lease_id = match resolve_lease_id(state, args, "release_device") {
        Ok(id) => id,
        Err(msg) => return tool_text_err(msg),
    };
    let stop = args.get("stop").and_then(Value::as_bool).unwrap_or(false);
    if lease_id == "all" {
        let entries = state.held_snapshot();
        let mut released = Vec::new();
        let mut failed = Vec::new();
        for entry in entries {
            let id = entry.lease.id.clone();
            match state.client.release_lease(&id, stop).await {
                Err(e) if !e.is_not_found() && !e.is_gone() => {
                    failed.push(json!({ "lease_id": id, "error": e.to_string() }));
                }
                _ => {
                    let _ = state.untrack_lease(&id);
                    state.disconnect_lease_adb(&entry.lease).await;
                    released.push(id);
                }
            }
        }
        let is_error = !failed.is_empty();
        return tool_structured(
            &json!({
                "ok": !is_error,
                "released": released,
                "failed": failed,
            }),
            is_error,
        );
    }

    let lease_for_adb = match state.get_held_lease(&lease_id) {
        Some(h) => Some(h.lease),
        None => state.client.get_lease(&lease_id).await.ok(),
    };
    match state.client.release_lease(&lease_id, stop).await {
        Ok(()) => {
            let _ = state.untrack_lease(&lease_id);
            if let Some(l) = lease_for_adb {
                state.disconnect_lease_adb(&l).await;
            }
            tool_text_ok(&json!({ "ok": true, "lease_id": lease_id }))
        }
        Err(e) => tool_text_err(format!("release_device failed: {e}")),
    }
}

async fn tool_screenshot_device(state: &McpState, args: &Value) -> Value {
    let device_id_arg = args
        .get("device_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let lease_id_opt = if device_id_arg.is_some() && args.get("lease_id").is_none() {
        None
    } else {
        match resolve_lease_id(state, args, "screenshot_device") {
            Ok(id) => Some(id),
            Err(msg) => return tool_text_err(msg),
        }
    };

    let bytes_res = if let Some(lid) = lease_id_opt.as_deref() {
        state.client.lease_screenshot(lid).await
    } else if let Some(did) = device_id_arg {
        state.client.screenshot(did).await
    } else {
        return tool_text_err("screenshot_device requires `lease_id` or `device_id`");
    };

    match bytes_res {
        Ok(bytes) => {
            let resolved_device_id = if let Some(d) = device_id_arg {
                Some(d.to_string())
            } else if let Some(lid) = lease_id_opt.as_deref() {
                if let Some(held) = state.get_held_lease(lid) {
                    Some(held.lease.device_id)
                } else {
                    state.client.get_lease(lid).await.ok().map(|l| l.device_id)
                }
            } else {
                None
            };
            let mime = if bytes.starts_with(&[0xff, 0xd8]) {
                "image/jpeg"
            } else {
                "image/png"
            };
            let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
            json!({
                "content": [{
                    "type": "image",
                    "data": b64,
                    "mimeType": mime
                }],
                "structuredContent": {
                    "device_id": resolved_device_id,
                    "lease_id": lease_id_opt,
                    "mime_type": mime,
                    "bytes": bytes.len(),
                },
                "isError": false
            })
        }
        Err(e) => tool_text_err(format!("screenshot_device failed: {e}")),
    }
}

async fn tool_agent_device(state: &McpState, args: &Value) -> Value {
    let lease_id = match resolve_lease_id(state, args, "agent_device") {
        Ok(id) => id,
        Err(msg) => return tool_text_err(msg),
    };

    let lease = match state.client.get_lease(&lease_id).await {
        Ok(l) => l,
        Err(e) => return tool_text_err(format!("lookup lease {lease_id} failed: {e}")),
    };
    if lease.ended_at.is_some() {
        return tool_text_err(format!("lease {lease_id} has already ended"));
    }
    let Some(access) = lease.access.as_ref() else {
        return tool_text_err("lease has no active access endpoints");
    };
    if access.agent_device_url.is_none() {
        return tool_text_err("lease does not have agent_device enabled; re-lease with agent_device=true");
    }

    let raw_method = args
        .get("method")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let (rpc_method, rpc_params) = if let Some(method) = raw_method {
        let params = match args.get("params") {
            Some(Value::Object(m)) => Value::Object(m.clone()),
            Some(Value::Null) | None => Value::Object(Map::new()),
            Some(_) => return tool_text_err("agent_device `params` must be a JSON object"),
        };
        (method.to_string(), params)
    } else {
        let Some(command) = args
            .get("command")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return tool_text_err("agent_device requires `command` (or raw `method` + `params`)");
        };
        if AD_RPC_BLOCKED_COMMANDS.contains(&command.to_ascii_lowercase().as_str()) {
            return tool_text_err(format!(
                "agent_device command `{command}` is blocked; farm manages the lease proxy session"
            ));
        }
        let positionals: Vec<Value> = parse_string_vec_arg(args, "positionals")
            .into_iter()
            .map(Value::String)
            .collect();
        let flags = match args.get("flags") {
            Some(Value::Object(m)) => m.clone(),
            Some(Value::Null) | None => Map::new(),
            Some(_) => return tool_text_err("agent_device `flags` must be a JSON object"),
        };
        let session = args
            .get("session")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map_or_else(|| format!("farm-{}", lease.id), str::to_string);
        (
            "agent_device.command".to_string(),
            json!({
                "session": session,
                "command": command,
                "positionals": positionals,
                "flags": flags,
            }),
        )
    };

    match state.client.agent_device_rpc(access, &rpc_method, rpc_params).await {
        Ok(res) => tool_text_ok(&json!({
            "lease_id": lease.id,
            "device_id": lease.device_id,
            "method": rpc_method,
            "result": res,
        })),
        Err(e) => tool_text_err(format!("agent_device RPC failed: {e}")),
    }
}

async fn tool_run_on_device(state: &McpState, args: &Value) -> Value {
    let lease_id = match resolve_lease_id(state, args, "run_on_device") {
        Ok(id) => id,
        Err(msg) => return tool_text_err(msg),
    };
    let Some(tool) = args.get("tool").and_then(Value::as_str) else {
        return tool_text_err("run_on_device requires `tool` ('adb' | 'simctl' | 'agent-device')");
    };
    let cmd_args = parse_string_vec_arg(args, "args");
    if cmd_args.is_empty() {
        return tool_text_err("run_on_device requires a non-empty `args` array");
    }

    let lease = match state.client.get_lease(&lease_id).await {
        Ok(l) => l,
        Err(e) => return tool_text_err(format!("lookup lease {lease_id} failed: {e}")),
    };
    if lease.ended_at.is_some() {
        return tool_text_err(format!("lease {lease_id} has already ended"));
    }

    let output = match tool {
        "simctl" => {
            let dev = lookup_device(state, &lease.device_id).await;
            let target = match resolve_local_simctl_target(state, &lease, dev.as_ref()) {
                Ok(t) => t,
                Err(msg) => return tool_text_err(msg),
            };
            run_simctl_captured(
                state.runner.as_ref(),
                &target.udid,
                target.device_set.as_deref(),
                &cmd_args,
            )
            .await
            .map_err(|e| format!("{e:#}"))
        }
        "adb" => {
            let dev = lookup_device(state, &lease.device_id).await;
            let target = match resolve_android_adb_target(state, &lease, dev.as_ref()).await {
                Ok(t) => t,
                Err(msg) => return tool_text_err(msg),
            };
            run_adb_captured(state.runner.as_ref(), &target.serial, target.adb_port, &cmd_args)
                .await
                .map_err(|e| format!("{e:#}"))
        }
        "agent-device" => {
            let Some(access) = &lease.access else {
                return tool_text_err("lease has no active access endpoints");
            };
            let (Some(url), Some(tok)) = (&access.agent_device_url, &access.agent_device_token) else {
                return tool_text_err("lease does not have agent_device enabled; re-lease with agent_device=true");
            };
            let state_dir = ad_state_dir(&lease.id);
            run_ad_captured(state.runner.as_ref(), &lease.id, &state_dir, url, tok, &cmd_args)
                .await
                .map_err(|e| e.to_string())
        }
        other => return tool_text_err(format!("unsupported tool `{other}`")),
    };

    match output {
        Ok(out) => {
            let payload = json!({
                "status": out.status,
                "success": out.success(),
                "stdout": out.stdout_str(),
                "stderr": out.stderr_str(),
            });
            tool_structured(&payload, !out.success())
        }
        Err(e) => tool_text_err(format!("run_on_device failed: {e}")),
    }
}

fn handle_stdio_line(state: &McpState, tx: &mpsc::UnboundedSender<Value>, line: &str) {
    match parse_rpc_line(line) {
        ParsedLine::Ignore => {}
        ParsedLine::Error(err_val) => {
            let _ = tx.send(err_val);
        }
        ParsedLine::Notification { method, params } => {
            handle_notification(state, &method, &params);
        }
        ParsedLine::Request { id, method, params } => {
            if let Some(resp) = handle_sync_request(state, &id, &method, &params) {
                let _ = tx.send(resp);
                return;
            }
            let id_key = canonical_id_key(&id);
            let cancelled = state.begin_in_flight(id_key.clone());
            let task_state = state.clone();
            let task_tx = tx.clone();
            let task_cancelled = cancelled.clone();
            let task_key = id_key.clone();
            let join = tokio::spawn(async move {
                let resp = dispatch_rpc_request(&task_state, &id, &method, &params).await;
                task_state.finish_in_flight(&task_key, &task_cancelled);
                if !task_cancelled.load(Ordering::SeqCst) {
                    let _ = task_tx.send(resp);
                }
            });
            state.attach_in_flight_abort(&id_key, &cancelled, join.abort_handle());
        }
    }
}

/// Run the concurrent stdio MCP server loop until EOF or termination signal.
///
/// Uses a dedicated stdout JSONL writer task so concurrent responses and progress
/// notifications never interleave, cancels in-flight requests on `notifications/cancelled`,
/// auto-renews all MCP-held leases every 1/3 TTL, and releases them (plus disconnects
/// bridged Android targets) cleanly on exit.
pub async fn run_stdio(client: FarmClient) -> anyhow::Result<()> {
    let (tx, mut rx) = mpsc::unbounded_channel::<Value>();
    let writer_task = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(msg) = rx.recv().await {
            let Ok(mut encoded) = serde_json::to_string(&msg) else {
                continue;
            };
            encoded.push('\n');
            if stdout.write_all(encoded.as_bytes()).await.is_err() {
                break;
            }
            if stdout.flush().await.is_err() {
                break;
            }
        }
    });

    let state = McpState::with_runner_and_outbound(client.clone(), Arc::new(RealRunner), Some(tx.clone()));
    let held_for_renew = state.held.clone();
    let renew_task = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        loop {
            tick.tick().await;
            let due = due_for_renewal(&held_for_renew, now());
            for (id, mins) in due {
                match client.renew_lease(&id, Some(mins)).await {
                    Ok(updated) => {
                        if let Some(h) = held_for_renew
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .get_mut(&id)
                        {
                            h.lease = updated;
                            h.last_renewed = now();
                        }
                    }
                    Err(e) if e.is_not_found() || e.is_gone() => {
                        held_for_renew
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .remove(&id);
                    }
                    Err(e) => {
                        tracing::warn!(lease_id = %id, "mcp auto-renew failed: {e}");
                    }
                }
            }
        }
    });

    let stdin = tokio::io::stdin();
    let mut lines = BufReader::new(stdin).lines();

    loop {
        let next_line = tokio::select! {
            res = lines.next_line() => res,
            () = shutdown_signal() => Ok(None),
        };
        let Ok(Some(line)) = next_line else {
            break;
        };
        handle_stdio_line(&state, &tx, &line);
    }

    state.abort_all_in_flight();
    renew_task.abort();
    state.release_all().await;
    drop(state);
    drop(tx);
    let _ = tokio::time::timeout(Duration::from_secs(1), writer_task).await;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            () = async {
                if let Some(ref mut s) = sigterm {
                    let _ = s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::runner::FakeRunner;

    #[tokio::test]
    async fn mcp_protocol_negotiation_slim_tools_and_logging() {
        let client = FarmClient::new("http://127.0.0.1:1", None).unwrap();
        let mut state = McpState::with_runner(client, Arc::new(FakeRunner::new()));

        let init_2025 = handle_rpc(
            &mut state,
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}"#,
        )
        .await
        .unwrap();
        assert_eq!(init_2025["result"]["protocolVersion"], "2025-06-18");
        assert_eq!(init_2025["result"]["capabilities"]["tools"]["listChanged"], false);
        assert!(init_2025["result"]["capabilities"].get("resources").is_none());
        assert!(init_2025["result"]["capabilities"].get("prompts").is_none());
        assert!(init_2025["result"]["capabilities"]["logging"].is_object());
        assert!(init_2025["result"]["instructions"].as_str().unwrap().len() < 400);

        let init_fallback = handle_rpc(
            &mut state,
            r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2099-01-01"}}"#,
        )
        .await
        .unwrap();
        assert_eq!(init_fallback["result"]["protocolVersion"], "2025-11-25");

        let tools_resp = handle_rpc(&mut state, r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#)
            .await
            .unwrap();
        let tools = tools_resp["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 6);
        let serialized_len = serde_json::to_string(&tools_resp).unwrap().len();
        assert!(
            serialized_len < 2800,
            "slim tools/list payload should stay compact, got {serialized_len} bytes"
        );
        for tool in tools {
            assert!(tool["annotations"]["readOnlyHint"].is_boolean());
            assert_eq!(tool["inputSchema"]["type"], "object");
            assert!(tool.get("outputSchema").is_none());
        }

        // Removed resources/prompts return method-not-found.
        let res_list = handle_rpc(&mut state, r#"{"jsonrpc":"2.0","id":4,"method":"resources/list"}"#)
            .await
            .unwrap();
        assert_eq!(res_list["error"]["code"], -32601);
        let prompts_list = handle_rpc(&mut state, r#"{"jsonrpc":"2.0","id":5,"method":"prompts/list"}"#)
            .await
            .unwrap();
        assert_eq!(prompts_list["error"]["code"], -32601);

        // logging/setLevel validation.
        let log_ok = handle_rpc(
            &mut state,
            r#"{"jsonrpc":"2.0","id":6,"method":"logging/setLevel","params":{"level":"debug"}}"#,
        )
        .await
        .unwrap();
        assert!(log_ok.get("result").is_some());
        let log_bad = handle_rpc(
            &mut state,
            r#"{"jsonrpc":"2.0","id":7,"method":"logging/setLevel","params":{"level":"verbose"}}"#,
        )
        .await
        .unwrap();
        assert_eq!(log_bad["error"]["code"], -32602);
    }

    #[test]
    fn parse_lease_request_defaults_agent_device_true_and_maps_driver() {
        let req = parse_lease_request(&json!({
            "platform": "ios",
            "driver": "ios-simulator",
            "exclude_devices": ["ios-sim-1"]
        }))
        .unwrap();
        assert!(req.agent_device);
        assert_eq!(req.platform.as_deref(), Some("ios"));
        assert!(req.requires.iter().any(|r| r == "ios-simulator"));
        assert_eq!(req.exclude_devices, vec!["ios-sim-1"]);

        let req_off = parse_lease_request(&json!({ "agent_device": false })).unwrap();
        assert!(!req_off.agent_device);

        assert!(parse_lease_request(&json!({ "driver": "bogus" })).is_err());
        assert!(parse_lease_request(&json!({ "mode": "turbo" })).is_err());
    }

    #[test]
    fn resolve_lease_id_defaults_to_single_held_lease() {
        let client = FarmClient::new("http://127.0.0.1:1", None).unwrap();
        let state = McpState::with_runner(client, Arc::new(FakeRunner::new()));

        assert!(resolve_lease_id(&state, &json!({}), "screenshot_device").is_err());
        assert_eq!(
            resolve_lease_id(&state, &json!({ "lease_id": "explicit" }), "screenshot_device").unwrap(),
            "explicit"
        );

        let lease = |id: &str| LeaseView {
            id: id.into(),
            device_id: format!("dev-{id}"),
            platform: Platform::Ios,
            device_name: "Test".into(),
            principal: "alice".into(),
            purpose: None,
            run_id: None,
            label: None,
            created_at: 100,
            expires_at: 1900,
            ended_at: None,
            end_reason: None,
            sticky_hit: false,
            access: None,
        };
        state.track_lease(lease("l-1"));
        assert_eq!(resolve_lease_id(&state, &json!({}), "agent_device").unwrap(), "l-1");

        state.track_lease(lease("l-2"));
        assert!(resolve_lease_id(&state, &json!({}), "agent_device").is_err());
    }

    #[tokio::test]
    async fn cancellation_and_progress_notifications() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let client = FarmClient::new("http://127.0.0.1:1", None).unwrap();
        let state = McpState::with_runner_and_outbound(client, Arc::new(FakeRunner::new()), Some(tx));

        state.emit_progress(Some(&json!("tok-42")), 25, Some(100), "booting");
        let msg = rx.recv().await.unwrap();
        assert_eq!(msg["method"], "notifications/progress");
        assert_eq!(msg["params"]["progressToken"], "tok-42");
        assert_eq!(msg["params"]["progress"], 25);
        assert_eq!(msg["params"]["total"], 100);
        assert_eq!(msg["params"]["message"], "booting");

        let id = json!(99);
        let key = canonical_id_key(&id);
        let cancelled = state.begin_in_flight(key.clone());
        let handle = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(60)).await;
        });
        state.attach_in_flight_abort(&key, &cancelled, handle.abort_handle());
        handle_notification(&state, "notifications/cancelled", &json!({ "requestId": 99 }));
        assert!(cancelled.load(Ordering::SeqCst));
        assert!(handle.await.is_err());
    }

    #[tokio::test]
    async fn simctl_and_adb_target_resolution_guards() {
        use std::collections::BTreeMap;

        use crate::proto::{Access, DeviceCapabilities, DeviceInfo, DeviceState};

        let make_dev =
            |platform: Platform, driver: DriverKind, serial: &str, props: BTreeMap<String, String>| DeviceView {
                info: DeviceInfo {
                    id: format!("{platform}-{serial}"),
                    platform,
                    kind: DeviceKind::Virtual,
                    driver: Some(driver),
                    serial: serial.into(),
                    model: "Test".into(),
                    name: "Test".into(),
                    os_version: "18.5".into(),
                    class: Some("phone".into()),
                    state: DeviceState::Ready,
                    detail: None,
                    tags: Vec::new(),
                    capabilities: DeviceCapabilities::default(),
                    props,
                },
                agent: "agent-1".into(),
                online: true,
                disabled: false,
                adb_port: None,
                leased_by: None,
                lease_id: None,
                lease_expires_at: None,
                lease_created_at: None,
                lease_purpose: None,
                agent_device_version: None,
            };
        let make_lease = |platform: Platform, device_id: &str, adb: Option<&str>, sel: Option<&str>| LeaseView {
            id: "lease-1".into(),
            device_id: device_id.into(),
            platform,
            device_name: "Test".into(),
            principal: "alice".into(),
            purpose: None,
            run_id: None,
            label: None,
            created_at: 100,
            expires_at: 1900,
            ended_at: None,
            end_reason: None,
            sticky_hit: false,
            access: Some(Access {
                adb: adb.map(str::to_string),
                agent_device_url: None,
                agent_device_token: None,
                device_selector: sel.map(str::to_string),
                stream_url: None,
                mjpeg_url: None,
                input_ws_url: None,
                screenshot_url: None,
            }),
        };

        // Remote hub rejects local simctl with actionable guidance.
        let remote = McpState::with_runner(
            FarmClient::new("https://farm.example.ts.net", None).unwrap(),
            Arc::new(FakeRunner::new()),
        );
        let sim_dev = make_dev(Platform::Ios, DriverKind::IosSimulator, "UDID-1", BTreeMap::new());
        let sim_lease = make_lease(Platform::Ios, "ios-UDID-1", None, Some("UDID-1"));
        let err = resolve_local_simctl_target(&remote, &sim_lease, Some(&sim_dev))
            .err()
            .unwrap();
        assert!(err.contains("remote"));

        // Local hub rejects physical iOS / vphone for simctl.
        let local = McpState::with_runner(
            FarmClient::new("http://127.0.0.1:57380", None).unwrap(),
            Arc::new(FakeRunner::new()),
        );
        let phys_dev = make_dev(Platform::Ios, DriverKind::IosPhysical, "PHYS-1", BTreeMap::new());
        let phys_lease = make_lease(Platform::Ios, "ios-PHYS-1", None, Some("PHYS-1"));
        let err_phys = resolve_local_simctl_target(&local, &phys_lease, Some(&phys_dev))
            .err()
            .unwrap();
        assert!(err_phys.contains("ios-physical"));

        // Local hub resolves simulator UDID + isolated device set.
        let mut props = BTreeMap::new();
        props.insert("simctl_device_set".into(), "/tmp/farm-set".into());
        let sim_set_dev = make_dev(Platform::Ios, DriverKind::IosSimulator, "UDID-2", props);
        let target = resolve_local_simctl_target(&local, &sim_lease, Some(&sim_set_dev)).unwrap();
        assert_eq!(target.udid, "UDID-1");
        assert_eq!(target.device_set.as_deref(), Some("/tmp/farm-set"));

        // Remote ADB bridge auto-runs `adb connect host:port` and returns adb_port=None.
        let runner = Arc::new(FakeRunner::new());
        runner.push_ok(b"connected to 100.64.0.9:15001\n");
        let bridge_state = McpState::with_runner(
            FarmClient::new("https://farm.example.ts.net", None).unwrap(),
            runner.clone(),
        );
        let bridge_lease = make_lease(Platform::Android, "android-S1", Some("100.64.0.9:15001"), None);
        let adb_t = resolve_android_adb_target(&bridge_state, &bridge_lease, None)
            .await
            .unwrap();
        assert_eq!(adb_t.serial, "100.64.0.9:15001");
        assert_eq!(adb_t.adb_port, None);
        assert!(
            runner
                .recorded()
                .iter()
                .any(|c| c.program == "adb" && c.args == vec!["connect", "100.64.0.9:15001"])
        );
    }
}

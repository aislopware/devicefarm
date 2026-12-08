//! Pure-Rust stdio Model Context Protocol (MCP `2025-11-25`) JSON-RPC 2.0 server (`farm mcp`).
//!
//! Exposes 18 device-farm tools (with MCP annotations, `structuredContent`, and `outputSchema`),
//! 6 live `farm://*` resources, and 3 operational prompts. Executes requests concurrently over
//! stdio with a dedicated JSONL writer task, supports `notifications/cancelled` and
//! `notifications/progress`, automatically renews MCP-held leases every 1/3 TTL, and releases
//! all held leases (plus disconnects bridged ADB targets) on stdin EOF or termination signal.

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
use crate::api::{AuditFilter, FarmClient, LeaseListFilter};
use crate::passthrough::{
    disconnect_adb, ensure_adb_connected, is_bridge_adb_target, run_ad_captured, run_adb_captured, run_simctl_captured,
};
use crate::proto::{DeviceKind, DeviceView, DriverKind, LeaseMode, LeaseRequest, LeaseView, Platform};
use crate::util::{is_loopback_url, now};

const PROTOCOL_VERSION_LATEST: &str = "2025-11-25";
const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

const URI_INSTRUCTIONS: &str = "farm://instructions";
const URI_DEVICES: &str = "farm://devices";
const URI_LEASES: &str = "farm://leases";
const URI_STATUS: &str = "farm://status";
const URI_CATALOG: &str = "farm://catalog";
const URI_QUEUE: &str = "farm://queue";

const PROMPT_MOBILE_E2E: &str = "mobile-e2e-workflow";
const PROMPT_VISUAL_QA: &str = "visual-qa-loop";
const PROMPT_DEBUG_CRASH: &str = "debug-mobile-crash";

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
    request: LeaseRequest,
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

    fn is_held(&self, lease_id: &str) -> bool {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(lease_id)
    }

    fn track_lease(&self, lease: LeaseView, request: LeaseRequest) {
        let ttl_minutes = ((lease.expires_at - lease.created_at).max(60) / 60) as u32;
        let id = lease.id.clone();
        self.held.lock().unwrap_or_else(PoisonError::into_inner).insert(
            id,
            HeldLease {
                lease,
                ttl_minutes,
                last_renewed: now(),
                request,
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

    fn mark_renewed(&self, lease_id: &str, updated: LeaseView, new_minutes: Option<u32>) {
        if let Some(entry) = self
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(lease_id)
        {
            if let Some(m) = new_minutes {
                entry.ttl_minutes = m.max(1);
            }
            entry.lease = updated;
            entry.last_renewed = now();
        }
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

fn annotations_read_only(title: &str) -> Value {
    json!({
        "title": title,
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
        "openWorldHint": false,
    })
}

#[derive(Clone, Copy)]
enum MutationKind {
    Create,
    IdempotentWrite,
    DeviceAction,
    Release,
    Rotate,
    Exec,
}

fn annotations_mutating(title: &str, kind: MutationKind) -> Value {
    let (destructive, idempotent, open_world) = match kind {
        MutationKind::Create => (false, false, false),
        MutationKind::IdempotentWrite => (false, true, false),
        MutationKind::DeviceAction => (false, false, true),
        MutationKind::Release => (true, true, false),
        MutationKind::Rotate => (true, false, false),
        MutationKind::Exec => (true, false, true),
    };
    json!({
        "title": title,
        "readOnlyHint": false,
        "destructiveHint": destructive,
        "idempotentHint": idempotent,
        "openWorldHint": open_world,
    })
}

fn tool_def(
    name: &str,
    title: &str,
    description: &str,
    annotations: Value,
    input_schema: Value,
    output_schema: Value,
) -> Value {
    let mut obj = Map::new();
    obj.insert("name".into(), Value::String(name.to_string()));
    obj.insert("title".into(), Value::String(title.to_string()));
    obj.insert("description".into(), Value::String(description.to_string()));
    obj.insert("inputSchema".into(), input_schema);
    obj.insert("outputSchema".into(), output_schema);
    obj.insert("annotations".into(), annotations);
    Value::Object(obj)
}

fn lease_output_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "device_id", "platform", "device_name", "principal", "created_at", "expires_at"],
        "properties": {
            "id": { "type": "string" },
            "device_id": { "type": "string" },
            "platform": { "type": "string" },
            "device_name": { "type": "string" },
            "principal": { "type": "string" },
            "purpose": { "type": ["string", "null"] },
            "run_id": { "type": ["string", "null"] },
            "label": { "type": ["string", "null"] },
            "created_at": { "type": "integer" },
            "expires_at": { "type": "integer" },
            "ended_at": { "type": ["integer", "null"] },
            "end_reason": { "type": ["string", "null"] },
            "sticky_hit": { "type": "boolean" },
            "access": { "type": ["object", "null"] }
        }
    })
}

fn tool_definitions() -> Value {
    Value::Array(vec![
        tool_def(
            "list_devices",
            "List Farm Devices",
            "List physical and virtual devices, virtual catalog templates, and hub status summary.",
            annotations_read_only("List Farm Devices"),
            json!({
                "type": "object",
                "properties": {
                    "platform": { "type": "string", "enum": ["android", "ios"] },
                    "kind": { "type": "string", "enum": ["real", "virtual"] },
                    "driver": {
                        "type": "string",
                        "enum": ["android-usb", "android-emulator", "ios-physical", "ios-simulator", "vphone"]
                    },
                    "free_only": {
                        "type": "boolean",
                        "description": "Only include currently unleased, online, non-disabled devices."
                    }
                }
            }),
            json!({
                "type": "object",
                "required": ["devices", "summary"],
                "properties": {
                    "devices": { "type": "array", "items": { "type": "object" } },
                    "catalog": { "type": ["object", "null"] },
                    "status": { "type": ["object", "null"] },
                    "summary": {
                        "type": "object",
                        "required": ["total", "free", "leased", "offline"],
                        "properties": {
                            "total": { "type": "integer" },
                            "free": { "type": "integer" },
                            "leased": { "type": "integer" },
                            "offline": { "type": "integer" }
                        }
                    }
                }
            }),
        ),
        tool_def(
            "inspect_device",
            "Inspect Device Details",
            "Inspect a device's specs, props, capabilities, active lease, recent leases, and recent audit entries.",
            annotations_read_only("Inspect Device Details"),
            json!({
                "type": "object",
                "properties": {
                    "device": { "type": "string", "description": "Device id, serial, or name." },
                    "device_id": { "type": "string", "description": "Alias for `device`." }
                }
            }),
            json!({
                "type": "object",
                "required": ["device", "active_lease", "recent_leases", "recent_audit"],
                "properties": {
                    "device": { "type": "object" },
                    "active_lease": { "type": ["object", "null"] },
                    "recent_leases": { "type": "array", "items": { "type": "object" } },
                    "recent_audit": { "type": "array", "items": { "type": "object" } }
                }
            }),
        ),
        tool_def(
            "lease_status",
            "Inspect Lease Status",
            "Inspect one lease by lease_id (with remaining seconds and access endpoints), or list active MCP-held and caller leases.",
            annotations_read_only("Inspect Lease Status"),
            json!({
                "type": "object",
                "properties": {
                    "lease_id": { "type": "string" }
                }
            }),
            json!({
                "type": "object",
                "properties": {
                    "lease": { "type": "object" },
                    "remaining_seconds": { "type": "integer" },
                    "active": { "type": "boolean" },
                    "access": { "type": ["object", "null"] },
                    "mcp_held": { "type": "boolean" },
                    "mcp_held_lease_ids": { "type": "array", "items": { "type": "string" } },
                    "leases": { "type": "array", "items": { "type": "object" } },
                    "active_count": { "type": "integer" }
                }
            }),
        ),
        tool_def(
            "hub_status",
            "Hub and Agent Status",
            "Inspect hub version, connected agents (drained state, agent-device version, capabilities), and queue depth.",
            annotations_read_only("Hub and Agent Status"),
            json!({
                "type": "object",
                "properties": {}
            }),
            json!({
                "type": "object",
                "required": ["hub_url", "version", "agents", "queue"],
                "properties": {
                    "hub_url": { "type": "string" },
                    "version": { "type": "string" },
                    "agents": { "type": "array", "items": { "type": "object" } },
                    "queue": { "type": "integer" },
                    "victorialogs": { "type": ["object", "null"] }
                }
            }),
        ),
        tool_def(
            "queue_status",
            "Allocation Queue Status",
            "Inspect waiting lease requests in the hub queue along with per-device refusal reasons.",
            annotations_read_only("Allocation Queue Status"),
            json!({
                "type": "object",
                "properties": {}
            }),
            json!({
                "type": "object",
                "required": ["count", "waiting"],
                "properties": {
                    "count": { "type": "integer" },
                    "waiting": { "type": "array", "items": { "type": "object" } }
                }
            }),
        ),
        tool_def(
            "whoami",
            "Caller Identity and Limits",
            "Return authenticated caller principal, admin status, and effective lease quota limits.",
            annotations_read_only("Caller Identity and Limits"),
            json!({
                "type": "object",
                "properties": {}
            }),
            json!({
                "type": "object",
                "required": ["principal", "kind", "ip", "admin", "limits"],
                "properties": {
                    "principal": { "type": "string" },
                    "kind": { "type": "string" },
                    "display_name": { "type": ["string", "null"] },
                    "node": { "type": ["string", "null"] },
                    "ip": { "type": "string" },
                    "admin": { "type": "boolean" },
                    "limits": {
                        "type": "object",
                        "required": ["max_leases", "default_minutes", "max_minutes"],
                        "properties": {
                            "max_leases": { "type": "integer" },
                            "default_minutes": { "type": "integer" },
                            "max_minutes": { "type": "integer" }
                        }
                    }
                }
            }),
        ),
        tool_def(
            "screenshot_device",
            "Capture Device Screenshot",
            "Capture a screenshot from a leased device or device_id and return an MCP image block plus metadata.",
            annotations_read_only("Capture Device Screenshot"),
            json!({
                "type": "object",
                "properties": {
                    "lease_id": { "type": "string" },
                    "device_id": { "type": "string" }
                }
            }),
            json!({
                "type": "object",
                "required": ["device_id", "lease_id", "mime_type", "bytes"],
                "properties": {
                    "device_id": { "type": ["string", "null"] },
                    "lease_id": { "type": ["string", "null"] },
                    "mime_type": { "type": "string" },
                    "bytes": { "type": "integer" }
                }
            }),
        ),
        tool_def(
            "device_logs",
            "Read Device Logs",
            "Fetch recent device logs (logcat / Simulator log / iOS logs) for an active lease.",
            annotations_read_only("Read Device Logs"),
            json!({
                "type": "object",
                "required": ["lease_id"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "lines": {
                        "type": "integer",
                        "description": "Tail line count (default 200, max 10000)."
                    },
                    "filter": {
                        "type": "string",
                        "description": "Case-insensitive substring filter applied to log lines."
                    }
                }
            }),
            json!({
                "type": "object",
                "required": ["lease_id", "lines", "filter", "bytes", "logs"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "lines": { "type": "integer" },
                    "filter": { "type": ["string", "null"] },
                    "bytes": { "type": "integer" },
                    "logs": { "type": "string" }
                }
            }),
        ),
        tool_def(
            "lease_device",
            "Lease a Device",
            "Acquire an exclusive device lease with full selectors. Defaults to agent_device=true; MCP automatically renews held leases and releases them when the session closes.",
            annotations_mutating("Lease a Device", MutationKind::Create),
            json!({
                "type": "object",
                "properties": {
                    "platform": { "type": "string", "enum": ["android", "ios"] },
                    "kind": { "type": "string", "enum": ["real", "virtual"] },
                    "driver": {
                        "type": "string",
                        "enum": ["android-usb", "android-emulator", "ios-physical", "ios-simulator", "vphone"]
                    },
                    "model": { "type": "string" },
                    "os": { "type": "string", "description": "OS version or range (e.g. '18.5', '>=18', '17..19')." },
                    "min_os": { "type": "integer" },
                    "class": { "type": "string" },
                    "device": { "type": "string", "description": "Specific device id, serial, or name." },
                    "mode": { "type": "string", "enum": ["slim", "full"] },
                    "except": { "type": "array", "items": { "type": "string" } },
                    "baseline": { "type": "string" },
                    "image_tag": { "type": "string" },
                    "requires": { "type": "array", "items": { "type": "string" } },
                    "sticky": { "type": "boolean" },
                    "ephemeral": { "type": "boolean" },
                    "minutes": { "type": "integer", "description": "Lease TTL in minutes." },
                    "wait": { "type": "integer", "description": "Seconds to wait in queue if busy." },
                    "purpose": { "type": "string" },
                    "run_id": { "type": "string" },
                    "label": { "type": "string" },
                    "lease_id": { "type": "string", "description": "Optional custom lease id." },
                    "idempotency_key": { "type": "string", "description": "Optional idempotency key header." },
                    "exclude_devices": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Device IDs, serials, or names to exclude from allocation."
                    },
                    "agent_device": {
                        "type": "boolean",
                        "default": true,
                        "description": "Start a pinned agent-device proxy for this lease (defaults to true)."
                    }
                }
            }),
            lease_output_schema(),
        ),
        tool_def(
            "renew_lease",
            "Renew Device Lease",
            "Extend the TTL of an active lease.",
            annotations_mutating("Renew Device Lease", MutationKind::IdempotentWrite),
            json!({
                "type": "object",
                "required": ["lease_id"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "minutes": { "type": "integer", "description": "Optional TTL extension in minutes." }
                }
            }),
            json!({
                "type": "object",
                "required": ["lease", "remaining_seconds"],
                "properties": {
                    "lease": lease_output_schema(),
                    "remaining_seconds": { "type": "integer" }
                }
            }),
        ),
        tool_def(
            "handover_lease",
            "Handover Lease to Sub-Agent",
            "Mint a single-lease scoped Bearer token for safely delegating one active lease to a sub-agent or worker.",
            annotations_mutating("Handover Lease to Sub-Agent", MutationKind::Create),
            json!({
                "type": "object",
                "required": ["lease_id"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "minutes": { "type": "integer", "description": "Optional scoped token lifetime in minutes." }
                }
            }),
            json!({
                "type": "object",
                "required": ["lease_id", "token", "expires_at"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "token": { "type": "string" },
                    "expires_at": { "type": "integer" },
                    "agent_device_url": { "type": ["string", "null"] },
                    "stream_url": { "type": ["string", "null"] },
                    "mjpeg_url": { "type": ["string", "null"] },
                    "input_ws_url": { "type": ["string", "null"] }
                }
            }),
        ),
        tool_def(
            "rotate_device",
            "Atomically Rotate Leased Device",
            "Acquire a replacement device excluding the current device first, then release the old lease only after the replacement is ready.",
            annotations_mutating("Atomically Rotate Leased Device", MutationKind::Rotate),
            json!({
                "type": "object",
                "required": ["lease_id"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "stop": { "type": "boolean", "description": "Also shut down the previous virtual device on release." },
                    "platform": { "type": "string", "enum": ["android", "ios"] },
                    "kind": { "type": "string", "enum": ["real", "virtual"] },
                    "driver": {
                        "type": "string",
                        "enum": ["android-usb", "android-emulator", "ios-physical", "ios-simulator", "vphone"]
                    },
                    "model": { "type": "string" },
                    "os": { "type": "string" },
                    "min_os": { "type": "integer" },
                    "class": { "type": "string" },
                    "mode": { "type": "string", "enum": ["slim", "full"] },
                    "minutes": { "type": "integer" },
                    "wait": { "type": "integer" },
                    "agent_device": { "type": "boolean" },
                    "exclude_devices": { "type": "array", "items": { "type": "string" } }
                }
            }),
            json!({
                "type": "object",
                "required": ["released_lease_id", "previous_device_id", "lease"],
                "properties": {
                    "released_lease_id": { "type": "string" },
                    "previous_device_id": { "type": "string" },
                    "previous_release_warning": { "type": ["string", "null"] },
                    "lease": lease_output_schema()
                }
            }),
        ),
        tool_def(
            "release_device",
            "Release Device Lease",
            "Release a leased device (pass lease_id='all' to release every MCP-held lease) and disconnect any bridged ADB target.",
            annotations_mutating("Release Device Lease", MutationKind::Release),
            json!({
                "type": "object",
                "required": ["lease_id"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "stop": { "type": "boolean", "description": "Also shut down a virtual device." }
                }
            }),
            json!({
                "type": "object",
                "required": ["ok"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "lease_id": { "type": "string" },
                    "released": { "type": "array", "items": { "type": "string" } },
                    "failed": { "type": "array", "items": { "type": "object" } }
                }
            }),
        ),
        tool_def(
            "release_run",
            "Release All Leases for Run",
            "Release all active leases and cancel queued wait requests associated with a run_id.",
            annotations_mutating("Release All Leases for Run", MutationKind::Release),
            json!({
                "type": "object",
                "required": ["run_id"],
                "properties": {
                    "run_id": { "type": "string" },
                    "stop": { "type": "boolean", "description": "Also shut down virtual devices." }
                }
            }),
            json!({
                "type": "object",
                "required": ["run_id", "released_leases", "cancelled_waiters"],
                "properties": {
                    "run_id": { "type": "string" },
                    "released_leases": { "type": "array", "items": { "type": "string" } },
                    "cancelled_waiters": { "type": "integer" }
                }
            }),
        ),
        tool_def(
            "run_on_device",
            "Run Guarded Device Command",
            "Run a guarded adb, local macOS simctl, or agent-device CLI command scoped strictly to a leased device. Auto-connects bridged Android targets and marks non-zero exits as isError=true.",
            annotations_mutating("Run Guarded Device Command", MutationKind::Exec),
            json!({
                "type": "object",
                "required": ["lease_id", "tool", "args"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "tool": { "type": "string", "enum": ["simctl", "adb", "agent-device"] },
                    "args": { "type": "array", "items": { "type": "string" } }
                }
            }),
            json!({
                "type": "object",
                "required": ["status", "success", "stdout", "stderr"],
                "properties": {
                    "status": { "type": "integer" },
                    "success": { "type": "boolean" },
                    "stdout": { "type": "string" },
                    "stderr": { "type": "string" }
                }
            }),
        ),
        tool_def(
            "agent_device",
            "Drive Device via agent-device RPC",
            "Send a JSON-RPC command directly over HTTP to the lease's pinned agent-device proxy (snapshot, open, tap, press, type, back, home, scroll, etc.) without needing a local agent-device CLI installed.",
            annotations_mutating("Drive Device via agent-device RPC", MutationKind::DeviceAction),
            json!({
                "type": "object",
                "required": ["lease_id"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "command": {
                        "type": "string",
                        "description": "High-level agent-device command (e.g. 'snapshot', 'open', 'tap', 'press', 'type', 'fill', 'back', 'home', 'scroll')."
                    },
                    "positionals": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Positional arguments for `command`."
                    },
                    "flags": {
                        "type": "object",
                        "description": "Optional flag key-value map for `command`."
                    },
                    "session": {
                        "type": "string",
                        "description": "Optional agent-device session name (defaults to 'farm-<lease_id>')."
                    },
                    "method": {
                        "type": "string",
                        "description": "Optional raw JSON-RPC method override (e.g. 'agent_device.command')."
                    },
                    "params": {
                        "type": "object",
                        "description": "Optional raw JSON-RPC params object when using `method`."
                    }
                }
            }),
            json!({
                "type": "object",
                "required": ["lease_id", "device_id", "method", "result"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "device_id": { "type": "string" },
                    "method": { "type": "string" },
                    "result": {}
                }
            }),
        ),
        tool_def(
            "install_app",
            "Install App on Device",
            "Install an .apk, .app, or .ipa onto a leased device (auto-connected adb for Android, local simctl for local iOS Simulators, or agent-device RPC for remote/physical iOS).",
            annotations_mutating("Install App on Device", MutationKind::IdempotentWrite),
            json!({
                "type": "object",
                "required": ["lease_id", "path"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "path": { "type": "string", "description": "Path to .apk, .app, or .ipa artifact." }
                }
            }),
            json!({
                "type": "object",
                "required": ["ok", "lease_id", "device_id", "method", "path"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "lease_id": { "type": "string" },
                    "device_id": { "type": "string" },
                    "method": { "type": "string" },
                    "path": { "type": "string" },
                    "status": { "type": "integer" },
                    "stdout": { "type": "string" },
                    "stderr": { "type": "string" },
                    "result": {}
                }
            }),
        ),
        tool_def(
            "open_url",
            "Open URL or Deep Link",
            "Open a web URL or custom-scheme deep link on a leased Android or iOS device.",
            annotations_mutating("Open URL or Deep Link", MutationKind::DeviceAction),
            json!({
                "type": "object",
                "required": ["lease_id", "url"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "url": { "type": "string", "description": "URL or deep link to open on the device." }
                }
            }),
            json!({
                "type": "object",
                "required": ["ok", "lease_id", "device_id", "method", "url"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "lease_id": { "type": "string" },
                    "device_id": { "type": "string" },
                    "method": { "type": "string" },
                    "url": { "type": "string" },
                    "status": { "type": "integer" },
                    "stdout": { "type": "string" },
                    "stderr": { "type": "string" },
                    "result": {}
                }
            }),
        ),
    ])
}

fn resource_definitions() -> Value {
    json!([
        {
            "uri": URI_INSTRUCTIONS,
            "name": "Farm Agent Instructions",
            "description": "Operating guide for leasing and driving Android & iOS devices with farm.",
            "mimeType": "text/markdown"
        },
        {
            "uri": URI_DEVICES,
            "name": "Farm Devices",
            "description": "Live inventory of physical and virtual devices across connected agents.",
            "mimeType": "application/json"
        },
        {
            "uri": URI_LEASES,
            "name": "Farm Active Leases",
            "description": "Live active device leases and MCP-held lease IDs.",
            "mimeType": "application/json"
        },
        {
            "uri": URI_STATUS,
            "name": "Farm Hub Status",
            "description": "Live hub version, connected agents, drained state, and queue depth.",
            "mimeType": "application/json"
        },
        {
            "uri": URI_CATALOG,
            "name": "Farm Virtual Device Catalog",
            "description": "Available virtual simulator/emulator models, OS runtimes, and templates.",
            "mimeType": "application/json"
        },
        {
            "uri": URI_QUEUE,
            "name": "Farm Allocation Queue",
            "description": "Currently queued lease requests with per-device routing explanations.",
            "mimeType": "application/json"
        }
    ])
}

fn prompt_definitions() -> Value {
    json!([
        {
            "name": PROMPT_MOBILE_E2E,
            "title": "Mobile E2E Test Workflow",
            "description": "End-to-end playbook for leasing a mobile device, installing a build, driving UI flows, verifying state, and releasing cleanly.",
            "arguments": [
                {
                    "name": "platform",
                    "description": "Target platform ('ios' or 'android').",
                    "required": false
                },
                {
                    "name": "app_path",
                    "description": "Optional path to .apk, .app, or .ipa artifact to install.",
                    "required": false
                },
                {
                    "name": "goal",
                    "description": "Scenario or user journey to execute and verify.",
                    "required": false
                }
            ]
        },
        {
            "name": PROMPT_VISUAL_QA,
            "title": "Visual QA Inspection Loop",
            "description": "Iterative screenshot + accessibility snapshot verification loop for inspecting layouts, navigation, and UI regressions on a leased device.",
            "arguments": [
                {
                    "name": "platform",
                    "description": "Target platform ('ios' or 'android').",
                    "required": false
                },
                {
                    "name": "target_url",
                    "description": "Optional URL or deep link to open before inspecting.",
                    "required": false
                },
                {
                    "name": "focus",
                    "description": "Visual elements, states, or breakpoints to verify.",
                    "required": false
                }
            ]
        },
        {
            "name": PROMPT_DEBUG_CRASH,
            "title": "Debug Mobile App Crash",
            "description": "Diagnostic workflow for reproducing an app crash, capturing device logs and screenshots, and atomically rotating devices if the device is unhealthy.",
            "arguments": [
                {
                    "name": "lease_id",
                    "description": "Active lease ID if already holding a device.",
                    "required": false
                },
                {
                    "name": "filter",
                    "description": "Optional log filter substring (bundle ID, FATAL, Exception, etc.).",
                    "required": false
                },
                {
                    "name": "symptom",
                    "description": "Observed crash, hang, or error symptom.",
                    "required": false
                }
            ]
        }
    ])
}

fn render_prompt(name: &str, args: &Value) -> Option<Value> {
    let arg = |key: &str| {
        args.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    match name {
        PROMPT_MOBILE_E2E => {
            let platform = arg("platform").unwrap_or("ios or android");
            let app_step = match arg("app_path") {
                Some(path) => format!("Install the build `{path}` using `install_app`."),
                None => "Install the app artifact using `install_app` if testing a fresh build.".into(),
            };
            let goal = arg("goal").unwrap_or("Run the target end-to-end user flow and verify expected UI state.");
            let text = format!(
                "Execute a mobile end-to-end test workflow on {platform} using the `farm` MCP tools:\n\
                 1. Inspect available fleet capacity with `list_devices` (or read `farm://devices`) and check `hub_status` if needed.\n\
                 2. Acquire an exclusive device lease with `lease_device` (keep `agent_device: true` and set `wait: 120` when fleet is busy).\n\
                 3. {app_step}\n\
                 4. Drive the app using `agent_device` (`open`, `snapshot`, `press`/`tap`, `fill`/`type`, `scroll`, `wait`) — it works directly over HTTP even without a local `agent-device` CLI.\n\
                 5. Goal to verify: {goal}\n\
                 6. On any failure, capture both `screenshot_device` and `device_logs` before concluding. If the device itself is wedged, use `rotate_device` to atomically swap to a healthy device.\n\
                 7. Always finish by calling `release_device` (or `release_run` if using a shared `run_id`)."
            );
            Some(json!({
                "description": "End-to-end mobile testing playbook using farm MCP tools.",
                "messages": [{
                    "role": "user",
                    "content": { "type": "text", "text": text }
                }]
            }))
        }
        PROMPT_VISUAL_QA => {
            let platform = arg("platform").unwrap_or("ios or android");
            let url_step = match arg("target_url") {
                Some(url) => format!("Open `{url}` on the leased device using `open_url`."),
                None => "Open the target app or deep link with `open_url` or `agent_device(command=\"open\")`.".into(),
            };
            let focus = arg("focus")
                .unwrap_or("layout alignment, clipped text, overlapping controls, and loading/error states");
            let text = format!(
                "Run a visual QA inspection loop on {platform} using the `farm` MCP tools:\n\
                 1. Reuse an active lease (`lease_status`) or acquire one via `lease_device(platform=..., agent_device=true)`.\n\
                 2. {url_step}\n\
                 3. Capture the current screen with `screenshot_device(lease_id=...)` AND inspect the UI tree with `agent_device(lease_id=..., command=\"snapshot\", positionals=[\"-i\"])`.\n\
                 4. Inspect specifically for: {focus}.\n\
                 5. Navigate through each state via `agent_device` (`tap`/`press`/`scroll`/`back`) and re-capture `screenshot_device` after each transition.\n\
                 6. Report concrete findings tied to each screen, then release the device with `release_device` when finished."
            );
            Some(json!({
                "description": "Visual QA screenshot and UI snapshot inspection loop.",
                "messages": [{
                    "role": "user",
                    "content": { "type": "text", "text": text }
                }]
            }))
        }
        PROMPT_DEBUG_CRASH => {
            let lease_hint = match arg("lease_id") {
                Some(lid) => format!("Use active lease `{lid}` (verify it is live via `lease_status`)."),
                None => "Check `lease_status` for an existing lease, or acquire one with `lease_device`.".into(),
            };
            let filter_hint = match arg("filter") {
                Some(f) => format!("pass `filter: \"{f}\"` to `device_logs`"),
                None => {
                    "start with `lines: 300` and filter by the app bundle/package name or `FATAL`/`Exception`".into()
                }
            };
            let symptom = arg("symptom").unwrap_or("app crash, freeze, or unexpected exit");
            let text = format!(
                "Debug a mobile crash ({symptom}) using the `farm` MCP tools:\n\
                 1. {lease_hint}\n\
                 2. Inspect device metadata and capabilities with `inspect_device`.\n\
                 3. Capture immediate visual state with `screenshot_device`.\n\
                 4. Pull device logs with `device_logs` ({filter_hint}).\n\
                 5. If reproducing interactively, drive the reproduction steps via `agent_device` (or `open_url` / `run_on_device`) and re-read `device_logs` immediately after the failure.\n\
                 6. If the failure looks like a broken host or wedged device rather than an app bug, call `rotate_device` to atomically acquire a different device and re-test.\n\
                 7. Summarize root cause with relevant log excerpts, and release the lease via `release_device` when done."
            );
            Some(json!({
                "description": "Mobile crash reproduction and log/screenshot triage playbook.",
                "messages": [{
                    "role": "user",
                    "content": { "type": "text", "text": text }
                }]
            }))
        }
        _ => None,
    }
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
                        "resources": { "listChanged": false },
                        "prompts": { "listChanged": false },
                        "logging": {}
                    },
                    "serverInfo": {
                        "name": "farm",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "instructions": crate::setup::instructions_markdown()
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
        "resources/list" => Some(rpc_ok(id, &json!({ "resources": resource_definitions() }))),
        "prompts/list" => Some(rpc_ok(id, &json!({ "prompts": prompt_definitions() }))),
        "prompts/get" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(rpc_err(id, -32602, "prompts/get requires params.name"));
            };
            let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            match render_prompt(name, &args) {
                Some(prompt) => Some(rpc_ok(id, &prompt)),
                None => Some(rpc_err(id, -32602, format!("unknown prompt: {name}"))),
            }
        }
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
        "resources/read" => {
            let Some(uri) = params.get("uri").and_then(Value::as_str) else {
                return rpc_err(id, -32602, "resources/read requires params.uri");
            };
            Box::pin(handle_read_resource(state, id, uri)).await
        }
        other => rpc_err(id, -32601, format!("method not found: {other}")),
    }
}

/// Pure JSON-RPC 2.0 line handler (100% unit- and fuzz-testable without spawning stdio).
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

async fn handle_read_resource(state: &McpState, id: &Value, uri: &str) -> Value {
    let json_content = |payload: &Value| {
        let text = serde_json::to_string_pretty(payload).unwrap_or_else(|_| payload.to_string());
        rpc_ok(
            id,
            &json!({
                "contents": [{
                    "uri": uri,
                    "mimeType": "application/json",
                    "text": text
                }]
            }),
        )
    };
    match uri {
        URI_INSTRUCTIONS => rpc_ok(
            id,
            &json!({
                "contents": [{
                    "uri": URI_INSTRUCTIONS,
                    "mimeType": "text/markdown",
                    "text": crate::setup::instructions_markdown()
                }]
            }),
        ),
        URI_DEVICES => match state.client.devices().await {
            Ok(devices) => json_content(&json!({ "devices": devices })),
            Err(e) => rpc_err(id, -32000, format!("read {uri} failed: {e}")),
        },
        URI_LEASES => match state.client.leases(&LeaseListFilter::default()).await {
            Ok(leases) => json_content(&json!({
                "mcp_held_lease_ids": state.held_lease_ids_sync(),
                "leases": leases,
            })),
            Err(e) => rpc_err(id, -32000, format!("read {uri} failed: {e}")),
        },
        URI_STATUS => match state.client.status().await {
            Ok(status) => json_content(&serde_json::to_value(&status).unwrap_or_else(|_| json!({}))),
            Err(e) => rpc_err(id, -32000, format!("read {uri} failed: {e}")),
        },
        URI_CATALOG => match state.client.catalog().await {
            Ok(catalog) => json_content(&serde_json::to_value(&catalog).unwrap_or_else(|_| json!({}))),
            Err(e) => rpc_err(id, -32000, format!("read {uri} failed: {e}")),
        },
        URI_QUEUE => match state.client.queue().await {
            Ok(queue) => json_content(&serde_json::to_value(&queue).unwrap_or_else(|_| json!({}))),
            Err(e) => rpc_err(id, -32000, format!("read {uri} failed: {e}")),
        },
        _ => rpc_err(id, -32002, format!("unknown resource URI: {uri}")),
    }
}

async fn dispatch_tool(state: &McpState, name: &str, args: &Value, progress_token: Option<&Value>) -> Value {
    match name {
        "list_devices" => tool_list_devices(state, args).await,
        "inspect_device" => tool_inspect_device(state, args).await,
        "lease_status" => tool_lease_status(state, args).await,
        "hub_status" => tool_hub_status(state).await,
        "queue_status" => tool_queue_status(state).await,
        "whoami" => tool_whoami(state).await,
        "screenshot_device" => tool_screenshot_device(state, args).await,
        "device_logs" => tool_device_logs(state, args).await,
        "lease_device" => tool_lease_device(state, args, progress_token).await,
        "renew_lease" => tool_renew_lease(state, args).await,
        "handover_lease" => tool_handover_lease(state, args).await,
        "rotate_device" => tool_rotate_device(state, args, progress_token).await,
        "release_device" => tool_release_device(state, args).await,
        "release_run" => tool_release_run(state, args).await,
        "run_on_device" => tool_run_on_device(state, args).await,
        "agent_device" => tool_agent_device(state, args).await,
        "install_app" => tool_install_app(state, args).await,
        "open_url" => tool_open_url(state, args).await,
        other => tool_text_err(format!("unknown tool: {other}")),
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

fn safe_adb_shell_arg(raw: &str) -> String {
    if !raw.is_empty()
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'/' | b'.' | b'-' | b'_' | b'~' | b'+'))
    {
        raw.to_string()
    } else {
        format!("'{}'", raw.replace('\'', "'\\''"))
    }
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
            "simctl is only available on a local macOS hub (current hub is remote); use the `agent_device` tool or `run_on_device(tool=\"agent-device\")` instead"
                .into(),
        );
    }
    let driver = dev.and_then(|d| d.info.driver);
    if driver != Some(DriverKind::IosSimulator) {
        let drv_label = driver.map_or("unknown", DriverKind::as_str);
        return Err(format!(
            "simctl only supports local iOS Simulators (device `{}` has driver `{drv_label}`); use the `agent_device` tool or `run_on_device(tool=\"agent-device\")` instead",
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
    let catalog = state.client.catalog().await.ok();
    let status = state.client.status().await.ok();
    tool_text_ok(&json!({
        "devices": devices,
        "catalog": catalog,
        "status": status,
        "summary": {
            "total": total,
            "free": free,
            "leased": leased,
            "offline": offline,
        }
    }))
}

async fn tool_inspect_device(state: &McpState, args: &Value) -> Value {
    let target = args
        .get("device")
        .or_else(|| args.get("device_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let Some(target) = target else {
        return tool_text_err("inspect_device requires `device` (device id, serial, or name)");
    };

    let devices = match state.client.devices().await {
        Ok(ds) => ds,
        Err(e) => return tool_text_err(format!("inspect_device failed: {e}")),
    };
    let Some(dev) = devices
        .into_iter()
        .find(|d| d.info.id == target || d.info.serial == target || d.info.name == target)
    else {
        return tool_text_err(format!("no device matching `{target}`"));
    };
    let active_lease = match dev.lease_id.as_deref() {
        Some(lid) => state.client.get_lease(lid).await.ok(),
        None => None,
    };
    let recent_leases = state
        .client
        .leases(&LeaseListFilter {
            all: true,
            limit: Some(10),
            device: Some(dev.info.id.clone()),
            ..LeaseListFilter::default()
        })
        .await
        .unwrap_or_default();
    let recent_audit = state
        .client
        .audit(&AuditFilter {
            limit: Some(10),
            device: Some(dev.info.id.clone()),
            ..AuditFilter::default()
        })
        .await
        .unwrap_or_default();
    tool_text_ok(&json!({
        "device": dev,
        "active_lease": active_lease,
        "recent_leases": recent_leases,
        "recent_audit": recent_audit,
    }))
}

async fn tool_lease_status(state: &McpState, args: &Value) -> Value {
    if let Some(id) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return match state.client.get_lease(id).await {
            Ok(lease) => {
                let remaining_seconds = if lease.ended_at.is_some() {
                    0
                } else {
                    (lease.expires_at - now()).max(0)
                };
                let access = lease.access.clone();
                let active = lease.ended_at.is_none();
                let mcp_held = state.is_held(&lease.id);
                tool_text_ok(&json!({
                    "lease": lease,
                    "remaining_seconds": remaining_seconds,
                    "active": active,
                    "access": access,
                    "mcp_held": mcp_held,
                }))
            }
            Err(e) => tool_text_err(format!("lease_status failed: {e}")),
        };
    }
    let held_ids = state.held_lease_ids_sync();
    match state.client.leases(&LeaseListFilter::default()).await {
        Ok(leases) => {
            let active_count = leases.iter().filter(|l| l.ended_at.is_none()).count();
            tool_text_ok(&json!({
                "mcp_held_lease_ids": held_ids,
                "leases": leases,
                "active_count": active_count,
            }))
        }
        Err(e) => tool_text_err(format!("lease_status failed: {e}")),
    }
}

async fn tool_hub_status(state: &McpState) -> Value {
    match state.client.status().await {
        Ok(status) => tool_text_ok(&json!({
            "hub_url": state.client.base_url(),
            "version": status.version,
            "agents": status.agents,
            "queue": status.queue,
            "victorialogs": status.victorialogs,
        })),
        Err(e) => tool_text_err(format!("hub_status failed: {e}")),
    }
}

async fn tool_queue_status(state: &McpState) -> Value {
    match state.client.queue().await {
        Ok(queue) => tool_text_ok(&json!({
            "count": queue.waiting.len(),
            "waiting": queue.waiting,
        })),
        Err(e) => tool_text_err(format!("queue_status failed: {e}")),
    }
}

async fn tool_whoami(state: &McpState) -> Value {
    match state.client.whoami().await {
        Ok(who) => tool_text_ok(&serde_json::to_value(&who).unwrap_or_else(|_| json!({}))),
        Err(e) => tool_text_err(format!("whoami failed: {e}")),
    }
}

async fn tool_screenshot_device(state: &McpState, args: &Value) -> Value {
    let lease_id = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let device_id_arg = args
        .get("device_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let bytes_res = if let Some(lid) = lease_id {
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
            } else if let Some(lid) = lease_id {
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
                    "lease_id": lease_id,
                    "mime_type": mime,
                    "bytes": bytes.len(),
                },
                "isError": false
            })
        }
        Err(e) => tool_text_err(format!("screenshot_device failed: {e}")),
    }
}

async fn tool_device_logs(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("device_logs requires `lease_id`");
    };
    let lines = parse_u32_arg(args, "lines").map_or(200, |n| n.clamp(1, 10_000));
    let filter = args
        .get("filter")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    match state.client.lease_logs(lease_id, lines, filter).await {
        Ok(logs) => tool_text_ok(&json!({
            "lease_id": lease_id,
            "lines": lines,
            "filter": filter,
            "bytes": logs.len(),
            "logs": logs,
        })),
        Err(e) => tool_text_err(format!("device_logs failed: {e}")),
    }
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
            state.track_lease(lease.clone(), req);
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

async fn tool_renew_lease(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("renew_lease requires `lease_id`");
    };
    let minutes = parse_u32_arg(args, "minutes");
    match state.client.renew_lease(lease_id, minutes).await {
        Ok(updated) => {
            let remaining_seconds = (updated.expires_at - now()).max(0);
            state.mark_renewed(lease_id, updated.clone(), minutes);
            tool_text_ok(&json!({
                "lease": updated,
                "remaining_seconds": remaining_seconds,
            }))
        }
        Err(e) => tool_text_err(format!("renew_lease failed: {e}")),
    }
}

async fn tool_handover_lease(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("handover_lease requires `lease_id`");
    };
    let minutes = parse_u32_arg(args, "minutes");
    match state.client.handover_lease(lease_id, minutes).await {
        Ok(resp) => tool_text_ok(&serde_json::to_value(&resp).unwrap_or_else(|_| json!({}))),
        Err(e) => tool_text_err(format!("handover_lease failed: {e}")),
    }
}

async fn tool_rotate_device(state: &McpState, args: &Value, progress_token: Option<&Value>) -> Value {
    let Some(lease_id) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("rotate_device requires `lease_id`");
    };
    let stop = args.get("stop").and_then(Value::as_bool).unwrap_or(false);

    // Keep the previous lease tracked & active until the replacement succeeds (atomic swap!).
    let prev_held = state.get_held_lease(lease_id);
    let prev_lease = match state.client.get_lease(lease_id).await {
        Ok(l) => l,
        Err(e) => return tool_text_err(format!("lookup lease {lease_id} failed: {e}")),
    };
    if prev_lease.ended_at.is_some() {
        let _ = state.untrack_lease(lease_id);
        return tool_text_err(format!("lease {lease_id} has already ended"));
    }

    let mut next_req = prev_held.map_or_else(
        || LeaseRequest {
            platform: Some(prev_lease.platform.as_str().to_string()),
            purpose: prev_lease.purpose.clone().or_else(|| Some("mcp:rotate".into())),
            agent_device: prev_lease.access.as_ref().is_some_and(|a| a.agent_device_url.is_some()),
            run_id: prev_lease.run_id.clone(),
            label: prev_lease.label.clone(),
            requester: Some("mcp".into()),
            ..LeaseRequest::default()
        },
        |h| h.request,
    );

    if next_req.platform.is_none() {
        next_req.platform = Some(prev_lease.platform.as_str().to_string());
    }
    next_req.device = None;
    next_req.lease_id = None;
    next_req.sticky = Some(false);

    if let Some(p) = args.get("platform").and_then(Value::as_str) {
        let Some(parsed) = Platform::parse(p) else {
            return tool_text_err(format!("unknown platform `{p}` (use android or ios)"));
        };
        next_req.platform = Some(parsed.as_str().to_string());
    }
    if let Some(k) = args.get("kind").and_then(Value::as_str) {
        let Some(parsed) = DeviceKind::parse(k) else {
            return tool_text_err(format!("unknown kind `{k}` (use real or virtual)"));
        };
        next_req.kind = Some(parsed.as_str().to_string());
    }
    if let Some(drv) = args.get("driver").and_then(Value::as_str) {
        let Some(parsed) = DriverKind::parse(drv) else {
            return tool_text_err(format!(
                "unknown driver `{drv}` (use android-usb, android-emulator, ios-physical, ios-simulator, vphone)"
            ));
        };
        let drv_str = parsed.as_str().to_string();
        next_req.requires.retain(|r| DriverKind::parse(r).is_none());
        next_req.requires.push(drv_str);
    }
    if let Some(m) = args.get("model").and_then(Value::as_str) {
        next_req.model = Some(m.to_string());
    }
    if let Some(o) = args.get("os").and_then(Value::as_str) {
        next_req.os = Some(o.to_string());
    }
    if let Some(min_os) = parse_u32_arg(args, "min_os") {
        next_req.min_os = Some(min_os);
    }
    if let Some(c) = args.get("class").and_then(Value::as_str) {
        next_req.class = Some(c.to_string());
    }
    if let Some(m) = args.get("mode").and_then(Value::as_str) {
        let Some(parsed) = LeaseMode::parse(m) else {
            return tool_text_err(format!("unknown mode `{m}` (use slim or full)"));
        };
        next_req.mode = Some(parsed);
    }
    if let Some(mins) = parse_u32_arg(args, "minutes") {
        next_req.minutes = Some(mins);
    }
    if let Some(w) = parse_u32_arg(args, "wait") {
        next_req.wait = Some(w);
    }
    if let Some(ad) = args.get("agent_device").and_then(Value::as_bool) {
        next_req.agent_device = ad;
    }

    if !next_req.exclude_devices.iter().any(|d| d == &prev_lease.device_id) {
        next_req.exclude_devices.push(prev_lease.device_id.clone());
    }
    for extra in parse_string_vec_arg(args, "exclude_devices") {
        if !next_req.exclude_devices.iter().any(|d| d == &extra) {
            next_req.exclude_devices.push(extra);
        }
    }

    let new_lease = match run_with_progress(
        state,
        progress_token,
        "Acquiring replacement device before releasing current lease...",
        "Waiting for replacement device allocation or boot...",
        state.client.create_lease(&next_req, None),
    )
    .await
    {
        Ok(l) => l,
        Err(e) => {
            return tool_text_err(format!(
                "rotate_device failed (previous lease {lease_id} kept active): {e}"
            ));
        }
    };

    state.track_lease(new_lease.clone(), next_req);
    state.emit_progress(
        progress_token,
        80,
        Some(100),
        "Replacement lease ready; releasing previous lease...",
    );

    let prev_warning = match state.client.release_lease(lease_id, stop).await {
        Err(e) if !e.is_not_found() && !e.is_gone() => Some(format!("previous lease {lease_id} release failed: {e}")),
        _ => None,
    };
    let _ = state.untrack_lease(lease_id);
    state.disconnect_lease_adb(&prev_lease).await;

    state.emit_progress(
        progress_token,
        100,
        Some(100),
        &format!("Rotated to lease {} on {}", new_lease.id, new_lease.device_id),
    );
    tool_text_ok(&json!({
        "released_lease_id": lease_id,
        "previous_device_id": prev_lease.device_id,
        "previous_release_warning": prev_warning,
        "lease": new_lease,
    }))
}

async fn tool_release_device(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("release_device requires `lease_id`");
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

    let lease_for_adb = match state.get_held_lease(lease_id) {
        Some(h) => Some(h.lease),
        None => state.client.get_lease(lease_id).await.ok(),
    };
    match state.client.release_lease(lease_id, stop).await {
        Ok(()) => {
            let _ = state.untrack_lease(lease_id);
            if let Some(l) = lease_for_adb {
                state.disconnect_lease_adb(&l).await;
            }
            tool_text_ok(&json!({ "ok": true, "lease_id": lease_id }))
        }
        Err(e) => tool_text_err(format!("release_device failed: {e}")),
    }
}

async fn tool_release_run(state: &McpState, args: &Value) -> Value {
    let Some(run_id) = args
        .get("run_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("release_run requires `run_id`");
    };
    let stop = args.get("stop").and_then(Value::as_bool).unwrap_or(false);
    match state.client.release_run(run_id, stop).await {
        Ok(resp) => {
            for lid in &resp.released_leases {
                if let Some(entry) = state.untrack_lease(lid) {
                    state.disconnect_lease_adb(&entry.lease).await;
                }
            }
            tool_text_ok(&serde_json::to_value(&resp).unwrap_or_else(|_| json!({})))
        }
        Err(e) => tool_text_err(format!("release_run failed: {e}")),
    }
}

async fn tool_run_on_device(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("run_on_device requires `lease_id`");
    };
    let Some(tool) = args.get("tool").and_then(Value::as_str) else {
        return tool_text_err("run_on_device requires `tool` ('simctl' | 'adb' | 'agent-device')");
    };
    let cmd_args = parse_string_vec_arg(args, "args");
    if cmd_args.is_empty() {
        return tool_text_err("run_on_device requires a non-empty `args` array");
    }

    let lease = match state.client.get_lease(lease_id).await {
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

async fn tool_agent_device(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("agent_device requires `lease_id`");
    };

    let lease = match state.client.get_lease(lease_id).await {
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

async fn tool_install_app(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("install_app requires `lease_id`");
    };
    let Some(path) = args
        .get("path")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("install_app requires `path`");
    };

    let lease = match state.client.get_lease(lease_id).await {
        Ok(l) => l,
        Err(e) => return tool_text_err(format!("lookup lease {lease_id} failed: {e}")),
    };
    if lease.ended_at.is_some() {
        return tool_text_err(format!("lease {lease_id} has already ended"));
    }
    let dev = lookup_device(state, &lease.device_id).await;

    match lease.platform {
        Platform::Android => {
            let target = match resolve_android_adb_target(state, &lease, dev.as_ref()).await {
                Ok(t) => t,
                Err(msg) => return tool_text_err(msg),
            };
            let cmd = vec!["install".to_string(), "-r".to_string(), path.to_string()];
            match run_adb_captured(state.runner.as_ref(), &target.serial, target.adb_port, &cmd).await {
                Ok(out) => tool_structured(
                    &json!({
                        "ok": out.success(),
                        "lease_id": lease.id,
                        "device_id": lease.device_id,
                        "method": "adb",
                        "path": path,
                        "status": out.status,
                        "stdout": out.stdout_str(),
                        "stderr": out.stderr_str(),
                    }),
                    !out.success(),
                ),
                Err(e) => tool_text_err(format!("install_app via adb failed: {e:#}")),
            }
        }
        Platform::Ios => {
            if let Ok(target) = resolve_local_simctl_target(state, &lease, dev.as_ref()) {
                let cmd = vec!["install".to_string(), path.to_string()];
                return match run_simctl_captured(
                    state.runner.as_ref(),
                    &target.udid,
                    target.device_set.as_deref(),
                    &cmd,
                )
                .await
                {
                    Ok(out) => tool_structured(
                        &json!({
                            "ok": out.success(),
                            "lease_id": lease.id,
                            "device_id": lease.device_id,
                            "method": "simctl",
                            "path": path,
                            "status": out.status,
                            "stdout": out.stdout_str(),
                            "stderr": out.stderr_str(),
                        }),
                        !out.success(),
                    ),
                    Err(e) => tool_text_err(format!("install_app via simctl failed: {e:#}")),
                };
            }
            let Some(access) = lease.access.as_ref().filter(|a| a.agent_device_url.is_some()) else {
                return tool_text_err(
                    "remote or physical iOS install requires agent_device enabled on the lease (re-lease with agent_device=true)",
                );
            };
            let params = json!({
                "session": format!("farm-{}", lease.id),
                "command": "install",
                "positionals": [path],
                "flags": {},
            });
            match state
                .client
                .agent_device_rpc(access, "agent_device.command", params)
                .await
            {
                Ok(res) => tool_text_ok(&json!({
                    "ok": true,
                    "lease_id": lease.id,
                    "device_id": lease.device_id,
                    "method": "agent_device_rpc",
                    "path": path,
                    "result": res,
                })),
                Err(e) => tool_text_err(format!(
                    "install_app via agent_device_rpc failed: {e} (hint: for remote iOS hosts, a local file on this machine requires upload via `/upload/preflight` — run `run_on_device(tool=\"agent-device\", args=[\"install\", \"{path}\"])` or `farm install` with a local `agent-device` CLI, or pass an app path accessible on the remote agent host)"
                )),
            }
        }
    }
}

async fn tool_open_url(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args
        .get("lease_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("open_url requires `lease_id`");
    };
    let Some(url) = args
        .get("url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return tool_text_err("open_url requires `url`");
    };
    if url.bytes().any(|b| matches!(b, b'\0' | b'\r' | b'\n')) {
        return tool_text_err("open_url `url` must not contain NUL or newline characters");
    }

    let lease = match state.client.get_lease(lease_id).await {
        Ok(l) => l,
        Err(e) => return tool_text_err(format!("lookup lease {lease_id} failed: {e}")),
    };
    if lease.ended_at.is_some() {
        return tool_text_err(format!("lease {lease_id} has already ended"));
    }
    let dev = lookup_device(state, &lease.device_id).await;

    match lease.platform {
        Platform::Android => {
            let target = match resolve_android_adb_target(state, &lease, dev.as_ref()).await {
                Ok(t) => t,
                Err(msg) => return tool_text_err(msg),
            };
            let cmd = vec![
                "shell".to_string(),
                "am".to_string(),
                "start".to_string(),
                "-a".to_string(),
                "android.intent.action.VIEW".to_string(),
                "-d".to_string(),
                safe_adb_shell_arg(url),
            ];
            match run_adb_captured(state.runner.as_ref(), &target.serial, target.adb_port, &cmd).await {
                Ok(out) => tool_structured(
                    &json!({
                        "ok": out.success(),
                        "lease_id": lease.id,
                        "device_id": lease.device_id,
                        "method": "adb",
                        "url": url,
                        "status": out.status,
                        "stdout": out.stdout_str(),
                        "stderr": out.stderr_str(),
                    }),
                    !out.success(),
                ),
                Err(e) => tool_text_err(format!("open_url via adb failed: {e:#}")),
            }
        }
        Platform::Ios => {
            if let Ok(target) = resolve_local_simctl_target(state, &lease, dev.as_ref()) {
                let cmd = vec!["openurl".to_string(), url.to_string()];
                return match run_simctl_captured(
                    state.runner.as_ref(),
                    &target.udid,
                    target.device_set.as_deref(),
                    &cmd,
                )
                .await
                {
                    Ok(out) => tool_structured(
                        &json!({
                            "ok": out.success(),
                            "lease_id": lease.id,
                            "device_id": lease.device_id,
                            "method": "simctl",
                            "url": url,
                            "status": out.status,
                            "stdout": out.stdout_str(),
                            "stderr": out.stderr_str(),
                        }),
                        !out.success(),
                    ),
                    Err(e) => tool_text_err(format!("open_url via simctl failed: {e:#}")),
                };
            }
            let Some(access) = lease.access.as_ref().filter(|a| a.agent_device_url.is_some()) else {
                return tool_text_err(
                    "remote or physical iOS open_url requires agent_device enabled on the lease (re-lease with agent_device=true)",
                );
            };
            let params = json!({
                "session": format!("farm-{}", lease.id),
                "command": "open",
                "positionals": [url],
                "flags": {},
            });
            match state
                .client
                .agent_device_rpc(access, "agent_device.command", params)
                .await
            {
                Ok(res) => tool_text_ok(&json!({
                    "ok": true,
                    "lease_id": lease.id,
                    "device_id": lease.device_id,
                    "method": "agent_device_rpc",
                    "url": url,
                    "result": res,
                })),
                Err(e) => tool_text_err(format!("open_url via agent_device_rpc failed: {e}")),
            }
        }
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
    async fn mcp_protocol_negotiation_tools_resources_prompts_and_logging() {
        let client = FarmClient::new("http://127.0.0.1:1", None).unwrap();
        let mut state = McpState::with_runner(client, Arc::new(FakeRunner::new()));

        // Negotiates supported client protocol version, falls back to 2025-11-25 on unknown.
        let init_2025 = handle_rpc(
            &mut state,
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}"#,
        )
        .await
        .unwrap();
        assert_eq!(init_2025["result"]["protocolVersion"], "2025-06-18");
        assert_eq!(init_2025["result"]["capabilities"]["tools"]["listChanged"], false);
        assert_eq!(init_2025["result"]["capabilities"]["resources"]["listChanged"], false);
        assert_eq!(init_2025["result"]["capabilities"]["prompts"]["listChanged"], false);
        assert!(init_2025["result"]["capabilities"]["logging"].is_object());

        let init_fallback = handle_rpc(
            &mut state,
            r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2099-01-01"}}"#,
        )
        .await
        .unwrap();
        assert_eq!(init_fallback["result"]["protocolVersion"], "2025-11-25");

        // All 18 tools expose annotations + inputSchema + outputSchema.
        let tools_resp = handle_rpc(&mut state, r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#)
            .await
            .unwrap();
        let tools = tools_resp["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 18);
        for tool in tools {
            assert!(tool["annotations"]["title"].is_string());
            assert!(tool["annotations"]["readOnlyHint"].is_boolean());
            assert!(tool["annotations"]["destructiveHint"].is_boolean());
            assert!(tool["annotations"]["idempotentHint"].is_boolean());
            assert!(tool["annotations"]["openWorldHint"].is_boolean());
            assert_eq!(tool["inputSchema"]["type"], "object");
            assert_eq!(tool["outputSchema"]["type"], "object");
        }

        // All 6 resources advertised, starting with farm://instructions.
        let res_list = handle_rpc(&mut state, r#"{"jsonrpc":"2.0","id":4,"method":"resources/list"}"#)
            .await
            .unwrap();
        let resources = res_list["result"]["resources"].as_array().unwrap();
        assert_eq!(resources.len(), 6);
        assert_eq!(resources[0]["uri"], URI_INSTRUCTIONS);

        // All 3 prompts advertised and retrievable.
        let prompts_list = handle_rpc(&mut state, r#"{"jsonrpc":"2.0","id":5,"method":"prompts/list"}"#)
            .await
            .unwrap();
        let prompts = prompts_list["result"]["prompts"].as_array().unwrap();
        assert_eq!(prompts.len(), 3);

        for name in [PROMPT_MOBILE_E2E, PROMPT_VISUAL_QA, PROMPT_DEBUG_CRASH] {
            let req = json!({
                "jsonrpc": "2.0",
                "id": name,
                "method": "prompts/get",
                "params": { "name": name, "arguments": { "platform": "ios" } }
            });
            let resp = handle_rpc(&mut state, &req.to_string()).await.unwrap();
            assert_ne!(resp["result"]["messages"].as_array().unwrap().len(), 0);
        }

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
    fn safe_adb_shell_arg_protects_metacharacters() {
        assert_eq!(
            safe_adb_shell_arg("https://example.com/home"),
            "https://example.com/home"
        );
        assert_eq!(
            safe_adb_shell_arg("https://example.com/a?x=1&y=2"),
            "'https://example.com/a?x=1&y=2'"
        );
        assert_eq!(safe_adb_shell_arg("myapp://o'reilly;id"), "'myapp://o'\\''reilly;id'");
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
                device_selector: sel.map(str::to_string),
                ..Access::default()
            }),
        };

        let local_state = McpState::with_runner(
            FarmClient::new("http://127.0.0.1:8780", None).unwrap(),
            Arc::new(FakeRunner::new()),
        );
        let remote_runner = Arc::new(FakeRunner::new());
        let remote_state = McpState::with_runner(
            FarmClient::new("https://farm.example.com", None).unwrap(),
            remote_runner.clone(),
        );

        // simctl: allowed on local IosSimulator, reads props["simctl_device_set"].
        let sim_dev = make_dev(
            Platform::Ios,
            DriverKind::IosSimulator,
            "11111111-1111-4111-8111-111111111111",
            BTreeMap::from([("simctl_device_set".into(), "/custom/set".into())]),
        );
        let sim_lease = make_lease(
            Platform::Ios,
            &sim_dev.info.id,
            None,
            Some("11111111-1111-4111-8111-111111111111"),
        );
        let ok_sim = resolve_local_simctl_target(&local_state, &sim_lease, Some(&sim_dev)).unwrap();
        assert_eq!(ok_sim.udid, "11111111-1111-4111-8111-111111111111");
        assert_eq!(ok_sim.device_set.as_deref(), Some("/custom/set"));

        // simctl: rejected on remote hub, physical iPhone, and vphone.
        assert!(resolve_local_simctl_target(&remote_state, &sim_lease, Some(&sim_dev)).is_err());
        let vphone_dev = make_dev(Platform::Ios, DriverKind::Vphone, "vm-1", BTreeMap::new());
        assert!(resolve_local_simctl_target(&local_state, &sim_lease, Some(&vphone_dev)).is_err());
        let phys_dev = make_dev(Platform::Ios, DriverKind::IosPhysical, "00008030", BTreeMap::new());
        assert!(resolve_local_simctl_target(&local_state, &sim_lease, Some(&phys_dev)).is_err());

        // adb: bridged remote target auto-connects and uses adb_port = None (never leaks 5038!).
        let emu_dev = make_dev(
            Platform::Android,
            DriverKind::AndroidEmulator,
            "emulator-5586",
            BTreeMap::from([("adb_server_port".into(), "5038".into())]),
        );
        let bridge_lease = make_lease(Platform::Android, &emu_dev.info.id, Some("100.64.0.10:15001"), None);
        remote_runner.push_ok(b"connected to 100.64.0.10:15001\n".to_vec());
        let bridged = resolve_android_adb_target(&remote_state, &bridge_lease, Some(&emu_dev))
            .await
            .unwrap();
        assert_eq!(bridged.serial, "100.64.0.10:15001");
        assert_eq!(bridged.adb_port, None);
        assert_eq!(remote_runner.recorded().len(), 1);
        assert_eq!(remote_runner.recorded()[0].args, vec!["connect", "100.64.0.10:15001"]);

        // adb: local non-bridge emulator uses props["adb_server_port"] = Some(5038).
        let local_emu_lease = make_lease(Platform::Android, &emu_dev.info.id, None, Some("emulator-5586"));
        let local_adb = resolve_android_adb_target(&local_state, &local_emu_lease, Some(&emu_dev))
            .await
            .unwrap();
        assert_eq!(local_adb.serial, "emulator-5586");
        assert_eq!(local_adb.adb_port, Some(5038));
    }
}

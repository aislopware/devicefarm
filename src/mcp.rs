//! Pure-Rust stdio Model Context Protocol (MCP) JSON-RPC 2.0 server (`farm mcp`).
//!
//! Exposes 7 device-farm tools (`list_devices`, `lease_device`, `lease_status`,
//! `run_on_device`, `rotate_device`, `release_device`, `screenshot_device`) and
//! the `farm://instructions` resource. Automatically renews MCP-held leases and
//! releases all of them on stdin EOF or termination signal.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;

use crate::agent::runner::{CommandRunner, CommandSpec, RealRunner};
use crate::api::{FarmClient, LeaseListFilter};
use crate::passthrough::{run_adb_captured, run_simctl_captured};
use crate::proto::{LeaseMode, LeaseRequest, LeaseView, Platform};

const PROTOCOL_VERSION: &str = "2025-03-26";
const INSTRUCTIONS_URI: &str = "farm://instructions";

#[derive(Clone, Debug)]
struct HeldLease {
    lease: LeaseView,
    ttl_minutes: u32,
    last_renewed: i64,
    request: LeaseRequest,
}

/// Mutable state for an MCP session (shared between stdio loop, RPC handler and renew task).
pub struct McpState {
    client: FarmClient,
    runner: Arc<dyn CommandRunner>,
    held: Arc<Mutex<HashMap<String, HeldLease>>>,
    initialized: bool,
}

impl McpState {
    pub fn new(client: FarmClient) -> Self {
        Self::with_runner(client, Arc::new(RealRunner))
    }

    pub fn with_runner(client: FarmClient, runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            client,
            runner,
            held: Arc::new(Mutex::new(HashMap::new())),
            initialized: false,
        }
    }

    pub async fn held_lease_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.held.lock().await.keys().cloned().collect();
        ids.sort();
        ids
    }

    /// Best-effort release of every active lease acquired during this MCP session.
    pub async fn release_all(&self) {
        let ids: Vec<String> = {
            let mut map = self.held.lock().await;
            let keys = map.keys().cloned().collect();
            map.clear();
            keys
        };
        for id in ids {
            if let Err(e) = self.client.release_lease(&id, false).await {
                tracing::warn!(lease_id = %id, "mcp release on shutdown failed: {e}");
            }
        }
    }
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

fn tool_text_ok(payload: &Value) -> Value {
    let text = serde_json::to_string_pretty(payload).unwrap_or_else(|_| payload.to_string());
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": false,
    })
}

fn tool_text_err(message: impl Into<String>) -> Value {
    json!({
        "content": [{ "type": "text", "text": message.into() }],
        "isError": true,
    })
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "list_devices",
            "description": "List physical and virtual devices, virtual catalog templates, and hub status.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "platform": { "type": "string", "enum": ["android", "ios"] },
                    "free_only": { "type": "boolean", "description": "Only include currently unleased, ready/stopped devices." }
                }
            }
        },
        {
            "name": "lease_device",
            "description": "Acquire an exclusive device lease. MCP automatically renews held leases and releases them when the session closes.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "platform": { "type": "string", "enum": ["android", "ios"] },
                    "kind": { "type": "string", "enum": ["real", "virtual"] },
                    "class": { "type": "string" },
                    "model": { "type": "string" },
                    "os": { "type": "string", "description": "OS version or range (e.g. '18.5', '>=18', '17..19')." },
                    "min_os": { "type": "integer" },
                    "device": { "type": "string", "description": "Specific device id, serial, or name." },
                    "mode": { "type": "string", "enum": ["slim", "full"] },
                    "except": { "type": "array", "items": { "type": "string" } },
                    "baseline": { "type": "string" },
                    "image_tag": { "type": "string" },
                    "requires": { "type": "array", "items": { "type": "string" } },
                    "sticky": { "type": "boolean" },
                    "ephemeral": { "type": "boolean" },
                    "wait": { "type": "integer", "description": "Seconds to wait in queue if busy." },
                    "minutes": { "type": "integer", "description": "Lease TTL in minutes." },
                    "purpose": { "type": "string" },
                    "run_id": { "type": "string" },
                    "label": { "type": "string" },
                    "agent_device": { "type": "boolean", "description": "Start a pinned agent-device proxy for this lease." }
                }
            }
        },
        {
            "name": "lease_status",
            "description": "Inspect one lease by lease_id, or list active MCP-held and caller leases.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": { "type": "string" }
                }
            }
        },
        {
            "name": "run_on_device",
            "description": "Run a guarded simctl, adb, or agent-device command scoped strictly to a leased device.",
            "inputSchema": {
                "type": "object",
                "required": ["lease_id", "tool", "args"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "tool": { "type": "string", "enum": ["simctl", "adb", "agent-device"] },
                    "args": { "type": "array", "items": { "type": "string" } }
                }
            }
        },
        {
            "name": "rotate_device",
            "description": "Release an active lease and acquire a fresh replacement device matching the same or updated selector.",
            "inputSchema": {
                "type": "object",
                "required": ["lease_id"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "stop": { "type": "boolean" },
                    "platform": { "type": "string", "enum": ["android", "ios"] },
                    "model": { "type": "string" },
                    "wait": { "type": "integer" }
                }
            }
        },
        {
            "name": "release_device",
            "description": "Release a leased device (pass lease_id='all' to release every MCP-held lease).",
            "inputSchema": {
                "type": "object",
                "required": ["lease_id"],
                "properties": {
                    "lease_id": { "type": "string" },
                    "stop": { "type": "boolean", "description": "Also shut down a virtual device." }
                }
            }
        },
        {
            "name": "screenshot_device",
            "description": "Capture a screenshot (PNG) from a leased device or device_id and return an MCP image block.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": { "type": "string" },
                    "device_id": { "type": "string" }
                }
            }
        }
    ])
}

/// Pure JSON-RPC 2.0 line handler (100% unit- and fuzz-testable without spawning stdio).
///
/// Returns `None` for blank lines or JSON-RPC notifications (requests without `id`).
pub async fn handle_rpc(state: &mut McpState, line: &str) -> Option<Value> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return None;
    }
    let val: Value = match serde_json::from_str(trimmed) {
        Ok(v) => v,
        Err(e) => return Some(rpc_err(&Value::Null, -32700, format!("parse error: {e}"))),
    };
    let Some(obj) = val.as_object() else {
        return Some(rpc_err(&Value::Null, -32600, "JSON-RPC request must be an object"));
    };
    let id_opt = obj.get("id");
    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        return id_opt.map(|id| rpc_err(id, -32600, "missing method"));
    };

    // JSON-RPC notifications have no `id` and must not elicit a response.
    let Some(id) = id_opt else {
        if method == "notifications/initialized" {
            state.initialized = true;
        }
        return None;
    };

    let params = obj.get("params").cloned().unwrap_or_else(|| json!({}));
    match method {
        "initialize" => {
            state.initialized = true;
            Some(rpc_ok(
                id,
                &json!({
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {
                        "tools": {},
                        "resources": {}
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
        "tools/list" => Some(rpc_ok(id, &json!({ "tools": tool_definitions() }))),
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(rpc_err(id, -32602, "tools/call requires params.name"));
            };
            let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            let result = dispatch_tool(state, name, &args).await;
            Some(rpc_ok(id, &result))
        }
        "resources/list" => Some(rpc_ok(
            id,
            &json!({
                "resources": [{
                    "uri": INSTRUCTIONS_URI,
                    "name": "Farm Agent Instructions",
                    "description": "Operating guide for leasing and driving Android & iOS devices with farm.",
                    "mimeType": "text/markdown"
                }]
            }),
        )),
        "resources/read" => {
            let Some(uri) = params.get("uri").and_then(Value::as_str) else {
                return Some(rpc_err(id, -32602, "resources/read requires params.uri"));
            };
            if uri == INSTRUCTIONS_URI {
                Some(rpc_ok(
                    id,
                    &json!({
                        "contents": [{
                            "uri": INSTRUCTIONS_URI,
                            "mimeType": "text/markdown",
                            "text": crate::setup::instructions_markdown()
                        }]
                    }),
                ))
            } else {
                Some(rpc_err(id, -32002, format!("unknown resource URI: {uri}")))
            }
        }
        other => Some(rpc_err(id, -32601, format!("method not found: {other}"))),
    }
}

async fn dispatch_tool(state: &McpState, name: &str, args: &Value) -> Value {
    match name {
        "list_devices" => tool_list_devices(state, args).await,
        "lease_device" => tool_lease_device(state, args).await,
        "lease_status" => tool_lease_status(state, args).await,
        "run_on_device" => tool_run_on_device(state, args).await,
        "rotate_device" => tool_rotate_device(state, args).await,
        "release_device" => tool_release_device(state, args).await,
        "screenshot_device" => tool_screenshot_device(state, args).await,
        other => tool_text_err(format!("unknown tool: {other}")),
    }
}

async fn tool_list_devices(state: &McpState, args: &Value) -> Value {
    let platform_filter = args.get("platform").and_then(Value::as_str);
    let free_only = args.get("free_only").and_then(Value::as_bool).unwrap_or(false);
    let devices = match state.client.devices().await {
        Ok(mut d) => {
            if let Some(p) = platform_filter {
                d.retain(|dev| dev.info.platform.as_str().eq_ignore_ascii_case(p));
            }
            if free_only {
                d.retain(|dev| dev.online && !dev.disabled && dev.lease_id.is_none());
            }
            d
        }
        Err(e) => return tool_text_err(format!("list_devices failed: {e}")),
    };
    let catalog = state.client.catalog().await.ok();
    let status = state.client.status().await.ok();
    tool_text_ok(&json!({
        "devices": devices,
        "catalog": catalog,
        "status": status,
    }))
}

fn parse_lease_request(args: &Value) -> LeaseRequest {
    let s = |k: &str| args.get(k).and_then(Value::as_str).map(str::to_string);
    let u = |k: &str| args.get(k).and_then(Value::as_u64).map(|v| v as u32);
    let v = |k: &str| {
        args.get(k)
            .and_then(Value::as_array)
            .map_or_default(|arr| arr.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
    };
    LeaseRequest {
        platform: s("platform"),
        kind: s("kind"),
        class: s("class"),
        model: s("model"),
        min_os: u("min_os"),
        os: s("os"),
        device: s("device"),
        minutes: u("minutes"),
        sticky: args.get("sticky").and_then(Value::as_bool),
        wait: u("wait"),
        purpose: s("purpose").or_else(|| Some("mcp".into())),
        agent_device: args.get("agent_device").and_then(Value::as_bool).unwrap_or(false),
        mode: s("mode").and_then(|m| LeaseMode::parse(&m)),
        except: v("except"),
        baseline: s("baseline"),
        image_tag: s("image_tag"),
        requires: v("requires"),
        ephemeral: args.get("ephemeral").and_then(Value::as_bool).unwrap_or(false),
        run_id: s("run_id"),
        label: s("label"),
        lease_id: s("lease_id"),
        requester: Some("mcp".into()),
    }
}

async fn tool_lease_device(state: &McpState, args: &Value) -> Value {
    let req = parse_lease_request(args);
    match state.client.create_lease(&req, None).await {
        Ok(lease) => {
            let ttl_minutes = ((lease.expires_at - lease.created_at).max(60) / 60) as u32;
            state.held.lock().await.insert(
                lease.id.clone(),
                HeldLease {
                    lease: lease.clone(),
                    ttl_minutes,
                    last_renewed: crate::util::now(),
                    request: req,
                },
            );
            tool_text_ok(&serde_json::to_value(&lease).unwrap_or_else(|_| json!({})))
        }
        Err(e) => tool_text_err(format!("lease_device failed: {e}")),
    }
}

async fn tool_lease_status(state: &McpState, args: &Value) -> Value {
    if let Some(id) = args.get("lease_id").and_then(Value::as_str) {
        return match state.client.get_lease(id).await {
            Ok(lease) => tool_text_ok(&serde_json::to_value(&lease).unwrap_or_else(|_| json!({}))),
            Err(e) => tool_text_err(format!("lease_status failed: {e}")),
        };
    }
    let held_ids = state.held_lease_ids().await;
    match state.client.leases(&LeaseListFilter::default()).await {
        Ok(leases) => tool_text_ok(&json!({
            "mcp_held_lease_ids": held_ids,
            "leases": leases,
        })),
        Err(e) => tool_text_err(format!("lease_status failed: {e}")),
    }
}

async fn tool_run_on_device(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args.get("lease_id").and_then(Value::as_str) else {
        return tool_text_err("run_on_device requires `lease_id`");
    };
    let Some(tool) = args.get("tool").and_then(Value::as_str) else {
        return tool_text_err("run_on_device requires `tool` ('simctl' | 'adb' | 'agent-device')");
    };
    let cmd_args: Vec<String> = args
        .get("args")
        .and_then(Value::as_array)
        .map_or_default(|arr| arr.iter().filter_map(|v| v.as_str().map(str::to_string)).collect());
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
            if lease.platform != Platform::Ios {
                return tool_text_err("simctl can only run on iOS leases");
            }
            let udid = lease
                .access
                .as_ref()
                .and_then(|a| a.device_selector.as_deref())
                .unwrap_or(&lease.device_id);
            let set_path = crate::local::paths().ios_set;
            let set_opt = set_path.exists().then(|| set_path.display().to_string());
            run_simctl_captured(state.runner.as_ref(), udid, set_opt.as_deref(), &cmd_args).await
        }
        "adb" => {
            if lease.platform != Platform::Android {
                return tool_text_err("adb can only run on Android leases");
            }
            let serial = lease
                .access
                .as_ref()
                .and_then(|a| a.adb.as_deref().or(a.device_selector.as_deref()))
                .unwrap_or(&lease.device_id);
            run_adb_captured(state.runner.as_ref(), serial, None, &cmd_args).await
        }
        "agent-device" => {
            let Some(access) = &lease.access else {
                return tool_text_err("lease has no active access endpoints");
            };
            let (Some(url), Some(tok)) = (&access.agent_device_url, &access.agent_device_token) else {
                return tool_text_err("lease does not have agent_device enabled; re-lease with agent_device=true");
            };
            let spec = CommandSpec::new("agent-device")
                .args(cmd_args)
                .env("AGENT_DEVICE_DAEMON_BASE_URL", url)
                .env("AGENT_DEVICE_DAEMON_AUTH_TOKEN", tok)
                .timeout(Duration::from_secs(120));
            state.runner.run(spec).await
        }
        other => return tool_text_err(format!("unsupported tool `{other}`")),
    };

    match output {
        Ok(out) => tool_text_ok(&json!({
            "status": out.status,
            "success": out.success(),
            "stdout": out.stdout_str(),
            "stderr": out.stderr_str(),
        })),
        Err(e) => tool_text_err(format!("run_on_device failed: {e}")),
    }
}

async fn tool_rotate_device(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args.get("lease_id").and_then(Value::as_str) else {
        return tool_text_err("rotate_device requires `lease_id`");
    };
    let stop = args.get("stop").and_then(Value::as_bool).unwrap_or(false);

    let prev_held = state.held.lock().await.remove(lease_id);
    let prev_lease = match &prev_held {
        Some(h) => Some(h.lease.clone()),
        None => state.client.get_lease(lease_id).await.ok(),
    };
    let prev_device_id = prev_lease.as_ref().map(|l| l.device_id.clone());

    let mut next_req = prev_held.map_or_else(
        || LeaseRequest {
            platform: prev_lease.as_ref().map(|l| l.platform.as_str().into()),
            purpose: Some("mcp:rotate".into()),
            ..LeaseRequest::default()
        },
        |h| h.request,
    );
    next_req.device = None;
    next_req.sticky = Some(false);
    if let Some(p) = args.get("platform").and_then(Value::as_str) {
        next_req.platform = Some(p.to_string());
    }
    if let Some(m) = args.get("model").and_then(Value::as_str) {
        next_req.model = Some(m.to_string());
    }
    if let Some(w) = args.get("wait").and_then(Value::as_u64) {
        next_req.wait = Some(w as u32);
    }

    // Prefer picking another free device explicitly before releasing, or release first then re-allocate.
    let candidate = state.client.devices().await.ok().and_then(|devs| {
        devs.into_iter().find(|d| {
            d.online
                && !d.disabled
                && d.lease_id.is_none()
                && prev_device_id.as_deref() != Some(d.info.id.as_str())
                && next_req
                    .platform
                    .as_deref()
                    .is_none_or(|p| d.info.platform.as_str().eq_ignore_ascii_case(p))
        })
    });
    if let Some(cand) = candidate {
        next_req.device = Some(cand.info.id);
    }

    if let Err(e) = state.client.release_lease(lease_id, stop).await {
        return tool_text_err(format!("release previous lease {lease_id} failed: {e}"));
    }
    match state.client.create_lease(&next_req, None).await {
        Ok(lease) => {
            let ttl_minutes = ((lease.expires_at - lease.created_at).max(60) / 60) as u32;
            state.held.lock().await.insert(
                lease.id.clone(),
                HeldLease {
                    lease: lease.clone(),
                    ttl_minutes,
                    last_renewed: crate::util::now(),
                    request: next_req,
                },
            );
            tool_text_ok(&json!({
                "released_lease_id": lease_id,
                "lease": lease,
            }))
        }
        Err(e) => tool_text_err(format!("released {lease_id}, but acquiring replacement failed: {e}")),
    }
}

async fn tool_release_device(state: &McpState, args: &Value) -> Value {
    let Some(lease_id) = args.get("lease_id").and_then(Value::as_str) else {
        return tool_text_err("release_device requires `lease_id`");
    };
    let stop = args.get("stop").and_then(Value::as_bool).unwrap_or(false);
    if lease_id == "all" {
        let ids = state.held_lease_ids().await;
        let mut released = Vec::new();
        for id in ids {
            if state.client.release_lease(&id, stop).await.is_ok() {
                state.held.lock().await.remove(&id);
                released.push(id);
            }
        }
        return tool_text_ok(&json!({ "released": released }));
    }
    match state.client.release_lease(lease_id, stop).await {
        Ok(()) => {
            state.held.lock().await.remove(lease_id);
            tool_text_ok(&json!({ "ok": true, "lease_id": lease_id }))
        }
        Err(e) => tool_text_err(format!("release_device failed: {e}")),
    }
}

async fn tool_screenshot_device(state: &McpState, args: &Value) -> Value {
    let bytes_res = if let Some(lid) = args.get("lease_id").and_then(Value::as_str) {
        state.client.lease_screenshot(lid).await
    } else if let Some(did) = args.get("device_id").and_then(Value::as_str) {
        state.client.screenshot(did).await
    } else {
        return tool_text_err("screenshot_device requires `lease_id` or `device_id`");
    };
    match bytes_res {
        Ok(bytes) => {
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
                "isError": false
            })
        }
        Err(e) => tool_text_err(format!("screenshot_device failed: {e}")),
    }
}

/// Run the stdio MCP server loop until EOF or termination signal.
///
/// Auto-renews all MCP-held leases every 1/3 TTL and releases them cleanly on exit.
pub async fn run_stdio(client: FarmClient) -> anyhow::Result<()> {
    let mut state = McpState::new(client.clone());
    let held_for_renew = state.held.clone();
    let renew_task = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        loop {
            tick.tick().await;
            let now_ts = crate::util::now();
            let due: Vec<(String, u32)> = held_for_renew
                .lock()
                .await
                .iter()
                .filter_map(|(id, h)| {
                    let interval = (i64::from(h.ttl_minutes.max(3)) * 60) / 3;
                    (now_ts - h.last_renewed >= interval).then(|| (id.clone(), h.ttl_minutes))
                })
                .collect();
            for (id, mins) in due {
                match client.renew_lease(&id, Some(mins)).await {
                    Ok(updated) => {
                        if let Some(h) = held_for_renew.lock().await.get_mut(&id) {
                            h.lease = updated;
                            h.last_renewed = crate::util::now();
                        }
                    }
                    Err(e) if e.is_not_found() || e.is_gone() => {
                        held_for_renew.lock().await.remove(&id);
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
    let mut stdout = tokio::io::stdout();

    loop {
        let next_line = tokio::select! {
            res = lines.next_line() => res,
            () = shutdown_signal() => Ok(None),
        };
        let Ok(Some(line)) = next_line else {
            break;
        };
        if let Some(resp) = handle_rpc(&mut state, &line).await {
            let mut encoded = serde_json::to_string(&resp)?;
            encoded.push('\n');
            if stdout.write_all(encoded.as_bytes()).await.is_err() {
                break;
            }
            let _ = stdout.flush().await;
        }
    }

    renew_task.abort();
    state.release_all().await;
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

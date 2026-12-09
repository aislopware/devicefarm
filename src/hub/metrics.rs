//! Prometheus text-exposition metrics for the hub (`GET /metrics`).
//!
//! Rendered directly from the hub's in-memory state, SQLite lease/audit tables, and lightweight
//! process counters so no third-party metrics crate is needed and cardinality stays bounded.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;

use super::Hub;
use crate::proto::{DeviceKind, DeviceState, DriverKind, HostHealth, Platform};

const PROM_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Monotonic counters accumulated while the hub process runs.
#[derive(Debug, Default)]
pub struct HubMetrics {
    vlogs_shipped: AtomicU64,
    vlogs_errors: AtomicU64,
    vlogs_last_success_ts: AtomicI64,
    leases_created: StdMutex<BTreeMap<(String, String), u64>>,
    leases_ended: StdMutex<BTreeMap<String, u64>>,
    prepare_failures: StdMutex<BTreeMap<(String, String, String), u64>>,
    auth_denied: StdMutex<BTreeMap<&'static str, u64>>,
}

impl HubMetrics {
    pub fn record_vlogs_shipped(&self, rows: u64, now_ts: i64) {
        self.vlogs_shipped.fetch_add(rows, Ordering::Relaxed);
        self.vlogs_last_success_ts.store(now_ts, Ordering::Relaxed);
    }

    pub fn record_vlogs_error(&self) {
        self.vlogs_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_lease_created(&self, platform: Platform, kind: DeviceKind) {
        if let Ok(mut map) = self.leases_created.lock() {
            let key = (platform.as_str().to_string(), kind.as_str().to_string());
            *map.entry(key).or_insert(0) += 1;
        }
    }

    pub fn record_lease_ended(&self, reason: &str) {
        if let Ok(mut map) = self.leases_ended.lock() {
            *map.entry(reason.to_string()).or_insert(0) += 1;
        }
    }

    pub fn record_prepare_failure(&self, agent: &str, platform: Platform, kind: DeviceKind) {
        if let Ok(mut map) = self.prepare_failures.lock() {
            let key = (
                agent.to_string(),
                platform.as_str().to_string(),
                kind.as_str().to_string(),
            );
            *map.entry(key).or_insert(0) += 1;
        }
    }

    pub fn record_auth_denied(&self, kind: &'static str) {
        if let Ok(mut map) = self.auth_denied.lock() {
            *map.entry(kind).or_insert(0) += 1;
        }
    }
}

/// Standalone HTTP router for the dedicated `metrics_listen` address.
pub fn router(hub: Arc<Hub>) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/metrics", get(metrics_handler))
        .with_state(hub)
}

async fn metrics_handler(State(hub): State<Arc<Hub>>) -> Response {
    let body = render_prometheus(&hub).await;
    (StatusCode::OK, [(header::CONTENT_TYPE, PROM_CONTENT_TYPE)], body).into_response()
}

fn escape_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

fn write_labels(out: &mut String, labels: &[(&str, &str)]) {
    if labels.is_empty() {
        return;
    }
    out.push('{');
    for (idx, (k, v)) in labels.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "{k}=\"{}\"", escape_label(v));
    }
    out.push('}');
}

fn write_sample(out: &mut String, name: &str, labels: &[(&str, &str)], value: impl std::fmt::Display) {
    out.push_str(name);
    write_labels(out, labels);
    let _ = writeln!(out, " {value}");
}

fn default_driver(platform: Platform, kind: DeviceKind) -> DriverKind {
    match (platform, kind) {
        (Platform::Android, DeviceKind::Real) => DriverKind::AndroidUsb,
        (Platform::Android, DeviceKind::Virtual) => DriverKind::AndroidEmulator,
        (Platform::Ios, DeviceKind::Real) => DriverKind::IosPhysical,
        (Platform::Ios, DeviceKind::Virtual) => DriverKind::Vphone,
    }
}

struct DeviceSnapshot {
    id: String,
    agent: String,
    platform: Platform,
    kind: DeviceKind,
    driver: DriverKind,
    online: bool,
    ready: bool,
    disabled: bool,
    battery: Option<f64>,
}

/// Render all hub metrics in Prometheus text exposition format (version 0.0.4).
pub async fn render_prometheus(hub: &Hub) -> String {
    // Snapshot every state store independently so no lock is held across an `.await`.
    let active_device_ids: HashSet<String> =
        sqlx::query_scalar::<_, String>("SELECT device_id FROM leases WHERE ended_at IS NULL")
            .fetch_all(&hub.db)
            .await
            .unwrap_or_default()
            .into_iter()
            .collect();

    let mut devices: Vec<DeviceSnapshot> = {
        let map = hub.devices.read().await;
        map.values()
            .map(|d| {
                let driver = d
                    .info
                    .driver
                    .unwrap_or_else(|| default_driver(d.info.platform, d.info.kind));
                let battery = d
                    .info
                    .props
                    .get("battery")
                    .and_then(|v| v.trim().trim_end_matches('%').parse::<f64>().ok())
                    .filter(|v| v.is_finite() && (0.0..=100.0).contains(v));
                DeviceSnapshot {
                    id: d.info.id.clone(),
                    agent: d.agent.clone(),
                    platform: d.info.platform,
                    kind: d.info.kind,
                    driver,
                    online: d.online,
                    ready: d.online && d.info.state == DeviceState::Ready,
                    disabled: d.disabled,
                    battery,
                }
            })
            .collect()
    };
    devices.sort_by(|a, b| a.id.cmp(&b.id));

    let connected_agents: BTreeMap<String, (bool, Option<HostHealth>)> = {
        let map = hub.agents.lock().await;
        map.iter()
            .map(|(id, a)| (id.clone(), (a.drained, a.host_health.clone())))
            .collect()
    };
    let drained_agents: BTreeSet<String> = {
        let map = hub.drained_agents.lock().await;
        map.keys().cloned().collect()
    };
    let queue_len = hub.queue_len().await;
    let vlogs_backlog = if hub.cfg.victorialogs.is_some() {
        Some(hub.ship_backlog().await)
    } else {
        None
    };

    // Union of configured agents, currently connected agents, and agents owning known devices.
    let mut all_agents: BTreeSet<String> = hub.cfg.agents.iter().map(|a| a.id.clone()).collect();
    all_agents.extend(connected_agents.keys().cloned());
    for d in &devices {
        if !d.agent.is_empty() {
            all_agents.insert(d.agent.clone());
        }
    }

    let mut out = String::with_capacity(4096);

    // Hub build info & uptime.
    out.push_str("# HELP farm_hub_info Device farm hub build metadata.\n");
    out.push_str("# TYPE farm_hub_info gauge\n");
    write_sample(&mut out, "farm_hub_info", &[("version", env!("CARGO_PKG_VERSION"))], 1);

    let uptime = (hub.now() - hub.started_at).max(0);
    out.push_str("# HELP farm_hub_uptime_seconds Seconds since the hub process started.\n");
    out.push_str("# TYPE farm_hub_uptime_seconds gauge\n");
    write_sample(&mut out, "farm_hub_uptime_seconds", &[], uptime);

    // Agents.
    out.push_str("# HELP farm_agent_connected Whether a configured or known agent currently has an active control WebSocket (1=connected, 0=disconnected).\n");
    out.push_str("# TYPE farm_agent_connected gauge\n");
    for agent in &all_agents {
        let connected = u8::from(connected_agents.contains_key(agent));
        write_sample(&mut out, "farm_agent_connected", &[("agent", agent)], connected);
    }

    out.push_str(
        "# HELP farm_agent_drained Whether an agent is currently in maintenance drain (1=drained, 0=active).\n",
    );
    out.push_str("# TYPE farm_agent_drained gauge\n");
    for agent in &all_agents {
        let drained = connected_agents.get(agent).is_some_and(|(d, _)| *d) || drained_agents.contains(agent);
        write_sample(&mut out, "farm_agent_drained", &[("agent", agent)], u8::from(drained));
    }

    // Agent host health (RAM, memory pressure, disk).
    let mut has_mem = false;
    let mut has_disk = false;
    for (_, health) in connected_agents.values() {
        if let Some(h) = health {
            if h.memory_total_bytes.is_some() || h.memory_available_bytes.is_some() {
                has_mem = true;
            }
            if !h.disks.is_empty() {
                has_disk = true;
            }
        }
    }
    if has_mem {
        out.push_str("# HELP farm_agent_host_memory_total_bytes Total physical memory on the agent host.\n");
        out.push_str("# TYPE farm_agent_host_memory_total_bytes gauge\n");
        for (agent, (_, health)) in &connected_agents {
            if let Some(total) = health.as_ref().and_then(|h| h.memory_total_bytes) {
                write_sample(
                    &mut out,
                    "farm_agent_host_memory_total_bytes",
                    &[("agent", agent)],
                    total,
                );
            }
        }
        out.push_str("# HELP farm_agent_host_memory_available_bytes Available memory on the agent host.\n");
        out.push_str("# TYPE farm_agent_host_memory_available_bytes gauge\n");
        for (agent, (_, health)) in &connected_agents {
            if let Some(avail) = health.as_ref().and_then(|h| h.memory_available_bytes) {
                write_sample(
                    &mut out,
                    "farm_agent_host_memory_available_bytes",
                    &[("agent", agent)],
                    avail,
                );
            }
        }
        out.push_str(
            "# HELP farm_agent_host_memory_pressure Host memory pressure step (0=normal, 1=warn, 2=critical).\n",
        );
        out.push_str("# TYPE farm_agent_host_memory_pressure gauge\n");
        for (agent, (_, health)) in &connected_agents {
            if let Some(h) = health {
                write_sample(
                    &mut out,
                    "farm_agent_host_memory_pressure",
                    &[("agent", agent)],
                    h.memory_pressure,
                );
            }
        }
    }
    if has_disk {
        out.push_str("# HELP farm_agent_host_disk_total_bytes Total filesystem capacity on a monitored path of the agent host.\n");
        out.push_str("# TYPE farm_agent_host_disk_total_bytes gauge\n");
        for (agent, (_, health)) in &connected_agents {
            if let Some(h) = health {
                for disk in &h.disks {
                    write_sample(
                        &mut out,
                        "farm_agent_host_disk_total_bytes",
                        &[("agent", agent), ("path", &disk.path)],
                        disk.total_bytes,
                    );
                }
            }
        }
        out.push_str("# HELP farm_agent_host_disk_available_bytes Available filesystem space on a monitored path of the agent host.\n");
        out.push_str("# TYPE farm_agent_host_disk_available_bytes gauge\n");
        for (agent, (_, health)) in &connected_agents {
            if let Some(h) = health {
                for disk in &h.disks {
                    write_sample(
                        &mut out,
                        "farm_agent_host_disk_available_bytes",
                        &[("agent", agent), ("path", &disk.path)],
                        disk.available_bytes,
                    );
                }
            }
        }
    }

    // Per-device gauges.
    out.push_str(
        "# HELP farm_device_online Whether a known device is currently online at its agent (1=online, 0=offline).\n",
    );
    out.push_str("# TYPE farm_device_online gauge\n");
    for d in &devices {
        let disabled = if d.disabled { "true" } else { "false" };
        write_sample(
            &mut out,
            "farm_device_online",
            &[
                ("device_id", &d.id),
                ("agent", &d.agent),
                ("platform", d.platform.as_str()),
                ("kind", d.kind.as_str()),
                ("driver", d.driver.as_str()),
                ("disabled", disabled),
            ],
            u8::from(d.online),
        );
    }

    out.push_str(
        "# HELP farm_device_ready Whether a known device is online and in ready state (1=ready, 0=not ready).\n",
    );
    out.push_str("# TYPE farm_device_ready gauge\n");
    for d in &devices {
        let disabled = if d.disabled { "true" } else { "false" };
        write_sample(
            &mut out,
            "farm_device_ready",
            &[
                ("device_id", &d.id),
                ("agent", &d.agent),
                ("platform", d.platform.as_str()),
                ("kind", d.kind.as_str()),
                ("driver", d.driver.as_str()),
                ("disabled", disabled),
            ],
            u8::from(d.ready),
        );
    }

    out.push_str(
        "# HELP farm_device_leased Whether a known device currently has an active lease (1=leased, 0=free).\n",
    );
    out.push_str("# TYPE farm_device_leased gauge\n");
    let mut active_by_pk: BTreeMap<(&'static str, &'static str), u64> = BTreeMap::from([
        (("android", "real"), 0),
        (("android", "virtual"), 0),
        (("ios", "real"), 0),
        (("ios", "virtual"), 0),
    ]);
    for d in &devices {
        let leased = active_device_ids.contains(&d.id);
        if leased {
            *active_by_pk.entry((d.platform.as_str(), d.kind.as_str())).or_insert(0) += 1;
        }
        write_sample(
            &mut out,
            "farm_device_leased",
            &[
                ("device_id", &d.id),
                ("agent", &d.agent),
                ("platform", d.platform.as_str()),
                ("kind", d.kind.as_str()),
            ],
            u8::from(leased),
        );
    }

    if devices.iter().any(|d| d.battery.is_some()) {
        out.push_str("# HELP farm_device_battery_percent Reported battery level (0-100) of a device.\n");
        out.push_str("# TYPE farm_device_battery_percent gauge\n");
        for d in &devices {
            if let Some(pct) = d.battery {
                let disabled = if d.disabled { "true" } else { "false" };
                write_sample(
                    &mut out,
                    "farm_device_battery_percent",
                    &[
                        ("device_id", &d.id),
                        ("agent", &d.agent),
                        ("platform", d.platform.as_str()),
                        ("kind", d.kind.as_str()),
                        ("disabled", disabled),
                    ],
                    pct,
                );
            }
        }
    }

    // Active leases and waiter queue.
    out.push_str("# HELP farm_leases_active Currently active leases by platform and device kind.\n");
    out.push_str("# TYPE farm_leases_active gauge\n");
    for ((platform, kind), count) in &active_by_pk {
        write_sample(
            &mut out,
            "farm_leases_active",
            &[("platform", platform), ("kind", kind)],
            count,
        );
    }

    out.push_str("# HELP farm_queue_length Number of lease requests currently waiting for a device.\n");
    out.push_str("# TYPE farm_queue_length gauge\n");
    write_sample(&mut out, "farm_queue_length", &[], queue_len);

    // Cumulative counters since hub start.
    out.push_str("# HELP farm_leases_created_total Leases successfully prepared and started since hub start.\n");
    out.push_str("# TYPE farm_leases_created_total counter\n");
    if let Ok(map) = hub.metrics.leases_created.lock() {
        for ((platform, kind), count) in map.iter() {
            write_sample(
                &mut out,
                "farm_leases_created_total",
                &[("platform", platform), ("kind", kind)],
                count,
            );
        }
    }

    out.push_str("# HELP farm_leases_ended_total Leases ended since hub start, by reason.\n");
    out.push_str("# TYPE farm_leases_ended_total counter\n");
    if let Ok(map) = hub.metrics.leases_ended.lock() {
        for (reason, count) in map.iter() {
            write_sample(&mut out, "farm_leases_ended_total", &[("reason", reason)], count);
        }
    }

    out.push_str(
        "# HELP farm_lease_prepare_failures_total Failed device preparations during lease creation since hub start.\n",
    );
    out.push_str("# TYPE farm_lease_prepare_failures_total counter\n");
    if let Ok(map) = hub.metrics.prepare_failures.lock() {
        for ((agent, platform, kind), count) in map.iter() {
            write_sample(
                &mut out,
                "farm_lease_prepare_failures_total",
                &[("agent", agent), ("platform", platform), ("kind", kind)],
                count,
            );
        }
    }

    out.push_str("# HELP farm_auth_denied_total Denied access attempts since hub start, by channel.\n");
    out.push_str("# TYPE farm_auth_denied_total counter\n");
    if let Ok(map) = hub.metrics.auth_denied.lock() {
        for (kind, count) in map.iter() {
            write_sample(&mut out, "farm_auth_denied_total", &[("kind", kind)], count);
        }
    }

    // VictoriaLogs outbox shipper.
    out.push_str(
        "# HELP farm_vlogs_enabled Whether VictoriaLogs audit shipping is configured (1=enabled, 0=disabled).\n",
    );
    out.push_str("# TYPE farm_vlogs_enabled gauge\n");
    write_sample(
        &mut out,
        "farm_vlogs_enabled",
        &[],
        u8::from(hub.cfg.victorialogs.is_some()),
    );
    if let Some(backlog) = vlogs_backlog {
        out.push_str("# HELP farm_vlogs_backlog Audit log rows not yet accepted by VictoriaLogs.\n");
        out.push_str("# TYPE farm_vlogs_backlog gauge\n");
        write_sample(&mut out, "farm_vlogs_backlog", &[], backlog);

        out.push_str("# HELP farm_vlogs_shipped_total Audit log rows accepted by VictoriaLogs since hub start.\n");
        out.push_str("# TYPE farm_vlogs_shipped_total counter\n");
        write_sample(
            &mut out,
            "farm_vlogs_shipped_total",
            &[],
            hub.metrics.vlogs_shipped.load(Ordering::Relaxed),
        );

        out.push_str("# HELP farm_vlogs_errors_total Failed VictoriaLogs shipping requests since hub start.\n");
        out.push_str("# TYPE farm_vlogs_errors_total counter\n");
        write_sample(
            &mut out,
            "farm_vlogs_errors_total",
            &[],
            hub.metrics.vlogs_errors.load(Ordering::Relaxed),
        );

        let last_ok = hub.metrics.vlogs_last_success_ts.load(Ordering::Relaxed);
        if last_ok > 0 {
            out.push_str("# HELP farm_vlogs_last_success_timestamp_seconds Unix timestamp of the last batch accepted by VictoriaLogs.\n");
            out.push_str("# TYPE farm_vlogs_last_success_timestamp_seconds gauge\n");
            write_sample(&mut out, "farm_vlogs_last_success_timestamp_seconds", &[], last_ok);
        }
    }

    out
}

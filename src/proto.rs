//! Messages between hub and agents, and the JSON types of the public API.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub enum Platform {
    Android,
    Ios,
}

impl Platform {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Android => "android",
            Self::Ios => "ios",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "android" => Some(Self::Android),
            "ios" => Some(Self::Ios),
            _ => None,
        }
    }
}

impl fmt::Display for Platform {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub enum DeviceKind {
    /// A physical phone on USB.
    Real,
    /// A virtual device (simulator, emulator, vphone VM).
    Virtual,
}

impl DeviceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Real => "real",
            Self::Virtual => "virtual",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "real" | "physical" => Some(Self::Real),
            "virtual" | "simulator" | "emulator" => Some(Self::Virtual),
            _ => None,
        }
    }
}

impl fmt::Display for DeviceKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Specific backend driver backing a device or catalog template.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "kebab-case")]
pub enum DriverKind {
    AndroidUsb,
    AndroidEmulator,
    IosPhysical,
    IosSimulator,
    Vphone,
}

impl DriverKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AndroidUsb => "android-usb",
            Self::AndroidEmulator => "android-emulator",
            Self::IosPhysical => "ios-physical",
            Self::IosSimulator => "ios-simulator",
            Self::Vphone => "vphone",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "android-usb" | "android_usb" => Some(Self::AndroidUsb),
            "android-emulator" | "android_emulator" => Some(Self::AndroidEmulator),
            "ios-physical" | "ios_physical" => Some(Self::IosPhysical),
            "ios-simulator" | "ios_simulator" => Some(Self::IosSimulator),
            "vphone" => Some(Self::Vphone),
            _ => None,
        }
    }
}

impl fmt::Display for DriverKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Capabilities supported by a device or host agent.
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeviceCapabilities {
    #[serde(default)]
    pub adb: bool,
    #[serde(default)]
    pub agent_device: bool,
    #[serde(default)]
    pub stream: bool,
    #[serde(default)]
    pub mjpeg: bool,
    #[serde(default)]
    pub screenshot: bool,
}

impl DeviceCapabilities {
    pub fn is_empty(self) -> bool {
        !self.adb && !self.agent_device && !self.stream && !self.mjpeg && !self.screenshot
    }

    pub fn has_capability(self, name: &str) -> bool {
        match name.to_ascii_lowercase().as_str() {
            "adb" => self.adb,
            "agent-device" | "agent_device" => self.agent_device,
            "stream" | "avcc" | "video" => self.stream,
            "mjpeg" => self.mjpeg,
            "screenshot" => self.screenshot,
            _ => false,
        }
    }
}

/// Simulator / emulator boot profile requested for a lease.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LeaseMode {
    /// Slim daemon set (lower RAM/CPU, faster boot).
    Slim,
    /// Full stock OS services.
    Full,
}

impl LeaseMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Slim => "slim",
            Self::Full => "full",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "slim" => Some(Self::Slim),
            "full" => Some(Self::Full),
            _ => None,
        }
    }
}

/// Health of a device as its agent sees it.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum DeviceState {
    /// Usable now.
    Ready,
    /// Usable after a boot (vphone, simulator, emulator that is shut down). A lease boots it.
    Stopped,
    /// Present but not usable (unauthorized, locked, booting, error).
    Unavailable,
}

/// One device as an agent reports it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeviceInfo {
    /// Stable id, unique in the farm: `"<platform>-<serial or udid or vm name>"`.
    pub id: String,
    pub platform: Platform,
    pub kind: DeviceKind,
    /// Specific backend driver, when reported by modern agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<DriverKind>,
    /// adb serial, iOS UDID or vphone machine name.
    pub serial: String,
    pub model: String,
    pub name: String,
    pub os_version: String,
    /// Device form factor class (e.g. `"phone"`, `"tablet"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    pub state: DeviceState,
    /// Why it is not ready, when it is not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Free-form capability/selector tags (e.g. `"playstore"`, `"slim"`, `"nfc"`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Supported access/streaming capabilities.
    #[serde(default)]
    pub capabilities: DeviceCapabilities,
    /// Extra facts (resolution, abi, battery...).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub props: BTreeMap<String, String>,
}

/// Virtual simulator/emulator template advertised by an agent for on-demand provisioning.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogTemplate {
    pub id: String,
    pub platform: Platform,
    pub driver: DriverKind,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    pub os_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_tag: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<String>,
}

/// Per-platform aggregated catalog view (wire-compatible with Simlock/Onicode `GET /v1/catalog`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogPlatform {
    pub platform: Platform,
    #[serde(rename = "modelRuntimes", default)]
    pub model_runtimes: BTreeMap<String, Vec<String>>,
    #[serde(rename = "modelClasses", default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_classes: BTreeMap<String, String>,
    #[serde(rename = "modelWorkers", default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_workers: BTreeMap<String, Vec<String>>,
    #[serde(rename = "virtualDevices", default, skip_serializing_if = "Option::is_none")]
    pub virtual_devices: Option<bool>,
}

/// `GET /v1/catalog`: virtual models/runtimes and concrete templates across connected agents.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogView {
    #[serde(default)]
    pub platforms: Vec<CatalogPlatform>,
    #[serde(default)]
    pub templates: Vec<CatalogTemplate>,
}

/// What a lease asks of the agent beyond plain access (persisted as JSON in `leases.options`).
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct LeaseOptions {
    /// Start an agent-device proxy for this lease.
    #[serde(default)]
    pub agent_device: bool,
    /// Boot mode (`slim` or `full`) for simulators/emulators.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<LeaseMode>,
    /// Slim-mode daemon categories to keep enabled (e.g. `["store", "web"]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub except: Vec<String>,
    /// Named baseline snapshot to boot from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline: Option<String>,
    /// Android system-image tag (e.g. `"google_apis"`, `"google_apis_playstore"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_tag: Option<String>,
    /// Destroy/reset virtual device state on release.
    #[serde(default)]
    pub ephemeral: bool,
    /// CI/session run grouping identifier (for `DELETE /v1/leases?run=<id>`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Human/agent display label for the lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Client-declared requester identity (session/agent id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requester: Option<String>,
}

/// Free and total space on one monitored filesystem mount of an agent host.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HostDisk {
    pub path: String,
    pub total_bytes: u64,
    pub available_bytes: u64,
}

/// Periodic host resource telemetry reported by an agent.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct HostHealth {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_total_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_available_bytes: Option<u64>,
    /// `0` = normal, `1` = warming paused (warn), `2` = new devices paused (critical).
    #[serde(default)]
    pub memory_pressure: u8,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disks: Vec<HostDisk>,
}

/// Agent -> hub, JSON text frames on the control WebSocket.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentMsg {
    Hello {
        agent_id: String,
        hostname: String,
        version: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_device_version: Option<String>,
        #[serde(default)]
        capabilities: DeviceCapabilities,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        catalog: Vec<CatalogTemplate>,
    },
    Inventory {
        devices: Vec<DeviceInfo>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        catalog: Vec<CatalogTemplate>,
    },
    /// Answer to `HubMsg::LeaseStart` (access is ready, or it failed).
    LeaseReady {
        lease_id: String,
        ok: bool,
        #[serde(default)]
        error: Option<String>,
        /// agent-device proxy token, when one was asked for.
        #[serde(default)]
        agent_device_token: Option<String>,
    },
    Log {
        device_id: Option<String>,
        message: String,
    },
    /// Periodic host memory/disk telemetry from an agent.
    HostHealth {
        #[serde(flatten)]
        health: HostHealth,
    },
}

/// Hub -> agent.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HubMsg {
    /// A device was leased: prepare it (boot, wake, unlock) and open the access the lease asked for.
    LeaseStart {
        lease_id: String,
        device_id: String,
        holder: String,
        options: LeaseOptions,
    },
    /// The lease is over: close its access and tidy the device.
    LeaseEnd {
        lease_id: String,
        device_id: String,
        reason: String,
        stop: bool,
    },
    /// Dial `/agent/stream/<stream_id>` and serve `kind` on it.
    OpenStream {
        stream_id: String,
        device_id: String,
        kind: StreamKind,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StreamKind {
    /// Speak the adbd wire protocol for the device (an `adb connect` client is on the other end).
    Adb,
    /// Raw bytes to the lease's agent-device proxy (the hub speaks HTTP over it).
    AgentDevice { lease_id: String },
    /// Write one PNG screenshot and close.
    Screenshot,
    /// Framed AVCC video stream matching `serve-sim`: `[u32 BE len][u8 tag][payload]`
    /// (`1`=avcC description, `2`=keyframe, `3`=delta, `4`=seed JPEG, `7`=end JSON).
    Video { lease_id: String },
    /// Length-prefixed JPEG frames: `[u32 BE len][jpeg bytes]`. The hub wraps each frame in
    /// HTTP `multipart/x-mixed-replace; boundary=frame`.
    Mjpeg { lease_id: String },
    /// Bidirectional length-prefixed binary messages: `[u32 BE len][payload]`, bridged 1:1
    /// to binary WebSocket frames on `WS /v1/leases/{id}/input` (`serve-sim` input protocol).
    Input { lease_id: String },
    /// Capture recent device logs (UTF-8 text) and close.
    Logs {
        lease_id: String,
        lines: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
    },
}

// ---------- public API types ----------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeviceView {
    #[serde(flatten)]
    pub info: DeviceInfo,
    pub agent: String,
    pub online: bool,
    pub disabled: bool,
    pub adb_port: Option<u16>,
    /// The active lease's holder, if any.
    pub leased_by: Option<String>,
    pub lease_id: Option<String>,
    pub lease_expires_at: Option<i64>,
    pub lease_created_at: Option<i64>,
    pub lease_purpose: Option<String>,
    /// `agent-device` version reported by this device's agent, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_device_version: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct LeaseRequest {
    pub platform: Option<String>,
    /// `"real"` or `"virtual"`.
    pub kind: Option<String>,
    /// Device class (`"phone"`, `"tablet"`, etc.).
    #[serde(default)]
    pub class: Option<String>,
    /// Substring match on model or name (case-insensitive).
    pub model: Option<String>,
    /// Minimum OS major version.
    pub min_os: Option<u32>,
    /// OS version or range selector (e.g. `"18.5"`, `"18"`, `">=17,<19"`, `"17..19"`).
    #[serde(default)]
    pub os: Option<String>,
    /// A specific device id.
    pub device: Option<String>,
    pub minutes: Option<u32>,
    /// Prefer the device this principal used before (default true).
    pub sticky: Option<bool>,
    /// Seconds to wait in the queue when nothing is free (default 0 = fail at once).
    pub wait: Option<u32>,
    /// Free text: CI job URL, ticket, what it is for.
    pub purpose: Option<String>,
    #[serde(default)]
    pub agent_device: bool,
    #[serde(default)]
    pub mode: Option<LeaseMode>,
    #[serde(default)]
    pub except: Vec<String>,
    #[serde(default)]
    pub baseline: Option<String>,
    #[serde(default)]
    pub image_tag: Option<String>,
    /// Required capabilities (`adb`, `agent-device`, `stream`, `mjpeg`, `screenshot`) or device tags.
    #[serde(default)]
    pub requires: Vec<String>,
    #[serde(default)]
    pub ephemeral: bool,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    /// Caller-chosen custom lease id (checked against active leases and 24h ended tombstones).
    #[serde(default)]
    pub lease_id: Option<String>,
    #[serde(default)]
    pub requester: Option<String>,
    /// Device IDs, serials, or names to exclude from allocation (e.g. for atomic rotation).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_devices: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LeaseView {
    pub id: String,
    pub device_id: String,
    pub platform: Platform,
    pub device_name: String,
    pub principal: String,
    pub purpose: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub created_at: i64,
    pub expires_at: i64,
    pub ended_at: Option<i64>,
    pub end_reason: Option<String>,
    /// True when the sticky preference gave this principal its previous device.
    pub sticky_hit: bool,
    pub access: Option<Access>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct Access {
    /// `adb connect <this>` (Android).
    pub adb: Option<String>,
    /// For `agent-device`: `AGENT_DEVICE_DAEMON_BASE_URL` and `_AUTH_TOKEN`.
    pub agent_device_url: Option<String>,
    pub agent_device_token: Option<String>,
    /// Device selector for `agent-device` / e2e (`E2E_IOS_DEVICE` / `--serial`).
    pub device_selector: Option<String>,
    /// Live framed AVCC stream (`GET /v1/leases/{id}/stream`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_url: Option<String>,
    /// Live multipart MJPEG stream (`GET /v1/leases/{id}/stream.mjpeg`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mjpeg_url: Option<String>,
    /// Live interactive input WebSocket (`WS /v1/leases/{id}/input`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_ws_url: Option<String>,
    /// Lease-scoped PNG screenshot endpoint (`GET /v1/leases/{id}/screenshot`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub screenshot_url: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct AuditEntry {
    pub id: i64,
    pub ts: i64,
    pub principal: String,
    pub node: Option<String>,
    pub src_ip: Option<String>,
    pub action: String,
    pub device_id: Option<String>,
    pub lease_id: Option<String>,
    pub detail: Option<String>,
}

/// Effective lease limits for the authenticated caller.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct LeaseLimits {
    pub max_leases: usize,
    pub default_minutes: u32,
    pub max_minutes: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WhoAmI {
    pub principal: String,
    pub kind: String,
    pub display_name: Option<String>,
    pub node: Option<String>,
    pub ip: String,
    pub admin: bool,
    #[serde(default)]
    pub limits: LeaseLimits,
}

/// `GET /v1/identity`: caller identity compatible with Simlock / Onicode device hosts.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IdentityView {
    pub name: String,
    pub role: String,
    pub principal: String,
    pub display_name: Option<String>,
    pub admin: bool,
    pub limits: LeaseLimits,
}

/// `GET /v1/status`: the hub itself.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StatusView {
    pub version: String,
    pub agents: Vec<AgentStatus>,
    /// Lease requests waiting for a device.
    pub queue: usize,
    /// Audit shipping, when configured.
    pub victorialogs: Option<VlogsStatus>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AgentStatus {
    pub id: String,
    pub hostname: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_device_version: Option<String>,
    #[serde(default)]
    pub capabilities: DeviceCapabilities,
    #[serde(default)]
    pub drained: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_note: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VlogsStatus {
    /// Audit entries not yet accepted by VictoriaLogs.
    pub backlog: i64,
    /// Grafana Explore link for the farm's logs.
    pub explore: Option<String>,
}

/// One queued lease request waiting for a matching device.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueueEntry {
    pub id: String,
    pub principal: String,
    pub queued_at: i64,
    pub wait_seconds: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
    /// Per-device/fleet reasons explaining why this request is currently waiting.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
}

/// `GET /v1/queue`: currently waiting lease requests with routing explanations.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct QueueView {
    pub waiting: Vec<QueueEntry>,
}

/// `POST /v1/leases/{id}/handover`: single-lease scoped bearer credential for sub-agents.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HandoverResponse {
    pub lease_id: String,
    pub token: String,
    pub expires_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_device_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mjpeg_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_ws_url: Option<String>,
}

/// `DELETE /v1/leases?run=<id>`: batch release summary for a run.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReleaseRunResponse {
    pub run_id: String,
    pub released_leases: Vec<String>,
    pub cancelled_waiters: usize,
}

/// Structured error body returned by hub API endpoints.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ApiErrorBody {
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

/// Real-time push events streamed on `GET /v1/events` (SSE).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HubEvent {
    DeviceChanged {
        device_id: String,
    },
    LeaseChanged {
        lease_id: String,
        device_id: String,
        action: String,
    },
    AgentChanged {
        agent_id: String,
        online: bool,
    },
    QueueChanged {
        waiting: usize,
    },
    AuditAdded {
        id: i64,
        action: String,
    },
}

// ---------- analytics / usage types ----------

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Usage {
    pub from: i64,
    pub to: i64,
    /// Seconds per point of `series`.
    pub bucket: i64,
    pub totals: Totals,
    /// Busiest first.
    pub devices: Vec<DeviceUsage>,
    /// Heaviest first.
    pub principals: Vec<PrincipalUsage>,
    /// Leased device-seconds per bucket, per platform.
    pub series: Vec<Point>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Totals {
    /// Leases started in the window (failed prepares excluded).
    pub leases: u32,
    /// Leased device-seconds inside the window.
    pub seconds: i64,
    pub principals: u32,
    /// Leases started in the window that got the holder's previous device.
    pub sticky_hits: u32,
    /// Leases whose device could not be prepared.
    pub failed: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeviceUsage {
    pub device_id: String,
    pub seconds: i64,
    pub leases: u32,
    pub principals: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrincipalUsage {
    pub principal: String,
    pub kind: String,
    pub seconds: i64,
    pub leases: u32,
    pub devices: u32,
    pub sticky_hits: u32,
    pub last_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Point {
    pub t: i64,
    pub android: i64,
    pub ios: i64,
}

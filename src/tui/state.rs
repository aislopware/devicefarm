//! Pure Elm/TEA application state, messages, effects, and derived selectors.
//!
//! Zero Tokio, zero reqwest, zero TTY dependencies.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use crossterm::event::{KeyEvent, MouseEvent};

use crate::api::{ApiError, AuditFilter, FarmConfig, LeaseListFilter, UsageFilter};
use crate::proto::{
    AuditEntry, DeviceView, HandoverResponse, HubEvent, LeaseMode, LeaseRequest, LeaseView, Platform, QueueView,
    StatusView, Usage, WhoAmI,
};
use crate::tui::metrics::{Availability, Range, TimeWindow, availability, device_labels, fuzzy_score, last_used_map};
use crate::tui::theme::{Theme, ThemeMode, Tone};
use crate::tui::widgets::TextInput;

/// Top-level navigation tabs (`1`..`5`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tab {
    #[default]
    Overview,
    Devices,
    Leases,
    Usage,
    Audit,
}

impl Tab {
    pub const ALL: [Self; 5] = [Self::Overview, Self::Devices, Self::Leases, Self::Usage, Self::Audit];

    pub const fn title(self) -> &'static str {
        match self {
            Self::Overview => "Overview",
            Self::Devices => "Devices",
            Self::Leases => "Leases",
            Self::Usage => "Usage",
            Self::Audit => "Audit",
        }
    }

    pub const fn number(self) -> usize {
        match self {
            Self::Overview => 1,
            Self::Devices => 2,
            Self::Leases => 3,
            Self::Usage => 4,
            Self::Audit => 5,
        }
    }

    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Overview => Self::Devices,
            Self::Devices => Self::Leases,
            Self::Leases => Self::Usage,
            Self::Usage => Self::Audit,
            Self::Audit => Self::Overview,
        }
    }

    #[must_use]
    pub const fn prev(self) -> Self {
        match self {
            Self::Overview => Self::Audit,
            Self::Devices => Self::Overview,
            Self::Leases => Self::Devices,
            Self::Usage => Self::Leases,
            Self::Audit => Self::Usage,
        }
    }
}

/// Active screen route: either a top-level tab or the Device Detail drill-down.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    Tab(Tab),
    DeviceDetail { device_id: String, return_to: Tab },
}

impl Route {
    pub const fn active_tab(&self) -> Tab {
        match self {
            Self::Tab(t) => *t,
            Self::DeviceDetail { .. } => Tab::Devices,
        }
    }
}

/// Real-time SSE connection status displayed in the header.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SseStatus {
    #[default]
    Connecting,
    Live,
    Reconnecting {
        attempt: u32,
    },
    PollingOnly,
}

/// Monotonic generation + in-flight guard for a single API data family.
#[derive(Clone, Copy, Debug, Default)]
pub struct FetchSlot {
    pub generation: u64,
    pub in_flight: bool,
    pub last_ok_at: Option<i64>,
}

impl FetchSlot {
    pub fn begin(&mut self) -> u64 {
        self.generation = self.generation.wrapping_add(1);
        self.in_flight = true;
        self.generation
    }

    pub fn is_current(&self, gen_id: u64) -> bool {
        self.generation == gen_id
    }

    pub fn finish(&mut self, gen_id: u64, now: Option<i64>) -> bool {
        if self.generation != gen_id {
            return false;
        }
        self.in_flight = false;
        if let Some(ts) = now {
            self.last_ok_at = Some(ts);
        }
        true
    }

    /// Advance generation so any in-flight responses from a previous hub are ignored.
    pub fn invalidate(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.in_flight = false;
        self.last_ok_at = None;
    }
}

/// Pending SSE-coalesced refresh flags (flushed together after a short debounce).
#[derive(Clone, Copy, Debug, Default)]
pub struct PendingRefreshes {
    pub mask: u8,
    pub due_tick: Option<u64>,
}

impl PendingRefreshes {
    pub const DEVICES: u8 = 1 << 0;
    pub const STATUS: u8 = 1 << 1;
    pub const QUEUE: u8 = 1 << 2;
    pub const LEASES: u8 = 1 << 3;
    pub const AUDIT: u8 = 1 << 4;

    pub fn mark(&mut self, bits: u8, current_tick: u64) {
        self.mask |= bits;
        if self.due_tick.is_none() {
            // 1 tick = 250ms coalesce window for bursty hub events.
            self.due_tick = Some(current_tick.saturating_add(1));
        }
    }

    pub fn take_if_due(&mut self, current_tick: u64) -> u8 {
        if self.due_tick.is_some_and(|t| current_tick >= t) {
            let m = self.mask;
            self.mask = 0;
            self.due_tick = None;
            m
        } else {
            0
        }
    }
}

/// Platform filter across Overview and Devices.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PlatformFilter {
    #[default]
    All,
    Android,
    Ios,
}

impl PlatformFilter {
    #[must_use]
    pub const fn cycle(self) -> Self {
        match self {
            Self::All => Self::Android,
            Self::Android => Self::Ios,
            Self::Ios => Self::All,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Android => "Android",
            Self::Ios => "iOS",
        }
    }

    pub const fn matches(self, platform: Platform) -> bool {
        match self {
            Self::All => true,
            Self::Android => matches!(platform, Platform::Android),
            Self::Ios => matches!(platform, Platform::Ios),
        }
    }
}

/// Operational status filter on Devices tab.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DeviceStatusFilter {
    #[default]
    All,
    Free,
    InUse,
    Attention,
}

impl DeviceStatusFilter {
    #[must_use]
    pub const fn cycle(self) -> Self {
        match self {
            Self::All => Self::Free,
            Self::Free => Self::InUse,
            Self::InUse => Self::Attention,
            Self::Attention => Self::All,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Free => "Free",
            Self::InUse => "In use",
            Self::Attention => "Attention",
        }
    }

    pub const fn matches(self, avail: Availability) -> bool {
        match self {
            Self::All => true,
            Self::Free => matches!(avail, Availability::Free),
            Self::InUse => matches!(avail, Availability::InUse),
            Self::Attention => avail.needs_attention(),
        }
    }
}

/// Sortable columns on the Devices table.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DeviceSortCol {
    #[default]
    Status,
    Device,
    System,
    Agent,
    Leases7d,
    Busy7d,
    LastUsed,
}

impl DeviceSortCol {
    #[must_use]
    pub const fn cycle(self) -> Self {
        match self {
            Self::Status => Self::Device,
            Self::Device => Self::System,
            Self::System => Self::Agent,
            Self::Agent => Self::Leases7d,
            Self::Leases7d => Self::Busy7d,
            Self::Busy7d => Self::LastUsed,
            Self::LastUsed => Self::Status,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Status => "Status",
            Self::Device => "Device",
            Self::System => "System",
            Self::Agent => "Agent",
            Self::Leases7d => "Leases(7d)",
            Self::Busy7d => "Busy(7d)",
            Self::LastUsed => "Last Used",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SortDir {
    #[default]
    Asc,
    Desc,
}

impl SortDir {
    #[must_use]
    pub const fn flip(self) -> Self {
        match self {
            Self::Asc => Self::Desc,
            Self::Desc => Self::Asc,
        }
    }

    pub const fn arrow(self) -> &'static str {
        match self {
            Self::Asc => "↑",
            Self::Desc => "↓",
        }
    }
}

/// Lease status filter on the Leases tab.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LeaseStateFilter {
    #[default]
    All,
    Active,
    Released,
    Expired,
    Revoked,
    PrepareFailed,
}

impl LeaseStateFilter {
    #[must_use]
    pub const fn cycle(self) -> Self {
        match self {
            Self::All => Self::Active,
            Self::Active => Self::Released,
            Self::Released => Self::Expired,
            Self::Expired => Self::Revoked,
            Self::Revoked => Self::PrepareFailed,
            Self::PrepareFailed => Self::All,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::All => "Any status",
            Self::Active => "Active",
            Self::Released => "Released",
            Self::Expired => "Expired",
            Self::Revoked => "Revoked",
            Self::PrepareFailed => "Failed",
        }
    }

    pub fn matches(self, lease: &LeaseView) -> bool {
        match self {
            Self::All => true,
            Self::Active => lease.ended_at.is_none(),
            Self::Released => {
                lease.ended_at.is_some() && matches!(lease.end_reason.as_deref(), Some("released") | None)
            }
            Self::Expired => lease.ended_at.is_some() && lease.end_reason.as_deref() == Some("expired"),
            Self::Revoked => lease.ended_at.is_some() && lease.end_reason.as_deref() == Some("revoked"),
            Self::PrepareFailed => lease.ended_at.is_some() && lease.end_reason.as_deref() == Some("prepare-failed"),
        }
    }
}

/// All leases vs caller's own leases.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LeaseScope {
    #[default]
    All,
    Mine,
}

impl LeaseScope {
    #[must_use]
    pub const fn toggle(self) -> Self {
        match self {
            Self::All => Self::Mine,
            Self::Mine => Self::All,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Mine => "Mine",
        }
    }
}

/// Display mode on Leases tab.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LeasesViewMode {
    #[default]
    Table,
    Timeline,
    Split,
}

impl LeasesViewMode {
    #[must_use]
    pub const fn cycle(self) -> Self {
        match self {
            Self::Table => Self::Timeline,
            Self::Timeline => Self::Split,
            Self::Split => Self::Table,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Table => "Table",
            Self::Timeline => "Timeline",
            Self::Split => "Split",
        }
    }
}

/// Audit action prefix filter presets.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AuditActionFilter {
    #[default]
    All,
    Lease,
    Adb,
    AgentDevice,
    Device,
    Agent,
    Hub,
}

impl AuditActionFilter {
    #[must_use]
    pub const fn cycle(self) -> Self {
        match self {
            Self::All => Self::Lease,
            Self::Lease => Self::Adb,
            Self::Adb => Self::AgentDevice,
            Self::AgentDevice => Self::Device,
            Self::Device => Self::Agent,
            Self::Agent => Self::Hub,
            Self::Hub => Self::All,
        }
    }

    pub const fn api_prefix(self) -> Option<&'static str> {
        match self {
            Self::All => None,
            Self::Lease => Some("lease."),
            Self::Adb => Some("adb."),
            Self::AgentDevice => Some("agent_device."),
            Self::Device => Some("device."),
            Self::Agent => Some("agent."),
            Self::Hub => Some("hub."),
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::All => "All actions",
            Self::Lease => "Leases",
            Self::Adb => "adb",
            Self::AgentDevice => "agent-device",
            Self::Device => "Devices",
            Self::Agent => "Agents",
            Self::Hub => "Hub",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OverviewFocus {
    #[default]
    RecentLeases,
    Agents,
    Queue,
}

impl OverviewFocus {
    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::RecentLeases => Self::Agents,
            Self::Agents => Self::Queue,
            Self::Queue => Self::RecentLeases,
        }
    }

    #[must_use]
    pub const fn prev(self) -> Self {
        match self {
            Self::RecentLeases => Self::Queue,
            Self::Agents => Self::RecentLeases,
            Self::Queue => Self::Agents,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DetailFocus {
    #[default]
    Leases,
    Activity,
    Specs,
}

impl DetailFocus {
    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Leases => Self::Activity,
            Self::Activity => Self::Specs,
            Self::Specs => Self::Leases,
        }
    }

    #[must_use]
    pub const fn prev(self) -> Self {
        match self {
            Self::Leases => Self::Specs,
            Self::Activity => Self::Leases,
            Self::Specs => Self::Activity,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UsageFocus {
    #[default]
    Overview,
    TopHolders,
    BusiestDevices,
}

impl UsageFocus {
    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Overview => Self::TopHolders,
            Self::TopHolders => Self::BusiestDevices,
            Self::BusiestDevices => Self::Overview,
        }
    }

    #[must_use]
    pub const fn prev(self) -> Self {
        match self {
            Self::Overview => Self::BusiestDevices,
            Self::TopHolders => Self::Overview,
            Self::BusiestDevices => Self::TopHolders,
        }
    }
}

/// Inline search input focus state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InputMode {
    #[default]
    Normal,
    Search,
}

/// Transient notification toast.
#[derive(Clone, Debug)]
pub struct Toast {
    pub message: String,
    pub tone: Tone,
    pub expires_at: Option<i64>,
}

/// Derived row for the Devices table (combining live inventory + 7d usage + last-used).
#[derive(Clone, Debug)]
pub struct DeviceRow {
    pub device: DeviceView,
    pub label: String,
    pub availability: Availability,
    pub leases_7d: u32,
    pub busy_7d_ratio: f64,
    pub last_used: Option<i64>,
}

/// One selectable hub entry displayed in the Hub Switcher modal and Command Palette.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HubChoice {
    pub name: String,
    pub url: String,
    pub auth: String,
    pub is_local: bool,
    pub active: bool,
}

/// Build the sorted list of selectable hubs from `cfg`, always placing `"local"` first
/// followed by every configured `[hubs.<name>]` profile. Never exposes raw tokens.
pub fn hub_choices_from_config(cfg: &FarmConfig, active_name: &str, active_url: &str) -> Vec<HubChoice> {
    let local_active = active_name.eq_ignore_ascii_case("local");
    let local_url = if local_active && !active_url.trim().is_empty() {
        active_url.trim().trim_end_matches('/').to_string()
    } else {
        "embedded local daemon".to_string()
    };

    let mut choices = Vec::with_capacity(cfg.hubs.len() + 1);
    choices.push(HubChoice {
        name: "local".to_string(),
        url: local_url,
        auth: "local".to_string(),
        is_local: true,
        active: local_active,
    });

    for (name, prof) in &cfg.hubs {
        let auth = if prof.token.as_deref().is_some_and(|s| !s.trim().is_empty()) {
            "token"
        } else if prof.token_file.as_deref().is_some_and(|s| !s.trim().is_empty()) {
            "token-file"
        } else if prof.token_command.as_ref().is_some_and(|c| !c.is_empty()) {
            "token-cmd"
        } else {
            "tailscale"
        };
        choices.push(HubChoice {
            name: name.clone(),
            url: prof.url.trim().trim_end_matches('/').to_string(),
            auth: auth.to_string(),
            is_local: false,
            active: !local_active && active_name == name,
        });
    }

    choices
}

// ---------- Modals ----------

/// Actionable item inside the Command Palette (`Ctrl+K` or `:`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommandTarget {
    Tab(Tab),
    Device(String),
    Agent(String),
    HubSwitcher,
    JoinHub,
    SwitchHub(String),
    NewLease,
    ReleaseAllMine,
    RefreshAll,
    ToggleTheme,
    ExportLeasesCsv,
    OpenGrafana(String),
}

#[derive(Clone, Debug)]
pub struct CommandItem {
    pub group: &'static str,
    pub title: String,
    pub subtitle: String,
    pub target: CommandTarget,
    pub score: u32,
}

#[derive(Clone, Debug, Default)]
pub struct CommandPaletteState {
    pub query: TextInput,
    pub selected: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LeaseField {
    #[default]
    Device,
    Platform,
    Kind,
    Model,
    Os,
    Mode,
    Minutes,
    Wait,
    Purpose,
    AgentDevice,
    Sticky,
    Ephemeral,
    AdbConnect,
}

impl LeaseField {
    pub const ALL: [Self; 13] = [
        Self::Device,
        Self::Platform,
        Self::Kind,
        Self::Model,
        Self::Os,
        Self::Mode,
        Self::Minutes,
        Self::Wait,
        Self::Purpose,
        Self::AgentDevice,
        Self::Sticky,
        Self::Ephemeral,
        Self::AdbConnect,
    ];

    #[must_use]
    pub fn next(self) -> Self {
        let idx = Self::ALL.iter().position(|f| *f == self).unwrap_or(0);
        Self::ALL[(idx + 1) % Self::ALL.len()]
    }

    #[must_use]
    pub fn prev(self) -> Self {
        let idx = Self::ALL.iter().position(|f| *f == self).unwrap_or(0);
        Self::ALL[(idx + Self::ALL.len() - 1) % Self::ALL.len()]
    }

    pub const fn is_text(self) -> bool {
        matches!(
            self,
            Self::Device | Self::Model | Self::Os | Self::Minutes | Self::Wait | Self::Purpose
        )
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LeaseKindOpt {
    #[default]
    Any,
    Real,
    Virtual,
}

impl LeaseKindOpt {
    #[must_use]
    pub const fn cycle(self) -> Self {
        match self {
            Self::Any => Self::Real,
            Self::Real => Self::Virtual,
            Self::Virtual => Self::Any,
        }
    }

    pub const fn as_opt(self) -> Option<&'static str> {
        match self {
            Self::Any => None,
            Self::Real => Some("real"),
            Self::Virtual => Some("virtual"),
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Any => "Any",
            Self::Real => "Real",
            Self::Virtual => "Virtual",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LeaseModeOpt {
    #[default]
    Default,
    Slim,
    Full,
}

impl LeaseModeOpt {
    #[must_use]
    pub const fn cycle(self) -> Self {
        match self {
            Self::Default => Self::Slim,
            Self::Slim => Self::Full,
            Self::Full => Self::Default,
        }
    }

    pub const fn to_proto(self) -> Option<LeaseMode> {
        match self {
            Self::Default => None,
            Self::Slim => Some(LeaseMode::Slim),
            Self::Full => Some(LeaseMode::Full),
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Default => "Default",
            Self::Slim => "Slim",
            Self::Full => "Full",
        }
    }
}

/// Bitmask of boolean toggles on [`LeaseForm`] (keeps struct compact and pedantic-clean).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseFormFlags(u8);

impl Default for LeaseFormFlags {
    fn default() -> Self {
        // sticky defaults to true.
        Self(Self::STICKY)
    }
}

impl LeaseFormFlags {
    pub const AGENT_DEVICE: u8 = 1 << 0;
    pub const STICKY: u8 = 1 << 1;
    pub const EPHEMERAL: u8 = 1 << 2;
    pub const ADB_CONNECT: u8 = 1 << 3;

    pub const fn has(self, bit: u8) -> bool {
        (self.0 & bit) != 0
    }

    pub fn toggle(&mut self, bit: u8) {
        self.0 ^= bit;
    }

    pub fn set(&mut self, bit: u8, on: bool) {
        if on {
            self.0 |= bit;
        } else {
            self.0 &= !bit;
        }
    }
}

#[derive(Clone, Debug)]
pub struct LeaseForm {
    pub focus: LeaseField,
    pub device: TextInput,
    pub platform: PlatformFilter,
    pub kind: LeaseKindOpt,
    pub model: TextInput,
    pub os: TextInput,
    pub mode: LeaseModeOpt,
    pub minutes: TextInput,
    pub wait: TextInput,
    pub purpose: TextInput,
    pub flags: LeaseFormFlags,
    pub submitting_since: Option<i64>,
    pub error: Option<String>,
}

impl LeaseForm {
    pub fn for_device(dev: Option<&DeviceView>) -> Self {
        let mut form = Self {
            focus: LeaseField::Purpose,
            device: TextInput::default(),
            platform: PlatformFilter::All,
            kind: LeaseKindOpt::Any,
            model: TextInput::default(),
            os: TextInput::default(),
            mode: LeaseModeOpt::Default,
            minutes: TextInput::default(),
            wait: TextInput::default(),
            purpose: TextInput::default(),
            flags: LeaseFormFlags::default(),
            submitting_since: None,
            error: None,
        };
        if let Some(d) = dev {
            form.device.set(&d.info.id);
            form.platform = match d.info.platform {
                Platform::Android => PlatformFilter::Android,
                Platform::Ios => PlatformFilter::Ios,
            };
            if matches!(d.info.platform, Platform::Ios) {
                form.flags.set(LeaseFormFlags::AGENT_DEVICE, true);
            }
        } else {
            form.focus = LeaseField::Platform;
        }
        form
    }

    pub fn to_request(&self) -> Result<LeaseRequest, String> {
        let parse_opt_u32 = |input: &TextInput, name: &str| -> Result<Option<u32>, String> {
            let trimmed = input.value().trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            trimmed
                .parse::<u32>()
                .map(Some)
                .map_err(|_| format!("{name} must be a whole number"))
        };
        let minutes = parse_opt_u32(&self.minutes, "Minutes")?;
        let wait = parse_opt_u32(&self.wait, "Wait seconds")?;
        let non_empty = |i: &TextInput| {
            let s = i.value().trim();
            (!s.is_empty()).then(|| s.to_string())
        };
        let device = non_empty(&self.device);
        let platform = if device.is_some() {
            None
        } else {
            match self.platform {
                PlatformFilter::All => None,
                PlatformFilter::Android => Some("android".into()),
                PlatformFilter::Ios => Some("ios".into()),
            }
        };
        Ok(LeaseRequest {
            platform,
            kind: self.kind.as_opt().map(str::to_string),
            model: non_empty(&self.model),
            os: non_empty(&self.os),
            device,
            minutes,
            sticky: Some(self.flags.has(LeaseFormFlags::STICKY)),
            wait,
            purpose: non_empty(&self.purpose),
            agent_device: self.flags.has(LeaseFormFlags::AGENT_DEVICE),
            mode: self.mode.to_proto(),
            ephemeral: self.flags.has(LeaseFormFlags::EPHEMERAL),
            ..LeaseRequest::default()
        })
    }
}

#[derive(Clone, Debug)]
pub struct LeaseAccessModal {
    pub lease: LeaseView,
    pub reveal_tokens: bool,
    pub handover: Option<HandoverResponse>,
    pub handover_loading: bool,
}

#[derive(Clone, Debug)]
pub struct RenewModal {
    pub lease_id: String,
    pub device_label: String,
    pub minutes: TextInput,
    pub error: Option<String>,
}

#[derive(Clone, Debug)]
pub struct ReleaseModal {
    pub lease_id: String,
    pub device_label: String,
    pub holder: String,
    pub is_revoke: bool,
    pub is_virtual: bool,
    pub stop_virtual: bool,
}

#[derive(Clone, Debug)]
pub struct DisableModal {
    pub device_id: String,
    pub device_label: String,
    pub currently_disabled: bool,
    pub note: TextInput,
}

#[derive(Clone, Debug)]
pub struct ScreenshotModal {
    pub device_label: String,
    pub path: PathBuf,
    pub bytes: usize,
}

#[derive(Clone, Debug)]
pub struct AuditInspectorModal {
    pub entry: AuditEntry,
    pub scroll: u16,
}

#[derive(Clone, Debug, Default)]
pub struct JoinHubForm {
    pub url: TextInput,
    pub name: TextInput,
    pub token_file: TextInput,
    /// Active input field: `0` = URL, `1` = Alias (optional), `2` = Token file (optional).
    pub field: usize,
    pub submitting: bool,
    pub error: Option<String>,
}

impl JoinHubForm {
    pub fn new() -> Self {
        Self::default()
    }

    pub const fn next_field(&mut self) {
        self.field = (self.field + 1) % 3;
    }

    pub const fn prev_field(&mut self) {
        self.field = (self.field + 2) % 3;
    }

    pub fn active_input_mut(&mut self) -> &mut TextInput {
        match self.field {
            0 => &mut self.url,
            1 => &mut self.name,
            _ => &mut self.token_file,
        }
    }
}

#[derive(Clone, Debug)]
pub enum Modal {
    CommandPalette(CommandPaletteState),
    NewLease(Box<LeaseForm>),
    LeaseAccess(Box<LeaseAccessModal>),
    RenewLease(RenewModal),
    ReleaseConfirm(ReleaseModal),
    DisableDevice(DisableModal),
    ScreenshotSaved(ScreenshotModal),
    AuditInspector(AuditInspectorModal),
    HubSwitcher { selected: usize },
    JoinHub(JoinHubForm),
    Help { scroll: u16 },
}

// ---------- Tab-local states ----------

#[derive(Clone, Debug, Default)]
pub struct OverviewState {
    pub platform: PlatformFilter,
    pub agent: Option<String>,
    pub focus: OverviewFocus,
    pub recent_selected: usize,
    pub agent_selected: usize,
    pub queue_selected: usize,
}

#[derive(Clone, Debug, Default)]
pub struct DevicesState {
    pub search: TextInput,
    pub platform: PlatformFilter,
    pub agent: Option<String>,
    pub status: DeviceStatusFilter,
    pub sort_col: DeviceSortCol,
    pub sort_dir: SortDir,
    pub selected: usize,
}

#[derive(Clone, Debug, Default)]
pub struct DeviceDetailState {
    pub focus: DetailFocus,
    pub lease_selected: usize,
    pub activity_selected: usize,
    pub scroll_y: u16,
    pub leases_30d: Vec<LeaseView>,
    pub audit_recent: Vec<AuditEntry>,
    pub leases_slot: FetchSlot,
    pub audit_slot: FetchSlot,
}

#[derive(Clone, Debug)]
pub struct LeasesState {
    pub range: Range,
    pub view: LeasesViewMode,
    pub scope: LeaseScope,
    pub status: LeaseStateFilter,
    pub search: TextInput,
    pub pinned_lease: Option<String>,
    pub selected: usize,
    pub timeline_device: usize,
    pub timeline_lease: usize,
    pub timeline_scroll: usize,
}

impl Default for LeasesState {
    fn default() -> Self {
        Self {
            range: Range::Days7,
            view: LeasesViewMode::Table,
            scope: LeaseScope::All,
            status: LeaseStateFilter::All,
            search: TextInput::default(),
            pinned_lease: None,
            selected: 0,
            timeline_device: 0,
            timeline_lease: 0,
            timeline_scroll: 0,
        }
    }
}

#[derive(Clone, Debug)]
pub struct UsageState {
    pub range: Range,
    pub focus: UsageFocus,
    pub holder_selected: usize,
    pub device_selected: usize,
    pub scroll_y: u16,
}

impl Default for UsageState {
    fn default() -> Self {
        Self {
            range: Range::Days7,
            focus: UsageFocus::Overview,
            holder_selected: 0,
            device_selected: 0,
            scroll_y: 0,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct AuditState {
    pub search: TextInput,
    pub action: AuditActionFilter,
    pub device_filter: Option<String>,
    pub lease_filter: Option<String>,
    pub selected: usize,
    pub entries: Vec<AuditEntry>,
    pub has_more: bool,
    pub loading_more: bool,
    pub slot: FetchSlot,
    pub search_debounce_tick: Option<u64>,
}

/// Shared fetched data cache across tabs.
#[derive(Clone, Debug, Default)]
pub struct DataCache {
    pub whoami: Option<WhoAmI>,
    pub status: Option<StatusView>,
    pub queue: QueueView,
    pub devices: Vec<DeviceView>,
    pub leases_24h: Vec<LeaseView>,
    pub leases_7d: Vec<LeaseView>,
    pub leases_tab: Vec<LeaseView>,
    pub usage_24h: Option<Usage>,
    pub usage_24h_prev: Option<Usage>,
    pub usage_7d: Option<Usage>,
    pub usage_tab: Option<Usage>,
    pub usage_tab_prev: Option<Usage>,
    pub whoami_slot: FetchSlot,
    pub status_slot: FetchSlot,
    pub queue_slot: FetchSlot,
    pub devices_slot: FetchSlot,
    pub leases_24h_slot: FetchSlot,
    pub leases_7d_slot: FetchSlot,
    pub leases_tab_slot: FetchSlot,
    pub usage_24h_slot: FetchSlot,
    pub usage_24h_prev_slot: FetchSlot,
    pub usage_7d_slot: FetchSlot,
    pub usage_tab_slot: FetchSlot,
    pub usage_tab_prev_slot: FetchSlot,
    pub hub_error: Option<String>,
}

/// Complete Elm application state (owned solely by the event-loop task).
#[derive(Clone, Debug)]
pub struct AppState {
    pub hub_name: String,
    pub hub_url: String,
    pub hub_profiles: Vec<HubChoice>,
    pub route: Route,
    pub theme_mode: ThemeMode,
    pub input_mode: InputMode,
    pub refresh_secs: u64,
    pub sse: SseStatus,
    pub pending_sse: PendingRefreshes,
    pub tick: u64,
    pub dirty: bool,
    pub should_quit: bool,
    pub last_poll_live_at: i64,
    pub last_poll_analytics_at: i64,
    pub last_poll_audit_at: i64,
    pub data: DataCache,
    pub overview: OverviewState,
    pub devices: DevicesState,
    pub detail: DeviceDetailState,
    pub leases: LeasesState,
    pub usage: UsageState,
    pub audit: AuditState,
    pub modal: Option<Box<Modal>>,
    pub toast: Option<Toast>,
}

impl AppState {
    pub fn new(
        hub_url: String,
        initial_tab: Tab,
        initial_device: Option<String>,
        refresh_secs: u64,
        theme_mode: ThemeMode,
    ) -> Self {
        let route = match initial_device {
            Some(device_id) => Route::DeviceDetail {
                device_id,
                return_to: initial_tab,
            },
            None => Route::Tab(initial_tab),
        };
        let hub_profiles = hub_choices_from_config(&FarmConfig::default(), "local", &hub_url);
        Self {
            hub_name: "local".to_string(),
            hub_url,
            hub_profiles,
            route,
            theme_mode,
            input_mode: InputMode::Normal,
            refresh_secs: refresh_secs.max(1),
            sse: SseStatus::Connecting,
            pending_sse: PendingRefreshes::default(),
            tick: 0,
            dirty: true,
            should_quit: false,
            last_poll_live_at: 0,
            last_poll_analytics_at: 0,
            last_poll_audit_at: 0,
            data: DataCache::default(),
            overview: OverviewState::default(),
            devices: DevicesState::default(),
            detail: DeviceDetailState::default(),
            leases: LeasesState::default(),
            usage: UsageState::default(),
            audit: AuditState::default(),
            modal: None,
            toast: None,
        }
    }

    #[must_use]
    pub fn with_hub_name(mut self, name: impl Into<String>) -> Self {
        self.hub_name = name.into();
        for prof in &mut self.hub_profiles {
            prof.active = prof.name.eq_ignore_ascii_case(&self.hub_name);
        }
        self
    }

    #[must_use]
    pub fn with_hub_profiles(mut self, profiles: Vec<HubChoice>) -> Self {
        self.hub_profiles = profiles;
        self
    }

    pub const fn theme(&self) -> Theme {
        Theme::from_mode(self.theme_mode)
    }

    pub fn is_admin(&self) -> bool {
        self.data.whoami.as_ref().is_some_and(|w| w.admin)
    }

    pub fn my_principal(&self) -> Option<&str> {
        self.data.whoami.as_ref().map(|w| w.principal.as_str())
    }

    pub fn can_manage_lease(&self, lease: &LeaseView) -> bool {
        self.is_admin() || self.my_principal() == Some(lease.principal.as_str())
    }

    pub fn can_manage_device_lease(&self, dev: &DeviceView) -> bool {
        if dev.lease_id.is_none() {
            return false;
        }
        self.is_admin()
            || dev
                .leased_by
                .as_deref()
                .is_some_and(|holder| self.my_principal() == Some(holder))
    }

    pub fn can_screenshot_device(&self, dev: &DeviceView) -> bool {
        self.is_admin() || self.can_manage_device_lease(dev)
    }

    pub fn any_in_flight(&self) -> bool {
        let d = &self.data;
        d.whoami_slot.in_flight
            || d.status_slot.in_flight
            || d.queue_slot.in_flight
            || d.devices_slot.in_flight
            || d.leases_24h_slot.in_flight
            || d.leases_7d_slot.in_flight
            || d.leases_tab_slot.in_flight
            || d.usage_24h_slot.in_flight
            || d.usage_tab_slot.in_flight
            || self.audit.slot.in_flight
            || self.detail.leases_slot.in_flight
    }

    /// Disambiguated display label map for all known devices.
    pub fn device_labels(&self) -> HashMap<String, String> {
        device_labels(&self.data.devices)
    }

    /// All known agent IDs (sorted, deduplicated across devices and live status).
    pub fn all_agent_ids(&self) -> Vec<String> {
        let mut set: HashSet<&str> = HashSet::new();
        for d in &self.data.devices {
            set.insert(d.agent.as_str());
        }
        if let Some(st) = &self.data.status {
            for a in &st.agents {
                set.insert(a.id.as_str());
            }
        }
        let mut out: Vec<String> = set.into_iter().map(str::to_string).collect();
        out.sort();
        out
    }

    /// Filtered & sorted device rows for the Devices tab.
    #[expect(clippy::cast_precision_loss, reason = "7d device busy ratio")]
    pub fn filtered_devices(&self, now: i64) -> Vec<DeviceRow> {
        let labels = self.device_labels();
        let usage_by_id: HashMap<&str, (u32, i64)> = self.data.usage_7d.as_ref().map_or_default(|u| {
            u.devices
                .iter()
                .map(|d| (d.device_id.as_str(), (d.leases, d.seconds)))
                .collect()
        });
        let last_map = last_used_map(&self.data.leases_7d, now);
        let needle = self.devices.search.value().trim().to_ascii_lowercase();
        let week_secs = Range::Days7.secs() as f64;

        let mut rows: Vec<DeviceRow> = self
            .data
            .devices
            .iter()
            .filter(|d| self.devices.platform.matches(d.info.platform))
            .filter(|d| self.devices.agent.as_deref().is_none_or(|a| d.agent == a))
            .filter_map(|d| {
                let avail = availability(d);
                if !self.devices.status.matches(avail) {
                    return None;
                }
                let label = labels.get(&d.info.id).cloned().unwrap_or_else(|| d.info.name.clone());
                if !needle.is_empty() {
                    let hay = [
                        label.as_str(),
                        d.info.id.as_str(),
                        d.info.serial.as_str(),
                        d.info.model.as_str(),
                        d.agent.as_str(),
                        d.info.os_version.as_str(),
                        d.leased_by.as_deref().unwrap_or(""),
                    ];
                    if !hay.iter().any(|h| h.to_ascii_lowercase().contains(&needle)) {
                        return None;
                    }
                }
                let (leases_7d, secs_7d) = usage_by_id.get(d.info.id.as_str()).copied().unwrap_or((0, 0));
                let last_used = if d.leased_by.is_some() {
                    Some(now)
                } else {
                    last_map.get(&d.info.id).copied()
                };
                Some(DeviceRow {
                    device: d.clone(),
                    label,
                    availability: avail,
                    leases_7d,
                    busy_7d_ratio: (secs_7d.max(0) as f64 / week_secs).clamp(0.0, 1.0),
                    last_used,
                })
            })
            .collect();

        let dir = self.devices.sort_dir;
        rows.sort_by(|a, b| {
            let ord = match self.devices.sort_col {
                DeviceSortCol::Status => a.availability.cmp(&b.availability).then_with(|| a.label.cmp(&b.label)),
                DeviceSortCol::Device => a.label.cmp(&b.label),
                DeviceSortCol::System => a
                    .device
                    .info
                    .platform
                    .as_str()
                    .cmp(b.device.info.platform.as_str())
                    .then_with(|| a.device.info.os_version.cmp(&b.device.info.os_version))
                    .then_with(|| a.label.cmp(&b.label)),
                DeviceSortCol::Agent => a.device.agent.cmp(&b.device.agent).then_with(|| a.label.cmp(&b.label)),
                DeviceSortCol::Leases7d => a.leases_7d.cmp(&b.leases_7d).then_with(|| a.label.cmp(&b.label)),
                DeviceSortCol::Busy7d => a
                    .busy_7d_ratio
                    .total_cmp(&b.busy_7d_ratio)
                    .then_with(|| a.label.cmp(&b.label)),
                DeviceSortCol::LastUsed => a
                    .last_used
                    .unwrap_or(0)
                    .cmp(&b.last_used.unwrap_or(0))
                    .then_with(|| a.label.cmp(&b.label)),
            };
            match dir {
                SortDir::Asc => ord,
                SortDir::Desc => ord.reverse(),
            }
        });
        rows
    }

    /// Filtered leases for the Leases tab (newest first).
    pub fn filtered_leases(&self) -> Vec<&LeaseView> {
        let labels = self.device_labels();
        let needle = self.leases.search.value().trim().to_ascii_lowercase();
        let mine_only = matches!(self.leases.scope, LeaseScope::Mine);
        let me = self.my_principal();

        let mut rows: Vec<&LeaseView> = self
            .data
            .leases_tab
            .iter()
            .filter(|l| {
                if let Some(pinned) = &self.leases.pinned_lease {
                    return l.id == *pinned;
                }
                if mine_only && me.is_some_and(|p| l.principal != p) {
                    return false;
                }
                if !self.leases.status.matches(l) {
                    return false;
                }
                if needle.is_empty() {
                    return true;
                }
                let lbl = labels.get(&l.device_id).map_or(l.device_name.as_str(), String::as_str);
                [
                    l.principal.as_str(),
                    l.purpose.as_deref().unwrap_or(""),
                    l.device_id.as_str(),
                    lbl,
                    l.id.as_str(),
                ]
                .iter()
                .any(|s| s.to_ascii_lowercase().contains(&needle))
            })
            .collect();
        rows.sort_by_key(|l| std::cmp::Reverse(l.created_at));
        rows
    }

    /// Devices scoped to the Overview filters.
    pub fn overview_devices(&self) -> Vec<&DeviceView> {
        self.data
            .devices
            .iter()
            .filter(|d| self.overview.platform.matches(d.info.platform))
            .filter(|d| self.overview.agent.as_deref().is_none_or(|a| d.agent == a))
            .collect()
    }

    /// Recent 24h leases scoped to Overview devices (newest first).
    pub fn overview_recent_leases(&self) -> Vec<&LeaseView> {
        let ids: HashSet<&str> = self
            .overview_devices()
            .into_iter()
            .map(|d| d.info.id.as_str())
            .collect();
        let mut out: Vec<&LeaseView> = self
            .data
            .leases_24h
            .iter()
            .filter(|l| ids.contains(l.device_id.as_str()))
            .collect();
        out.sort_by_key(|l| std::cmp::Reverse(l.created_at));
        out
    }

    /// Ranked items for the Command Palette matching `query`.
    pub fn command_items(&self, query: &str) -> Vec<CommandItem> {
        let mut items = Vec::new();
        for tab in Tab::ALL {
            let title = tab.title().to_string();
            if let Some(score) = fuzzy_score(query, &format!("page {title}")) {
                items.push(CommandItem {
                    group: "Pages",
                    title,
                    subtitle: format!("Tab {}", tab.number()),
                    target: CommandTarget::Tab(tab),
                    score: score + 20,
                });
            }
        }
        let labels = self.device_labels();
        for dev in &self.data.devices {
            let lbl = labels
                .get(&dev.info.id)
                .cloned()
                .unwrap_or_else(|| dev.info.name.clone());
            let hay = format!(
                "{lbl} {} {} {} {} {}",
                dev.info.name, dev.info.model, dev.info.serial, dev.info.id, dev.agent
            );
            if let Some(score) = fuzzy_score(query, &hay) {
                let avail = availability(dev);
                items.push(CommandItem {
                    group: "Devices",
                    title: lbl,
                    subtitle: format!(
                        "{} {} · {} · {}",
                        dev.info.platform,
                        dev.info.os_version,
                        dev.agent,
                        avail.label()
                    ),
                    target: CommandTarget::Device(dev.info.id.clone()),
                    score,
                });
            }
        }
        for agent_id in self.all_agent_ids() {
            let host = self
                .data
                .status
                .as_ref()
                .and_then(|s| s.agents.iter().find(|a| a.id == agent_id))
                .map_or("", |a| a.hostname.as_str());
            let hay = format!("agent {agent_id} {host}");
            if let Some(score) = fuzzy_score(query, &hay) {
                let count = self.data.devices.iter().filter(|d| d.agent == agent_id).count();
                items.push(CommandItem {
                    group: "Agents",
                    title: agent_id.clone(),
                    subtitle: format!("{count} devices"),
                    target: CommandTarget::Agent(agent_id),
                    score,
                });
            }
        }

        let mut actions = vec![
            (
                "Switch / manage hubs (H)",
                "Switch active hub or manage saved profiles",
                CommandTarget::HubSwitcher,
            ),
            (
                "Join new hub...",
                "Connect to and save a remote farm hub",
                CommandTarget::JoinHub,
            ),
            ("New Lease", "Allocate a device with options", CommandTarget::NewLease),
            (
                "Release All My Leases",
                "Release all your active leases",
                CommandTarget::ReleaseAllMine,
            ),
            ("Refresh Now", "Re-fetch active view data", CommandTarget::RefreshAll),
            (
                "Toggle Theme",
                "Switch between dark and light theme",
                CommandTarget::ToggleTheme,
            ),
            (
                "Export Leases CSV",
                "Write filtered leases to CSV file",
                CommandTarget::ExportLeasesCsv,
            ),
        ];
        if let Some(url) = self
            .data
            .status
            .as_ref()
            .and_then(|s| s.victorialogs.as_ref())
            .and_then(|v| v.explore.clone())
        {
            actions.push((
                "Open Grafana Logs",
                "Launch VictoriaLogs Explore URL",
                CommandTarget::OpenGrafana(url),
            ));
        }
        for (title, sub, target) in actions {
            if let Some(score) = fuzzy_score(query, &format!("action {title} {sub}")) {
                items.push(CommandItem {
                    group: "Actions",
                    title: title.into(),
                    subtitle: sub.into(),
                    target,
                    score,
                });
            }
        }
        for prof in &self.hub_profiles {
            let title = format!("Hub: {} ({})", prof.name, prof.url);
            let active_tag = if prof.active { " · active" } else { "" };
            let subtitle = format!("{}{active_tag}", prof.auth);
            let hay = format!("hub switch {} {} {}", prof.name, prof.url, prof.auth);
            if let Some(score) = fuzzy_score(query, &hay) {
                items.push(CommandItem {
                    group: "Hubs",
                    title,
                    subtitle,
                    target: CommandTarget::SwitchHub(prof.name.clone()),
                    score,
                });
            }
        }

        items.sort_by(|a, b| b.score.cmp(&a.score).then_with(|| a.title.cmp(&b.title)));
        items
    }

    pub fn set_toast(&mut self, message: impl Into<String>, tone: Tone, now: i64) {
        let expires_at = if matches!(tone, Tone::Danger) {
            Some(now + 8)
        } else {
            Some(now + 4)
        };
        self.toast = Some(Toast {
            message: message.into(),
            tone,
            expires_at,
        });
    }
}

// ---------- Messages & Side Effects ----------

/// Which slot a `Usage` or `Leases` API response populates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeasesSlot {
    Day24h,
    Days7,
    Tab,
    DeviceDetail,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UsageSlot {
    Day24h,
    Day24hPrev,
    Days7,
    Tab,
    TabPrev,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditSlot {
    TabReplace,
    TabAppend,
    DeviceDetail,
}

/// Asynchronous results delivered from `worker.rs` back into `update()`.
#[derive(Clone, Debug)]
pub enum ApiResponse {
    WhoAmI(u64, Result<WhoAmI, ApiError>),
    Status(u64, Result<StatusView, ApiError>),
    Queue(u64, Result<QueueView, ApiError>),
    Devices(u64, Result<Vec<DeviceView>, ApiError>),
    Leases(LeasesSlot, u64, Result<Vec<LeaseView>, ApiError>),
    Usage(UsageSlot, u64, Result<Usage, ApiError>),
    Audit(AuditSlot, u64, Result<Vec<AuditEntry>, ApiError>),
    LeaseFetched(Result<LeaseView, ApiError>),
    LeaseCreated {
        result: Result<LeaseView, ApiError>,
        adb_connect: bool,
    },
    LeaseRenewed(Result<LeaseView, ApiError>),
    LeaseReleased {
        lease_id: String,
        result: Result<(), ApiError>,
    },
    HandoverCreated(Result<HandoverResponse, ApiError>),
    DeviceToggled {
        device_id: String,
        disabled: bool,
        result: Result<(), ApiError>,
    },
    ScreenshotSaved {
        device_label: String,
        result: Result<(PathBuf, usize), String>,
    },
}

/// Local non-HTTP side-effect outcomes.
#[derive(Clone, Debug)]
pub enum LocalResponse {
    ClipboardCopied(Result<String, String>),
    AdbConnected(Result<String, String>),
    ExternalOpened(Result<String, String>),
    CsvExported(Result<PathBuf, String>),
}

/// All inputs processed by the pure Elm [`crate::tui::update::update`] reducer.
#[derive(Clone, Debug)]
pub enum Msg {
    Init,
    Key(KeyEvent),
    Paste(String),
    Mouse(MouseEvent),
    Resize(u16, u16),
    Tick,
    SseStatus(SseStatus),
    SseEvent(HubEvent),
    SseLagged(u64),
    Api(Box<ApiResponse>),
    Local(LocalResponse),
    HubSwitched {
        name: String,
        url: String,
        profiles: Vec<HubChoice>,
    },
    HubProfilesUpdated {
        profiles: Vec<HubChoice>,
        toast: Option<String>,
    },
    JoinHubFailed(String),
    AgentDrainDone {
        id: String,
        drained: bool,
        result: Result<(), ApiError>,
    },
    QuitSignal,
}

/// Side effects emitted by the pure reducer and executed asynchronously by `worker.rs`.
#[derive(Clone, Debug)]
pub enum Effect {
    FetchWhoAmI(u64),
    FetchStatus(u64),
    FetchQueue(u64),
    FetchDevices(u64),
    FetchLeases {
        slot: LeasesSlot,
        gen_id: u64,
        filter: LeaseListFilter,
    },
    FetchUsage {
        slot: UsageSlot,
        gen_id: u64,
        filter: UsageFilter,
    },
    FetchAudit {
        slot: AuditSlot,
        gen_id: u64,
        filter: AuditFilter,
    },
    FetchLeaseDetail(String),
    CreateLease {
        req: Box<LeaseRequest>,
        adb_connect: bool,
    },
    CancelCreateLease,
    RenewLease {
        id: String,
        minutes: Option<u32>,
    },
    ReleaseLease {
        id: String,
        stop: bool,
    },
    HandoverLease {
        id: String,
    },
    DisableDevice {
        id: String,
        note: Option<String>,
    },
    EnableDevice {
        id: String,
    },
    SaveScreenshot {
        device_id: String,
        device_label: String,
        lease_id: Option<String>,
    },
    CopyClipboard {
        label: String,
        text: String,
    },
    RunAdbConnect(String),
    OpenExternal(String),
    ExportCsv {
        filename: String,
        content: String,
    },
    SwitchHub {
        name: String,
    },
    JoinHub {
        url: String,
        name: Option<String>,
        token_file: Option<String>,
    },
    RemoveHub {
        name: String,
    },
    DrainAgent {
        id: String,
        drain: bool,
        note: Option<String>,
    },
    Quit,
}

/// Helper to build a `UsageFilter` from a [`TimeWindow`].
pub const fn usage_filter(w: TimeWindow) -> UsageFilter {
    UsageFilter {
        from: Some(w.from),
        to: Some(w.to),
        bucket: None,
    }
}

/// Helper to build a `LeaseListFilter` from a [`TimeWindow`] and optional device id.
pub fn leases_filter(w: TimeWindow, device: Option<String>) -> LeaseListFilter {
    LeaseListFilter {
        all: true,
        limit: Some(5000),
        from: Some(w.from),
        to: Some(w.to),
        principal: None,
        device,
    }
}

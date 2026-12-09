//! Agent capacity budgeting, host memory/disk pressure hysteresis, and leased-device crash recovery.

use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use serde::Deserialize;

use super::runner::{CommandRunner, CommandSpec};
use crate::proto::{DeviceState, Platform};

/// Default free-disk pressure floor (10 GiB).
pub const DEFAULT_DISK_PRESSURE_BYTES: u64 = 10 * 1024 * 1024 * 1024;
/// Default clear hysteresis window (seconds) before stepping down memory pressure.
pub const DEFAULT_PRESSURE_CLEAR_SECS: i64 = 60;

const GIB: u64 = 1024 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CapacityStrategy {
    /// Derive limits from host CPU cores and RAM, enforcing a host RAM budget.
    #[default]
    Resource,
    /// Use explicit fixed caps without a RAM budget.
    Fixed,
}

#[derive(Clone, Debug, Deserialize)]
pub struct CapacityConfig {
    #[serde(default)]
    pub strategy: CapacityStrategy,
    #[serde(default)]
    pub max_running: Option<usize>,
    #[serde(default)]
    pub ios_max_devices: Option<usize>,
    #[serde(default)]
    pub ios_max_running: Option<usize>,
    #[serde(default)]
    pub android_max_devices: Option<usize>,
    #[serde(default)]
    pub android_max_running: Option<usize>,
    #[serde(default = "d_ios_ram")]
    pub ios_ram_bytes: u64,
    #[serde(default = "d_ios_slim_ram")]
    pub ios_slim_ram_bytes: u64,
    #[serde(default = "d_android_ram")]
    pub android_ram_bytes: u64,
    #[serde(default = "d_reserve_ram")]
    pub reserve_host_bytes: u64,
    #[serde(default = "d_disk_floor")]
    pub disk_pressure_bytes: u64,
}

fn d_ios_ram() -> u64 {
    1_610_612_736 // 1.5 GiB
}
fn d_ios_slim_ram() -> u64 {
    1_073_741_824 // 1.0 GiB
}
fn d_android_ram() -> u64 {
    4_294_967_296 // 4.0 GiB
}
fn d_reserve_ram() -> u64 {
    4_294_967_296 // 4.0 GiB
}
fn d_disk_floor() -> u64 {
    DEFAULT_DISK_PRESSURE_BYTES
}

impl Default for CapacityConfig {
    fn default() -> Self {
        Self {
            strategy: CapacityStrategy::Resource,
            max_running: None,
            ios_max_devices: None,
            ios_max_running: None,
            android_max_devices: None,
            android_max_running: None,
            ios_ram_bytes: d_ios_ram(),
            ios_slim_ram_bytes: d_ios_slim_ram(),
            android_ram_bytes: d_android_ram(),
            reserve_host_bytes: d_reserve_ram(),
            disk_pressure_bytes: d_disk_floor(),
        }
    }
}

/// Snapshot of host CPU, RAM and disk capacity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostResources {
    pub cpu_cores: usize,
    pub total_ram_bytes: u64,
    pub available_ram_bytes: u64,
    pub free_disk_bytes: u64,
}

/// Effective virtual-device concurrency and RAM limits for an agent host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapacityLimits {
    pub max_running: usize,
    pub ios_max_devices: usize,
    pub ios_max_running: usize,
    pub android_max_devices: usize,
    pub android_max_running: usize,
    pub ram_budget_bytes: Option<u64>,
}

/// Compute effective capacity limits from `cfg` and host hardware facts.
pub fn compute_capacity(cfg: &CapacityConfig, host: HostResources) -> CapacityLimits {
    match cfg.strategy {
        CapacityStrategy::Resource => {
            let ios_default = (host.cpu_cores / 2).max(1);
            let ram_gib = (host.total_ram_bytes / GIB) as usize;
            let android_default = (host.cpu_cores / 4).min(ram_gib / 8).max(1);

            let ios_max_devices = cfg.ios_max_devices.unwrap_or(ios_default).max(1);
            let ios_max_running = cfg.ios_max_running.unwrap_or(ios_default).max(1);
            let android_max_devices = cfg.android_max_devices.unwrap_or(android_default).max(1);
            let android_max_running = cfg.android_max_running.unwrap_or(android_default).max(1);
            let max_running = cfg
                .max_running
                .unwrap_or(ios_max_running.saturating_add(android_max_running))
                .max(1);
            let ram_budget_bytes = Some(host.total_ram_bytes.saturating_sub(cfg.reserve_host_bytes));

            CapacityLimits {
                max_running,
                ios_max_devices,
                ios_max_running,
                android_max_devices,
                android_max_running,
                ram_budget_bytes,
            }
        }
        CapacityStrategy::Fixed => {
            let max_running = cfg.max_running.unwrap_or(2).max(1);
            let ios_max_running = cfg.ios_max_running.unwrap_or(max_running).max(1);
            let ios_max_devices = cfg.ios_max_devices.unwrap_or(ios_max_running).max(1);
            let android_max_running = cfg.android_max_running.unwrap_or(max_running).max(1);
            let android_max_devices = cfg.android_max_devices.unwrap_or(android_max_running).max(1);

            CapacityLimits {
                max_running,
                ios_max_devices,
                ios_max_running,
                android_max_devices,
                android_max_running,
                ram_budget_bytes: None,
            }
        }
    }
}

/// Estimated RAM footprint for one virtual device.
pub fn ram_for_device(cfg: &CapacityConfig, platform: Platform, slim: bool) -> u64 {
    match platform {
        Platform::Ios if slim => cfg.ios_slim_ram_bytes,
        Platform::Ios => cfg.ios_ram_bytes,
        Platform::Android => cfg.android_ram_bytes,
    }
}

/// Whether adding `add_bytes` fits inside `limits.ram_budget_bytes` (always true when unlimited).
pub fn fits_ram_budget(limits: CapacityLimits, used_bytes: u64, add_bytes: u64) -> bool {
    limits
        .ram_budget_bytes
        .is_none_or(|budget| used_bytes.saturating_add(add_bytes) <= budget)
}

/// Whether free disk space has fallen below `threshold_bytes`.
pub fn is_under_disk_pressure(free_bytes: u64, threshold_bytes: u64) -> bool {
    free_bytes < threshold_bytes
}

/// Native OS memory pressure signal (macOS `memory_pressure`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum MemoryPressureLevel {
    Normal,
    Warn,
    Critical,
}

/// Actionable throttling step derived from host memory samples.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PressureStep {
    None,
    WarmingPaused,
    NewDevicesPaused,
}

impl PressureStep {
    /// Numeric severity for telemetry: `0` = normal, `1` = warn, `2` = critical.
    pub fn as_u8(self) -> u8 {
        match self {
            Self::None => 0,
            Self::WarmingPaused => 1,
            Self::NewDevicesPaused => 2,
        }
    }
}

/// Single reading of host memory availability and optional OS pressure level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemorySample {
    pub total_bytes: u64,
    pub available_bytes: u64,
    pub level: Option<MemoryPressureLevel>,
}

impl MemorySample {
    /// Available memory as a floored whole percentage (`0..=100`).
    pub fn available_percent(self) -> u8 {
        if self.total_bytes == 0 {
            return 0;
        }
        let pct = self.available_bytes.saturating_mul(100) / self.total_bytes;
        pct.min(100) as u8
    }
}

/// Hysteresis tracker for host memory pressure.
///
/// Steps up immediately on any reading meeting `WarmingPaused` or `NewDevicesPaused`, and only
/// steps back down after `clear_after_secs` continuous seconds of healthy readings.
#[derive(Clone, Debug)]
pub struct MemoryPressureTracker {
    warn_min_avail_pct: u8,
    critical_min_avail_pct: u8,
    clear_after_secs: i64,
    warming_active: bool,
    warming_clear_since: Option<i64>,
    new_devices_active: bool,
    new_devices_clear_since: Option<i64>,
}

impl Default for MemoryPressureTracker {
    fn default() -> Self {
        Self::new(20, 10, DEFAULT_PRESSURE_CLEAR_SECS)
    }
}

impl MemoryPressureTracker {
    pub fn new(warn_min_avail_pct: u8, critical_min_avail_pct: u8, clear_after_secs: i64) -> Self {
        Self {
            warn_min_avail_pct,
            critical_min_avail_pct,
            clear_after_secs: clear_after_secs.max(0),
            warming_active: false,
            warming_clear_since: None,
            new_devices_active: false,
            new_devices_clear_since: None,
        }
    }

    /// Observe a new memory sample at `now_secs` and return the current [`PressureStep`].
    pub fn observe(&mut self, sample: MemorySample, now_secs: i64) -> PressureStep {
        let avail_pct = sample.available_percent();
        let hits_critical = sample.level == Some(MemoryPressureLevel::Critical)
            || (self.critical_min_avail_pct > 0 && avail_pct < self.critical_min_avail_pct);
        let hits_warn = hits_critical
            || sample.level.is_some_and(|l| l >= MemoryPressureLevel::Warn)
            || (self.warn_min_avail_pct > 0 && avail_pct < self.warn_min_avail_pct);

        update_hold(
            &mut self.new_devices_active,
            &mut self.new_devices_clear_since,
            hits_critical,
            now_secs,
            self.clear_after_secs,
        );
        update_hold(
            &mut self.warming_active,
            &mut self.warming_clear_since,
            hits_warn,
            now_secs,
            self.clear_after_secs,
        );

        self.step()
    }

    pub fn step(&self) -> PressureStep {
        if self.new_devices_active {
            PressureStep::NewDevicesPaused
        } else if self.warming_active {
            PressureStep::WarmingPaused
        } else {
            PressureStep::None
        }
    }
}

fn update_hold(
    active: &mut bool,
    clear_since: &mut Option<i64>,
    triggered: bool,
    now_secs: i64,
    clear_after_secs: i64,
) {
    if triggered {
        *active = true;
        *clear_since = None;
        return;
    }
    if !*active {
        return;
    }
    match *clear_since {
        None => {
            if clear_after_secs == 0 {
                *active = false;
            } else {
                *clear_since = Some(now_secs);
            }
        }
        Some(since) => {
            if now_secs.saturating_sub(since) >= clear_after_secs {
                *active = false;
                *clear_since = None;
            }
        }
    }
}

/// Parse macOS `memory_pressure -Q` output into a pressure level and optional free percentage.
pub fn parse_macos_memory_pressure(stdout: &str) -> (Option<MemoryPressureLevel>, Option<u8>) {
    let lower = stdout.to_ascii_lowercase();
    let level = if lower.contains("critical") {
        Some(MemoryPressureLevel::Critical)
    } else if lower.contains("warn") {
        Some(MemoryPressureLevel::Warn)
    } else if lower.contains("normal") {
        Some(MemoryPressureLevel::Normal)
    } else {
        None
    };

    let mut free_pct = None;
    for line in stdout.lines() {
        if let Some((_, rest)) = line.split_once(':') {
            let trimmed = rest.trim().trim_end_matches('%').trim();
            if line.to_ascii_lowercase().contains("free percentage")
                && let Ok(v) = trimmed.parse::<u8>()
            {
                free_pct = Some(v.min(100));
            }
        }
    }
    (level, free_pct)
}

/// Parse Linux `/proc/meminfo` into `(total_bytes, available_bytes)`.
pub fn parse_proc_meminfo(contents: &str) -> Option<(u64, u64)> {
    let mut total_kib = None;
    let mut avail_kib = None;
    let mut free_kib = 0u64;
    let mut buffers_kib = 0u64;
    let mut cached_kib = 0u64;

    for line in contents.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        let Some(val) = rest.split_whitespace().next().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        match key.trim() {
            "MemTotal" => total_kib = Some(val),
            "MemAvailable" => avail_kib = Some(val),
            "MemFree" => free_kib = val,
            "Buffers" => buffers_kib = val,
            "Cached" => cached_kib = val,
            _ => {}
        }
    }

    let total = total_kib?;
    let avail = avail_kib.unwrap_or_else(|| free_kib.saturating_add(buffers_kib).saturating_add(cached_kib));
    Some((total.saturating_mul(1024), avail.saturating_mul(1024)))
}

/// Parse POSIX `df -k <path>` output into `(total_bytes, available_bytes)`.
pub fn parse_df_usage_bytes(stdout: &str) -> Option<(u64, u64)> {
    let data_line = stdout.lines().skip(1).find(|l| !l.trim().is_empty())?;
    let cols: Vec<&str> = data_line.split_whitespace().collect();
    // Standard `df -k`: Filesystem 1024-blocks Used Available Capacity ...
    let total_kib = cols.get(1)?.parse::<u64>().ok()?;
    let avail_kib = cols.get(3)?.parse::<u64>().ok()?;
    Some((total_kib.saturating_mul(1024), avail_kib.saturating_mul(1024)))
}

/// Parse POSIX `df -k <path>` output into available bytes.
pub fn parse_df_available_bytes(stdout: &str) -> Option<u64> {
    parse_df_usage_bytes(stdout).map(|(_, avail)| avail)
}

/// Sample host memory using `runner` (macOS `sysctl` + `memory_pressure`) or `/proc/meminfo` on Linux.
pub async fn sample_host_memory(runner: &dyn CommandRunner) -> Option<MemorySample> {
    if cfg!(target_os = "macos") {
        let mem = runner
            .run(
                CommandSpec::new("/usr/sbin/sysctl")
                    .args(["-n", "hw.memsize"])
                    .timeout(Duration::from_secs(5)),
            )
            .await
            .ok()?;
        let total_bytes = mem.stdout_str().trim().parse::<u64>().ok()?;
        let mp = runner
            .run(
                CommandSpec::new("/usr/bin/memory_pressure")
                    .arg("-Q")
                    .timeout(Duration::from_secs(5)),
            )
            .await
            .ok();
        let (level, free_pct) = mp
            .as_ref()
            .filter(|o| o.success())
            .map_or((None, None), |o| parse_macos_memory_pressure(&o.stdout_str()));
        let available_bytes = free_pct.map_or(total_bytes / 2, |p| total_bytes.saturating_mul(u64::from(p)) / 100);
        return Some(MemorySample {
            total_bytes,
            available_bytes,
            level,
        });
    }
    let text = std::fs::read_to_string("/proc/meminfo").ok()?;
    let (total_bytes, available_bytes) = parse_proc_meminfo(&text)?;
    Some(MemorySample {
        total_bytes,
        available_bytes,
        level: None,
    })
}

/// Query `(total_bytes, available_bytes)` on the filesystem containing `path` via `df -k`.
pub async fn disk_usage_bytes(runner: &dyn CommandRunner, path: &Path) -> Option<(u64, u64)> {
    let out = runner
        .run(
            CommandSpec::new("df")
                .args(["-k", &path.display().to_string()])
                .timeout(Duration::from_secs(5)),
        )
        .await
        .ok()?;
    if !out.success() {
        return None;
    }
    parse_df_usage_bytes(&out.stdout_str())
}

/// Query free disk bytes on the filesystem containing `path` via `df -k`.
pub async fn free_disk_bytes(runner: &dyn CommandRunner, path: &Path) -> Option<u64> {
    disk_usage_bytes(runner, path).await.map(|(_, avail)| avail)
}

/// Decision produced by [`LeaseHealthTracker::observe`] for one leased virtual device.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HealthAction {
    None,
    Reboot { attempt: u32 },
    DeviceLost,
}

#[derive(Clone, Debug, Default)]
struct LeaseHealthEntry {
    consecutive_stopped: u32,
    consecutive_unavailable: u32,
    recovery_attempts: u32,
}

/// Tracks leased virtual device crashes and triggers bounded auto-reboot recovery.
///
/// Mirrors battle-tested simulator/emulator health monitoring: requires `stable_observations`
/// (default `2`) consecutive `Stopped` readings before attempting a reboot, retries up to
/// `max_recovery_attempts` (default `3`) under the same lease, and escalates to `DeviceLost`
/// if recovery is exhausted or the device disappears completely.
#[derive(Clone, Debug)]
pub struct LeaseHealthTracker {
    stable_observations: u32,
    max_recovery_attempts: u32,
    entries: HashMap<String, LeaseHealthEntry>,
}

impl Default for LeaseHealthTracker {
    fn default() -> Self {
        Self::new(2, 3)
    }
}

impl LeaseHealthTracker {
    pub fn new(stable_observations: u32, max_recovery_attempts: u32) -> Self {
        Self {
            stable_observations: stable_observations.max(1),
            max_recovery_attempts,
            entries: HashMap::new(),
        }
    }

    pub fn observe(&mut self, lease_id: &str, state: DeviceState) -> HealthAction {
        let entry = self.entries.entry(lease_id.to_string()).or_default();
        match state {
            DeviceState::Ready => {
                entry.consecutive_stopped = 0;
                entry.consecutive_unavailable = 0;
                entry.recovery_attempts = 0;
                HealthAction::None
            }
            DeviceState::Stopped => {
                entry.consecutive_unavailable = 0;
                entry.consecutive_stopped = entry.consecutive_stopped.saturating_add(1);
                if entry.consecutive_stopped < self.stable_observations {
                    return HealthAction::None;
                }
                entry.consecutive_stopped = 0;
                if entry.recovery_attempts >= self.max_recovery_attempts {
                    HealthAction::DeviceLost
                } else {
                    entry.recovery_attempts = entry.recovery_attempts.saturating_add(1);
                    HealthAction::Reboot {
                        attempt: entry.recovery_attempts,
                    }
                }
            }
            DeviceState::Unavailable => {
                entry.consecutive_stopped = 0;
                entry.consecutive_unavailable = entry.consecutive_unavailable.saturating_add(1);
                if entry.consecutive_unavailable >= self.stable_observations {
                    HealthAction::DeviceLost
                } else {
                    HealthAction::None
                }
            }
        }
    }

    pub fn remove(&mut self, lease_id: &str) {
        self.entries.remove(lease_id);
    }

    pub fn attempts(&self, lease_id: &str) -> u32 {
        self.entries.get(lease_id).map_or(0, |e| e.recovery_attempts)
    }
}

//! Pure analytics, formatting, time-series and label helpers for the TUI.
//!
//! Zero I/O, zero async, deterministic with injected `now: i64`.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};

use jiff::Timestamp;
use jiff::tz::TimeZone;

static DISPLAY_UTC: AtomicBool = AtomicBool::new(false);

/// Force UTC timezone for TUI date/time formatting (used for deterministic rendering tests).
pub fn set_display_utc(utc: bool) {
    DISPLAY_UTC.store(utc, Ordering::Relaxed);
}

fn display_tz() -> TimeZone {
    if DISPLAY_UTC.load(Ordering::Relaxed) {
        TimeZone::UTC
    } else {
        TimeZone::system()
    }
}

use crate::proto::{DeviceCapabilities, DeviceState, DeviceView, DriverKind, LeaseView, Platform, Usage};
use crate::tui::theme::Tone;

/// Selectable analytics / history window presets.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Range {
    Day24h,
    #[default]
    Days7,
    Days30,
    Days90,
}

impl Range {
    pub const ALL: [Self; 4] = [Self::Day24h, Self::Days7, Self::Days30, Self::Days90];

    pub const fn secs(self) -> i64 {
        match self {
            Self::Day24h => 86_400,
            Self::Days7 => 7 * 86_400,
            Self::Days30 => 30 * 86_400,
            Self::Days90 => 90 * 86_400,
        }
    }

    pub const fn short_label(self) -> &'static str {
        match self {
            Self::Day24h => "24h",
            Self::Days7 => "7d",
            Self::Days30 => "30d",
            Self::Days90 => "90d",
        }
    }

    pub const fn long_label(self) -> &'static str {
        match self {
            Self::Day24h => "Last 24 hours",
            Self::Days7 => "Last 7 days",
            Self::Days30 => "Last 30 days",
            Self::Days90 => "Last 90 days",
        }
    }

    pub const fn spark_buckets(self) -> usize {
        match self {
            Self::Day24h => 24,
            Self::Days7 => 28,
            Self::Days30 => 30,
            Self::Days90 => 45,
        }
    }

    #[must_use]
    pub const fn prev(self) -> Self {
        match self {
            Self::Day24h | Self::Days7 => Self::Day24h,
            Self::Days30 => Self::Days7,
            Self::Days90 => Self::Days30,
        }
    }

    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Day24h => Self::Days7,
            Self::Days7 => Self::Days30,
            Self::Days30 | Self::Days90 => Self::Days90,
        }
    }
}

/// Half-open unix timestamp range `[from, to)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeWindow {
    pub from: i64,
    pub to: i64,
}

impl TimeWindow {
    /// Window ending at `now` rounded up to the minute so cache keys stay stable.
    pub const fn of(range: Range, now: i64) -> Self {
        let to = ((now + 1 + 59) / 60) * 60;
        Self {
            from: to - range.secs(),
            to,
        }
    }

    /// Immediately preceding window of equal duration for delta comparisons.
    #[must_use]
    pub const fn previous(self) -> Self {
        let span = self.to - self.from;
        Self {
            from: self.from - span,
            to: self.from,
        }
    }

    pub const fn span(self) -> i64 {
        let d = self.to - self.from;
        if d > 0 { d } else { 1 }
    }
}

/// Operational availability status of a device.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Availability {
    InUse,
    Starting,
    Free,
    Unavailable,
    Offline,
    Disabled,
}

impl Availability {
    pub const fn label(self) -> &'static str {
        match self {
            Self::InUse => "In use",
            Self::Starting => "Starting",
            Self::Free => "Free",
            Self::Unavailable => "Unavailable",
            Self::Offline => "Offline",
            Self::Disabled => "Disabled",
        }
    }

    pub const fn tone(self) -> Tone {
        match self {
            Self::InUse => Tone::Accent,
            Self::Free => Tone::Success,
            Self::Starting | Self::Unavailable => Tone::Warning,
            Self::Offline => Tone::Danger,
            Self::Disabled => Tone::Neutral,
        }
    }

    pub const fn needs_attention(self) -> bool {
        matches!(self, Self::Unavailable | Self::Offline | Self::Disabled)
    }
}

/// Derive high-level availability matching the farm's operational precedence.
pub fn availability(d: &DeviceView) -> Availability {
    if d.disabled {
        return Availability::Disabled;
    }
    if !d.online {
        return Availability::Offline;
    }
    if d.leased_by.is_some() {
        return Availability::InUse;
    }
    match d.info.state {
        // Stopped virtual devices boot automatically on lease.
        DeviceState::Ready | DeviceState::Stopped => Availability::Free,
        DeviceState::Unavailable => {
            if d.info
                .detail
                .as_deref()
                .is_some_and(|s| s.to_ascii_lowercase().contains("starting"))
            {
                Availability::Starting
            } else {
                Availability::Unavailable
            }
        }
    }
}

/// Disambiguated display labels: devices sharing a name get `model · <last 4 chars of serial>`.
pub fn device_labels(devices: &[DeviceView]) -> HashMap<String, String> {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for d in devices {
        *counts.entry(d.info.name.as_str()).or_insert(0) += 1;
    }
    devices
        .iter()
        .map(|d| {
            let label = if counts.get(d.info.name.as_str()).copied().unwrap_or(0) > 1 {
                let tail: String = d
                    .info
                    .serial
                    .chars()
                    .rev()
                    .take(4)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect();
                format!("{} · {tail}", d.info.model)
            } else {
                d.info.name.clone()
            };
            (d.info.id.clone(), label)
        })
        .collect()
}

/// `"Android 16"`, `"iOS 27.2.1"`.
pub fn os_label(platform: Platform, os_version: &str) -> String {
    let prefix = match platform {
        Platform::Android => "Android",
        Platform::Ios => "iOS",
    };
    if os_version.is_empty() {
        prefix.to_string()
    } else {
        format!("{prefix} {os_version}")
    }
}

pub const fn platform_label(platform: Platform) -> &'static str {
    match platform {
        Platform::Android => "Android",
        Platform::Ios => "iOS",
    }
}

pub const fn platform_glyph(platform: Platform) -> &'static str {
    match platform {
        Platform::Android => "●",
        Platform::Ios => "◆",
    }
}

pub const fn driver_label(driver: Option<DriverKind>) -> &'static str {
    match driver {
        Some(DriverKind::AndroidUsb | DriverKind::IosPhysical) => "usb",
        Some(DriverKind::AndroidEmulator) => "emu",
        Some(DriverKind::IosSimulator) => "sim",
        Some(DriverKind::Vphone) => "vphone",
        None => "-",
    }
}

/// Compact capability summary string (e.g. `"adb ad stream shot"`).
pub fn capabilities_summary(caps: DeviceCapabilities) -> String {
    let mut parts = Vec::new();
    if caps.adb {
        parts.push("adb");
    }
    if caps.agent_device {
        parts.push("agent-device");
    }
    if caps.stream {
        parts.push("avcc");
    }
    if caps.mjpeg {
        parts.push("mjpeg");
    }
    if caps.screenshot {
        parts.push("shot");
    }
    if parts.is_empty() {
        "-".to_string()
    } else {
        parts.join(" · ")
    }
}

/// Classify an audit action into a semantic tone.
pub fn audit_action_tone(action: &str) -> Tone {
    if action.ends_with(".denied") || action.ends_with(".refused") {
        Tone::Danger
    } else if action == "lease.revoke"
        || action.contains("fail")
        || action == "agent.disconnect"
        || action == "agent.drain"
    {
        Tone::Warning
    } else if action == "lease.create" || action == "agent.connect" || action == "agent.undrain" {
        Tone::Success
    } else {
        Tone::Neutral
    }
}

/// Lease end-state label and tone.
pub fn lease_status_badge(ended_at: Option<i64>, end_reason: Option<&str>) -> (&'static str, Tone) {
    if ended_at.is_none() {
        return ("Active", Tone::Accent);
    }
    match end_reason.unwrap_or("") {
        "released" => ("Released", Tone::Neutral),
        "revoked" => ("Revoked", Tone::Warning),
        "expired" => ("Expired", Tone::Neutral),
        "prepare-failed" => ("Failed", Tone::Danger),
        _ => ("Ended", Tone::Neutral),
    }
}

/// Friendly label for a `DeviceInfo.props` key.
pub fn prop_label(key: &str) -> String {
    match key {
        "abi" => "ABI".into(),
        "sdk" => "SDK level".into(),
        "battery" => "Battery".into(),
        "build" => "Build".into(),
        "screen" => "Screen".into(),
        "udid" => "UDID".into(),
        "product" => "Model".into(),
        "running" => "Running".into(),
        other => {
            let mut chars = other.chars();
            match chars.next() {
                Some(first) => format!("{}{}", first.to_ascii_uppercase(), chars.as_str()),
                None => String::new(),
            }
        }
    }
}

/// Friendly formatting for a `DeviceInfo.props` value.
pub fn prop_value(key: &str, value: &str) -> String {
    match value {
        "true" => "Yes".into(),
        "false" => "No".into(),
        _ if key == "battery" && !value.ends_with('%') => format!("{value}%"),
        _ => value.to_string(),
    }
}

/// `"token:ci"` -> `"ci"`, `"node:runner-1"` -> `"runner-1"`; people keep their login.
pub fn principal_label(principal: &str) -> &str {
    principal
        .strip_prefix("token:")
        .or_else(|| principal.strip_prefix("node:"))
        .unwrap_or(principal)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrincipalKind {
    Person,
    Ci,
    System,
}

pub fn principal_kind(principal: &str) -> PrincipalKind {
    if principal == "system" || principal == "local" {
        PrincipalKind::System
    } else if principal.starts_with("token:") || principal.starts_with("node:") {
        PrincipalKind::Ci
    } else {
        PrincipalKind::Person
    }
}

/// Duration in seconds of a lease at `now` (0 if `prepare-failed` when `exclude_failed` is true).
pub fn lease_duration(lease: &LeaseView, now: i64, exclude_failed: bool) -> i64 {
    if exclude_failed && lease.end_reason.as_deref() == Some("prepare-failed") {
        return 0;
    }
    (lease.ended_at.unwrap_or(now) - lease.created_at).max(0)
}

/// Clipped duration of a lease inside `[window.from, window.to)` at `now`.
pub fn lease_within_window(lease: &LeaseView, window: TimeWindow, now: i64) -> i64 {
    if lease.end_reason.as_deref() == Some("prepare-failed") {
        return 0;
    }
    let start = lease.created_at.max(window.from);
    let end = lease.ended_at.unwrap_or(now).min(window.to);
    (end - start).max(0)
}

/// Count how many leases started in each of `buckets` equal slices of `[window.from, window.to)`.
pub fn starts_per_bucket(leases: &[LeaseView], window: TimeWindow, buckets: usize) -> Vec<u64> {
    if buckets == 0 {
        return Vec::new();
    }
    let mut out = vec![0_u64; buckets];
    let span = window.span();
    for l in leases {
        if l.created_at < window.from || l.created_at >= window.to {
            continue;
        }
        let offset = l.created_at - window.from;
        let idx = usize::try_from((offset.saturating_mul(buckets as i64)) / span).unwrap_or(buckets);
        if let Some(slot) = out.get_mut(idx) {
            *slot = slot.saturating_add(1);
        }
    }
    out
}

/// Device-seconds leased in each of `buckets` equal slices of `[window.from, window.to)`.
/// Leases with `end_reason == "prepare-failed"` add 0.
pub fn busy_per_bucket(leases: &[LeaseView], window: TimeWindow, buckets: usize, now: i64) -> Vec<u64> {
    if buckets == 0 {
        return Vec::new();
    }
    let mut out = vec![0_u64; buckets];
    let span = window.span();
    let bucket_count = buckets as i64;
    for lease in leases {
        if lease.end_reason.as_deref() == Some("prepare-failed") {
            continue;
        }
        let start = lease.created_at.max(window.from);
        let end = lease.ended_at.unwrap_or(now).min(window.to);
        if end <= start {
            continue;
        }
        let first = usize::try_from(((start - window.from).saturating_mul(bucket_count)) / span).unwrap_or(0);
        for (idx, slot) in out.iter_mut().enumerate().skip(first) {
            let slice_start = window.from + (idx as i64 * span) / bucket_count;
            let slice_end = window.from + ((idx as i64 + 1) * span) / bucket_count;
            if slice_start >= end {
                break;
            }
            let overlap = (end.min(slice_end) - start.max(slice_start)).max(0);
            *slot = slot.saturating_add(u64::try_from(overlap).unwrap_or(0));
        }
    }
    out
}

/// Total device-seconds per usage bucket (Android + iOS combined) for sparklines.
pub fn usage_busy(usage: &Usage) -> Vec<u64> {
    usage
        .series
        .iter()
        .map(|p| u64::try_from((p.android + p.ios).max(0)).unwrap_or(0))
        .collect()
}

/// Utilization fraction per bucket (0.0..=1.0), per platform.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct UtilizationRow {
    pub t: i64,
    pub android: Option<f64>,
    pub ios: Option<f64>,
}

/// Share of each platform's devices leased per bucket, clamping the current partial bucket to elapsed time.
#[expect(clippy::cast_precision_loss, reason = "unix durations to chart float coordinates")]
pub fn utilization_rows(usage: &Usage, android_devices: usize, ios_devices: usize, now: i64) -> Vec<UtilizationRow> {
    let share = |secs: i64, count: usize, span: i64| -> Option<f64> {
        if count == 0 {
            return None;
        }
        let denom = (count as f64) * (span.max(1) as f64);
        Some((secs.max(0) as f64 / denom).clamp(0.0, 1.0))
    };
    usage
        .series
        .iter()
        .map(|p| {
            let max_span = usage.bucket.max(1);
            let span = (now - p.t).clamp(1, max_span);
            UtilizationRow {
                t: p.t,
                android: share(p.android, android_devices, span),
                ios: share(p.ios, ios_devices, span),
            }
        })
        .collect()
}

/// Choose a clean Y-axis ceiling in `{0.05, 0.10, 0.25, 0.50, 1.0}` so quiet periods remain readable.
pub fn utilization_ceiling(rows: &[UtilizationRow]) -> f64 {
    let mut peak = 0.0_f64;
    for r in rows {
        if let Some(a) = r.android {
            peak = peak.max(a);
        }
        if let Some(i) = r.ios {
            peak = peak.max(i);
        }
    }
    for step in [0.05, 0.10, 0.25, 0.50, 1.0] {
        if peak <= step {
            return step;
        }
    }
    1.0
}

/// Histogram bar for lease count per hour (24h) or per local calendar day (7d+).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseBar {
    pub t: i64,
    pub label: String,
    pub android: u64,
    pub ios: u64,
}

/// Bucket leases by hour (for `24h`) or local calendar day (for `7d`/`30d`/`90d`).
pub fn leases_per_bar(leases: &[LeaseView], range: Range, now: i64) -> Vec<LeaseBar> {
    let (starts, width) = bar_starts(range, now);
    starts
        .into_iter()
        .map(|s| {
            let mut android = 0_u64;
            let mut ios = 0_u64;
            for l in leases {
                if l.created_at >= s && l.created_at < s + width {
                    match l.platform {
                        Platform::Android => android += 1,
                        Platform::Ios => ios += 1,
                    }
                }
            }
            let label = if range == Range::Day24h {
                fmt_hour(s)
            } else {
                fmt_day_short(s)
            };
            LeaseBar {
                t: s,
                label,
                android,
                ios,
            }
        })
        .collect()
}

fn bar_starts(range: Range, now: i64) -> (Vec<i64>, i64) {
    if range == Range::Day24h {
        let h = (now / 3600) * 3600;
        let starts = (0..24).map(|i| h - (23 - i) * 3600).collect();
        return (starts, 3600);
    }
    let days: i64 = match range {
        Range::Day24h => 1,
        Range::Days7 => 7,
        Range::Days30 => 30,
        Range::Days90 => 90,
    };
    let tz = display_tz();
    let today_start = Timestamp::from_second(now)
        .ok()
        .and_then(|ts| ts.to_zoned_datetime(tz).start_of_day().ok())
        .map_or((now / 86_400) * 86_400, |z| z.timestamp().as_second());
    let starts = (0..days).map(|i| today_start - (days - 1 - i) * 86_400).collect();
    (starts, 86_400)
}

/// Fixed 6-bucket lease duration histogram matching the analytics dashboard.
pub const DURATION_BUCKETS: [(&str, i64); 6] = [
    ("<1m", 60),
    ("1-5m", 300),
    ("5-15m", 900),
    ("15-60m", 3600),
    ("1-4h", 4 * 3600),
    (">4h", i64::MAX),
];

pub fn duration_histogram(leases: &[LeaseView], now: i64) -> Vec<(&'static str, u64)> {
    let mut counts = [0_u64; 6];
    for l in leases {
        if l.end_reason.as_deref() == Some("prepare-failed") {
            continue;
        }
        let d = (l.ended_at.unwrap_or(now) - l.created_at).max(0);
        for (idx, (_, max)) in DURATION_BUCKETS.iter().enumerate() {
            if d < *max {
                if let Some(slot) = counts.get_mut(idx) {
                    *slot += 1;
                }
                break;
            }
        }
    }
    DURATION_BUCKETS
        .iter()
        .zip(counts)
        .map(|((label, _), count)| (*label, count))
        .collect()
}

pub fn median_duration(leases: &[LeaseView], now: i64) -> Option<i64> {
    let mut ds: Vec<i64> = leases
        .iter()
        .filter(|l| l.end_reason.as_deref() != Some("prepare-failed"))
        .map(|l| (l.ended_at.unwrap_or(now) - l.created_at).max(0))
        .collect();
    if ds.is_empty() {
        return None;
    }
    ds.sort_unstable();
    let mid = ds.len() / 2;
    if ds.len().is_multiple_of(2) {
        let a = ds.get(mid.saturating_sub(1)).copied().unwrap_or(0);
        let b = ds.get(mid).copied().unwrap_or(0);
        Some(i64::midpoint(a, b))
    } else {
        ds.get(mid).copied()
    }
}

/// Fractional change `(current - before) / before`; `None` when baseline is missing or zero.
#[expect(clippy::cast_precision_loss, reason = "metric delta ratio display")]
pub fn pct_change(current: i64, before: Option<i64>) -> Option<f64> {
    let prev = before?;
    if prev == 0 {
        return None;
    }
    Some((current - prev) as f64 / prev as f64)
}

/// Last active timestamp per device from leases (an active lease counts as `now`).
pub fn last_used_map(leases: &[LeaseView], now: i64) -> HashMap<String, i64> {
    let mut out: HashMap<String, i64> = HashMap::new();
    for l in leases {
        let t = l.ended_at.unwrap_or(now);
        out.entry(l.device_id.clone())
            .and_modify(|cur| *cur = (*cur).max(t))
            .or_insert(t);
    }
    out
}

/// Aggregate device time per principal from a slice of leases (sorted busiest first).
pub fn top_holders_for_leases(leases: &[LeaseView], window: TimeWindow, now: i64) -> Vec<(String, i64)> {
    let mut totals: BTreeMap<&str, i64> = BTreeMap::new();
    for l in leases {
        let secs = lease_within_window(l, window, now);
        *totals.entry(l.principal.as_str()).or_insert(0) += secs;
    }
    let mut ranked: Vec<(String, i64)> = totals.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked
}

// ---------- formatting ----------

pub fn plural(n: usize, singular: &str, plural_word: &str) -> String {
    if n == 1 {
        format!("{n} {singular}")
    } else {
        format!("{n} {plural_word}")
    }
}

/// `"45s"`, `"12m"`, `"3h 05m"`, `"2d 4h"`.
pub fn fmt_duration(secs: i64) -> String {
    let s = secs.max(0);
    if s < 60 {
        return format!("{s}s");
    }
    let m = s / 60;
    if m < 60 {
        return format!("{m}m");
    }
    let h = m / 60;
    if h < 48 {
        return format!("{h}h {:02}m", m % 60);
    }
    format!("{}d {}h", h / 24, h % 24)
}

/// `"0 min"`, `"<1 min"`, `"18 min"`, `"2.5 h"`, `"12 h"`, `"1.2K h"`.
#[expect(clippy::cast_precision_loss, reason = "display hours formatting")]
pub fn fmt_hours(secs: i64) -> String {
    if secs <= 0 {
        return "0 min".into();
    }
    if secs < 60 {
        return "<1 min".into();
    }
    if secs < 3600 {
        return format!("{} min", (secs + 30) / 60);
    }
    let h = secs as f64 / 3600.0;
    if h < 10.0 {
        return format!("{h:.1} h");
    }
    if h < 1000.0 {
        return format!("{} h", h.round() as i64);
    }
    format!("{:.1}K h", h / 1000.0)
}

/// `"in 12m"`, `"3h ago"`, `"now"`.
pub fn fmt_relative(ts: i64, now: i64) -> String {
    let diff = ts - now;
    let abs = diff.abs();
    if abs < 5 {
        return "now".into();
    }
    let body = if abs < 60 {
        format!("{abs}s")
    } else if abs < 3600 {
        format!("{}m", (abs + 30) / 60)
    } else if abs < 86_400 {
        format!("{}h", (abs + 1800) / 3600)
    } else {
        format!("{}d", (abs + 43_200) / 86_400)
    };
    if diff >= 0 {
        format!("in {body}")
    } else {
        format!("{body} ago")
    }
}

/// `"42.5%"`, `"0%"`.
pub fn fmt_percent(ratio: f64) -> String {
    if !ratio.is_finite() {
        return "0%".into();
    }
    let pct = ratio * 100.0;
    if (pct - pct.round()).abs() < 0.05 {
        format!("{:.0}%", pct.round())
    } else {
        format!("{pct:.1}%")
    }
}

/// Like [`fmt_percent`], preserving two decimals for small non-zero shares (`"0.08%"`, `"<0.01%"`).
pub fn fmt_share(ratio: f64) -> String {
    if !ratio.is_finite() || ratio <= 0.0 {
        return "0%".into();
    }
    if ratio < 0.0001 {
        return "<0.01%".into();
    }
    if ratio < 0.01 {
        return format!("{:.2}%", ratio * 100.0);
    }
    fmt_percent(ratio)
}

/// `"+18%"` or `"-6%"`.
pub fn fmt_trend(delta: f64) -> String {
    let pct = (delta * 100.0).round() as i64;
    if pct > 0 { format!("+{pct}%") } else { format!("{pct}%") }
}

/// Local short date-time: `"Dec 08 14:22"` (or `"2025-12-08 14:22"` if different year from `now`).
pub fn fmt_date_time(ts: i64, now: i64) -> String {
    let tz = display_tz();
    let Ok(t) = Timestamp::from_second(ts) else {
        return ts.to_string();
    };
    let z = t.to_zoned_datetime(tz.clone());
    let same_year = Timestamp::from_second(now).is_ok_and(|n| n.to_zoned_datetime(tz).year() == z.year());
    if same_year {
        z.strftime("%b %d %H:%M").to_string()
    } else {
        z.strftime("%Y-%m-%d %H:%M").to_string()
    }
}

pub fn fmt_time(ts: i64) -> String {
    Timestamp::from_second(ts).map_or_else(
        |_| ts.to_string(),
        |t| t.to_zoned_datetime(display_tz()).strftime("%H:%M").to_string(),
    )
}

pub fn fmt_hour(ts: i64) -> String {
    Timestamp::from_second(ts).map_or_else(
        |_| ts.to_string(),
        |t| t.to_zoned_datetime(display_tz()).strftime("%H").to_string(),
    )
}

pub fn fmt_day_short(ts: i64) -> String {
    Timestamp::from_second(ts).map_or_else(
        |_| ts.to_string(),
        |t| t.to_zoned_datetime(display_tz()).strftime("%b %d").to_string(),
    )
}

/// Summarize JSON audit details cleanly (e.g. `lease.create` request objects).
pub fn fmt_detail(detail: Option<&str>) -> String {
    let Some(raw) = detail else {
        return String::new();
    };
    if !raw.starts_with('{') {
        return raw.to_string();
    }
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(raw) else {
        return raw.to_string();
    };
    let mut parts = Vec::new();
    if let Some(m) = map.get("minutes").and_then(serde_json::Value::as_i64) {
        parts.push(format!("{m}m"));
    }
    if let Some(req) = map.get("request").and_then(serde_json::Value::as_object) {
        if let Some(p) = req
            .get("purpose")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
        {
            parts.push(p.to_string());
        }
        if req
            .get("agent_device")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
        {
            parts.push("agent-device".into());
        }
    }
    if map
        .get("sticky_hit")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        parts.push("sticky".into());
    }
    if !parts.is_empty() {
        return parts.join(" · ");
    }
    let flat: Vec<String> = map
        .iter()
        .filter(|(_, v)| !v.is_null() && !v.is_object() && !v.is_array())
        .map(|(k, v)| match v {
            serde_json::Value::String(s) => format!("{k}={s}"),
            other => format!("{k}={other}"),
        })
        .collect();
    if flat.is_empty() {
        raw.to_string()
    } else {
        flat.join(" · ")
    }
}

/// Truncate a string to at most `max_chars` characters, adding `…` when clipped.
pub fn truncate_str(s: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_string();
    }
    if max_chars == 1 {
        return "…".into();
    }
    let mut out: String = s.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

/// Build `export ...` shell lines for an active lease (optionally masking auth tokens).
pub fn format_lease_exports(lease: &LeaseView, mask_tokens: bool) -> String {
    let mut lines = vec![format!("export FARM_LEASE={}", lease.id)];
    if let Some(access) = &lease.access {
        if let Some(adb) = &access.adb {
            lines.push(format!("export ANDROID_SERIAL={adb}"));
        }
        if let Some(url) = &access.agent_device_url {
            lines.push(format!("export AGENT_DEVICE_DAEMON_BASE_URL={url}"));
        }
        if let Some(tok) = &access.agent_device_token {
            let shown = if mask_tokens { mask_secret(tok) } else { tok.clone() };
            lines.push(format!("export AGENT_DEVICE_DAEMON_AUTH_TOKEN={shown}"));
        }
        if let Some(sel) = &access.device_selector {
            match lease.platform {
                Platform::Ios => lines.push(format!("export E2E_IOS_DEVICE='{sel}'")),
                Platform::Android => lines.push(format!("export E2E_ANDROID_DEVICE={sel}")),
            }
        }
    }
    lines.join("\n")
}

/// Mask a secret token keeping at most the first 4 and last 4 characters.
pub fn mask_secret(secret: &str) -> String {
    let chars: Vec<char> = secret.chars().collect();
    if chars.len() <= 8 {
        return "••••••••".into();
    }
    let head: String = chars.iter().take(4).collect();
    let tail: String = chars.iter().skip(chars.len() - 4).collect();
    format!("{head}••••{tail}")
}

/// Export leases to RFC 4180 CSV with the standard 10-column analytics schema.
pub fn format_leases_csv<S: std::hash::BuildHasher>(
    leases: &[LeaseView],
    labels: &HashMap<String, String, S>,
    now: i64,
) -> String {
    let mut out = String::from("started,ended,device,platform,holder,purpose,status,seconds,same_device,lease_id\n");
    for l in leases {
        let started = crate::util::fmt_rfc3339(l.created_at);
        let ended = l.ended_at.map_or_else(String::new, crate::util::fmt_rfc3339);
        let label = labels.get(&l.device_id).map_or(l.device_name.as_str(), String::as_str);
        let status = if l.ended_at.is_none() {
            "active"
        } else {
            l.end_reason.as_deref().unwrap_or("released")
        };
        let secs = lease_duration(l, now, false);
        let sticky = if l.sticky_hit { "yes" } else { "no" };
        let _ = writeln!(
            out,
            "{},{},{},{},{},{},{},{secs},{sticky},{}",
            csv_cell(&started),
            csv_cell(&ended),
            csv_cell(label),
            csv_cell(l.platform.as_str()),
            csv_cell(&l.principal),
            csv_cell(l.purpose.as_deref().unwrap_or("")),
            csv_cell(status),
            csv_cell(&l.id),
        );
    }
    out
}

fn csv_cell(raw: &str) -> String {
    // Neutralize spreadsheet formula injection when untrusted strings begin with formula triggers.
    let safe = if raw.starts_with(['=', '+', '-', '@', '\t', '\r']) {
        format!("'{raw}")
    } else {
        raw.to_string()
    };
    if safe.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", safe.replace('"', "\"\""))
    } else {
        safe
    }
}

/// Simple case-insensitive fuzzy/substring scorer for the Command Palette.
/// Returns `Some(score)` (higher is better) when `query` matches `haystack`.
pub fn fuzzy_score(query: &str, haystack: &str) -> Option<u32> {
    let q = query.trim().to_ascii_lowercase();
    if q.is_empty() {
        return Some(1);
    }
    let h = haystack.to_ascii_lowercase();
    if h == q {
        return Some(1000);
    }
    if h.starts_with(&q) {
        return Some(800);
    }
    if let Some(pos) = h.find(&q) {
        return Some(600_u32.saturating_sub(u32::try_from(pos).unwrap_or(400).min(400)));
    }
    // Ordered subsequence fallback.
    let mut score = 100_u32;
    let mut hi = h.chars();
    let mut consecutive = 0_u32;
    for qc in q.chars() {
        let mut matched = false;
        for hc in hi.by_ref() {
            if hc == qc {
                matched = true;
                consecutive += 1;
                score = score.saturating_add(10 + consecutive * 5);
                break;
            }
            consecutive = 0;
        }
        if !matched {
            return None;
        }
    }
    Some(score)
}

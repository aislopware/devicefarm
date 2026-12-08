//! Usage analytics: who used which device, for how long, and how busy the farm was over time.
//!
//! Computed from the lease table on request. The farm has tens of devices and a few thousand
//! leases a month, so a scan of the window is cheap and keeps one source of truth.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::proto::Platform;
pub use crate::proto::{DeviceUsage, Point, PrincipalUsage, Totals, Usage};

/// A lease as analytics sees it.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Span {
    pub device_id: String,
    pub principal: String,
    pub principal_kind: String,
    pub created_at: i64,
    pub ended_at: Option<i64>,
    pub sticky_hit: i64,
    pub end_reason: Option<String>,
}

/// `a / b` rounded up, for `a >= 0`, `b > 0`.
fn ceil_div(a: i64, b: i64) -> i64 {
    (a + b - 1) / b
}

/// At most this many points per series; wider windows get wider buckets.
pub const MAX_POINTS: i64 = 500;

/// The bucket to use for a window: the asked one, widened to keep `MAX_POINTS`, at least a minute.
pub fn bucket_for(from: i64, to: i64, asked: Option<i64>) -> i64 {
    let span = (to - from).max(1);
    let auto = match span {
        s if s <= 6 * 3600 => 300,
        s if s <= 2 * 86400 => 3600,
        s if s <= 31 * 86400 => 6 * 3600,
        _ => 86400,
    };
    asked.unwrap_or(auto).max(60).max(ceil_div(span, MAX_POINTS))
}

fn failed(s: &Span) -> bool {
    s.end_reason.as_deref() == Some("prepare-failed")
}

#[derive(Default)]
struct DevAcc<'a> {
    seconds: i64,
    leases: u32,
    principals: HashSet<&'a str>,
}

struct WhoAcc<'a> {
    kind: &'a str,
    seconds: i64,
    leases: u32,
    devices: HashSet<&'a str>,
    sticky_hits: u32,
    last_at: i64,
}

fn count<T>(s: &HashSet<T>) -> u32 {
    u32::try_from(s.len()).unwrap_or(u32::MAX)
}

/// Usage of the window `[from, to)`. Active leases count up to `now`.
pub fn usage<H: std::hash::BuildHasher>(
    spans: &[Span],
    platforms: &HashMap<String, Platform, H>,
    from: i64,
    to: i64,
    bucket: i64,
    now: i64,
) -> Usage {
    let bucket = bucket.max(1);
    let first = from.div_euclid(bucket) * bucket;
    let points = usize::try_from(ceil_div((to - first).max(0), bucket)).unwrap_or(0);
    let mut series: Vec<Point> = (0..points)
        .map(|i| Point {
            t: first + i as i64 * bucket,
            android: 0,
            ios: 0,
        })
        .collect();

    let mut totals = Totals::default();
    let mut devs: BTreeMap<&str, DevAcc<'_>> = BTreeMap::new();
    let mut holders: BTreeMap<&str, WhoAcc<'_>> = BTreeMap::new();

    for span in spans {
        let started_here = (from..to).contains(&span.created_at);
        if failed(span) {
            totals.failed += u32::from(started_here);
            continue;
        }
        let (start, end) = (span.created_at.max(from), span.ended_at.unwrap_or(now).min(to));
        let secs = (end - start).max(0);
        if secs == 0 && !started_here {
            continue;
        }
        totals.seconds += secs;
        let dev = devs.entry(&span.device_id).or_default();
        dev.seconds += secs;
        dev.principals.insert(&span.principal);
        let who = holders.entry(&span.principal).or_insert_with(|| WhoAcc {
            kind: &span.principal_kind,
            seconds: 0,
            leases: 0,
            devices: HashSet::new(),
            sticky_hits: 0,
            last_at: 0,
        });
        who.seconds += secs;
        who.devices.insert(&span.device_id);
        who.last_at = who.last_at.max(span.ended_at.unwrap_or(now).min(now));
        if started_here {
            totals.leases += 1;
            dev.leases += 1;
            who.leases += 1;
            if span.sticky_hit != 0 {
                totals.sticky_hits += 1;
                who.sticky_hits += 1;
            }
        }

        // Spread the span over the buckets it touches.
        let ios = platforms.get(&span.device_id) == Some(&Platform::Ios);
        let mut t = start;
        while t < end {
            let i = usize::try_from((t - first) / bucket).unwrap_or(usize::MAX);
            let Some(pt) = series.get_mut(i) else { break };
            let upto = (pt.t + bucket).min(end);
            if ios {
                pt.ios += upto - t;
            } else {
                pt.android += upto - t;
            }
            t = upto;
        }
    }
    totals.principals = u32::try_from(holders.len()).unwrap_or(u32::MAX);

    let mut devices: Vec<DeviceUsage> = devs
        .into_iter()
        .map(|(id, d)| DeviceUsage {
            device_id: id.to_string(),
            seconds: d.seconds,
            leases: d.leases,
            principals: count(&d.principals),
        })
        .collect();
    devices.sort_by(|a, b| b.seconds.cmp(&a.seconds).then_with(|| a.device_id.cmp(&b.device_id)));
    let mut principals: Vec<PrincipalUsage> = holders
        .into_iter()
        .map(|(name, w)| PrincipalUsage {
            principal: name.to_string(),
            kind: w.kind.to_string(),
            seconds: w.seconds,
            leases: w.leases,
            devices: count(&w.devices),
            sticky_hits: w.sticky_hits,
            last_at: w.last_at,
        })
        .collect();
    principals.sort_by(|a, b| b.seconds.cmp(&a.seconds).then_with(|| a.principal.cmp(&b.principal)));

    Usage {
        from,
        to,
        bucket,
        totals,
        devices,
        principals,
        series,
    }
}

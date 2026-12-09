//! Picking a device for a lease request: filters, sticky preference, fairness, queueing.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use super::identity::Principal;
use super::{DevEntry, Hub, LeaseRow, Waiter};
use crate::proto::{
    DeviceCapabilities, DeviceKind, DeviceState, HubEvent, LeaseOptions, LeaseRequest, Platform, QueueEntry, QueueView,
};
use crate::util::short_id;

/// 24-hour tombstone window for ended custom lease IDs.
pub const TOMBSTONE_SECS: i64 = 24 * 3600;

const INSERT_IN_FLIGHT: u8 = 0;
const INSERT_COMMITTED: u8 = 1;
const INSERT_CANCELLED: u8 = 2;

struct InsertLeaseGuard {
    hub: Arc<Hub>,
    lease_id: String,
    state: Arc<AtomicU8>,
    armed: bool,
}

impl Drop for InsertLeaseGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let prev = self.state.swap(INSERT_CANCELLED, Ordering::SeqCst);
        if prev == INSERT_COMMITTED
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let hub = self.hub.clone();
            let lease_id = self.lease_id.clone();
            handle.spawn(async move {
                let _ = sqlx::query(
                    "UPDATE leases SET ended_at = ?, end_reason = 'abandoned' WHERE id = ? AND ended_at IS NULL",
                )
                .bind(hub.now())
                .bind(&lease_id)
                .execute(&hub.db)
                .await;
            });
        }
    }
}

struct WaiterGuard {
    hub: Arc<Hub>,
    ticket: u64,
    rx: Option<tokio::sync::oneshot::Receiver<String>>,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        let Some(mut rx) = self.rx.take() else {
            return;
        };
        let hub = self.hub.clone();
        let ticket = self.ticket;
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let unread = {
                    let _g = hub.alloc_lock.lock().await;
                    let (removed, qlen) = {
                        let mut waiters = hub.waiters.lock().await;
                        let before = waiters.len();
                        waiters.retain(|w| w.ticket != ticket);
                        (before != waiters.len(), waiters.len())
                    };
                    if removed {
                        hub.emit(HubEvent::QueueChanged { waiting: qlen });
                    }
                    rx.try_recv().ok()
                };
                if let Some(lease_id) = unread
                    && let Some(lease) = hub.lease(&lease_id).await
                {
                    let _ = hub.end_lease(&lease, "abandoned", None, false).await;
                }
            });
        }
    }
}

/// One row of the `affinity` table: who used which device, when last, how often.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Affinity {
    pub principal: String,
    pub device_id: String,
    pub last_used: i64,
    pub uses: i64,
}

/// Pick a device from `free` for `me`.
///
/// Sticky: the free device `me` used most recently wins (`true` in the result). Otherwise prefer
/// devices nobody else used lately (someone's "home" device stays free for them), then the least
/// used one, then the id, so wear and setup spread out and the choice is deterministic.
pub fn choose(mut free: Vec<String>, history: &[Affinity], me: &str, sticky: bool) -> Option<(String, bool)> {
    let mut mine: HashMap<&str, i64> = HashMap::new();
    let mut others: HashMap<&str, i64> = HashMap::new();
    let mut uses: HashMap<&str, i64> = HashMap::new();
    for a in history {
        *uses.entry(&a.device_id).or_default() += a.uses;
        if a.principal == me {
            let e = mine.entry(&a.device_id).or_default();
            *e = (*e).max(a.last_used);
        } else {
            let e = others.entry(&a.device_id).or_default();
            *e = (*e).max(a.last_used);
        }
    }
    if sticky
        && let Some(best) = free
            .iter()
            .filter_map(|d| mine.get(d.as_str()).map(|t| (*t, d)))
            .max_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(a.1)))
            .map(|(_, d)| d.clone())
    {
        return Some((best, true));
    }
    free.sort_by(|a, b| {
        let k = |d: &String| {
            (
                others.get(d.as_str()).copied().unwrap_or(0), // 0 = nobody's home device
                uses.get(d.as_str()).copied().unwrap_or(0),
            )
        };
        k(a).cmp(&k(b)).then_with(|| a.cmp(b))
    });
    free.into_iter().next().map(|d| (d, false))
}

pub enum AllocError {
    Invalid(String),
    Limit(String),
    NoneFree(String),
    Conflict { message: String, code: &'static str },
    Internal(String),
}

fn parse_version_tuple(s: &str) -> Option<(u32, u32, u32, usize)> {
    // Extract first dotted numeric run like "18.5.1" from strings such as "iOS 18.5" or "15".
    let start = s.find(|c: char| c.is_ascii_digit())?;
    let tail = &s[start..];
    let end = tail
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(tail.len());
    let run = tail[..end].trim_end_matches('.');
    let mut parts = run.split('.').filter(|p| !p.is_empty());
    let major: u32 = parts.next()?.parse().ok()?;
    let minor_opt: Option<u32> = parts.next().and_then(|p| p.parse().ok());
    let patch_opt: Option<u32> = parts.next().and_then(|p| p.parse().ok());
    let depth = 1 + usize::from(minor_opt.is_some()) + usize::from(patch_opt.is_some());
    Some((major, minor_opt.unwrap_or(0), patch_opt.unwrap_or(0), depth))
}

fn os_major(v: &str) -> u32 {
    parse_version_tuple(v).map_or(0, |(maj, _, _, _)| maj)
}

/// Match an actual OS version string against a selector expression.
///
/// Supported forms (comma-separated clauses are combined with logical AND):
/// - Prefix/exact: `"18"`, `"18.5"`, `"18.5.1"`
/// - Comparators: `">=17"`, `"<=19"`, `">17.2"`, `"<19"`, `"=18.5"`, `"==18.5"`
/// - Ranges: `"17..19"` (`>=17, <19`), `"17..=19"` (`>=17, <=19`)
pub fn os_matches(actual: &str, expr: &str) -> bool {
    let Some((amaj, amin, apat, _)) = parse_version_tuple(actual) else {
        return false;
    };
    let av = (amaj, amin, apat);
    for raw_clause in expr.split(',') {
        let clause = raw_clause.trim();
        if clause.is_empty() {
            continue;
        }
        let matched = if let Some((lo_s, hi_s)) = clause.split_once("..=") {
            match (parse_version_tuple(lo_s), parse_version_tuple(hi_s)) {
                (Some((l1, l2, l3, _)), Some((h1, h2, h3, hdepth))) => {
                    let hi = match hdepth {
                        1 => (h1, u32::MAX, u32::MAX),
                        2 => (h1, h2, u32::MAX),
                        _ => (h1, h2, h3),
                    };
                    av >= (l1, l2, l3) && av <= hi
                }
                _ => false,
            }
        } else if let Some((lo_s, hi_s)) = clause.split_once("..") {
            match (parse_version_tuple(lo_s), parse_version_tuple(hi_s)) {
                (Some((l1, l2, l3, _)), Some((h1, h2, h3, _))) => av >= (l1, l2, l3) && av < (h1, h2, h3),
                _ => false,
            }
        } else if let Some(rest) = clause.strip_prefix(">=") {
            parse_version_tuple(rest).is_some_and(|(m, n, p, _)| av >= (m, n, p))
        } else if let Some(rest) = clause.strip_prefix("<=") {
            parse_version_tuple(rest).is_some_and(|(m, n, p, depth)| {
                let hi = match depth {
                    1 => (m, u32::MAX, u32::MAX),
                    2 => (m, n, u32::MAX),
                    _ => (m, n, p),
                };
                av <= hi
            })
        } else if let Some(rest) = clause.strip_prefix('>') {
            parse_version_tuple(rest).is_some_and(|(m, n, p, _)| av > (m, n, p))
        } else if let Some(rest) = clause.strip_prefix('<') {
            parse_version_tuple(rest).is_some_and(|(m, n, p, _)| av < (m, n, p))
        } else {
            let clean = clause
                .strip_prefix("==")
                .or_else(|| clause.strip_prefix('='))
                .unwrap_or(clause);
            parse_version_tuple(clean).is_some_and(|(m, n, p, depth)| match depth {
                1 => amaj == m,
                2 => amaj == m && amin == n,
                _ => av == (m, n, p),
            })
        };
        if !matched {
            return false;
        }
    }
    true
}

/// Validate a caller-supplied custom lease id.
pub fn validate_lease_id(id: &str) -> Result<(), String> {
    if id.is_empty() || id.len() > 128 {
        return Err("lease_id must be 1..=128 characters".into());
    }
    if !id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err("lease_id may contain only ASCII letters, digits, '-', '_' and '.'".into());
    }
    Ok(())
}

/// Explain why `d` does not currently satisfy `req` (or `None` if `d` is eligible and free).
fn refusal_reason(
    d: &DevEntry,
    agent_caps: Option<DeviceCapabilities>,
    drained_agents: &HashSet<String>,
    busy: &HashMap<String, String>,
    req: &LeaseRequest,
) -> Option<String> {
    if !d.online {
        return Some("offline".into());
    }
    if d.disabled {
        return Some("disabled".into());
    }
    match d.info.state {
        DeviceState::Ready => {}
        DeviceState::Stopped if d.info.kind == DeviceKind::Virtual => {}
        DeviceState::Stopped => return Some("stopped".into()),
        DeviceState::Unavailable => {
            return Some(d.info.detail.clone().unwrap_or_else(|| "unavailable".into()));
        }
    }
    if let Some(p) = req.platform.as_deref()
        && !p.eq_ignore_ascii_case(d.info.platform.as_str())
    {
        return Some(format!("platform {}", d.info.platform));
    }
    if let Some(k) = req.kind.as_deref()
        && DeviceKind::parse(k) != Some(d.info.kind)
    {
        return Some(format!("kind {}", d.info.kind));
    }
    if let Some(class) = req.class.as_deref()
        && !d.info.class.as_deref().is_some_and(|c| c.eq_ignore_ascii_case(class))
    {
        return Some(format!("class {}", d.info.class.as_deref().unwrap_or("unspecified")));
    }
    if let Some(dev) = req.device.as_deref()
        && dev != d.info.id
        && dev != d.info.serial
        && dev != d.info.name
    {
        return Some("different device".into());
    }
    if !req.exclude_devices.is_empty()
        && req
            .exclude_devices
            .iter()
            .any(|ex| ex == &d.info.id || ex == &d.info.serial || ex == &d.info.name)
    {
        return Some("excluded by request".into());
    }
    if let Some(m) = req.model.as_deref() {
        let m_low = m.to_lowercase();
        if !d.info.model.to_lowercase().contains(&m_low) && !d.info.name.to_lowercase().contains(&m_low) {
            return Some(format!("model {}", d.info.model));
        }
    }
    if let Some(min) = req.min_os
        && os_major(&d.info.os_version) < min
    {
        return Some(format!("os {} < {min}", d.info.os_version));
    }
    if let Some(os_expr) = req.os.as_deref()
        && !os_matches(&d.info.os_version, os_expr)
    {
        return Some(format!("os {} != {os_expr}", d.info.os_version));
    }
    if let Some(tag) = req.image_tag.as_deref() {
        let has_prop = d
            .info
            .props
            .get("image_tag")
            .is_some_and(|v| v.eq_ignore_ascii_case(tag));
        let has_tag = d.info.tags.iter().any(|t| t.eq_ignore_ascii_case(tag));
        if !has_prop && !has_tag {
            return Some(format!("missing image_tag {tag}"));
        }
    }
    if req.agent_device && req.device.is_none() {
        let caps = Hub::effective_capabilities(d, agent_caps);
        if !caps.agent_device {
            return Some("missing capability agent-device".into());
        }
    }
    if !req.requires.is_empty() {
        let caps = Hub::effective_capabilities(d, agent_caps);
        for need in &req.requires {
            let cap_ok = caps.has_capability(need);
            let tag_ok = d.info.tags.iter().any(|t| t.eq_ignore_ascii_case(need));
            let drv_ok = d.info.driver.is_some_and(|dr| dr.as_str().eq_ignore_ascii_case(need));
            if !cap_ok && !tag_ok && !drv_ok {
                return Some(format!("missing requirement {need}"));
            }
        }
    }
    if drained_agents.contains(&d.agent) {
        return Some(format!("agent '{}' is drained", d.agent));
    }
    if let Some(holder) = busy.get(&d.info.id) {
        return Some(format!("leased by {holder}"));
    }
    None
}

impl Hub {
    pub fn clamp_minutes(&self, p: &Principal, m: Option<u32>) -> u32 {
        let limits = self.limits_for(p);
        m.unwrap_or(limits.default_minutes).clamp(1, limits.max_minutes.max(1))
    }

    async fn active_device_holders(&self) -> HashMap<String, String> {
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT device_id, principal FROM leases WHERE ended_at IS NULL")
                .fetch_all(&self.db)
                .await
                .unwrap_or_default();
        rows.into_iter().collect()
    }

    async fn agent_cap_map(&self) -> HashMap<String, DeviceCapabilities> {
        self.agents
            .lock()
            .await
            .iter()
            .map(|(id, a)| (id.clone(), a.capabilities))
            .collect()
    }

    async fn drained_agent_set(&self) -> HashSet<String> {
        let mut set: HashSet<String> = self.drained_agents.lock().await.keys().cloned().collect();
        for (id, a) in self.agents.lock().await.iter() {
            if a.drained {
                set.insert(id.clone());
            }
        }
        set
    }

    /// Devices that match `req` and are free now.
    async fn free_matching(&self, req: &LeaseRequest) -> Vec<String> {
        let busy = self.active_device_holders().await;
        let agent_caps = self.agent_cap_map().await;
        let drained = self.drained_agent_set().await;
        self.devices
            .read()
            .await
            .iter()
            .filter(|(_, d)| refusal_reason(d, agent_caps.get(&d.agent).copied(), &drained, &busy, req).is_none())
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Choose among free devices. Sticky: the device this principal used most recently wins.
    async fn pick(&self, p: &Principal, req: &LeaseRequest) -> Option<(String, bool)> {
        let free = self.free_matching(req).await;
        if free.is_empty() {
            return None;
        }
        let horizon = self.now() - i64::from(self.cfg.sticky_days) * 86400;
        let rows: Vec<Affinity> =
            sqlx::query_as("SELECT principal, device_id, last_used, uses FROM affinity WHERE last_used >= ?")
                .bind(horizon)
                .fetch_all(&self.db)
                .await
                .unwrap_or_default();
        choose(free, &rows, &p.name, req.sticky.unwrap_or(true))
    }

    async fn check_custom_lease_id(&self, id: &str) -> Result<(), AllocError> {
        let existing: Option<(Option<i64>,)> = sqlx::query_as("SELECT ended_at FROM leases WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.db)
            .await
            .map_err(|e| AllocError::Internal(e.to_string()))?;
        if let Some((ended_at,)) = existing {
            match ended_at {
                None => {
                    return Err(AllocError::Conflict {
                        message: format!("lease id {id} is already active"),
                        code: "LEASE_ID_IN_USE",
                    });
                }
                Some(ea) => {
                    let msg = if self.now() - ea < TOMBSTONE_SECS {
                        format!("lease id {id} has already ended (24h tombstone)")
                    } else {
                        format!("lease id {id} has already ended")
                    };
                    return Err(AllocError::Conflict {
                        message: msg,
                        code: "LEASE_ENDED",
                    });
                }
            }
        }
        Ok(())
    }

    async fn insert_lease(
        self: &Arc<Self>,
        p: &Principal,
        req: &LeaseRequest,
        device: &str,
        sticky_hit: bool,
    ) -> Result<LeaseRow, AllocError> {
        let id = match &req.lease_id {
            Some(custom) => {
                self.check_custom_lease_id(custom).await?;
                custom.clone()
            }
            None => short_id(),
        };
        let t = self.now();
        let minutes = self.clamp_minutes(p, req.minutes);
        let opts = LeaseOptions {
            agent_device: req.agent_device,
            mode: req.mode,
            except: req.except.clone(),
            baseline: req.baseline.clone(),
            image_tag: req.image_tag.clone(),
            ephemeral: req.ephemeral,
            run_id: req.run_id.clone(),
            label: req.label.clone(),
            requester: req.requester.clone(),
        };
        let row = LeaseRow {
            id,
            device_id: device.to_string(),
            principal: p.name.clone(),
            principal_kind: p.kind.as_str().into(),
            node_id: p.node_id.clone(),
            node_name: p.node_name.clone(),
            bound_ip: Some(p.ip.to_string()),
            purpose: req.purpose.clone(),
            options: serde_json::to_string(&opts).unwrap_or_else(|_| "{}".into()),
            agent_device_token: None,
            sticky_hit: i64::from(sticky_hit),
            created_at: t,
            expires_at: t + i64::from(minutes) * 60,
            ended_at: None,
            end_reason: None,
        };
        // Linearizable cancel-safe INSERT: if the caller drops mid-SQLite-write, either this
        // spawned task or `InsertLeaseGuard::drop` sees the commit and immediately ends the lease.
        let state = Arc::new(AtomicU8::new(INSERT_IN_FLIGHT));
        let mut guard = InsertLeaseGuard {
            hub: self.clone(),
            lease_id: row.id.clone(),
            state: state.clone(),
            armed: true,
        };
        let hub_bg = self.clone();
        let row_bg = row.clone();
        let res = tokio::spawn(async move {
            let r = sqlx::query(
                "INSERT INTO leases (id, device_id, principal, principal_kind, node_id, node_name, bound_ip, purpose, options,
                                     sticky_hit, created_at, expires_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            )
            .bind(&row_bg.id)
            .bind(&row_bg.device_id)
            .bind(&row_bg.principal)
            .bind(&row_bg.principal_kind)
            .bind(&row_bg.node_id)
            .bind(&row_bg.node_name)
            .bind(&row_bg.bound_ip)
            .bind(&row_bg.purpose)
            .bind(&row_bg.options)
            .bind(row_bg.sticky_hit)
            .bind(row_bg.created_at)
            .bind(row_bg.expires_at)
            .execute(&hub_bg.db)
            .await;
            if r.is_ok() && state.swap(INSERT_COMMITTED, Ordering::SeqCst) == INSERT_CANCELLED {
                let _ = sqlx::query(
                    "UPDATE leases SET ended_at = ?, end_reason = 'abandoned' WHERE id = ? AND ended_at IS NULL",
                )
                .bind(hub_bg.now())
                .bind(&row_bg.id)
                .execute(&hub_bg.db)
                .await;
            }
            r
        })
        .await
        .map_err(|e| AllocError::Internal(e.to_string()))?;
        guard.armed = false;
        res.map_err(|e| AllocError::Internal(e.to_string()))?;
        Ok(row)
    }

    /// Take a free device now, or wait in the queue up to `req.wait` seconds.
    pub async fn allocate(self: &Arc<Self>, p: &Principal, req: LeaseRequest) -> Result<LeaseRow, AllocError> {
        if let Some(pl) = &req.platform
            && Platform::parse(pl).is_none()
        {
            return Err(AllocError::Invalid(format!("unknown platform {pl}")));
        }
        if let Some(k) = &req.kind
            && DeviceKind::parse(k).is_none()
        {
            return Err(AllocError::Invalid(format!("unknown kind {k}")));
        }
        if let Some(custom_id) = &req.lease_id {
            validate_lease_id(custom_id).map_err(AllocError::Invalid)?;
        }

        let (rx, ticket, wait) = {
            let _g = self.alloc_lock.lock().await;
            if let Some(custom_id) = &req.lease_id {
                self.check_custom_lease_id(custom_id).await?;
            }
            let active: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM leases WHERE principal = ? AND ended_at IS NULL")
                    .bind(&p.name)
                    .fetch_one(&self.db)
                    .await
                    .unwrap_or(0);
            let limit = self.limits_for(p).max_leases;
            if active as usize >= limit {
                return Err(AllocError::Limit(format!(
                    "{} already holds {active} lease(s) (limit {limit})",
                    p.name
                )));
            }
            if let Some((dev, hit)) = self.pick(p, &req).await {
                return self.insert_lease(p, &req, &dev, hit).await;
            }
            let wait = req.wait.unwrap_or(0).min(3600);
            if wait == 0 {
                return Err(AllocError::NoneFree("no matching device is free".into()));
            }
            let (tx, rx) = tokio::sync::oneshot::channel();
            let ticket = self.next_ticket.fetch_add(1, Ordering::Relaxed);
            let qlen = {
                let mut waiters = self.waiters.lock().await;
                waiters.push(Waiter {
                    ticket,
                    id: format!("q-{ticket}"),
                    queued_at: self.now(),
                    wait_seconds: wait,
                    principal: p.clone(),
                    req: req.clone(),
                    tx,
                });
                waiters.len()
            };
            self.emit(HubEvent::QueueChanged { waiting: qlen });
            (rx, ticket, wait)
        };

        let mut guard = WaiterGuard {
            hub: self.clone(),
            ticket,
            rx: Some(rx),
        };

        let waited = if let Some(rx_ref) = guard.rx.as_mut() {
            tokio::time::timeout(Duration::from_secs(u64::from(wait)), rx_ref)
                .await
                .ok()
                .and_then(Result::ok)
        } else {
            None
        };
        if let Some(lease_id) = waited {
            guard.rx = None;
            self.lease(&lease_id)
                .await
                .ok_or_else(|| AllocError::Internal("lease vanished".into()))
        } else {
            let unread = {
                let _g = self.alloc_lock.lock().await;
                let (removed, qlen) = {
                    let mut waiters = self.waiters.lock().await;
                    let before = waiters.len();
                    waiters.retain(|w| w.ticket != ticket);
                    (before != waiters.len(), waiters.len())
                };
                if removed {
                    self.emit(HubEvent::QueueChanged { waiting: qlen });
                }
                guard.rx.take().and_then(|mut rx| rx.try_recv().ok())
            };
            if let Some(lease_id) = unread
                && let Some(lease) = self.lease(&lease_id).await
            {
                let _ = self.end_lease(&lease, "abandoned", None, false).await;
            }
            Err(AllocError::NoneFree(format!(
                "no matching device became free within {wait}s"
            )))
        }
    }

    /// Hand freed devices to queued requests, first come first served.
    pub async fn dispatch_waiters(self: &Arc<Self>) {
        let _g = self.alloc_lock.lock().await;
        let mut waiters = self.waiters.lock().await;
        let before = waiters.len();
        let mut keep = Vec::new();
        for w in waiters.drain(..) {
            if w.tx.is_closed() {
                continue;
            }
            match self.pick(&w.principal, &w.req).await {
                Some((dev, hit)) => match self.insert_lease(&w.principal, &w.req, &dev, hit).await {
                    Ok(l) => {
                        if let Err(id) = w.tx.send(l.id.clone()) {
                            // The waiter gave up a moment ago: undo.
                            let _ =
                                sqlx::query("UPDATE leases SET ended_at = ?, end_reason = 'abandoned' WHERE id = ?")
                                    .bind(self.now())
                                    .bind(id)
                                    .execute(&self.db)
                                    .await;
                        }
                    }
                    Err(_) => keep.push(w),
                },
                None => keep.push(w),
            }
        }
        *waiters = keep;
        let after = waiters.len();
        drop(waiters);
        if before != after {
            self.emit(HubEvent::QueueChanged { waiting: after });
        }
    }

    /// Cancel queued requests belonging to `run_id` (scoped to `p` unless admin).
    pub async fn cancel_waiters_for_run(&self, p: &Principal, run_id: &str) -> usize {
        let (cancelled, qlen) = {
            let mut waiters = self.waiters.lock().await;
            let before = waiters.len();
            waiters.retain(|w| {
                let matches_run = w.req.run_id.as_deref() == Some(run_id);
                let allowed = p.admin || w.principal.name == p.name;
                !(matches_run && allowed)
            });
            (before - waiters.len(), waiters.len())
        };
        if cancelled > 0 {
            self.emit(HubEvent::QueueChanged { waiting: qlen });
        }
        cancelled
    }

    /// Snapshot of currently waiting lease requests with per-device refusal explanations.
    pub async fn queue_view(&self) -> QueueView {
        let busy = self.active_device_holders().await;
        let agent_caps = self.agent_cap_map().await;
        let drained = self.drained_agent_set().await;
        let snapshot: Vec<(String, String, i64, u32, LeaseRequest)> = self
            .waiters
            .lock()
            .await
            .iter()
            .filter(|w| !w.tx.is_closed())
            .map(|w| {
                (
                    w.id.clone(),
                    w.principal.name.clone(),
                    w.queued_at,
                    w.wait_seconds,
                    w.req.clone(),
                )
            })
            .collect();
        let devs = self.devices.read().await;
        let mut waiting = Vec::with_capacity(snapshot.len());
        for (id, principal, queued_at, wait_seconds, req) in snapshot {
            let mut reasons = Vec::new();
            if devs.is_empty() {
                reasons.push("no devices registered".into());
            } else {
                let mut dev_list: Vec<&DevEntry> = devs.values().collect();
                dev_list.sort_by(|a, b| a.info.id.cmp(&b.info.id));
                for d in dev_list {
                    let ac = agent_caps.get(&d.agent).copied();
                    if let Some(why) = refusal_reason(d, ac, &drained, &busy, &req) {
                        reasons.push(format!("{}: {why}", d.info.id));
                    }
                }
            }
            waiting.push(QueueEntry {
                id,
                principal,
                queued_at,
                wait_seconds,
                platform: req.platform,
                device: req.device,
                model: req.model,
                run_id: req.run_id,
                purpose: req.purpose,
                reasons,
            });
        }
        QueueView { waiting }
    }

    pub async fn queue_len(&self) -> usize {
        self.waiters.lock().await.len()
    }
}

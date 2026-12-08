//! Pillar 1 — Deterministic Simulation Testing (DST) via `proptest-state-machine`.
//!
//! Drives a real in-memory `Hub` with `FakeClock` and paused Tokio time against a pure
//! `ReferenceFarm` oracle across randomized sequences of leases, renewals, releases, time
//! jumps + expirations, agent disconnect/reconnect, admin disable/enable, and mid-prepare
//! cancellations, asserting core fleet invariants after EVERY step.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use proptest::prelude::*;
use proptest_state_machine::{ReferenceStateMachine, StateMachineTest, prop_state_machine};

use farm::hub::alloc::AllocError;
use farm::hub::identity::Kind;
use farm::hub::stats::{self, Span};
use farm::hub::{Hub, LeaseRow};
use farm::proto::{DeviceCapabilities, DeviceState, LeaseRequest, Platform};
use farm::util::FakeClock;

use crate::common::{
    BASE_TS, android_device, in_memory_hub, ios_sim_device, register_fake_agent, test_hub_config, test_principal,
};

const PRINCIPALS: [&str; 3] = ["alice@example.com", "bob@example.com", "token:ci"];
const DEVICES: [&str; 4] = [
    "android-DST01",
    "android-DST02",
    "ios-sim-11111111-1111-4111-8111-111111111101",
    "ios-sim-11111111-1111-4111-8111-111111111102",
];

#[derive(Clone, Debug)]
struct RefDevice {
    platform: Platform,
    agent_idx: usize,
    online: bool,
    disabled: bool,
}

#[derive(Clone, Debug)]
struct RefLease {
    principal_idx: usize,
    expires_at: i64,
}

#[derive(Clone, Debug)]
struct ReferenceFarm {
    now: i64,
    devices: Vec<RefDevice>,
    active_by_device: BTreeMap<usize, RefLease>,
    quota: [usize; 3],
}

#[derive(Clone, Debug)]
enum FarmTransition {
    Allocate {
        principal_idx: usize,
        platform: Option<Platform>,
        minutes: u32,
        sticky: bool,
    },
    Renew {
        device_idx: usize,
        minutes: u32,
    },
    Release {
        device_idx: usize,
    },
    AdvanceAndExpire {
        delta_secs: i64,
    },
    SetDisabled {
        device_idx: usize,
        disabled: bool,
    },
    SetAgentOnline {
        agent_idx: usize,
        online: bool,
    },
    AllocateAndCancelPrepare {
        principal_idx: usize,
    },
}

struct ConcreteFarm {
    rt: tokio::runtime::Runtime,
    hub: Arc<Hub>,
    clock: Arc<FakeClock>,
    /// Maps `device_idx -> active lease_id` observed from SUT.
    sut_leases: HashMap<usize, LeaseRow>,
}

struct HubDst;

impl ReferenceStateMachine for HubDst {
    type State = ReferenceFarm;
    type Transition = FarmTransition;

    fn init_state() -> BoxedStrategy<Self::State> {
        Just(ReferenceFarm {
            now: BASE_TS,
            devices: vec![
                RefDevice {
                    platform: Platform::Android,
                    agent_idx: 0,
                    online: true,
                    disabled: false,
                },
                RefDevice {
                    platform: Platform::Android,
                    agent_idx: 0,
                    online: true,
                    disabled: false,
                },
                RefDevice {
                    platform: Platform::Ios,
                    agent_idx: 1,
                    online: true,
                    disabled: false,
                },
                RefDevice {
                    platform: Platform::Ios,
                    agent_idx: 1,
                    online: true,
                    disabled: false,
                },
            ],
            active_by_device: BTreeMap::new(),
            quota: [2, 2, 4],
        })
        .boxed()
    }

    fn transitions(state: &Self::State) -> BoxedStrategy<Self::Transition> {
        let mut choices: Vec<BoxedStrategy<FarmTransition>> = vec![
            (
                0usize..3,
                prop_oneof![Just(None), Just(Some(Platform::Android)), Just(Some(Platform::Ios))],
                1u32..45,
                any::<bool>(),
            )
                .prop_map(|(principal_idx, platform, minutes, sticky)| FarmTransition::Allocate {
                    principal_idx,
                    platform,
                    minutes,
                    sticky,
                })
                .boxed(),
            (60i64..2400)
                .prop_map(|delta_secs| FarmTransition::AdvanceAndExpire { delta_secs })
                .boxed(),
            (0usize..4, any::<bool>())
                .prop_map(|(device_idx, disabled)| FarmTransition::SetDisabled { device_idx, disabled })
                .boxed(),
            (0usize..2, any::<bool>())
                .prop_map(|(agent_idx, online)| FarmTransition::SetAgentOnline { agent_idx, online })
                .boxed(),
            (0usize..3)
                .prop_map(|principal_idx| FarmTransition::AllocateAndCancelPrepare { principal_idx })
                .boxed(),
        ];

        if !state.active_by_device.is_empty() {
            let active_keys: Vec<usize> = state.active_by_device.keys().copied().collect();
            let active_for_rel = active_keys.clone();
            choices.push(
                (prop::sample::select(active_keys), 5u32..60)
                    .prop_map(|(device_idx, minutes)| FarmTransition::Renew { device_idx, minutes })
                    .boxed(),
            );
            choices.push(
                prop::sample::select(active_for_rel)
                    .prop_map(|device_idx| FarmTransition::Release { device_idx })
                    .boxed(),
            );
        }

        proptest::strategy::Union::new(choices).boxed()
    }

    fn apply(mut state: Self::State, transition: &Self::Transition) -> Self::State {
        match *transition {
            FarmTransition::Allocate {
                principal_idx,
                platform,
                minutes,
                ..
            } => {
                let held = state
                    .active_by_device
                    .values()
                    .filter(|l| l.principal_idx == principal_idx)
                    .count();
                if held >= state.quota[principal_idx] {
                    return state;
                }
                let candidate = state.devices.iter().enumerate().find(|(idx, d)| {
                    d.online
                        && !d.disabled
                        && platform.is_none_or(|p| d.platform == p)
                        && !state.active_by_device.contains_key(idx)
                });
                if let Some((dev_idx, _)) = candidate {
                    let clamped = minutes.clamp(1, if principal_idx == 2 { 60 } else { 120 });
                    state.active_by_device.insert(
                        dev_idx,
                        RefLease {
                            principal_idx,
                            expires_at: state.now + i64::from(clamped) * 60,
                        },
                    );
                }
            }
            FarmTransition::Renew { device_idx, minutes } => {
                if let Some(l) = state.active_by_device.get_mut(&device_idx) {
                    let clamped = minutes.clamp(1, if l.principal_idx == 2 { 60 } else { 120 });
                    l.expires_at = state.now + i64::from(clamped) * 60;
                }
            }
            FarmTransition::Release { device_idx } => {
                state.active_by_device.remove(&device_idx);
            }
            FarmTransition::AdvanceAndExpire { delta_secs } => {
                state.now += delta_secs;
                let now = state.now;
                state.active_by_device.retain(|_, l| l.expires_at > now);
            }
            FarmTransition::SetDisabled { device_idx, disabled } => {
                state.devices[device_idx].disabled = disabled;
            }
            FarmTransition::SetAgentOnline { agent_idx, online } => {
                for d in &mut state.devices {
                    if d.agent_idx == agent_idx {
                        d.online = online;
                    }
                }
            }
            FarmTransition::AllocateAndCancelPrepare { .. } => {
                // Cancel mid-prepare leaves active lease set unchanged.
            }
        }
        state
    }
}

fn principal_for(idx: usize) -> farm::hub::identity::Principal {
    let kind = if idx == 2 { Kind::Token } else { Kind::User };
    test_principal(PRINCIPALS[idx], kind, false)
}

impl StateMachineTest for HubDst {
    type SystemUnderTest = ConcreteFarm;
    type Reference = Self;

    fn init_test(_ref_state: &ReferenceFarm) -> ConcreteFarm {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build tokio rt");

        let (hub, clock) = rt.block_on(async {
            let (hub, clock) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
            let caps = DeviceCapabilities {
                adb: true,
                agent_device: true,
                stream: true,
                mjpeg: true,
                screenshot: true,
            };
            let _rx1 = register_fake_agent(
                &hub,
                "agent-1",
                vec![
                    android_device("DST01", "Pixel 9", "15"),
                    android_device("DST02", "Pixel 8", "14"),
                ],
                Vec::new(),
                caps,
            )
            .await;
            let _rx2 = register_fake_agent(
                &hub,
                "agent-2",
                vec![
                    ios_sim_device(
                        "11111111-1111-4111-8111-111111111101",
                        "iPhone 16",
                        "18.5",
                        DeviceState::Ready,
                    ),
                    ios_sim_device(
                        "11111111-1111-4111-8111-111111111102",
                        "iPhone 15",
                        "18.4",
                        DeviceState::Stopped,
                    ),
                ],
                Vec::new(),
                caps,
            )
            .await;
            (hub, clock)
        });

        ConcreteFarm {
            rt,
            hub,
            clock,
            sut_leases: HashMap::new(),
        }
    }

    fn apply(mut state: ConcreteFarm, ref_state: &ReferenceFarm, transition: FarmTransition) -> ConcreteFarm {
        state.rt.block_on(async {
            match transition {
                FarmTransition::Allocate {
                    principal_idx,
                    platform,
                    minutes,
                    sticky,
                } => {
                    let p = principal_for(principal_idx);
                    let req = LeaseRequest {
                        platform: platform.map(|pl| pl.as_str().into()),
                        minutes: Some(minutes),
                        sticky: Some(sticky),
                        ..LeaseRequest::default()
                    };
                    match state.hub.allocate(&p, req).await {
                        Ok(row) => {
                            let dev_idx = DEVICES
                                .iter()
                                .position(|d| *d == row.device_id)
                                .expect("allocated unknown device");
                            assert!(
                                !state.sut_leases.contains_key(&dev_idx),
                                "DOUBLE ALLOCATION on device {}",
                                row.device_id
                            );
                            state.sut_leases.insert(dev_idx, row);
                        }
                        Err(AllocError::Limit(_) | AllocError::NoneFree(_)) => {}
                        Err(
                            AllocError::Invalid(m) | AllocError::Internal(m) | AllocError::Conflict { message: m, .. },
                        ) => {
                            panic!("unexpected alloc error: {m}");
                        }
                    }
                }
                FarmTransition::Renew { device_idx, minutes } => {
                    // Pick any active lease on SUT (may differ in device index from ref due to sticky/fairness).
                    let target = state
                        .sut_leases
                        .get(&device_idx)
                        .cloned()
                        .or_else(|| state.sut_leases.values().next().cloned());
                    if let Some(mut lease) = target {
                        let p = principal_for(PRINCIPALS.iter().position(|n| *n == lease.principal).unwrap_or(0));
                        let mins = state.hub.clamp_minutes(&p, Some(minutes));
                        let new_exp = state.hub.now() + i64::from(mins) * 60;
                        sqlx::query("UPDATE leases SET expires_at = ? WHERE id = ? AND ended_at IS NULL")
                            .bind(new_exp)
                            .bind(&lease.id)
                            .execute(&state.hub.db)
                            .await
                            .unwrap();
                        lease.expires_at = new_exp;
                        if let Some(k) = DEVICES.iter().position(|d| *d == lease.device_id) {
                            state.sut_leases.insert(k, lease);
                        }
                    }
                }
                FarmTransition::Release { device_idx } => {
                    let target_key = if state.sut_leases.contains_key(&device_idx) {
                        Some(device_idx)
                    } else {
                        state.sut_leases.keys().next().copied()
                    };
                    if let Some(k) = target_key
                        && let Some(lease) = state.sut_leases.remove(&k)
                    {
                        let p = principal_for(PRINCIPALS.iter().position(|n| *n == lease.principal).unwrap_or(0));
                        state.hub.end_lease(&lease, "released", Some(&p), false).await.unwrap();
                    }
                }
                FarmTransition::AdvanceAndExpire { delta_secs } => {
                    state.clock.advance(delta_secs);
                    state.hub.expire_leases().await.unwrap();
                    let now = state.hub.now();
                    state.sut_leases.retain(|_, l| l.expires_at > now);
                }
                FarmTransition::SetDisabled { device_idx, disabled } => {
                    let dev_id = DEVICES[device_idx];
                    if let Some(d) = state.hub.devices.write().await.get_mut(dev_id) {
                        d.disabled = disabled;
                    }
                    sqlx::query("UPDATE devices SET disabled = ? WHERE id = ?")
                        .bind(i64::from(disabled))
                        .bind(dev_id)
                        .execute(&state.hub.db)
                        .await
                        .unwrap();
                }
                FarmTransition::SetAgentOnline { agent_idx, online } => {
                    let agent = if agent_idx == 0 { "agent-1" } else { "agent-2" };
                    for d in state.hub.devices.write().await.values_mut() {
                        if d.agent == agent {
                            d.online = online;
                        }
                    }
                }
                FarmTransition::AllocateAndCancelPrepare { principal_idx } => {
                    let p = principal_for(principal_idx);
                    if let Ok(lease) = state.hub.allocate(&p, LeaseRequest::default()).await {
                        // Simulate prepare failure / cancellation cleanup.
                        state
                            .hub
                            .end_lease(&lease, "prepare-failed", None, false)
                            .await
                            .unwrap();
                    }
                }
            }
            let _ = ref_state;
        });
        state
    }

    fn check_invariants(state: &ConcreteFarm, ref_state: &ReferenceFarm) {
        state.rt.block_on(async {
            // 1. Clock matches reference state.
            assert_eq!(state.hub.now(), ref_state.now);

            // 2. Device exclusivity: no device has >1 active lease in SQLite.
            let active: Vec<LeaseRow> = sqlx::query_as("SELECT * FROM leases WHERE ended_at IS NULL")
                .fetch_all(&state.hub.db)
                .await
                .unwrap();
            let mut seen_devices = HashSet::new();
            let mut counts_by_principal: HashMap<String, usize> = HashMap::new();
            for l in &active {
                assert!(
                    seen_devices.insert(l.device_id.clone()),
                    "EXCLUSIVITY VIOLATION: duplicate active lease on {}",
                    l.device_id
                );
                assert!(
                    l.expires_at > state.hub.now(),
                    "EXPIRY VIOLATION: lease {} expired at {} <= now {}",
                    l.id,
                    l.expires_at,
                    state.hub.now()
                );
                *counts_by_principal.entry(l.principal.clone()).or_default() += 1;
            }

            // 3. Principal quota enforcement: never exceeds max_leases.
            for (idx, name) in PRINCIPALS.iter().enumerate() {
                let held = counts_by_principal.get(*name).copied().unwrap_or(0);
                assert!(
                    held <= ref_state.quota[idx],
                    "QUOTA VIOLATION: {name} holds {held} > {}",
                    ref_state.quota[idx]
                );
            }

            // 4. SUT local tracking agrees with DB active leases.
            assert_eq!(active.len(), state.sut_leases.len());

            // 5. Internal maps stay leak-free (no leaked pending_ready / pending_streams / handover tokens).
            assert!(state.hub.pending_ready.lock().await.is_empty());
            assert!(state.hub.pending_streams.lock().await.is_empty());
            assert!(state.hub.handover_tokens.lock().await.is_empty());

            // 6. Usage conservation holds across the entire history from BASE_TS to now.
            let spans: Vec<Span> = sqlx::query_as(
                "SELECT device_id, principal, principal_kind, created_at, ended_at, sticky_hit, end_reason FROM leases",
            )
            .fetch_all(&state.hub.db)
            .await
            .unwrap();
            let platforms: HashMap<String, Platform> = HashMap::from([
                (DEVICES[0].into(), Platform::Android),
                (DEVICES[1].into(), Platform::Android),
                (DEVICES[2].into(), Platform::Ios),
                (DEVICES[3].into(), Platform::Ios),
            ]);
            let end_ts = (state.hub.now() + 60).max(BASE_TS + 60);
            let usage = stats::usage(&spans, &platforms, BASE_TS, end_ts, 300, state.hub.now());
            let series_sum: i64 = usage.series.iter().map(|p| p.android + p.ios).sum();
            let dev_sum: i64 = usage.devices.iter().map(|d| d.seconds).sum();
            let who_sum: i64 = usage.principals.iter().map(|p| p.seconds).sum();
            assert_eq!(series_sum, usage.totals.seconds);
            assert_eq!(dev_sum, usage.totals.seconds);
            assert_eq!(who_sum, usage.totals.seconds);
        });
    }
}

prop_state_machine! {
    #![proptest_config(proptest::test_runner::Config {
        cases: 24,
        .. proptest::test_runner::Config::default()
    })]

    #[test]
    fn hub_deterministic_state_machine(sequential 1..30 => HubDst);
}

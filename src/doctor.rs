//! Host and local-daemon diagnostics (`farm doctor [--fix] [--purge-orphans]`).

use std::path::Path;
use std::time::Duration;

use serde::Serialize;

use crate::agent::runner::{CommandRunner, CommandSpec};
use crate::api::FarmClient;
use crate::hub::streams::agent_device_supports_checked_rpc;
use crate::local::{self, LocalPaths};

/// Two GiB RSS threshold (in KiB) for flagging macOS `fseventsd` leaks caused by simulator churn.
pub const FSEVENTSD_WARN_KIB: u64 = 2 * 1024 * 1024;
/// Minimum recommended free disk space (10 GiB in KiB) for simulator/emulator images.
pub const MIN_DISK_FREE_KIB: u64 = 10 * 1024 * 1024;
/// Default isolated ADB server port used by the local Android emulator pool.
pub const DEFAULT_ISOLATED_ADB_PORT: u16 = 5038;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckStatus {
    Ok,
    Warn,
    Fail,
    Skip,
}

#[derive(Clone, Debug, Serialize)]
pub struct DoctorCheck {
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fix: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct DoctorReport {
    pub ok: bool,
    pub checks: Vec<DoctorCheck>,
    pub purged: Vec<String>,
}

/// Parse available KiB from POSIX `df -k <path>` output.
pub fn parse_df_avail_kib(stdout: &str) -> Option<u64> {
    let line = stdout.lines().nth(1)?;
    let cols: Vec<&str> = line.split_whitespace().collect();
    // Columns: Filesystem 1024-blocks Used Available Capacity ...
    cols.get(3)?.parse::<u64>().ok()
}

/// Parse maximum `fseventsd` RSS in KiB from `ps -axo rss=,comm=` output.
pub fn parse_fseventsd_rss_kib(stdout: &str) -> Option<u64> {
    stdout
        .lines()
        .filter_map(|line| {
            let mut parts = line.split_whitespace();
            let rss: u64 = parts.next()?.parse().ok()?;
            let comm = parts.next()?;
            let base = comm.rsplit('/').next().unwrap_or(comm);
            (base == "fseventsd").then_some(rss)
        })
        .max()
}

fn check_pid_drift(paths: &LocalPaths, fix: bool) -> DoctorCheck {
    let running = local::is_running(paths);
    let pid_exists = paths.pid_file.exists();
    if running {
        let pid = std::fs::read_to_string(&paths.pid_file)
            .ok()
            .map_or_else(|| "?".into(), |s| s.trim().to_string());
        let url = std::fs::read_to_string(&paths.url_file)
            .ok()
            .map_or_else(|| "unknown".into(), |s| s.trim().to_string());
        return DoctorCheck {
            name: "local-daemon".into(),
            status: CheckStatus::Ok,
            detail: format!("running (pid {pid}, {url})"),
            fix: None,
        };
    }
    if pid_exists {
        if fix {
            let _ = std::fs::remove_file(&paths.pid_file);
            let _ = std::fs::remove_file(&paths.url_file);
            return DoctorCheck {
                name: "local-daemon".into(),
                status: CheckStatus::Ok,
                detail: "removed stale daemon.pid / local.url".into(),
                fix: None,
            };
        }
        return DoctorCheck {
            name: "local-daemon".into(),
            status: CheckStatus::Warn,
            detail: format!(
                "stale pid file {} found but daemon is not running",
                paths.pid_file.display()
            ),
            fix: Some("run `farm doctor --fix` or `farm daemon start`".into()),
        };
    }
    DoctorCheck {
        name: "local-daemon".into(),
        status: CheckStatus::Ok,
        detail: "stopped (auto-starts on demand)".into(),
        fix: None,
    }
}

async fn check_adb(runner: &dyn CommandRunner) -> DoctorCheck {
    let spec = CommandSpec::new("adb").arg("version").timeout(Duration::from_secs(5));
    match runner.run(spec).await {
        Ok(out) if out.success() => {
            let first = out
                .stdout_str()
                .lines()
                .next()
                .unwrap_or("adb present")
                .trim()
                .to_string();
            let port_note = match std::net::TcpListener::bind(("127.0.0.1", DEFAULT_ISOLATED_ADB_PORT)) {
                Ok(_) => format!("isolated port {DEFAULT_ISOLATED_ADB_PORT} available"),
                Err(_) => format!("port {DEFAULT_ISOLATED_ADB_PORT} in use (likely active farm adb server)"),
            };
            DoctorCheck {
                name: "adb".into(),
                status: CheckStatus::Ok,
                detail: format!("{first}; {port_note}"),
                fix: None,
            }
        }
        Ok(out) => DoctorCheck {
            name: "adb".into(),
            status: CheckStatus::Warn,
            detail: format!("adb exited {}: {}", out.status, out.stderr_str().trim()),
            fix: Some("install Android platform-tools and ensure `adb` is on PATH".into()),
        },
        Err(_) => DoctorCheck {
            name: "adb".into(),
            status: CheckStatus::Warn,
            detail: "adb not found on PATH".into(),
            fix: Some("install Android platform-tools if using Android devices".into()),
        },
    }
}

async fn check_android_sdk(runner: &dyn CommandRunner) -> DoctorCheck {
    let sdk = std::env::var("ANDROID_HOME")
        .or_else(|_| std::env::var("ANDROID_SDK_ROOT"))
        .ok()
        .filter(|s| !s.trim().is_empty());
    let emu_bin = sdk
        .as_ref()
        .map(|s| Path::new(s).join("emulator").join("emulator"))
        .filter(|p| p.exists())
        .map_or_else(|| "emulator".to_string(), |p| p.display().to_string());
    let spec = CommandSpec::new(emu_bin)
        .arg("-version")
        .timeout(Duration::from_secs(5));
    match runner.run(spec).await {
        Ok(out) if out.success() => {
            let first = out
                .stdout_str()
                .lines()
                .next()
                .unwrap_or("emulator present")
                .trim()
                .to_string();
            DoctorCheck {
                name: "android-emulator".into(),
                status: CheckStatus::Ok,
                detail: match sdk {
                    Some(root) => format!("{first} (ANDROID_HOME={root})"),
                    None => first,
                },
                fix: None,
            }
        }
        _ => DoctorCheck {
            name: "android-emulator".into(),
            status: CheckStatus::Skip,
            detail: match sdk {
                Some(root) => format!("emulator binary not found under {root}"),
                None => "ANDROID_HOME not set and `emulator` not on PATH".into(),
            },
            fix: Some("install Android SDK Emulator and set ANDROID_HOME if using emulators".into()),
        },
    }
}

async fn check_simctl(runner: &dyn CommandRunner) -> DoctorCheck {
    if !cfg!(target_os = "macos") {
        return DoctorCheck {
            name: "ios-simctl".into(),
            status: CheckStatus::Skip,
            detail: "macOS only".into(),
            fix: None,
        };
    }
    let spec = CommandSpec::new("xcrun")
        .args(["simctl", "list", "runtimes", "-j"])
        .timeout(Duration::from_secs(10));
    match runner.run(spec).await {
        Ok(out) if out.success() => {
            let ios_count = serde_json::from_slice::<serde_json::Value>(&out.stdout)
                .ok()
                .and_then(|v| v.get("runtimes")?.as_array().cloned())
                .map_or(0, |arr| {
                    arr.iter()
                        .filter(|r| {
                            r.get("isAvailable")
                                .and_then(serde_json::Value::as_bool)
                                .unwrap_or(false)
                                && r.get("platform")
                                    .and_then(serde_json::Value::as_str)
                                    .is_some_and(|p| p.eq_ignore_ascii_case("iOS"))
                        })
                        .count()
                });
            if ios_count > 0 {
                DoctorCheck {
                    name: "ios-simctl".into(),
                    status: CheckStatus::Ok,
                    detail: format!("{ios_count} available iOS simulator runtime(s)"),
                    fix: None,
                }
            } else {
                DoctorCheck {
                    name: "ios-simctl".into(),
                    status: CheckStatus::Warn,
                    detail: "xcrun simctl works, but 0 iOS runtimes are installed".into(),
                    fix: Some("install an iOS runtime via `xcodebuild -downloadPlatform iOS`".into()),
                }
            }
        }
        Ok(out) => DoctorCheck {
            name: "ios-simctl".into(),
            status: CheckStatus::Warn,
            detail: format!("xcrun simctl failed ({}): {}", out.status, out.stderr_str().trim()),
            fix: Some("select Xcode with `sudo xcode-select -s /Applications/Xcode.app`".into()),
        },
        Err(_) => DoctorCheck {
            name: "ios-simctl".into(),
            status: CheckStatus::Warn,
            detail: "xcrun not available".into(),
            fix: Some("install Xcode Command Line Tools".into()),
        },
    }
}

async fn check_devicectl(runner: &dyn CommandRunner) -> DoctorCheck {
    if !cfg!(target_os = "macos") {
        return DoctorCheck {
            name: "ios-devicectl".into(),
            status: CheckStatus::Skip,
            detail: "macOS only".into(),
            fix: None,
        };
    }
    let spec = CommandSpec::new("xcrun")
        .args(["devicectl", "--version"])
        .timeout(Duration::from_secs(5));
    match runner.run(spec).await {
        Ok(out) if out.success() => DoctorCheck {
            name: "ios-devicectl".into(),
            status: CheckStatus::Ok,
            detail: out.stdout_str().trim().to_string(),
            fix: None,
        },
        _ => DoctorCheck {
            name: "ios-devicectl".into(),
            status: CheckStatus::Warn,
            detail: "xcrun devicectl unavailable (Xcode 15+ required for physical iPhones)".into(),
            fix: Some("install Xcode 15+ for CoreDevice support".into()),
        },
    }
}

async fn check_agent_device(runner: &dyn CommandRunner) -> DoctorCheck {
    let spec = CommandSpec::new("agent-device")
        .arg("--version")
        .timeout(Duration::from_secs(5));
    match runner.run(spec).await {
        Ok(out) if out.success() => DoctorCheck {
            name: "agent-device".into(),
            status: CheckStatus::Ok,
            detail: out.stdout_str().trim().to_string(),
            fix: None,
        },
        _ => DoctorCheck {
            name: "agent-device".into(),
            status: CheckStatus::Warn,
            detail: "agent-device CLI not found on PATH".into(),
            fix: Some("install `agent-device` if using `--agent-device` proxy leases".into()),
        },
    }
}

async fn check_simulator_app(runner: &dyn CommandRunner, fix: bool) -> DoctorCheck {
    if !cfg!(target_os = "macos") {
        return DoctorCheck {
            name: "simulator-app-clipboard".into(),
            status: CheckStatus::Skip,
            detail: "macOS only".into(),
            fix: None,
        };
    }
    let spec = CommandSpec::new("pgrep")
        .args(["-x", "Simulator"])
        .timeout(Duration::from_secs(3));
    match runner.run(spec).await {
        Ok(out) if out.success() => {
            if fix {
                let disable = CommandSpec::new("defaults")
                    .args([
                        "write",
                        "com.apple.iphonesimulator",
                        "PasteboardAutomaticSync",
                        "-bool",
                        "false",
                    ])
                    .timeout(Duration::from_secs(5));
                let _ = runner.run(disable).await;
                return DoctorCheck {
                    name: "simulator-app-clipboard".into(),
                    status: CheckStatus::Ok,
                    detail: "Simulator.app is running; disabled PasteboardAutomaticSync".into(),
                    fix: None,
                };
            }
            DoctorCheck {
                name: "simulator-app-clipboard".into(),
                status: CheckStatus::Warn,
                detail: "Simulator.app is running and may sync host clipboard into parallel simulators".into(),
                fix: Some("quit Simulator.app or run `farm doctor --fix` to disable PasteboardAutomaticSync".into()),
            }
        }
        _ => DoctorCheck {
            name: "simulator-app-clipboard".into(),
            status: CheckStatus::Ok,
            detail: "Simulator.app not running".into(),
            fix: None,
        },
    }
}

async fn check_fseventsd(runner: &dyn CommandRunner) -> DoctorCheck {
    if !cfg!(target_os = "macos") {
        return DoctorCheck {
            name: "fseventsd-rss".into(),
            status: CheckStatus::Skip,
            detail: "macOS only".into(),
            fix: None,
        };
    }
    let spec = CommandSpec::new("ps")
        .args(["-axo", "rss=,comm="])
        .timeout(Duration::from_secs(5));
    match runner.run(spec).await {
        Ok(out) if out.success() => match parse_fseventsd_rss_kib(&out.stdout_str()) {
            Some(rss) if rss >= FSEVENTSD_WARN_KIB => DoctorCheck {
                name: "fseventsd-rss".into(),
                status: CheckStatus::Warn,
                detail: format!("fseventsd RSS is {} MiB (>= 2048 MiB)", rss / 1024),
                fix: Some(
                    "macOS fseventsd may be leaking from simulator churn; restart it with `sudo killall fseventsd`"
                        .into(),
                ),
            },
            Some(rss) => DoctorCheck {
                name: "fseventsd-rss".into(),
                status: CheckStatus::Ok,
                detail: format!("fseventsd RSS is {} MiB", rss / 1024),
                fix: None,
            },
            None => DoctorCheck {
                name: "fseventsd-rss".into(),
                status: CheckStatus::Ok,
                detail: "fseventsd not observed in ps output".into(),
                fix: None,
            },
        },
        _ => DoctorCheck {
            name: "fseventsd-rss".into(),
            status: CheckStatus::Skip,
            detail: "could not inspect process memory".into(),
            fix: None,
        },
    }
}

#[allow(clippy::cast_precision_loss, reason = "human display GiB formatting")]
fn kib_to_gib(kib: u64) -> f64 {
    kib as f64 / (1024.0 * 1024.0)
}

async fn check_disk_space(runner: &dyn CommandRunner, paths: &LocalPaths) -> DoctorCheck {
    let target = if paths.root.exists() {
        paths.root.clone()
    } else {
        paths
            .root
            .parent()
            .map_or_else(|| std::path::PathBuf::from("/"), Path::to_path_buf)
    };
    let spec = CommandSpec::new("df")
        .arg("-k")
        .arg(target.display().to_string())
        .timeout(Duration::from_secs(5));
    match runner.run(spec).await {
        Ok(out) if out.success() => match parse_df_avail_kib(&out.stdout_str()) {
            Some(avail) if avail < MIN_DISK_FREE_KIB => DoctorCheck {
                name: "disk-space".into(),
                status: CheckStatus::Warn,
                detail: format!(
                    "only {:.1} GiB free under {} (< 10 GiB recommended)",
                    kib_to_gib(avail),
                    target.display()
                ),
                fix: Some("free disk space or run `farm doctor --purge-orphans` / `farm nuke`".into()),
            },
            Some(avail) => DoctorCheck {
                name: "disk-space".into(),
                status: CheckStatus::Ok,
                detail: format!("{:.1} GiB free under {}", kib_to_gib(avail), target.display()),
                fix: None,
            },
            None => DoctorCheck {
                name: "disk-space".into(),
                status: CheckStatus::Skip,
                detail: "could not parse df output".into(),
                fix: None,
            },
        },
        _ => DoctorCheck {
            name: "disk-space".into(),
            status: CheckStatus::Skip,
            detail: "df command unavailable".into(),
            fix: None,
        },
    }
}

async fn check_baselines(paths: &LocalPaths) -> DoctorCheck {
    match local::list_baselines(paths).await {
        Ok(list) => {
            let stale: Vec<String> = list.iter().filter(|b| b.stale).map(|b| b.name.clone()).collect();
            if stale.is_empty() {
                DoctorCheck {
                    name: "baselines".into(),
                    status: CheckStatus::Ok,
                    detail: format!("{} baseline(s), none stale", list.len()),
                    fix: None,
                }
            } else {
                DoctorCheck {
                    name: "baselines".into(),
                    status: CheckStatus::Warn,
                    detail: format!("{} stale baseline(s): {}", stale.len(), stale.join(", ")),
                    fix: Some(
                        "re-save stale baselines with `farm baseline save` or remove with `farm baseline rm`".into(),
                    ),
                }
            }
        }
        Err(e) => DoctorCheck {
            name: "baselines".into(),
            status: CheckStatus::Warn,
            detail: format!("could not read baselines: {e}"),
            fix: None,
        },
    }
}

fn check_orphans(paths: &LocalPaths, purge_orphans: bool) -> (DoctorCheck, Vec<String>) {
    let mut found = Vec::new();
    for dir in [&paths.seeds_dir, &paths.root.join("tmp")] {
        if let Ok(rd) = std::fs::read_dir(dir) {
            for entry in rd.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                let is_tmp_ext = Path::new(&name)
                    .extension()
                    .is_some_and(|e| e.eq_ignore_ascii_case("tmp"));
                if is_tmp_ext || name.starts_with("orphan-") || name.starts_with("tmp-") {
                    found.push(entry.path());
                }
            }
        }
    }
    if found.is_empty() {
        return (
            DoctorCheck {
                name: "orphans".into(),
                status: CheckStatus::Ok,
                detail: "no orphaned staging directories".into(),
                fix: None,
            },
            Vec::new(),
        );
    }
    if purge_orphans {
        let mut purged = Vec::new();
        for p in &found {
            let ok = if p.is_dir() {
                std::fs::remove_dir_all(p).is_ok()
            } else {
                std::fs::remove_file(p).is_ok()
            };
            if ok {
                purged.push(p.display().to_string());
            }
        }
        return (
            DoctorCheck {
                name: "orphans".into(),
                status: CheckStatus::Ok,
                detail: format!("purged {} orphaned path(s)", purged.len()),
                fix: None,
            },
            purged,
        );
    }
    (
        DoctorCheck {
            name: "orphans".into(),
            status: CheckStatus::Warn,
            detail: format!("{} orphaned staging path(s) found", found.len()),
            fix: Some("run `farm doctor --purge-orphans` to remove them".into()),
        },
        Vec::new(),
    )
}

/// Summarize connected hub agent health (drained hosts and `agent-device` version drift).
pub fn summarize_hub_agents(st: &crate::proto::StatusView) -> DoctorCheck {
    if st.agents.is_empty() {
        return DoctorCheck {
            name: "hub-agents".into(),
            status: CheckStatus::Warn,
            detail: format!("hub v{} has 0 connected device host agents", st.version),
            fix: Some("join a host with `farm agent join` or check the agent service".into()),
        };
    }
    let drained: Vec<String> = st
        .agents
        .iter()
        .filter(|a| a.drained)
        .map(|a| match a.drain_note.as_deref().filter(|s| !s.trim().is_empty()) {
            Some(note) => format!("{} ({note})", a.id),
            None => a.id.clone(),
        })
        .collect();
    let old_ad: Vec<String> = st
        .agents
        .iter()
        .filter_map(|a| {
            let ver = a.agent_device_version.as_deref()?;
            (!agent_device_supports_checked_rpc(Some(ver))).then(|| format!("{} ({ver})", a.id))
        })
        .collect();
    if drained.is_empty() && old_ad.is_empty() {
        return DoctorCheck {
            name: "hub-agents".into(),
            status: CheckStatus::Ok,
            detail: format!(
                "hub v{}: {} agent(s) active, queue={}",
                st.version,
                st.agents.len(),
                st.queue
            ),
            fix: None,
        };
    }
    let mut notes = Vec::new();
    let mut hints = Vec::new();
    if !drained.is_empty() {
        notes.push(format!("drained: {}", drained.join(", ")));
        hints.push("undrain ready hosts with `farm hub undrain <id>`");
    }
    if !old_ad.is_empty() {
        notes.push(format!(
            "agent-device < 0.21.46 (no native /rpc/checked): {}",
            old_ad.join(", ")
        ));
        hints.push("upgrade `agent-device` to >= 0.21.46 on those hosts");
    }
    DoctorCheck {
        name: "hub-agents".into(),
        status: CheckStatus::Warn,
        detail: format!(
            "hub v{} ({} agent(s)): {}",
            st.version,
            st.agents.len(),
            notes.join("; ")
        ),
        fix: Some(hints.join("; ")),
    }
}

async fn check_hub(client: &FarmClient) -> Vec<DoctorCheck> {
    let base = client.base_url();
    let probe = tokio::time::timeout(Duration::from_secs(5), async {
        let who = client.whoami().await;
        let status = client.status().await;
        (who, status)
    })
    .await;

    let Ok((who_res, status_res)) = probe else {
        return vec![DoctorCheck {
            name: "hub-connectivity".into(),
            status: CheckStatus::Warn,
            detail: format!("{base} timed out after 5s"),
            fix: Some("check network/Tailscale connectivity or switch with `farm use local`".into()),
        }];
    };

    let mut out = Vec::with_capacity(2);
    match who_res {
        Ok(w) => {
            out.push(DoctorCheck {
                name: "hub-connectivity".into(),
                status: CheckStatus::Ok,
                detail: format!(
                    "{base} reachable as {} ({}, admin={}, max_leases={})",
                    w.principal, w.kind, w.admin, w.limits.max_leases
                ),
                fix: None,
            });
        }
        Err(e) if e.is_unauthorized() || e.status == 403 => {
            out.push(DoctorCheck {
                name: "hub-connectivity".into(),
                status: CheckStatus::Fail,
                detail: format!("{base} rejected credentials ({}): {}", e.code, e.message),
                fix: Some("update credentials with `farm join` or pass `--token` / `FARM_TOKEN`".into()),
            });
        }
        Err(e) => {
            out.push(DoctorCheck {
                name: "hub-connectivity".into(),
                status: CheckStatus::Warn,
                detail: format!("{base} unreachable: {}", e.message),
                fix: Some("check network/Tailscale connectivity or switch with `farm use local`".into()),
            });
            return out;
        }
    }

    match status_res {
        Ok(st) => out.push(summarize_hub_agents(&st)),
        Err(e) => out.push(DoctorCheck {
            name: "hub-agents".into(),
            status: CheckStatus::Warn,
            detail: format!("could not inspect hub status: {}", e.message),
            fix: None,
        }),
    }
    out
}

/// Run all host & local-daemon diagnostic checks (deterministic without network hub probes).
pub async fn run_doctor(
    runner: &dyn CommandRunner,
    paths: &LocalPaths,
    fix: bool,
    purge_orphans: bool,
) -> anyhow::Result<DoctorReport> {
    run_doctor_with_hub(runner, paths, None, fix, purge_orphans).await
}

/// Run all host, local-daemon, and optional active hub connectivity/agent health checks.
#[allow(
    clippy::unnecessary_wraps,
    reason = "public doctor API returns Result for extensibility"
)]
pub async fn run_doctor_with_hub(
    runner: &dyn CommandRunner,
    paths: &LocalPaths,
    hub_client: Option<&FarmClient>,
    fix: bool,
    purge_orphans: bool,
) -> anyhow::Result<DoctorReport> {
    let mut checks = vec![
        check_pid_drift(paths, fix),
        check_adb(runner).await,
        check_android_sdk(runner).await,
        check_simctl(runner).await,
        check_devicectl(runner).await,
        check_agent_device(runner).await,
        check_simulator_app(runner, fix).await,
        check_fseventsd(runner).await,
        check_disk_space(runner, paths).await,
        check_baselines(paths).await,
    ];
    let (orphan_check, purged) = check_orphans(paths, purge_orphans);
    checks.push(orphan_check);
    if let Some(client) = hub_client {
        checks.extend(check_hub(client).await);
    }
    let ok = !checks.iter().any(|c| c.status == CheckStatus::Fail);
    Ok(DoctorReport { ok, checks, purged })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{AgentStatus, DeviceCapabilities, StatusView};

    #[test]
    fn summarize_hub_agents_flags_drained_and_old_agent_device_versions() {
        let empty = StatusView {
            version: "0.2.2".into(),
            agents: Vec::new(),
            queue: 0,
            victorialogs: None,
        };
        assert_eq!(summarize_hub_agents(&empty).status, CheckStatus::Warn);

        let healthy = StatusView {
            version: "0.2.2".into(),
            agents: vec![AgentStatus {
                id: "host-1".into(),
                hostname: "host-1".into(),
                version: Some("0.2.2".into()),
                agent_device_version: Some("0.21.47".into()),
                capabilities: DeviceCapabilities::default(),
                drained: false,
                drain_note: None,
            }],
            queue: 0,
            victorialogs: None,
        };
        assert_eq!(summarize_hub_agents(&healthy).status, CheckStatus::Ok);

        let drift = StatusView {
            version: "0.2.2".into(),
            agents: vec![
                AgentStatus {
                    id: "host-old".into(),
                    hostname: "host-old".into(),
                    version: Some("0.2.2".into()),
                    agent_device_version: Some("0.21.44".into()),
                    capabilities: DeviceCapabilities::default(),
                    drained: false,
                    drain_note: None,
                },
                AgentStatus {
                    id: "host-maint".into(),
                    hostname: "host-maint".into(),
                    version: Some("0.2.2".into()),
                    agent_device_version: Some("0.21.47".into()),
                    capabilities: DeviceCapabilities::default(),
                    drained: true,
                    drain_note: Some("OS upgrade".into()),
                },
            ],
            queue: 1,
            victorialogs: None,
        };
        let chk = summarize_hub_agents(&drift);
        assert_eq!(chk.status, CheckStatus::Warn);
        assert!(chk.detail.contains("host-maint (OS upgrade)"));
        assert!(chk.detail.contains("host-old (0.21.44)"));
    }
}

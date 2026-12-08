//! First-class iOS Simulator driver (`xcrun simctl`): isolated or default CoreSimulator device sets,
//! catalog discovery, slim launchd daemon overrides (`simslim` 16-category profile), APFS fast-copy
//! cloning, boot courtesies, sticky vs ephemeral lease lifecycles, and screenshots.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::Mutex;

use super::runner::{CommandRunner, CommandSpec, RealRunner};
use crate::proto::{
    CatalogTemplate, DeviceCapabilities, DeviceInfo, DeviceKind, DeviceState, DriverKind, LeaseMode, LeaseOptions,
    Platform,
};

/// Default macOS launchd override directory read by CoreSimulator (`simslim` / persistent overrides).
pub const DEFAULT_OVERRIDES_ROOT: &str = "/private/var/tmp";
const OVERRIDES_PREFIX: &str = "com.apple.CoreSimulator.SimDevice.";
const OVERRIDES_FILE: &str = "disabled.plist";

/// One logical group of simulator background daemons that slim mode disables.
///
/// Category names and launchd labels derive from the MIT-licensed `simslim` project
/// (`https://github.com/mobai-app/simslim`).
#[derive(Clone, Copy, Debug)]
pub struct SlimCategory {
    pub name: &'static str,
    pub description: &'static str,
    pub labels: &'static [&'static str],
}

/// Labels that slim mode must never disable by category because simulator boot/UI depends on them.
pub const NEVER_DISABLE_LABELS: &[&str] = &["com.apple.assistantd", "com.apple.gamed", "com.apple.sharingd"];

/// Full 16-category `simslim` launchd daemon table as pure Rust data.
pub const SLIM_CATEGORIES: &[SlimCategory] = &[
    SlimCategory {
        name: "widgets",
        description: "Home and lock screen posters, widgets, and Live Activities.",
        labels: &[
            "com.apple.PosterBoard",
            "com.apple.chronod",
            "com.apple.liveactivitiesd",
            "com.apple.navd",
        ],
    },
    SlimCategory {
        name: "siri",
        description: "Siri, Apple Intelligence, speech, and on-device ML model services.",
        labels: &[
            "com.apple.assistant_cdmd",
            "com.apple.assistant_service",
            "com.apple.siriactionsd",
            "com.apple.siriinferenced",
            "com.apple.siriknowledged",
            "com.apple.sirittsd",
            "com.apple.siri.context.service",
            "com.apple.siri.acousticsignature",
            "com.apple.corespeechd",
            "com.apple.voiced",
            "com.apple.voicebankingd",
            "com.apple.speechmodeltrainingd",
            "com.apple.intelligenceplatformd",
            "com.apple.intelligencecontextd",
            "com.apple.intelligenceflowd",
            "com.apple.intelligencetasksd",
            "com.apple.generativeexperiencesd",
            "com.apple.knowledgeconstructiond",
            "com.apple.naturallanguaged",
            "com.apple.textunderstandingd",
            "com.apple.modelcatalogd",
            "com.apple.modelmanagerd",
            "com.apple.mlhostd",
            "com.apple.mlruntimed",
            "com.apple.suggestd",
            "com.apple.parsecd",
            "com.apple.parsec-fbf",
            "com.apple.proactiveeventtrackerd",
        ],
    },
    SlimCategory {
        name: "search",
        description: "On-device Spotlight and in-Settings search services.",
        labels: &[
            "com.apple.searchd",
            "com.apple.searchtoold",
            "com.apple.spotlightknowledged",
            "com.apple.spotlightknowledged.updater",
            "com.apple.corespotlightservice",
        ],
    },
    SlimCategory {
        name: "icloud",
        description: "iCloud sync, Apple Account, keychain, and backup services.",
        labels: &[
            "com.apple.appleaccountd",
            "com.apple.appleaccounttransparencyd",
            "com.apple.appleidsetupd",
            "com.apple.akd",
            "com.apple.amsaccountsd",
            "com.apple.amsengagementd",
            "com.apple.amsondevicestoraged",
            "com.apple.cloudd",
            "com.apple.cloudphotod",
            "com.apple.ckdiscretionaryd",
            "com.apple.cloudsettingssyncagent",
            "com.apple.bird",
            "com.apple.syncdefaultsd",
            "com.apple.cdpd",
            "com.apple.sosd",
            "com.apple.SecureBackupDaemon",
            "com.apple.TrustedPeersHelper",
            "com.apple.protectedcloudstorage.protectedcloudkeysyncing",
            "com.apple.icloudmailagent",
            "com.apple.icloudsubscriptionoptimizerd",
            "com.apple.communicationtrustd",
        ],
    },
    SlimCategory {
        name: "store",
        description: "App Store, push notification, StoreKit, and media services.",
        labels: &[
            "com.apple.appstored",
            "com.apple.appstorecomponentsd",
            "com.apple.apsd",
            "com.apple.itunescloudd",
            "com.apple.itunesstored",
            "com.apple.storekitd",
            "com.apple.amsaccountsd",
            "com.apple.amsengagementd",
            "com.apple.amsondevicestoraged",
            "com.apple.passd",
            "com.apple.financed",
            "com.apple.videosubscriptionsd",
            "com.apple.assetsubscriptiond",
            "com.apple.musicd",
        ],
    },
    SlimCategory {
        name: "pim",
        description: "Mail, Calendar, Contacts, Reminders, and related sync services.",
        labels: &[
            "com.apple.email.maild",
            "com.apple.exchangesyncd",
            "com.apple.dataaccess.dataaccessd",
            "com.apple.calaccessd",
            "com.apple.remindd",
            "com.apple.contactsd",
            "com.apple.contacts.postersyncd",
            "com.apple.peopled",
        ],
    },
    SlimCategory {
        name: "web",
        description: "Safari sync, web push, privacy, and universal-link services.",
        labels: &[
            "com.apple.SafariBookmarksSyncAgent",
            "com.apple.Safari.History",
            "com.apple.Safari.passwordbreachd",
            "com.apple.Safari.SafeBrowsing.Service",
            "com.apple.safarifetcherd",
            "com.apple.WebBookmarks.webbookmarksd",
            "com.apple.webkit.adattributiond",
            "com.apple.webkit.webpushd",
            "com.apple.webprivacyd",
            "com.apple.swcd",
        ],
    },
    SlimCategory {
        name: "family",
        description: "Family Sharing, Screen Time, and usage tracking.",
        labels: &[
            "com.apple.familycircled",
            "com.apple.FamilyControlsAgent",
            "com.apple.familynotification",
            "com.apple.askpermissiond",
            "com.apple.asktod",
            "com.apple.ScreenTimeAgent",
            "com.apple.ScreenTimeSettingsAgent",
            "com.apple.UsageTrackingAgent",
        ],
    },
    SlimCategory {
        name: "health",
        description: "HealthKit, HomeKit, and Fitness services.",
        labels: &[
            "com.apple.healthd",
            "com.apple.healthappd",
            "com.apple.healthcontentd",
            "com.apple.healtheventsd",
            "com.apple.healthrecordsd",
            "com.apple.finhealthd",
            "com.apple.homed",
            "com.apple.homeeventsd",
            "com.apple.fitcore",
            "com.apple.fitcore.session",
            "com.apple.fitnesscoachingd",
            "com.apple.fitnessintelligenced",
            "com.apple.activityawardsd",
            "com.apple.activitysharingd",
        ],
    },
    SlimCategory {
        name: "photos",
        description: "Photos library, photo analysis, and media analysis services.",
        labels: &[
            "com.apple.photoanalysisd",
            "com.apple.photosface",
            "com.apple.mediaanalysisd",
            "com.apple.mediaanalysisd.service",
            "com.apple.mediastream.mstreamd",
            "com.apple.medialibraryd",
            "com.apple.assetsd",
            "com.apple.assetsd.nebulad",
        ],
    },
    SlimCategory {
        name: "apps",
        description: "News, Weather, Maps, Tips, and game services.",
        labels: &[
            "com.apple.newsd",
            "com.apple.weatherd",
            "com.apple.Maps.mapssyncd",
            "com.apple.Maps.mapspushd",
            "com.apple.Maps.geocorrectiond",
            "com.apple.maps.destinationd",
            "com.apple.MapKit.SnapshotService",
            "com.apple.jetpackassetd",
            "com.apple.tipsd",
            "com.apple.gamesaved",
            "com.apple.GameController.gamecontrollerd",
        ],
    },
    SlimCategory {
        name: "messaging",
        description: "iMessage, FaceTime, call, and identity services.",
        labels: &[
            "com.apple.identityservicesd",
            "com.apple.ids_simd",
            "com.apple.imautomatichistorydeletionagent",
            "com.apple.imcore.imtransferagent",
            "com.apple.imdpersistence.IMDPersistenceAgent",
            "com.apple.facetimemessagestored",
            "com.apple.telephonyutilities.callservicesd",
        ],
    },
    SlimCategory {
        name: "connectivity",
        description: "AirDrop, Continuity, CarPlay, Watch, and Find My services.",
        labels: &[
            "com.apple.rapportd",
            "com.apple.companiond",
            "com.apple.carkitd",
            "com.apple.wcd",
            "com.apple.tvremoted",
            "com.apple.avatarsd",
            "com.apple.stickersd",
            "com.apple.sociallayerd",
            "com.apple.announced",
            "com.apple.navd",
            "com.apple.findmy.findmylocated",
        ],
    },
    SlimCategory {
        name: "telemetry",
        description: "DeviceCheck, ad privacy, analytics, diagnostics, and feedback services.",
        labels: &[
            "com.apple.ap.adprivacyd",
            "com.apple.ap.promotedcontentd",
            "com.apple.diagnosticextensionsd",
            "com.apple.feedbackd",
            "com.apple.rtcreportingd",
            "com.apple.securityuploadd",
            "com.apple.geoanalyticsd",
            "com.apple.triald",
            "com.apple.followupd",
            "com.apple.purplebuddy.budd",
            "com.apple.devicecheckd",
        ],
    },
    SlimCategory {
        name: "mdm",
        description: "Declarative device management and managed asset services.",
        labels: &[
            "com.apple.remotemanagementd",
            "com.apple.RemoteManagementAgent",
            "com.apple.managedassetsd",
        ],
    },
    SlimCategory {
        name: "other",
        description: "Wallet, App Clips, business services, assets, and miscellaneous background daemons.",
        labels: &[
            "com.apple.financed",
            "com.apple.passd",
            "com.apple.merchantd",
            "com.apple.coreidvd",
            "com.apple.businessservicesd",
            "com.apple.deviceaccessd",
            "com.apple.replicatord",
            "com.apple.linkd",
            "com.apple.ind",
            "com.apple.storagedatad",
            "com.apple.StatusKitAgent",
            "com.apple.countryd",
            "com.apple.mobileassetd",
            "com.apple.managedconfiguration.passcodenagd",
            "com.apple.accessibility.axassetsd",
            "com.apple.ClipServices.clipserviced",
        ],
    },
];

/// Configuration for the iOS Simulator driver.
#[expect(clippy::struct_excessive_bools, reason = "TOML driver configuration flags")]
#[derive(Clone, Debug, Deserialize)]
pub struct IosSimConfig {
    #[serde(default = "yes")]
    pub enabled: bool,
    /// Optional isolated CoreSimulator device set directory (`--set <path>`).
    /// When `None`, uses Xcode's default CoreSimulator device set.
    #[serde(default)]
    pub device_set: Option<PathBuf>,
    /// Default lease boot profile (`full` unless configured as `slim`).
    #[serde(default = "d_full")]
    pub default_mode: LeaseMode,
    /// Subset of slim categories to disable (empty = all 16 categories).
    #[serde(default)]
    pub slim_categories: Vec<String>,
    /// Specific launchd labels to keep enabled even when their category is slimmed.
    #[serde(default)]
    pub slim_include: Vec<String>,
    /// Extra launchd labels to disable in slim mode.
    #[serde(default)]
    pub slim_exclude: Vec<String>,
    /// Mute simulator volume after boot via `notifyutil`.
    #[serde(default = "yes")]
    pub mute_audio: bool,
    /// Disable DeviceHub pasteboard sync to avoid clipboard leakage between parallel leases.
    #[serde(default = "yes")]
    pub disable_pasteboard_sync: bool,
    /// Keep simulators headless (true) or open a background window (false).
    #[serde(default = "yes")]
    pub headless: bool,
    /// Delete simulators on lease release by default (overridden by `LeaseOptions::ephemeral`).
    #[serde(default)]
    pub ephemeral_default: bool,
    /// Override directory for launchd `disabled.plist` files (defaults to `/private/var/tmp`).
    #[serde(default)]
    pub overrides_root: Option<PathBuf>,
    /// Directory storing named simulator baselines.
    #[serde(default)]
    pub baselines_dir: Option<PathBuf>,
    /// Directory storing settled simulator seeds.
    #[serde(default)]
    pub seeds_dir: Option<PathBuf>,
    /// Simulator UDIDs or names (globs) to exclude from discovery.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Boot timeout in seconds (default 300s).
    #[serde(default = "d_boot_timeout")]
    pub boot_timeout_secs: u64,
}

fn yes() -> bool {
    true
}
fn d_full() -> LeaseMode {
    LeaseMode::Full
}
fn d_boot_timeout() -> u64 {
    300
}

impl Default for IosSimConfig {
    fn default() -> Self {
        Self {
            enabled: cfg!(target_os = "macos"),
            device_set: None,
            default_mode: LeaseMode::Full,
            slim_categories: Vec::new(),
            slim_include: Vec::new(),
            slim_exclude: Vec::new(),
            mute_audio: true,
            disable_pasteboard_sync: true,
            headless: true,
            ephemeral_default: false,
            overrides_root: None,
            baselines_dir: None,
            seeds_dir: None,
            exclude: Vec::new(),
            boot_timeout_secs: d_boot_timeout(),
        }
    }
}

/// Whether persistent launchd overrides (`disabled.plist`) are supported on `os_version` (iOS >= 18.5).
pub fn supports_slim(os_version: &str) -> bool {
    let Some((major, minor)) = parse_ios_major_minor(os_version) else {
        return false;
    };
    major > 18 || (major == 18 && minor >= 5)
}

fn parse_ios_major_minor(raw: &str) -> Option<(u32, u32)> {
    let trimmed = raw.trim();
    let tail = trimmed
        .rsplit("iOS-")
        .next()
        .filter(|s| *s != trimmed)
        .unwrap_or(trimmed);
    let mut nums = tail
        .split(|c: char| !c.is_ascii_digit())
        .filter(|s| !s.is_empty())
        .filter_map(|s| s.parse::<u32>().ok());
    let major = nums.next()?;
    let minor = nums.next().unwrap_or(0);
    Some((major, minor))
}

/// Compute the full launchd override map (`label -> disabled`) for a slim iOS simulator boot.
///
/// Precedence (last rule wins):
/// 1. Every known label and `NEVER_DISABLE_LABELS` starts at `false` (enabled).
/// 2. Labels from `configured_categories` (all 16 categories when empty) are set to `true` (disabled),
///    skipping `NEVER_DISABLE_LABELS`.
/// 3. `exclude` labels are set to `true` (disabled).
/// 4. `include` labels are set to `false` (kept enabled).
/// 5. Any category named in `except` is set back to `false` (kept enabled; wins over `exclude`).
pub fn disabled_labels_for(
    configured_categories: &[String],
    except: &[String],
    include: &[String],
    exclude: &[String],
) -> BTreeMap<String, bool> {
    let mut map = BTreeMap::new();
    for cat in SLIM_CATEGORIES {
        for label in cat.labels {
            map.insert((*label).to_string(), false);
        }
    }
    for label in NEVER_DISABLE_LABELS {
        map.insert((*label).to_string(), false);
    }
    for label in include.iter().chain(exclude.iter()) {
        map.insert(label.clone(), false);
    }

    let wanted_cats: HashSet<String> = if configured_categories.is_empty() {
        SLIM_CATEGORIES.iter().map(|c| c.name.to_string()).collect()
    } else {
        configured_categories.iter().map(|c| c.to_ascii_lowercase()).collect()
    };

    for cat in SLIM_CATEGORIES {
        if wanted_cats.contains(cat.name) {
            for label in cat.labels {
                if !NEVER_DISABLE_LABELS.contains(label) {
                    map.insert((*label).to_string(), true);
                }
            }
        }
    }

    for label in exclude {
        map.insert(label.clone(), true);
    }
    for label in include {
        map.insert(label.clone(), false);
    }

    let except_set: HashSet<String> = except.iter().map(|c| c.to_ascii_lowercase()).collect();
    for cat in SLIM_CATEGORIES {
        if except_set.contains(cat.name) {
            for label in cat.labels {
                map.insert((*label).to_string(), false);
            }
        }
    }

    map
}

/// Render a CoreSimulator launchd `disabled.plist` XML document from `overrides`.
pub fn build_disabled_plist_xml(overrides: &BTreeMap<String, bool>) -> String {
    let mut out = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \
         \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n\
         <plist version=\"1.0\">\n\
         <dict>\n",
    );
    for (label, disabled) in overrides {
        let escaped = xml_escape(label);
        let tag = if *disabled { "true" } else { "false" };
        let _ = writeln!(out, "\t<key>{escaped}</key>\n\t<{tag}/>");
    }
    out.push_str("</dict>\n</plist>\n");
    out
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

/// Path to CoreSimulator's per-UDID launchd `disabled.plist`.
pub fn overrides_plist_path(overrides_root: &Path, udid: &str) -> PathBuf {
    overrides_root
        .join(format!("{OVERRIDES_PREFIX}{udid}"))
        .join(OVERRIDES_FILE)
}

/// Parse `xcrun simctl spawn <udid> launchctl print-disabled system` output into `label -> disabled`.
pub fn parse_launchctl_print_disabled(stdout: &str) -> BTreeMap<String, bool> {
    let mut out = BTreeMap::new();
    for line in stdout.lines() {
        let trimmed = line.trim();
        let Some((lhs, rhs)) = trimmed.split_once("=>") else {
            continue;
        };
        let label = lhs.trim().trim_matches('"');
        if label.is_empty() {
            continue;
        }
        let val = rhs.trim().to_ascii_lowercase();
        if matches!(val.as_str(), "disabled" | "true") {
            out.insert(label.to_string(), true);
        } else if matches!(val.as_str(), "enabled" | "false") {
            out.insert(label.to_string(), false);
        }
    }
    out
}

/// Verify that all requested launchd labels read back matching `wanted`.
/// Returns `Err(mismatched_labels)` when any label diverges.
pub fn verify_slim_readback(
    wanted: &BTreeMap<String, bool>,
    actual: &BTreeMap<String, bool>,
) -> Result<(), Vec<String>> {
    let mismatched: Vec<String> = wanted
        .iter()
        .filter_map(|(label, expected)| {
            let got = actual.get(label).copied().unwrap_or(false);
            (got != *expected).then(|| label.clone())
        })
        .collect();
    if mismatched.is_empty() { Ok(()) } else { Err(mismatched) }
}

/// Infer device class (`phone`, `tablet`, `watch`, `tv`, `vision`) from a CoreSimulator product/model string.
pub fn classify_ios_model(name: &str) -> &'static str {
    let lower = name.to_ascii_lowercase();
    if lower.contains("ipad") {
        "tablet"
    } else if lower.contains("watch") {
        "watch"
    } else if lower.contains("tv") {
        "tv"
    } else if lower.contains("vision") {
        "vision"
    } else {
        "phone"
    }
}

/// Parse `xcrun simctl list -j devicetypes runtimes devices` JSON into active devices and catalog templates.
pub fn parse_simctl_list_json(
    raw: &[u8],
    agent_id: &str,
    device_set: Option<&Path>,
    exclude: &[String],
) -> Result<(Vec<DeviceInfo>, Vec<CatalogTemplate>)> {
    let root: Value = serde_json::from_slice(raw).context("parse simctl list json")?;

    let mut runtimes: HashMap<String, (String, String)> = HashMap::new();
    let mut ios_runtimes: Vec<(String, String)> = Vec::new();
    if let Some(arr) = root.get("runtimes").and_then(Value::as_array) {
        for r in arr {
            let available = r.get("isAvailable").and_then(Value::as_bool).unwrap_or(false);
            let Some(id) = r.get("identifier").and_then(Value::as_str) else {
                continue;
            };
            let version = r.get("version").and_then(Value::as_str).unwrap_or_default().to_string();
            let name = r.get("name").and_then(Value::as_str).unwrap_or_default().to_string();
            let is_ios = id.contains("SimRuntime.iOS")
                || r.get("platform")
                    .and_then(Value::as_str)
                    .is_some_and(|p| p.eq_ignore_ascii_case("iOS"));
            if available && is_ios {
                runtimes.insert(id.to_string(), (version.clone(), name));
                ios_runtimes.push((id.to_string(), version));
            }
        }
    }

    let mut device_types: HashMap<String, String> = HashMap::new();
    let mut templates = Vec::new();
    if let Some(arr) = root.get("devicetypes").and_then(Value::as_array) {
        for dt in arr {
            let Some(id) = dt.get("identifier").and_then(Value::as_str) else {
                continue;
            };
            let Some(name) = dt.get("name").and_then(Value::as_str) else {
                continue;
            };
            device_types.insert(id.to_string(), name.to_string());
            let class = classify_ios_model(name);
            if matches!(class, "phone" | "tablet") {
                for (rt_id, os_ver) in &ios_runtimes {
                    templates.push(CatalogTemplate {
                        id: format!("ios-sim:{id}:{rt_id}"),
                        platform: Platform::Ios,
                        driver: DriverKind::IosSimulator,
                        model: name.to_string(),
                        class: Some(class.to_string()),
                        os_version: os_ver.clone(),
                        image_tag: None,
                        agents: vec![agent_id.to_string()],
                    });
                }
            }
        }
    }

    let mut devices = Vec::new();
    if let Some(map) = root.get("devices").and_then(Value::as_object) {
        for (rt_id, list) in map {
            let Some((os_version, _)) = runtimes.get(rt_id) else {
                continue;
            };
            let Some(entries) = list.as_array() else {
                continue;
            };
            for entry in entries {
                if !entry.get("isAvailable").and_then(Value::as_bool).unwrap_or(true) {
                    continue;
                }
                let Some(udid) = entry.get("udid").and_then(Value::as_str) else {
                    continue;
                };
                let name = entry.get("name").and_then(Value::as_str).unwrap_or(udid);
                if exclude
                    .iter()
                    .any(|g| crate::util::glob_match(g, udid) || crate::util::glob_match(g, name))
                {
                    continue;
                }
                let dt_id = entry
                    .get("deviceTypeIdentifier")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let model = device_types.get(dt_id).cloned().unwrap_or_else(|| name.to_string());
                let raw_state = entry.get("state").and_then(Value::as_str).unwrap_or("Unknown");
                let (state, detail) = match raw_state {
                    "Booted" => (DeviceState::Ready, None),
                    "Shutdown" => (DeviceState::Stopped, None),
                    other => (DeviceState::Unavailable, Some(other.to_string())),
                };
                let mut props = BTreeMap::new();
                props.insert("udid".into(), udid.to_string());
                props.insert("runtime".into(), rt_id.clone());
                if !dt_id.is_empty() {
                    props.insert("device_type".into(), dt_id.to_string());
                }
                if let Some(set) = device_set {
                    props.insert("simctl_device_set".into(), set.display().to_string());
                }
                let mut tags = vec!["simulator".to_string()];
                if supports_slim(os_version) {
                    tags.push("slim".to_string());
                }
                devices.push(DeviceInfo {
                    id: format!("ios-sim-{udid}"),
                    platform: Platform::Ios,
                    kind: DeviceKind::Virtual,
                    driver: Some(DriverKind::IosSimulator),
                    serial: udid.to_string(),
                    class: Some(classify_ios_model(&model).to_string()),
                    model,
                    name: name.to_string(),
                    os_version: os_version.clone(),
                    state,
                    detail,
                    tags,
                    capabilities: DeviceCapabilities {
                        adb: false,
                        agent_device: false,
                        stream: true,
                        mjpeg: true,
                        screenshot: true,
                    },
                    props,
                });
            }
        }
    }

    devices.sort_by(|a, b| a.id.cmp(&b.id));
    templates.sort_by(|a, b| a.id.cmp(&b.id));
    Ok((devices, templates))
}

/// First-class iOS Simulator driver.
pub struct IosSim {
    cfg: IosSimConfig,
    runner: Arc<dyn CommandRunner>,
    agent_id: String,
    ephemeral_leases: Mutex<HashSet<String>>,
}

impl IosSim {
    pub fn new(cfg: IosSimConfig, agent_id: String) -> Self {
        Self::with_runner(cfg, Arc::new(RealRunner), agent_id)
    }

    pub fn with_runner(cfg: IosSimConfig, runner: Arc<dyn CommandRunner>, agent_id: String) -> Self {
        Self {
            cfg,
            runner,
            agent_id,
            ephemeral_leases: Mutex::default(),
        }
    }

    pub fn device_set(&self) -> Option<&Path> {
        self.cfg.device_set.as_deref()
    }

    fn overrides_root(&self) -> PathBuf {
        self.cfg
            .overrides_root
            .clone()
            .unwrap_or_else(|| PathBuf::from(DEFAULT_OVERRIDES_ROOT))
    }

    fn simctl_spec(&self, args: &[&str], timeout: Duration) -> CommandSpec {
        let mut spec = CommandSpec::new("/usr/bin/xcrun").arg("simctl");
        if let Some(set) = &self.cfg.device_set {
            spec = spec.args(["--set", &set.display().to_string()]);
        }
        spec.args(args.iter().copied()).timeout(timeout)
    }

    /// Scan installed runtimes, device types, and simulators in the configured device set.
    pub async fn scan(&self) -> (Vec<DeviceInfo>, Vec<CatalogTemplate>) {
        if let Some(set) = &self.cfg.device_set {
            let _ = std::fs::create_dir_all(set);
        }
        let spec = self.simctl_spec(
            &["list", "-j", "devicetypes", "runtimes", "devices"],
            Duration::from_secs(20),
        );
        let out = match self.runner.run(spec).await {
            Ok(o) if o.success() => o,
            Ok(o) => {
                tracing::warn!("simctl list failed ({}): {}", o.status, o.stderr_str().trim());
                return (Vec::new(), Vec::new());
            }
            Err(e) => {
                tracing::debug!("simctl list unavailable: {e:#}");
                return (Vec::new(), Vec::new());
            }
        };
        match parse_simctl_list_json(
            &out.stdout,
            &self.agent_id,
            self.cfg.device_set.as_deref(),
            &self.cfg.exclude,
        ) {
            Ok(parsed) => parsed,
            Err(e) => {
                tracing::warn!("parse simctl list: {e:#}");
                (Vec::new(), Vec::new())
            }
        }
    }

    /// Create a new simulator in this driver's device set and return its UDID.
    pub async fn create_simulator(&self, name: &str, device_type_id: &str, runtime_id: &str) -> Result<String> {
        if let Some(set) = &self.cfg.device_set {
            std::fs::create_dir_all(set)?;
        }
        let out = self
            .runner
            .run(self.simctl_spec(&["create", name, device_type_id, runtime_id], Duration::from_secs(60)))
            .await
            .context("simctl create")?;
        if !out.success() {
            bail!("simctl create failed: {}", out.stderr_str().trim());
        }
        let udid = out.stdout_str().trim().to_string();
        if udid.is_empty() {
            bail!("simctl create returned empty UDID");
        }
        Ok(udid)
    }

    /// APFS copy-on-write clone of a simulator `data/` tree (`cp -cR`), falling back to regular `cp -R`.
    pub async fn clone_apfs_data(&self, src_data: &Path, dst_data: &Path) -> Result<()> {
        if dst_data.exists() {
            let _ = std::fs::remove_dir_all(dst_data);
        }
        let src = src_data.display().to_string();
        let dst = dst_data.display().to_string();
        let fast = self
            .runner
            .run(
                CommandSpec::new("/bin/cp")
                    .args(["-cR", &src, &dst])
                    .timeout(Duration::from_secs(120)),
            )
            .await;
        if fast.is_ok_and(|o| o.success()) {
            return Ok(());
        }
        let fallback = self
            .runner
            .run(
                CommandSpec::new("/bin/cp")
                    .args(["-R", &src, &dst])
                    .timeout(Duration::from_secs(180)),
            )
            .await
            .context("copy simulator data")?;
        if !fallback.success() {
            bail!("copy simulator data failed: {}", fallback.stderr_str().trim());
        }
        Ok(())
    }

    /// Prepare a simulator for a lease: apply baseline/slim overrides, disable pasteboard sync,
    /// boot & await readiness, verify slim readback, and apply boot courtesies.
    pub async fn prepare(&self, d: &DeviceInfo, lease_id: &str, options: &LeaseOptions) -> Result<()> {
        let udid = &d.serial;
        let is_ephemeral = options.ephemeral || self.cfg.ephemeral_default;
        if is_ephemeral {
            self.ephemeral_leases.lock().await.insert(lease_id.to_string());
        }

        // Apply optional named baseline data snapshot before boot (if present locally).
        if let Some(baseline) = &options.baseline
            && let Some(base_dir) = &self.cfg.baselines_dir
        {
            let src_data = base_dir.join(baseline).join("data");
            let devices_root = self.cfg.device_set.clone().or_else(|| {
                std::env::var("HOME")
                    .ok()
                    .map(|h| PathBuf::from(h).join("Library/Developer/CoreSimulator/Devices"))
            });
            if src_data.is_dir()
                && let Some(set) = devices_root
            {
                let _ = self
                    .runner
                    .run(self.simctl_spec(&["shutdown", udid], Duration::from_secs(30)))
                    .await;
                let dst_data = set.join(udid).join("data");
                self.clone_apfs_data(&src_data, &dst_data).await?;
            }
        }

        let mode = options.mode.unwrap_or(self.cfg.default_mode);
        let slim_wanted = if mode == LeaseMode::Slim && supports_slim(&d.os_version) {
            let map = disabled_labels_for(
                &self.cfg.slim_categories,
                &options.except,
                &self.cfg.slim_include,
                &self.cfg.slim_exclude,
            );
            let plist_path = overrides_plist_path(&self.overrides_root(), udid);
            if let Some(parent) = plist_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(&plist_path, build_disabled_plist_xml(&map))
                .with_context(|| format!("write {}", plist_path.display()))?;
            Some(map)
        } else {
            None
        };

        if self.cfg.disable_pasteboard_sync {
            for domain in ["com.apple.iphonesimulator", "com.apple.dt.Devices"] {
                let _ = self
                    .runner
                    .run(
                        CommandSpec::new("/usr/bin/defaults")
                            .args(["write", domain, "PasteboardAutomaticSync", "-bool", "false"])
                            .timeout(Duration::from_secs(10)),
                    )
                    .await;
            }
        }

        if d.state != DeviceState::Ready || slim_wanted.is_some() {
            if d.state == DeviceState::Ready && slim_wanted.is_some() {
                let _ = self
                    .runner
                    .run(self.simctl_spec(&["shutdown", udid], Duration::from_secs(30)))
                    .await;
            }
            self.boot_and_wait(udid).await?;
        }

        if let Some(wanted) = slim_wanted {
            let readback = self
                .runner
                .run(self.simctl_spec(
                    &["spawn", udid, "launchctl", "print-disabled", "system"],
                    Duration::from_secs(30),
                ))
                .await;
            if let Ok(out) = readback
                && out.success()
            {
                let actual = parse_launchctl_print_disabled(&out.stdout_str());
                if let Err(mismatched) = verify_slim_readback(&wanted, &actual) {
                    tracing::warn!(
                        udid,
                        count = mismatched.len(),
                        first = mismatched.first().map_or("", String::as_str),
                        "slim launchd override readback mismatch; continuing"
                    );
                }
            }
        }

        self.run_boot_courtesies(udid).await;
        Ok(())
    }

    async fn boot_and_wait(&self, udid: &str) -> Result<()> {
        let timeout = Duration::from_secs(self.cfg.boot_timeout_secs.max(30));
        let boot = self
            .runner
            .run(self.simctl_spec(&["boot", udid], Duration::from_secs(60)))
            .await
            .context("simctl boot")?;
        if !boot.success() {
            let stderr = boot.stderr_str();
            if !stderr.to_ascii_lowercase().contains("current state: booted") {
                bail!("simctl boot {udid} failed: {}", stderr.trim());
            }
        }
        let status = self
            .runner
            .run(self.simctl_spec(&["bootstatus", udid, "-b"], timeout))
            .await
            .context("simctl bootstatus")?;
        if !status.success() {
            bail!("simctl bootstatus {udid} failed: {}", status.stderr_str().trim());
        }
        Ok(())
    }

    async fn run_boot_courtesies(&self, udid: &str) {
        if self.cfg.mute_audio {
            for args in [
                [
                    "spawn",
                    udid,
                    "notifyutil",
                    "-s",
                    "com.apple.springboard.volumestate",
                    "0",
                ]
                .as_slice(),
                ["spawn", udid, "notifyutil", "-p", "com.apple.springboard.volumestate"].as_slice(),
            ] {
                let _ = self.runner.run(self.simctl_spec(args, Duration::from_secs(15))).await;
            }
        }
        if !self.cfg.headless {
            let _ = self
                .runner
                .run(
                    CommandSpec::new("/usr/bin/open")
                        .args([
                            "-g",
                            "-b",
                            "com.apple.iphonesimulator",
                            "--args",
                            "-CurrentDeviceUDID",
                            udid,
                            "-DetachOnWindowClose",
                            "YES",
                            "-DetachOnAppQuit",
                            "YES",
                        ])
                        .timeout(Duration::from_secs(15)),
                )
                .await;
        }
    }

    /// Reboot a simulator under an active lease (used by crash recovery).
    pub async fn reboot(&self, d: &DeviceInfo) -> Result<()> {
        let _ = self
            .runner
            .run(self.simctl_spec(&["shutdown", &d.serial], Duration::from_secs(30)))
            .await;
        self.boot_and_wait(&d.serial).await?;
        self.run_boot_courtesies(&d.serial).await;
        Ok(())
    }

    /// Release a leased simulator: deletes ephemeral simulators or shuts down when `stop` is set.
    pub async fn release(&self, d: &DeviceInfo, lease_id: &str, stop: bool) {
        let udid = &d.serial;
        let ephemeral = self.ephemeral_leases.lock().await.remove(lease_id);
        if ephemeral {
            let _ = self
                .runner
                .run(self.simctl_spec(&["shutdown", udid], Duration::from_secs(30)))
                .await;
            let _ = self
                .runner
                .run(self.simctl_spec(&["delete", udid], Duration::from_secs(30)))
                .await;
            let dir = self.overrides_root().join(format!("{OVERRIDES_PREFIX}{udid}"));
            let _ = std::fs::remove_dir_all(dir);
        } else if stop {
            let _ = self
                .runner
                .run(self.simctl_spec(&["shutdown", udid], Duration::from_secs(30)))
                .await;
        }
    }

    /// Capture a PNG screenshot directly from the simulator framebuffer.
    pub async fn screenshot(&self, d: &DeviceInfo) -> Result<Vec<u8>> {
        self.capture_image(d, "png").await
    }

    /// Capture a JPEG frame directly from the simulator framebuffer (used by MJPEG/Video streams).
    pub async fn screenshot_jpeg(&self, d: &DeviceInfo) -> Result<Vec<u8>> {
        self.capture_image(d, "jpeg").await
    }

    async fn capture_image(&self, d: &DeviceInfo, fmt: &str) -> Result<Vec<u8>> {
        let type_flag = format!("--type={fmt}");
        let out = self
            .runner
            .run(self.simctl_spec(
                &["io", &d.serial, "screenshot", &type_flag, "-"],
                Duration::from_secs(15),
            ))
            .await
            .context("simctl screenshot")?;
        if !out.success() {
            bail!("simctl screenshot failed: {}", out.stderr_str().trim());
        }
        if out.stdout.is_empty() {
            return Err(anyhow!("simctl screenshot returned empty image"));
        }
        Ok(out.stdout)
    }

    /// Capture recent simulator logs via `xcrun simctl [--set ...] spawn <udid> log show --last 2m --style compact`.
    pub async fn logs(&self, d: &DeviceInfo, lines: u32, filter: Option<&str>) -> Result<String> {
        let limit = lines.clamp(1, 10_000);
        let out = self
            .runner
            .run(self.simctl_spec(
                &["spawn", &d.serial, "log", "show", "--last", "2m", "--style", "compact"],
                Duration::from_secs(25),
            ))
            .await
            .context("simctl log show")?;
        if !out.success() {
            bail!("simctl log show failed: {}", out.stderr_str().trim());
        }
        Ok(super::stream::filter_and_cap_logs(
            &out.stdout_str(),
            limit,
            filter,
            super::stream::MAX_LOGS_BYTES,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::runner::{CommandOutput, FakeRunner};

    #[tokio::test]
    async fn ios_sim_logs_uses_configured_device_set_and_tails() {
        let runner = Arc::new(FakeRunner::new());
        runner.on_prefix(
            "/usr/bin/xcrun",
            &[
                "simctl",
                "--set",
                "/tmp/farm-sim-set",
                "spawn",
                "11111111-1111-4111-8111-111111111111",
                "log",
                "show",
                "--last",
                "2m",
                "--style",
                "compact",
            ],
            CommandOutput::ok("line 1 ok\nline 2 CRASH A\nline 3 ok\nline 4 crash B\n"),
        );
        let cfg = IosSimConfig {
            device_set: Some(PathBuf::from("/tmp/farm-sim-set")),
            ..IosSimConfig::default()
        };
        let drv = IosSim::with_runner(cfg, runner, "agent-mac".into());
        let dev = DeviceInfo {
            id: "ios-sim-11111111-1111-4111-8111-111111111111".into(),
            platform: Platform::Ios,
            kind: DeviceKind::Virtual,
            driver: Some(DriverKind::IosSimulator),
            serial: "11111111-1111-4111-8111-111111111111".into(),
            model: "iPhone 16".into(),
            name: "iPhone 16".into(),
            os_version: "18.5".into(),
            class: Some("phone".into()),
            state: DeviceState::Ready,
            detail: None,
            tags: Vec::new(),
            capabilities: DeviceCapabilities::default(),
            props: BTreeMap::new(),
        };
        let out = drv.logs(&dev, 1, Some("crash")).await.unwrap();
        assert_eq!(out, "line 4 crash B\n");
    }
}

//! Pillar 5 — Fake OS Driver Harness (`FakeRunner` + `tests/fixtures/`).
//!
//! Deterministically exercises every OS driver, health monitor, media/input framing codec,
//! guarded passthrough wrapper, doctor diagnostics, setup installer, local daemon utilities,
//! and pure MCP JSON-RPC handler without touching real Xcode, Android SDK, or host daemons.

use std::path::Path;
use std::sync::Arc;

use rstest::rstest;
use serde_json::json;

use farm::agent::android::{
    Android, AndroidConfig, diff_installed_packages, parse_getprop, parse_third_party_packages,
};
use farm::agent::android_emu::{
    AdbServerRecord, AndroidEmu, AndroidEmuConfig, DEFAULT_ISOLATED_ADB_PORT, SHARED_ADB_PORT, emulator_launch_args,
    is_boot_ready, is_own_adb_server_cmdline, isolated_adb_env, parse_adb_devices_output, parse_avd_config_ini,
    parse_avd_list, parse_avd_screen_size, scan_system_images, validate_adb_server_port,
};
use farm::agent::health::{
    CapacityConfig, CapacityStrategy, HealthAction, HostResources, LeaseHealthTracker, MemoryPressureLevel,
    MemoryPressureTracker, MemorySample, PressureStep, compute_capacity, fits_ram_budget, free_disk_bytes,
    is_under_disk_pressure, parse_df_available_bytes, parse_macos_memory_pressure, parse_proc_meminfo, ram_for_device,
    sample_host_memory,
};
use farm::agent::ios::{Ios, IosConfig, diff_bundle_ids, parse_devicectl_apps_json, parse_devicectl_devices_json};
use farm::agent::ios_sim::{
    IosSim, IosSimConfig, NEVER_DISABLE_LABELS, SLIM_CATEGORIES, build_disabled_plist_xml, classify_ios_model,
    disabled_labels_for, overrides_plist_path, parse_launchctl_print_disabled, parse_simctl_list_json, supports_slim,
    verify_slim_readback,
};
use farm::agent::runner::{CommandOutput, FakeRunner};
use farm::agent::stream::{
    AndroidInputState, HID_LEFT_SHIFT, HID_RIGHT_SHIFT, INPUT_BUTTON, INPUT_KEY, INPUT_ORIENTATION, INPUT_SCROLL,
    INPUT_TOUCH, InputEvent, SERVER_ADMITTED, TAG_SEED_JPEG, decode_video_frame, encode_len_prefixed,
    encode_server_frame, encode_video_frame, hid_usage_to_android_keycode, hid_usage_to_shifted_char,
    parse_image_dimensions, parse_input_frame, parse_screen_dimensions, take_len_prefixed, translate_android_input,
};
use farm::api::FarmClient;
use farm::doctor::{CheckStatus, parse_df_avail_kib, parse_fseventsd_rss_kib, run_doctor, summarize_hub_agents};
use farm::local::{
    list_baselines, mark_stale_baselines, nuke, paths_for_root, remove_baseline, render_launchd_plist,
    render_systemd_unit, save_baseline, validate_baseline_name,
};
use farm::mcp::{McpState, handle_rpc};
use farm::passthrough::{build_ad_args, build_adb_args, build_simctl_args};
use farm::proto::{AgentStatus, DeviceCapabilities, DeviceState, LeaseMode, LeaseOptions, Platform, StatusView};
use farm::setup::{SetupTarget, mcp_instructions, mcp_snippet_text_for, run_setup_in};

use crate::common::{BASE_TS, android_device, ios_real_device, ios_sim_device, synthetic_png};

fn svec(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

// ---------------- iOS Simulator driver ----------------

#[test]
fn ios_sim_slim_categories_plist_and_version_gate() {
    assert_eq!(SLIM_CATEGORIES.len(), 16);
    assert!(supports_slim("18.5"));
    assert!(supports_slim("19.0"));
    assert!(supports_slim("com.apple.CoreSimulator.SimRuntime.iOS-18-5"));
    assert!(!supports_slim("18.4"));
    assert!(!supports_slim("17.5"));

    assert_eq!(classify_ios_model("iPhone 16 Pro"), "phone");
    assert_eq!(classify_ios_model("iPad Air 11-inch"), "tablet");
    assert_eq!(classify_ios_model("Apple Watch Series 10"), "watch");
    assert_eq!(classify_ios_model("Apple TV 4K"), "tv");
    assert_eq!(classify_ios_model("Apple Vision Pro"), "vision");

    let map = disabled_labels_for(
        &[],
        &["store".into()],
        &["com.apple.searchd".into()],
        &["com.example.extra".into()],
    );
    // NEVER_DISABLE_LABELS must remain enabled (false).
    for sacred in NEVER_DISABLE_LABELS {
        assert_eq!(map.get(*sacred), Some(&false), "{sacred} must never be disabled");
    }
    // Widgets category is disabled.
    assert_eq!(map.get("com.apple.PosterBoard"), Some(&true));
    // `store` was exempted via `--except` -> kept enabled.
    assert_eq!(map.get("com.apple.appstored"), Some(&false));
    // `include` keeps label enabled; `exclude` disables extra label.
    assert_eq!(map.get("com.apple.searchd"), Some(&false));
    assert_eq!(map.get("com.example.extra"), Some(&true));

    let xml = build_disabled_plist_xml(&map);
    assert!(xml.contains("<!DOCTYPE plist"));
    assert!(xml.contains("<key>com.apple.PosterBoard</key>\n\t<true/>"));
    assert!(xml.contains("<key>com.apple.assistantd</key>\n\t<false/>"));

    let raw = include_str!("../fixtures/launchctl_print_disabled.txt");
    let parsed = parse_launchctl_print_disabled(raw);
    assert_eq!(parsed.get("com.apple.PosterBoard"), Some(&true));
    assert_eq!(parsed.get("com.apple.chronod"), Some(&true));
    assert_eq!(parsed.get("com.apple.assistantd"), Some(&false));
    assert_eq!(parsed.get("com.apple.appstored"), Some(&false));

    let wanted = std::collections::BTreeMap::from([
        ("com.apple.PosterBoard".into(), true),
        ("com.apple.assistantd".into(), false),
    ]);
    assert!(verify_slim_readback(&wanted, &parsed).is_ok());

    let mismatch_wanted = std::collections::BTreeMap::from([("com.apple.appstored".into(), true)]);
    let err = verify_slim_readback(&mismatch_wanted, &parsed).unwrap_err();
    assert_eq!(err, vec!["com.apple.appstored".to_string()]);
}

#[tokio::test]
async fn ios_sim_driver_scan_prepare_clone_screenshot_and_release() {
    let dir = tempfile::tempdir().unwrap();
    let set_dir = dir.path().join("devices");
    let ov_dir = dir.path().join("overrides");

    let simctl_fixture = include_bytes!("../fixtures/simctl_list.json").to_vec();
    let launchctl_fixture = include_bytes!("../fixtures/launchctl_print_disabled.txt").to_vec();
    let png = synthetic_png();

    let runner = Arc::new(FakeRunner::new());
    runner.push_result(Ok(CommandOutput::ok(simctl_fixture))); // scan
    runner.push_result(Ok(CommandOutput::ok(
        b"55555555-5555-4555-8555-555555555555\n".to_vec(),
    ))); // create
    runner.push_result(Ok(CommandOutput::ok(Vec::new()))); // defaults write iphonesimulator
    runner.push_result(Ok(CommandOutput::ok(Vec::new()))); // defaults write dt.Devices
    runner.push_result(Ok(CommandOutput::ok(Vec::new()))); // boot
    runner.push_result(Ok(CommandOutput::ok(Vec::new()))); // bootstatus
    runner.push_result(Ok(CommandOutput::ok(launchctl_fixture))); // launchctl print-disabled
    runner.push_result(Ok(CommandOutput::ok(Vec::new()))); // notifyutil -s
    runner.push_result(Ok(CommandOutput::ok(Vec::new()))); // notifyutil -p
    runner.push_result(Ok(CommandOutput::ok(png.clone()))); // screenshot
    runner.push_result(Ok(CommandOutput::ok(Vec::new()))); // release shutdown (ephemeral)
    runner.push_result(Ok(CommandOutput::ok(Vec::new()))); // release delete (ephemeral)
    // APFS clone: cp -cR fails -> falls back to cp -R
    runner.push_result(Ok(CommandOutput {
        status: 1,
        stdout: Vec::new(),
        stderr: b"clonefile unsupported".to_vec(),
    }));
    runner.push_result(Ok(CommandOutput::ok(Vec::new())));

    let cfg = IosSimConfig {
        enabled: true,
        device_set: Some(set_dir.clone()),
        overrides_root: Some(ov_dir.clone()),
        exclude: vec!["Excluded*".into()],
        ..IosSimConfig::default()
    };
    let drv = IosSim::with_runner(cfg, runner.clone(), "agent-1".into());

    // 1. Scan parses fixture, excludes watchOS & Excluded Sim, tags >=18.5 as slim.
    let (devs, templates) = drv.scan().await;
    assert_eq!(devs.len(), 3);
    assert!(devs.iter().all(|d| !d.name.contains("Excluded")));
    let ip16 = devs.iter().find(|d| d.name == "iPhone 16").unwrap();
    assert!(ip16.tags.contains(&"slim".to_string()));
    let ip15 = devs.iter().find(|d| d.name == "iPhone 15 Legacy").unwrap();
    assert!(!ip15.tags.contains(&"slim".to_string()));
    // Watch devicetype is excluded from templates; 2 phone/tablet types x 2 iOS runtimes = 4 templates.
    assert_eq!(templates.len(), 4);

    // 2. Create simulator returns trimmed UDID.
    let created = drv
        .create_simulator(
            "Test Sim",
            "com.apple.CoreSimulator.SimDeviceType.iPhone-16",
            "com.apple.CoreSimulator.SimRuntime.iOS-18-5",
        )
        .await
        .unwrap();
    assert_eq!(created, "55555555-5555-4555-8555-555555555555");

    // 3. Prepare in slim + ephemeral mode writes disabled.plist, boots, checks readback, mutes audio.
    let opts = LeaseOptions {
        mode: Some(LeaseMode::Slim),
        ephemeral: true,
        ..Default::default()
    };
    drv.prepare(ip16, "lease-sim-1", &opts).await.unwrap();
    let plist = overrides_plist_path(&ov_dir, &ip16.serial);
    assert!(plist.is_file(), "slim prepare must write disabled.plist");

    // 4. Screenshot returns PNG bytes.
    let shot = drv.screenshot(ip16).await.unwrap();
    assert_eq!(shot, png);

    // 5. Ephemeral release shuts down, deletes simulator, and removes overrides dir.
    drv.release(ip16, "lease-sim-1", false).await;
    assert!(!plist.exists(), "ephemeral release must clean up disabled.plist");

    // 6. APFS clone falls back cleanly to regular cp -R when cp -cR fails.
    drv.clone_apfs_data(&dir.path().join("src"), &dir.path().join("dst"))
        .await
        .unwrap();

    // Also test pure parse_simctl_list_json directly.
    let (d2, _) = parse_simctl_list_json(include_bytes!("../fixtures/simctl_list.json"), "a1", None, &[]).unwrap();
    assert_eq!(d2.len(), 4);
}

// ---------------- Android Emulator driver ----------------

#[test]
fn android_emu_pure_guards_args_readiness_and_parsers() {
    // Port 5037 and privileged ports are refused; 5038 is accepted.
    assert!(validate_adb_server_port(SHARED_ADB_PORT).is_err());
    assert!(validate_adb_server_port(80).is_err());
    assert_eq!(validate_adb_server_port(DEFAULT_ISOLATED_ADB_PORT).unwrap(), 5038);

    let env = isolated_adb_env(5038);
    assert!(env.iter().any(|(k, v)| k == "ADB_REJECT_KILL_SERVER" && v == "1"));
    assert!(env.iter().any(|(k, v)| k == "ADB_EMU" && v == "0"));
    assert!(env.iter().any(|(k, v)| k == "ANDROID_ADB_SERVER_PORT" && v == "5038"));

    // PID + argv verification.
    assert!(is_own_adb_server_cmdline(
        "/sdk/platform-tools/adb -P 5038 nodaemon server",
        5038
    ));
    assert!(!is_own_adb_server_cmdline(
        "/sdk/platform-tools/adb -P 5037 nodaemon server",
        5038
    ));
    assert!(!is_own_adb_server_cmdline("/usr/bin/python3 worker.py", 5038));

    // Launch args include WiFiPacketStream fix & crash-report isolation.
    let cfg = AndroidEmuConfig {
        gpu: "swiftshader_indirect".into(),
        cores: Some(4),
        ..AndroidEmuConfig::default()
    };
    let args = emulator_launch_args("Pixel_9_API_35", 5586, &cfg, Some("clean"));
    assert!(args.windows(2).any(|w| w == ["-feature", "-WiFiPacketStream"]));
    assert!(args.contains(&"-no-snapshot-save".to_string()));
    assert!(args.windows(2).any(|w| w == ["-crash-report-mode", "never"]));
    assert!(args.contains(&"-no-window".to_string()));
    assert!(args.windows(2).any(|w| w == ["-snapshot", "clean"]));
    assert!(args.windows(2).any(|w| w == ["-cores", "4"]));

    // Strict boot readiness requires all 3 gates.
    assert!(is_boot_ready(
        "1",
        "stopped",
        "package:/system/framework/framework-res.apk"
    ));
    assert!(is_boot_ready("1", "", "package:/system/framework/framework-res.apk"));
    assert!(!is_boot_ready(
        "0",
        "stopped",
        "package:/system/framework/framework-res.apk"
    ));
    assert!(!is_boot_ready(
        "1",
        "running",
        "package:/system/framework/framework-res.apk"
    ));
    assert!(!is_boot_ready(
        "1",
        "stopped",
        "Error: Could not access the Package Manager"
    ));

    // Fixtures.
    let avds = parse_avd_list(include_str!("../fixtures/avd_list.txt"));
    assert_eq!(avds, vec!["Pixel_9_API_35", "Tablet_API_34", "Excluded_AVD"]);
    let devs = parse_adb_devices_output(include_str!("../fixtures/adb_devices.txt"));
    assert_eq!(devs.len(), 4);

    let (model, api, tag) = parse_avd_config_ini(
        "hw.device.name=pixel_9\nimage.sysdir.1=system-images/android-35/google_apis_playstore/arm64-v8a/\n",
    );
    assert_eq!(model, "pixel_9");
    assert_eq!(api, "35");
    assert_eq!(tag.as_deref(), Some("google_apis_playstore"));
    assert_eq!(
        parse_avd_screen_size("hw.lcd.width=1080\nhw.lcd.height=2424\n").as_deref(),
        Some("1080x2424")
    );
    assert_eq!(parse_avd_screen_size("hw.lcd.width=1080\n"), None);

    // scan_system_images in tempdir.
    let sdk = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(sdk.path().join("system-images/android-35/google_apis/arm64-v8a")).unwrap();
    let tpls = scan_system_images(sdk.path(), "agent-1");
    assert_eq!(tpls.len(), 1);
    assert_eq!(tpls[0].id, "android-emu:35:google_apis:arm64-v8a");
}

#[tokio::test]
async fn android_emu_stop_adb_server_verifies_pid_cmdline() {
    let dir = tempfile::tempdir().unwrap();
    let rec = AdbServerRecord {
        pid: 42_424,
        port: 5038,
        started_at: BASE_TS,
    };
    let rec_path = dir.path().join("adb-server.json");
    std::fs::write(&rec_path, serde_json::to_string(&rec).unwrap()).unwrap();

    // Case 1: PID recycled by unrelated process -> MUST NOT run kill!
    let runner_wrong = Arc::new(FakeRunner::new());
    runner_wrong.push_result(Ok(CommandOutput::ok(b"/usr/bin/sleep 999\n".to_vec())));
    let cfg = AndroidEmuConfig {
        crash_db_dir: Some(dir.path().to_path_buf()),
        ..AndroidEmuConfig::default()
    };
    let emu_wrong = AndroidEmu::with_runner(cfg.clone(), runner_wrong.clone(), "agent-1".into());
    assert!(!emu_wrong.stop_adb_server().await.unwrap());
    assert_eq!(
        runner_wrong.recorded().len(),
        1,
        "must not call /bin/kill on recycled PID"
    );

    // Case 2: PID matches own adb server -> sends /bin/kill -TERM.
    std::fs::write(&rec_path, serde_json::to_string(&rec).unwrap()).unwrap();
    let runner_ok = Arc::new(FakeRunner::new());
    runner_ok.push_result(Ok(CommandOutput::ok(b"/sdk/adb -P 5038 nodaemon server\n".to_vec())));
    runner_ok.push_result(Ok(CommandOutput::ok(Vec::new())));
    let emu_ok = AndroidEmu::with_runner(cfg, runner_ok.clone(), "agent-1".into());
    assert!(emu_ok.stop_adb_server().await.unwrap());
    let cmds = runner_ok.recorded();
    assert_eq!(cmds.len(), 2);
    assert_eq!(cmds[1].program, "/bin/kill");
}

// ---------------- Physical Android & iOS drivers ----------------

#[tokio::test]
async fn physical_android_and_ios_clean_slate_teardown() {
    let props = parse_getprop(include_str!("../fixtures/getprop.txt"));
    assert_eq!(props.get("ro.product.model").map(String::as_str), Some("Pixel 9"));
    assert_eq!(
        parse_third_party_packages("package:com.example.b\npackage:com.example.a\n"),
        vec!["com.example.a", "com.example.b"]
    );
    assert_eq!(
        diff_installed_packages(&svec(&["com.example.a"]), &svec(&["com.example.a", "com.example.new"])),
        vec!["com.example.new"]
    );

    // Physical Android clean_apps_on_release via FakeRunner.
    let a_runner = Arc::new(FakeRunner::new());
    a_runner.push_result(Ok(CommandOutput::ok(
        include_bytes!("../fixtures/adb_devices.txt").to_vec(),
    ))); // scan devices
    a_runner.push_result(Ok(CommandOutput::ok(
        include_bytes!("../fixtures/getprop.txt").to_vec(),
    ))); // getprop
    a_runner.push_result(Ok(CommandOutput::ok(b"Physical size: 1080x2400\n".to_vec()))); // wm size
    a_runner.push_result(Ok(CommandOutput::ok(b"  level: 95\n".to_vec()))); // battery
    // prepare: stayon, wakeup, dismiss-keyguard, pm list packages -3
    a_runner.push_result(Ok(CommandOutput::ok(Vec::new())));
    a_runner.push_result(Ok(CommandOutput::ok(Vec::new())));
    a_runner.push_result(Ok(CommandOutput::ok(Vec::new())));
    a_runner.push_result(Ok(CommandOutput::ok(b"package:com.example.existing\n".to_vec())));
    // release: pm list packages -3, pm uninstall com.example.added, keyevent home, forward/reverse remove
    a_runner.push_result(Ok(CommandOutput::ok(
        b"package:com.example.existing\npackage:com.example.added\n".to_vec(),
    )));
    a_runner.push_result(Ok(CommandOutput::ok(b"Success\n".to_vec())));
    a_runner.push_result(Ok(CommandOutput::ok(Vec::new())));
    a_runner.push_result(Ok(CommandOutput::ok(Vec::new())));
    a_runner.push_result(Ok(CommandOutput::ok(Vec::new())));

    let android = Android::with_runner(
        AndroidConfig {
            clean_apps_on_release: true,
            ..AndroidConfig::default()
        },
        a_runner.clone(),
    );
    let scanned = android.scan().await;
    // Emulators & network devices skipped by default -> TESTANDROID01 (ready) & TESTANDROID02 (unauthorized).
    assert_eq!(scanned.len(), 2);
    assert_eq!(scanned[0].id, "android-TESTANDROID01");
    assert_eq!(scanned[0].state, DeviceState::Ready);
    assert_eq!(scanned[1].state, DeviceState::Unavailable);

    android.prepare(&scanned[0]).await.unwrap();
    android.release(&scanned[0]).await;
    assert!(
        a_runner
            .recorded()
            .iter()
            .any(|c| c.args.iter().any(|a| a.contains("pm uninstall com.example.added"))),
        "expected pm uninstall for newly installed package"
    );

    // Physical iOS devicectl fixtures + clean_apps_on_release.
    let cdevs = parse_devicectl_devices_json(include_bytes!("../fixtures/devicectl_list.json")).unwrap();
    assert_eq!(cdevs.len(), 3);
    let apps = parse_devicectl_apps_json(include_bytes!("../fixtures/devicectl_apps.json"));
    assert_eq!(apps, vec!["com.example.existing", "com.example.testapp"]);
    assert_eq!(
        diff_bundle_ids(&svec(&["com.example.existing"]), &apps),
        vec!["com.example.testapp"]
    );

    let i_runner = Arc::new(FakeRunner::new());
    i_runner.push_result(Ok(CommandOutput::ok(
        include_bytes!("../fixtures/devicectl_list.json").to_vec(),
    )));
    // prepare -> list_installed_apps (only existing)
    i_runner.push_result(Ok(CommandOutput::ok(
        br#"{"result":{"apps":[{"bundleIdentifier":"com.example.existing","internal":false}]}}"#.to_vec(),
    )));
    // release -> list_installed_apps (existing + testapp) -> uninstall testapp
    i_runner.push_result(Ok(CommandOutput::ok(
        include_bytes!("../fixtures/devicectl_apps.json").to_vec(),
    )));
    i_runner.push_result(Ok(CommandOutput::ok(Vec::new())));

    let ios = Ios::with_runner(
        IosConfig {
            enabled: true,
            real: true,
            vphone: false,
            clean_apps_on_release: true,
            ..IosConfig::default()
        },
        i_runner.clone(),
    );
    let ios_devs = ios.scan().await;
    assert_eq!(ios_devs.len(), 2);
    assert_eq!(ios_devs[0].state, DeviceState::Ready);
    assert_eq!(ios_devs[1].state, DeviceState::Unavailable);
    assert!(ios_devs[0].capabilities.screenshot);
    assert!(ios_devs[0].capabilities.mjpeg);
    assert!(ios_devs[0].capabilities.stream);

    ios.prepare(&ios_devs[0], "l-ios-1", "alice").await.unwrap();
    ios.release(&ios_devs[0], false).await;
    assert!(
        i_runner
            .recorded()
            .iter()
            .any(|c| c.args.iter().any(|a| a == "uninstall") && c.args.iter().any(|a| a == "com.example.testapp"))
    );
}

#[tokio::test]
async fn ios_real_device_screenshot_devicectl_fallback_and_errors() {
    use farm::agent::runner::{CommandRunner, CommandSpec};

    struct WriteDestRunner {
        payload: Vec<u8>,
        seen_dest: std::sync::Mutex<Option<std::path::PathBuf>>,
    }
    impl CommandRunner for WriteDestRunner {
        fn run<'a>(
            &'a self,
            spec: CommandSpec,
        ) -> std::pin::Pin<Box<dyn Future<Output = anyhow::Result<CommandOutput>> + Send + 'a>> {
            Box::pin(async move {
                assert_eq!(spec.program, "/usr/bin/xcrun");
                assert!(spec.args.windows(2).any(|w| w == ["capture", "screenshot"]));
                assert!(
                    spec.args
                        .windows(2)
                        .any(|w| w == ["--device", "00008130-000123456789001E"])
                );
                let dest = spec
                    .args
                    .windows(2)
                    .find_map(|w| (w[0] == "--destination").then(|| std::path::PathBuf::from(&w[1])))
                    .expect("--destination flag");
                std::fs::write(&dest, &self.payload)?;
                *self.seen_dest.lock().unwrap() = Some(dest);
                Ok(CommandOutput::ok(Vec::new()))
            })
        }
    }

    let dev = ios_real_device("00008130-000123456789001E", "iPhone 16 Pro", "18.5");
    let png = synthetic_png();

    // 1. Primary path: `xcrun devicectl device capture screenshot --device <udid> --destination <tmp.png>`
    //    writes a PNG file at `--destination`, returns bytes, and RAII guard deletes the temp file.
    let write_runner = Arc::new(WriteDestRunner {
        payload: png.clone(),
        seen_dest: std::sync::Mutex::new(None),
    });
    let ios_primary = Ios::with_runner(
        IosConfig {
            enabled: true,
            real: true,
            vphone: false,
            ..IosConfig::default()
        },
        write_runner.clone(),
    );
    let captured = ios_primary.screenshot(&dev).await.unwrap();
    assert_eq!(captured, png);
    let temp_path = write_runner.seen_dest.lock().unwrap().clone().unwrap();
    assert!(!temp_path.exists(), "RAII guard must delete temp screenshot file");

    // 2. Fallback path: when `devicectl` fails, falls back to `idevicescreenshot -u <udid> <tmp.png>`.
    let fb_runner = Arc::new(FakeRunner::new());
    fb_runner.push_result(Ok(CommandOutput {
        status: 1,
        stdout: Vec::new(),
        stderr: b"unknown subcommand 'capture'".to_vec(),
    }));
    fb_runner.push_result(Ok(CommandOutput::ok(png.clone())));
    let ios_fb = Ios::with_runner(
        IosConfig {
            enabled: true,
            real: true,
            vphone: false,
            ..IosConfig::default()
        },
        fb_runner.clone(),
    );
    let fb_shot = ios_fb.screenshot(&dev).await.unwrap();
    assert_eq!(fb_shot, png);
    let rec = fb_runner.recorded();
    assert_eq!(rec.len(), 2);
    assert_eq!(rec[0].program, "/usr/bin/xcrun");
    assert_eq!(rec[1].program, "idevicescreenshot");
    assert!(rec[1].args.windows(2).any(|w| w == ["-u", &dev.serial]));

    // 3. Both fail -> returns clear error including devicectl stderr.
    let err_runner = Arc::new(FakeRunner::new());
    err_runner.push_result(Ok(CommandOutput {
        status: 1,
        stdout: Vec::new(),
        stderr: b"device is locked".to_vec(),
    }));
    err_runner.push_result(Ok(CommandOutput {
        status: 1,
        stdout: Vec::new(),
        stderr: b"idevicescreenshot not found".to_vec(),
    }));
    let ios_err = Ios::with_runner(
        IosConfig {
            enabled: true,
            real: true,
            vphone: false,
            ..IosConfig::default()
        },
        err_runner,
    );
    let err_msg = format!("{:#}", ios_err.screenshot(&dev).await.unwrap_err());
    assert!(err_msg.contains("device is locked"), "got: {err_msg}");
}

// ---------------- Health: capacity, hysteresis, crash recovery ----------------

#[tokio::test]
async fn health_capacity_hysteresis_and_crash_recovery() {
    let host = HostResources {
        cpu_cores: 16,
        total_ram_bytes: 32 * 1024 * 1024 * 1024,
        available_ram_bytes: 20 * 1024 * 1024 * 1024,
        free_disk_bytes: 50 * 1024 * 1024 * 1024,
    };
    let cfg = CapacityConfig::default();
    let lim = compute_capacity(&cfg, host);
    assert_eq!(lim.ios_max_running, 8);
    assert_eq!(lim.android_max_running, 4);
    assert_eq!(lim.ram_budget_bytes, Some(28 * 1024 * 1024 * 1024));
    assert!(ram_for_device(&cfg, Platform::Ios, true) < ram_for_device(&cfg, Platform::Ios, false));
    assert!(fits_ram_budget(lim, 0, ram_for_device(&cfg, Platform::Android, false)));
    assert!(!is_under_disk_pressure(host.free_disk_bytes, cfg.disk_pressure_bytes));

    let fixed = compute_capacity(
        &CapacityConfig {
            strategy: CapacityStrategy::Fixed,
            max_running: Some(3),
            ..Default::default()
        },
        host,
    );
    assert_eq!(fixed.max_running, 3);
    assert!(fixed.ram_budget_bytes.is_none());

    // 60s hysteresis tracker.
    let mut tracker = MemoryPressureTracker::default();
    let healthy = MemorySample {
        total_bytes: 100,
        available_bytes: 50,
        level: Some(MemoryPressureLevel::Normal),
    };
    let critical = MemorySample {
        total_bytes: 100,
        available_bytes: 5,
        level: Some(MemoryPressureLevel::Critical),
    };
    assert_eq!(tracker.observe(healthy, 0), PressureStep::None);
    // Steps up immediately on Critical.
    assert_eq!(tracker.observe(critical, 10), PressureStep::NewDevicesPaused);
    // Still paused 59s after first healthy reading!
    assert_eq!(tracker.observe(healthy, 20), PressureStep::NewDevicesPaused);
    assert_eq!(tracker.observe(healthy, 79), PressureStep::NewDevicesPaused);
    // Clears at +60s continuous healthy readings.
    assert_eq!(tracker.observe(healthy, 80), PressureStep::None);

    // OS parsers + FakeRunner probes.
    assert_eq!(
        parse_macos_memory_pressure("The system has memory pressure.\nSystem-wide memory free percentage: 18%\nWarn"),
        (Some(MemoryPressureLevel::Warn), Some(18))
    );
    assert_eq!(
        parse_proc_meminfo("MemTotal: 16384 kB\nMemAvailable: 8192 kB\n"),
        Some((16384 * 1024, 8192 * 1024))
    );
    assert_eq!(
        parse_df_available_bytes(
            "Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/disk1 1000 200 800 20% /\n"
        ),
        Some(800 * 1024)
    );

    let runner = FakeRunner::new();
    runner.push_result(Ok(CommandOutput::ok(
        b"Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/disk1 1000 100 900 10% /\n".to_vec(),
    )));
    assert_eq!(free_disk_bytes(&runner, Path::new("/")).await, Some(900 * 1024));

    if cfg!(target_os = "macos") {
        let mrunner = FakeRunner::new();
        mrunner.push_result(Ok(CommandOutput::ok(b"16000000000\n".to_vec())));
        mrunner.push_result(Ok(CommandOutput::ok(
            b"System-wide memory free percentage: 40%\nNormal\n".to_vec(),
        )));
        let sample = sample_host_memory(&mrunner).await.unwrap();
        assert_eq!(sample.available_percent(), 40);
    }

    // Lease crash recovery: 2 consecutive Stopped -> Reboot 1, 2, 3 -> 4th escalates to DeviceLost.
    let mut lh = LeaseHealthTracker::default();
    assert_eq!(lh.observe("l-1", DeviceState::Stopped), HealthAction::None);
    assert_eq!(
        lh.observe("l-1", DeviceState::Stopped),
        HealthAction::Reboot { attempt: 1 }
    );
    assert_eq!(lh.observe("l-1", DeviceState::Stopped), HealthAction::None);
    assert_eq!(
        lh.observe("l-1", DeviceState::Stopped),
        HealthAction::Reboot { attempt: 2 }
    );
    assert_eq!(lh.observe("l-1", DeviceState::Stopped), HealthAction::None);
    assert_eq!(
        lh.observe("l-1", DeviceState::Stopped),
        HealthAction::Reboot { attempt: 3 }
    );
    assert_eq!(lh.observe("l-1", DeviceState::Stopped), HealthAction::None);
    assert_eq!(lh.observe("l-1", DeviceState::Stopped), HealthAction::DeviceLost);
    assert_eq!(lh.attempts("l-1"), 3);
    assert_eq!(lh.observe("l-1", DeviceState::Ready), HealthAction::None);
    assert_eq!(lh.attempts("l-1"), 0);
}

// ---------------- Media & Input framing ----------------

#[test]
fn stream_framing_and_android_input_translation() {
    let mut buf = encode_len_prefixed(b"frame1");
    buf.extend_from_slice(&encode_len_prefixed(b"frame2"));
    assert_eq!(take_len_prefixed(&mut buf), Some(b"frame1".to_vec()));
    assert_eq!(take_len_prefixed(&mut buf), Some(b"frame2".to_vec()));
    assert_eq!(take_len_prefixed(&mut buf), None);

    let v = encode_video_frame(TAG_SEED_JPEG, b"jpegbytes");
    assert_eq!(
        decode_video_frame(&v),
        Some((TAG_SEED_JPEG, b"jpegbytes".as_slice(), v.len()))
    );

    let srv = encode_server_frame(SERVER_ADMITTED, &json!({}));
    assert_eq!(srv[0], SERVER_ADMITTED);

    // Valid input frames.
    let touch = encode_server_frame(INPUT_TOUCH, &json!({ "type": "begin", "x": 0.5, "y": 0.5 }));
    assert_eq!(
        parse_input_frame(&touch),
        Some(InputEvent::Touch {
            kind: "begin".into(),
            x: 0.5,
            y: 0.5
        })
    );
    assert_eq!(
        parse_input_frame(&encode_server_frame(INPUT_BUTTON, &json!({ "button": "home" }))),
        Some(InputEvent::Button("home".into()))
    );
    assert_eq!(
        parse_input_frame(&encode_server_frame(INPUT_KEY, &json!({ "type": "down", "usage": 4 }))),
        Some(InputEvent::Key { down: true, usage: 4 })
    );
    assert_eq!(
        parse_input_frame(&encode_server_frame(
            INPUT_ORIENTATION,
            &json!({ "orientation": "landscape_left" })
        )),
        Some(InputEvent::Orientation("landscape_left".into()))
    );
    assert!(matches!(
        parse_input_frame(&encode_server_frame(
            INPUT_SCROLL,
            &json!({ "x": 0.5, "y": 0.5, "dx": 0.0, "dy": -1.0 })
        )),
        Some(InputEvent::Scroll { .. })
    ));

    // Invalid frames rejected cleanly.
    assert!(parse_input_frame(&[]).is_none());
    assert!(
        parse_input_frame(&encode_server_frame(
            INPUT_TOUCH,
            &json!({ "type": "begin", "x": 1.5, "y": 0.5 })
        ))
        .is_none()
    );
    assert!(parse_input_frame(&encode_server_frame(0xfe, &json!({}))).is_none());

    assert_eq!(hid_usage_to_android_keycode(4), Some("KEYCODE_A"));
    assert_eq!(hid_usage_to_android_keycode(40), Some("KEYCODE_ENTER"));
    assert_eq!(hid_usage_to_shifted_char(4), Some('A'));
    assert_eq!(hid_usage_to_shifted_char(31), Some('@'));
    assert_eq!(hid_usage_to_shifted_char(56), Some('?'));
    assert_eq!(
        parse_screen_dimensions(&android_device("S1", "Pixel", "15")),
        (1080, 2400)
    );
    let mut ipad = ios_sim_device(
        "22222222-2222-4222-8222-222222222222",
        "iPad Pro",
        "18.5",
        DeviceState::Ready,
    );
    assert_eq!(parse_screen_dimensions(&ipad), (1024, 1366));
    ipad.props.insert("screen".into(), "2048x2732".into());
    assert_eq!(parse_screen_dimensions(&ipad), (2048, 2732));

    let mut png_ihdr = b"\x89PNG\r\n\x1a\n".to_vec();
    png_ihdr.extend_from_slice(&13u32.to_be_bytes());
    png_ihdr.extend_from_slice(b"IHDR");
    png_ihdr.extend_from_slice(&1440u32.to_be_bytes());
    png_ihdr.extend_from_slice(&3200u32.to_be_bytes());
    assert_eq!(parse_image_dimensions(&png_ihdr), Some((1440, 3200)));

    let mut state = AndroidInputState::default();
    assert_eq!(
        translate_android_input(
            &InputEvent::Touch {
                kind: "begin".into(),
                x: 0.5,
                y: 0.5
            },
            1000,
            2000,
            &mut state
        ),
        None
    );
    assert_eq!(
        translate_android_input(
            &InputEvent::Touch {
                kind: "end".into(),
                x: 0.5,
                y: 0.5
            },
            1000,
            2000,
            &mut state
        ),
        Some("input tap 500 1000".into())
    );
    // Drag translates to swipe.
    let _ = translate_android_input(
        &InputEvent::Touch {
            kind: "begin".into(),
            x: 0.1,
            y: 0.1,
        },
        1000,
        2000,
        &mut state,
    );
    assert_eq!(
        translate_android_input(
            &InputEvent::Touch {
                kind: "end".into(),
                x: 0.9,
                y: 0.9
            },
            1000,
            2000,
            &mut state
        ),
        Some("input swipe 100 200 900 1800 150".into())
    );
    assert_eq!(
        translate_android_input(&InputEvent::Button("back".into()), 1000, 2000, &mut state),
        Some("input keyevent KEYCODE_BACK".into())
    );

    // Orientation translates to accelerometer_rotation=0 + user_rotation 0..3.
    for (ori, rot) in [
        ("portrait", 0),
        ("landscape_left", 1),
        ("portrait_upside_down", 2),
        ("landscape_right", 3),
    ] {
        assert_eq!(
            translate_android_input(&InputEvent::Orientation(ori.into()), 1000, 2000, &mut state),
            Some(format!(
                "settings put system accelerometer_rotation 0 && settings put system user_rotation {rot}"
            ))
        );
    }

    // Shift tracking (left 0xe1 and right 0xe5) emits shifted text and falls back to keycode for non-char keys.
    assert_eq!(
        translate_android_input(
            &InputEvent::Key {
                down: true,
                usage: HID_LEFT_SHIFT
            },
            1000,
            2000,
            &mut state
        ),
        None
    );
    assert!(state.shift_held());
    assert_eq!(
        translate_android_input(&InputEvent::Key { down: true, usage: 4 }, 1000, 2000, &mut state),
        Some("input text 'A'".into())
    );
    assert_eq!(
        translate_android_input(&InputEvent::Key { down: true, usage: 30 }, 1000, 2000, &mut state),
        Some("input text '!'".into())
    );
    // Holding right shift too and releasing left shift keeps shift active until both are up.
    assert_eq!(
        translate_android_input(
            &InputEvent::Key {
                down: true,
                usage: HID_RIGHT_SHIFT
            },
            1000,
            2000,
            &mut state
        ),
        None
    );
    assert_eq!(
        translate_android_input(
            &InputEvent::Key {
                down: false,
                usage: HID_LEFT_SHIFT
            },
            1000,
            2000,
            &mut state
        ),
        None
    );
    assert!(state.shift_held());
    assert_eq!(
        translate_android_input(&InputEvent::Key { down: true, usage: 40 }, 1000, 2000, &mut state),
        Some("input keyevent KEYCODE_ENTER".into())
    );
    assert_eq!(
        translate_android_input(
            &InputEvent::Key {
                down: false,
                usage: HID_RIGHT_SHIFT
            },
            1000,
            2000,
            &mut state
        ),
        None
    );
    assert!(!state.shift_held());
    assert_eq!(
        translate_android_input(&InputEvent::Key { down: true, usage: 4 }, 1000, 2000, &mut state),
        Some("input keyevent KEYCODE_A".into())
    );
}

// ---------------- Guarded passthrough security matrix ----------------

const TEST_UDID: &str = "11111111-1111-4111-8111-111111111111";
const OTHER_UDID: &str = "22222222-2222-4222-8222-222222222222";

#[rstest]
#[case(&["install", "/tmp/App.app"], true)]
#[case(&["launch", "--console", "com.example.app"], true)]
#[case(&["openurl", "https://example.com"], true)]
#[case(&["terminate", TEST_UDID, "com.example.app"], true)]
#[case(&["--set", "/evil", "boot"], false)]
#[case(&["--profiles=/evil", "boot"], false)]
#[case(&["create", "Rogue", "iPhone-16"], false)]
#[case(&["delete", "all"], false)]
#[case(&["erase", "all"], false)]
#[case(&["list"], false)]
#[case(&["shutdown", "all"], false)]
#[case(&["boot", "booted"], false)]
#[case(&["install", OTHER_UDID, "/tmp/App.app"], false)]
#[case(&["launch", "--", "all"], false)]
fn passthrough_simctl_security_matrix(#[case] args: &[&str], #[case] allowed: bool) {
    let res = build_simctl_args(TEST_UDID, Some("/tmp/farm/set"), &svec(args));
    assert_eq!(res.is_ok(), allowed, "simctl args {args:?} -> {res:?}");
    if let Ok(out) = res {
        assert_eq!(&out[0..2], &["--set", "/tmp/farm/set"]);
        assert!(out.iter().any(|a| a == TEST_UDID));
    }
}

#[rstest]
#[case(&["shell", "getprop", "ro.build.version.release"], true)]
#[case(&["install", "-r", "app.apk"], true)]
#[case(&["emu", "avd", "snapshot", "load", "clean"], true)]
#[case(&["-s", "OTHER", "shell", "id"], false)]
#[case(&["-P", "5037", "shell", "id"], false)]
#[case(&["--serial=OTHER", "shell", "id"], false)]
#[case(&["kill-server"], false)]
#[case(&["start-server"], false)]
#[case(&["connect", "192.0.2.1:5555"], false)]
#[case(&["devices"], false)]
#[case(&["root"], false)]
#[case(&["emu", "kill"], false)]
#[case(&["emu", "avd", "snapshot", "save", "evil"], false)]
#[case(&["emu", "avd", "snapshot", "delete", "clean"], false)]
fn passthrough_adb_security_matrix(#[case] args: &[&str], #[case] allowed: bool) {
    let res = build_adb_args("TESTANDROID01", Some(5038), &svec(args));
    assert_eq!(res.is_ok(), allowed, "adb args {args:?} -> {res:?}");
    if let Ok(out) = res {
        assert_eq!(&out[0..4], &["-P", "5038", "-s", "TESTANDROID01"]);
    }
}

// ---------------- doctor, setup, local, mcp ----------------

#[tokio::test]
async fn doctor_setup_local_and_mcp_unit_flows() {
    // 1. Doctor parsers + run_doctor with FakeRunner & temp LocalPaths.
    assert_eq!(
        parse_df_avail_kib("Filesystem 1024-blocks Used Available Capacity\n/dev/disk1 100 10 90 10%\n"),
        Some(90)
    );
    assert_eq!(
        parse_fseventsd_rss_kib(
            "102400 /usr/sbin/syslogd\n3145728 /System/Library/Frameworks/CoreServices.framework/fseventsd\n"
        ),
        Some(3_145_728)
    );

    let tmp = tempfile::tempdir().unwrap();
    let paths = paths_for_root(tmp.path().join("farm"));
    std::fs::create_dir_all(&paths.seeds_dir).unwrap();
    std::fs::write(&paths.pid_file, "999999\n").unwrap(); // stale PID
    std::fs::create_dir_all(paths.seeds_dir.join("orphan-123")).unwrap();

    let dr = FakeRunner::new();
    // Queue default ok responses for doctor subprocess probes (adb, emulator, simctl, devicectl, agent-device, pgrep, ps, df).
    for _ in 0..10 {
        dr.push_result(Ok(CommandOutput::ok(b"ok\n".to_vec())));
    }
    let report = run_doctor(&dr, &paths, false, false).await.unwrap();
    assert!(
        report
            .checks
            .iter()
            .any(|c| c.name == "local-daemon" && c.status == CheckStatus::Warn)
    );
    assert!(
        report
            .checks
            .iter()
            .any(|c| c.name == "orphans" && c.status == CheckStatus::Warn)
    );

    // --fix --purge-orphans cleans stale PID & orphan dir.
    let dr2 = FakeRunner::new();
    for _ in 0..10 {
        dr2.push_result(Ok(CommandOutput::ok(b"ok\n".to_vec())));
    }
    let fixed = run_doctor(&dr2, &paths, true, true).await.unwrap();
    assert!(!paths.pid_file.exists());
    assert_eq!(fixed.purged.len(), 1);

    // 2. Setup dry-run vs real MCP config write in tempdir (no SKILL.md files written).
    assert!(mcp_instructions().contains("farm"));
    assert!(mcp_instructions().len() < 400);

    let fake_home = tempfile::tempdir().unwrap();
    let dry = run_setup_in(fake_home.path(), &[], true).unwrap();
    assert_eq!(dry.len(), 4);
    assert!(dry.iter().all(|r| !r.written && r.dry_run));

    let real = run_setup_in(fake_home.path(), &[SetupTarget::Onicode, SetupTarget::Codex], false).unwrap();
    assert_eq!(real.len(), 2);
    assert!(Path::new(&real[0].mcp_config_path).is_file());
    assert!(Path::new(&real[1].mcp_config_path).is_file());
    assert!(!fake_home.path().join(".onicode/skills/farm/SKILL.md").exists());
    assert!(!fake_home.path().join(".codex/skills/farm/SKILL.md").exists());

    // 3. Local service templates, baselines, staleness, nuke.
    let plist = render_launchd_plist(Path::new("/usr/local/bin/farm"), &paths);
    assert!(plist.contains("io.aislopware.farm.local"));
    let unit = render_systemd_unit(Path::new("/usr/local/bin/farm"), &paths);
    assert!(unit.contains("daemon serve --data-dir"));

    assert!(validate_baseline_name("logged-in_v1.0").is_ok());
    assert!(validate_baseline_name("../escape").is_err());
    assert!(validate_baseline_name("").is_err());

    let saved = save_baseline(&paths, "clean-ios", Platform::Ios, "ios-sim-1", "iPhone 16", "18.5")
        .await
        .unwrap();
    assert_eq!(saved.name, "clean-ios");
    let mut listed = list_baselines(&paths).await.unwrap();
    assert_eq!(listed.len(), 1);
    mark_stale_baselines(&mut listed, &svec(&["19.0"]), &[]);
    assert!(listed[0].stale);
    assert!(remove_baseline(&paths, "clean-ios").await.unwrap());
    assert!(!remove_baseline(&paths, "clean-ios").await.unwrap());

    std::fs::write(&paths.log_file, "line1\nline2\n").unwrap();
    let nuke_rep = nuke(&paths, false, None).await.unwrap();
    assert_ne!(nuke_rep.removed_paths.len(), 0);

    // 4. Pure MCP JSON-RPC handler (no network needed for protocol & validation paths).
    let client = FarmClient::new("http://127.0.0.1:1", None).unwrap();
    let mut mcp = McpState::with_runner(client, Arc::new(FakeRunner::new()));

    assert!(handle_rpc(&mut mcp, "   ").await.is_none());
    assert!(
        handle_rpc(&mut mcp, r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
            .await
            .is_none()
    );
    let parse_err = handle_rpc(&mut mcp, "not json").await.unwrap();
    assert_eq!(parse_err["error"]["code"], -32700);
    let arr_err = handle_rpc(&mut mcp, "[]").await.unwrap();
    assert_eq!(arr_err["error"]["code"], -32600);

    let init = handle_rpc(
        &mut mcp,
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
    )
    .await
    .unwrap();
    assert_eq!(init["result"]["serverInfo"]["name"], "farm");

    let ping = handle_rpc(&mut mcp, r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#)
        .await
        .unwrap();
    assert!(ping.get("result").is_some());

    let tools = handle_rpc(&mut mcp, r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#)
        .await
        .unwrap();
    let tool_arr = tools["result"]["tools"].as_array().unwrap();
    assert_eq!(tool_arr.len(), 6);
    assert!(
        tool_arr
            .iter()
            .all(|t| t.get("annotations").is_some() && t.get("outputSchema").is_none())
    );

    let res_list = handle_rpc(&mut mcp, r#"{"jsonrpc":"2.0","id":4,"method":"resources/list"}"#)
        .await
        .unwrap();
    assert_eq!(res_list["error"]["code"], -32601);

    let prompt_list = handle_rpc(&mut mcp, r#"{"jsonrpc":"2.0","id":41,"method":"prompts/list"}"#)
        .await
        .unwrap();
    assert_eq!(prompt_list["error"]["code"], -32601);

    // 5. Codex TOML snippet + doctor hub agent drift summary.
    let codex_toml = mcp_snippet_text_for(SetupTarget::Codex);
    assert!(codex_toml.contains("[mcp_servers.farm]"));
    let drift_status = StatusView {
        version: "0.3.0".into(),
        agents: vec![AgentStatus {
            id: "old-host".into(),
            hostname: "old-host".into(),
            version: Some("0.3.0".into()),
            agent_device_version: Some("0.21.44".into()),
            capabilities: DeviceCapabilities::default(),
            drained: false,
            drain_note: None,
        }],
        queue: 0,
        victorialogs: None,
    };
    assert_eq!(summarize_hub_agents(&drift_status).status, CheckStatus::Warn);

    let res_read = handle_rpc(
        &mut mcp,
        r#"{"jsonrpc":"2.0","id":5,"method":"resources/read","params":{"uri":"farm://instructions"}}"#,
    )
    .await
    .unwrap();
    assert_eq!(res_read["error"]["code"], -32601);

    let unk_tool = handle_rpc(
        &mut mcp,
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"does_not_exist","arguments":{}}}"#,
    )
    .await
    .unwrap();
    assert_eq!(unk_tool["result"]["isError"], true);

    let unk_method = handle_rpc(&mut mcp, r#"{"jsonrpc":"2.0","id":8,"method":"nope"}"#)
        .await
        .unwrap();
    assert_eq!(unk_method["error"]["code"], -32601);

    // Silence unused imports if helper only needed for typing.
    let _ = (ios_sim_device, ios_real_device);
}

#[rstest]
#[case(&["snapshot", "--json"], true)]
#[case(&["tap", "120", "340"], true)]
#[case(&["type", "--", "--serial", "literal"], true)]
#[case(&[], false)]
#[case(&["connect", "proxy"], false)]
#[case(&["disconnect"], false)]
#[case(&["daemon", "stop"], false)]
#[case(&["proxy"], false)]
#[case(&["serve"], false)]
#[case(&["doctor"], false)]
#[case(&["setup"], false)]
#[case(&["upgrade"], false)]
#[case(&["snapshot", "--daemon-base-url", "http://evil"], false)]
#[case(&["snapshot", "--daemon-auth-token=secret"], false)]
#[case(&["snapshot", "--session", "other"], false)]
#[case(&["snapshot", "--state-dir", "/tmp/evil"], false)]
#[case(&["snapshot", "--udid", "OTHER"], false)]
#[case(&["snapshot", "--serial", "OTHER"], false)]
#[case(&["snapshot", "--device", "OTHER"], false)]
#[case(&["snapshot", "--ios-simulator-device-set", "/tmp/other"], false)]
#[case(&["snapshot", "--platform", "macos"], false)]
#[case(&["snapshot", "-s", "OTHER"], false)]
#[case(&["snapshot", "-u", "OTHER"], false)]
fn passthrough_ad_security_matrix(#[case] args: &[&str], #[case] allowed: bool) {
    let res = build_ad_args("l-99", "/tmp/farm-ad-l-99", &svec(args));
    assert_eq!(res.is_ok(), allowed, "args={args:?}, res={res:?}");
    if let Ok(built) = res {
        assert_eq!(built[0], "--session");
        assert_eq!(built[1], "farm-l-99");
        assert_eq!(built[2], "--state-dir");
        assert_eq!(built[3], "/tmp/farm-ad-l-99");
    }
}

#![no_main]
//! Safe `simctl` and `adb` passthrough argument builders: arbitrary user arguments must never
//! panic and must never smuggle blocked flags, blocked subcommands, or foreign device selectors.

use arbitrary::Arbitrary;
use farm::passthrough::{build_ad_args, build_adb_args, build_simctl_args};
use libfuzzer_sys::fuzz_target;

const LEASED_UDID: &str = "11111111-2222-3333-4444-555555555555";
const LEASED_SERIAL: &str = "EMU-LEASED-5586";
const LEASED_ID: &str = "lease-fuzz-1";
const AD_STATE_DIR: &str = "/tmp/farm-ad-fuzz";

const AD_BLOCKED: &[&str] = &[
    "connect",
    "disconnect",
    "daemon",
    "proxy",
    "serve",
    "doctor",
    "setup",
    "upgrade",
];

const AD_BLOCKED_FLAGS: &[&str] = &[
    "--daemon-base-url",
    "--daemon-auth-token",
    "--session",
    "--state-dir",
    "--udid",
    "--serial",
    "--device",
    "--ios-simulator-device-set",
    "--platform",
    "-s",
    "-u",
];

const SIMCTL_BLOCKED: &[&str] = &[
    "create",
    "clone",
    "delete",
    "erase",
    "pair",
    "unpair",
    "pair_activate",
    "runtime",
    "upgrade",
    "list",
];

const ADB_BLOCKED: &[&str] = &[
    "kill-server",
    "start-server",
    "disconnect",
    "connect",
    "reconnect",
    "usb",
    "tcpip",
    "root",
    "unroot",
    "devices",
    "track-devices",
    "mdns",
    "pair",
    "keygen",
    "sideload",
];

const EMU_SNAP_BLOCKED: &[&str] = &["save", "delete", "del", "pull", "push"];

fn is_uuid_36(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 36
        && b.iter().enumerate().all(|(i, c)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                *c == b'-'
            } else {
                c.is_ascii_hexdigit()
            }
        })
}

#[derive(Debug, Arbitrary)]
struct PassthroughFuzzInput {
    use_device_set: bool,
    sim_args: Vec<String>,
    adb_port: Option<u16>,
    adb_args: Vec<String>,
    ad_args: Vec<String>,
    arbitrary_udid: String,
    arbitrary_serial: String,
}

fuzz_target!(|input: PassthroughFuzzInput| {
    let device_set = input.use_device_set.then_some("/tmp/farm-test-set");

    if let Ok(args) = build_simctl_args(LEASED_UDID, device_set, &input.sim_args) {
        let sub_idx = if device_set.is_some() {
            assert_eq!(args.first().map(String::as_str), Some("--set"));
            assert_eq!(args.get(1).map(String::as_str), device_set);
            2
        } else {
            0
        };
        let subcmd = args
            .get(sub_idx)
            .expect("simctl output contains subcommand")
            .to_ascii_lowercase();
        assert!(!subcmd.starts_with('-'));
        assert!(!SIMCTL_BLOCKED.contains(&subcmd.as_str()));

        for arg in &args[sub_idx..] {
            assert!(arg != "--set" && !arg.starts_with("--set="));
            if is_uuid_36(arg) {
                assert!(arg.eq_ignore_ascii_case(LEASED_UDID));
            }
        }
        assert!(args[sub_idx..].iter().any(|a| a == LEASED_UDID));

        if matches!(subcmd.as_str(), "boot" | "shutdown") {
            for arg in &args[sub_idx + 1..] {
                assert!(!arg.eq_ignore_ascii_case("all"));
                assert!(!arg.eq_ignore_ascii_case("booted"));
            }
        }
    }

    if let Ok(args) = build_adb_args(LEASED_SERIAL, input.adb_port, &input.adb_args) {
        let sub_idx = if let Some(port) = input.adb_port {
            assert_eq!(args.first().map(String::as_str), Some("-P"));
            assert_eq!(args.get(1).map(String::as_str), Some(port.to_string().as_str()));
            assert_eq!(args.get(2).map(String::as_str), Some("-s"));
            assert_eq!(args.get(3).map(String::as_str), Some(LEASED_SERIAL));
            4
        } else {
            assert_eq!(args.first().map(String::as_str), Some("-s"));
            assert_eq!(args.get(1).map(String::as_str), Some(LEASED_SERIAL));
            2
        };
        let subcmd = args
            .get(sub_idx)
            .expect("adb output contains subcommand")
            .to_ascii_lowercase();
        assert!(!subcmd.starts_with('-'));
        assert!(!ADB_BLOCKED.contains(&subcmd.as_str()));

        if subcmd == "emu" {
            if let Some(sub1) = args.get(sub_idx + 1) {
                assert!(!sub1.eq_ignore_ascii_case("kill"));
                if sub1.eq_ignore_ascii_case("avd")
                    && args
                        .get(sub_idx + 2)
                        .is_some_and(|s| s.eq_ignore_ascii_case("snapshot"))
                    && let Some(verb) = args.get(sub_idx + 3)
                {
                    assert!(!EMU_SNAP_BLOCKED.contains(&verb.to_ascii_lowercase().as_str()));
                }
            }
        }
    }

    if let Ok(args) = build_ad_args(LEASED_ID, AD_STATE_DIR, &input.ad_args) {
        assert_eq!(args.first().map(String::as_str), Some("--session"));
        assert_eq!(args.get(1).map(String::as_str), Some("farm-lease-fuzz-1"));
        assert_eq!(args.get(2).map(String::as_str), Some("--state-dir"));
        assert_eq!(args.get(3).map(String::as_str), Some(AD_STATE_DIR));
        let subcmd = args
            .get(4)
            .expect("ad output contains subcommand")
            .to_ascii_lowercase();
        assert!(!subcmd.starts_with('-'));
        assert!(!AD_BLOCKED.contains(&subcmd.as_str()));
        for arg in &args[5..] {
            if arg == "--" {
                break;
            }
            let low = arg.to_ascii_lowercase();
            for blocked in AD_BLOCKED_FLAGS {
                assert_ne!(low, *blocked);
                assert!(!low.starts_with(&format!("{blocked}=")));
            }
        }
    }

    // Exercise arbitrary selector validation paths too (must never panic).
    let _ = build_simctl_args(&input.arbitrary_udid, None, &input.sim_args);
    let _ = build_adb_args(&input.arbitrary_serial, input.adb_port, &input.adb_args);
    let _ = build_ad_args(&input.arbitrary_udid, &input.arbitrary_serial, &input.ad_args);
});

#![no_main]
//! agent-device RPC bodies and `/upload/preflight` responses come from lease holders / proxies:
//! pinning and URL rewriting must never panic, pinning must be idempotent, and every `flags`
//! object must be strictly pinned to the leased device.

use arbitrary::Arbitrary;
use farm::hub::adpolicy::{Pin, pin_rpc};
use farm::hub::streams::rewrite_preflight_upload_url;
use farm::proto::Platform;
use libfuzzer_sys::fuzz_target;
use serde_json::Value;

#[derive(Debug, Arbitrary)]
struct AdPinFuzzInput {
    is_android: bool,
    has_id: bool,
    rpc_body: Vec<u8>,
    preflight_body: Vec<u8>,
    public_base: String,
    mount_prefix: String,
}

fn assert_all_flags_pinned(val: &Value, pin: &Pin) {
    match val {
        Value::Object(map) => {
            if let Some(Value::Object(flags)) = map.get("flags") {
                assert_eq!(
                    flags.get("platform").and_then(Value::as_str),
                    Some(pin.platform.as_str())
                );
                assert_eq!(flags.get("target").and_then(Value::as_str), Some("mobile"));
                assert!(!flags.contains_key("iosSimulatorDeviceSet"));
                match (pin.platform, &pin.udid_or_serial) {
                    (Platform::Ios, Some(u)) => {
                        assert_eq!(flags.get("udid").and_then(Value::as_str), Some(u.as_str()));
                        assert!(!flags.contains_key("serial"));
                        assert!(!flags.contains_key("device"));
                    }
                    (Platform::Android, Some(s)) => {
                        assert_eq!(flags.get("serial").and_then(Value::as_str), Some(s.as_str()));
                        assert_eq!(
                            flags.get("androidDeviceAllowlist").and_then(Value::as_str),
                            Some(s.as_str())
                        );
                        assert!(!flags.contains_key("udid"));
                        assert!(!flags.contains_key("device"));
                    }
                    (_, None) => {
                        assert_eq!(flags.get("device").and_then(Value::as_str), Some(pin.name.as_str()));
                    }
                }
            }
            for (k, child) in map {
                if k != "flags" {
                    assert_all_flags_pinned(child, pin);
                }
            }
        }
        Value::Array(arr) => {
            for item in arr {
                assert_all_flags_pinned(item, pin);
            }
        }
        _ => {}
    }
}

fuzz_target!(|input: AdPinFuzzInput| {
    let platform = if input.is_android {
        Platform::Android
    } else {
        Platform::Ios
    };
    let pin = Pin {
        platform,
        udid_or_serial: input.has_id.then(|| {
            if input.is_android {
                "SERIAL-LEASED-01".to_string()
            } else {
                "11111111-2222-3333-4444-555555555555".to_string()
            }
        }),
        name: "device-leased-01".to_string(),
        ios_simulator_device_set: None,
    };

    if let Ok(out) = pin_rpc(&input.rpc_body, &pin) {
        let again = pin_rpc(&out, &pin).expect("pinned output must stay acceptable");
        let a: Value = serde_json::from_slice(&out).expect("pinned output is valid JSON");
        let b: Value = serde_json::from_slice(&again).expect("re-pinned output is valid JSON");
        assert_eq!(a, b);
        let method = a.get("method").and_then(Value::as_str);
        assert!(matches!(method, Some("agent_device.command" | "agent-device.command")));
        if let Some(params) = a.get("params") {
            assert_all_flags_pinned(params, &pin);
        }
    }

    let rewritten = rewrite_preflight_upload_url(&input.preflight_body, &input.public_base, &input.mount_prefix);
    if serde_json::from_slice::<Value>(&input.preflight_body).is_ok() {
        assert!(serde_json::from_slice::<Value>(&rewritten).is_ok());
    }
});

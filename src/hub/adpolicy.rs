//! What a lease's agent-device proxy may be asked to do.
//!
//! One agent-device daemon on a host can drive every device that host sees (vphones, physical
//! phones, simulators, even the host desktop with `--platform macos`). The proxy token only
//! proves the caller holds *a* lease, so the hub rewrites every RPC to target the leased device
//! and nothing else.

use crate::proto::Platform;
use serde_json::{Map, Value};

/// The device a lease's RPCs are pinned to.
#[derive(Debug, Clone)]
pub struct Pin {
    pub platform: Platform,
    /// iOS UDID or Android serial, when known.
    pub udid_or_serial: Option<String>,
    /// Device name (e.g. vphone machine name), used when there is no UDID.
    pub name: String,
    /// Optional CoreSimulator device set path (`simctl_device_set`) for isolated iOS Simulators.
    pub ios_simulator_device_set: Option<String>,
}

/// Flags that select a device or widen the set of devices a command may touch.
const TARGETING: [&str; 7] = [
    "platform",
    "target",
    "device",
    "udid",
    "serial",
    "iosSimulatorDeviceSet",
    "androidDeviceAllowlist",
];

fn pin_flags(flags: &mut Map<String, Value>, pin: &Pin) {
    for k in TARGETING {
        flags.remove(k);
    }
    flags.insert("platform".into(), Value::String(pin.platform.as_str().into()));
    flags.insert("target".into(), Value::String("mobile".into()));
    match (pin.platform, &pin.udid_or_serial) {
        (Platform::Ios, Some(u)) => {
            flags.insert("udid".into(), Value::String(u.clone()));
        }
        (Platform::Android, Some(s)) => {
            flags.insert("serial".into(), Value::String(s.clone()));
            flags.insert("androidDeviceAllowlist".into(), Value::String(s.clone()));
        }
        (_, None) => {
            flags.insert("device".into(), Value::String(pin.name.clone()));
        }
    }
    if pin.platform == Platform::Ios
        && let Some(set) = pin
            .ios_simulator_device_set
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        flags.insert("iosSimulatorDeviceSet".into(), Value::String(set.to_string()));
    }
}

/// Pin every `flags` object anywhere in the request (batch steps carry their own).
fn walk(v: &mut Value, pin: &Pin) {
    match v {
        Value::Object(m) => {
            if let Some(Value::Object(f)) = m.get_mut("flags") {
                pin_flags(f, pin);
            }
            for (k, child) in m.iter_mut() {
                if k != "flags" {
                    walk(child, pin);
                }
            }
        }
        Value::Array(a) => a.iter_mut().for_each(|x| walk(x, pin)),
        _ => {}
    }
}

/// Rewrite a JSON-RPC body for the proxy. Errors are refusals, with the reason.
pub fn pin_rpc(body: &[u8], pin: &Pin) -> Result<Vec<u8>, String> {
    let mut v: Value = serde_json::from_slice(body).map_err(|e| format!("bad JSON-RPC body: {e}"))?;
    let obj = v.as_object_mut().ok_or("JSON-RPC body must be an object")?;
    match obj.get("method").and_then(Value::as_str) {
        Some("agent_device.command" | "agent-device.command") => {}
        Some(m) => return Err(format!("method {m} is not allowed through a farm lease")),
        None => return Err("JSON-RPC body has no method".into()),
    }
    let params = obj.entry("params").or_insert_with(|| Value::Object(Map::new()));
    let p = params.as_object_mut().ok_or("params must be an object")?;
    if !matches!(p.get("flags"), Some(Value::Object(_))) {
        p.insert("flags".into(), Value::Object(Map::new()));
    }
    walk(params, pin);
    serde_json::to_vec(&v).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn pin_rpc_reinjects_isolated_ios_simulator_device_set_and_strips_hostile_value() {
        let pin = Pin {
            platform: Platform::Ios,
            udid_or_serial: Some("11111111-1111-4111-8111-111111111111".into()),
            name: "iPhone 16".into(),
            ios_simulator_device_set: Some("/var/lib/farm/ios/devices".into()),
        };
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "agent_device.command",
            "params": {
                "command": "batch",
                "flags": {
                    "platform": "macos",
                    "iosSimulatorDeviceSet": "/evil/path",
                    "udid": "OTHER"
                },
                "steps": [
                    { "command": "tap", "flags": { "iosSimulatorDeviceSet": "/other/evil" } }
                ]
            }
        });
        let out: Value = serde_json::from_slice(&pin_rpc(&serde_json::to_vec(&body).unwrap(), &pin).unwrap()).unwrap();
        assert_eq!(out["params"]["flags"]["platform"], "ios");
        assert_eq!(out["params"]["flags"]["udid"], "11111111-1111-4111-8111-111111111111");
        assert_eq!(
            out["params"]["flags"]["iosSimulatorDeviceSet"],
            "/var/lib/farm/ios/devices"
        );
        assert_eq!(
            out["params"]["steps"][0]["flags"]["iosSimulatorDeviceSet"],
            "/var/lib/farm/ios/devices"
        );

        // When no device set is configured, caller-supplied iosSimulatorDeviceSet must stay stripped.
        let default_set_pin = Pin {
            ios_simulator_device_set: None,
            ..pin
        };
        let out2: Value =
            serde_json::from_slice(&pin_rpc(&serde_json::to_vec(&body).unwrap(), &default_set_pin).unwrap()).unwrap();
        assert!(out2["params"]["flags"].get("iosSimulatorDeviceSet").is_none());
        assert!(
            out2["params"]["steps"][0]["flags"]
                .get("iosSimulatorDeviceSet")
                .is_none()
        );
    }

    #[test]
    fn pin_rpc_pins_vphone_without_udid_by_device_name() {
        let pin = Pin {
            platform: Platform::Ios,
            udid_or_serial: None,
            name: "vm-ios-01".into(),
            ios_simulator_device_set: None,
        };
        let body = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "agent_device.command",
            "params": { "command": "snapshot", "flags": { "udid": "HOSTILE" } }
        });
        let out: Value = serde_json::from_slice(&pin_rpc(&serde_json::to_vec(&body).unwrap(), &pin).unwrap()).unwrap();
        assert_eq!(out["params"]["flags"]["platform"], "ios");
        assert_eq!(out["params"]["flags"]["device"], "vm-ios-01");
        assert!(out["params"]["flags"].get("udid").is_none());
    }
}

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

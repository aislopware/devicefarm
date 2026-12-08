#![no_main]
//! Messages from agents, hub events, and API bodies are untrusted JSON: parsing must never panic,
//! and anything that deserializes must survive a JSON round trip unchanged.

use farm::proto::{
    AgentMsg, ApiErrorBody, AuditEntry, CatalogView, DeviceInfo, DeviceView, HandoverResponse, HubEvent, HubMsg,
    IdentityView, LeaseOptions, LeaseRequest, LeaseView, QueueView, ReleaseRunResponse, StatusView, StreamKind, Usage,
    WhoAmI,
};
use libfuzzer_sys::fuzz_target;
use serde_json::Value;

fn roundtrip<T: serde::de::DeserializeOwned + serde::Serialize>(data: &[u8]) {
    if let Ok(v) = serde_json::from_slice::<T>(data) {
        let once = serde_json::to_value(&v).expect("serialize deserialized DTO");
        let again: T = serde_json::from_value(once.clone()).expect("re-deserialize serialized DTO");
        assert_eq!(once, serde_json::to_value(&again).expect("re-serialize DTO"));
    }
}

fuzz_target!(|data: &[u8]| {
    roundtrip::<AgentMsg>(data);
    roundtrip::<HubMsg>(data);
    roundtrip::<StreamKind>(data);
    roundtrip::<LeaseRequest>(data);
    roundtrip::<LeaseOptions>(data);
    roundtrip::<DeviceInfo>(data);
    roundtrip::<DeviceView>(data);
    roundtrip::<LeaseView>(data);
    roundtrip::<CatalogView>(data);
    roundtrip::<QueueView>(data);
    roundtrip::<HubEvent>(data);
    roundtrip::<HandoverResponse>(data);
    roundtrip::<ReleaseRunResponse>(data);
    roundtrip::<IdentityView>(data);
    roundtrip::<StatusView>(data);
    roundtrip::<WhoAmI>(data);
    roundtrip::<AuditEntry>(data);
    roundtrip::<Usage>(data);
    roundtrip::<ApiErrorBody>(data);
    let _ = serde_json::from_slice::<Value>(data);
});

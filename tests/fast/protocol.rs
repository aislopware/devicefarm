use std::collections::BTreeMap;

use serde_json::{Value, json};

use farm::hub::HubConfig;
use farm::proto::{
    Access, AgentMsg, ApiErrorBody, CatalogPlatform, CatalogTemplate, CatalogView, DeviceCapabilities, DeviceInfo,
    DeviceKind, DeviceState, DriverKind, HandoverResponse, HubEvent, HubMsg, LeaseMode, LeaseOptions, LeaseRequest,
    LeaseView, Platform, QueueEntry, QueueView, StreamKind,
};

use crate::common::BASE_TS;

#[test]
fn wire_protocol_snapshots() {
    let hello = AgentMsg::Hello {
        agent_id: "agent-1".into(),
        hostname: "lab-host.example.com".into(),
        version: "0.2.0".into(),
        agent_device_version: Some("0.14.0".into()),
        capabilities: DeviceCapabilities {
            adb: true,
            agent_device: true,
            stream: true,
            mjpeg: true,
            screenshot: true,
        },
        catalog: vec![CatalogTemplate {
            id: "ios-sim:iPhone-16:iOS-18-5".into(),
            platform: Platform::Ios,
            driver: DriverKind::IosSimulator,
            model: "iPhone 16".into(),
            class: Some("phone".into()),
            os_version: "18.5".into(),
            image_tag: None,
            agents: vec!["agent-1".into()],
        }],
    };
    insta::assert_json_snapshot!("protocol_agent_hello", hello);

    let inv = AgentMsg::Inventory {
        devices: vec![DeviceInfo {
            id: "android-TESTANDROID01".into(),
            platform: Platform::Android,
            kind: DeviceKind::Real,
            driver: Some(DriverKind::AndroidUsb),
            serial: "TESTANDROID01".into(),
            model: "Pixel 9".into(),
            name: "ExampleCorp Pixel 9".into(),
            os_version: "15".into(),
            class: Some("phone".into()),
            state: DeviceState::Ready,
            detail: None,
            tags: vec!["usb".into()],
            capabilities: DeviceCapabilities {
                adb: true,
                agent_device: true,
                stream: true,
                mjpeg: true,
                screenshot: true,
            },
            props: BTreeMap::from([("abi".into(), "arm64-v8a".into())]),
        }],
        catalog: Vec::new(),
    };
    insta::assert_json_snapshot!("protocol_agent_inventory", inv);

    let ready = AgentMsg::LeaseReady {
        lease_id: "lease0000001".into(),
        ok: true,
        error: None,
        agent_device_token: Some("ad-token-example".into()),
    };
    insta::assert_json_snapshot!("protocol_agent_lease_ready", ready);

    let start = HubMsg::LeaseStart {
        lease_id: "lease0000001".into(),
        device_id: "ios-sim-11111111-1111-4111-8111-111111111111".into(),
        holder: "alice@example.com".into(),
        options: LeaseOptions {
            agent_device: true,
            mode: Some(LeaseMode::Slim),
            except: vec!["icloud".into()],
            baseline: Some("logged-in".into()),
            image_tag: None,
            ephemeral: true,
            run_id: Some("ci-run-42".into()),
            label: Some("smoke".into()),
            requester: Some("onicode".into()),
        },
    };
    insta::assert_json_snapshot!("protocol_hub_lease_start", start);

    let end = HubMsg::LeaseEnd {
        lease_id: "lease0000001".into(),
        device_id: "ios-sim-11111111-1111-4111-8111-111111111111".into(),
        reason: "released".into(),
        stop: true,
    };
    insta::assert_json_snapshot!("protocol_hub_lease_end", end);

    let open_streams = vec![
        HubMsg::OpenStream {
            stream_id: "s-1".into(),
            device_id: "android-TESTANDROID01".into(),
            kind: StreamKind::Adb,
        },
        HubMsg::OpenStream {
            stream_id: "s-2".into(),
            device_id: "android-TESTANDROID01".into(),
            kind: StreamKind::AgentDevice {
                lease_id: "lease0000001".into(),
            },
        },
        HubMsg::OpenStream {
            stream_id: "s-3".into(),
            device_id: "android-TESTANDROID01".into(),
            kind: StreamKind::Screenshot,
        },
        HubMsg::OpenStream {
            stream_id: "s-4".into(),
            device_id: "android-TESTANDROID01".into(),
            kind: StreamKind::Video {
                lease_id: "lease0000001".into(),
            },
        },
        HubMsg::OpenStream {
            stream_id: "s-5".into(),
            device_id: "android-TESTANDROID01".into(),
            kind: StreamKind::Mjpeg {
                lease_id: "lease0000001".into(),
            },
        },
        HubMsg::OpenStream {
            stream_id: "s-6".into(),
            device_id: "android-TESTANDROID01".into(),
            kind: StreamKind::Input {
                lease_id: "lease0000001".into(),
            },
        },
    ];
    insta::assert_json_snapshot!("protocol_hub_open_streams", open_streams);

    let lease_view = LeaseView {
        id: "lease0000001".into(),
        device_id: "android-TESTANDROID01".into(),
        platform: Platform::Android,
        device_name: "ExampleCorp Pixel 9".into(),
        principal: "alice@example.com".into(),
        purpose: Some("e2e".into()),
        run_id: Some("ci-run-42".into()),
        label: Some("smoke".into()),
        created_at: BASE_TS,
        expires_at: BASE_TS + 1800,
        ended_at: None,
        end_reason: None,
        sticky_hit: true,
        access: Some(Access {
            adb: Some("farm.example.com:15001".into()),
            agent_device_url: Some("https://farm.example.com/v1/leases/lease0000001/agent-device".into()),
            agent_device_token: Some("ad-token-example".into()),
            device_selector: Some("farm.example.com:15001".into()),
            stream_url: Some("https://farm.example.com/v1/leases/lease0000001/stream".into()),
            mjpeg_url: Some("https://farm.example.com/v1/leases/lease0000001/stream.mjpeg".into()),
            input_ws_url: Some("wss://farm.example.com/v1/leases/lease0000001/input".into()),
            screenshot_url: Some("https://farm.example.com/v1/leases/lease0000001/screenshot".into()),
        }),
    };
    insta::assert_json_snapshot!("protocol_api_lease_view", lease_view);

    let cfg: HubConfig = toml::from_str("").unwrap();
    insta::assert_debug_snapshot!("protocol_hub_config_defaults", cfg);
}

#[test]
fn backwards_compat_deserialization_of_v1_messages() {
    // Old v1 AgentMsg::Hello without agent_device_version, capabilities, or catalog.
    let v1_hello = json!({
        "type": "hello",
        "agent_id": "agent-old",
        "hostname": "old-host",
        "version": "0.1.0"
    });
    let parsed: AgentMsg = serde_json::from_value(v1_hello).unwrap();
    match parsed {
        AgentMsg::Hello {
            agent_id,
            hostname,
            version,
            agent_device_version,
            capabilities,
            catalog,
        } => {
            assert_eq!(agent_id, "agent-old");
            assert_eq!(hostname, "old-host");
            assert_eq!(version, "0.1.0");
            assert!(agent_device_version.is_none());
            assert!(capabilities.is_empty());
            assert_eq!(catalog.len(), 0);
        }
        other => panic!("unexpected: {other:?}"),
    }

    // Old v1 DeviceInfo without driver, class, tags, capabilities.
    let v1_dev = json!({
        "id": "android-OLD1",
        "platform": "android",
        "kind": "real",
        "serial": "OLD1",
        "model": "Pixel 7",
        "name": "Pixel 7",
        "os_version": "14",
        "state": "ready"
    });
    let dev: DeviceInfo = serde_json::from_value(v1_dev).unwrap();
    assert_eq!(dev.driver, None);
    assert_eq!(dev.class, None);
    assert_eq!(dev.tags.len(), 0);
    assert!(dev.capabilities.is_empty());

    // Old v1 LeaseRequest with minimal fields.
    let req: LeaseRequest = serde_json::from_value(json!({ "platform": "ios" })).unwrap();
    assert_eq!(req.platform.as_deref(), Some("ios"));
    assert!(!req.ephemeral);
    assert_eq!(req.except.len(), 0);
}

#[test]
fn v2_dtos_roundtrip_cleanly() {
    let catalog = CatalogView {
        platforms: vec![CatalogPlatform {
            platform: Platform::Ios,
            model_runtimes: BTreeMap::from([("iPhone 16".into(), vec!["18.5".into()])]),
            model_classes: BTreeMap::from([("iPhone 16".into(), "phone".into())]),
            model_workers: BTreeMap::from([("iPhone 16".into(), vec!["agent-1".into()])]),
            virtual_devices: true,
        }],
        templates: vec![CatalogTemplate {
            id: "ios-sim:iPhone-16:iOS-18-5".into(),
            platform: Platform::Ios,
            driver: DriverKind::IosSimulator,
            model: "iPhone 16".into(),
            class: Some("phone".into()),
            os_version: "18.5".into(),
            image_tag: None,
            agents: vec!["agent-1".into()],
        }],
    };
    let cat_json = serde_json::to_string(&catalog).unwrap();
    let cat_back: CatalogView = serde_json::from_str(&cat_json).unwrap();
    assert_eq!(cat_back.templates.len(), 1);

    let queue = QueueView {
        waiting: vec![QueueEntry {
            id: "q-1".into(),
            principal: "alice@example.com".into(),
            queued_at: BASE_TS,
            wait_seconds: 60,
            platform: Some("ios".into()),
            device: None,
            model: Some("iPhone".into()),
            run_id: Some("run-1".into()),
            purpose: Some("ci".into()),
            reasons: vec!["ios-1: leased by bob@example.com".into()],
        }],
    };
    let q_back: QueueView = serde_json::from_str(&serde_json::to_string(&queue).unwrap()).unwrap();
    assert_eq!(q_back.waiting[0].reasons.len(), 1);

    let events = vec![
        HubEvent::DeviceChanged {
            device_id: "dev-1".into(),
        },
        HubEvent::LeaseChanged {
            lease_id: "l-1".into(),
            device_id: "dev-1".into(),
            action: "created".into(),
        },
        HubEvent::AgentChanged {
            agent_id: "agent-1".into(),
            online: true,
        },
        HubEvent::QueueChanged { waiting: 2 },
        HubEvent::AuditAdded {
            id: 42,
            action: "lease.create".into(),
        },
    ];
    for ev in events {
        let s = serde_json::to_string(&ev).unwrap();
        let back: HubEvent = serde_json::from_str(&s).unwrap();
        let v1: Value = serde_json::from_str(&s).unwrap();
        let v2: Value = serde_json::to_value(back).unwrap();
        assert_eq!(v1, v2);
    }

    let ho = HandoverResponse {
        lease_id: "l-1".into(),
        token: "tok-handover".into(),
        expires_at: BASE_TS + 600,
        agent_device_url: Some("https://farm.example.com/v1/leases/l-1/agent-device".into()),
        stream_url: None,
        mjpeg_url: None,
        input_ws_url: None,
    };
    let ho_back: HandoverResponse = serde_json::from_str(&serde_json::to_string(&ho).unwrap()).unwrap();
    assert_eq!(ho_back.lease_id, "l-1");

    let err_body = ApiErrorBody {
        error: "none free".into(),
        code: Some("NONE_FREE".into()),
        hint: Some("retry with wait".into()),
    };
    let err_back: ApiErrorBody = serde_json::from_str(&serde_json::to_string(&err_body).unwrap()).unwrap();
    assert_eq!(err_back.code.as_deref(), Some("NONE_FREE"));
}

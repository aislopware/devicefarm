//! End-to-end hub + agent + client + streaming + TUI Worker integration tests over loopback TCP/WS.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use farm::agent::stream::{
    INPUT_BUTTON, SERVER_ADMITTED, SERVER_SCREEN_CONFIG, TAG_END, TAG_SEED_JPEG, decode_video_frame,
    encode_server_frame,
};
use farm::api::{AuditFilter, LeaseListFilter, SseMessage, UsageFilter};
use farm::proto::{CatalogTemplate, DeviceState, DriverKind, HubEvent, LeaseRequest, Platform};
use farm::tui::state::{ApiResponse, Effect, Msg, SseStatus};
use farm::tui::worker::Worker;

use crate::common::{
    ADMIN_TOKEN, CI_TOKEN, RecordedAgentEvent, TestFarm, android_device, ios_sim_device, synthetic_jpeg, synthetic_png,
    test_hub_config,
};

#[tokio::test]
async fn full_lease_lifecycle_sticky_queue_expiry_and_audit() {
    let farm = TestFarm::start(vec![
        android_device("E2E01", "Pixel 9", "15"),
        android_device("E2E02", "Pixel 8", "14"),
    ])
    .await;
    let admin = farm.client(Some(ADMIN_TOKEN));
    let ci = farm.client(Some(CI_TOKEN));

    // Devices & status visible immediately via event-driven startup.
    let devs = admin.devices().await.unwrap();
    assert_eq!(devs.len(), 2);
    let st = admin.status().await.unwrap();
    assert_eq!(st.agents.len(), 1);
    assert_eq!(st.agents[0].id, "agent-1");

    // CI leases a device, renews it, releases it, and gets sticky hit on next lease.
    let l1 = ci
        .create_lease(
            &LeaseRequest {
                platform: Some("android".into()),
                minutes: Some(15),
                purpose: Some("e2e-1".into()),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    let first_dev = l1.device_id.clone();

    let renewed = ci.renew_lease(&l1.id, Some(30)).await.unwrap();
    assert!(renewed.expires_at > l1.expires_at);

    ci.release_lease(&l1.id, false).await.unwrap();

    let l2 = ci
        .create_lease(
            &LeaseRequest {
                platform: Some("android".into()),
                minutes: Some(10),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(l2.device_id, first_dev);
    assert!(l2.sticky_hit);

    // Deterministic FakeClock lease expiration (zero real sleep!).
    farm.clock.advance(700);
    farm.hub.expire_leases().await.unwrap();
    let expired = ci.get_lease(&l2.id).await.unwrap();
    assert_eq!(expired.end_reason.as_deref(), Some("expired"));

    // Queue wake-up: lease both devices, queue a 3rd waiter, release one -> waiter acquires!
    let a = admin.create_lease(&LeaseRequest::default(), None).await.unwrap();
    let b = admin.create_lease(&LeaseRequest::default(), None).await.unwrap();
    let ci_wait = ci.clone();
    let waiter = tokio::spawn(async move {
        ci_wait
            .create_lease(
                &LeaseRequest {
                    wait: Some(10),
                    ..Default::default()
                },
                None,
            )
            .await
    });
    // Wait for QueueChanged event instead of sleeping.
    let mut ev_rx = farm.hub.events.subscribe();
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while farm.hub.queue_len().await == 0 {
            let _ = ev_rx.recv().await;
        }
    })
    .await;
    admin.release_lease(&a.id, false).await.unwrap();
    let woken = tokio::time::timeout(Duration::from_secs(3), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(woken.device_id, a.device_id);
    ci.release_lease(&woken.id, false).await.unwrap();
    admin.release_lease(&b.id, false).await.unwrap();

    // Prepare failure marks lease `prepare-failed` and frees device.
    *farm.prepare_error.lock().await = Some("boom".into());
    let err = ci.create_lease(&LeaseRequest::default(), None).await.unwrap_err();
    assert_eq!(err.status, 502);
    *farm.prepare_error.lock().await = None;

    // Admin disable/enable + audit & usage endpoints.
    admin.disable_device(&first_dev, Some("maint")).await.unwrap();
    admin.enable_device(&first_dev).await.unwrap();
    let audit = admin.audit(&AuditFilter::default()).await.unwrap();
    assert!(audit.iter().any(|e| e.action == "device.disable"));
    let usage = admin.usage(&UsageFilter::default()).await.unwrap();
    assert!(usage.totals.leases >= 4);
    assert_eq!(usage.totals.failed, 1);
    let list = admin
        .leases(&LeaseListFilter {
            all: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(list.len() >= 4);
}

#[tokio::test]
async fn live_sse_screenshot_video_mjpeg_and_ws_input_close_4001() {
    let farm = TestFarm::start(vec![android_device("STRM01", "Pixel 9", "15")]).await;
    let client = farm.client(Some(ADMIN_TOKEN));

    // 1. Subscribe to SSE `/v1/events` before leasing.
    let mut sse = client.events_stream(None).await.unwrap();

    let lease = client
        .create_lease(
            &LeaseRequest {
                platform: Some("android".into()),
                agent_device: true,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();

    // Verify SSE delivered `LeaseChanged { action: "created" }`.
    let got_created = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(item) = sse.next().await {
            if let Ok(SseMessage::Event {
                event: HubEvent::LeaseChanged { lease_id, action, .. },
                ..
            }) = item
                && lease_id == lease.id
                && action == "created"
            {
                return true;
            }
        }
        false
    })
    .await
    .unwrap();
    assert!(got_created, "SSE stream did not emit LeaseChanged(created)");

    // 2. Lease screenshot & device screenshot return PNG bytes.
    let png = client.lease_screenshot(&lease.id).await.unwrap();
    assert_eq!(png, synthetic_png());
    let dev_png = client.screenshot(&lease.device_id).await.unwrap();
    assert_eq!(dev_png, synthetic_png());

    // 2b. When ?format=png is requested and the primary stream returns non-PNG (e.g. JPEG from a
    //     legacy agent), the hub falls back to agent-device for PNG or returns 502 SCREENSHOT_NOT_PNG.
    *farm.screenshot_bytes.lock().await = Some(synthetic_jpeg());
    let http = reqwest::Client::new();
    let raw_no_fmt = http
        .get(format!("{}/v1/leases/{}/screenshot", farm.base_url, lease.id))
        .bearer_auth(ADMIN_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(raw_no_fmt.status(), reqwest::StatusCode::OK);
    assert_eq!(raw_no_fmt.headers()["content-type"], "image/jpeg");

    let non_png_err = http
        .get(format!(
            "{}/v1/leases/{}/screenshot?format=png",
            farm.base_url, lease.id
        ))
        .bearer_auth(ADMIN_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(non_png_err.status(), reqwest::StatusCode::BAD_GATEWAY);
    let non_png_body: Value = non_png_err.json().await.unwrap();
    assert_eq!(non_png_body["code"], "SCREENSHOT_NOT_PNG");

    let ad_png = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x04\x38\x00\x00\x09\x60FAKE_AD_PNG".to_vec();
    let png_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &ad_png);
    *farm.proxy_responder.lock().await = Some(Arc::new(move |_path: &str, _body: &[u8]| {
        let body = json!({
            "jsonrpc": "2.0",
            "id": "farm-screenshot",
            "result": { "data": { "imageBase64": png_b64 } }
        });
        (200, "application/json".into(), serde_json::to_vec(&body).unwrap())
    }));
    let fallback_png = client.lease_screenshot(&lease.id).await.unwrap();
    assert_eq!(fallback_png, ad_png);
    *farm.proxy_responder.lock().await = None;
    *farm.screenshot_bytes.lock().await = Some(synthetic_png());

    // 3. Open AVCC video stream, MJPEG stream, and WS input stream concurrently.
    let mut avcc_resp = http
        .get(format!("{}/v1/leases/{}/stream", farm.base_url, lease.id))
        .bearer_auth(ADMIN_TOKEN)
        .send()
        .await
        .unwrap();
    assert!(avcc_resp.status().is_success());
    let first_avcc = tokio::time::timeout(Duration::from_secs(3), avcc_resp.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let (tag, _, _) = decode_video_frame(&first_avcc).expect("valid AVCC frame");
    assert_eq!(tag, TAG_SEED_JPEG);

    let mut mjpeg_resp = http
        .get(format!("{}/v1/leases/{}/stream.mjpeg", farm.base_url, lease.id))
        .bearer_auth(ADMIN_TOKEN)
        .send()
        .await
        .unwrap();
    assert!(mjpeg_resp.status().is_success());
    assert!(
        mjpeg_resp.headers()["content-type"]
            .to_str()
            .unwrap()
            .contains("multipart/x-mixed-replace")
    );
    let mjpeg_chunk = tokio::time::timeout(Duration::from_secs(3), mjpeg_resp.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&mjpeg_chunk).contains("--frame\r\nContent-Type: image/jpeg"));

    // Interactive WS input: receives SERVER_ADMITTED + SERVER_SCREEN_CONFIG, sends INPUT_BUTTON,
    // then verifies lease release closes WS with code 4001!
    let mut ws_req = format!("{}/v1/leases/{}/input", farm.ws_base_url, lease.id)
        .into_client_request()
        .unwrap();
    ws_req.headers_mut().insert(
        reqwest::header::AUTHORIZATION,
        format!("Bearer {ADMIN_TOKEN}").parse().unwrap(),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_req).await.unwrap();

    let m1 = tokio::time::timeout(Duration::from_secs(3), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let WsMsg::Binary(b1) = m1 else {
        panic!("expected binary admitted frame, got {m1:?}");
    };
    assert_eq!(b1[0], SERVER_ADMITTED);

    let m2 = tokio::time::timeout(Duration::from_secs(3), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let WsMsg::Binary(b2) = m2 else {
        panic!("expected binary screen config frame, got {m2:?}");
    };
    assert_eq!(b2[0], SERVER_SCREEN_CONFIG);

    // Send a home button frame to the agent.
    let btn = encode_server_frame(INPUT_BUTTON, &json!({ "button": "home" }));
    ws.send(WsMsg::Binary(btn.into())).await.unwrap();

    // Release lease -> AVCC stream receives TAG_END AND WS input closes with code 4001!
    client.release_lease(&lease.id, false).await.unwrap();

    let end_chunk = tokio::time::timeout(Duration::from_secs(3), avcc_resp.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let (end_tag, end_payload, _) = decode_video_frame(&end_chunk).expect("valid TAG_END frame");
    assert_eq!(end_tag, TAG_END);
    let end_json: Value = serde_json::from_slice(end_payload).unwrap();
    assert_eq!(end_json["reason"], "released");

    let close_code = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(Ok(msg)) = ws.next().await {
            if let WsMsg::Close(Some(frame)) = msg {
                return Some(u16::from(frame.code));
            }
        }
        None
    })
    .await
    .unwrap();
    assert_eq!(close_code, Some(4001));

    // Verify agent received our input frame.
    let seen_input = farm
        .events
        .lock()
        .await
        .iter()
        .any(|e| matches!(e, RecordedAgentEvent::InputFrame(b) if b.first() == Some(&INPUT_BUTTON)));
    assert!(seen_input, "agent did not receive forwarded WS input frame");
}

#[tokio::test]
async fn agent_device_proxy_pinning_preflight_rewrite_handover_and_unified_endpoint() {
    let farm = TestFarm::start(vec![ios_sim_device(
        "11111111-1111-4111-8111-111111111111",
        "iPhone 16",
        "18.5",
        DeviceState::Ready,
    )])
    .await;
    let client = farm.client(Some(ADMIN_TOKEN));
    let http = reqwest::Client::new();

    // Configure fake proxy responder to handle /upload/preflight and echo RPC bodies.
    *farm.proxy_responder.lock().await = Some(Arc::new(|path: &str, body: &[u8]| {
        if path.contains("upload/preflight") {
            let resp = json!({
                "uploadId": "up-99",
                "upload": { "url": "http://127.0.0.1:4801/agent-device/upload/direct/up-99?sig=xyz" }
            });
            (200, "application/json".into(), serde_json::to_vec(&resp).unwrap())
        } else {
            let parsed: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let resp = json!({ "jsonrpc": "2.0", "id": 1, "result": { "seenPath": path, "forwarded": parsed } });
            (200, "application/json".into(), serde_json::to_vec(&resp).unwrap())
        }
    }));

    // 1. Lease + handover token + POST /rpc/checked pinning + /upload/preflight URL rewrite!
    let lease = client
        .create_lease(
            &LeaseRequest {
                platform: Some("ios".into()),
                agent_device: true,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    let ho = client.handover_lease(&lease.id, Some(10)).await.unwrap();

    // Call /rpc/checked using the scoped handover token and hostile targeting flags.
    let rpc_resp: Value = http
        .post(format!(
            "{}/v1/leases/{}/agent-device/rpc/checked",
            farm.base_url, lease.id
        ))
        .bearer_auth(&ho.token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "agent-device.command",
            "params": { "command": "tap", "flags": { "platform": "macos", "udid": "WRONG" } }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pinned_flags = &rpc_resp["result"]["forwarded"]["params"]["flags"];
    assert_eq!(pinned_flags["platform"], "ios");
    assert_eq!(pinned_flags["udid"], "11111111-1111-4111-8111-111111111111");

    // Call /upload/preflight and verify upload.url is rewritten to hub's URL!
    let preflight: Value = http
        .post(format!(
            "{}/v1/leases/{}/agent-device/upload/preflight",
            farm.base_url, lease.id
        ))
        .bearer_auth(&ho.token)
        .json(&json!({ "filename": "App.ipa" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        preflight["upload"]["url"],
        format!(
            "{}/v1/leases/{}/agent-device/upload/direct/up-99?sig=xyz",
            farm.base_url, lease.id
        )
    );
    client.release_lease(&lease.id, false).await.unwrap();

    // 2. Unified /v1/agent-device: `open` auto-allocates, `close` auto-releases!
    let open_resp: Value = http
        .post(format!("{}/v1/agent-device/rpc/checked", farm.base_url))
        .bearer_auth(CI_TOKEN)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "agent_device.command",
            "params": { "command": "open", "session": "s-auto", "flags": { "platform": "ios" } }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        open_resp["result"]["forwarded"]["params"]["flags"]["udid"],
        "11111111-1111-4111-8111-111111111111"
    );

    let close_resp: Value = http
        .post(format!("{}/v1/agent-device/rpc", farm.base_url))
        .bearer_auth(CI_TOKEN)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "agent_device.command",
            "params": { "command": "close", "session": "s-auto", "flags": {} }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(close_resp.get("result").is_some());

    // Confirm `close` auto-released the lease!
    let active_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM leases WHERE ended_at IS NULL")
        .fetch_one(&farm.hub.db)
        .await
        .unwrap();
    assert_eq!(active_after, 0);
}

#[tokio::test]
async fn tui_worker_roundtrip_against_real_hub() {
    let tpl = CatalogTemplate {
        id: "ios-sim:iPhone-16:iOS-18-5".into(),
        platform: Platform::Ios,
        driver: DriverKind::IosSimulator,
        model: "iPhone 16".into(),
        class: Some("phone".into()),
        os_version: "18.5".into(),
        image_tag: None,
        agents: vec!["agent-1".into()],
    };
    let farm = TestFarm::start_with_cfg(
        test_hub_config(":memory:".into()),
        vec![android_device("TUI01", "Pixel 9", "15")],
        vec![tpl],
    )
    .await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut worker = Worker::new(farm.client(Some(ADMIN_TOKEN)), tx);
    worker.start_sse();
    worker.dispatch(Effect::FetchWhoAmI(1));
    worker.dispatch(Effect::FetchStatus(2));
    worker.dispatch(Effect::FetchQueue(3));
    worker.dispatch(Effect::FetchDevices(4));

    let mut got_who = false;
    let mut got_status = false;
    let mut got_queue = false;
    let mut got_devs = false;
    let mut got_sse_live = false;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !(got_who && got_status && got_queue && got_devs && got_sse_live) {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let msg = tokio::time::timeout(rem, rx.recv()).await.unwrap().unwrap();
        match msg {
            Msg::SseStatus(SseStatus::Live) => got_sse_live = true,
            Msg::Api(resp) => match *resp {
                ApiResponse::WhoAmI(1, Ok(w)) => {
                    assert!(w.admin);
                    got_who = true;
                }
                ApiResponse::Status(2, Ok(s)) => {
                    assert_eq!(s.agents.len(), 1);
                    got_status = true;
                }
                ApiResponse::Queue(3, Ok(q)) => {
                    assert!(q.waiting.is_empty());
                    got_queue = true;
                }
                ApiResponse::Devices(4, Ok(d)) => {
                    assert_eq!(d.len(), 1);
                    got_devs = true;
                }
                _ => {}
            },
            _ => {}
        }
    }

    // Create & release lease via Worker effects.
    worker.dispatch(Effect::CreateLease {
        req: Box::new(LeaseRequest {
            platform: Some("android".into()),
            ..Default::default()
        }),
        adb_connect: false,
    });
    let created_id = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(msg) = rx.recv().await {
            if let Msg::Api(resp) = msg
                && let ApiResponse::LeaseCreated { result: Ok(l), .. } = *resp
            {
                return l.id;
            }
        }
        panic!("worker channel closed before LeaseCreated");
    })
    .await
    .unwrap();

    worker.dispatch(Effect::ReleaseLease {
        id: created_id.clone(),
        stop: false,
    });
    let released = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(msg) = rx.recv().await {
            if let Msg::Api(resp) = msg
                && let ApiResponse::LeaseReleased {
                    lease_id,
                    result: Ok(()),
                } = *resp
                && lease_id == created_id
            {
                return true;
            }
        }
        false
    })
    .await
    .unwrap();
    assert!(released);
}

#[tokio::test]
async fn agent_drain_persists_across_ws_reconnect_and_undrain_wakes_waiter() {
    let farm = TestFarm::start(vec![android_device("DRNE2E1", "Pixel 9", "15")]).await;
    let admin = farm.client(Some(ADMIN_TOKEN));
    let ci = farm.client(Some(CI_TOKEN));

    // Existing lease created before drain stays active after drain.
    let active = ci
        .create_lease(
            &LeaseRequest {
                platform: Some("android".into()),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();

    // Admin drains agent-1 via typed FarmClient.
    admin.drain_agent("agent-1", Some("USB hub swap")).await.unwrap();
    let st = admin.status().await.unwrap();
    let a1 = st.agents.iter().find(|a| a.id == "agent-1").unwrap();
    assert!(a1.drained);
    assert_eq!(a1.drain_note.as_deref(), Some("USB hub swap"));

    // Existing lease can still be renewed and cleanly released.
    let _ = ci.renew_lease(&active.id, Some(20)).await.unwrap();
    ci.release_lease(&active.id, false).await.unwrap();

    // Disconnect and reconnect agent-1 over a real WebSocket; drain state MUST persist!
    farm.stop_agent();
    let mut ev_rx = farm.hub.events.subscribe();
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while farm.hub.agents.lock().await.contains_key("agent-1") {
            let _ = ev_rx.recv().await;
        }
    })
    .await;

    let mut ws_req = format!("{}/agent/connect", farm.ws_base_url)
        .into_client_request()
        .unwrap();
    ws_req.headers_mut().insert(
        reqwest::header::AUTHORIZATION,
        format!("Bearer {}", crate::common::AGENT_TOKEN).parse().unwrap(),
    );
    let (ws, _) = tokio_tungstenite::connect_async(ws_req).await.unwrap();
    let (mut ws_tx, mut ws_rx) = ws.split();
    let hello = farm::proto::AgentMsg::Hello {
        agent_id: "agent-1".into(),
        hostname: "reconnected.local".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        agent_device_version: Some("0.14.0".into()),
        capabilities: farm::proto::DeviceCapabilities {
            adb: true,
            screenshot: true,
            ..Default::default()
        },
        catalog: Vec::new(),
    };
    ws_tx
        .send(WsMsg::Text(serde_json::to_string(&hello).unwrap().into()))
        .await
        .unwrap();
    let inv = farm::proto::AgentMsg::Inventory {
        devices: vec![android_device("DRNE2E1", "Pixel 9", "15")],
        catalog: Vec::new(),
    };
    ws_tx
        .send(WsMsg::Text(serde_json::to_string(&inv).unwrap().into()))
        .await
        .unwrap();

    let reconnected_agent = tokio::spawn(async move {
        while let Some(Ok(msg)) = ws_rx.next().await {
            match msg {
                WsMsg::Ping(p) => {
                    let _ = ws_tx.send(WsMsg::Pong(p)).await;
                }
                WsMsg::Text(txt) => {
                    if let Ok(farm::proto::HubMsg::LeaseStart { lease_id, .. }) = serde_json::from_str(&txt) {
                        let ready = farm::proto::AgentMsg::LeaseReady {
                            lease_id,
                            ok: true,
                            error: None,
                            agent_device_token: None,
                        };
                        let _ = ws_tx
                            .send(WsMsg::Text(serde_json::to_string(&ready).unwrap().into()))
                            .await;
                    }
                }
                WsMsg::Close(_) => break,
                _ => {}
            }
        }
    });

    // Wait for reconnected Hello + Inventory to register agent-1 and bring android-DRNE2E1 online.
    for _ in 0..50 {
        let st_check = admin.status().await.unwrap();
        let devs = admin.devices().await.unwrap();
        if st_check
            .agents
            .iter()
            .any(|a| a.id == "agent-1" && a.hostname == "reconnected.local")
            && devs.iter().any(|d| d.info.id == "android-DRNE2E1" && d.online)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let st_after = admin.status().await.unwrap();
    let a1_after = st_after.agents.iter().find(|a| a.id == "agent-1").unwrap();
    assert!(a1_after.drained, "drain state must survive agent reconnect");
    assert_eq!(a1_after.drain_note.as_deref(), Some("USB hub swap"));

    // Queue a waiter targeting android-DRNE2E1; verify /v1/queue reports drained agent; undrain wakes it!
    let ci_wait = ci.clone();
    let waiter = tokio::spawn(async move {
        ci_wait
            .create_lease(
                &LeaseRequest {
                    device: Some("android-DRNE2E1".into()),
                    wait: Some(15),
                    ..Default::default()
                },
                None,
            )
            .await
    });
    for _ in 0..50 {
        if farm.hub.queue_len().await > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let q = admin.queue().await.unwrap();
    assert_eq!(q.waiting.len(), 1);
    assert!(
        q.waiting[0]
            .reasons
            .iter()
            .any(|r| r.contains("agent 'agent-1' is drained")),
        "expected drained reason in {:?}",
        q.waiting[0].reasons
    );

    admin.undrain_agent("agent-1").await.unwrap();
    let woken = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(woken.device_id, "android-DRNE2E1");
    ci.release_lease(&woken.id, false).await.unwrap();
    reconnected_agent.abort();
}

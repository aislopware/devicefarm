//! Zero-socket Axum `tower::ServiceExt::oneshot` API tests covering all P0/P1 Onicode,
//! Simlock, auth, SSE, catalog, queue, handover, unified `/v1/agent-device`, run-release,
//! tombstone, idempotency, and release script endpoints.

use std::sync::Arc;

use axum::http::{Method, StatusCode, header};
use serde_json::json;
use tower::ServiceExt as _;

use farm::hub::api;
use farm::proto::{CatalogTemplate, DeviceCapabilities, DeviceState, DriverKind, Platform};

use crate::common::{
    ADMIN_TOKEN, BASE_TS, CI_TOKEN, USER_TOKEN, android_device, body_json, body_text, in_memory_hub, ios_sim_device,
    loopback_peer, make_json_req, make_req, public_peer, register_fake_agent, spawn_auto_ready_agent, test_hub_config,
};

fn with_bearer(mut req: axum::http::Request<axum::body::Body>, tok: &str) -> axum::http::Request<axum::body::Body> {
    req.headers_mut()
        .insert(header::AUTHORIZATION, format!("Bearer {tok}").parse().unwrap());
    req
}

#[tokio::test]
async fn healthz_not_found_and_install_script() {
    let (hub, _) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
    let app = api::router(hub);

    let r = app
        .clone()
        .oneshot(make_req(Method::GET, "/healthz", loopback_peer(), false))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(body_text(r).await, "ok");

    // No Web UI SPA fallback: unknown paths return structured JSON 404.
    let r404 = app
        .clone()
        .oneshot(make_req(Method::GET, "/no-such-page", loopback_peer(), false))
        .await
        .unwrap();
    assert_eq!(r404.status(), StatusCode::NOT_FOUND);
    let body = body_json(r404).await;
    assert_eq!(body["code"], "NOT_FOUND");

    // /install.sh uses HTTPS when proxied and ignores host injection.
    let mut req = make_req(Method::GET, "/install.sh", loopback_peer(), true);
    req.headers_mut()
        .insert(header::HOST, "farm.example.com".parse().unwrap());
    let rsh = app.oneshot(req).await.unwrap();
    assert_eq!(rsh.status(), StatusCode::OK);
    let script = body_text(rsh).await;
    assert!(script.contains("https://farm.example.com"));
}

#[tokio::test]
async fn public_base_url_scheme_and_default_port_rules() {
    // 1. ViaProxy(true) -> https:// with :443 omitted.
    let (hub, _) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
    let rx = register_fake_agent(
        &hub,
        "agent-1",
        vec![android_device("URL01", "Pixel 9", "15")],
        Vec::new(),
        DeviceCapabilities {
            adb: true,
            agent_device: true,
            stream: true,
            mjpeg: true,
            screenshot: true,
        },
    )
    .await;
    let _agent = spawn_auto_ready_agent(hub.clone(), rx, None);
    let app = api::router(hub.clone());

    let mut req = make_json_req(
        Method::POST,
        "/v1/leases",
        loopback_peer(),
        true,
        &json!({ "platform": "android", "agent_device": true }),
    );
    req.headers_mut()
        .insert("x-forwarded-host", "farm.example.com:443".parse().unwrap());
    req.headers_mut().insert("x-forwarded-proto", "https".parse().unwrap());
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let v = body_json(resp).await;
    let ad_url = v["access"]["agent_device_url"].as_str().unwrap();
    assert!(
        ad_url.starts_with("https://farm.example.com/v1/leases/"),
        "got {ad_url}"
    );
    assert!(!ad_url.contains(":443"));
    assert!(
        v["access"]["input_ws_url"]
            .as_str()
            .unwrap()
            .starts_with("wss://farm.example.com/")
    );

    // 2. Explicit hub.cfg.public_url overrides request headers.
    let mut cfg2 = test_hub_config(":memory:".into());
    cfg2.public_url = Some("https://override.example.com/".into());
    let (hub2, _) = in_memory_hub(cfg2, BASE_TS).await;
    let rx2 = register_fake_agent(
        &hub2,
        "agent-1",
        vec![android_device("URL02", "Pixel 9", "15")],
        Vec::new(),
        DeviceCapabilities::default(),
    )
    .await;
    let _agent2 = spawn_auto_ready_agent(hub2.clone(), rx2, None);
    let app2 = api::router(hub2);
    let mut req2 = make_json_req(
        Method::POST,
        "/v1/leases",
        loopback_peer(),
        false,
        &json!({ "platform": "android", "agent_device": true }),
    );
    req2.headers_mut()
        .insert(header::HOST, "127.0.0.1:8780".parse().unwrap());
    let resp2 = app2.oneshot(req2).await.unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    let v2 = body_json(resp2).await;
    assert!(
        v2["access"]["agent_device_url"]
            .as_str()
            .unwrap()
            .starts_with("https://override.example.com/v1/leases/")
    );
}

#[tokio::test]
async fn auth_401_vs_403_tailnet_gate_and_identity_endpoint() {
    let mut cfg = test_hub_config(":memory:".into());
    cfg.tailnet_only = true;
    let (hub, _) = in_memory_hub(cfg, BASE_TS).await;
    let app = api::router(hub);

    // Public peer blocked by tailnet_gate -> 403 TAILNET_ONLY.
    let blocked = app
        .clone()
        .oneshot(make_req(Method::GET, "/v1/whoami", public_peer(), false))
        .await
        .unwrap();
    assert_eq!(blocked.status(), StatusCode::FORBIDDEN);
    assert_eq!(body_json(blocked).await["code"], "TAILNET_ONLY");

    // Unknown bearer token -> 401 UNAUTHORIZED.
    let bad_tok = app
        .clone()
        .oneshot(with_bearer(
            make_req(Method::GET, "/v1/identity", loopback_peer(), false),
            "totally-wrong-token",
        ))
        .await
        .unwrap();
    assert_eq!(bad_tok.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_json(bad_tok).await["code"], "UNAUTHORIZED");

    // Valid non-admin token -> /v1/identity shows custom role & overrides, admin disable returns 403 ADMIN_ONLY.
    let id_resp = app
        .clone()
        .oneshot(with_bearer(
            make_req(Method::GET, "/v1/identity", loopback_peer(), false),
            USER_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(id_resp.status(), StatusCode::OK);
    let id_json = body_json(id_resp).await;
    assert_eq!(id_json["name"], "token:user");
    assert_eq!(id_json["role"], "agent");
    assert_eq!(id_json["admin"], false);
    assert_eq!(id_json["limits"]["max_leases"], 2);
    assert_eq!(id_json["limits"]["max_minutes"], 60);

    let dis_resp = app
        .oneshot(with_bearer(
            make_req(Method::POST, "/v1/devices/dev-1/disable", loopback_peer(), false),
            USER_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(dis_resp.status(), StatusCode::FORBIDDEN);
    assert_eq!(body_json(dis_resp).await["code"], "ADMIN_ONLY");
}

#[tokio::test]
async fn catalog_queue_refusal_reasons_and_sse_headers() {
    let (hub, _) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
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
    let rx = register_fake_agent(
        &hub,
        "agent-1",
        vec![ios_sim_device(
            "11111111-1111-4111-8111-111111111111",
            "iPhone 16",
            "18.5",
            DeviceState::Ready,
        )],
        vec![tpl],
        DeviceCapabilities::default(),
    )
    .await;
    let _agent = spawn_auto_ready_agent(hub.clone(), rx, None);
    let app = api::router(hub.clone());

    // 1. /v1/catalog exposes templates & platforms.
    let cat = app
        .clone()
        .oneshot(make_req(Method::GET, "/v1/catalog", loopback_peer(), false))
        .await
        .unwrap();
    assert_eq!(cat.status(), StatusCode::OK);
    let cat_json = body_json(cat).await;
    assert_eq!(cat_json["templates"].as_array().unwrap().len(), 1);
    assert_eq!(cat_json["platforms"][0]["platform"], "ios");

    // 2. Lease the only device, queue a second caller, then inspect /v1/queue refusal reasons.
    let first = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "platform": "ios" }),
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);

    // Spawn a queued waiter directly on hub.allocate so we can inspect /v1/queue.
    let hub_q = hub.clone();
    let waiter_task = tokio::spawn(async move {
        let p = crate::common::test_principal("token:ci", farm::hub::identity::Kind::Token, false);
        let _ = hub_q
            .allocate(
                &p,
                farm::proto::LeaseRequest {
                    platform: Some("ios".into()),
                    wait: Some(30),
                    run_id: Some("ci-q-1".into()),
                    ..Default::default()
                },
            )
            .await;
    });
    for _ in 0..16 {
        if hub.queue_len().await == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    let q_resp = app
        .clone()
        .oneshot(make_req(Method::GET, "/v1/queue", loopback_peer(), false))
        .await
        .unwrap();
    assert_eq!(q_resp.status(), StatusCode::OK);
    let q_json = body_json(q_resp).await;
    assert_eq!(q_json["waiting"].as_array().unwrap().len(), 1);
    let reasons = q_json["waiting"][0]["reasons"].as_array().unwrap();
    assert!(
        reasons
            .iter()
            .any(|r| r.as_str().unwrap().contains("leased by token:admin")),
        "expected refusal explanation, got {reasons:?}"
    );
    waiter_task.abort();

    // 3. /v1/events returns 200 text/event-stream.
    let ev_resp = app
        .oneshot(make_req(Method::GET, "/v1/events", loopback_peer(), false))
        .await
        .unwrap();
    assert_eq!(ev_resp.status(), StatusCode::OK);
    assert!(
        ev_resp.headers()[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .contains("text/event-stream")
    );
}

#[tokio::test]
async fn handover_token_allow_and_deny_matrix() {
    let (hub, _) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
    let rx = register_fake_agent(
        &hub,
        "agent-1",
        vec![
            android_device("HO01", "Pixel 9", "15"),
            android_device("HO02", "Pixel 8", "14"),
        ],
        Vec::new(),
        DeviceCapabilities::default(),
    )
    .await;
    let _agent = spawn_auto_ready_agent(hub.clone(), rx, None);
    let app = api::router(hub);

    // Admin creates two leases.
    let l1 = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_json_req(
                    Method::POST,
                    "/v1/leases",
                    loopback_peer(),
                    false,
                    &json!({ "device": "android-HO01", "agent_device": true }),
                ),
                ADMIN_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;
    let l2 = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_json_req(
                    Method::POST,
                    "/v1/leases",
                    loopback_peer(),
                    false,
                    &json!({ "device": "android-HO02" }),
                ),
                ADMIN_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;
    let l1_id = l1["id"].as_str().unwrap().to_string();
    let l2_id = l2["id"].as_str().unwrap().to_string();

    // Mint handover token for lease 1.
    let ho_resp = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                &format!("/v1/leases/{l1_id}/handover"),
                loopback_peer(),
                false,
                &json!({ "minutes": 15 }),
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(ho_resp.status(), StatusCode::OK);
    let ho = body_json(ho_resp).await;
    let ho_tok = ho["token"].as_str().unwrap().to_string();

    // Allowed: identity (role=handover, max_leases=0), get own lease, renew own lease.
    let id = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_req(Method::GET, "/v1/identity", loopback_peer(), false),
                &ho_tok,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(id["role"], "handover");
    assert_eq!(id["limits"]["max_leases"], 0);

    let get_own = app
        .clone()
        .oneshot(with_bearer(
            make_req(Method::GET, &format!("/v1/leases/{l1_id}"), loopback_peer(), false),
            &ho_tok,
        ))
        .await
        .unwrap();
    assert_eq!(get_own.status(), StatusCode::OK);

    let renew_own = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                &format!("/v1/leases/{l1_id}/renew"),
                loopback_peer(),
                false,
                &json!({ "minutes": 10 }),
            ),
            &ho_tok,
        ))
        .await
        .unwrap();
    assert_eq!(renew_own.status(), StatusCode::OK);

    // Denied (403 HANDOVER_RESTRICTED): fleet endpoints, other lease, re-handover, create lease.
    for (method, path) in [
        (Method::GET, "/v1/devices".to_string()),
        (Method::GET, "/v1/status".to_string()),
        (Method::GET, "/v1/catalog".to_string()),
        (Method::GET, "/v1/queue".to_string()),
        (Method::GET, "/v1/events".to_string()),
        (Method::GET, "/v1/audit".to_string()),
        (Method::GET, "/v1/leases".to_string()),
        (Method::GET, format!("/v1/leases/{l2_id}")),
        (Method::POST, format!("/v1/leases/{l1_id}/handover")),
        (Method::GET, "/v1/agent-device/health".to_string()),
    ] {
        let r = app
            .clone()
            .oneshot(with_bearer(make_req(method, &path, loopback_peer(), false), &ho_tok))
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::FORBIDDEN, "expected 403 on {path}");
        assert_eq!(body_json(r).await["code"], "HANDOVER_RESTRICTED");
    }

    // Allowed: release own lease, after which handover token is invalidated!
    let rel = app
        .clone()
        .oneshot(with_bearer(
            make_req(Method::DELETE, &format!("/v1/leases/{l1_id}"), loopback_peer(), false),
            &ho_tok,
        ))
        .await
        .unwrap();
    assert_eq!(rel.status(), StatusCode::OK);

    let after = app
        .oneshot(with_bearer(
            make_req(Method::GET, &format!("/v1/leases/{l1_id}"), loopback_peer(), false),
            &ho_tok,
        ))
        .await
        .unwrap();
    assert_eq!(after.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn unified_agent_device_health_and_lease_rpc_lifecycle() {
    let (hub, _) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
    let rx = register_fake_agent(
        &hub,
        "agent-1",
        vec![android_device("UNI01", "Pixel 9", "15")],
        Vec::new(),
        DeviceCapabilities::default(),
    )
    .await;
    let _agent = spawn_auto_ready_agent(hub.clone(), rx, None);
    let app = api::router(hub);

    // 1. Health endpoint advertises rpcProtocolVersion: 3 + checked-rpc.
    let h = app
        .clone()
        .oneshot(with_bearer(
            make_req(Method::GET, "/v1/agent-device/health", loopback_peer(), false),
            CI_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(h.status(), StatusCode::OK);
    let hj = body_json(h).await;
    assert_eq!(hj["ok"], true);
    assert_eq!(hj["rpcProtocolVersion"], 3);

    // 2. Allocate via /v1/agent-device/rpc/checked (hyphen alias!).
    let alloc = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_json_req(
                    Method::POST,
                    "/v1/agent-device/rpc/checked",
                    loopback_peer(),
                    false,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "agent-device.lease.allocate",
                        "params": { "platform": "android", "session": "sess-1" }
                    }),
                ),
                CI_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;
    let lease_id = alloc["result"]["leaseId"].as_str().unwrap().to_string();
    assert_ne!(lease_id, "");

    // 3. Heartbeat bound by session.
    let hb = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_json_req(
                    Method::POST,
                    "/v1/agent-device/rpc",
                    loopback_peer(),
                    false,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "agent_device.lease.heartbeat",
                        "params": { "session": "sess-1", "minutes": 45 }
                    }),
                ),
                CI_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(hb["result"]["ok"], true);
    assert_eq!(hb["result"]["leaseId"], lease_id);

    // 4. Unknown method returns JSON-RPC -32601.
    let unk = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_json_req(
                    Method::POST,
                    "/v1/agent-device/rpc",
                    loopback_peer(),
                    false,
                    &json!({ "jsonrpc": "2.0", "id": 3, "method": "agent_device.bogus", "params": {} }),
                ),
                CI_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(unk["error"]["code"], -32601);

    // 5. Release via JSON-RPC.
    let rel = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_json_req(
                    Method::POST,
                    "/v1/agent-device/rpc",
                    loopback_peer(),
                    false,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "agent-device.lease.release",
                        "params": { "session": "sess-1" }
                    }),
                ),
                CI_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(rel["result"]["ok"], true);

    // 6. Calling command after release returns -32001 (no active lease).
    let no_lease = body_json(
        app.oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/agent-device/rpc",
                loopback_peer(),
                false,
                &json!({
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "agent_device.command",
                    "params": { "command": "tap", "session": "sess-1" }
                }),
            ),
            CI_TOKEN,
        ))
        .await
        .unwrap(),
    )
    .await;
    assert_eq!(no_lease["error"]["code"], -32001);
}

#[tokio::test]
async fn release_by_run_tombstone_and_idempotency_key() {
    let (hub, _clock) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
    let rx = register_fake_agent(
        &hub,
        "agent-1",
        vec![
            android_device("RUN01", "Pixel 9", "15"),
            android_device("RUN02", "Pixel 8", "14"),
            android_device("RUN03", "Pixel 7", "14"),
        ],
        Vec::new(),
        DeviceCapabilities::default(),
    )
    .await;
    let _agent = spawn_auto_ready_agent(hub.clone(), rx, None);
    let app = api::router(Arc::clone(&hub));

    // 1. Idempotency-Key returns the exact same lease on retry without allocating a second device.
    let make_idem = || {
        let mut r = with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "platform": "android", "run_id": "run-alpha", "lease_id": "custom-alpha-1" }),
            ),
            CI_TOKEN,
        );
        r.headers_mut()
            .insert("idempotency-key", "retry-key-1".parse().unwrap());
        r
    };
    let a1 = body_json(app.clone().oneshot(make_idem()).await.unwrap()).await;
    let a2 = body_json(app.clone().oneshot(make_idem()).await.unwrap()).await;
    assert_eq!(a1["id"], "custom-alpha-1");
    assert_eq!(a2["id"], "custom-alpha-1");

    // 2. Reusing an active custom lease_id without Idempotency-Key returns 409 LEASE_ID_IN_USE.
    let dup = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "platform": "android", "lease_id": "custom-alpha-1" }),
            ),
            CI_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(dup.status(), StatusCode::CONFLICT);
    assert_eq!(body_json(dup).await["code"], "LEASE_ID_IN_USE");

    // 3. Allocate a second lease in run-alpha and one in run-beta.
    let _ = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "platform": "android", "run_id": "run-alpha" }),
            ),
            CI_TOKEN,
        ))
        .await
        .unwrap();
    let beta = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_json_req(
                    Method::POST,
                    "/v1/leases",
                    loopback_peer(),
                    false,
                    &json!({ "platform": "android", "run_id": "run-beta" }),
                ),
                CI_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;

    // 4. DELETE /v1/leases without ?run= returns 400.
    let bad_del = app
        .clone()
        .oneshot(with_bearer(
            make_req(Method::DELETE, "/v1/leases", loopback_peer(), false),
            CI_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(bad_del.status(), StatusCode::BAD_REQUEST);

    // 5. DELETE /v1/leases?run=run-alpha releases ONLY the 2 run-alpha leases, leaving run-beta active.
    let rel_run = app
        .clone()
        .oneshot(with_bearer(
            make_req(Method::DELETE, "/v1/leases?run=run-alpha", loopback_peer(), false),
            CI_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(rel_run.status(), StatusCode::OK);
    let rr = body_json(rel_run).await;
    assert_eq!(rr["run_id"], "run-alpha");
    assert_eq!(rr["released_leases"].as_array().unwrap().len(), 2);

    let beta_check = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_req(
                    Method::GET,
                    &format!("/v1/leases/{}", beta["id"].as_str().unwrap()),
                    loopback_peer(),
                    false,
                ),
                CI_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert!(beta_check["ended_at"].is_null());

    // 6. Reusing the ended custom lease_id within 24h returns 409 LEASE_ENDED tombstone!
    let tomb = app
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "platform": "android", "lease_id": "custom-alpha-1" }),
            ),
            CI_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(tomb.status(), StatusCode::CONFLICT);
    assert_eq!(body_json(tomb).await["code"], "LEASE_ENDED");
}

#[tokio::test]
async fn agent_drain_undrain_authz_status_queue_and_allocator() {
    let (hub, _) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
    let rx1 = register_fake_agent(
        &hub,
        "agent-1",
        vec![android_device("DRN01", "Pixel 9", "15")],
        Vec::new(),
        DeviceCapabilities {
            adb: true,
            screenshot: true,
            ..Default::default()
        },
    )
    .await;
    let rx2 = register_fake_agent(
        &hub,
        "agent-2",
        vec![android_device("DRN02", "Pixel 8", "14")],
        Vec::new(),
        DeviceCapabilities {
            adb: true,
            screenshot: true,
            ..Default::default()
        },
    )
    .await;
    let _a1 = spawn_auto_ready_agent(hub.clone(), rx1, None);
    let _a2 = spawn_auto_ready_agent(hub.clone(), rx2, None);
    let app = api::router(hub.clone());

    // 1. Non-admin -> 403 ADMIN_ONLY on drain & undrain
    let non_admin = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/agents/agent-1/drain",
                loopback_peer(),
                false,
                &json!({ "note": "maint" }),
            ),
            USER_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(non_admin.status(), StatusCode::FORBIDDEN);
    assert_eq!(body_json(non_admin).await["code"], "ADMIN_ONLY");

    // 2. Unknown agent -> 404 AGENT_NOT_FOUND
    let missing = app
        .clone()
        .oneshot(with_bearer(
            make_req(Method::POST, "/v1/agents/ghost/drain", loopback_peer(), false),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(body_json(missing).await["code"], "AGENT_NOT_FOUND");

    // 3. Acquire a lease on agent-1, mint a handover token, verify handover is blocked (403 HANDOVER_RESTRICTED)
    let lease_resp = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "device": "android-DRN01" }),
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(lease_resp.status(), StatusCode::OK);
    let lease_id = body_json(lease_resp).await["id"].as_str().unwrap().to_string();

    let ho_resp = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                &format!("/v1/leases/{lease_id}/handover"),
                loopback_peer(),
                false,
                &json!({ "minutes": 10 }),
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    let ho_tok = body_json(ho_resp).await["token"].as_str().unwrap().to_string();

    let ho_drain = app
        .clone()
        .oneshot(with_bearer(
            make_req(Method::POST, "/v1/agents/agent-1/drain", loopback_peer(), false),
            &ho_tok,
        ))
        .await
        .unwrap();
    assert_eq!(ho_drain.status(), StatusCode::FORBIDDEN);
    assert_eq!(body_json(ho_drain).await["code"], "HANDOVER_RESTRICTED");

    // 4. Admin drains agent-1 -> 204 No Content; status reports drained + note; active lease continues!
    let drain_ok = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/agents/agent-1/drain",
                loopback_peer(),
                false,
                &json!({ "note": "Xcode update" }),
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(drain_ok.status(), StatusCode::NO_CONTENT);

    let st = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_req(Method::GET, "/v1/status", loopback_peer(), false),
                ADMIN_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;
    let a1 = st["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == "agent-1")
        .unwrap();
    assert_eq!(a1["drained"], true);
    assert_eq!(a1["drain_note"], "Xcode update");

    // Active lease is still active and renewable
    let renew_resp = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                &format!("/v1/leases/{lease_id}/renew"),
                loopback_peer(),
                false,
                &json!({ "minutes": 30 }),
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(renew_resp.status(), StatusCode::OK);

    // Release active lease on agent-1; new lease targeting android-DRN01 is refused (503 NONE_FREE)
    let rel = app
        .clone()
        .oneshot(with_bearer(
            make_req(
                Method::DELETE,
                &format!("/v1/leases/{lease_id}"),
                loopback_peer(),
                false,
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(rel.status(), StatusCode::OK);

    let skipped = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "device": "android-DRN01" }),
            ),
            CI_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(skipped.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Unconstrained lease skips drained agent-1 and allocates agent-2's device
    let routed = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "platform": "android" }),
            ),
            CI_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(routed.status(), StatusCode::OK);
    assert_eq!(body_json(routed).await["device_id"], "android-DRN02");

    // 5. Queue waiter targeting android-DRN01 -> /v1/queue explains "agent 'agent-1' is drained"
    let hub_q = hub.clone();
    let waiter = tokio::spawn(async move {
        let p = crate::common::test_principal("token:ci", farm::hub::identity::Kind::Token, false);
        hub_q
            .allocate(
                &p,
                farm::proto::LeaseRequest {
                    device: Some("android-DRN01".into()),
                    wait: Some(15),
                    ..Default::default()
                },
            )
            .await
    });
    for _ in 0..32 {
        if hub.queue_len().await == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    let q_json = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_req(Method::GET, "/v1/queue", loopback_peer(), false),
                ADMIN_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;
    let reasons = q_json["waiting"][0]["reasons"].as_array().unwrap();
    assert!(
        reasons
            .iter()
            .any(|r| r.as_str().unwrap().contains("agent 'agent-1' is drained")),
        "expected drained reason, got {reasons:?}"
    );

    // 6. Undrain agent-1 -> 204 No Content and wakes queued waiter immediately!
    let undrain_ok = app
        .oneshot(with_bearer(
            make_req(Method::POST, "/v1/agents/agent-1/undrain", loopback_peer(), false),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(undrain_ok.status(), StatusCode::NO_CONTENT);

    let allocated = tokio::time::timeout(std::time::Duration::from_secs(3), waiter)
        .await
        .unwrap()
        .unwrap()
        .ok()
        .unwrap();
    assert_eq!(allocated.device_id, "android-DRN01");
}

#[tokio::test]
async fn agent_device_health_disabled_and_alloc_auto_requires_capability() {
    let (hub, _) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;

    let mut no_ad_dev = android_device("NOAD1", "Pixel 8", "14");
    no_ad_dev.capabilities.agent_device = false;
    let rx_no_ad = register_fake_agent(
        &hub,
        "agent-1",
        vec![no_ad_dev],
        Vec::new(),
        DeviceCapabilities {
            adb: true,
            agent_device: false,
            stream: true,
            mjpeg: true,
            screenshot: true,
        },
    )
    .await;

    let ad_dev = android_device("WITHAD1", "Pixel 9", "15");
    let rx_with_ad = register_fake_agent(
        &hub,
        "agent-2",
        vec![ad_dev],
        Vec::new(),
        DeviceCapabilities {
            adb: true,
            agent_device: true,
            stream: true,
            mjpeg: true,
            screenshot: true,
        },
    )
    .await;

    let _a1 = spawn_auto_ready_agent(hub.clone(), rx_no_ad, None);
    let _a2 = spawn_auto_ready_agent(hub.clone(), rx_with_ad, None);
    let app = api::router(hub.clone());

    // 1. Unconstrained request with agent_device: true automatically skips agent-1 (no agent-device)
    //    and allocates android-WITHAD1 on agent-2.
    let leased_ad = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "platform": "android", "agent_device": true }),
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(leased_ad.status(), StatusCode::OK);
    let leased_ad_json = body_json(leased_ad).await;
    assert_eq!(leased_ad_json["device_id"], "android-WITHAD1");
    let ad_lease_id = leased_ad_json["id"].as_str().unwrap().to_string();

    // Active lease with agent_device_token -> GET /v1/leases/{id}/agent-device/health returns 200 OK.
    let h_ok = app
        .clone()
        .oneshot(make_req(
            Method::GET,
            &format!("/v1/leases/{ad_lease_id}/agent-device/health"),
            loopback_peer(),
            false,
        ))
        .await
        .unwrap();
    assert_eq!(h_ok.status(), StatusCode::OK);
    assert_eq!(body_json(h_ok).await["ok"], true);

    // 2. While android-WITHAD1 is busy, queuing another unconstrained agent_device: true request
    //    reports "missing capability agent-device" for android-NOAD1 in /v1/queue.
    let hub_q = hub.clone();
    let waiter = tokio::spawn(async move {
        let p = crate::common::test_principal("token:ci", farm::hub::identity::Kind::Token, false);
        hub_q
            .allocate(
                &p,
                farm::proto::LeaseRequest {
                    platform: Some("android".into()),
                    agent_device: true,
                    wait: Some(15),
                    ..Default::default()
                },
            )
            .await
    });
    for _ in 0..32 {
        if hub.queue_len().await == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    let q_json = body_json(
        app.clone()
            .oneshot(with_bearer(
                make_req(Method::GET, "/v1/queue", loopback_peer(), false),
                ADMIN_TOKEN,
            ))
            .await
            .unwrap(),
    )
    .await;
    let reasons = q_json["waiting"][0]["reasons"].as_array().unwrap();
    assert!(
        reasons
            .iter()
            .any(|r| r.as_str() == Some("android-NOAD1: missing capability agent-device")),
        "expected missing capability agent-device reason, got {reasons:?}"
    );
    waiter.abort();

    // 3. Lease created with agent_device: false on android-NOAD1 -> /agent-device/health returns 400 AGENT_DEVICE_DISABLED.
    let leased_no_ad = app
        .clone()
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "platform": "android", "device": "android-NOAD1", "agent_device": false }),
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(leased_no_ad.status(), StatusCode::OK);
    let no_ad_id = body_json(leased_no_ad).await["id"].as_str().unwrap().to_string();

    let h_dis = app
        .clone()
        .oneshot(make_req(
            Method::GET,
            &format!("/v1/leases/{no_ad_id}/agent-device/health"),
            loopback_peer(),
            false,
        ))
        .await
        .unwrap();
    assert_eq!(h_dis.status(), StatusCode::BAD_REQUEST);
    assert_eq!(body_json(h_dis).await["code"], "AGENT_DEVICE_DISABLED");

    // 4. Targeting a specific device explicitly still allows reaching prepare even when agent_device: true.
    let _ = app
        .clone()
        .oneshot(with_bearer(
            make_req(
                Method::DELETE,
                &format!("/v1/leases/{no_ad_id}"),
                loopback_peer(),
                false,
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    let explicit = app
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "device": "android-NOAD1", "agent_device": true }),
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(explicit.status(), StatusCode::OK);
    assert_eq!(body_json(explicit).await["device_id"], "android-NOAD1");
}

#[tokio::test]
async fn prometheus_metrics_render_hub_agents_devices_leases_and_vlogs() {
    let mut cfg = test_hub_config(":memory:".into());
    cfg.victorialogs = Some(farm::hub::vlogs::VlogsConfig {
        url: "https://obs-ingest.example.com".into(),
        user: "devicefarm".into(),
        password_file: "/nonexistent".into(),
        app: "devicefarm".into(),
        grafana: None,
        batch: 100,
    });
    let (hub, clock) = in_memory_hub(cfg, BASE_TS).await;
    clock.advance(42);

    let mut phone = android_device("MET01", "SM-G980F", "16");
    phone.props.insert("battery".into(), "87".into());
    let mut vphone = farm::proto::DeviceInfo {
        id: "ios-vphone-1".into(),
        platform: Platform::Ios,
        kind: farm::proto::DeviceKind::Virtual,
        driver: Some(DriverKind::Vphone),
        serial: "vphone-1".into(),
        model: "iPhone17,3".into(),
        name: "vphone-1".into(),
        os_version: "26.5".into(),
        class: Some("phone".into()),
        state: DeviceState::Stopped,
        detail: None,
        tags: vec!["vphone".into()],
        capabilities: DeviceCapabilities::default(),
        props: std::collections::BTreeMap::new(),
    };
    vphone.props.insert("running".into(), "false".into());

    let rx = register_fake_agent(
        &hub,
        "agent-1",
        vec![phone, vphone],
        Vec::new(),
        DeviceCapabilities::default(),
    )
    .await;
    // Attach host health to agent-1; agent-2 stays configured but disconnected.
    if let Some(conn) = hub.agents.lock().await.get_mut("agent-1") {
        conn.host_health = Some(farm::proto::HostHealth {
            memory_total_bytes: Some(32 * 1024 * 1024 * 1024),
            memory_available_bytes: Some(16 * 1024 * 1024 * 1024),
            memory_pressure: 1,
            disks: vec![farm::proto::HostDisk {
                path: "/".into(),
                total_bytes: 500 * 1024 * 1024 * 1024,
                available_bytes: 60 * 1024 * 1024 * 1024,
            }],
        });
    }
    spawn_auto_ready_agent(hub.clone(), rx, None);

    // Create one active lease so leased/created counters are non-zero.
    let api_app = api::router(hub.clone());
    let create = api_app
        .oneshot(with_bearer(
            make_json_req(
                Method::POST,
                "/v1/leases",
                loopback_peer(),
                false,
                &json!({ "device": "android-MET01" }),
            ),
            ADMIN_TOKEN,
        ))
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);

    hub.metrics.record_vlogs_shipped(12, BASE_TS + 40);
    hub.metrics.record_vlogs_error();
    hub.metrics.record_auth_denied("adb");
    hub.metrics
        .record_prepare_failure("agent-1", Platform::Ios, farm::proto::DeviceKind::Virtual);

    let metrics_app = farm::hub::metrics::router(hub.clone());
    let health_resp = metrics_app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(Method::GET)
                .uri("/healthz")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health_resp.status(), StatusCode::OK);

    let resp = metrics_app
        .oneshot(
            axum::http::Request::builder()
                .method(Method::GET)
                .uri("/metrics")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = String::from_utf8(
        http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();

    assert!(body.contains("farm_hub_uptime_seconds 42\n"), "body:\n{body}");
    assert!(body.contains("farm_agent_connected{agent=\"agent-1\"} 1\n"));
    assert!(body.contains("farm_agent_connected{agent=\"agent-2\"} 0\n"));
    assert!(body.contains("farm_agent_host_memory_pressure{agent=\"agent-1\"} 1\n"));
    assert!(body.contains("farm_agent_host_disk_available_bytes{agent=\"agent-1\",path=\"/\"} 64424509440\n"));
    assert!(body.contains(
        "farm_device_online{device_id=\"android-MET01\",agent=\"agent-1\",platform=\"android\",kind=\"real\",driver=\"android-usb\",disabled=\"false\"} 1\n"
    ));
    assert!(body.contains(
        "farm_device_ready{device_id=\"ios-vphone-1\",agent=\"agent-1\",platform=\"ios\",kind=\"virtual\",driver=\"vphone\",disabled=\"false\"} 0\n"
    ));
    assert!(body.contains(
        "farm_device_leased{device_id=\"android-MET01\",agent=\"agent-1\",platform=\"android\",kind=\"real\"} 1\n"
    ));
    assert!(body.contains(
        "farm_device_battery_percent{device_id=\"android-MET01\",agent=\"agent-1\",platform=\"android\",kind=\"real\",disabled=\"false\"} 87\n"
    ));
    assert!(body.contains("farm_leases_active{platform=\"android\",kind=\"real\"} 1\n"));
    assert!(body.contains("farm_leases_created_total{platform=\"android\",kind=\"real\"} 1\n"));
    assert!(
        body.contains("farm_lease_prepare_failures_total{agent=\"agent-1\",platform=\"ios\",kind=\"virtual\"} 1\n")
    );
    assert!(body.contains("farm_auth_denied_total{kind=\"adb\"} 1\n"));
    assert!(body.contains("farm_vlogs_enabled 1\n"));
    assert!(body.contains("farm_vlogs_shipped_total 12\n"));
    assert!(body.contains("farm_vlogs_errors_total 1\n"));
    assert!(body.contains(&format!("farm_vlogs_last_success_timestamp_seconds {}\n", BASE_TS + 40)));
}

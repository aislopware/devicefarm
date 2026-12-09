#![allow(dead_code, clippy::all, clippy::pedantic)]

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Method, Request, header};
use axum::response::Response;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use farm::hub::identity::{Kind, Principal};
use farm::hub::{AgentConn, AgentCred, DevEntry, Hub, HubConfig, TokenCred, ViaProxy, api};
use farm::proto::{
    AgentMsg, CatalogTemplate, DeviceCapabilities, DeviceInfo, DeviceKind, DeviceState, DriverKind, HubEvent, HubMsg,
    Platform, StreamKind,
};
use farm::util::{FakeClock, sha256_hex};

/// Deterministic reference unix timestamp: 2025-06-15T15:06:40Z.
pub const BASE_TS: i64 = 1_750_000_000;

pub const AGENT_TOKEN: &str = "test-agent-token-001";
pub const CI_TOKEN: &str = "test-ci-token-001";
pub const ADMIN_TOKEN: &str = "test-admin-token-001";
pub const USER_TOKEN: &str = "test-user-token-001";

pub fn loopback_peer() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 45_001))
}

pub fn tailnet_peer(last_octet: u8) -> SocketAddr {
    SocketAddr::from(([100, 64, 0, last_octet], 45_002))
}

pub fn public_peer() -> SocketAddr {
    // RFC 5737 TEST-NET-1 documentation IP.
    SocketAddr::from(([192, 0, 2, 10], 45_003))
}

pub fn synthetic_png() -> Vec<u8> {
    vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 0]
}

pub fn synthetic_jpeg() -> Vec<u8> {
    vec![
        0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0x00, 0xff, 0xd9,
    ]
}

pub fn android_device(serial: &str, model: &str, os: &str) -> DeviceInfo {
    DeviceInfo {
        id: format!("android-{serial}"),
        platform: Platform::Android,
        kind: DeviceKind::Real,
        driver: Some(DriverKind::AndroidUsb),
        serial: serial.into(),
        model: model.into(),
        name: format!("Test {model}"),
        os_version: os.into(),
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
        props: BTreeMap::from([
            ("abi".into(), "arm64-v8a".into()),
            ("screen".into(), "1080x2400".into()),
        ]),
    }
}

pub fn android_emu_device(avd: &str, model: &str, os: &str, state: DeviceState) -> DeviceInfo {
    DeviceInfo {
        id: format!("android-emu-{avd}"),
        platform: Platform::Android,
        kind: DeviceKind::Virtual,
        driver: Some(DriverKind::AndroidEmulator),
        serial: avd.into(),
        model: model.into(),
        name: avd.into(),
        os_version: os.into(),
        class: Some("phone".into()),
        state,
        detail: None,
        tags: vec!["emulator".into(), "google_apis".into()],
        capabilities: DeviceCapabilities {
            adb: true,
            agent_device: true,
            stream: true,
            mjpeg: true,
            screenshot: true,
        },
        props: BTreeMap::from([
            ("avd".into(), avd.into()),
            ("image_tag".into(), "google_apis".into()),
            ("adb_server_port".into(), "5038".into()),
        ]),
    }
}

pub fn ios_sim_device(udid: &str, name: &str, os: &str, state: DeviceState) -> DeviceInfo {
    DeviceInfo {
        id: format!("ios-sim-{udid}"),
        platform: Platform::Ios,
        kind: DeviceKind::Virtual,
        driver: Some(DriverKind::IosSimulator),
        serial: udid.into(),
        model: name.into(),
        name: name.into(),
        os_version: os.into(),
        class: Some(if name.contains("iPad") { "tablet" } else { "phone" }.into()),
        state,
        detail: None,
        tags: vec!["simulator".into(), "slim".into()],
        capabilities: DeviceCapabilities {
            adb: false,
            agent_device: true,
            stream: true,
            mjpeg: true,
            screenshot: true,
        },
        props: BTreeMap::from([("udid".into(), udid.into())]),
    }
}

pub fn ios_vphone_device(name: &str, os: &str, state: DeviceState) -> DeviceInfo {
    DeviceInfo {
        id: format!("ios-vphone-{name}"),
        platform: Platform::Ios,
        kind: DeviceKind::Virtual,
        driver: Some(DriverKind::Vphone),
        serial: name.into(),
        model: "vphone".into(),
        name: name.into(),
        os_version: os.into(),
        class: Some("phone".into()),
        state,
        detail: None,
        tags: vec!["vphone".into()],
        capabilities: DeviceCapabilities {
            adb: false,
            agent_device: true,
            stream: true,
            mjpeg: true,
            screenshot: true,
        },
        props: BTreeMap::from([("udid".into(), format!("00000000-{name}"))]),
    }
}

pub fn ios_real_device(udid: &str, name: &str, os: &str) -> DeviceInfo {
    DeviceInfo {
        id: format!("ios-{udid}"),
        platform: Platform::Ios,
        kind: DeviceKind::Real,
        driver: Some(DriverKind::IosPhysical),
        serial: udid.into(),
        model: "iPhone 16".into(),
        name: name.into(),
        os_version: os.into(),
        class: Some("phone".into()),
        state: DeviceState::Ready,
        detail: None,
        tags: Vec::new(),
        capabilities: DeviceCapabilities {
            adb: false,
            agent_device: true,
            stream: false,
            mjpeg: false,
            screenshot: false,
        },
        props: BTreeMap::from([
            ("product".into(), "iPhone17,3".into()),
            ("transport".into(), "wired".into()),
        ]),
    }
}

pub fn test_principal(name: &str, kind: Kind, admin: bool) -> Principal {
    Principal {
        name: name.into(),
        kind,
        display_name: None,
        node_id: if kind == Kind::Tagged {
            Some("node-1".into())
        } else {
            None
        },
        node_name: if kind == Kind::Tagged {
            Some("runner-1".into())
        } else {
            None
        },
        tags: Vec::new(),
        ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        admin,
        role: None,
        max_leases_override: None,
        max_minutes_override: None,
        handover_lease_id: None,
    }
}

pub fn test_hub_config(db: String) -> HubConfig {
    HubConfig {
        listen: "127.0.0.1:0".into(),
        db,
        adb_port_base: 19_001,
        tailscale_socket: "/nonexistent/tailscaled.sock".into(),
        public_url: None,
        admins: vec!["alice@example.com".into()],
        allow_users: vec!["*@example.com".into()],
        allow_tags: vec!["tag:ci".into()],
        default_minutes: 30,
        max_minutes_user: 120,
        max_minutes_ci: 60,
        max_leases_user: 2,
        max_leases_ci: 4,
        sticky_days: 14,
        expire_every_secs: 10,
        agents: vec![
            AgentCred {
                id: "agent-1".into(),
                token_sha256: sha256_hex(AGENT_TOKEN),
            },
            AgentCred {
                id: "agent-2".into(),
                token_sha256: sha256_hex("test-agent-token-002"),
            },
        ],
        tokens: vec![
            TokenCred {
                name: "ci".into(),
                sha256: sha256_hex(CI_TOKEN),
                admin: false,
                role: Some("ci".into()),
                max_leases: None,
                max_minutes: None,
            },
            TokenCred {
                name: "admin".into(),
                sha256: sha256_hex(ADMIN_TOKEN),
                admin: true,
                role: Some("admin".into()),
                max_leases: Some(16),
                max_minutes: Some(480),
            },
            TokenCred {
                name: "user".into(),
                sha256: sha256_hex(USER_TOKEN),
                admin: false,
                role: Some("agent".into()),
                max_leases: Some(2),
                max_minutes: Some(60),
            },
        ],
        proxy_listen: None,
        metrics_listen: None,
        tailnet_only: false,
        victorialogs: None,
        releases: None,
    }
}

pub async fn in_memory_hub(mut cfg: HubConfig, start_ts: i64) -> (Arc<Hub>, Arc<FakeClock>) {
    cfg.db = ":memory:".into();
    let clock = Arc::new(FakeClock::new(start_ts));
    let hub = Hub::open_with_clock(cfg, clock.clone())
        .await
        .expect("open in-memory hub");
    (hub, clock)
}

/// Register an in-memory fake agent + devices directly into `Hub` without opening any TCP/WS sockets.
pub async fn register_fake_agent(
    hub: &Arc<Hub>,
    agent_id: &str,
    devices: Vec<DeviceInfo>,
    catalog: Vec<CatalogTemplate>,
    caps: DeviceCapabilities,
) -> mpsc::Receiver<HubMsg> {
    let (tx, rx) = mpsc::channel(64);
    let conn_id = hub.next_conn.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let (drained, drain_note) = match hub.drained_agents.lock().await.get(agent_id) {
        Some(note) => (true, note.clone()),
        None => (false, None),
    };
    hub.agents.lock().await.insert(
        agent_id.into(),
        AgentConn {
            tx,
            hostname: format!("{agent_id}.test.local"),
            version: env!("CARGO_PKG_VERSION").into(),
            agent_device_version: caps.agent_device.then(|| "0.14.0".into()),
            capabilities: caps,
            catalog,
            conn_id,
            drained,
            drain_note,
            host_health: None,
        },
    );
    let now = hub.now();
    let mut next_port: u16 = hub.cfg.adb_port_base;
    {
        let devs = hub.devices.read().await;
        for d in devs.values() {
            if let Some(p) = d.adb_port {
                next_port = next_port.max(p + 1);
            }
        }
    }
    for info in devices {
        let port = if info.platform == Platform::Android {
            let p = next_port;
            next_port += 1;
            Some(p)
        } else {
            None
        };
        sqlx::query(
            "INSERT INTO devices (id, platform, kind, serial, model, name, os_version, agent_id, adb_port, first_seen, last_seen)
             VALUES (?,?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(id) DO UPDATE SET model=excluded.model, name=excluded.name, os_version=excluded.os_version,
                agent_id=excluded.agent_id, last_seen=excluded.last_seen",
        )
        .bind(&info.id)
        .bind(info.platform.as_str())
        .bind(info.kind.as_str())
        .bind(&info.serial)
        .bind(&info.model)
        .bind(&info.name)
        .bind(&info.os_version)
        .bind(agent_id)
        .bind(port.map(i64::from))
        .bind(now)
        .bind(now)
        .execute(&hub.db)
        .await
        .expect("insert device");

        hub.devices.write().await.insert(
            info.id.clone(),
            DevEntry {
                info,
                agent: agent_id.into(),
                online: true,
                disabled: false,
                adb_port: port,
            },
        );
    }
    rx
}

/// Spawn a lightweight in-process loop that automatically marks every `HubMsg::LeaseStart` ready.
pub fn spawn_auto_ready_agent(
    hub: Arc<Hub>,
    mut rx: mpsc::Receiver<HubMsg>,
    ad_token: Option<String>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if let HubMsg::LeaseStart { lease_id, options, .. } = msg {
                let tok = if options.agent_device {
                    ad_token.clone().or_else(|| Some(format!("ad-tok-{lease_id}")))
                } else {
                    None
                };
                if let Some(waiter) = hub.pending_ready.lock().await.remove(&lease_id) {
                    let _ = waiter.send(AgentMsg::LeaseReady {
                        lease_id,
                        ok: true,
                        error: None,
                        agent_device_token: tok,
                    });
                }
            }
        }
    })
}

pub fn make_req(method: Method, uri: &str, peer: SocketAddr, via_proxy: bool) -> Request<Body> {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "farm.example.com")
        .body(Body::empty())
        .expect("build request");
    req.extensions_mut().insert(ConnectInfo(peer));
    req.extensions_mut().insert(ViaProxy(via_proxy));
    req
}

pub fn make_json_req(method: Method, uri: &str, peer: SocketAddr, via_proxy: bool, body: &Value) -> Request<Body> {
    let bytes = serde_json::to_vec(body).expect("serialize json body");
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "farm.example.com")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(bytes))
        .expect("build json request");
    req.extensions_mut().insert(ConnectInfo(peer));
    req.extensions_mut().insert(ViaProxy(via_proxy));
    req
}

pub async fn body_bytes(resp: Response) -> Vec<u8> {
    axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .expect("read response body")
        .to_vec()
}

pub async fn body_text(resp: Response) -> String {
    String::from_utf8_lossy(&body_bytes(resp).await).into_owned()
}

pub async fn body_json(resp: Response) -> Value {
    let bytes = body_bytes(resp).await;
    serde_json::from_slice(&bytes).unwrap_or_else(|e| {
        panic!("invalid JSON body ({e}): {}", String::from_utf8_lossy(&bytes));
    })
}

/// Event recorded by the fake WebSocket agent in [`TestFarm`].
#[derive(Debug, Clone)]
pub enum RecordedAgentEvent {
    LeaseStart {
        lease_id: String,
        device_id: String,
        holder: String,
    },
    LeaseEnd {
        lease_id: String,
        device_id: String,
        reason: String,
        stop: bool,
    },
    OpenStream {
        stream_id: String,
        device_id: String,
        kind: StreamKind,
    },
    InputFrame(Vec<u8>),
    ProxyRequest {
        path: String,
        body: Vec<u8>,
        auth: Option<String>,
    },
}

/// Real loopback TCP hub + fake WebSocket agent for fast, event-driven E2E tests.
pub struct TestFarm {
    pub hub: Arc<Hub>,
    pub clock: Arc<FakeClock>,
    pub base_url: String,
    pub ws_base_url: String,
    pub events: Arc<Mutex<Vec<RecordedAgentEvent>>>,
    pub prepare_error: Arc<Mutex<Option<String>>>,
    pub screenshot_bytes: Arc<Mutex<Option<Vec<u8>>>>,
    pub proxy_responder: Arc<Mutex<Option<Arc<dyn Fn(&str, &[u8]) -> (u16, String, Vec<u8>) + Send + Sync>>>>,
    server_task: JoinHandle<()>,
    agent_task: JoinHandle<()>,
    _dir: Option<tempfile::TempDir>,
}

impl TestFarm {
    pub async fn start(devices: Vec<DeviceInfo>) -> Self {
        Self::start_with_cfg(test_hub_config(":memory:".into()), devices, Vec::new()).await
    }

    pub async fn start_with_cfg(mut cfg: HubConfig, devices: Vec<DeviceInfo>, catalog: Vec<CatalogTemplate>) -> Self {
        farm::util::install_tls_provider();
        let dir = if cfg.db == ":memory:" {
            None
        } else {
            Some(tempfile::tempdir().expect("tempdir"))
        };
        if let Some(ref d) = dir {
            cfg.db = d.path().join("farm.db").display().to_string();
        }
        let clock = Arc::new(FakeClock::new(BASE_TS));
        let hub = Hub::open_with_clock(cfg, clock.clone()).await.expect("open hub");

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind hub");
        let addr = listener.local_addr().expect("hub addr");
        let base_url = format!("http://{addr}");
        let ws_base_url = format!("ws://{addr}");

        let app = api::router(hub.clone()).layer(axum::Extension(ViaProxy(false)));
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await;
        });

        let events = Arc::new(Mutex::new(Vec::new()));
        let prepare_error = Arc::new(Mutex::new(None));
        let screenshot_bytes = Arc::new(Mutex::new(Some(synthetic_png())));
        let proxy_responder: Arc<Mutex<Option<Arc<dyn Fn(&str, &[u8]) -> (u16, String, Vec<u8>) + Send + Sync>>>> =
            Arc::new(Mutex::new(None));

        let mut ev_rx = hub.events.subscribe();
        let expected_devs = devices.len();
        let agent_task = spawn_fake_ws_agent(
            ws_base_url.clone(),
            AGENT_TOKEN.into(),
            devices,
            catalog,
            events.clone(),
            prepare_error.clone(),
            screenshot_bytes.clone(),
            proxy_responder.clone(),
        );

        // Wait on real hub events instead of sleep-polling!
        let mut connected = false;
        let mut seen_devs = 0usize;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !(connected && seen_devs >= expected_devs) {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                break;
            }
            match tokio::time::timeout(rem, ev_rx.recv()).await {
                Ok(Ok((_, HubEvent::AgentChanged { online: true, .. }))) => connected = true,
                Ok(Ok((_, HubEvent::DeviceChanged { .. }))) => seen_devs += 1,
                Ok(Ok(_)) => {}
                _ => break,
            }
        }

        Self {
            hub,
            clock,
            base_url,
            ws_base_url,
            events,
            prepare_error,
            screenshot_bytes,
            proxy_responder,
            server_task,
            agent_task,
            _dir: dir,
        }
    }

    pub fn client(&self, token: Option<&str>) -> farm::api::FarmClient {
        farm::api::FarmClient::new(self.base_url.clone(), token.map(str::to_string)).expect("build FarmClient")
    }

    pub fn stop_agent(&self) {
        self.agent_task.abort();
    }
}

impl Drop for TestFarm {
    fn drop(&mut self) {
        self.agent_task.abort();
        self.server_task.abort();
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_fake_ws_agent(
    ws_base: String,
    token: String,
    devices: Vec<DeviceInfo>,
    catalog: Vec<CatalogTemplate>,
    events: Arc<Mutex<Vec<RecordedAgentEvent>>>,
    prepare_error: Arc<Mutex<Option<String>>>,
    screenshot_bytes: Arc<Mutex<Option<Vec<u8>>>>,
    proxy_responder: Arc<Mutex<Option<Arc<dyn Fn(&str, &[u8]) -> (u16, String, Vec<u8>) + Send + Sync>>>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut req = format!("{ws_base}/agent/connect")
            .into_client_request()
            .expect("agent ws request");
        req.headers_mut().insert(
            header::AUTHORIZATION,
            format!("Bearer {token}").parse().expect("auth header"),
        );
        let (ws, _) = tokio_tungstenite::connect_async(req).await.expect("connect fake agent");
        let (mut tx, mut rx) = ws.split();

        let hello = AgentMsg::Hello {
            agent_id: "agent-1".into(),
            hostname: "test-host.local".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            agent_device_version: Some("0.14.0".into()),
            capabilities: DeviceCapabilities {
                adb: true,
                agent_device: true,
                stream: true,
                mjpeg: true,
                screenshot: true,
            },
            catalog: catalog.clone(),
        };
        let _ = tx
            .send(WsMsg::Text(serde_json::to_string(&hello).unwrap().into()))
            .await;
        let inv = AgentMsg::Inventory { devices, catalog };
        let _ = tx.send(WsMsg::Text(serde_json::to_string(&inv).unwrap().into())).await;

        while let Some(Ok(raw_msg)) = rx.next().await {
            let txt = match raw_msg {
                WsMsg::Text(t) => t,
                WsMsg::Ping(p) => {
                    let _ = tx.send(WsMsg::Pong(p)).await;
                    continue;
                }
                WsMsg::Close(_) => break,
                _ => continue,
            };
            let Ok(msg) = serde_json::from_str::<HubMsg>(&txt) else {
                continue;
            };
            match msg {
                HubMsg::LeaseStart {
                    lease_id,
                    device_id,
                    holder,
                    options,
                } => {
                    events.lock().await.push(RecordedAgentEvent::LeaseStart {
                        lease_id: lease_id.clone(),
                        device_id,
                        holder,
                    });
                    let err = prepare_error.lock().await.clone();
                    let reply = match err {
                        Some(e) => AgentMsg::LeaseReady {
                            lease_id,
                            ok: false,
                            error: Some(e),
                            agent_device_token: None,
                        },
                        None => AgentMsg::LeaseReady {
                            lease_id: lease_id.clone(),
                            ok: true,
                            error: None,
                            agent_device_token: options.agent_device.then(|| format!("ad-tok-{lease_id}")),
                        },
                    };
                    let _ = tx
                        .send(WsMsg::Text(serde_json::to_string(&reply).unwrap().into()))
                        .await;
                }
                HubMsg::LeaseEnd {
                    lease_id,
                    device_id,
                    reason,
                    stop,
                } => {
                    events.lock().await.push(RecordedAgentEvent::LeaseEnd {
                        lease_id,
                        device_id,
                        reason,
                        stop,
                    });
                }
                HubMsg::OpenStream {
                    stream_id,
                    device_id,
                    kind,
                } => {
                    events.lock().await.push(RecordedAgentEvent::OpenStream {
                        stream_id: stream_id.clone(),
                        device_id,
                        kind: kind.clone(),
                    });
                    let ws_base2 = ws_base.clone();
                    let tok2 = token.clone();
                    let ss = screenshot_bytes.clone();
                    let evs = events.clone();
                    let pr = proxy_responder.clone();
                    tokio::spawn(async move {
                        handle_fake_stream(ws_base2, tok2, stream_id, kind, ss, evs, pr).await;
                    });
                }
            }
        }
    })
}

async fn handle_fake_stream(
    ws_base: String,
    token: String,
    stream_id: String,
    kind: StreamKind,
    screenshot_bytes: Arc<Mutex<Option<Vec<u8>>>>,
    events: Arc<Mutex<Vec<RecordedAgentEvent>>>,
    proxy_responder: Arc<Mutex<Option<Arc<dyn Fn(&str, &[u8]) -> (u16, String, Vec<u8>) + Send + Sync>>>>,
) {
    let mut req = format!("{ws_base}/agent/stream/{stream_id}")
        .into_client_request()
        .expect("stream ws req");
    req.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {token}").parse().expect("auth header"),
    );
    let Ok((mut ws, _)) = tokio_tungstenite::connect_async(req).await else {
        return;
    };
    match kind {
        StreamKind::Screenshot => {
            if let Some(bytes) = screenshot_bytes.lock().await.clone() {
                let _ = ws.send(WsMsg::Binary(bytes.into())).await;
            }
            let _ = ws.send(WsMsg::Close(None)).await;
        }
        StreamKind::Video { .. } => {
            let chunk = farm::agent::stream::encode_video_frame(farm::agent::stream::TAG_SEED_JPEG, &synthetic_jpeg());
            let _ = ws.send(WsMsg::Binary(chunk.into())).await;
            // Stay open until hub cancels/closes.
            while let Some(Ok(m)) = ws.next().await {
                if matches!(m, WsMsg::Close(_)) {
                    break;
                }
            }
        }
        StreamKind::Mjpeg { .. } => {
            let frame = farm::agent::stream::encode_len_prefixed(&synthetic_jpeg());
            let _ = ws.send(WsMsg::Binary(frame.into())).await;
            while let Some(Ok(m)) = ws.next().await {
                if matches!(m, WsMsg::Close(_)) {
                    break;
                }
            }
        }
        StreamKind::Input { .. } => {
            let admitted = farm::agent::stream::encode_len_prefixed(&farm::agent::stream::encode_server_frame(
                farm::agent::stream::SERVER_ADMITTED,
                &serde_json::json!({}),
            ));
            let _ = ws.send(WsMsg::Binary(admitted.into())).await;
            let cfg = farm::agent::stream::encode_len_prefixed(&farm::agent::stream::encode_server_frame(
                farm::agent::stream::SERVER_SCREEN_CONFIG,
                &serde_json::json!({ "width": 1080, "height": 2400, "orientation": "portrait" }),
            ));
            let _ = ws.send(WsMsg::Binary(cfg.into())).await;
            let mut buf = Vec::new();
            while let Some(Ok(m)) = ws.next().await {
                match m {
                    WsMsg::Binary(b) => {
                        buf.extend_from_slice(&b);
                        while let Some(frame) = farm::agent::stream::take_len_prefixed(&mut buf) {
                            events.lock().await.push(RecordedAgentEvent::InputFrame(frame));
                        }
                    }
                    WsMsg::Close(_) => break,
                    _ => {}
                }
            }
        }
        StreamKind::AgentDevice { .. } => {
            // Minimal HTTP/1.1 responder over the stream WS.
            let mut raw = Vec::new();
            while let Some(Ok(m)) = ws.next().await {
                if let WsMsg::Binary(b) = m {
                    raw.extend_from_slice(&b);
                    if let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        let hdr_str = String::from_utf8_lossy(&raw[..hdr_end]).to_string();
                        let cl: usize = hdr_str
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse().ok())?
                            })
                            .unwrap_or(0);
                        if raw.len() >= hdr_end + 4 + cl {
                            let req_line = hdr_str.lines().next().unwrap_or("");
                            let path = req_line.split_whitespace().nth(1).unwrap_or("/").to_string();
                            let auth = hdr_str.lines().find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("authorization").then(|| v.trim().to_string())
                            });
                            let body = raw[hdr_end + 4..hdr_end + 4 + cl].to_vec();
                            events.lock().await.push(RecordedAgentEvent::ProxyRequest {
                                path: path.clone(),
                                body: body.clone(),
                                auth,
                            });
                            let (status, ctype, resp_body) = if let Some(f) = proxy_responder.lock().await.clone() {
                                f(&path, &body)
                            } else {
                                (
                                    200,
                                    "application/json".into(),
                                    serde_json::to_vec(&serde_json::json!({
                                        "jsonrpc": "2.0",
                                        "id": 1,
                                        "result": { "echoPath": path, "echoBody": String::from_utf8_lossy(&body) }
                                    }))
                                    .unwrap(),
                                )
                            };
                            let resp = format!(
                                "HTTP/1.1 {status} OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                resp_body.len()
                            );
                            let mut out = resp.into_bytes();
                            out.extend_from_slice(&resp_body);
                            let _ = ws.send(WsMsg::Binary(out.into())).await;
                            let _ = ws.send(WsMsg::Close(None)).await;
                            break;
                        }
                    }
                } else if matches!(m, WsMsg::Close(_)) {
                    break;
                }
            }
        }
        StreamKind::Logs { lines, filter, .. } => {
            let text = format!(
                "I/FakeAgent: lines={lines}\nE/FakeAgent: filter={}\n",
                filter.as_deref().unwrap_or("none")
            );
            let _ = ws.send(WsMsg::Binary(text.into_bytes().into())).await;
            let _ = ws.send(WsMsg::Close(None)).await;
        }
        StreamKind::Adb => {
            let _ = ws.send(WsMsg::Close(None)).await;
        }
    }
}

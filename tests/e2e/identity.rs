//! E2E test of Tailscale LocalAPI WhoIs over Unix socket + PROXY protocol v2 listener (`proxy_listen`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UnixListener};

use farm::hub;
use farm::hub::ViaProxy;
use farm::hub::proxyproto::ProxyListener;

use crate::common::test_hub_config;

fn proxy_v2_v4(src: [u8; 4], sport: u16) -> Vec<u8> {
    let mut h = Vec::from(&b"\r\n\r\n\0\r\nQUIT\n"[..]);
    h.extend_from_slice(&[0x21, 0x11, 0x00, 0x0c]);
    h.extend_from_slice(&src);
    h.extend_from_slice(&[127, 0, 0, 1]);
    h.extend_from_slice(&sport.to_be_bytes());
    h.extend_from_slice(&8780u16.to_be_bytes());
    h
}

async fn send_proxied_get(proxy_addr: SocketAddr, src_ip: [u8; 4], path: &str) -> (u16, String) {
    let mut s = TcpStream::connect(proxy_addr).await.unwrap();
    s.write_all(&proxy_v2_v4(src_ip, 50_000)).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: farm.example.com\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).to_string();
    let status: u16 = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b).to_string();
    (status, body)
}

#[tokio::test]
async fn tailscale_whois_and_proxy_v2_identity_enforcement() {
    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("tailscaled.sock");
    let unix = UnixListener::bind(&sock_path).unwrap();
    let whois_hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = whois_hits.clone();

    let fake_ts = tokio::spawn(async move {
        while let Ok((mut s, _)) = unix.accept().await {
            let hits = hits_srv.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                hits.fetch_add(1, Ordering::SeqCst);
                let (status, body) = if req.contains("100.64.0.42") {
                    (
                        "200 OK",
                        json!({
                            "Node": { "StableID": "node-alice", "ComputedName": "alice-laptop" },
                            "UserProfile": { "LoginName": "alice@example.com", "DisplayName": "Alice Example" }
                        })
                        .to_string(),
                    )
                } else if req.contains("100.64.0.99") {
                    (
                        "200 OK",
                        json!({
                            "Node": { "StableID": "node-mallory", "ComputedName": "mallory-laptop" },
                            "UserProfile": { "LoginName": "mallory@other.test", "DisplayName": "Mallory" }
                        })
                        .to_string(),
                    )
                } else {
                    ("404 Not Found", "not found".into())
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });

    let mut cfg = test_hub_config(":memory:".into());
    cfg.tailscale_socket = sock_path.display().to_string();
    cfg.tailnet_only = true;
    let hub = hub::Hub::open(cfg).await.unwrap();

    let proxy_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_tcp.local_addr().unwrap();
    let proxy_listener = ProxyListener::new(proxy_tcp).unwrap();
    let proxy_app = hub::api::router(hub.clone()).layer(axum::Extension(ViaProxy(true)));
    let srv = tokio::spawn(async move {
        let _ = axum::serve(
            axum::serve::ListenerExt::tap_io(proxy_listener, |_| {}),
            proxy_app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    // 1. Allowed tailnet admin user (`100.64.0.42` -> alice@example.com, admin=true).
    let (s1, b1) = send_proxied_get(proxy_addr, [100, 64, 0, 42], "/v1/whoami").await;
    assert_eq!(s1, 200);
    let w1: Value = serde_json::from_str(&b1).unwrap();
    assert_eq!(w1["principal"], "alice@example.com");
    assert_eq!(w1["admin"], true);

    // 2. Second request from same IP hits the 60s WhoIs cache (whois_hits stays 1!).
    let (s1b, _) = send_proxied_get(proxy_addr, [100, 64, 0, 42], "/v1/whoami").await;
    assert_eq!(s1b, 200);
    assert_eq!(whois_hits.load(Ordering::SeqCst), 1);

    // 3. Disallowed tailnet user (`100.64.0.99` -> mallory@other.test) gets 403 FORBIDDEN.
    let (s2, b2) = send_proxied_get(proxy_addr, [100, 64, 0, 99], "/v1/whoami").await;
    assert_eq!(s2, 403);
    let e2: Value = serde_json::from_str(&b2).unwrap();
    assert_eq!(e2["code"], "FORBIDDEN");

    // 4. Non-tailnet public IP (`192.0.2.5`) is blocked by `tailnet_only` -> 403 TAILNET_ONLY.
    let (s3, b3) = send_proxied_get(proxy_addr, [192, 0, 2, 5], "/v1/whoami").await;
    assert_eq!(s3, 403);
    let e3: Value = serde_json::from_str(&b3).unwrap();
    assert_eq!(e3["code"], "TAILNET_ONLY");

    srv.abort();
    fake_ts.abort();
}

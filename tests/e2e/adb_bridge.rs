//! E2E test of `adb::serve_bridge` against a fake local ADB server over loopback TCP.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

use farm::adb;

const A_CNXN: u32 = 0x4e58_4e43;
const A_OPEN: u32 = 0x4e45_504f;
const A_OKAY: u32 = 0x5941_4b4f;
const A_CLSE: u32 = 0x4553_4c43;
const A_WRTE: u32 = 0x4554_5257;

async fn read_hex_req(s: &mut TcpStream) -> Option<String> {
    let mut len = [0u8; 4];
    s.read_exact(&mut len).await.ok()?;
    let n = usize::from_str_radix(std::str::from_utf8(&len).ok()?, 16).ok()?;
    let mut buf = vec![0u8; n];
    s.read_exact(&mut buf).await.ok()?;
    Some(String::from_utf8_lossy(&buf).into_owned())
}

async fn write_hex_reply(s: &mut TcpStream, body: &str) {
    let _ = s.write_all(b"OKAY").await;
    let _ = s.write_all(format!("{:04x}{body}", body.len()).as_bytes()).await;
}

async fn read_adb_pkt<R: AsyncReadExt + Unpin>(r: &mut R) -> (u32, u32, u32, Vec<u8>) {
    let mut h = [0u8; 24];
    r.read_exact(&mut h).await.unwrap();
    let (cmd, arg0, arg1, len) = adb::parse_header(&h, 256 * 1024).unwrap();
    let mut data = vec![0u8; len as usize];
    r.read_exact(&mut data).await.unwrap();
    (cmd, arg0, arg1, data)
}

#[tokio::test]
async fn adb_bridge_handshake_shell_and_reverse_forward_cleanup() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    assert!(adb::use_server(addr.to_string()));

    let reverse_port: Arc<Mutex<Option<u16>>> = Arc::new(Mutex::new(None));
    let killed_rules: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let rp_srv = reverse_port.clone();
    let kr_srv = killed_rules.clone();

    let fake_adb = tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            let rp = rp_srv.clone();
            let kr = kr_srv.clone();
            tokio::spawn(async move {
                let Some(req) = read_hex_req(&mut s).await else {
                    return;
                };
                if req == "host-serial:TESTANDROID01:features" {
                    write_hex_reply(&mut s, "shell_v2,cmd,delayed_ack,stat_v2").await;
                    return;
                }
                if req == "host:transport:TESTANDROID01" {
                    let _ = s.write_all(b"OKAY").await;
                    let Some(svc) = read_hex_req(&mut s).await else {
                        return;
                    };
                    if svc.starts_with("exec:getprop") {
                        let _ = s.write_all(b"OKAY").await;
                        let _ = s.write_all(b"pixel9\nPixel 9\npanther\n").await;
                    } else if svc == "shell:echo hello-farm" {
                        let _ = s.write_all(b"OKAY").await;
                        let _ = s.write_all(b"hello-farm\n").await;
                    } else if let Some(rest) = svc.strip_prefix("reverse:forward:") {
                        let _ = s.write_all(b"OKAY").await;
                        if let Some((_, rhs)) = rest.split_once(";tcp:")
                            && let Ok(p) = rhs.parse::<u16>()
                        {
                            *rp.lock().await = Some(p);
                        }
                        let _ = s.write_all(b"OKAY").await;
                    } else if let Some(rule) = svc.strip_prefix("reverse:killforward:") {
                        let _ = s.write_all(b"OKAY").await;
                        kr.lock().await.push(rule.to_string());
                    } else {
                        let _ = s.write_all(b"FAIL0007unknown").await;
                    }
                }
            });
        }
    });

    let (bridge_io, mut client) = tokio::io::duplex(64 * 1024);
    let bridge_task = tokio::spawn(adb::serve_bridge(bridge_io, "TESTANDROID01".into()));

    // 1. CNXN handshake: bridge strips `delayed_ack` from device features.
    client
        .write_all(&adb::encode(
            A_CNXN,
            0x0100_0001,
            256 * 1024,
            b"host::features=shell_v2",
        ))
        .await
        .unwrap();
    let (cmd, _, _, banner_bytes) = read_adb_pkt(&mut client).await;
    assert_eq!(cmd, A_CNXN);
    let banner = String::from_utf8_lossy(&banner_bytes);
    assert!(banner.contains("ro.product.model=Pixel 9"), "banner={banner}");
    assert!(
        !banner.contains("delayed_ack"),
        "delayed_ack must be stripped: {banner}"
    );

    // 2. Shell stream OPEN -> OKAY -> WRTE -> OKAY -> CLSE.
    client
        .write_all(&adb::encode(A_OPEN, 7, 0, b"shell:echo hello-farm\0"))
        .await
        .unwrap();
    let (c1, local_id, remote_id, _) = read_adb_pkt(&mut client).await;
    assert_eq!((c1, remote_id), (A_OKAY, 7));
    let (c2, _, _, out) = read_adb_pkt(&mut client).await;
    assert_eq!(c2, A_WRTE);
    assert_eq!(out, b"hello-farm\n");
    client.write_all(&adb::encode(A_OKAY, 7, local_id, &[])).await.unwrap();
    let (c3, _, _, _) = read_adb_pkt(&mut client).await;
    assert_eq!(c3, A_CLSE);

    // 3. `adb reverse`: client registers tcp:8081 -> tcp:9091, bridge binds a loopback port and forwards!
    client
        .write_all(&adb::encode(A_OPEN, 8, 0, b"reverse:forward:tcp:8081;tcp:9091\0"))
        .await
        .unwrap();
    let (rc1, r_local, r_remote, _) = read_adb_pkt(&mut client).await;
    assert_eq!((rc1, r_remote), (A_OKAY, 8));
    let (rc2, _, _, _) = read_adb_pkt(&mut client).await;
    assert_eq!(rc2, A_WRTE);
    client.write_all(&adb::encode(A_OKAY, 8, r_local, &[])).await.unwrap();
    let (rc3, _, _, _) = read_adb_pkt(&mut client).await;
    assert_eq!(rc3, A_CLSE);

    let bound_port = reverse_port.lock().await.expect("reverse listener port bound");
    let mut dev_conn = TcpStream::connect(("127.0.0.1", bound_port)).await.unwrap();
    dev_conn.write_all(b"ping").await.unwrap();

    // Bridge opens a stream back toward the client for `tcp:9091`.
    let (rev_open, rev_local, _, svc_bytes) = read_adb_pkt(&mut client).await;
    assert_eq!(rev_open, A_OPEN);
    assert_eq!(svc_bytes, b"tcp:9091\0");
    client
        .write_all(&adb::encode(A_OKAY, 99, rev_local, &[]))
        .await
        .unwrap();
    let (rev_wrte, _, _, payload) = read_adb_pkt(&mut client).await;
    assert_eq!(rev_wrte, A_WRTE);
    assert_eq!(payload, b"ping");

    // 4. Dropping client disconnects bridge and cleans up reverse rule via `reverse:killforward:tcp:8081`.
    drop(dev_conn);
    drop(client);
    tokio::time::timeout(Duration::from_secs(3), bridge_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        killed_rules.lock().await.iter().any(|r| r == "tcp:8081"),
        "expected reverse:killforward:tcp:8081 on bridge teardown"
    );
    fake_adb.abort();
}

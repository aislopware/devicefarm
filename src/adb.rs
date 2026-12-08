//! adb: a small client for the local adb server's host protocol, and an adbd emulator ("bridge")
//! that lets a remote `adb connect` client use a USB device through the local adb server.
//!
//! The bridge answers the client's CNXN itself (no AUTH: the hub has already checked who is
//! connecting) and turns every OPEN into its own connection to the adb server
//! (`host:transport:<serial>` + the service), so shell, sync (push/pull/install), exec, abb and
//! port forwards all work, and USB stays the only path to the phone.

use anyhow::{Context, Result, anyhow, bail};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot};

static SERVER: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// The local adb server: set by [`use_server`], else `FARM_ADB_SERVER` (host:port), else adb's default.
pub fn server() -> &'static str {
    SERVER.get_or_init(|| std::env::var("FARM_ADB_SERVER").unwrap_or_else(|_| "127.0.0.1:5037".into()))
}

/// Point this process at another adb server (tests). False if one was already in use.
pub fn use_server(addr: String) -> bool {
    SERVER.set(addr).is_ok()
}

// ---------------- host protocol ----------------

async fn send_request(s: &mut TcpStream, req: &str) -> Result<()> {
    s.write_all(format!("{:04x}{}", req.len(), req).as_bytes()).await?;
    let mut status = [0u8; 4];
    s.read_exact(&mut status).await?;
    match &status {
        b"OKAY" => Ok(()),
        b"FAIL" => {
            let msg = read_hex_string(s).await.unwrap_or_default();
            bail!("adb: {req}: {msg}")
        }
        other => bail!("adb: {req}: unexpected status {:?}", String::from_utf8_lossy(other)),
    }
}

async fn read_hex_string(s: &mut TcpStream) -> Result<String> {
    let mut len = [0u8; 4];
    s.read_exact(&mut len).await?;
    let n = usize::from_str_radix(std::str::from_utf8(&len)?, 16)?;
    let mut buf = vec![0u8; n];
    s.read_exact(&mut buf).await?;
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

/// A host request whose answer is one length-prefixed string (e.g. `host:devices`).
pub async fn host_query(req: &str) -> Result<String> {
    let mut s = TcpStream::connect(server()).await.context("connect adb server")?;
    send_request(&mut s, req).await?;
    read_hex_string(&mut s).await
}

/// Open a stream to a device service through the adb server.
pub async fn open_service(serial: &str, service: &str) -> Result<TcpStream> {
    let mut s = TcpStream::connect(server()).await.context("connect adb server")?;
    send_request(&mut s, &format!("host:transport:{serial}")).await?;
    send_request(&mut s, service).await?;
    Ok(s)
}

/// Run a command on the device (exec: raw stdout, no pty) and collect its output.
pub async fn exec_out(serial: &str, cmd: &str) -> Result<Vec<u8>> {
    let mut s = open_service(serial, &format!("exec:{cmd}")).await?;
    let mut out = Vec::new();
    s.read_to_end(&mut out).await?;
    Ok(out)
}

pub async fn shell(serial: &str, cmd: &str) -> Result<String> {
    Ok(String::from_utf8_lossy(&exec_out(serial, cmd).await?)
        .trim()
        .to_string())
}

/// `host:devices-l` -> (serial, state) pairs.
pub async fn devices() -> Result<Vec<(String, String)>> {
    let out = host_query("host:devices").await?;
    Ok(out
        .lines()
        .filter_map(|l| {
            let mut it = l.split_whitespace();
            Some((it.next()?.to_string(), it.next()?.to_string()))
        })
        .collect())
}

/// Stream of device-list snapshots; each item is the full `host:devices` text.
pub async fn track_devices(tx: mpsc::Sender<String>) -> Result<()> {
    let mut s = TcpStream::connect(server()).await.context("connect adb server")?;
    send_request(&mut s, "host:track-devices").await?;
    loop {
        let snap = read_hex_string(&mut s).await?;
        if tx.send(snap).await.is_err() {
            return Ok(());
        }
    }
}

pub async fn features(serial: &str) -> Result<String> {
    host_query(&format!("host-serial:{serial}:features")).await
}

// ---------------- adbd emulator ----------------

const A_CNXN: u32 = 0x4e58_4e43;
const A_OPEN: u32 = 0x4e45_504f;
const A_OKAY: u32 = 0x5941_4b4f;
const A_CLSE: u32 = 0x4553_4c43;
const A_WRTE: u32 = 0x4554_5257;
const A_VERSION: u32 = 0x0100_0001;
const MAX_PAYLOAD: u32 = 256 * 1024;

struct Msg {
    cmd: u32,
    arg0: u32,
    arg1: u32,
    data: Vec<u8>,
}

/// Header of an adb packet: command, two args, payload length. Checks the magic and the length
/// (a client may send up to its own max payload; allow some slack over ours).
pub fn parse_header(h: &[u8; 24], max: u32) -> Result<(u32, u32, u32, u32)> {
    let w = |i: usize| u32::from_le_bytes([h[i * 4], h[i * 4 + 1], h[i * 4 + 2], h[i * 4 + 3]]);
    let (cmd, arg0, arg1, len, magic) = (w(0), w(1), w(2), w(3), w(5));
    if magic != cmd ^ 0xffff_ffff {
        bail!("bad adb packet magic");
    }
    if len > max.max(MAX_PAYLOAD).saturating_mul(4) {
        bail!("adb packet too large ({len})");
    }
    Ok((cmd, arg0, arg1, len))
}

async fn read_msg<R: AsyncRead + Unpin>(r: &mut R, max: u32) -> Result<Msg> {
    let mut h = [0u8; 24];
    r.read_exact(&mut h).await?;
    let (cmd, arg0, arg1, len) = parse_header(&h, max)?;
    let mut data = vec![0u8; len as usize];
    r.read_exact(&mut data).await?;
    Ok(Msg { cmd, arg0, arg1, data })
}

/// One adb packet: 24-byte header + payload.
pub fn encode(cmd: u32, arg0: u32, arg1: u32, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(24 + data.len());
    // Checksums are optional since protocol version 0x01000001; old hosts still want one.
    let crc: u32 = data.iter().map(|b| u32::from(*b)).fold(0u32, u32::wrapping_add);
    for v in [cmd, arg0, arg1, data.len() as u32, crc, cmd ^ 0xffff_ffff] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out.extend_from_slice(data);
    out
}

struct Stream {
    /// The client's id for this stream (0 until a stream we opened is accepted).
    remote_id: u32,
    /// Bytes from the client to the device socket.
    to_dev: mpsc::Sender<Vec<u8>>,
    /// One permit per WRTE we may send (the client acks each with OKAY).
    window: Arc<Semaphore>,
    abort: Option<tokio::task::AbortHandle>,
    /// For streams we open towards the client (adb reverse): fires with the client's id on its OKAY.
    accepted: Option<oneshot::Sender<u32>>,
}

type Streams = Arc<Mutex<HashMap<u32, Stream>>>;

struct Bridge {
    serial: String,
    max_payload: u32,
    out: mpsc::Sender<Vec<u8>>,
    streams: Streams,
    next_id: AtomicU32,
    /// adb reverse rules made through this connection: device spec -> our listener.
    reverses: Mutex<HashMap<String, tokio::task::AbortHandle>>,
}

impl Bridge {
    fn new_id(&self) -> u32 {
        loop {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    async fn add_stream(
        &self,
        local_id: u32,
        remote_id: u32,
        accepted: Option<oneshot::Sender<u32>>,
    ) -> (mpsc::Receiver<Vec<u8>>, Arc<Semaphore>) {
        let (to_dev_tx, to_dev_rx) = mpsc::channel::<Vec<u8>>(16);
        let window = Arc::new(Semaphore::new(1));
        self.streams.lock().await.insert(
            local_id,
            Stream {
                remote_id,
                to_dev: to_dev_tx,
                window: window.clone(),
                abort: None,
                accepted,
            },
        );
        (to_dev_rx, window)
    }

    async fn set_abort(&self, local_id: u32, h: tokio::task::AbortHandle) {
        if let Some(st) = self.streams.lock().await.get_mut(&local_id) {
            st.abort = Some(h);
        }
    }

    /// `adb reverse`: the device connects to `spec_dev`; those connections must reach the client's
    /// `spec_client`. The local adb server can only connect on this host, so point the rule at a
    /// listener here and open each accepted connection towards the client, as adbd does.
    async fn reverse_forward(self: &Arc<Self>, rest: &str, remote_id: u32) {
        let (norebind, rule) = match rest.strip_prefix("norebind:") {
            Some(r) => (true, r),
            None => (false, rest),
        };
        let Some((spec_dev, spec_client)) = rule.split_once(';') else {
            let _ = self.out.send(encode(A_CLSE, 0, remote_id, &[])).await;
            return;
        };
        let Ok(listener) = tokio::net::TcpListener::bind("127.0.0.1:0").await else {
            let _ = self.out.send(encode(A_CLSE, 0, remote_id, &[])).await;
            return;
        };
        let port = listener.local_addr().map_or(0, |a| a.port());
        let me = self.clone();
        let client_spec = spec_client.to_string();
        let acceptor = tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                let me2 = me.clone();
                let spec = client_spec.clone();
                tokio::spawn(async move { me2.reverse_conn(sock, spec).await });
            }
        });
        if let Some(old) = self
            .reverses
            .lock()
            .await
            .insert(spec_dev.to_string(), acceptor.abort_handle())
        {
            old.abort();
        }
        let service = format!(
            "reverse:forward:{}{spec_dev};tcp:{port}",
            if norebind { "norebind:" } else { "" }
        );
        self.clone().open_from_client(service, remote_id).await;
    }

    /// A device connection for a reverse rule: OPEN it on the client and pump once accepted.
    async fn reverse_conn(self: Arc<Self>, sock: TcpStream, spec_client: String) {
        let local_id = self.new_id();
        let (tx, rx) = oneshot::channel();
        let (to_dev, window) = self.add_stream(local_id, 0, Some(tx)).await;
        let mut svc = spec_client.into_bytes();
        svc.push(0);
        if self.out.send(encode(A_OPEN, local_id, 0, &svc)).await.is_err() {
            return;
        }
        let Ok(Ok(remote_id)) = tokio::time::timeout(std::time::Duration::from_secs(15), rx).await else {
            self.streams.lock().await.remove(&local_id);
            return;
        };
        let me = self.clone();
        let h = tokio::spawn(async move { me.pump(sock, local_id, remote_id, to_dev, window).await });
        self.set_abort(local_id, h.abort_handle()).await;
    }

    /// A client OPEN: connect the service through the local adb server and pump.
    async fn open_from_client(self: Arc<Self>, service: String, remote_id: u32) {
        let local_id = self.new_id();
        let (to_dev, window) = self.add_stream(local_id, remote_id, None).await;
        let me = self.clone();
        let h = tokio::spawn(async move {
            let sock = match open_service(&me.serial, &service).await {
                Ok(s) => s,
                Err(e) => {
                    tracing::debug!(serial = %me.serial, %service, "open failed: {e:#}");
                    me.streams.lock().await.remove(&local_id);
                    let _ = me.out.send(encode(A_CLSE, 0, remote_id, &[])).await;
                    return;
                }
            };
            if me.out.send(encode(A_OKAY, local_id, remote_id, &[])).await.is_err() {
                return;
            }
            me.pump(sock, local_id, remote_id, to_dev, window).await;
        });
        self.set_abort(local_id, h.abort_handle()).await;
    }

    async fn pump(
        &self,
        sock: TcpStream,
        local_id: u32,
        remote_id: u32,
        mut to_dev: mpsc::Receiver<Vec<u8>>,
        window: Arc<Semaphore>,
    ) {
        let _ = sock.set_nodelay(true);
        let (mut srd, mut swr) = sock.into_split();
        // client -> device
        let up = tokio::spawn(async move {
            while let Some(buf) = to_dev.recv().await {
                if swr.write_all(&buf).await.is_err() {
                    return;
                }
            }
            let _ = swr.shutdown().await;
        });
        // device -> client, one WRTE in flight at a time
        let mut buf = vec![0u8; self.max_payload as usize];
        loop {
            let n = match srd.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            let Ok(permit) = window.acquire().await else { break };
            permit.forget();
            if self
                .out
                .send(encode(A_WRTE, local_id, remote_id, &buf[..n]))
                .await
                .is_err()
            {
                break;
            }
        }
        up.abort();
        if self.streams.lock().await.remove(&local_id).is_some() {
            let _ = self.out.send(encode(A_CLSE, local_id, remote_id, &[])).await;
        }
    }
}

/// Serve the adbd protocol on `io` for `serial`. Returns when the client disconnects.
pub async fn serve_bridge<S>(io: S, serial: String) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (mut rd, mut wr) = tokio::io::split(io);
    let (out_tx, mut out_rx) = mpsc::channel::<Vec<u8>>(64);
    let writer = tokio::spawn(async move {
        while let Some(buf) = out_rx.recv().await {
            if wr.write_all(&buf).await.is_err() {
                break;
            }
        }
        let _ = wr.shutdown().await;
    });

    // Handshake: the client sends CNXN; we answer as the device.
    let first = read_msg(&mut rd, MAX_PAYLOAD).await?;
    if first.cmd != A_CNXN {
        bail!("expected CNXN, got {:#x}", first.cmd);
    }
    let max_payload = first.arg1.clamp(4096, MAX_PAYLOAD);
    let banner = device_banner(&serial).await?;
    out_tx
        .send(encode(A_CNXN, A_VERSION, max_payload, banner.as_bytes()))
        .await?;

    let b = Arc::new(Bridge {
        serial: serial.clone(),
        max_payload,
        out: out_tx,
        streams: Arc::default(),
        next_id: AtomicU32::new(1),
        reverses: Mutex::default(),
    });

    loop {
        let Ok(m) = read_msg(&mut rd, max_payload).await else {
            break;
        };
        match m.cmd {
            A_OPEN => {
                let service = String::from_utf8_lossy(&m.data).trim_end_matches('\0').to_string();
                match service.strip_prefix("reverse:forward:") {
                    Some(rest) => b.reverse_forward(rest, m.arg0).await,
                    None => b.clone().open_from_client(service, m.arg0).await,
                }
            }
            A_WRTE => {
                let local_id = m.arg1;
                let s = b
                    .streams
                    .lock()
                    .await
                    .get(&local_id)
                    .map(|s| (s.to_dev.clone(), s.remote_id));
                if let Some((tx, remote_id)) = s {
                    // Ack after the bytes are queued for the device socket.
                    if tx.send(m.data).await.is_ok() {
                        let _ = b.out.send(encode(A_OKAY, local_id, remote_id, &[])).await;
                    }
                }
            }
            A_OKAY => {
                if let Some(s) = b.streams.lock().await.get_mut(&m.arg1) {
                    match s.accepted.take() {
                        // The client accepted a stream we opened (reverse).
                        Some(tx) => {
                            s.remote_id = m.arg0;
                            let _ = tx.send(m.arg0);
                        }
                        None => s.window.add_permits(1),
                    }
                }
            }
            A_CLSE => {
                // The client closed: drop the device socket.
                if let Some(st) = b.streams.lock().await.remove(&m.arg1)
                    && let Some(a) = st.abort
                {
                    a.abort();
                }
            }
            // AUTH: we never ask for it; anything else is not ours to answer.
            _ => {}
        }
    }
    for (_, st) in b.streams.lock().await.drain() {
        if let Some(a) = st.abort {
            a.abort();
        }
    }
    // Reverse rules point at listeners that die with this connection: remove them on the device.
    let revs: Vec<(String, tokio::task::AbortHandle)> = b.reverses.lock().await.drain().collect();
    for (spec, h) in revs {
        h.abort();
        if let Ok(mut s) = open_service(&serial, &format!("reverse:killforward:{spec}")).await {
            let mut sink = Vec::new();
            let _ = tokio::time::timeout(std::time::Duration::from_secs(2), s.read_to_end(&mut sink)).await;
        }
    }
    drop(b);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), writer).await;
    Ok(())
}

async fn device_banner(serial: &str) -> Result<String> {
    let props = shell(
        serial,
        "getprop ro.product.name; getprop ro.product.model; getprop ro.product.device",
    )
    .await
    .unwrap_or_default();
    let mut p = props.lines();
    let (name, model, device) = (p.next().unwrap_or(""), p.next().unwrap_or(""), p.next().unwrap_or(""));
    // delayed_ack changes OPEN/OKAY semantics; we keep the classic one-WRTE-per-OKAY flow.
    let feats: Vec<String> = features(serial)
        .await
        .map_err(|e| anyhow!("features of {serial}: {e}"))?
        .split(',')
        .map(str::trim)
        .filter(|f| !f.is_empty() && *f != "delayed_ack")
        .map(str::to_string)
        .collect();
    Ok(format!(
        "device::ro.product.name={name};ro.product.model={model};ro.product.device={device};features={}",
        feats.join(",")
    ))
}

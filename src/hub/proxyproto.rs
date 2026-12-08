//! A loopback listener behind `tailscale serve`, which terminates HTTPS for
//! `https://<node>.<tailnet>` and forwards each connection with a PROXY protocol v2 header.
//! The header carries the caller's tailnet address, so identity (whois) and the tailnet gate work
//! exactly as on the direct port.
//!
//! Anyone who can connect to this port can claim any address, so it listens on loopback only:
//! local processes are trusted as admins anyway.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

const SIGNATURE: [u8; 12] = *b"\r\n\r\n\0\r\nQUIT\n";

/// What a v2 header says about the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Header {
    /// A proxied connection from this address.
    Proxy(SocketAddr),
    /// The proxy's own connection (health checks): use the real peer.
    Local,
}

/// The length of the whole header, from its first 16 bytes.
pub fn header_len(fixed: &[u8; 16]) -> Result<usize, String> {
    if fixed[..12] != SIGNATURE {
        return Err("not a PROXY v2 header".into());
    }
    if fixed[12] >> 4 != 2 {
        return Err(format!("PROXY version {}", fixed[12] >> 4));
    }
    Ok(16 + usize::from(u16::from_be_bytes([fixed[14], fixed[15]])))
}

/// Parse a complete v2 header (as long as `header_len` said).
pub fn parse(h: &[u8]) -> Result<Header, String> {
    let fixed: &[u8; 16] = h.get(..16).and_then(|b| b.try_into().ok()).ok_or("short header")?;
    if header_len(fixed)? != h.len() {
        return Err("header length mismatch".into());
    }
    let addr = &h[16..];
    match fixed[12] & 0x0f {
        0 => return Ok(Header::Local),
        1 => {}
        c => return Err(format!("PROXY command {c}")),
    }
    let port = |b: &[u8]| u16::from_be_bytes([b[0], b[1]]);
    match fixed[13] {
        // TCP over IPv4: src, dst, sport, dport.
        0x11 if addr.len() >= 12 => {
            let ip = Ipv4Addr::new(addr[0], addr[1], addr[2], addr[3]);
            Ok(Header::Proxy(SocketAddr::new(IpAddr::V4(ip), port(&addr[8..10]))))
        }
        // TCP over IPv6.
        0x21 if addr.len() >= 36 => {
            let mut a = [0u8; 16];
            a.copy_from_slice(&addr[..16]);
            Ok(Header::Proxy(SocketAddr::new(
                IpAddr::V6(Ipv6Addr::from(a)),
                port(&addr[32..34]),
            )))
        }
        f => Err(format!("PROXY family/protocol {f:#04x}")),
    }
}

async fn read_header(s: &mut TcpStream) -> Result<Header, String> {
    let mut fixed = [0u8; 16];
    s.read_exact(&mut fixed).await.map_err(|e| e.to_string())?;
    let len = header_len(&fixed)?;
    let mut h = fixed.to_vec();
    h.resize(len, 0);
    s.read_exact(&mut h[16..]).await.map_err(|e| e.to_string())?;
    parse(&h)
}

/// Accepts connections and yields them once their header is read, with the caller's address.
/// Headers are read concurrently, so a slow connection does not hold up the others.
pub struct ProxyListener {
    rx: mpsc::Receiver<(TcpStream, SocketAddr)>,
    local: SocketAddr,
}

impl ProxyListener {
    pub fn new(listener: TcpListener) -> io::Result<Self> {
        let local = listener.local_addr()?;
        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            loop {
                let (mut s, peer) = match listener.accept().await {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::warn!("proxy listener: {e}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let tx = tx.clone();
                tokio::spawn(async move {
                    match tokio::time::timeout(Duration::from_secs(5), read_header(&mut s)).await {
                        Ok(Ok(Header::Proxy(from))) => _ = tx.send((s, from)).await,
                        Ok(Ok(Header::Local)) => _ = tx.send((s, peer)).await,
                        Ok(Err(e)) => tracing::warn!(%peer, "proxy listener: {e}"),
                        Err(_) => tracing::warn!(%peer, "proxy listener: no header in 5s"),
                    }
                });
            }
        });
        Ok(Self { rx, local })
    }
}

impl axum::serve::Listener for ProxyListener {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (TcpStream, SocketAddr) {
        match self.rx.recv().await {
            Some(c) => c,
            // The accept loop never ends; if it did, stop serving here rather than spin.
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local)
    }
}

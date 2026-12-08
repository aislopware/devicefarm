use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use jiff::Timestamp;
use jiff::tz::TimeZone;
use rand::Rng as _;
use sha2::{Digest as _, Sha256};

/// Monotonic/wall-clock source for testable time in the hub and agents.
pub trait Clock: Send + Sync {
    fn now_unix(&self) -> i64;
}

/// Real wall-clock time backed by `SystemTime::now()`.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_unix(&self) -> i64 {
        now()
    }
}

/// Deterministic clock for tests and simulations.
#[derive(Debug)]
pub struct FakeClock(AtomicI64);

impl FakeClock {
    pub fn new(ts: i64) -> Self {
        Self(AtomicI64::new(ts))
    }

    pub fn set(&self, ts: i64) {
        self.0.store(ts, Ordering::SeqCst);
    }

    pub fn advance(&self, delta_secs: i64) -> i64 {
        self.0.fetch_add(delta_secs, Ordering::SeqCst) + delta_secs
    }
}

impl Clock for FakeClock {
    fn now_unix(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

/// Install the `ring` rustls crypto provider once per process.
///
/// Safe to call repeatedly (subsequent calls are no-ops). Required because
/// `reqwest` is configured with `rustls-no-provider` to avoid pulling `aws-lc-sys`.
#[allow(deprecated, reason = "ring avoids native C/CMake/NASM build deps from aws-lc-sys")]
pub fn install_tls_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Lowercase hexadecimal encoding without an external crate.
pub fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

pub fn sha256_hex(s: &str) -> String {
    let digest = Sha256::digest(s.as_bytes());
    hex_encode(&digest)
}

/// Random URL-safe token.
pub fn token(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::rng().fill_bytes(&mut buf);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf)
}

/// A credential file path; `${CREDENTIALS_DIRECTORY}` is systemd's (`LoadCredential`/`LoadCredentialEncrypted`).
pub fn credential_path(p: &str) -> String {
    p.replace(
        "${CREDENTIALS_DIRECTORY}",
        &std::env::var("CREDENTIALS_DIRECTORY").unwrap_or_default(),
    )
}

pub fn short_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_string()
}

/// Split a `Host` header into host and port: `"name"`, `"name:port"`, `"[v6]"`, `"[v6]:port"`.
/// IPv6 brackets are kept so the host can be put back into a URL.
pub fn split_host(h: &str) -> (&str, Option<&str>) {
    if h.starts_with('[') {
        // "[v6]" or "[v6]:port"; anything else after "]" is malformed and stays in the host.
        return match h.find(']') {
            Some(i) => match h[i + 1..].strip_prefix(':') {
                Some(port) => (&h[..=i], Some(port)),
                None => (h, None),
            },
            None => (h, None),
        };
    }
    match h.rsplit_once(':') {
        Some((name, port)) if !name.contains(':') => (name, Some(port)),
        _ => (h, None),
    }
}

/// Shell-style glob with `*` only, case-insensitive.
pub fn glob_match(pat: &str, s: &str) -> bool {
    let (p, s) = (pat.to_ascii_lowercase(), s.to_ascii_lowercase());
    let parts: Vec<&str> = p.split('*').collect();
    if parts.len() == 1 {
        return p == s;
    }
    let mut rest = s.as_str();
    for (i, part) in parts.iter().enumerate() {
        if i == 0 {
            if !rest.starts_with(part) {
                return false;
            }
            rest = &rest[part.len()..];
        } else if i == parts.len() - 1 {
            return rest.ends_with(part);
        } else if let Some(pos) = rest.find(part) {
            rest = &rest[pos + part.len()..];
        } else {
            return false;
        }
    }
    true
}

/// Format a Unix timestamp in the process's local timezone (falling back to UTC).
pub fn fmt_ts(ts: i64) -> String {
    Timestamp::from_second(ts).map_or_else(
        |_| ts.to_string(),
        |t| {
            t.to_zoned_datetime(TimeZone::system())
                .strftime("%Y-%m-%d %H:%M:%S")
                .to_string()
        },
    )
}

/// Format a Unix timestamp as RFC 3339 UTC (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn fmt_rfc3339(ts: i64) -> String {
    Timestamp::from_second(ts).map_or_else(|_| ts.to_string(), |t| t.to_string())
}

/// Percent-encode a query parameter value according to RFC 3986 unreserved characters.
pub fn urlencode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// User configuration directory (`$XDG_CONFIG_HOME/farm` or `$HOME/.config/farm`).
pub fn config_dir() -> Option<PathBuf> {
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME")
        && !xdg.trim().is_empty()
    {
        return Some(PathBuf::from(xdg).join("farm"));
    }
    std::env::var("HOME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .map(|h| PathBuf::from(h).join(".config").join("farm"))
}

/// Local daemon state directory (`$FARM_HOME`, `$FARM_STATE_DIR`, or `$HOME/.farm`).
pub fn local_state_dir() -> Option<PathBuf> {
    for var in ["FARM_HOME", "FARM_STATE_DIR"] {
        if let Ok(dir) = std::env::var(var)
            && !dir.trim().is_empty()
        {
            return Some(PathBuf::from(dir));
        }
    }
    std::env::var("HOME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .map(|h| PathBuf::from(h).join(".farm"))
}

/// Whether `url` targets a loopback host (`127.0.0.1`, `localhost`, `[::1]`, `::1`).
pub fn is_loopback_url(url: &str) -> bool {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .or_else(|| url.strip_prefix("ws://"))
        .or_else(|| url.strip_prefix("wss://"))
        .unwrap_or(url);
    let authority = rest.split('/').next().unwrap_or("");
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    let (host, _) = split_host(authority);
    matches!(
        host.to_ascii_lowercase().as_str(),
        "127.0.0.1" | "localhost" | "[::1]" | "::1"
    )
}

//! Who is calling: a tailnet user or tagged node (`tailscaled` LocalAPI WhoIs), a bearer/handover token, or loopback.

use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use http_body_util::{BodyExt, Empty};
use hyper::body::Bytes;
use serde::Deserialize;

use super::Hub;
use crate::util::{glob_match, sha256_hex};

/// Authentication vs authorization failure when resolving a caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthError {
    /// Missing, malformed, unknown, or expired credentials -> HTTP 401.
    Unauthorized(String),
    /// Authenticated identity is not permitted on this farm -> HTTP 403.
    Forbidden(String),
}

impl fmt::Display for AuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unauthorized(m) | Self::Forbidden(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for AuthError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A person on the tailnet (login name).
    User,
    /// A tagged tailnet node (CI runners, servers).
    Tagged,
    /// A bearer token from the hub config or a lease handover token.
    Token,
    /// Loopback on the hub host.
    Local,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Tagged => "tagged",
            Self::Token => "token",
            Self::Local => "local",
        }
    }
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub struct Principal {
    /// E.g. `"alice@example.com"`, `"node:ci-runner-3"`, `"token:ci"`, `"local"`.
    pub name: String,
    pub kind: Kind,
    pub display_name: Option<String>,
    pub node_id: Option<String>,
    pub node_name: Option<String>,
    pub tags: Vec<String>,
    pub ip: IpAddr,
    pub admin: bool,
    pub role: Option<String>,
    pub max_leases_override: Option<u32>,
    pub max_minutes_override: Option<u32>,
    /// Present when authenticated via a single-lease scoped handover bearer token.
    pub handover_lease_id: Option<String>,
}

impl Principal {
    /// A connection from the address a token lease was made from (no identity of its own).
    pub fn anonymous_for(lease_principal: &str, ip: IpAddr) -> Self {
        Self {
            name: lease_principal.to_string(),
            kind: Kind::Token,
            display_name: Some(format!("by address {ip}")),
            node_id: None,
            node_name: None,
            tags: Vec::new(),
            ip,
            admin: false,
            role: None,
            max_leases_override: None,
            max_minutes_override: None,
            handover_lease_id: None,
        }
    }

    pub fn is_ci(&self) -> bool {
        matches!(self.kind, Kind::Tagged | Kind::Token)
    }

    pub fn is_handover(&self) -> bool {
        self.handover_lease_id.is_some()
    }

    pub fn role_str(&self) -> &str {
        if let Some(role) = &self.role {
            return role.as_str();
        }
        if self.is_handover() {
            return "handover";
        }
        if self.admin {
            return "admin";
        }
        match self.kind {
            Kind::Token | Kind::Tagged => "agent",
            Kind::User | Kind::Local => "user",
        }
    }
}

#[derive(Deserialize)]
struct WhoIsResp {
    #[serde(rename = "Node")]
    node: WhoIsNode,
    #[serde(rename = "UserProfile")]
    user: Option<WhoIsUser>,
}

#[derive(Deserialize)]
struct WhoIsNode {
    #[serde(rename = "StableID", default)]
    stable_id: String,
    #[serde(rename = "ID", default)]
    id: i64,
    #[serde(rename = "Name", default)]
    name: String,
    #[serde(rename = "ComputedName", default)]
    computed_name: String,
    #[serde(rename = "Tags", default)]
    tags: Option<Vec<String>>,
}

#[derive(Deserialize)]
struct WhoIsUser {
    #[serde(rename = "LoginName", default)]
    login: String,
    #[serde(rename = "DisplayName", default)]
    display: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WhoIs {
    pub node_id: String,
    pub node_name: String,
    pub tags: Vec<String>,
    pub login: Option<String>,
    pub display: Option<String>,
}

/// Ask the local `tailscaled` who owns `ip` (any port works for the lookup).
pub async fn whois(socket: &str, ip: IpAddr) -> Result<Option<WhoIs>> {
    let stream = tokio::net::UnixStream::connect(socket)
        .await
        .with_context(|| format!("connect {socket}"))?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream)).await?;
    tokio::spawn(conn);
    let addr = match ip {
        IpAddr::V4(v4) => format!("{v4}:1"),
        IpAddr::V6(v6) => format!("[{v6}]:1"),
    };
    let req = hyper::Request::get(format!("/localapi/v0/whois?addr={addr}"))
        .header("Host", "local-tailscaled.sock")
        .header("Sec-Tailscale", "localapi")
        .body(Empty::<Bytes>::new())?;
    let resp = sender.send_request(req).await?;
    let status = resp.status();
    let body = resp.into_body().collect().await?.to_bytes();
    if status == hyper::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !status.is_success() {
        bail!("whois {ip}: {status} {}", String::from_utf8_lossy(&body));
    }
    parse_whois(&body).map(Some)
}

/// Parse a `tailscaled` `/localapi/v0/whois` answer.
pub fn parse_whois(body: &[u8]) -> Result<WhoIs> {
    let w: WhoIsResp = serde_json::from_slice(body)?;
    let name = if w.node.computed_name.is_empty() {
        w.node.name.split('.').next().unwrap_or_default().to_string()
    } else {
        w.node.computed_name.clone()
    };
    let tags = w.node.tags.unwrap_or_default();
    // Tagged nodes come back as the "tagged-devices" pseudo-user.
    let login = w
        .user
        .as_ref()
        .map(|u| u.login.clone())
        .filter(|l| !l.is_empty() && tags.is_empty());
    Ok(WhoIs {
        node_id: if w.node.stable_id.is_empty() {
            w.node.id.to_string()
        } else {
            w.node.stable_id
        },
        node_name: name,
        tags,
        login,
        display: w.user.map(|u| u.display).filter(|d| !d.is_empty()),
    })
}

/// CGNAT range 100.64.0.0/10 (Tailscale IPv4) or Tailscale's `fd7a:115c:a1e0::/48`.
pub fn is_tailnet(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            o[0] == 100 && (64..128).contains(&o[1])
        }
        IpAddr::V6(v6) => v6.segments()[0] == 0xfd7a && v6.segments()[1] == 0x115c && v6.segments()[2] == 0xa1e0,
    }
}

impl Hub {
    async fn cached_whois(&self, ip: IpAddr) -> Option<WhoIs> {
        let now_ts = self.now();
        {
            let c = self.whois_cache.lock().await;
            if let Some((t, w)) = c.get(&ip)
                && now_ts - t < 60
            {
                return w.clone();
            }
        }
        let w = match whois(&self.cfg.tailscale_socket, ip).await {
            Ok(w) => w,
            Err(e) => {
                tracing::warn!("whois {ip}: {e:#}");
                None
            }
        };
        self.whois_cache.lock().await.insert(ip, (self.now(), w.clone()));
        w
    }

    /// Resolve the caller. `bearer` is the Authorization bearer token, if the request carried one
    /// meant for the hub.
    pub async fn principal(self: &Arc<Self>, ip: IpAddr, bearer: Option<&str>) -> Result<Principal, AuthError> {
        let ip = match ip {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
            IpAddr::V4(v4) => IpAddr::V4(v4),
        };
        let w = if is_tailnet(&ip) {
            self.cached_whois(ip).await
        } else {
            None
        };
        if let Some(tok) = bearer {
            let h = sha256_hex(tok);
            if let Some(t) = self.cfg.tokens.iter().find(|t| t.sha256 == h) {
                return Ok(Principal {
                    name: format!("token:{}", t.name),
                    kind: Kind::Token,
                    display_name: None,
                    node_id: w.as_ref().map(|w| w.node_id.clone()),
                    node_name: w.as_ref().map(|w| w.node_name.clone()),
                    tags: Vec::new(),
                    ip,
                    admin: t.admin,
                    role: t.role.clone(),
                    max_leases_override: t.max_leases,
                    max_minutes_override: t.max_minutes,
                    handover_lease_id: None,
                });
            }
            let handover = {
                let mut map = self.handover_tokens.lock().await;
                let now_ts = self.now();
                map.retain(|_, v| v.expires_at > now_ts);
                map.get(&h).cloned()
            };
            if let Some(ht) = handover
                && self.lease(&ht.lease_id).await.is_some_and(|l| l.ended_at.is_none())
            {
                return Ok(Principal {
                    name: ht.principal,
                    kind: Kind::Token,
                    display_name: Some(format!("handover:{}", ht.lease_id)),
                    node_id: w.as_ref().map(|w| w.node_id.clone()),
                    node_name: w.as_ref().map(|w| w.node_name.clone()),
                    tags: Vec::new(),
                    ip,
                    admin: false,
                    role: Some("handover".into()),
                    max_leases_override: Some(0),
                    max_minutes_override: None,
                    handover_lease_id: Some(ht.lease_id),
                });
            }
            return Err(AuthError::Unauthorized("unknown or expired token".into()));
        }
        if let Some(w) = w {
            if let Some(login) = &w.login {
                if !self.cfg.allow_users.iter().any(|p| glob_match(p, login)) {
                    return Err(AuthError::Forbidden(format!("{login} is not allowed on this farm")));
                }
                return Ok(Principal {
                    admin: self.cfg.admins.iter().any(|a| a.eq_ignore_ascii_case(login)),
                    name: login.to_lowercase(),
                    kind: Kind::User,
                    display_name: w.display.clone(),
                    node_id: Some(w.node_id),
                    node_name: Some(w.node_name),
                    tags: Vec::new(),
                    ip,
                    role: None,
                    max_leases_override: None,
                    max_minutes_override: None,
                    handover_lease_id: None,
                });
            }
            if w.tags
                .iter()
                .any(|t| self.cfg.allow_tags.iter().any(|p| glob_match(p, t)))
            {
                return Ok(Principal {
                    name: format!("node:{}", w.node_name),
                    kind: Kind::Tagged,
                    display_name: Some(w.tags.join(",")),
                    node_id: Some(w.node_id),
                    node_name: Some(w.node_name),
                    tags: w.tags,
                    ip,
                    admin: false,
                    role: None,
                    max_leases_override: None,
                    max_minutes_override: None,
                    handover_lease_id: None,
                });
            }
            return Err(AuthError::Forbidden(format!(
                "node {} ({}) is not allowed on this farm",
                w.node_name,
                w.tags.join(",")
            )));
        }
        if ip.is_loopback() {
            return Ok(Principal {
                name: "local".into(),
                kind: Kind::Local,
                display_name: None,
                node_id: None,
                node_name: None,
                tags: Vec::new(),
                ip,
                admin: true,
                role: Some("admin".into()),
                max_leases_override: None,
                max_minutes_override: None,
                handover_lease_id: None,
            });
        }
        Err(AuthError::Unauthorized(format!(
            "{ip} is neither a tailnet member nor carries a token"
        )))
    }
}

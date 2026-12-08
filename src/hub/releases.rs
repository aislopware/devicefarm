//! The CLI's one-line install: `curl -fsSL https://<hub>/install.sh | sh`.
//!
//! The hub serves the install script and streams release archives from a configured release
//! base URL (such as GitHub Releases `.../releases/latest/download` or a private package
//! registry with optional Basic or Bearer credentials).

use std::sync::OnceLock;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

#[derive(Debug, Deserialize, Clone)]
pub struct ReleasesConfig {
    /// Base URL holding release archives and `SHA256SUMS`, e.g.
    /// `https://github.com/aislopware/devicefarm/releases/latest/download`.
    /// Also accepts `package_url` for backwards compatibility with existing configs.
    #[serde(alias = "package_url")]
    pub base_url: String,
    /// Optional Basic Auth username (used together with `token_file`).
    #[serde(default)]
    pub user: Option<String>,
    /// Optional file holding a registry token or Bearer credential; may use `${CREDENTIALS_DIRECTORY}`.
    #[serde(default)]
    pub token_file: Option<String>,
}

/// What `/dl/` hands out: the archives, their checksums and the version.
pub const FILES: &[&str] = &[
    "farm-aarch64-apple-darwin.tar.gz",
    "farm-x86_64-unknown-linux-gnu.tar.gz",
    "farm-aarch64-unknown-linux-gnu.tar.gz",
    "SHA256SUMS",
    "VERSION",
];

const SCRIPT: &str = include_str!("install.sh");
const DEFAULT_HUB: &str = "http://127.0.0.1:8780";

/// Validate a URL or host value before interpolating it into the shell script.
fn safe_url(url: &str) -> Option<&str> {
    let valid = !url.is_empty()
        && (url.starts_with("http://") || url.starts_with("https://"))
        && url
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':' | '[' | ']' | '/'));
    valid.then_some(url.trim_end_matches('/'))
}

/// The hub's URL as the caller reached it, from the `Host` header: HTTPS through a reverse proxy
/// (a bare name), plain HTTP on the hub's own port (a name with a port). Anything that is not a
/// plain host name gets the fallback, so the header cannot inject into the script.
pub fn hub_url(host: Option<&str>) -> String {
    let Some(host) = host.filter(|h| {
        !h.is_empty()
            && h.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':' | '[' | ']'))
    }) else {
        return DEFAULT_HUB.into();
    };
    let has_port = host.rsplit_once(':').is_some_and(|(name, port)| {
        !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) && (!name.contains(':') || name.ends_with(']'))
    });
    if has_port {
        format!("http://{host}")
    } else {
        format!("https://{host}")
    }
}

/// The install script, pointing at this hub.
pub fn script(public_base: Option<&str>, host: Option<&str>) -> Response {
    let target = public_base
        .and_then(safe_url)
        .map_or_else(|| hub_url(host), str::to_string);
    let body = SCRIPT.replace("__FARM_HUB__", &target);
    let mut r = body.into_response();
    let h = r.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/x-shellscript; charset=utf-8"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    r
}

fn client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        crate::util::install_tls_provider();
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_default()
    })
}

/// Stream one file of the latest release from the configured release base URL.
pub async fn download(cfg: Option<&ReleasesConfig>, file: &str) -> Response {
    if !FILES.contains(&file) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(cfg) = cfg else {
        return (
            StatusCode::NOT_FOUND,
            "this hub does not hand out the CLI (no [releases] in its config)\n",
        )
            .into_response();
    };
    match fetch(cfg, file).await {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!("releases: {file}: {e:#}");
            (StatusCode::BAD_GATEWAY, format!("could not fetch {file}: {e:#}\n")).into_response()
        }
    }
}

async fn fetch(cfg: &ReleasesConfig, file: &str) -> Result<Response> {
    let url = format!("{}/{file}", cfg.base_url.trim_end_matches('/'));
    let mut req = client().get(&url);
    if let Some(token_file) = &cfg.token_file {
        let path = crate::util::credential_path(token_file);
        let token = std::fs::read_to_string(&path).with_context(|| format!("read {path}"))?;
        let token = token.trim();
        if let Some(user) = &cfg.user {
            req = req.basic_auth(user, Some(token));
        } else {
            req = req.bearer_auth(token);
        }
    }
    let res = req.send().await.context("the release upstream")?;
    if !res.status().is_success() {
        bail!("the release upstream answered {}", res.status());
    }
    let mut r = Body::from_stream(res.bytes_stream()).into_response();
    let h = r.headers_mut();
    let kind = if file.ends_with(".tar.gz") {
        "application/gzip"
    } else {
        "text/plain; charset=utf-8"
    };
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(kind));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hub_url_follows_how_the_hub_was_reached() {
        assert_eq!(hub_url(Some("farm.example.com")), "https://farm.example.com");
        assert_eq!(hub_url(Some("devicefarm:8780")), "http://devicefarm:8780");
        assert_eq!(hub_url(Some("100.64.0.5:8780")), "http://100.64.0.5:8780");
        assert_eq!(hub_url(Some("[fd7a::1]:8780")), "http://[fd7a::1]:8780");
        assert_eq!(hub_url(None), DEFAULT_HUB);
    }

    #[test]
    fn a_host_header_cannot_write_into_the_script() {
        for bad in ["evil\"; rm -rf ~; \"", "a b", "x$(id)", "", "h/../x"] {
            assert_eq!(hub_url(Some(bad)), DEFAULT_HUB, "{bad}");
        }
    }

    #[test]
    fn the_script_points_at_the_hub() {
        let s = SCRIPT.replace("__FARM_HUB__", &hub_url(Some("devicefarm:8780")));
        assert!(s.contains("hub=\"${FARM_HUB:-http://devicefarm:8780}\""));
        assert!(!s.contains("__FARM_HUB__"));
        for f in FILES.iter().filter(|f| f.ends_with(".tar.gz")) {
            let target = f.trim_start_matches("farm-").trim_end_matches(".tar.gz");
            assert!(s.contains(&format!("target={target}")), "the script never picks {f}");
        }
    }
}

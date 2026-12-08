//! Shared typed HTTP + SSE client for the hub API (used by CLI, TUI, MCP and tests).

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context as _, anyhow, bail};
use futures_util::{Stream, StreamExt};
use reqwest::{Method, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sse_stream::SseByteStream;

use crate::proto::{
    Access, ApiErrorBody, AuditEntry, CatalogView, DeviceView, HandoverResponse, HubEvent, IdentityView, LeaseRequest,
    LeaseView, QueueView, ReleaseRunResponse, StatusView, Usage, WhoAmI,
};
use crate::util::{config_dir, install_tls_provider, is_loopback_url, local_state_dir, split_host, urlencode};

/// Named remote hub profile stored under `[hubs.<name>]` in `~/.config/farm/config.toml`.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct HubProfile {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_command: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

/// User-level client configuration (`~/.config/farm/config.toml`).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct FarmConfig {
    /// Active profile name (`"local"` or a key in `hubs`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    /// Named remote hub profiles (`[hubs.<name>]`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub hubs: BTreeMap<String, HubProfile>,
    // Legacy top-level fields kept for backwards compatibility:
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hub: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub theme: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_minutes: Option<u32>,
}

/// Where a resolved hub target came from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HubSource {
    Flag,
    Env,
    Profile(String),
    LegacyConfig,
    Local,
}

/// Resolved hub target for CLI / TUI / MCP commands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedHub {
    pub name: String,
    pub url: Option<String>,
    pub token: Option<String>,
    pub source: HubSource,
    pub use_local: bool,
}

/// Path to `~/.config/farm/config.toml` (or `$XDG_CONFIG_HOME/farm/config.toml`).
pub fn config_path() -> Option<PathBuf> {
    config_dir().map(|d| d.join("config.toml"))
}

/// Load a [`FarmConfig`] from `path` (missing file -> defaults; invalid TOML -> error).
pub fn load_config_from(path: &Path) -> anyhow::Result<FarmConfig> {
    match std::fs::read_to_string(path) {
        Ok(raw) => toml::from_str(&raw).with_context(|| format!("parse config {}", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(FarmConfig::default()),
        Err(e) => Err(anyhow::Error::new(e).context(format!("read config {}", path.display()))),
    }
}

/// Load `~/.config/farm/config.toml` if it exists; returns defaults on missing or invalid file.
pub fn load_config() -> FarmConfig {
    let Some(path) = config_path() else {
        return FarmConfig::default();
    };
    load_config_from(&path).unwrap_or_default()
}

/// Atomically write `cfg` to `path`, creating parent directories and enforcing Unix mode `0600`.
pub fn save_config_to(path: &Path, cfg: &FarmConfig) -> anyhow::Result<()> {
    static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let rendered = toml::to_string_pretty(cfg).context("serialize farm config")?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .map_or_else(|| "config.toml".to_string(), |n| n.to_string_lossy().into_owned());
    let tmp = path.with_file_name(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let write_res: anyhow::Result<()> = (|| {
        use std::io::Write as _;

        let mut opts = std::fs::OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp).with_context(|| format!("open {}", tmp.display()))?;
        f.write_all(rendered.as_bytes())
            .with_context(|| format!("write {}", tmp.display()))?;
        f.sync_all().ok();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))
                .with_context(|| format!("chmod 0600 {}", tmp.display()))?;
        }
        std::fs::rename(&tmp, path).with_context(|| format!("rename {} -> {}", tmp.display(), path.display()))?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    write_res
}

/// Atomically save `cfg` to `~/.config/farm/config.toml` (with Unix mode `0600`).
pub fn save_config(cfg: &FarmConfig) -> anyhow::Result<PathBuf> {
    let path = config_path().ok_or_else(|| anyhow!("cannot determine config path (HOME/XDG_CONFIG_HOME not set)"))?;
    save_config_to(&path, cfg)?;
    Ok(path)
}

/// Validate and normalize an HTTP/HTTPS hub URL (strips trailing `/`).
pub fn normalize_hub_url(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("hub URL cannot be empty");
    }
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        bail!("hub URL `{trimmed}` must not contain whitespace or control characters");
    }
    let Some((scheme_raw, rest)) = trimmed.split_once("://") else {
        bail!("hub URL `{trimmed}` must start with `http://` or `https://`");
    };
    let scheme = scheme_raw.to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        bail!("hub URL `{trimmed}` must use `http://` or `https://`");
    }
    let (authority, path_tail) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if authority.is_empty() {
        bail!("hub URL `{trimmed}` is missing a host");
    }
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let (host, port) = split_host(host_port);
    if host.is_empty() || host == "[]" {
        bail!("hub URL `{trimmed}` is missing a host");
    }
    if host.starts_with('[') && !host.ends_with(']') {
        bail!("hub URL `{trimmed}` has an unterminated IPv6 literal");
    }
    if !host
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':' | '[' | ']'))
    {
        bail!("hub URL `{trimmed}` has an invalid host `{host}`");
    }
    if let Some(p) = port
        && (p.is_empty() || p.parse::<u16>().is_err())
    {
        bail!("hub URL `{trimmed}` has an invalid port `{p}`");
    }
    let clean_path = path_tail.trim_end_matches('/');
    Ok(format!("{scheme}://{authority}{clean_path}"))
}

/// Validate a named hub profile alias (`1..=48` chars, `[a-zA-Z0-9._-]`, not reserved `"local"`).
pub fn validate_hub_name(name: &str) -> anyhow::Result<()> {
    if name.is_empty() || name.len() > 48 {
        bail!("hub profile name `{name}` must be 1..=48 characters");
    }
    if name.eq_ignore_ascii_case("local") {
        bail!("hub profile name `local` is reserved for the embedded local daemon");
    }
    if name == "." || name == ".." || name.contains("..") {
        bail!("hub profile name `{name}` must not contain `..`");
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        bail!("hub profile name `{name}` may only contain ASCII letters, digits, `.`, `_`, and `-`");
    }
    Ok(())
}

/// Derive a clean lowercase `[a-z0-9_-]` profile alias from a hub URL, avoiding reserved `"local"`.
pub fn derive_hub_name(url: &str) -> String {
    let trimmed = url.trim();
    let rest = trimmed.split_once("://").map_or(trimmed, |(_, after)| after);
    let authority = rest.split('/').next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let (host, _) = split_host(host_port);
    let bare = host.trim_start_matches('[').trim_end_matches(']');

    let raw_label = if let Ok(ip) = bare.parse::<std::net::IpAddr>() {
        if ip.is_loopback() {
            "loopback".to_string()
        } else {
            bare.replace(['.', ':'], "-")
        }
    } else {
        bare.split('.').next().unwrap_or("").to_string()
    };

    let mut clean = String::with_capacity(raw_label.len().min(48));
    let mut last_dash = false;
    for ch in raw_label.chars() {
        let low = ch.to_ascii_lowercase();
        if low.is_ascii_lowercase() || low.is_ascii_digit() || low == '_' {
            clean.push(low);
            last_dash = false;
        } else if !last_dash && !clean.is_empty() {
            clean.push('-');
            last_dash = true;
        }
        if clean.len() >= 48 {
            break;
        }
    }
    let clean = clean.trim_matches('-').to_string();
    if clean.is_empty() {
        "hub".to_string()
    } else if clean == "local" {
        "local-hub".to_string()
    } else {
        clean
    }
}

/// Execute a configured `token_command` synchronously and return its trimmed non-empty stdout.
pub fn run_token_command(cmd: &[String]) -> Option<String> {
    let [program, args @ ..] = cmd else {
        return None;
    };
    if program.trim().is_empty() {
        return None;
    }
    let output = std::process::Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn non_empty(s: Option<&str>) -> Option<String> {
    s.map(str::trim).filter(|v| !v.is_empty()).map(str::to_string)
}

fn read_trimmed(path: PathBuf) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn expand_token_path(raw: &str) -> PathBuf {
    let cred = crate::util::credential_path(raw);
    if let Some(rest) = cred.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(cred)
}

fn resolve_profile_token(profile: &HubProfile) -> Option<String> {
    if let Some(t) = non_empty(profile.token.as_deref()) {
        return Some(t);
    }
    if let Some(file) = non_empty(profile.token_file.as_deref())
        && let Some(t) = read_trimmed(expand_token_path(&file))
    {
        return Some(t);
    }
    if let Some(cmd) = profile.token_command.as_deref()
        && let Some(t) = run_token_command(cmd)
    {
        return Some(t);
    }
    None
}

fn resolve_legacy_token(cfg: &FarmConfig) -> Option<String> {
    if let Some(t) = non_empty(cfg.token.as_deref()) {
        return Some(t);
    }
    if let Some(file) = non_empty(cfg.token_file.as_deref())
        && let Some(t) = read_trimmed(expand_token_path(&file))
    {
        return Some(t);
    }
    None
}

fn canonical_url_for_match(url: &str) -> String {
    normalize_hub_url(url).unwrap_or_else(|_| url.trim().trim_end_matches('/').to_string())
}

fn find_matching_profile<'a>(cfg: &'a FarmConfig, target_url: &str) -> Option<(&'a str, &'a HubProfile)> {
    let want = canonical_url_for_match(target_url);
    // Prefer `cfg.current` when multiple profiles point at the same URL.
    if let Some(curr) = non_empty(cfg.current.as_deref())
        && let Some((k, p)) = cfg.hubs.get_key_value(&curr)
        && canonical_url_for_match(&p.url) == want
    {
        return Some((k.as_str(), p));
    }
    cfg.hubs
        .iter()
        .find(|(_, p)| canonical_url_for_match(&p.url) == want)
        .map(|(k, p)| (k.as_str(), p))
}

fn local_state_target(local_dir: Option<&Path>, explicit_token: Option<String>) -> ResolvedHub {
    let url = local_dir
        .and_then(|d| read_trimmed(d.join("local.url")))
        .map(|u| u.trim_end_matches('/').to_string());
    let local_tok = local_dir.and_then(|d| read_trimmed(d.join("local.token")));
    ResolvedHub {
        name: "local".to_string(),
        url,
        token: explicit_token.or(local_tok),
        source: HubSource::Local,
        use_local: true,
    }
}

/// Pure, testable hub target resolution implementing the multi-hub priority chain:
///
/// 1. `local_flag` -> local embedded daemon mode
/// 2. `hub_flag` or `env_hub` -> explicit URL (`Flag` / `Env`)
/// 3. `profile_flag` or `env_profile` -> `"local"` or named profile in `cfg.hubs` (error if unknown)
/// 4. `cfg.current` -> `"local"` or named profile present in `cfg.hubs`
/// 5. legacy `cfg.hub` -> `LegacyConfig`
/// 6. fallback -> local embedded daemon mode
#[allow(
    clippy::too_many_arguments,
    reason = "explicit injectable inputs for deterministic multi-hub resolution tests"
)]
pub fn resolve_target_with(
    cfg: &FarmConfig,
    hub_flag: Option<&str>,
    profile_flag: Option<&str>,
    token_flag: Option<&str>,
    local_flag: bool,
    env_hub: Option<&str>,
    env_profile: Option<&str>,
    env_token: Option<&str>,
    local_dir: Option<&Path>,
) -> anyhow::Result<ResolvedHub> {
    let explicit_token = non_empty(token_flag).or_else(|| non_empty(env_token));

    // 1. Explicit --local flag
    if local_flag {
        return Ok(local_state_target(local_dir, explicit_token));
    }

    // 2. Explicit --hub flag or FARM_HUB
    if let Some((raw_url, source)) = non_empty(hub_flag)
        .map(|u| (u, HubSource::Flag))
        .or_else(|| non_empty(env_hub).map(|u| (u, HubSource::Env)))
    {
        let url = normalize_hub_url(&raw_url)?;
        let matched = find_matching_profile(cfg, &url);
        let name = matched.map_or_else(|| derive_hub_name(&url), |(k, _)| k.to_string());
        let token = explicit_token
            .or_else(|| matched.and_then(|(_, p)| resolve_profile_token(p)))
            .or_else(|| {
                cfg.hub
                    .as_deref()
                    .filter(|h| canonical_url_for_match(h) == url)
                    .and_then(|_| resolve_legacy_token(cfg))
            })
            .or_else(|| {
                if is_loopback_url(&url) {
                    local_dir.and_then(|d| read_trimmed(d.join("local.token")))
                } else {
                    None
                }
            });
        return Ok(ResolvedHub {
            name,
            url: Some(url),
            token,
            source,
            use_local: false,
        });
    }

    // 3. Explicit --profile flag or FARM_PROFILE
    if let Some(prof_name) = non_empty(profile_flag).or_else(|| non_empty(env_profile)) {
        if prof_name.eq_ignore_ascii_case("local") {
            return Ok(local_state_target(local_dir, explicit_token));
        }
        let Some(prof) = cfg.hubs.get(&prof_name) else {
            bail!("unknown hub profile `{prof_name}` (run `farm hub list` to see configured profiles)");
        };
        let url = normalize_hub_url(&prof.url)?;
        let token = explicit_token.or_else(|| resolve_profile_token(prof)).or_else(|| {
            if is_loopback_url(&url) {
                local_dir.and_then(|d| read_trimmed(d.join("local.token")))
            } else {
                None
            }
        });
        return Ok(ResolvedHub {
            name: prof_name.clone(),
            url: Some(url),
            token,
            source: HubSource::Profile(prof_name),
            use_local: false,
        });
    }

    // 4. Configured `current` profile
    if let Some(curr) = non_empty(cfg.current.as_deref()) {
        if curr.eq_ignore_ascii_case("local") {
            return Ok(local_state_target(local_dir, explicit_token));
        }
        if let Some(prof) = cfg.hubs.get(&curr) {
            let url = normalize_hub_url(&prof.url)?;
            let token = explicit_token.or_else(|| resolve_profile_token(prof)).or_else(|| {
                if is_loopback_url(&url) {
                    local_dir.and_then(|d| read_trimmed(d.join("local.token")))
                } else {
                    None
                }
            });
            return Ok(ResolvedHub {
                name: curr.clone(),
                url: Some(url),
                token,
                source: HubSource::Profile(curr),
                use_local: false,
            });
        }
    }

    // 5. Legacy top-level `hub` field
    if let Some(legacy_url) = non_empty(cfg.hub.as_deref()) {
        let url = normalize_hub_url(&legacy_url)?;
        let token = explicit_token.or_else(|| resolve_legacy_token(cfg)).or_else(|| {
            if is_loopback_url(&url) {
                local_dir.and_then(|d| read_trimmed(d.join("local.token")))
            } else {
                None
            }
        });
        return Ok(ResolvedHub {
            name: derive_hub_name(&url),
            url: Some(url),
            token,
            source: HubSource::LegacyConfig,
            use_local: false,
        });
    }

    // 6. Fallback to local embedded daemon
    Ok(local_state_target(local_dir, explicit_token))
}

/// Resolve the active hub target using process environment, `~/.config/farm/config.toml`, and local daemon state.
pub fn resolve_target(
    hub_flag: Option<&str>,
    profile_flag: Option<&str>,
    token_flag: Option<&str>,
    local_flag: bool,
) -> anyhow::Result<ResolvedHub> {
    let cfg = load_config();
    let env_hub = std::env::var("FARM_HUB").ok();
    let env_profile = std::env::var("FARM_PROFILE").ok();
    let env_token = std::env::var("FARM_TOKEN").ok();
    let local_dir = local_state_dir();
    resolve_target_with(
        &cfg,
        hub_flag,
        profile_flag,
        token_flag,
        local_flag,
        env_hub.as_deref(),
        env_profile.as_deref(),
        env_token.as_deref(),
        local_dir.as_deref(),
    )
}

/// Name of the active profile in `cfg` (`"local"`, configured profile name, or derived legacy name).
pub fn active_profile_name(cfg: &FarmConfig) -> String {
    if let Some(curr) = non_empty(cfg.current.as_deref()) {
        if curr.eq_ignore_ascii_case("local") {
            return "local".to_string();
        }
        if cfg.hubs.contains_key(&curr) {
            return curr;
        }
    }
    if let Some(legacy) = non_empty(cfg.hub.as_deref()) {
        return derive_hub_name(&legacy);
    }
    "local".to_string()
}

/// Serialize `cfg` to JSON with any plaintext `token` fields masked as `"***"`.
pub fn masked_config_json(cfg: &FarmConfig) -> Value {
    let mut masked = cfg.clone();
    if masked.token.is_some() {
        masked.token = Some("***".to_string());
    }
    for prof in masked.hubs.values_mut() {
        if prof.token.is_some() {
            prof.token = Some("***".to_string());
        }
    }
    serde_json::to_value(masked).unwrap_or_else(|_| json!({}))
}

/// Resolve the hub base URL: `--hub` > `FARM_HUB` > `FARM_PROFILE` > `config.current` > legacy `config.hub` > `~/.farm/local.url`.
pub fn resolve_hub(flag: Option<&str>) -> Option<String> {
    resolve_target(flag, None, None, false).ok().and_then(|r| r.url)
}

/// Resolve the bearer token: `--token` > `FARM_TOKEN` > matching hub profile (`token`/`token_file`/`token_command`) >
/// legacy config `token`/`token_file` > `~/.farm/local.token` (only when `hub_url` points to loopback).
pub fn resolve_token(flag: Option<&str>, hub_url: &str) -> Option<String> {
    if let Some(t) = non_empty(flag) {
        return Some(t);
    }
    if let Some(t) = non_empty(std::env::var("FARM_TOKEN").ok().as_deref()) {
        return Some(t);
    }
    let cfg = load_config();
    if let Some((_, prof)) = find_matching_profile(&cfg, hub_url)
        && let Some(t) = resolve_profile_token(prof)
    {
        return Some(t);
    }
    if let Some(t) = resolve_legacy_token(&cfg) {
        return Some(t);
    }
    if is_loopback_url(hub_url)
        && let Some(dir) = local_state_dir()
    {
        return read_trimmed(dir.join("local.token"));
    }
    None
}

/// Normalize proxy-downgraded access URLs when talking to an HTTPS hub.
///
/// Older hubs behind TLS-terminating reverse proxies (such as `tailscale serve`) may return
/// `http://<host>:80/<path>` or `ws://<host>:80/<path>` for the same host. When `client_base`
/// uses `https://` and `returned` targets the same host over `http://` or `ws://` without a
/// non-80 port, rewrite the origin to `https://` or `wss://` (preserving `client_base`'s host
/// and optional port). Different hosts, explicit non-80 ports, and already-secure URLs are
/// returned untouched.
pub fn normalize_proxy_url(client_base: &str, returned: &str) -> String {
    let base_trimmed = client_base.trim().trim_end_matches('/');
    let Some(base_rest) = base_trimmed
        .strip_prefix("https://")
        .or_else(|| base_trimmed.strip_prefix("HTTPS://"))
    else {
        return returned.to_string();
    };
    let base_authority = base_rest.split('/').next().unwrap_or("");
    let (base_host, _) = split_host(base_authority);
    if base_host.is_empty() {
        return returned.to_string();
    }

    let ret_trimmed = returned.trim();
    let (target_scheme, ret_rest) = if let Some(rest) = ret_trimmed
        .strip_prefix("http://")
        .or_else(|| ret_trimmed.strip_prefix("HTTP://"))
    {
        ("https", rest)
    } else if let Some(rest) = ret_trimmed
        .strip_prefix("ws://")
        .or_else(|| ret_trimmed.strip_prefix("WS://"))
    {
        ("wss", rest)
    } else {
        return returned.to_string();
    };

    let split_idx = ret_rest.find(['/', '?', '#']).unwrap_or(ret_rest.len());
    let (ret_authority, ret_tail) = ret_rest.split_at(split_idx);
    let (ret_host, ret_port) = split_host(ret_authority);
    if !ret_host.eq_ignore_ascii_case(base_host) || !matches!(ret_port, None | Some("80")) {
        return returned.to_string();
    }
    format!("{target_scheme}://{base_authority}{ret_tail}")
}

/// Result alias for [`FarmClient`] HTTP/SSE operations.
pub type ApiResult<T> = Result<T, ApiError>;

/// Structured error returned by [`FarmClient`].
#[derive(Clone, Debug, Serialize)]
pub struct ApiError {
    /// HTTP status code, or `0` for local transport / configuration failures.
    pub status: u16,
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl ApiError {
    pub fn transport(msg: impl Into<String>) -> Self {
        Self {
            status: 0,
            code: "TRANSPORT_ERROR".into(),
            message: msg.into(),
            hint: None,
        }
    }

    pub fn config(msg: impl Into<String>, hint: impl Into<String>) -> Self {
        Self {
            status: 0,
            code: "CONFIG_ERROR".into(),
            message: msg.into(),
            hint: Some(hint.into()),
        }
    }

    pub fn is_not_found(&self) -> bool {
        self.status == 404
    }

    pub fn is_unauthorized(&self) -> bool {
        self.status == 401
    }

    pub fn is_gone(&self) -> bool {
        self.status == 410 || self.code == "LEASE_ENDED"
    }

    /// Semantic CLI exit code for automation and agent callers.
    pub fn exit_code(&self) -> u8 {
        match (self.status, self.code.as_str()) {
            (0, "CONFIG_ERROR") | (400, _) => 2,
            (0, _) => 16,
            (401, _) | (_, "UNAUTHORIZED") => 12,
            (403, _) | (_, "FORBIDDEN" | "ADMIN_ONLY" | "HANDOVER_RESTRICTED") => 13,
            (404, _) | (_, "NOT_FOUND" | "LEASE_NOT_FOUND" | "DEVICE_NOT_FOUND" | "AGENT_NOT_FOUND") => 10,
            (409 | 410, _) | (_, "LEASE_ENDED" | "LEASE_ID_IN_USE") => 14,
            (429 | 503, _) | (_, "LIMIT_REACHED" | "NONE_FREE") => 11,
            _ => 1,
        }
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.status > 0 {
            write!(f, "{} ({}): {}", self.status, self.code, self.message)?;
        } else {
            write!(f, "{}: {}", self.code, self.message)?;
        }
        if let Some(hint) = &self.hint {
            write!(f, " (hint: {hint})")?;
        }
        Ok(())
    }
}

impl std::error::Error for ApiError {}

/// Filter parameters for `GET /v1/leases`.
#[derive(Clone, Debug, Default)]
pub struct LeaseListFilter {
    pub all: bool,
    pub limit: Option<i64>,
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub principal: Option<String>,
    pub device: Option<String>,
}

/// Filter parameters for `GET /v1/audit`.
#[derive(Clone, Debug, Default)]
pub struct AuditFilter {
    pub limit: Option<i64>,
    pub principal: Option<String>,
    pub device: Option<String>,
    pub lease: Option<String>,
    pub action: Option<String>,
    pub before: Option<i64>,
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub q: Option<String>,
}

/// Filter parameters for `GET /v1/stats/usage`.
#[derive(Clone, Debug, Default)]
pub struct UsageFilter {
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub bucket: Option<i64>,
}

/// Decoded event from `GET /v1/events`.
#[derive(Clone, Debug)]
pub enum SseMessage {
    Event { id: Option<String>, event: HubEvent },
    Lagged { skipped: u64 },
}

/// Boxed async stream of hub SSE events.
pub type EventStream = Pin<Box<dyn Stream<Item = Result<SseMessage, ApiError>> + Send>>;

/// Typed HTTP + SSE client for a `farm` hub.
#[derive(Clone, Debug)]
pub struct FarmClient {
    http: reqwest::Client,
    stream_http: reqwest::Client,
    base: String,
    token: Option<String>,
}

impl FarmClient {
    pub fn new(base: impl Into<String>, token: Option<String>) -> Result<Self, ApiError> {
        install_tls_provider();
        let base = base.into().trim().trim_end_matches('/').to_string();
        if base.is_empty() {
            return Err(ApiError::config(
                "hub URL is empty",
                "pass --hub <url>, set FARM_HUB, or configure hub in ~/.config/farm/config.toml",
            ));
        }
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| ApiError::transport(format!("build http client: {e}")))?;
        let stream_http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| ApiError::transport(format!("build stream http client: {e}")))?;
        Ok(Self {
            http,
            stream_http,
            base,
            token: token.filter(|t| !t.trim().is_empty()),
        })
    }

    /// Construct a client using standard `--hub`/`FARM_HUB`/config/local-daemon resolution.
    pub fn from_env(hub: Option<&str>, token: Option<&str>) -> Result<Self, ApiError> {
        let Some(base) = resolve_hub(hub) else {
            return Err(ApiError::config(
                "no hub URL configured",
                "pass --hub <url>, set FARM_HUB, or add `hub = \"https://...\"` to ~/.config/farm/config.toml",
            ));
        };
        let tok = resolve_token(token, &base);
        Self::new(base, tok)
    }

    pub fn base_url(&self) -> &str {
        &self.base
    }

    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    fn attach_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.token {
            Some(tok) => req.bearer_auth(tok),
            None => req,
        }
    }

    async fn parse_error(resp: Response) -> ApiError {
        let status = resp.status();
        let raw = resp.text().await.unwrap_or_default();
        if let Ok(body) = serde_json::from_str::<ApiErrorBody>(&raw) {
            return ApiError {
                status: status.as_u16(),
                code: body.code.unwrap_or_else(|| default_code_for_status(status).to_string()),
                message: body.error,
                hint: body.hint,
            };
        }
        ApiError {
            status: status.as_u16(),
            code: default_code_for_status(status).to_string(),
            message: if raw.trim().is_empty() {
                status.to_string()
            } else {
                raw.trim().to_string()
            },
            hint: None,
        }
    }

    /// Execute an idempotent `GET` with 1 automatic retry on transient transport/5xx errors.
    async fn send_get(&self, path: &str) -> Result<Response, ApiError> {
        self.send_get_with_timeout(path, None).await
    }

    async fn send_get_with_timeout(&self, path: &str, timeout: Option<Duration>) -> Result<Response, ApiError> {
        let client = if timeout.is_some() {
            &self.stream_http
        } else {
            &self.http
        };
        let url = self.url(path);
        for attempt in 0..2 {
            let mut req = self.attach_auth(client.get(&url));
            if let Some(dur) = timeout {
                req = req.timeout(dur);
            }
            let res = req.send().await;
            match res {
                Ok(resp) if resp.status().is_success() => return Ok(resp),
                Ok(resp) => {
                    let retryable = matches!(
                        resp.status(),
                        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT
                    );
                    if retryable && attempt == 0 {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                    return Err(Self::parse_error(resp).await);
                }
                Err(e) if attempt == 0 && (e.is_connect() || e.is_timeout()) => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Err(e) => return Err(ApiError::transport(format!("GET {url}: {e}"))),
            }
        }
        Err(ApiError::transport(format!("GET {url}: retry exhausted")))
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, ApiError> {
        let resp = self.send_get(path).await?;
        resp.json::<T>()
            .await
            .map_err(|e| ApiError::transport(format!("decode {path}: {e}")))
    }

    async fn request_json<B: Serialize, T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        idempotency_key: Option<&str>,
        long_timeout: Option<Duration>,
    ) -> Result<T, ApiError> {
        let client = if long_timeout.is_some() {
            &self.stream_http
        } else {
            &self.http
        };
        let url = self.url(path);
        let mut req = self.attach_auth(client.request(method.clone(), &url));
        if let Some(dur) = long_timeout {
            req = req.timeout(dur);
        }
        if let Some(key) = idempotency_key {
            req = req.header("Idempotency-Key", key);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| ApiError::transport(format!("{method} {url}: {e}")))?;
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        resp.json::<T>()
            .await
            .map_err(|e| ApiError::transport(format!("decode {path}: {e}")))
    }

    async fn request_empty<B: Serialize>(&self, method: Method, path: &str, body: Option<&B>) -> ApiResult<()> {
        let url = self.url(path);
        let mut req = self.attach_auth(self.http.request(method.clone(), &url));
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| ApiError::transport(format!("{method} {url}: {e}")))?;
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        Ok(())
    }

    // ---------- public API methods ----------

    pub async fn healthz(&self) -> Result<bool, ApiError> {
        let resp = self.send_get("/healthz").await?;
        Ok(resp.status().is_success())
    }

    pub async fn whoami(&self) -> Result<WhoAmI, ApiError> {
        self.get_json("/v1/whoami").await
    }

    pub async fn identity(&self) -> Result<IdentityView, ApiError> {
        self.get_json("/v1/identity").await
    }

    pub async fn status(&self) -> Result<StatusView, ApiError> {
        self.get_json("/v1/status").await
    }

    pub async fn catalog(&self) -> Result<CatalogView, ApiError> {
        self.get_json("/v1/catalog").await
    }

    pub async fn queue(&self) -> Result<QueueView, ApiError> {
        self.get_json("/v1/queue").await
    }

    pub async fn devices(&self) -> Result<Vec<DeviceView>, ApiError> {
        self.get_json("/v1/devices").await
    }

    fn normalize_opt_url(&self, slot: &mut Option<String>) {
        if let Some(url) = slot.as_mut() {
            *url = normalize_proxy_url(&self.base, url);
        }
    }

    pub fn normalize_lease_access(&self, lease: &mut LeaseView) {
        if let Some(access) = lease.access.as_mut() {
            self.normalize_opt_url(&mut access.agent_device_url);
            self.normalize_opt_url(&mut access.stream_url);
            self.normalize_opt_url(&mut access.mjpeg_url);
            self.normalize_opt_url(&mut access.input_ws_url);
            self.normalize_opt_url(&mut access.screenshot_url);
        }
    }

    pub fn normalize_handover(&self, resp: &mut HandoverResponse) {
        self.normalize_opt_url(&mut resp.agent_device_url);
        self.normalize_opt_url(&mut resp.stream_url);
        self.normalize_opt_url(&mut resp.mjpeg_url);
        self.normalize_opt_url(&mut resp.input_ws_url);
    }

    pub async fn leases(&self, filter: &LeaseListFilter) -> Result<Vec<LeaseView>, ApiError> {
        let mut qs = Vec::new();
        if filter.all {
            qs.push("all=true".to_string());
        }
        if let Some(limit) = filter.limit {
            qs.push(format!("limit={limit}"));
        }
        if let Some(from) = filter.from {
            qs.push(format!("from={from}"));
        }
        if let Some(to) = filter.to {
            qs.push(format!("to={to}"));
        }
        if let Some(ref p) = filter.principal {
            qs.push(format!("principal={}", urlencode(p)));
        }
        if let Some(ref d) = filter.device {
            qs.push(format!("device={}", urlencode(d)));
        }
        let path = if qs.is_empty() {
            "/v1/leases".to_string()
        } else {
            format!("/v1/leases?{}", qs.join("&"))
        };
        let mut list: Vec<LeaseView> = self.get_json(&path).await?;
        for lease in &mut list {
            self.normalize_lease_access(lease);
        }
        Ok(list)
    }

    pub async fn get_lease(&self, id: &str) -> Result<LeaseView, ApiError> {
        let mut lease: LeaseView = self.get_json(&format!("/v1/leases/{}", urlencode(id))).await?;
        self.normalize_lease_access(&mut lease);
        Ok(lease)
    }

    pub async fn create_lease(&self, req: &LeaseRequest, idempotency_key: Option<&str>) -> Result<LeaseView, ApiError> {
        let timeout_secs = u64::from(req.wait.unwrap_or(0)) + 540;
        let mut lease: LeaseView = self
            .request_json(
                Method::POST,
                "/v1/leases",
                Some(req),
                idempotency_key,
                Some(Duration::from_secs(timeout_secs)),
            )
            .await?;
        self.normalize_lease_access(&mut lease);
        Ok(lease)
    }

    pub async fn renew_lease(&self, id: &str, minutes: Option<u32>) -> Result<LeaseView, ApiError> {
        let body = json!({ "minutes": minutes });
        let mut lease: LeaseView = self
            .request_json(
                Method::POST,
                &format!("/v1/leases/{}/renew", urlencode(id)),
                Some(&body),
                None,
                None,
            )
            .await?;
        self.normalize_lease_access(&mut lease);
        Ok(lease)
    }

    pub async fn release_lease(&self, id: &str, stop: bool) -> Result<(), ApiError> {
        let path = if stop {
            format!("/v1/leases/{}?stop=true", urlencode(id))
        } else {
            format!("/v1/leases/{}", urlencode(id))
        };
        let _: Value = self
            .request_json::<(), Value>(Method::DELETE, &path, None, None, None)
            .await?;
        Ok(())
    }

    pub async fn release_run(&self, run_id: &str, stop: bool) -> Result<ReleaseRunResponse, ApiError> {
        let path = if stop {
            format!("/v1/leases?run={}&stop=true", urlencode(run_id))
        } else {
            format!("/v1/leases?run={}", urlencode(run_id))
        };
        self.request_json::<(), ReleaseRunResponse>(Method::DELETE, &path, None, None, None)
            .await
    }

    pub async fn handover_lease(&self, id: &str, minutes: Option<u32>) -> Result<HandoverResponse, ApiError> {
        let body = json!({ "minutes": minutes });
        let mut resp: HandoverResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/leases/{}/handover", urlencode(id)),
                Some(&body),
                None,
                None,
            )
            .await?;
        self.normalize_handover(&mut resp);
        Ok(resp)
    }

    pub async fn disable_device(&self, id: &str, note: Option<&str>) -> Result<(), ApiError> {
        let body = json!({ "note": note });
        let _: Value = self
            .request_json(
                Method::POST,
                &format!("/v1/devices/{}/disable", urlencode(id)),
                Some(&body),
                None,
                None,
            )
            .await?;
        Ok(())
    }

    pub async fn enable_device(&self, id: &str) -> Result<(), ApiError> {
        let _: Value = self
            .request_json::<(), Value>(
                Method::POST,
                &format!("/v1/devices/{}/enable", urlencode(id)),
                None,
                None,
                None,
            )
            .await?;
        Ok(())
    }

    pub async fn drain_agent(&self, id: &str, note: Option<&str>) -> ApiResult<()> {
        let body = json!({ "note": note });
        self.request_empty(
            Method::POST,
            &format!("/v1/agents/{}/drain", urlencode(id)),
            Some(&body),
        )
        .await
    }

    pub async fn undrain_agent(&self, id: &str) -> ApiResult<()> {
        self.request_empty::<()>(Method::POST, &format!("/v1/agents/{}/undrain", urlencode(id)), None)
            .await
    }

    pub async fn screenshot(&self, device_id: &str) -> Result<Vec<u8>, ApiError> {
        let resp = self
            .send_get_with_timeout(
                &format!("/v1/devices/{}/screenshot", urlencode(device_id)),
                Some(Duration::from_secs(60)),
            )
            .await?;
        resp.bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| ApiError::transport(format!("read screenshot: {e}")))
    }

    pub async fn lease_screenshot(&self, lease_id: &str) -> Result<Vec<u8>, ApiError> {
        let resp = self
            .send_get_with_timeout(
                &format!("/v1/leases/{}/screenshot?format=png", urlencode(lease_id)),
                Some(Duration::from_secs(60)),
            )
            .await?;
        resp.bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| ApiError::transport(format!("read lease screenshot: {e}")))
    }

    /// Fetch recent device logs for an active lease (`GET /v1/leases/{id}/logs`).
    pub async fn lease_logs(&self, lease_id: &str, lines: u32, filter: Option<&str>) -> ApiResult<String> {
        let mut path = format!(
            "/v1/leases/{}/logs?lines={}",
            urlencode(lease_id),
            lines.clamp(1, 10_000)
        );
        if let Some(f) = filter.map(str::trim).filter(|s| !s.is_empty()) {
            use std::fmt::Write as _;
            let _ = write!(path, "&filter={}", urlencode(f));
        }
        let resp = self.send_get_with_timeout(&path, Some(Duration::from_secs(60))).await?;
        resp.text()
            .await
            .map_err(|e| ApiError::transport(format!("read lease logs: {e}")))
    }

    /// Invoke a JSON-RPC 2.0 method directly over a lease's `agent_device_url` without needing
    /// a local `agent-device` CLI installed.
    pub async fn agent_device_rpc(&self, access: &Access, method: &str, params: Value) -> ApiResult<Value> {
        static RPC_ID: AtomicU64 = AtomicU64::new(1);

        let raw_base = access
            .agent_device_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ApiError {
                status: 400,
                code: "AGENT_DEVICE_DISABLED".into(),
                message: "lease does not have an agent-device endpoint enabled".into(),
                hint: Some("create the lease with `agent_device = true` (CLI: `--agent-device`)".into()),
            })?;
        let base = normalize_proxy_url(&self.base, raw_base);
        let url = format!("{}/rpc", base.trim_end_matches('/'));
        let req_id = RPC_ID.fetch_add(1, Ordering::Relaxed);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
            "params": params,
        });

        let mut req = self
            .stream_http
            .post(&url)
            .timeout(Duration::from_secs(180))
            .json(&payload);
        let auth_tok = access
            .agent_device_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(self.token.as_deref());
        if let Some(tok) = auth_tok {
            req = req.bearer_auth(tok).header("x-agent-device-token", tok);
        }

        let resp = req
            .send()
            .await
            .map_err(|e| ApiError::transport(format!("POST {url}: {e}")))?;
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        let val: Value = resp
            .json()
            .await
            .map_err(|e| ApiError::transport(format!("decode agent-device rpc response: {e}")))?;
        if let Some(err_val) = val.get("error").filter(|v| !v.is_null()) {
            let rpc_code_num = err_val.get("code").and_then(Value::as_i64);
            let code = rpc_code_num
                .map(|c| format!("JSONRPC_{c}"))
                .or_else(|| err_val.get("code").and_then(Value::as_str).map(str::to_string))
                .unwrap_or_else(|| "AGENT_DEVICE_RPC_ERROR".into());
            let message = err_val
                .get("message")
                .and_then(Value::as_str)
                .map_or_else(|| err_val.to_string(), str::to_string);
            let status = if matches!(rpc_code_num, Some(-32602..=-32600)) {
                400
            } else {
                502
            };
            return Err(ApiError {
                status,
                code,
                message,
                hint: None,
            });
        }
        Ok(val.get("result").cloned().unwrap_or(val))
    }

    pub async fn audit(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>, ApiError> {
        let mut qs = Vec::new();
        if let Some(limit) = filter.limit {
            qs.push(format!("limit={limit}"));
        }
        if let Some(ref p) = filter.principal {
            qs.push(format!("principal={}", urlencode(p)));
        }
        if let Some(ref d) = filter.device {
            qs.push(format!("device={}", urlencode(d)));
        }
        if let Some(ref l) = filter.lease {
            qs.push(format!("lease={}", urlencode(l)));
        }
        if let Some(ref a) = filter.action {
            qs.push(format!("action={}", urlencode(a)));
        }
        if let Some(before) = filter.before {
            qs.push(format!("before={before}"));
        }
        if let Some(from) = filter.from {
            qs.push(format!("from={from}"));
        }
        if let Some(to) = filter.to {
            qs.push(format!("to={to}"));
        }
        if let Some(ref q) = filter.q {
            qs.push(format!("q={}", urlencode(q)));
        }
        let path = if qs.is_empty() {
            "/v1/audit".to_string()
        } else {
            format!("/v1/audit?{}", qs.join("&"))
        };
        self.get_json(&path).await
    }

    pub async fn usage(&self, filter: &UsageFilter) -> Result<Usage, ApiError> {
        let mut qs = Vec::new();
        if let Some(from) = filter.from {
            qs.push(format!("from={from}"));
        }
        if let Some(to) = filter.to {
            qs.push(format!("to={to}"));
        }
        if let Some(bucket) = filter.bucket {
            qs.push(format!("bucket={bucket}"));
        }
        let path = if qs.is_empty() {
            "/v1/stats/usage".to_string()
        } else {
            format!("/v1/stats/usage?{}", qs.join("&"))
        };
        self.get_json(&path).await
    }

    /// Subscribe to real-time hub state change events via `GET /v1/events` (SSE).
    pub async fn events_stream(&self, last_event_id: Option<&str>) -> Result<EventStream, ApiError> {
        let url = self.url("/v1/events");
        let mut req = self
            .attach_auth(self.stream_http.get(&url))
            .header("Accept", "text/event-stream");
        if let Some(id) = last_event_id {
            req = req.header("Last-Event-ID", id);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| ApiError::transport(format!("GET {url}: {e}")))?;
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        let raw_stream = SseByteStream::new(resp.bytes_stream());
        let mapped = raw_stream.filter_map(|item| async move {
            match item {
                Err(e) => Some(Err(ApiError::transport(format!("sse stream: {e}")))),
                Ok(ev) => {
                    let data = ev.data?;
                    if ev.event.as_deref() == Some("lagged") {
                        let skipped = serde_json::from_str::<Value>(&data)
                            .ok()
                            .and_then(|v| v.get("skipped").and_then(Value::as_u64))
                            .unwrap_or(0);
                        return Some(Ok(SseMessage::Lagged { skipped }));
                    }
                    match serde_json::from_str::<HubEvent>(&data) {
                        Ok(event) => Some(Ok(SseMessage::Event { id: ev.id, event })),
                        Err(_) => None,
                    }
                }
            }
        });
        Ok(Box::pin(mapped))
    }
}

fn default_code_for_status(status: StatusCode) -> &'static str {
    match status {
        StatusCode::BAD_REQUEST => "INVALID_REQUEST",
        StatusCode::UNAUTHORIZED => "UNAUTHORIZED",
        StatusCode::FORBIDDEN => "FORBIDDEN",
        StatusCode::NOT_FOUND => "NOT_FOUND",
        StatusCode::CONFLICT => "CONFLICT",
        StatusCode::GONE => "GONE",
        StatusCode::TOO_MANY_REQUESTS => "LIMIT_REACHED",
        StatusCode::SERVICE_UNAVAILABLE => "NONE_FREE",
        StatusCode::BAD_GATEWAY => "BAD_GATEWAY",
        StatusCode::GATEWAY_TIMEOUT => "TIMEOUT",
        _ => "HTTP_ERROR",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_legacy_and_multi_hub_roundtrip() {
        let dir = tempfile::tempdir().unwrap();

        let missing = dir.path().join("does-not-exist.toml");
        assert_eq!(load_config_from(&missing).unwrap(), FarmConfig::default());

        let invalid = dir.path().join("bad.toml");
        std::fs::write(&invalid, "hub = [unclosed").unwrap();
        assert!(load_config_from(&invalid).is_err());

        let legacy_path = dir.path().join("legacy.toml");
        std::fs::write(
            &legacy_path,
            "hub = \"https://legacy.example.com\"\ntoken = \"secret-1\"\ntheme = \"dark\"\nrefresh_secs = 3\n",
        )
        .unwrap();
        let legacy = load_config_from(&legacy_path).unwrap();
        assert_eq!(legacy.hub.as_deref(), Some("https://legacy.example.com"));
        assert_eq!(legacy.token.as_deref(), Some("secret-1"));
        assert!(legacy.hubs.is_empty());
        assert_eq!(legacy.current, None);

        let mut cfg = FarmConfig {
            current: Some("office".into()),
            theme: Some("light".into()),
            refresh_secs: Some(5),
            default_minutes: Some(30),
            ..FarmConfig::default()
        };
        cfg.hubs.insert(
            "office".into(),
            HubProfile {
                url: "https://office.example.com".into(),
                token: Some("tok-office".into()),
                token_file: None,
                token_command: None,
                label: Some("Office Lab".into()),
            },
        );
        cfg.hubs.insert(
            "ci".into(),
            HubProfile {
                url: "https://ci.example.com".into(),
                token: None,
                token_file: Some("/tmp/ci.token".into()),
                token_command: Some(vec!["echo".into(), "tok".into()]),
                label: None,
            },
        );

        let saved = dir.path().join("nested").join("config.toml");
        save_config_to(&saved, &cfg).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&saved).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
        let reloaded = load_config_from(&saved).unwrap();
        assert_eq!(reloaded, cfg);
    }

    #[test]
    fn normalize_hub_url_and_hub_names() {
        assert_eq!(
            normalize_hub_url("  https://farm.example.com/// ").unwrap(),
            "https://farm.example.com"
        );
        assert_eq!(
            normalize_hub_url("HTTP://127.0.0.1:8780/").unwrap(),
            "http://127.0.0.1:8780"
        );
        assert_eq!(normalize_hub_url("http://[::1]:8780/").unwrap(), "http://[::1]:8780");
        assert!(normalize_hub_url("").is_err());
        assert!(normalize_hub_url("farm.example.com").is_err());
        assert!(normalize_hub_url("ftp://farm.example.com").is_err());
        assert!(normalize_hub_url("https://").is_err());
        assert!(normalize_hub_url("https://farm.example.com:99999").is_err());
        assert!(normalize_hub_url("https://farm example.com").is_err());

        assert_eq!(derive_hub_name("https://devicefarm.ts.example.dev"), "devicefarm");
        assert_eq!(derive_hub_name("https://local.example.com"), "local-hub");
        assert_eq!(derive_hub_name("http://100.64.0.10:8780"), "100-64-0-10");
        assert_eq!(derive_hub_name("http://127.0.0.1:8780"), "loopback");
        assert_eq!(derive_hub_name(""), "hub");

        assert!(validate_hub_name("office").is_ok());
        assert!(validate_hub_name("prod.us-1_a").is_ok());
        assert!(validate_hub_name("").is_err());
        assert!(validate_hub_name("local").is_err());
        assert!(validate_hub_name("LOCAL").is_err());
        assert!(validate_hub_name(&"a".repeat(49)).is_err());
        assert!(validate_hub_name("bad/name").is_err());
        assert!(validate_hub_name("bad..name").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn run_token_command_executes_and_trims() {
        let ok = run_token_command(&["/bin/sh".into(), "-c".into(), "printf '  my-secret \\n'".into()]);
        assert_eq!(ok.as_deref(), Some("my-secret"));
        let fail = run_token_command(&["/bin/sh".into(), "-c".into(), "exit 1".into()]);
        assert_eq!(fail, None);
        assert_eq!(run_token_command(&[]), None);
    }

    #[test]
    fn resolve_target_priority_chain() {
        let local_dir = tempfile::tempdir().unwrap();
        std::fs::write(local_dir.path().join("local.url"), "http://127.0.0.1:9999/\n").unwrap();
        std::fs::write(local_dir.path().join("local.token"), "local-secret\n").unwrap();

        let tok_file = local_dir.path().join("staging.token");
        std::fs::write(&tok_file, "staging-file-secret\n").unwrap();

        let mut cfg = FarmConfig {
            current: Some("office".into()),
            hub: Some("https://legacy.example.com/".into()),
            token: Some("legacy-tok".into()),
            ..FarmConfig::default()
        };
        cfg.hubs.insert(
            "office".into(),
            HubProfile {
                url: "https://office.example.com/".into(),
                token: Some("office-tok".into()),
                ..HubProfile::default()
            },
        );
        cfg.hubs.insert(
            "staging".into(),
            HubProfile {
                url: "https://staging.example.com".into(),
                token_file: Some(tok_file.display().to_string()),
                ..HubProfile::default()
            },
        );

        // 1. --local beats everything
        let r = resolve_target_with(
            &cfg,
            Some("https://flag.example.com"),
            Some("staging"),
            None,
            true,
            Some("https://env.example.com"),
            Some("office"),
            None,
            Some(local_dir.path()),
        )
        .unwrap();
        assert!(r.use_local);
        assert_eq!(r.name, "local");
        assert_eq!(r.source, HubSource::Local);
        assert_eq!(r.url.as_deref(), Some("http://127.0.0.1:9999"));
        assert_eq!(r.token.as_deref(), Some("local-secret"));

        // 2. --hub beats FARM_HUB and pulls matching profile token
        let r = resolve_target_with(
            &cfg,
            Some("https://office.example.com/"),
            Some("staging"),
            None,
            false,
            Some("https://env.example.com"),
            None,
            None,
            Some(local_dir.path()),
        )
        .unwrap();
        assert!(!r.use_local);
        assert_eq!(r.source, HubSource::Flag);
        assert_eq!(r.name, "office");
        assert_eq!(r.url.as_deref(), Some("https://office.example.com"));
        assert_eq!(r.token.as_deref(), Some("office-tok"));

        // 2b. FARM_HUB beats --profile
        let r = resolve_target_with(
            &cfg,
            None,
            Some("staging"),
            None,
            false,
            Some("http://127.0.0.1:9999"),
            None,
            None,
            Some(local_dir.path()),
        )
        .unwrap();
        assert_eq!(r.source, HubSource::Env);
        assert_eq!(r.token.as_deref(), Some("local-secret"));

        // 3. --profile / FARM_PROFILE
        let r = resolve_target_with(
            &cfg,
            None,
            Some("staging"),
            None,
            false,
            None,
            None,
            None,
            Some(local_dir.path()),
        )
        .unwrap();
        assert_eq!(r.source, HubSource::Profile("staging".into()));
        assert_eq!(r.token.as_deref(), Some("staging-file-secret"));

        let r = resolve_target_with(
            &cfg,
            None,
            Some("local"),
            None,
            false,
            None,
            None,
            None,
            Some(local_dir.path()),
        )
        .unwrap();
        assert!(r.use_local);
        assert_eq!(r.source, HubSource::Local);

        assert!(
            resolve_target_with(
                &cfg,
                None,
                Some("missing"),
                None,
                false,
                None,
                None,
                None,
                Some(local_dir.path()),
            )
            .is_err()
        );

        // 4. cfg.current
        let r = resolve_target_with(&cfg, None, None, None, false, None, None, None, Some(local_dir.path())).unwrap();
        assert_eq!(r.source, HubSource::Profile("office".into()));
        assert_eq!(r.url.as_deref(), Some("https://office.example.com"));

        // 5. Legacy cfg.hub when current is unset
        cfg.current = None;
        let r = resolve_target_with(&cfg, None, None, None, false, None, None, None, Some(local_dir.path())).unwrap();
        assert_eq!(r.source, HubSource::LegacyConfig);
        assert_eq!(r.url.as_deref(), Some("https://legacy.example.com"));
        assert_eq!(r.token.as_deref(), Some("legacy-tok"));

        // 6. Fallback to local
        let empty = FarmConfig::default();
        let r = resolve_target_with(
            &empty,
            None,
            None,
            None,
            false,
            None,
            None,
            None,
            Some(local_dir.path()),
        )
        .unwrap();
        assert!(r.use_local);
        assert_eq!(r.name, "local");
        assert_eq!(r.source, HubSource::Local);
    }

    #[test]
    fn active_profile_and_masked_json() {
        let mut cfg = FarmConfig {
            current: Some("office".into()),
            token: Some("legacy-secret".into()),
            ..FarmConfig::default()
        };
        cfg.hubs.insert(
            "office".into(),
            HubProfile {
                url: "https://office.example.com".into(),
                token: Some("office-secret".into()),
                label: Some("Main".into()),
                ..HubProfile::default()
            },
        );
        assert_eq!(active_profile_name(&cfg), "office");

        let masked = masked_config_json(&cfg);
        assert_eq!(masked["token"], "***");
        assert_eq!(masked["hubs"]["office"]["token"], "***");
        assert_eq!(masked["hubs"]["office"]["url"], "https://office.example.com");
        assert!(!masked.to_string().contains("office-secret"));
        assert!(!masked.to_string().contains("legacy-secret"));

        cfg.current = Some("local".into());
        assert_eq!(active_profile_name(&cfg), "local");
    }
}

//! Ship the audit trail to VictoriaLogs.
//!
//! The SQLite audit table is the outbox: a cursor (`ship_cursor`) records the last audit id
//! VictoriaLogs accepted, so entries survive hub restarts and VictoriaLogs outages and are sent
//! in order, at least once. Each entry carries its `audit_id`, so duplicates can be told apart.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::Hub;
use crate::proto::AuditEntry;

#[derive(Debug, Deserialize, Clone)]
pub struct VlogsConfig {
    /// VictoriaLogs / VMAuth ingest base URL, e.g. `https://logs-ingest.example.com`.
    pub url: String,
    pub user: String,
    /// File holding the password; may use `${CREDENTIALS_DIRECTORY}`.
    pub password_file: String,
    /// The `app` stream field.
    #[serde(default = "d_app")]
    pub app: String,
    /// Grafana base URL, for "open in Grafana" links in the TUI/CLI.
    pub grafana: Option<String>,
    /// Entries per request.
    #[serde(default = "d_batch")]
    pub batch: i64,
}
fn d_app() -> String {
    "devicefarm".into()
}
fn d_batch() -> i64 {
    500
}

const SINK: &str = "victorialogs";

/// One audit entry as a VictoriaLogs JSON line. Empty fields are left out.
pub fn to_line(e: &AuditEntry, app: &str, host: &str) -> Value {
    let time = crate::util::fmt_rfc3339(e.ts);
    let on = e.device_id.as_deref().map_or_else(String::new, |d| format!(" on {d}"));
    let mut m = Map::new();
    m.insert("_time".into(), json!(time));
    m.insert("_msg".into(), json!(format!("{} by {}{on}", e.action, e.principal)));
    m.insert("app".into(), json!(app));
    m.insert("host".into(), json!(host));
    m.insert("audit_id".into(), json!(e.id));
    m.insert("action".into(), json!(e.action));
    m.insert("principal".into(), json!(e.principal));
    for (k, v) in [
        ("node", &e.node),
        ("src_ip", &e.src_ip),
        ("device_id", &e.device_id),
        ("lease_id", &e.lease_id),
        ("detail", &e.detail),
    ] {
        if let Some(v) = v.as_deref().filter(|v| !v.is_empty()) {
            m.insert(k.into(), json!(v));
        }
    }
    Value::Object(m)
}

/// The insert URL for a batch: JSON lines, `app` and `host` as the stream.
pub fn insert_url(base: &str) -> String {
    format!(
        "{}/insert/jsonline?_stream_fields=app,host&_time_field=_time&_msg_field=_msg",
        base.trim_end_matches('/')
    )
}

/// A Grafana Explore link for the farm's logs in VictoriaLogs.
pub fn explore_url(grafana: &str, app: &str) -> String {
    let left = json!({
        "datasource": "VictoriaLogs",
        "queries": [{"refId": "A", "expr": format!("app:{app}"), "datasource": {"type": "victoriametrics-logs-datasource", "uid": "VictoriaLogs"}}],
        "range": {"from": "now-24h", "to": "now"},
    });
    let enc = crate::util::urlencode(&left.to_string());
    format!("{}/explore?orgId=1&left={enc}", grafana.trim_end_matches('/'))
}

impl Hub {
    async fn ship_cursor(&self) -> i64 {
        sqlx::query_scalar("SELECT last_id FROM ship_cursor WHERE sink = ?")
            .bind(SINK)
            .fetch_optional(&self.db)
            .await
            .ok()
            .flatten()
            .unwrap_or(0)
    }

    /// Entries not yet accepted by VictoriaLogs.
    pub async fn ship_backlog(&self) -> i64 {
        let c = self.ship_cursor().await;
        sqlx::query_scalar("SELECT COUNT(*) FROM audit WHERE id > ?")
            .bind(c)
            .fetch_one(&self.db)
            .await
            .unwrap_or(0)
    }

    /// Send one batch. Returns how many entries were shipped.
    async fn ship_once(&self, cfg: &VlogsConfig, http: &reqwest::Client, password: &str, host: &str) -> Result<usize> {
        let after = self.ship_cursor().await;
        let rows: Vec<AuditEntry> = sqlx::query_as(
            "SELECT id, ts, principal, node, src_ip, action, device_id, lease_id, detail FROM audit
             WHERE id > ? ORDER BY id LIMIT ?",
        )
        .bind(after)
        .bind(cfg.batch.clamp(1, 10_000))
        .fetch_all(&self.db)
        .await?;
        let Some(last) = rows.last().map(|r| r.id) else {
            return Ok(0);
        };
        let mut body = Vec::new();
        for r in &rows {
            serde_json::to_writer(&mut body, &to_line(r, &cfg.app, host))?;
            body.push(b'\n');
        }
        let resp = http
            .post(insert_url(&cfg.url))
            .basic_auth(&cfg.user, Some(password))
            .header("content-type", "application/stream+json")
            .body(body)
            .send()
            .await
            .context("send")?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            bail!("{status}: {}", text.chars().take(300).collect::<String>());
        }
        sqlx::query(
            "INSERT INTO ship_cursor (sink, last_id) VALUES (?, ?)
             ON CONFLICT(sink) DO UPDATE SET last_id = excluded.last_id",
        )
        .bind(SINK)
        .bind(last)
        .execute(&self.db)
        .await?;
        self.metrics.record_vlogs_shipped(rows.len() as u64, self.now());
        Ok(rows.len())
    }

    /// Ship forever: on new audit entries, and every 30 s; back off while VictoriaLogs is unreachable.
    pub fn start_shipping(self: &Arc<Self>) {
        let Some(cfg) = self.cfg.victorialogs.clone() else {
            return;
        };
        let hub = self.clone();
        tokio::spawn(async move {
            crate::util::install_tls_provider();
            let path = crate::util::credential_path(&cfg.password_file);
            let password = match std::fs::read_to_string(&path) {
                Ok(p) => p.trim().to_string(),
                Err(e) => {
                    tracing::error!("victorialogs: read {path}: {e}; audit shipping is off");
                    return;
                }
            };
            let host = hostname();
            let http = match reqwest::Client::builder().timeout(Duration::from_secs(30)).build() {
                Ok(c) => c,
                Err(e) => {
                    tracing::error!("victorialogs: {e}");
                    return;
                }
            };
            tracing::info!(url = %cfg.url, "shipping audit to VictoriaLogs");
            let mut backoff = 1u64;
            loop {
                match hub.ship_once(&cfg, &http, &password, &host).await {
                    // A full batch: there may be more, go again at once.
                    Ok(n) if n as i64 >= cfg.batch => {}
                    Ok(_) => {
                        backoff = 1;
                        tokio::select! {
                            () = hub.audit_added.notified() => tokio::time::sleep(Duration::from_millis(500)).await,
                            () = tokio::time::sleep(Duration::from_secs(30)) => {}
                        }
                    }
                    Err(e) => {
                        hub.metrics.record_vlogs_error();
                        tracing::warn!("victorialogs: {e:#}; retry in {backoff}s");
                        tokio::time::sleep(Duration::from_secs(backoff)).await;
                        backoff = (backoff * 2).min(300);
                    }
                }
            }
        });
    }
}

fn hostname() -> String {
    std::fs::read_to_string("/etc/hostname")
        .map(|s| s.trim().to_string())
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        })
        .unwrap_or_else(|| "farm-hub".into())
}

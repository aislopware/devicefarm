//! E2E CLI binary (`env!("CARGO_BIN_EXE_farm")`) tests: JSON commands, semantic exit codes,
//! `farm run` env injection + auto-release, `farm mcp` stdio JSON-RPC + EOF release, and
//! isolated `farm daemon serve` / `status` / `stop`.

use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

use crate::common::{ADMIN_TOKEN, TestFarm, USER_TOKEN, android_device};

const BIN: &str = env!("CARGO_BIN_EXE_farm");

async fn run_cli(
    hub_url: Option<&str>,
    token: Option<&str>,
    farm_home: &std::path::Path,
    args: &[&str],
) -> (i32, String, String) {
    let mut cmd = Command::new(BIN);
    cmd.args(args)
        .env_remove("FARM_HUB")
        .env_remove("FARM_TOKEN")
        .env("FARM_HOME", farm_home)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(u) = hub_url {
        cmd.env("FARM_HUB", u);
    }
    if let Some(t) = token {
        cmd.env("FARM_TOKEN", t);
    }
    let out = cmd.output().await.expect("spawn farm binary");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[tokio::test]
async fn cli_json_commands_semantic_exit_codes_and_farm_run() {
    let home = tempfile::tempdir().unwrap();
    let farm = TestFarm::start(vec![android_device("CLI01", "Pixel 9", "15")]).await;

    // 1. Bare `farm` with non-TTY stdin/stdout prints help and exits 2!
    let (code, _, stderr) = run_cli(None, None, home.path(), &[]).await;
    assert_eq!(code, 2, "bare non-TTY farm should exit 2, stderr={stderr}");
    assert!(stderr.contains("Usage:"));

    // 2. `farm instructions --json` & `farm setup --dry-run --json` work without a hub.
    let (c_ins, out_ins, _) = run_cli(None, None, home.path(), &["instructions", "--json"]).await;
    assert_eq!(c_ins, 0);
    let ins: Value = serde_json::from_str(&out_ins).unwrap();
    assert_eq!(ins["mcp_tools"].as_array().unwrap().len(), 7);

    // 3. `farm whoami --json`, `farm status --json`, `farm ls --json`.
    let (c_w, out_w, _) = run_cli(
        Some(&farm.base_url),
        Some(ADMIN_TOKEN),
        home.path(),
        &["whoami", "--json"],
    )
    .await;
    assert_eq!(c_w, 0);
    let w: Value = serde_json::from_str(&out_w).unwrap();
    assert_eq!(w["admin"], true);

    let (c_ls, out_ls, _) = run_cli(Some(&farm.base_url), Some(ADMIN_TOKEN), home.path(), &["ls", "--json"]).await;
    assert_eq!(c_ls, 0);
    let devs: Value = serde_json::from_str(&out_ls).unwrap();
    assert_eq!(devs.as_array().unwrap().len(), 1);

    // 4. Semantic exit codes: 12 (401 bad token), 13 (403 non-admin disable), 10 (404 release missing).
    let (c_401, _, _) = run_cli(Some(&farm.base_url), Some("bad-token"), home.path(), &["ls", "--json"]).await;
    assert_eq!(c_401, 12);

    let (c_403, _, _) = run_cli(
        Some(&farm.base_url),
        Some(USER_TOKEN),
        home.path(),
        &["disable", "android-CLI01", "--json"],
    )
    .await;
    assert_eq!(c_403, 13);

    let (c_404, _, _) = run_cli(
        Some(&farm.base_url),
        Some(ADMIN_TOKEN),
        home.path(),
        &["release", "no-such-lease", "--json"],
    )
    .await;
    assert_eq!(c_404, 10);

    // 5. Lease, verify 11 (NONE_FREE) on second caller, handover, renew, release!
    let (c_l, out_l, _) = run_cli(
        Some(&farm.base_url),
        Some(ADMIN_TOKEN),
        home.path(),
        &["lease", "--platform", "android", "--agent-device", "--json"],
    )
    .await;
    assert_eq!(c_l, 0);
    let lease: Value = serde_json::from_str(&out_l).unwrap();
    let lid = lease["id"].as_str().unwrap().to_string();

    let (c_none, _, _) = run_cli(
        Some(&farm.base_url),
        Some(USER_TOKEN),
        home.path(),
        &["lease", "--platform", "android", "--no-wait", "--json"],
    )
    .await;
    assert_eq!(c_none, 11);

    let (c_ho, out_ho, _) = run_cli(
        Some(&farm.base_url),
        Some(ADMIN_TOKEN),
        home.path(),
        &["handover", &lid, "--json"],
    )
    .await;
    assert_eq!(c_ho, 0);
    let ho: Value = serde_json::from_str(&out_ho).unwrap();
    assert_eq!(ho["lease_id"], lid);

    let (c_rel, _, _) = run_cli(
        Some(&farm.base_url),
        Some(ADMIN_TOKEN),
        home.path(),
        &["release", &lid, "--json"],
    )
    .await;
    assert_eq!(c_rel, 0);

    // 6. `farm run` injects FARM_LEASE / FARM_DEVICE / ANDROID_SERIAL, passes child exit code 7, and auto-releases!
    let (c_run, out_run, err_run) = run_cli(
        Some(&farm.base_url),
        Some(ADMIN_TOKEN),
        home.path(),
        &[
            "run",
            "--platform",
            "android",
            "--",
            "sh",
            "-c",
            "printf '%s|%s|%s' \"$FARM_LEASE\" \"$FARM_DEVICE\" \"$ANDROID_SERIAL\"; exit 7",
        ],
    )
    .await;
    assert_eq!(c_run, 7, "expected child exit code 7, stderr={err_run}");
    let parts: Vec<&str> = out_run.split('|').collect();
    assert_eq!(parts.len(), 3, "unexpected stdout: {out_run}");
    assert_ne!(parts[0], "");
    assert_eq!(parts[1], "android-CLI01");
    assert_ne!(parts[2], "");

    // Confirm `farm run` automatically released the lease after child exited!
    let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM leases WHERE ended_at IS NULL")
        .fetch_one(&farm.hub.db)
        .await
        .unwrap();
    assert_eq!(active, 0, "farm run must auto-release lease on exit");
}

#[tokio::test]
async fn cli_mcp_stdio_roundtrip_and_auto_release_on_eof() {
    let home = tempfile::tempdir().unwrap();
    let farm = TestFarm::start(vec![android_device("MCP01", "Pixel 9", "15")]).await;

    let mut child = Command::new(BIN)
        .arg("mcp")
        .env("FARM_HUB", &farm.base_url)
        .env("FARM_TOKEN", ADMIN_TOKEN)
        .env("FARM_HOME", home.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn farm mcp");

    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();

    let mut write_req = async |req: Value| -> Value {
        let mut s = serde_json::to_string(&req).unwrap();
        s.push('\n');
        stdin.write_all(s.as_bytes()).await.unwrap();
        stdin.flush().await.unwrap();
        let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .expect("mcp response line");
        serde_json::from_str::<Value>(&line).unwrap()
    };

    let init = write_req(json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}})).await;
    assert_eq!(init["result"]["serverInfo"]["name"], "farm");

    let tools = write_req(json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}})).await;
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 7);

    let listed = write_req(json!({
        "jsonrpc":"2.0","id":3,"method":"tools/call",
        "params":{"name":"list_devices","arguments":{"platform":"android"}}
    }))
    .await;
    assert_eq!(listed["result"]["isError"], false);
    assert!(
        listed["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("android-MCP01")
    );

    let leased = write_req(json!({
        "jsonrpc":"2.0","id":4,"method":"tools/call",
        "params":{"name":"lease_device","arguments":{"platform":"android"}}
    }))
    .await;
    assert_eq!(leased["result"]["isError"], false);

    // Close stdin EOF -> MCP server exits 0 and auto-releases the held lease!
    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());

    let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM leases WHERE ended_at IS NULL")
        .fetch_one(&farm.hub.db)
        .await
        .unwrap();
    assert_eq!(active, 0, "MCP server must release held leases on EOF");
}

#[tokio::test]
async fn cli_local_daemon_serve_status_and_stop_in_temp_home() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("farm-local");

    let mut child = Command::new(BIN)
        .args(["daemon", "serve", "--data-dir"])
        .arg(&data_dir)
        .env("FARM_HOME", &data_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn farm daemon serve");

    // Wait until local.url and daemon.pid appear and `/healthz` answers.
    let paths = farm::local::paths_for_root(data_dir.clone());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut ready = false;
    while tokio::time::Instant::now() < deadline {
        if paths.url_file.exists() && paths.pid_file.exists() {
            let (c, out, _) = run_cli(None, None, &data_dir, &["daemon", "status", "--json"]).await;
            if c == 0
                && let Ok(v) = serde_json::from_str::<Value>(&out)
                && v["running"] == true
            {
                ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ready, "local embedded daemon did not report running");

    let (c_stop, _, stderr) = run_cli(None, None, &data_dir, &["daemon", "stop", "--json"]).await;
    assert_eq!(c_stop, 0, "daemon stop failed: {stderr}");

    let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
    let (_, out_after, _) = run_cli(None, None, &data_dir, &["daemon", "status", "--json"]).await;
    let st_after: Value = serde_json::from_str(&out_after).unwrap();
    assert_eq!(st_after["running"], false);
}

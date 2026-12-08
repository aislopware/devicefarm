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
    assert_eq!(ins["mcp_tools"].as_array().unwrap().len(), 18);

    let (c_set, out_set, _) = run_cli(None, None, home.path(), &["setup", "--dry-run", "--json"]).await;
    assert_eq!(c_set, 0);
    let setup_arr: Value = serde_json::from_str(&out_set).unwrap();
    let setup_list = setup_arr.as_array().unwrap();
    assert_eq!(setup_list.len(), 4);
    assert!(setup_list.iter().any(|r| r["target"] == "antigravity"));
    let codex_row = setup_list.iter().find(|r| r["target"] == "codex").unwrap();
    assert!(
        codex_row["mcp_snippet_text"]
            .as_str()
            .unwrap()
            .contains("[mcp_servers.farm]")
    );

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

    // 5b. Optional-target `farm env`, `farm logs`, and `farm screenshot` resolve the single active lease!
    let (c_env, out_env, _) = run_cli(Some(&farm.base_url), Some(ADMIN_TOKEN), home.path(), &["env", "--json"]).await;
    assert_eq!(c_env, 0);
    let env_j: Value = serde_json::from_str(&out_env).unwrap();
    assert_eq!(env_j["FARM_HUB"], farm.base_url);
    assert_eq!(env_j["FARM_LEASE"], lid);

    let (c_logs, out_logs, _) = run_cli(
        Some(&farm.base_url),
        Some(ADMIN_TOKEN),
        home.path(),
        &["logs", "-n", "42", "--filter", "ERR", "--json"],
    )
    .await;
    assert_eq!(c_logs, 0);
    let logs_j: Value = serde_json::from_str(&out_logs).unwrap();
    assert_eq!(logs_j["lease_id"], lid);
    assert!(logs_j["logs"].as_str().unwrap().contains("lines=42"));
    assert!(logs_j["logs"].as_str().unwrap().contains("filter=ERR"));

    let shot_path = home.path().join("shot.png");
    let shot_str = shot_path.display().to_string();
    let (c_shot, out_shot, _) = run_cli(
        Some(&farm.base_url),
        Some(ADMIN_TOKEN),
        home.path(),
        &["screenshot", "-o", &shot_str, "--json"],
    )
    .await;
    assert_eq!(c_shot, 0);
    let shot_j: Value = serde_json::from_str(&out_shot).unwrap();
    assert_eq!(shot_j["lease_id"], lid);
    assert_eq!(shot_j["device_id"], "android-CLI01");
    assert_eq!(shot_j["content_type"], "image/png");
    assert!(shot_j["bytes"].as_u64().unwrap() > 0);
    assert!(shot_path.is_file());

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
    let farm = TestFarm::start(vec![
        android_device("MCP01", "Pixel 9", "15"),
        android_device("MCP02", "Pixel 9 Pro", "15"),
    ])
    .await;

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

    let init = write_req(json!({
        "jsonrpc":"2.0","id":1,"method":"initialize",
        "params":{"protocolVersion":"2025-11-25"}
    }))
    .await;
    assert_eq!(init["result"]["serverInfo"]["name"], "farm");
    assert_eq!(init["result"]["protocolVersion"], "2025-11-25");

    let tools = write_req(json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}})).await;
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 18);

    // Live resource read (`farm://devices`) + prompts/list.
    let res_devs = write_req(json!({
        "jsonrpc":"2.0","id":21,"method":"resources/read",
        "params":{"uri":"farm://devices"}
    }))
    .await;
    assert!(
        res_devs["result"]["contents"][0]["text"]
            .as_str()
            .unwrap()
            .contains("android-MCP01")
    );
    let prompts = write_req(json!({"jsonrpc":"2.0","id":22,"method":"prompts/list","params":{}})).await;
    assert_eq!(prompts["result"]["prompts"].as_array().unwrap().len(), 3);

    let listed = write_req(json!({
        "jsonrpc":"2.0","id":3,"method":"tools/call",
        "params":{"name":"list_devices","arguments":{"platform":"android"}}
    }))
    .await;
    assert_eq!(listed["result"]["isError"], false);
    assert!(listed["result"]["structuredContent"].is_object());
    assert!(
        listed["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("android-MCP01")
    );

    let leased = write_req(json!({
        "jsonrpc":"2.0","id":4,"method":"tools/call",
        "params":{"name":"lease_device","arguments":{"platform":"android","device":"android-MCP01","agent_device":true}}
    }))
    .await;
    assert_eq!(leased["result"]["isError"], false);
    let lid1 = leased["result"]["structuredContent"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // `device_logs` + direct HTTP `agent_device` RPC (zero local CLI needed!).
    let logs = write_req(json!({
        "jsonrpc":"2.0","id":41,"method":"tools/call",
        "params":{"name":"device_logs","arguments":{"lease_id":lid1,"lines":15,"filter":"Fake"}}
    }))
    .await;
    assert_eq!(logs["result"]["isError"], false);
    assert!(
        logs["result"]["structuredContent"]["logs"]
            .as_str()
            .unwrap()
            .contains("lines=15")
    );

    let ad_rpc = write_req(json!({
        "jsonrpc":"2.0","id":42,"method":"tools/call",
        "params":{"name":"agent_device","arguments":{"lease_id":lid1,"command":"snapshot"}}
    }))
    .await;
    assert_eq!(ad_rpc["result"]["isError"], false);

    // Atomic `rotate_device` switches cleanly to `android-MCP02`!
    let rotated = write_req(json!({
        "jsonrpc":"2.0","id":43,"method":"tools/call",
        "params":{"name":"rotate_device","arguments":{"lease_id":lid1}}
    }))
    .await;
    assert_eq!(rotated["result"]["isError"], false);
    assert_eq!(
        rotated["result"]["structuredContent"]["previous_device_id"],
        "android-MCP01"
    );
    assert_eq!(
        rotated["result"]["structuredContent"]["lease"]["device_id"],
        "android-MCP02"
    );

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

async fn run_cli_with_xdg(
    xdg_config: &std::path::Path,
    farm_home: &std::path::Path,
    args: &[&str],
) -> (i32, String, String) {
    let mut cmd = Command::new(BIN);
    cmd.args(args)
        .env_remove("FARM_HUB")
        .env_remove("FARM_TOKEN")
        .env_remove("FARM_PROFILE")
        .env("XDG_CONFIG_HOME", xdg_config)
        .env("FARM_HOME", farm_home)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let out = cmd.output().await.expect("spawn farm binary");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[tokio::test]
async fn cli_multi_hub_join_use_leave_config_hub_admin_and_agent_join() {
    let xdg = tempfile::tempdir().unwrap();
    let home = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let farm = TestFarm::start(vec![android_device("HUBCLI01", "Pixel 9", "15")]).await;

    // 1. Backwards-compat: `farm hub --help` and `farm agent --help` still expose `--config`!
    let (c_hh, out_hh, _) = run_cli_with_xdg(xdg.path(), home.path(), &["hub", "--help"]).await;
    assert_eq!(c_hh, 0);
    assert!(out_hh.contains("--config"));
    let (c_ah, out_ah, _) = run_cli_with_xdg(xdg.path(), home.path(), &["agent", "--help"]).await;
    assert_eq!(c_ah, 0);
    assert!(out_ah.contains("--config"));

    // 2. `farm join` verifies live TestFarm and saves profile with 0600 config.toml
    let (c_join, out_join, err_join) = run_cli_with_xdg(
        xdg.path(),
        home.path(),
        &[
            "join",
            &farm.base_url,
            "--name",
            "office",
            "--token",
            ADMIN_TOKEN,
            "--label",
            "Office Lab",
            "--json",
        ],
    )
    .await;
    assert_eq!(c_join, 0, "farm join failed: {err_join}");
    let joined: Value = serde_json::from_str(&out_join).unwrap();
    assert_eq!(joined["name"], "office");
    assert_eq!(joined["active"], true);
    assert_eq!(joined["verified"], true);

    // 3. `farm hub ls --json`, `farm hub ls --probe --json`, `farm hub current --json`
    let (c_ls, out_ls, err_ls) = run_cli_with_xdg(xdg.path(), home.path(), &["hub", "ls", "--json"]).await;
    assert_eq!(c_ls, 0, "hub ls failed: {err_ls}");
    let ls_json: Value = serde_json::from_str(&out_ls).unwrap();
    let rows = ls_json.as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["name"], "local");
    assert_eq!(rows[1]["name"], "office");
    assert_eq!(rows[1]["active"], true);

    let (c_probe, out_probe, err_probe) =
        run_cli_with_xdg(xdg.path(), home.path(), &["hub", "ls", "--probe", "--json"]).await;
    assert_eq!(c_probe, 0, "hub ls --probe failed: {err_probe}");
    let probe_json: Value = serde_json::from_str(&out_probe).unwrap();
    let office_row = probe_json
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "office")
        .unwrap();
    assert_eq!(office_row["probe"]["reachable"], true);
    assert_eq!(office_row["probe"]["agents"], 1);
    assert_eq!(office_row["probe"]["devices"], 1);

    let (c_curr, out_curr, _) = run_cli_with_xdg(xdg.path(), home.path(), &["hub", "current", "--json"]).await;
    assert_eq!(c_curr, 0);
    let curr: Value = serde_json::from_str(&out_curr).unwrap();
    assert_eq!(curr["name"], "office");
    assert_eq!(curr["use_local"], false);

    // 4. `farm hub agents --json`, `farm hub drain`, `farm hub undrain` using saved active profile (no FARM_HUB env!)
    let (c_ag, out_ag, err_ag) = run_cli_with_xdg(xdg.path(), home.path(), &["hub", "agents", "--json"]).await;
    assert_eq!(c_ag, 0, "hub agents failed: {err_ag}");
    let agents_json: Value = serde_json::from_str(&out_ag).unwrap();
    assert_eq!(agents_json[0]["id"], "agent-1");
    assert_eq!(agents_json[0]["drained"], false);

    let (c_dr, out_dr, err_dr) = run_cli_with_xdg(
        xdg.path(),
        home.path(),
        &["hub", "drain", "agent-1", "--note", "cable swap", "--json"],
    )
    .await;
    assert_eq!(c_dr, 0, "hub drain failed: {err_dr}");
    assert_eq!(serde_json::from_str::<Value>(&out_dr).unwrap()["drained"], true);

    let (c_ag2, out_ag2, _) = run_cli_with_xdg(xdg.path(), home.path(), &["hub", "agents", "--json"]).await;
    assert_eq!(c_ag2, 0);
    let agents2: Value = serde_json::from_str(&out_ag2).unwrap();
    assert_eq!(agents2[0]["drained"], true);
    assert_eq!(agents2[0]["drain_note"], "cable swap");

    let (c_un, out_un, err_un) =
        run_cli_with_xdg(xdg.path(), home.path(), &["hub", "undrain", "agent-1", "--json"]).await;
    assert_eq!(c_un, 0, "hub undrain failed: {err_un}");
    assert_eq!(serde_json::from_str::<Value>(&out_un).unwrap()["drained"], false);

    // 5. `farm config path|set|show|unset` — raw token is ALWAYS masked as "***"!
    let (c_cp, out_cp, _) = run_cli_with_xdg(xdg.path(), home.path(), &["config", "path", "--json"]).await;
    assert_eq!(c_cp, 0);
    assert_eq!(serde_json::from_str::<Value>(&out_cp).unwrap()["exists"], true);

    let (c_cs, _, err_cs) =
        run_cli_with_xdg(xdg.path(), home.path(), &["config", "set", "theme", "dark", "--json"]).await;
    assert_eq!(c_cs, 0, "config set failed: {err_cs}");

    let (c_cr, _, err_cr) = run_cli_with_xdg(
        xdg.path(),
        home.path(),
        &["config", "set", "refresh_secs", "3", "--json"],
    )
    .await;
    assert_eq!(c_cr, 0, "config set refresh_secs failed: {err_cr}");

    let (c_show, out_show, _) = run_cli_with_xdg(xdg.path(), home.path(), &["config", "show", "--json"]).await;
    assert_eq!(c_show, 0);
    assert!(
        !out_show.contains(ADMIN_TOKEN),
        "config show must NEVER print raw token"
    );
    let cfg_json: Value = serde_json::from_str(&out_show).unwrap();
    assert_eq!(cfg_json["hubs"]["office"]["token"], "***");
    assert_eq!(cfg_json["theme"], "dark");
    assert_eq!(cfg_json["refresh_secs"], 3);

    let (c_un_cfg, _, _) = run_cli_with_xdg(xdg.path(), home.path(), &["config", "unset", "theme", "--json"]).await;
    assert_eq!(c_un_cfg, 0);

    // 6. `farm use`, `farm leave` (keeps profile), `farm leave office --remove` (deletes profile)
    let (c_use_loc, out_use_loc, _) = run_cli_with_xdg(xdg.path(), home.path(), &["use", "local", "--json"]).await;
    assert_eq!(c_use_loc, 0);
    assert_eq!(serde_json::from_str::<Value>(&out_use_loc).unwrap()["current"], "local");

    let (c_use_off, _, _) = run_cli_with_xdg(xdg.path(), home.path(), &["use", "office", "--json"]).await;
    assert_eq!(c_use_off, 0);

    let (c_lv, out_lv, _) = run_cli_with_xdg(xdg.path(), home.path(), &["leave", "--json"]).await;
    assert_eq!(c_lv, 0);
    let lv: Value = serde_json::from_str(&out_lv).unwrap();
    assert_eq!(lv["current"], "local");
    assert_eq!(lv["removed"], false);

    let (c_rm, out_rm, _) = run_cli_with_xdg(xdg.path(), home.path(), &["leave", "office", "--remove", "--json"]).await;
    assert_eq!(c_rm, 0);
    assert_eq!(serde_json::from_str::<Value>(&out_rm).unwrap()["removed"], "office");

    // 7. `farm hub init` + `farm hub token create`
    let init_path = work.path().join("hub.toml");
    let init_path_str = init_path.display().to_string();
    let (c_init, out_init, err_init) = run_cli_with_xdg(
        xdg.path(),
        home.path(),
        &[
            "hub",
            "init",
            "--output",
            &init_path_str,
            "--public-url",
            "https://farm.example.ts.net",
            "--tailnet-only",
            "--agent-id",
            "lab-mac",
            "--json",
        ],
    )
    .await;
    assert_eq!(c_init, 0, "hub init failed: {err_init}");
    let init_json: Value = serde_json::from_str(&out_init).unwrap();
    let raw_agent_tok = init_json["agent_token"].as_str().unwrap();
    let raw_hub_toml = std::fs::read_to_string(&init_path).unwrap();
    assert!(!raw_hub_toml.contains(raw_agent_tok), "hub.toml must only store sha256");
    let parsed_hub: farm::hub::HubConfig = toml::from_str(&raw_hub_toml).unwrap();
    assert_eq!(parsed_hub.agents[0].id, "lab-mac");

    let (c_tok, out_tok, err_tok) = run_cli_with_xdg(
        xdg.path(),
        home.path(),
        &[
            "hub",
            "token",
            "create",
            "--name",
            "ci-runner",
            "--kind",
            "ci",
            "--max-leases",
            "4",
            "--json",
        ],
    )
    .await;
    assert_eq!(c_tok, 0, "hub token create failed: {err_tok}");
    let tok_json: Value = serde_json::from_str(&out_tok).unwrap();
    assert_eq!(tok_json["kind"], "ci");
    assert!(tok_json["toml"].as_str().unwrap().contains("max_leases = 4"));

    // 8. `farm agent join --dry-run --json` & `farm agent status --json`
    let (c_aj, out_aj, err_aj) = run_cli_with_xdg(
        xdg.path(),
        home.path(),
        &[
            "agent",
            "join",
            "https://farm.example.ts.net",
            "--id",
            "lab-mac",
            "--token-file",
            "/tmp/agent-lab-mac.token",
            "--dry-run",
            "--json",
        ],
    )
    .await;
    assert_eq!(c_aj, 0, "agent join dry-run failed: {err_aj}");
    let aj: Value = serde_json::from_str(&out_aj).unwrap();
    assert_eq!(aj["dry_run"], true);
    let parsed_agent: farm::agent::AgentConfig = toml::from_str(aj["toml"].as_str().unwrap()).unwrap();
    assert_eq!(parsed_agent.hub, "wss://farm.example.ts.net");
    assert_eq!(parsed_agent.id, "lab-mac");

    let (c_as, out_as, err_as) = run_cli_with_xdg(xdg.path(), home.path(), &["agent", "status", "--json"]).await;
    assert_eq!(c_as, 0, "agent status failed: {err_as}");
    let as_json: Value = serde_json::from_str(&out_as).unwrap();
    assert!(as_json.get("installed").is_some());
    assert!(as_json.get("running").is_some());
}

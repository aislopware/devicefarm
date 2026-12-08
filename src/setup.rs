//! Agent operating instructions (`farm instructions`) and skill/MCP installer (`farm setup`).

use std::path::{Path, PathBuf};

use anyhow::Context as _;
use serde::Serialize;
use serde_json::{Value, json};

/// Supported coding-agent targets for `farm setup`.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SetupTarget {
    Onicode,
    ClaudeCode,
    Codex,
    Antigravity,
}

impl SetupTarget {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Onicode => "onicode",
            Self::ClaudeCode => "claude-code",
            Self::Codex => "codex",
            Self::Antigravity => "antigravity",
        }
    }

    pub fn all() -> &'static [Self] {
        &[Self::Onicode, Self::ClaudeCode, Self::Codex, Self::Antigravity]
    }
}

/// Concise operating instructions for AI coding agents driving mobile devices via `farm`.
pub fn instructions_markdown() -> &'static str {
    r#"# Using `farm` for Android & iOS Devices

`farm` manages shared physical phones, iOS Simulators, Android Emulators, and vphones with exclusive leases, sticky device affinity, automatic cleanup, and guarded passthrough wrappers.

## Golden Rules
1. **Never run raw global `xcrun simctl` or `adb` commands directly** on a shared host (they collide across parallel agents). Always use `farm run`, `farm ad -- ...`, `farm adb -- ...`, `farm simctl -- ...`, or the `farm mcp` tools.
2. **Prefer `farm run`** for test suites and one-shot commands: it allocates a device, auto-connects bridged Android ADB, exports all env vars, auto-renews the lease while the command runs, and guarantees release + ADB disconnect on exit or `SIGINT`/`SIGTERM`.
3. **Prefer `farm mcp`** when operating interactively from an MCP-capable agent (Onicode, Claude Code, Codex, Antigravity): exposes 18 annotated tools with `structuredContent`, live `farm://*` resources, prompts, non-blocking concurrent requests, progress notifications, auto-renew, and automatic lease cleanup on EOF.
4. **Use `--json`** for machine-readable output and semantic exit codes on every command.
5. **For remote iOS devices (physical iPhones, vphones, or remote simulators)**, use `farm ad -- ...` or the MCP `agent_device` / `install_app` / `open_url` / `device_logs` tools (`simctl` only works on local macOS simulators).

## Common Workflows
- Multi-hub & profile switching (`--local`, `--profile <name>`, `FARM_PROFILE`, `--hub <url>`, `FARM_HUB`):
  - `farm join https://farm.example.ts.net --name office`
  - `farm hubs --probe` (or `farm hub ls --probe`)
  - `farm use office` / `farm leave` (switch back to local) / `farm leave office --remove`
  - `farm config show` / `farm config set theme dark`
- Fleet discovery & inspection:
  - `farm ls --free --json`
  - `farm inspect <device-id> --json`
  - `farm catalog --json`
  - `farm status --json`
  - `farm queue --json`
  - `farm whoami --json`
- Run a command with an auto-renewed, auto-released lease:
  - `farm run --platform ios --mode slim --wait 120 -- xcodebuild test ...`
  - `farm run --platform android --agent-device --wait 120 -- npm run e2e`
- Acquire and hold a lease manually:
  - `farm lease --platform ios --os ">=18" --agent-device --json`
  - `farm lease --platform android --hold --connect` (auto-renews, releases & disconnects on exit)
  - `farm lease --platform android --exclude <bad-device-id>` (rotate away from a broken device)
  - `farm env [lease-id]` (exports `FARM_HUB`, `FARM_LEASE`, `FARM_DEVICE`, and device vars)
- Guarded device actions (lease id defaults to `$FARM_LEASE` or your single active lease):
  - `farm ad -- snapshot` (guarded `agent-device` CLI with per-lease `--session`/`--state-dir`)
  - `farm adb -- shell getprop ro.build.version.release` (auto-connects remote TCP ADB bridges)
  - `farm simctl -- io screenshot screen.png` (local macOS simulators only)
  - `farm install /path/to/app.apk` (cross-platform `.apk`/`.app`/`.ipa` install)
  - `farm open https://example.com` (cross-platform URL / deep-link open)
  - `farm logs -n 200 --filter ERROR` (fetches recent device logs via `GET /v1/leases/{id}/logs`)
  - `farm screenshot [lease-or-device-id] -o screen.png --json`
  - `farm release <id>` / `farm release all` / `farm release --run <run-id>`
- Delegate a single lease safely to a sub-agent:
  - `farm handover <lease-id> --json` (mints a single-lease scoped Bearer token)
- Local daemon, baselines, host agents & diagnostics:
  - `farm daemon status|start|stop|logs`
  - `farm baseline save|list|rm`
  - `farm hub init|serve|token|agents|drain|undrain`
  - `farm agent join|leave|status|install|uninstall`
  - `farm doctor` (checks local tools + active remote hub & connected agent health; supports `--fix --purge-orphans`)

## MCP Server (`farm mcp`, protocol `2025-11-25`)
- **Read-only tools:** `list_devices`, `inspect_device`, `lease_status`, `hub_status`, `queue_status`, `whoami`, `screenshot_device`, `device_logs`
- **Lease & control tools:** `lease_device`, `renew_lease`, `handover_lease`, `rotate_device`, `release_device`, `release_run`, `run_on_device`, `agent_device` (direct HTTP JSON-RPC; zero local `agent-device` CLI required), `install_app`, `open_url`
- **Live resources:** `farm://instructions`, `farm://devices`, `farm://leases`, `farm://status`, `farm://catalog`, `farm://queue`
- **Prompts:** `mobile-e2e-workflow`, `visual-qa-loop`, `debug-mobile-crash`

## Exported Environment Variables (`farm run` / `farm env`)
- `FARM_HUB` — active hub base URL
- `FARM_LEASE` — active lease id
- `FARM_DEVICE` — leased device id
- `ANDROID_SERIAL` — Android target (`host:port` bridge or local serial)
- `ANDROID_ADB_SERVER_PORT` — isolated ADB port (local non-bridge emulator pool only)
- `IOS_SIMULATOR_UDID` / `SIMCTL_DEVICE_SET` — leased simulator UDID & local isolated set
- `AGENT_DEVICE_DAEMON_BASE_URL` / `AGENT_DEVICE_DAEMON_AUTH_TOKEN` — pinned `agent-device` proxy

## Semantic Exit Codes
- `0`: success
- `1`: general/internal failure
- `2`: invalid arguments or missing configuration
- `10`: device or lease not found (`404`)
- `11`: no free matching device or lease limit reached (`503`/`429`)
- `12`: authentication required or invalid token (`401`)
- `13`: forbidden / insufficient permissions (`403`)
- `14`: lease ended, lost, or conflicted (`409`/`410`)
- `16`: hub unreachable / network transport error
"#
}

/// Structured machine-readable instructions for `farm instructions --json`.
pub fn instructions_json() -> Value {
    json!({
        "version": env!("CARGO_PKG_VERSION"),
        "summary": "Use `farm run`, `farm mcp`, `farm ad`, `farm adb`, `farm simctl`, `farm logs`, `farm install`, and `farm open` instead of raw global simctl/adb.",
        "markdown": instructions_markdown(),
        "recommended_commands": {
            "join": "farm join <hub-url> --name <profile>",
            "use": "farm use <profile|local>",
            "leave": "farm leave [profile] [--remove]",
            "hubs": "farm hubs --probe --json",
            "list": "farm ls --free --json",
            "inspect": "farm inspect <device> --json",
            "catalog": "farm catalog --json",
            "status": "farm status --json",
            "queue": "farm queue --json",
            "whoami": "farm whoami --json",
            "run": "farm run --platform <ios|android> --wait 120 -- <cmd...>",
            "lease": "farm lease --platform <ios|android> --agent-device --json",
            "lease_hold": "farm lease --platform <ios|android> --hold --connect",
            "env": "farm env [lease-id]",
            "ad": "farm ad [--lease <id>] -- <args...>",
            "adb": "farm adb [--lease <id>] -- <args...>",
            "simctl": "farm simctl [--lease <id>] -- <args...>",
            "logs": "farm logs [--lease <id>] -n 200 [--filter <text>]",
            "install": "farm install [--lease <id>] <path>",
            "open": "farm open [--lease <id>] <url>",
            "screenshot": "farm screenshot [lease-or-device-id] -o screen.png --json",
            "handover": "farm handover <id> --json",
            "release": "farm release <id>",
            "release_run": "farm release --run <run-id>",
            "baseline": "farm baseline list|save|rm",
            "daemon": "farm daemon status|start|stop|logs",
            "hub": "farm hub init|serve|token|agents|drain|undrain",
            "agent": "farm agent join|leave|status|install|uninstall",
            "config": "farm config show|path|set|unset",
            "doctor": "farm doctor --json",
            "setup": "farm setup --install-mcp",
            "mcp": "farm mcp"
        },
        "env_vars": [
            "FARM_HUB",
            "FARM_PROFILE",
            "FARM_TOKEN",
            "FARM_LEASE",
            "FARM_DEVICE",
            "FARM_AGENT_ID",
            "FARM_RUN_ID",
            "ANDROID_SERIAL",
            "ANDROID_ADB_SERVER_PORT",
            "IOS_SIMULATOR_UDID",
            "SIMCTL_DEVICE_SET",
            "AGENT_DEVICE_DAEMON_BASE_URL",
            "AGENT_DEVICE_DAEMON_AUTH_TOKEN"
        ],
        "exit_codes": {
            "0": "ok",
            "1": "error",
            "2": "invalid_request_or_config",
            "10": "not_found",
            "11": "none_free_or_limit_reached",
            "12": "unauthorized",
            "13": "forbidden",
            "14": "lease_ended_or_lost",
            "16": "transport_error"
        },
        "mcp_tools": [
            "list_devices",
            "inspect_device",
            "lease_status",
            "hub_status",
            "queue_status",
            "whoami",
            "screenshot_device",
            "device_logs",
            "lease_device",
            "renew_lease",
            "handover_lease",
            "rotate_device",
            "release_device",
            "release_run",
            "run_on_device",
            "agent_device",
            "install_app",
            "open_url"
        ],
        "mcp_resources": [
            "farm://instructions",
            "farm://devices",
            "farm://leases",
            "farm://status",
            "farm://catalog",
            "farm://queue"
        ],
        "mcp_prompts": [
            "mobile-e2e-workflow",
            "visual-qa-loop",
            "debug-mobile-crash"
        ]
    })
}

/// Complete `SKILL.md` document installed by `farm setup`.
pub fn skill_markdown() -> String {
    format!(
        "---\nname: farm\ndescription: Lease and control Android and iOS physical phones, simulators, emulators, and vphones safely via farm CLI or MCP.\n---\n\n{}",
        instructions_markdown()
    )
}

/// Resolve the skill file path for `target` under `home`.
pub fn skill_path_for(target: SetupTarget, home: &Path) -> PathBuf {
    match target {
        SetupTarget::Onicode => home.join(".onicode").join("skills").join("farm").join("SKILL.md"),
        SetupTarget::ClaudeCode => home.join(".claude").join("skills").join("farm").join("SKILL.md"),
        SetupTarget::Codex => home.join(".codex").join("skills").join("farm").join("SKILL.md"),
        SetupTarget::Antigravity => home.join(".agents").join("skills").join("farm").join("SKILL.md"),
    }
}

/// Resolve the MCP configuration file path for `target` under `home`.
pub fn mcp_config_path_for(target: SetupTarget, home: &Path) -> PathBuf {
    match target {
        SetupTarget::Onicode => home.join(".onicode").join("mcp.json"),
        SetupTarget::ClaudeCode => home.join(".claude.json"),
        SetupTarget::Codex => home.join(".codex").join("config.toml"),
        SetupTarget::Antigravity => home.join(".gemini").join("antigravity").join("mcp_config.json"),
    }
}

/// Recommended MCP server registration snippet for `target` as JSON data.
pub fn mcp_snippet_for(target: SetupTarget) -> Value {
    match target {
        SetupTarget::Onicode | SetupTarget::ClaudeCode | SetupTarget::Antigravity => json!({
            "mcpServers": {
                "farm": {
                    "command": "farm",
                    "args": ["mcp"]
                }
            }
        }),
        SetupTarget::Codex => json!({
            "mcp_servers": {
                "farm": {
                    "command": "farm",
                    "args": ["mcp"]
                }
            }
        }),
    }
}

/// Native formatted MCP config snippet for `target` (valid TOML for Codex, pretty JSON for others).
pub fn mcp_snippet_text_for(target: SetupTarget) -> String {
    match target {
        SetupTarget::Codex => "[mcp_servers.farm]\ncommand = \"farm\"\nargs = [\"mcp\"]\n".to_string(),
        SetupTarget::Onicode | SetupTarget::ClaudeCode | SetupTarget::Antigravity => {
            serde_json::to_string_pretty(&mcp_snippet_for(target)).unwrap_or_default()
        }
    }
}

/// Recommended CLI command to register the `farm` MCP server when the target provides one.
pub fn mcp_cli_command_for(target: SetupTarget) -> Option<&'static str> {
    match target {
        SetupTarget::ClaudeCode => Some("claude mcp add farm -- farm mcp"),
        SetupTarget::Codex => Some("codex mcp add farm -- farm mcp"),
        SetupTarget::Onicode | SetupTarget::Antigravity => None,
    }
}

fn upsert_json_mcp_config(path: &Path) -> anyhow::Result<()> {
    let mut root = match std::fs::read_to_string(path) {
        Ok(raw) if !raw.trim().is_empty() => {
            serde_json::from_str::<Value>(&raw).with_context(|| format!("parse {}", path.display()))?
        }
        Ok(_) => json!({}),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => json!({}),
        Err(e) => return Err(anyhow::Error::new(e).context(format!("read {}", path.display()))),
    };
    let obj = root
        .as_object_mut()
        .with_context(|| format!("{} must contain a JSON object", path.display()))?;
    let servers = obj.entry("mcpServers").or_insert_with(|| json!({}));
    let servers_obj = servers
        .as_object_mut()
        .with_context(|| format!("`mcpServers` in {} must be an object", path.display()))?;
    servers_obj.insert(
        "farm".to_string(),
        json!({
            "command": "farm",
            "args": ["mcp"]
        }),
    );
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let rendered = serde_json::to_string_pretty(&root).context("serialize MCP JSON config")?;
    std::fs::write(path, format!("{rendered}\n")).with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

fn upsert_codex_toml_mcp_config(path: &Path) -> anyhow::Result<()> {
    let mut root = match std::fs::read_to_string(path) {
        Ok(raw) if !raw.trim().is_empty() => {
            toml::from_str::<toml::Value>(&raw).with_context(|| format!("parse {}", path.display()))?
        }
        Ok(_) => toml::Value::Table(toml::map::Map::new()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => toml::Value::Table(toml::map::Map::new()),
        Err(e) => return Err(anyhow::Error::new(e).context(format!("read {}", path.display()))),
    };
    let table = root
        .as_table_mut()
        .with_context(|| format!("{} must contain a TOML table", path.display()))?;
    let servers = table
        .entry("mcp_servers")
        .or_insert_with(|| toml::Value::Table(toml::map::Map::new()));
    let servers_tbl = servers
        .as_table_mut()
        .with_context(|| format!("`mcp_servers` in {} must be a TOML table", path.display()))?;
    let mut farm_tbl = toml::map::Map::new();
    farm_tbl.insert("command".into(), toml::Value::String("farm".into()));
    farm_tbl.insert(
        "args".into(),
        toml::Value::Array(vec![toml::Value::String("mcp".into())]),
    );
    servers_tbl.insert("farm".into(), toml::Value::Table(farm_tbl));

    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let rendered = toml::to_string_pretty(&root).context("serialize Codex TOML config")?;
    std::fs::write(path, rendered).with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

/// Result of installing (or dry-running) the `farm` skill (and optional MCP entry) for a single target.
#[derive(Clone, Debug, Serialize)]
pub struct SetupResult {
    pub target: SetupTarget,
    pub skill_path: String,
    pub written: bool,
    pub dry_run: bool,
    pub mcp_snippet: Value,
    pub mcp_snippet_text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp_cli_command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp_config_path: Option<String>,
    pub mcp_installed: bool,
}

/// Install `SKILL.md` for `targets` under `$HOME` (or preview when `dry_run` is true).
pub fn run_setup(targets: &[SetupTarget], dry_run: bool) -> anyhow::Result<Vec<SetupResult>> {
    run_setup_with_mcp(targets, dry_run, false)
}

/// Install `SKILL.md` (and optionally register MCP config) for `targets` under `$HOME`.
pub fn run_setup_with_mcp(
    targets: &[SetupTarget],
    dry_run: bool,
    install_mcp: bool,
) -> anyhow::Result<Vec<SetupResult>> {
    let home = std::env::var("HOME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .map(PathBuf::from)
        .context("HOME environment variable is not set")?;
    run_setup_in_with_mcp(&home, targets, dry_run, install_mcp)
}

/// Install `SKILL.md` under an explicit `home` directory (deterministic for tests).
pub fn run_setup_in(home: &Path, targets: &[SetupTarget], dry_run: bool) -> anyhow::Result<Vec<SetupResult>> {
    run_setup_in_with_mcp(home, targets, dry_run, false)
}

/// Install `SKILL.md` (and optionally register MCP config) under an explicit `home` directory.
pub fn run_setup_in_with_mcp(
    home: &Path,
    targets: &[SetupTarget],
    dry_run: bool,
    install_mcp: bool,
) -> anyhow::Result<Vec<SetupResult>> {
    let selected = if targets.is_empty() {
        SetupTarget::all()
    } else {
        targets
    };
    let content = skill_markdown();
    let mut results = Vec::with_capacity(selected.len());
    for &target in selected {
        let path = skill_path_for(target, home);
        let written = if dry_run {
            false
        } else {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
            }
            std::fs::write(&path, &content).with_context(|| format!("write {}", path.display()))?;
            true
        };
        let mcp_path = mcp_config_path_for(target, home);
        let mcp_installed = if install_mcp && !dry_run {
            match target {
                SetupTarget::Codex => upsert_codex_toml_mcp_config(&mcp_path)?,
                SetupTarget::Onicode | SetupTarget::ClaudeCode | SetupTarget::Antigravity => {
                    upsert_json_mcp_config(&mcp_path)?;
                }
            }
            true
        } else {
            false
        };
        results.push(SetupResult {
            target,
            skill_path: path.display().to_string(),
            written,
            dry_run,
            mcp_snippet: mcp_snippet_for(target),
            mcp_snippet_text: mcp_snippet_text_for(target),
            mcp_cli_command: mcp_cli_command_for(target).map(str::to_string),
            mcp_config_path: install_mcp.then(|| mcp_path.display().to_string()),
            mcp_installed,
        });
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_targets_snippets_and_install_mcp_roundtrip() {
        assert_eq!(SetupTarget::all().len(), 4);
        assert_eq!(instructions_json()["mcp_tools"].as_array().unwrap().len(), 18);
        assert_eq!(instructions_json()["mcp_resources"].as_array().unwrap().len(), 6);
        assert_eq!(instructions_json()["mcp_prompts"].as_array().unwrap().len(), 3);

        let codex_toml = mcp_snippet_text_for(SetupTarget::Codex);
        let parsed: toml::Value = toml::from_str(&codex_toml).unwrap();
        assert_eq!(parsed["mcp_servers"]["farm"]["command"].as_str(), Some("farm"));
        assert_eq!(
            mcp_cli_command_for(SetupTarget::ClaudeCode),
            Some("claude mcp add farm -- farm mcp")
        );
        assert_eq!(
            mcp_cli_command_for(SetupTarget::Codex),
            Some("codex mcp add farm -- farm mcp")
        );

        let home = tempfile::tempdir().unwrap();
        // Pre-populate existing Codex config & Claude config to ensure merge preserves unrelated keys.
        std::fs::create_dir_all(home.path().join(".codex")).unwrap();
        std::fs::write(home.path().join(".codex/config.toml"), "model = \"gpt-5\"\n").unwrap();
        std::fs::write(home.path().join(".claude.json"), r#"{"theme":"dark"}"#).unwrap();

        let res = run_setup_in_with_mcp(home.path(), &[], false, true).unwrap();
        assert_eq!(res.len(), 4);
        assert!(res.iter().all(|r| r.written && r.mcp_installed));
        assert!(home.path().join(".agents/skills/farm/SKILL.md").is_file());

        let codex_cfg: toml::Value =
            toml::from_str(&std::fs::read_to_string(home.path().join(".codex/config.toml")).unwrap()).unwrap();
        assert_eq!(codex_cfg["model"].as_str(), Some("gpt-5"));
        assert_eq!(codex_cfg["mcp_servers"]["farm"]["command"].as_str(), Some("farm"));

        let claude_cfg: Value =
            serde_json::from_str(&std::fs::read_to_string(home.path().join(".claude.json")).unwrap()).unwrap();
        assert_eq!(claude_cfg["theme"], "dark");
        assert_eq!(claude_cfg["mcpServers"]["farm"]["command"], "farm");
    }
}

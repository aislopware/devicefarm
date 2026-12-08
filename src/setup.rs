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
}

impl SetupTarget {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Onicode => "onicode",
            Self::ClaudeCode => "claude-code",
            Self::Codex => "codex",
        }
    }

    pub fn all() -> &'static [Self] {
        &[Self::Onicode, Self::ClaudeCode, Self::Codex]
    }
}

/// Concise operating instructions for AI coding agents driving mobile devices via `farm`.
pub fn instructions_markdown() -> &'static str {
    r#"# Using `farm` for Android & iOS Devices

`farm` manages shared physical phones, iOS Simulators, Android Emulators, and vphones with exclusive leases, sticky device affinity, automatic cleanup, and guarded passthrough wrappers.

## Golden Rules
1. **Never run raw global `xcrun simctl` or `adb` commands directly** on a shared host (they collide across parallel agents). Always use `farm run`, `farm simctl -- ...`, `farm adb -- ...`, or the `farm mcp` tools.
2. **Prefer `farm run`** for test suites and one-shot commands: it allocates a device, exports all env vars, auto-renews the lease while the command runs, and guarantees release on exit or `SIGINT`/`SIGTERM`.
3. **Prefer `farm mcp`** when operating interactively from an MCP-capable agent (Onicode, Claude Code, Codex): leases auto-renew and are released automatically when the session closes.
4. **Use `--json`** for machine-readable output on every command.

## Common Workflows
- Inspect fleet & availability:
  - `farm ls --free --json`
  - `farm catalog --json`
  - `farm status --json`
- Run a command with an auto-renewed, auto-released lease:
  - `farm run --platform ios --mode slim --wait 120 -- xcodebuild test ...`
  - `farm run --platform android --agent-device --wait 120 -- npm run e2e`
- Acquire and hold a lease manually:
  - `farm lease --platform ios --os ">=18" --agent-device --json`
  - `farm simctl --lease <id> -- install /path/to/App.app`
  - `farm adb --lease <id> -- install -r app.apk`
  - `farm screenshot <id> -o screen.png`
  - `farm release <id>` (or `farm release --run <run-id>` for CI batches)
- Delegate a single lease safely to a sub-agent:
  - `farm handover <lease-id> --json` (mints a single-lease scoped Bearer token)
- Diagnostics & cleanup:
  - `farm doctor` (or `farm doctor --fix --purge-orphans`)

## Exported Environment Variables (`farm run` / `farm env`)
- `FARM_LEASE` — active lease id
- `FARM_DEVICE` — leased device id
- `ANDROID_SERIAL` — Android target (`host:port` or emulator serial)
- `ANDROID_ADB_SERVER_PORT` — isolated ADB port when using local emulator pool
- `IOS_SIMULATOR_UDID` / `SIMCTL_DEVICE_SET` — leased simulator UDID & isolated set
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
        "summary": "Use `farm run`, `farm mcp`, `farm simctl`, and `farm adb` instead of raw global simctl/adb.",
        "markdown": instructions_markdown(),
        "recommended_commands": {
            "list": "farm ls --free --json",
            "catalog": "farm catalog --json",
            "run": "farm run --platform <ios|android> --wait 120 -- <cmd...>",
            "lease": "farm lease --platform <ios|android> --agent-device --json",
            "simctl": "farm simctl --lease <id> -- <args...>",
            "adb": "farm adb --lease <id> -- <args...>",
            "handover": "farm handover <id> --json",
            "release": "farm release <id>",
            "doctor": "farm doctor --json",
            "mcp": "farm mcp"
        },
        "env_vars": [
            "FARM_HUB",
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
            "lease_device",
            "lease_status",
            "run_on_device",
            "rotate_device",
            "release_device",
            "screenshot_device"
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
    }
}

/// Recommended MCP server registration snippet for `target`.
pub fn mcp_snippet_for(target: SetupTarget) -> Value {
    match target {
        SetupTarget::Onicode | SetupTarget::ClaudeCode => json!({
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

/// Result of installing (or dry-running) the `farm` skill for a single target.
#[derive(Clone, Debug, Serialize)]
pub struct SetupResult {
    pub target: SetupTarget,
    pub skill_path: String,
    pub written: bool,
    pub dry_run: bool,
    pub mcp_snippet: Value,
}

/// Install `SKILL.md` for `targets` under `$HOME` (or preview when `dry_run` is true).
pub fn run_setup(targets: &[SetupTarget], dry_run: bool) -> anyhow::Result<Vec<SetupResult>> {
    let home = std::env::var("HOME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .map(PathBuf::from)
        .context("HOME environment variable is not set")?;
    run_setup_in(&home, targets, dry_run)
}

/// Install `SKILL.md` under an explicit `home` directory (deterministic for tests).
pub fn run_setup_in(home: &Path, targets: &[SetupTarget], dry_run: bool) -> anyhow::Result<Vec<SetupResult>> {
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
        results.push(SetupResult {
            target,
            skill_path: path.display().to_string(),
            written,
            dry_run,
            mcp_snippet: mcp_snippet_for(target),
        });
    }
    Ok(results)
}

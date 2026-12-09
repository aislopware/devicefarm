//! Minimal MCP server instructions and MCP config installer (`farm setup`).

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

/// Concise instructions returned by `farm mcp` during `initialize`.
pub fn mcp_instructions() -> &'static str {
    "Use `farm` MCP tools to lease and control shared physical Android/iOS phones, simulators, emulators, and vphones; never run raw global `adb` or `xcrun simctl` on shared hosts. Leases acquired through MCP auto-renew and release when the session closes; use the `farm` CLI (`farm --help`) for anything else."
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

/// Result of installing (or dry-running) the `farm` MCP server entry for a single target.
#[derive(Clone, Debug, Serialize)]
pub struct SetupResult {
    pub target: SetupTarget,
    pub mcp_config_path: String,
    pub written: bool,
    pub dry_run: bool,
    pub mcp_snippet: Value,
    pub mcp_snippet_text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp_cli_command: Option<String>,
}

/// Register the `farm` MCP server for `targets` under `$HOME` (or preview when `dry_run` is true).
pub fn run_setup(targets: &[SetupTarget], dry_run: bool) -> anyhow::Result<Vec<SetupResult>> {
    let home = std::env::var("HOME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .map(PathBuf::from)
        .context("HOME environment variable is not set")?;
    run_setup_in(&home, targets, dry_run)
}

/// Register the `farm` MCP server under an explicit `home` directory (deterministic for tests).
pub fn run_setup_in(home: &Path, targets: &[SetupTarget], dry_run: bool) -> anyhow::Result<Vec<SetupResult>> {
    let selected = if targets.is_empty() {
        SetupTarget::all()
    } else {
        targets
    };
    let mut results = Vec::with_capacity(selected.len());
    for &target in selected {
        let mcp_path = mcp_config_path_for(target, home);
        let written = if dry_run {
            false
        } else {
            match target {
                SetupTarget::Codex => upsert_codex_toml_mcp_config(&mcp_path)?,
                SetupTarget::Onicode | SetupTarget::ClaudeCode | SetupTarget::Antigravity => {
                    upsert_json_mcp_config(&mcp_path)?;
                }
            }
            true
        };
        results.push(SetupResult {
            target,
            mcp_config_path: mcp_path.display().to_string(),
            written,
            dry_run,
            mcp_snippet: mcp_snippet_for(target),
            mcp_snippet_text: mcp_snippet_text_for(target),
            mcp_cli_command: mcp_cli_command_for(target).map(str::to_string),
        });
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_targets_snippets_and_mcp_roundtrip() {
        assert_eq!(SetupTarget::all().len(), 4);
        assert!(mcp_instructions().len() < 400);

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

        let res = run_setup_in(home.path(), &[], false).unwrap();
        assert_eq!(res.len(), 4);
        assert!(res.iter().all(|r| r.written));
        // Must not write any SKILL.md files.
        assert!(!home.path().join(".claude/skills/farm/SKILL.md").exists());
        assert!(!home.path().join(".onicode/skills/farm/SKILL.md").exists());
        assert!(!home.path().join(".codex/skills/farm/SKILL.md").exists());
        assert!(!home.path().join(".agents/skills/farm/SKILL.md").exists());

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

# devicefarm (`farm`)

[![CI](https://github.com/aislopware/devicefarm/actions/workflows/ci.yml/badge.svg)](https://github.com/aislopware/devicefarm/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/aislopware/devicefarm)](https://github.com/aislopware/devicefarm/releases)
[![Built with Ratatui](https://ratatui.rs/built-with-ratatui/badge.svg)](https://ratatui.rs/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

One native Rust binary (`farm`) for leasing, isolating, and driving Android and iOS devices — locally for parallel AI coding agents or across a multi-machine lab.

- **All five device classes:** iOS Simulators (`simctl`, isolated sets + slim boot + APFS fast-copy seeds), Android Emulators (private ADB server + quickboot snapshots), physical USB Android phones, physical USB iOS devices (`devicectl`), and `vphone` virtual iPhones.
- **Zero-config local mode to multi-machine fleet:** Run `farm` on one laptop with an auto-started local daemon, or deploy `farm hub` + outbound-only `farm agent` nodes across macOS and Linux hosts with Tailscale WhoIs or bearer tokens.
- **Sticky & ephemeral lifecycles:** Sticky affinity returns the device you used last time (preserving app state while avoiding teammates' home devices), or pass `--ephemeral` / `--baseline` for clean-slate parallel CI and coding-agent runs.
- **Native Ratatui TUI (`farm` / `farm tui`):** Live SSE-powered terminal dashboard for devices, leases, queue wait reasons, usage analytics, and audit logs — with interactive lease, renew, release, enable/disable, and screenshot actions.
- **Built for AI agents & CI:** `farm run -- <cmd>` (atomic lease + env injection + auto-renew + signal-safe release), `farm mcp` (stdio MCP server), guarded `farm simctl` / `farm adb` wrappers, structured `--json` output with semantic exit codes, and first-class [Onicode](docs/onicode-integration.md) integration.
- **Full ADB & `agent-device` access:** Built-in `adbd` wire bridge (`adb connect`, Android Studio, Gradle, Maestro, scrcpy, `adb reverse`) plus a device-pinned `agent-device` HTTP proxy, scoped handover tokens, and optional live AVCC/MJPEG screen streaming + input.
- **Auditable & observable:** Append-only SQLite audit log with optional at-least-once outbox shipping to VictoriaLogs.

## Install

### Homebrew (macOS / Linux)

```sh
brew install aislopware/tap/farm
```

### Install script (Apple Silicon macOS, Linux x86_64 / arm64)

```sh
curl -fsSL https://github.com/aislopware/devicefarm/releases/latest/download/install.sh | sh
```

Set `FARM_INSTALL_DIR` to override the install path (defaults to `/usr/local/bin` if writable, else `~/.local/bin`), or `FARM_VERSION=vX.Y.Z` to pin a release. Self-hosted hubs can also serve `https://<hub>/install.sh` and `/dl/<file>` directly.

### From source

```sh
cargo install --git https://github.com/aislopware/devicefarm --locked
```

## Quick start

```sh
# Launch the interactive Ratatui TUI (auto-starts the local daemon if no remote hub is configured)
farm

# List local or remote devices and virtual catalog templates
farm ls
farm ls --json

# Run a command with an auto-renewed, auto-released lease
farm run -p ios --mode slim -- xcodebuild test ...
farm run -p android --connect -- ./gradlew connectedCheck

# Manual lease workflow (humans & scripts)
farm lease -p android --connect
eval "$(farm lease -p ios --agent-device --env)"
farm renew <lease-id> --minutes 60
farm screenshot <device-id> -o screen.png
farm release all

# Guarded tool passthrough (auto-targets your active lease)
farm simctl -- io screenshot screen.png
farm adb -- shell getprop ro.build.version.release

# Diagnostics, MCP server, and AI coding-agent skill setup
farm doctor
farm setup
farm mcp
```

### Connecting to a remote hub

`farm` resolves the target hub in order:

1. `--hub <url>` CLI flag
2. `FARM_HUB` environment variable
3. `~/.config/farm/config.toml` (`$XDG_CONFIG_HOME/farm/config.toml`)
4. Auto-started local daemon (`~/.farm`, overridable via `FARM_HOME`)

```toml
# ~/.config/farm/config.toml
hub = "https://farm.example.ts.net"
```

Authentication uses Tailscale LocalAPI WhoIs (zero-secret for tailnet users and tagged CI nodes) or `FARM_TOKEN` / `--token` bearer credentials.

## Architecture

```
farm               Ratatui TUI (TTY default) + CLI + stdio MCP server (`farm mcp`)
farm daemon        Zero-config single-machine embedded hub + local agent
farm hub           Multi-machine HTTP/SSE/WS control plane, SQLite state, per-device ADB ports
farm agent         Device host process (outbound-only WS to hub; no inbound ports on device hosts)
```

- **Security model:** Zero host shell access by default. Remote callers only reach their leased device through lease-gated ADB TCP bridges (`src/adb.rs`), RPC-pinned `agent-device` proxies (`src/hub/adpolicy.rs`), and optional single-lease handover tokens (`POST /v1/leases/{id}/handover`).
- **Hub configuration:** Run `farm hub --config /etc/farm/hub.toml` (supports `tailnet_only`, `proxy_listen` with PROXY protocol v2 behind `tailscale serve`, SHA-256 hashed tokens, `${CREDENTIALS_DIRECTORY}` systemd secrets, optional `[victorialogs]` audit shipping, and optional `[releases]` download proxy).
- **Onicode integration:** See [docs/onicode-integration.md](docs/onicode-integration.md) for the full `FarmDeviceHost` specification (SSE events, unified `/v1/agent-device`, PNG screenshots, and `serve-sim`-compatible live AVCC/MJPEG + WebSocket input).

## Develop

Rust toolchain is pinned in `rust-toolchain.toml`. Tasks live in `justfile`:

| Command | Purpose |
|---|---|
| `just check` | Full PR gate: `cargo fmt`, `tombi` format/lint, `typos`, `clippy -D warnings`, `cargo shear`, `cargo deny`, and `cargo nextest` |
| `just test-fast` | Inner-loop suite (1–3s): unit, property, DST, cancellation safety, TUI `TestBackend`/`insta`/`vt100`, driver fakes, oneshot API |
| `just test` | Full `cargo nextest` suite including TCP/WS hub+agent flow, `adb` bridge, CLI contracts, and MCP stdio tests |
| `just tui` | Launch the Ratatui TUI against a configured hub or local dev hub |
| `just mutants-diff` | Differential `cargo-mutants` on lines changed since `main` |
| `just mutants` | Full mutation testing across hub, API, TUI state/views, and mocked drivers |
| `just cov` | LLVM line/branch coverage (`target/llvm-cov/html` + `lcov.info`) |
| `just fuzz <target> <secs>` | Coverage-guided `cargo +nightly fuzz` (libFuzzer + `arbitrary`) |
| `just snapshots` | Review changed protocol, API, CLI, and TUI `insta` snapshots |
| `just dev-hub` | Run a local hub on `127.0.0.1:8780` with a throwaway SQLite DB |

Git hooks: `prek install` runs formatting, TOML linting, `typos`, and `clippy` on commit, and `just check` on push.

### Testing tiers

- **Tier 0 (`just test-fast`, ~1–3s):** Pure unit/property tests, `proptest-state-machine` deterministic simulation tests with virtual time (`tokio::time::pause`), drop-at-every-poll async cancellation tests, TUI `TestBackend` + `vt100` ANSI/resize stress, `CommandRunner`-mocked driver suites, and `tower::ServiceExt::oneshot` API tests.
- **Tier 1 (`just check` / `.github/workflows/ci.yml`, ~10–15s warm):** All static gates + `fast` & `e2e` suites + CLI binary contract tests + committed fuzz seed replay + cross-target clippy (`aarch64-apple-darwin`, `aarch64-unknown-linux-gnu`).
- **Tier 2 (`.github/workflows/nightly.yml`):** Full `cargo-mutants`, timeboxed libFuzzer runs with corpus caching, `cargo-llvm-cov`, high-case `PROPTEST_CASES=2000` stress, and `cargo +nightly miri` on pure modules.

## Releases

GitHub Actions (`.github/workflows/release.yml`) uses Conventional Commits (`cliff.toml`) to compute semver bumps, build prebuilt archives for Apple Silicon macOS and Linux x86_64/arm64 (glibc 2.35 floor), verify `SHA256SUMS`, publish a GitHub Release, and update `aislopware/homebrew-tap`.

## License

[MIT](LICENSE) — Copyright (c) 2026 aislopware.

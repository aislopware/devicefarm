# Device farm tasks. `just` lists them; `just check` is the gate before a push.

set shell := ["bash", "-euo", "pipefail", "-c"]

linux_x86 := "x86_64-unknown-linux-gnu"
linux_arm := "aarch64-unknown-linux-gnu"

default:
    @just --list --unsorted

# Format Rust and TOML.
fmt:
    cargo fmt
    tombi format --offline

# Every static check: format, TOML, typos, clippy (warnings are errors), unused deps, supply chain.
lint:
    cargo fmt --check
    tombi format --check --offline
    tombi lint --offline
    typos
    cargo clippy --all-targets --locked -- -D warnings
    cargo shear
    cargo deny check --hide-inclusion-graph

# Fast inner-loop tests (unit, property, DST, TUI TestBackend/vt100, driver fakes, oneshot API).
test-fast *args:
    cargo nextest run --locked --test fast {{args}}

# Full test suite: unit, property, DST, TUI, integration, CLI contracts, and snapshots.
test *args:
    cargo nextest run --locked {{args}}

# Lint + tests: run before pushing.
check: lint test

# Launch the interactive Ratatui TUI (connects to --hub, FARM_HUB, config, or local daemon).
tui *args:
    cargo run -- tui {{args}}

# Line/branch coverage report in target/llvm-cov/html (and lcov.info for editors).
cov:
    cargo llvm-cov nextest --locked --html --ignore-filename-regex "/(registry|kache)/"
    cargo llvm-cov report --lcov --output-path lcov.info --ignore-filename-regex "/(registry|kache)/"
    @echo "open target/llvm-cov/html/index.html"

# Mutation testing: which code changes go unnoticed by the tests (see .cargo/mutants.toml).
mutants *args:
    cargo mutants --jobs 4 {{args}}

# Differential mutation testing on lines changed since base branch only.
mutants-diff base="main":
    git diff {{base}} > /tmp/farm-mutants.diff
    cargo mutants --jobs 4 --in-diff /tmp/farm-mutants.diff

# Coverage-guided fuzzing (nightly). Example: `just fuzz protocol_json 300`
fuzz target="adb_header" secs="60":
    cd fuzz && cargo +nightly fuzz run {{target}} -- -max_total_time={{secs}}

# Run every fuzz target sequentially for `secs` seconds each.
fuzz-all secs="60":
    for f in fuzz/fuzz_targets/*.rs; do just fuzz "$(basename "$f" .rs)" {{secs}}; done

# Review changed protocol, API, CLI, and TUI snapshots.
snapshots:
    cargo insta review

# Release binaries for Linux (x86_64/aarch64 glibc 2.35) and native host.
build:
    cargo zigbuild --release --locked --target {{linux_x86}}.2.35
    cargo zigbuild --release --locked --target {{linux_arm}}.2.35
    cargo build --release --locked

# Run a local hub on 127.0.0.1:8780 with a throwaway database (dev).
dev-hub:
    mkdir -p target/dev
    printf 'listen = "127.0.0.1:8780"\ndb = "target/dev/farm.db"\nadb_port_base = 25001\n' > target/dev/hub.toml
    cargo run -- hub --config target/dev/hub.toml

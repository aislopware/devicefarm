#!/usr/bin/env bash
# The cargo tools CI needs, as prebuilt binaries (cargo-binstall) at the versions `just check` uses
# on a workstation, into $CARGO_HOME/bin (cached per job).
set -euo pipefail
if ! command -v cargo-binstall >/dev/null; then
  curl -fsSL https://github.com/cargo-bins/cargo-binstall/releases/download/v1.26.1/cargo-binstall-x86_64-unknown-linux-musl.tgz |
    tar -xz -C "$CARGO_HOME/bin"
fi
cargo binstall -y --locked --disable-telemetry "$@"

#!/usr/bin/env bash
# Stamps a version into Cargo.toml and the farm entry of Cargo.lock, so `farm --version`,
# `/v1/status`, and the TUI show the release. CI only; the commit keeps the version it had.
set -euo pipefail
version="${1:?usage: set-version.sh <version>}"
cd "$(dirname "$0")/../.."
perl -0pi -e 's/(\[package\]\nname = "farm"\nversion = )"[^"]*"/$1"'"$version"'"/' Cargo.toml
perl -0pi -e 's/(\[\[package\]\]\nname = "farm"\nversion = )"[^"]*"/$1"'"$version"'"/' Cargo.lock
grep -q "^version = \"$version\"" Cargo.toml || { echo "Cargo.toml has no version $version" >&2; exit 1; }
echo "farm $version"

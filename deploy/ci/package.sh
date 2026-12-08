#!/usr/bin/env bash
# Packs a built farm binary as dist/farm-<target>.tar.gz (the binary alone, at the archive's root).
# When <version> is given, also writes dist/farm-v<version>-<target>.tar.gz and its .sha256 sidecar.
# usage: package.sh <target> <path to the binary> [version]
set -euo pipefail
target="${1:?target}"
bin="${2:?binary}"
version="${3:-}"
cd "$(dirname "$0")/../.."
mkdir -p dist
dir="$(mktemp -d)"
trap 'rm -rf "$dir"' EXIT
cp "$bin" "$dir/farm"
chmod 755 "$dir/farm"

latest="dist/farm-$target.tar.gz"
tar -C "$dir" -czf "$latest" farm
ls -l "$latest"

if [ -n "$version" ]; then
  version="${version#v}"
  versioned="dist/farm-v$version-$target.tar.gz"
  cp "$latest" "$versioned"
  (
    cd dist
    file="$(basename "$versioned")"
    if command -v sha256sum >/dev/null; then
      sha256sum "$file" >"$file.sha256"
    else
      shasum -a 256 "$file" >"$file.sha256"
    fi
  )
  ls -l "$versioned" "$versioned.sha256"
fi

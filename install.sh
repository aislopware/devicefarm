#!/bin/sh
# Installs the `farm` binary from GitHub Releases (latest by default):
#
#   curl -fsSL https://github.com/aislopware/devicefarm/releases/latest/download/install.sh | sh
#
# Environment overrides:
#   FARM_VERSION        Install a specific tag (e.g. v0.2.0); default: latest
#   FARM_INSTALL_DIR    Target directory; default: /usr/local/bin if writable, else ~/.local/bin
#   FARM_DOWNLOAD_BASE  Override base URL for archives + SHA256SUMS (e.g. a mirror or hub /dl)
set -eu

repo="${FARM_REPO:-aislopware/devicefarm}"
if [ -n "${FARM_DOWNLOAD_BASE:-}" ]; then
  base="${FARM_DOWNLOAD_BASE%/}"
elif [ -n "${FARM_VERSION:-}" ]; then
  tag="${FARM_VERSION}"
  case "$tag" in
    v*) ;;
    *) tag="v$tag" ;;
  esac
  base="https://github.com/${repo}/releases/download/${tag}"
else
  base="https://github.com/${repo}/releases/latest/download"
fi

case "$(uname -s)/$(uname -m)" in
  Darwin/arm64) target=aarch64-apple-darwin ;;
  Linux/x86_64 | Linux/amd64) target=x86_64-unknown-linux-gnu ;;
  Linux/aarch64 | Linux/arm64) target=aarch64-unknown-linux-gnu ;;
  *)
    echo "farm: no prebuilt binary for $(uname -s) $(uname -m) (supported: macOS arm64, Linux x86_64/arm64)" >&2
    echo "farm: install from source with \`cargo install --git https://github.com/${repo}\`" >&2
    exit 1
    ;;
esac

archive="farm-${target}.tar.gz"

dir="${FARM_INSTALL_DIR:-}"
if [ -z "$dir" ]; then
  if [ -d /usr/local/bin ] && [ -w /usr/local/bin ]; then
    dir=/usr/local/bin
  else
    dir="$HOME/.local/bin"
  fi
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

echo "farm: downloading ${archive} from ${base}"
curl -fsSL --retry 3 "${base}/${archive}" -o "${tmp}/${archive}"
curl -fsSL --retry 3 "${base}/SHA256SUMS" -o "${tmp}/SHA256SUMS"

(
  cd "$tmp"
  grep " ${archive}\$" SHA256SUMS >sum
  if [ ! -s sum ]; then
    echo "farm: ${archive} not listed in SHA256SUMS" >&2
    exit 1
  fi
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -c sum >/dev/null
  else
    shasum -a 256 -c sum >/dev/null
  fi
) || {
  echo "farm: ${archive} failed SHA256SUMS verification" >&2
  exit 1
}

tar -xzf "${tmp}/${archive}" -C "$tmp"
mkdir -p "$dir"
install -m 755 "${tmp}/farm" "${dir}/farm"

echo "farm: installed $("${dir}/farm" --version) to ${dir}/farm"
case ":$PATH:" in
  *":$dir:"*) ;;
  *) echo "farm: ${dir} is not on your PATH; add \`export PATH=\"${dir}:\$PATH\"\` to your shell profile" ;;
esac
echo "farm: run \`farm\` for the interactive TUI or \`farm ls\` to list devices"

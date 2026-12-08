#!/bin/sh
# Installs the latest farm CLI release from a devicefarm hub:
#
#   curl -fsSL __FARM_HUB__/install.sh | sh
#
# Installs into /usr/local/bin when writable, else ~/.local/bin (FARM_INSTALL_DIR overrides).
# Supports Apple Silicon macOS, Linux x86_64 and Linux aarch64.
set -eu

hub="${FARM_HUB:-__FARM_HUB__}"
case "$(uname -s)/$(uname -m)" in
  Darwin/arm64) target=aarch64-apple-darwin ;;
  Linux/x86_64 | Linux/amd64) target=x86_64-unknown-linux-gnu ;;
  Linux/aarch64 | Linux/arm64) target=aarch64-unknown-linux-gnu ;;
  *)
    echo "farm: no build for $(uname -s) $(uname -m); supported: macOS arm64, Linux x86_64/aarch64" >&2
    exit 1
    ;;
esac
archive="farm-$target.tar.gz"

dir="${FARM_INSTALL_DIR:-}"
if [ -z "$dir" ]; then
  if [ -d /usr/local/bin ] && [ -w /usr/local/bin ]; then dir=/usr/local/bin; else dir="$HOME/.local/bin"; fi
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
echo "farm: downloading $archive from $hub"
curl -fsSL "$hub/dl/$archive" -o "$tmp/$archive"
curl -fsSL "$hub/dl/SHA256SUMS" -o "$tmp/SHA256SUMS"
(
  cd "$tmp"
  grep " $archive\$" SHA256SUMS >sum
  if command -v sha256sum >/dev/null; then sha256sum -c sum >/dev/null; else shasum -a 256 -c sum >/dev/null; fi
) || {
  echo "farm: $archive does not match its SHA256SUMS entry" >&2
  exit 1
}
tar -xzf "$tmp/$archive" -C "$tmp"
mkdir -p "$dir"
install -m 755 "$tmp/farm" "$dir/farm"

echo "farm: installed $("$dir/farm" --version) as $dir/farm"
case ":$PATH:" in
  *":$dir:"*) ;;
  *) echo "farm: $dir is not on your PATH; add it, e.g. export PATH=\"$dir:\$PATH\"" ;;
esac
echo "farm: try \`farm whoami\` and \`farm ls\`"

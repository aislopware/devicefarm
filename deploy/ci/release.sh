#!/usr/bin/env bash
# Publishes dist/ release archives as a GitHub Release v$VERSION (draft -> verify -> publish):
#   - Versioned archives + sidecars: farm-v<ver>-<target>.tar.gz{,.sha256} (Homebrew & pinned tools)
#   - Unversioned archives:          farm-<target>.tar.gz (releases/latest/download & hub /dl/)
#   - Checksums, version, installer: SHA256SUMS, VERSION, install.sh
#
# Requires: gh CLI authenticated via GH_TOKEN / GITHUB_TOKEN, VERSION, RELEASE=true (optional when
# triggered from an existing tag via GITHUB_REF_TYPE=tag).
set -euo pipefail
cd "$(dirname "$0")/../.."

repo="${GITHUB_REPOSITORY:-aislopware/devicefarm}"
if [ "${RELEASE:-false}" != true ] && [ "${GITHUB_REF_TYPE:-}" != "tag" ]; then
  echo "no feat, fix or perf commit since v${VERSION:-?}: nothing to release"
  exit 0
fi

version="${VERSION:?VERSION is required}"
version="${version#v}"
tag="v$version"

targets=(
  aarch64-apple-darwin
  x86_64-unknown-linux-gnu
  aarch64-unknown-linux-gnu
)

sha256_file() {
  if command -v sha256sum >/dev/null; then
    sha256sum "$@"
  else
    shasum -a 256 "$@"
  fi
}

sha256_check() {
  if command -v sha256sum >/dev/null; then
    sha256sum -c "$@"
  else
    shasum -a 256 -c "$@"
  fi
}

cd dist
unversioned=()
versioned=()
sidecars=()
for target in "${targets[@]}"; do
  u="farm-$target.tar.gz"
  v="farm-$tag-$target.tar.gz"
  [ -f "$u" ] || { echo "release lacks $u" >&2; exit 1; }
  if [ ! -f "$v" ]; then
    cp "$u" "$v"
  fi
  if [ ! -f "$v.sha256" ]; then
    sha256_file "$v" >"$v.sha256"
  fi
  unversioned+=("$u")
  versioned+=("$v")
  sidecars+=("$v.sha256")
done

sha256_file "${unversioned[@]}" "${versioned[@]}" >SHA256SUMS
printf '%s\n' "$version" >VERSION
cp ../install.sh ./install.sh
chmod 755 ./install.sh

# Verify every checksum locally before touching GitHub Releases.
sha256_check SHA256SUMS
for sc in "${sidecars[@]}"; do
  sha256_check "$sc"
done

notes="$(cat ../release-notes.md 2>/dev/null || true)"
notes_file="$(mktemp)"
trap 'rm -f "$notes_file"' EXIT
cat >"$notes_file" <<EOF
${notes}

## Install

### Homebrew (macOS / Linux)

\`\`\`sh
brew install aislopware/tap/farm
\`\`\`

### Install script (Apple Silicon macOS, Linux x86_64 / arm64)

\`\`\`sh
curl -fsSL https://github.com/${repo}/releases/latest/download/install.sh | sh
\`\`\`

### Manual download

Download the archive for your platform below, verify against \`SHA256SUMS\`, and extract:

\`\`\`sh
tar -xzf farm-${tag}-<target>.tar.gz
install -m 755 farm ~/.local/bin/farm
\`\`\`
EOF

assets=(
  "${unversioned[@]}"
  "${versioned[@]}"
  "${sidecars[@]}"
  SHA256SUMS
  VERSION
  install.sh
)

# Draft -> verify -> publish.
if gh release view "$tag" --repo "$repo" >/dev/null 2>&1; then
  echo "release $tag already exists; uploading assets with --clobber"
  gh release upload "$tag" --repo "$repo" --clobber "${assets[@]}"
else
  create_args=(
    "$tag"
    --repo "$repo"
    --draft
    --title "farm $version"
    --notes-file "$notes_file"
  )
  if [ -n "${GITHUB_SHA:-}" ]; then
    create_args+=(--target "$GITHUB_SHA")
  fi
  gh release create "${create_args[@]}" "${assets[@]}"
fi

# Verify all expected assets are attached before publishing.
uploaded="$(gh release view "$tag" --repo "$repo" --json assets --jq '.assets[].name')"
for asset in "${assets[@]}"; do
  grep -qx "$asset" <<<"$uploaded" || { echo "missing uploaded asset: $asset" >&2; exit 1; }
done

gh release edit "$tag" --repo "$repo" --draft=false --latest
echo "released $tag on $repo"

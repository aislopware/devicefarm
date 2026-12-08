#!/usr/bin/env bash
# The version this pipeline releases, from Conventional Commits since the last v* tag (cliff.toml).
# Writes version.env for the later jobs (VERSION without the v, RELEASE true or false) and
# release-notes.md. A release needs a feat, fix or perf commit, or a breaking change, since that tag;
# the first release is v0.1.0.
set -euo pipefail

last="$(git describe --tags --abbrev=0 --match 'v[0-9]*.[0-9]*.[0-9]*' 2>/dev/null || true)"
next="$(git cliff --bumped-version 2>/dev/null)"
range="${last:+$last..}HEAD"
notable="$(git log --format=%s "$range" | grep -cE '^(feat|fix|perf)(\(.+\))?!?:|^[a-z]+(\(.+\))?!:' || true)"

release=false
if [ "$notable" -gt 0 ] && [ "$next" != "$last" ]; then release=true; fi
if [ "$release" = true ]; then version="${next#v}"; else version="${last#v}"; fi
version="${version:-0.1.0}"

{
  echo "VERSION=$version"
  echo "RELEASE=$release"
} >version.env
git cliff --unreleased --tag "v$version" --strip all >release-notes.md
echo "last tag: ${last:-none}, notable commits since: $notable, next: $next, release: $release (v$version)"

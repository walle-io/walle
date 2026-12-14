#!/usr/bin/env bash
# The SDK's version (python/walle-sdk/pyproject.toml) must be the workspace's in PEP 440 form
# (P12): 0.1.0-alpha.N is 0.1.0aN, a plain X.Y.Z is itself, and no other prerelease has a form.
# The workspace version is $1, else [workspace.package] version in Cargo.toml.
# Run by `just sdk-check` and release.yml's version job.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
version=${1:-$(awk '/^\[workspace.package\]/ { p = 1; next } /^\[/ { p = 0 } p && $1 == "version" { gsub(/"/, "", $3); print $3; exit }' "$root/Cargo.toml")}
case "$version" in
    *-alpha.*) expected="${version%%-alpha.*}a${version##*-alpha.}" ;;
    *-*) echo "no PyPI form for the prerelease $version" >&2; exit 1 ;;
    *) expected="$version" ;;
esac
actual=$(sed -n 's/^version = "\(.*\)"$/\1/p' "$root/python/walle-sdk/pyproject.toml")
if [ "$actual" != "$expected" ]; then
    echo "python/walle-sdk/pyproject.toml version is '$actual', expected $expected (workspace $version)" >&2
    exit 1
fi
echo "walle-sdk $actual matches the workspace's $version"

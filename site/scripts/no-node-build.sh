#!/usr/bin/env bash
# Review Focus 5: docs builds always run on the bun runtime (`bun --bun`), never under node, which
# would pass locally and fail or drift on CI. Fails on a build script invoked through `bun run`
# without `--bun` in site/, the justfile or .github/.
#
# The web UI (ui/) builds with Vite under node by design, so its invocations are allowed: justfile
# lines that `cd ui`, and workflow steps with `working-directory: ui`.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

# Written with character classes so this file does not match itself.
re='(^|[^-[:alnum:]])bun[[:space:]]+run[[:space:]]+build([^[:alnum:]_]|$)'
fail=0

while IFS= read -r hit; do
  case "$hit" in
    justfile:*'cd ui '* | justfile:*'cd ui&'*) continue ;;
  esac
  echo "$hit" >&2
  fail=1
done < <(git grep --untracked -nE "$re" -- site justfile || true)

# Workflows: a step's working-directory decides whether the build is the UI's.
while IFS= read -r workflow; do
  awk -v re="$re" -v file="$workflow" '
    /^[[:space:]]*- / { wd = "" }
    /working-directory:/ {
      wd = $0
      sub(/.*working-directory:[[:space:]]*/, "", wd)
      gsub(/["'\''[:space:]]/, "", wd)
    }
    $0 ~ re && wd !~ /^(\.\/)?ui\/?$/ { printf "%s:%d:%s\n", file, NR, $0; bad = 1 }
    END { exit bad }
  ' "$workflow" >&2 || fail=1
done < <(git ls-files --cached --others --exclude-standard -- .github | grep -E '\.ya?ml$')

if [ "$fail" -ne 0 ]; then
  echo "no-node-build: the lines above build without --bun; use 'bun --bun run build'" >&2
  exit 1
fi
echo "no-node-build: every docs build runs on the bun runtime"

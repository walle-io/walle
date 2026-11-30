#!/usr/bin/env bash
# The end-to-end UI suite (`just ui-e2e`, and the ui-e2e CI job): Playwright against a real walle
# with Postgres 17 and Dex, with axe checks in both themes and a CSP-violation guard. Needs Docker,
# bun and the installed JS dependencies. Set WALLE_E2E_CHROMIUM to a Chromium binary when
# `bun --bun x playwright install chromium` cannot download one. Arguments go to Playwright
# (`just screenshots` passes `--project=screenshots`).
set -euo pipefail
cd "$(dirname "$0")/.."

# The Dex image must be the same digest everywhere it is named.
dex() {
  grep -Eo 'ghcr\.io/dexidp/dex:[^"[:space:]]+@sha256:[0-9a-f]{64}' "$1" | sort -u || true
}
pinned=$(dex crates/testkit/src/dex.rs)
if [ -z "$pinned" ]; then
  echo "ui-e2e: no pinned Dex image (name@sha256 digest) found in crates/testkit/src/dex.rs" >&2
  exit 1
fi
for file in deploy/compose/docker-compose.yml ui/e2e/stack.ts; do
  if [ "$(dex "$file")" != "$pinned" ]; then
    echo "ui-e2e: the Dex image in $file differs from crates/testkit/src/dex.rs ($pinned)" >&2
    exit 1
  fi
done

# ui/dist first: walle-ui's build script embeds the placeholder page when it is missing.
(cd ui && bun run build)
cargo build -p walle --locked
cd ui
bun run e2e "$@"

default: ci

# Pinned tool images. ci.yml repeats them; keep both in step.
lychee := "lycheeverse/lychee:0.24.2@sha256:e2d19e57cf6ab037026f20b8e449a1f30d9d7f81eef4194763aab2eab20bd28d"
gitleaks := "zricethezav/gitleaks:v8.28.0@sha256:cdbb7c955abce02001a9f6c9f602fb195b7fadc1e812065883f695d1eeaba854"
git_cliff := "orhunp/git-cliff:2.14.2@sha256:1e696a381a1b0366bb6ccbb6bd4e50e73473fda88eab3a757b95e0d0d66c9531"

fmt:
    cargo fmt --all --check

clippy:
    cargo clippy --workspace --all-targets -- -D warnings
    # The binary without its optional sinks and UI (feature-gated imports go stale unnoticed).
    cargo clippy -p walle --all-targets --no-default-features -- -D warnings

test:
    cargo test --workspace

# Integration tests (need Docker); Postgres version from WALLE_TEST_PG (default 17), Kafka from
# WALLE_TEST_KAFKA (default 4.3.2), NATS from
# WALLE_TEST_NATS (default 2.15.3-alpine).
it:
    cargo test --workspace -- --ignored

ci: fmt no-python-graph clippy test

# The default build has no Python: neither pyo3 nor the ty crates are in walle's dependency graph,
# with default features or without any (plan 16c; the `python` feature adds them).
no-python-graph:
    #!/usr/bin/env bash
    set -euo pipefail
    for features in "" --no-default-features; do
        n=$(cargo tree -p walle -e normal $features --locked | { grep -cE '^[^a-z]*(pyo3|ty_python_semantic|ruff_db) ' || true; })
        if [ "$n" != 0 ]; then
            echo "walle's graph ($features) has $n pyo3/ty entries; they belong behind the python feature" >&2
            exit 1
        fi
    done

# The Python SDK's version (the workspace's, in PEP 440 form), tests and type check (needs uv;
# Python 3.15 is `uv python install 3.15`). The tests include ty over the golden `walle types
# generate` module (crates/python/tests/golden), which `cargo test -p walle-python stubs` keeps
# equal to the generator's output.
sdk-check:
    scripts/sdk-version-check.sh
    cd python/walle-sdk && uv run --python 3.15 pytest && uv run ty check

# walle-python with its Python-side features and the walle binary with `python` (needs uv; Python
# 3.15 is `uv python install 3.15`): clippy, then the tests, including the embedded ty checker's
# (`check`) against the SDK's sources and its uv environment (which has Polars), the embedded
# interpreter's (`runtime`) against that environment, and the binary's config, check, describe
# and load wiring. `just ci` stays Python-free.
# The test binaries link libpython dynamically. uv's Python (python-build-standalone) keeps it in
# its own lib directory with no rpath on Linux, so the loader is pointed there (LD_LIBRARY_PATH on
# Linux, DYLD_FALLBACK_LIBRARY_PATH on macOS); the -python image installs it in /usr/lib.
ci-python:
    #!/usr/bin/env bash
    set -euo pipefail
    (cd python/walle-sdk && uv sync --python 3.15 --locked)
    export PYO3_PYTHON=$(uv python find 3.15)
    libdir=$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')
    export LD_LIBRARY_PATH="$libdir${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    export DYLD_FALLBACK_LIBRARY_PATH="$libdir${DYLD_FALLBACK_LIBRARY_PATH:+:$DYLD_FALLBACK_LIBRARY_PATH}"
    cargo clippy -p walle-python --all-targets --features check,bench,runtime -- -D warnings
    cargo clippy -p walle --all-targets --features python -- -D warnings
    cargo test -p walle-python --features check,runtime
    cargo test -p walle --features python

# Builds walle at `rev` (release, default features) in a temporary detached git worktree under
# target/old-bin/<rev>, removed afterwards, and prints the binary's path (the binary stays cached
# under target/old-bin/target-<rev>). For the local binary upgrade e2e (no CI job):
#   WALLE_OLD_BIN=$(just old-bin 22a8d1d) cargo test -p walle --test upgrade_e2e -- --ignored --nocapture
old-bin rev:
    #!/usr/bin/env bash
    set -euo pipefail
    root=$(git rev-parse --show-toplevel)
    short=$(git -C "$root" rev-parse --short=7 "{{ rev }}^{commit}")
    cache=$root/target/old-bin
    bin=$cache/target-$short/release/walle
    if [ ! -x "$bin" ]; then
        src=$cache/$short
        mkdir -p "$cache"
        git -C "$root" worktree add --detach "$src" "$short" >&2
        trap 'git -C "$root" worktree remove --force "$src" >/dev/null 2>&1; git -C "$root" worktree prune' EXIT
        (cd "$src" && CARGO_TARGET_DIR="$cache/target-$short" cargo build --release --locked -p walle --bin walle >&2)
    fi
    "$bin" --version >&2
    echo "$bin"

# Regenerates the committed openapi.json from the walle-api routes.
openapi:
    WALLE_BLESS_OPENAPI=1 cargo test -p walle-api openapi_json_is_current

# Regenerates the committed config JSON Schema, configuration reference and CLI reference under site/ (D4).
docs-ref:
    WALLE_BLESS_DOCS=1 cargo test -p walle --test docs_reference

# Third-party license page for the binary (installs cargo-about if missing).
licenses:
    command -v cargo-about >/dev/null || cargo install --locked cargo-about@0.9.3 --features cli
    cargo about generate --locked -m crates/bin/walle/Cargo.toml about.hbs -o target/THIRD-PARTY-LICENSES.html

# Lints the GitHub workflows (needs Docker).
lint-actions:
    docker run --rm -v $PWD:/repo -w /repo rhysd/actionlint:1.7.12

# Advisories, licenses and sources policy from deny.toml (fails if cargo-deny is not installed).
deny:
    @command -v cargo-deny >/dev/null || { echo "cargo-deny not installed; run: cargo install --locked cargo-deny" >&2; exit 1; }
    cargo deny check advisories licenses sources

# Build the runtime image for the host architecture.
docker:
    docker buildx build --load -t walle:dev .

# Checks the image from `just docker`: runs as 65532, serves the web UI with its CSP, under 120 MB (91.5 MB measured with the SQS, SNS and Redis sinks, plan 13a; 69.1 MB before them; owner ruling: headroom for the next sink batch, the gate catches accidental bloat), config check, health exit code, and
# that the bookworm tarball binary runs on Debian.
docker-smoke:
    docker run --rm walle:dev --version
    docker run --rm -v $PWD/examples:/etc/walle:ro walle:dev check
    ! docker run --rm walle:dev health --url http://127.0.0.1:1/readyz
    docker image inspect walle:dev --format '{{ "{{.Config.User}} {{.Size}}" }}' | awk '$1 == "65532" && $2 < 120000000 { ok = 1; print } END { exit !ok }'
    deploy/image-ui-smoke.sh
    rm -rf target/tarball
    docker buildx build --target tarball --output type=local,dest=target/tarball .
    docker run --rm -v $PWD/target/tarball:/t:ro debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e /t/walle --version

# Build the walle:<version>-python image (Python functions, plan 16c) for the host architecture.
docker-python:
    docker buildx build --load --target python -t walle:dev-python .

# Checks the image from `just docker-python`: runs as 65532, `walle check` loads the example's
# function (examples/walle-python.yaml; unchecked offline, so the annotation pass and the import),
# and the image is under 535 MB (463.8 MB measured on linux/arm64, plan 16c, plus 15%: Polars is
# about 165 MB of it; the gate catches accidental bloat).
docker-python-smoke:
    docker run --rm walle:dev-python --version
    docker run --rm -v $PWD/examples:/etc/walle:ro walle:dev-python check --config /etc/walle/walle-python.yaml
    docker image inspect walle:dev-python --format '{{ "{{.Config.User}} {{.Size}}" }}' | awk '$1 == "65532" && $2 < 535000000 { ok = 1; print } END { exit !ok }'

# Fails on fixable High or Critical vulnerabilities in the image.
docker-scan:
    docker run --rm -v /var/run/docker.sock:/var/run/docker.sock anchore/grype:v0.122.1@sha256:661583704a253c0448ed63998b5ea2cd9d5a76ee71eedc4aed439b8ce3e93a1c walle:dev --only-fixed --fail-on high

# Helm chart checks: lint on Helm 3.8 and 4.x, helm-unittest, kubeconform, helm-docs drift and the
# chart version (needs Docker only; every tool runs from a pinned image).
helm-check:
    deploy/helm/check.sh

# End-to-end test of the chart on kind (needs kind, kubectl, helm and jq): single mode, an upgrade to
# distributed mode, a reader failover and a config roll. Keep the cluster with WALLE_E2E_KEEP=1.
helm-e2e: docker
    deploy/helm/e2e/e2e.sh

# Regenerates the Helm values reference (the chart README.md and the site page) from values.yaml.
helm-docs:
    deploy/helm/check.sh docs

# Smoke test of deploy/compose (needs `just docker`). Extra args are compose flags, e.g.
# `just compose-smoke -f docker-compose.yml -f docker-compose.separate-db.yml`.
compose-smoke *args:
    deploy/compose/smoke.sh {{args}}

# Installs the UI dependencies from the lockfile (needs bun).
ui-install:
    cd ui && bun install --frozen-lockfile

# Builds ui/dist (the walle binary embeds it).
ui: ui-install
    cd ui && bun run build

# UI checks: generated client up to date, lint, types, tests, build, budget and licenses.
ui-check: ui-install
    cd ui && bun run gen:api && git diff --exit-code -- src/api && bun run lint && bun run typecheck && bun run test && bun run build

# End-to-end UI tests (needs Docker and bun): Playwright against a real walle with Postgres 17 and
# Dex, with axe checks in both themes and a CSP-violation guard. Fails unless the Dex digest is the
# same in the testkit, deploy/compose and ui/e2e/stack.ts. Set WALLE_E2E_CHROMIUM to a Chromium
# binary when `bun --bun x playwright install chromium` cannot download one.
ui-e2e: ui-install
    deploy/ui-e2e.sh

# Regenerates the docs site's UI screenshots in site/src/assets/screenshots (needs what ui-e2e
# needs): the `screenshots` Playwright project, which exists only with WALLE_SCREENSHOTS=1.
screenshots: ui-install
    WALLE_SCREENSHOTS=1 deploy/ui-e2e.sh --project=screenshots

# Vite dev server on 5173, proxying /api and /auth to a walle on 127.0.0.1:8464.
ui-dev:
    cd ui && bun run dev

# Installs the docs site dependencies from the lockfile (needs bun).
docs-install:
    cd site && bun install --frozen-lockfile

# Builds the docs site into site/dist, then checks every link carries the /walle/ base. Always on
# the bun runtime (`bun --bun`): Astro rejects the older node that CI runners ship.
docs: docs-install
    cd site && bun --bun run build

# Astro dev server for the docs site on 4321.
docs-dev: docs-install
    cd site && bun --bun run dev

# Docs checks: lint, script tests, config schema validation, README coverage, the no-node build
# gate, then the build with its internal link validation and base-path check.
docs-check: docs-install
    cd site && bun --bun run check

# Internal links of the built site (run `just docs` first), offline and served under /walle/ as on
# Pages: the same lychee version and arguments as ci.yml's docs job (needs Docker).
docs-links:
    docker run --rm -v "$PWD:/repo" -w /repo {{ lychee }} --no-progress --offline --index-files index.html --root-dir /repo/site/dist --remap '^(file://.*/site/dist)/walle(/|$) ${1}/' 'site/dist/**/*.html'

# Regenerates CHANGELOG.md from the conventional commit subjects with git-cliff (D9; needs Docker).
# Run it before tagging a release. The git dir is mounted too, so it also works in a worktree.
changelog:
    git_dir="$(git rev-parse --path-format=absolute --git-common-dir)" && \
      docker run --rm -v "$PWD:$PWD" -v "$git_dir:$git_dir" -w "$PWD" {{ git_cliff }} --output CHANGELOG.md

# Scans the full git history for secrets with gitleaks and .gitleaks.toml (needs Docker). The git
# dir is mounted apart and named by GIT_DIR, so it also works in a worktree, whose .git is a file.
# Same image as ci.yml and secrets.yml.
secrets:
    git_dir="$(git rev-parse --path-format=absolute --git-common-dir)" && \
      docker run --rm -v "$PWD:/repo:ro" -v "$git_dir:/gitdir:ro" -e GIT_DIR=/gitdir \
        -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0='*' \
        {{ gitleaks }} git /repo --log-opts=--all --redact --config /repo/.gitleaks.toml

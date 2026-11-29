default: ci

fmt:
    cargo fmt --all --check

clippy:
    cargo clippy --workspace --all-targets -- -D warnings

test:
    cargo test --workspace

# Integration tests (need Docker); Postgres version from WALLE_TEST_PG (default 17), Kafka from
# WALLE_TEST_KAFKA (default 4.3.2).
it:
    cargo test --workspace -- --ignored

ci: fmt clippy test

# Regenerates the committed openapi.json from the walle-api routes.
openapi:
    WALLE_BLESS_OPENAPI=1 cargo test -p walle-api openapi_json_is_current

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

# Checks the image from `just docker`: runs as 65532, under 80 MB (measured 69.1 MB with the dist profile's one codegen unit; the gate catches accidental bloat), config check, health exit code, and
# that the bookworm tarball binary runs on Debian.
docker-smoke:
    docker run --rm walle:dev --version
    docker run --rm -v $PWD/examples:/etc/walle:ro walle:dev check
    ! docker run --rm walle:dev health --url http://127.0.0.1:1/readyz
    docker image inspect walle:dev --format '{{ "{{.Config.User}} {{.Size}}" }}' | awk '$1 == "65532" && $2 < 80000000 { ok = 1; print } END { exit !ok }'
    rm -rf target/tarball
    docker buildx build --target tarball --output type=local,dest=target/tarball .
    docker run --rm -v $PWD/target/tarball:/t:ro debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e /t/walle --version

# Fails on fixable High or Critical vulnerabilities in the image.
docker-scan:
    docker run --rm -v /var/run/docker.sock:/var/run/docker.sock anchore/grype:v0.122.1@sha256:661583704a253c0448ed63998b5ea2cd9d5a76ee71eedc4aed439b8ce3e93a1c walle:dev --only-fixed --fail-on high

# Smoke test of deploy/compose (needs `just docker`). Extra args are compose flags, e.g.
# `just compose-smoke -f docker-compose.yml -f docker-compose.separate-db.yml`.
compose-smoke *args:
    deploy/compose/smoke.sh {{args}}

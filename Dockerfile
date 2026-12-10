# syntax=docker/dockerfile:1
#
# Stages:
#   ui        bun build of the web UI (ui/dist); bun never reaches the runtime image
#   build     Wolfi build of the release binary and the third-party license page
#   portable  the same build on Debian bookworm (glibc 2.36), for the release tarballs
#   tarball   scratch stage that exports the portable binary: --target tarball --output type=local,dest=...
#   runtime   the image (default target, last stage)
#
# Every FROM is pinned by digest; bumping a digest is the only change a base update needs.

ARG WOLFI_BASE=cgr.dev/chainguard/wolfi-base:latest@sha256:5172a213d2bba8b1c9ca11957db65562b52b0f9844583a0347318ea5fd8e3aa5
ARG RUNTIME_IMAGE=cgr.dev/chainguard/glibc-dynamic:latest@sha256:db4aee413b04fe11b03de02385e3ae184eaf5c91d92ec413daf71416561a79e8
ARG PORTABLE_IMAGE=rust:1.100.0-slim-bookworm@sha256:bb875b0f8ce726053e259034848c471840e96bfe591fd52556178ae9a05e6126

# The web UI: Wolfi's bun package, pinned to the exact package revision. The base's digest does
# not pin it: apk reads the live Wolfi index. Keep the version equal to ui/package.json's
# packageManager field (what CI uses). Then the same `bun install --frozen-lockfile` and
# `bun run build` as `just ui`. The build writes ui/dist, including THIRD-PARTY-LICENSES.txt
# for the bundled JavaScript.
FROM ${WOLFI_BASE} AS ui
RUN apk add --no-cache bun=1.4.5-r0 && bun --version
WORKDIR /ui
COPY ui/package.json ui/bun.lock ./
RUN --mount=type=cache,id=bun-cache,target=/root/.bun/install/cache \
    bun install --frozen-lockfile
COPY ui/ ./
COPY openapi.json /openapi.json
RUN bun run build

FROM ${WOLFI_BASE} AS build
ARG TARGETARCH
# Must equal the channel in rust-toolchain.toml (checked below). Setting RUSTUP_TOOLCHAIN keeps
# rustup from installing the rustfmt/clippy components that file lists.
ARG RUST_TOOLCHAIN=1.100.0
ARG CARGO_ABOUT_VERSION=0.9.3
# WALLE_UI_REQUIRE_DIST makes crates/ui's build script fail rather than embed the placeholder page.
ENV RUSTUP_TOOLCHAIN=${RUST_TOOLCHAIN} \
    CARGO_HOME=/root/.cargo \
    PATH=/root/.cargo/bin:${PATH} \
    WALLE_UI_REQUIRE_DIST=1
RUN apk add --no-cache bash build-base perl make rustup
RUN rustup-init -y --no-modify-path --profile minimal --default-toolchain ${RUST_TOOLCHAIN}
RUN --mount=type=cache,id=cargo-registry-wolfi-${TARGETARCH},target=/root/.cargo/registry \
    --mount=type=cache,id=cargo-git-wolfi-${TARGETARCH},target=/root/.cargo/git \
    cargo install --locked cargo-about@${CARGO_ABOUT_VERSION} --features cli
# The empty data directory of single-container mode, copied into the runtime image (it has no shell).
RUN mkdir -p /out/var-lib-walle
WORKDIR /src
COPY . .
COPY --from=ui /ui/dist ui/dist
RUN grep -q "^channel = \"${RUST_TOOLCHAIN}\"" rust-toolchain.toml
RUN --mount=type=cache,id=cargo-registry-wolfi-${TARGETARCH},target=/root/.cargo/registry \
    --mount=type=cache,id=cargo-git-wolfi-${TARGETARCH},target=/root/.cargo/git \
    --mount=type=cache,id=cargo-target-wolfi-${TARGETARCH},target=/src/target \
    cargo build --locked --profile dist -p walle \
    && mkdir -p /out && cp target/dist/walle /out/walle \
    && cargo about generate --locked -m crates/bin/walle/Cargo.toml about.hbs -o /out/THIRD-PARTY-LICENSES.html

FROM ${PORTABLE_IMAGE} AS portable
ARG TARGETARCH
ARG RUST_TOOLCHAIN=1.100.0
ARG CARGO_ABOUT_VERSION=0.9.3
ENV RUSTUP_TOOLCHAIN=${RUST_TOOLCHAIN} \
    WALLE_UI_REQUIRE_DIST=1
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential perl make \
    && rm -rf /var/lib/apt/lists/*
RUN --mount=type=cache,id=cargo-registry-bookworm-${TARGETARCH},target=/usr/local/cargo/registry \
    --mount=type=cache,id=cargo-git-bookworm-${TARGETARCH},target=/usr/local/cargo/git \
    cargo install --locked cargo-about@${CARGO_ABOUT_VERSION} --features cli
WORKDIR /src
COPY . .
COPY --from=ui /ui/dist ui/dist
RUN grep -q "^channel = \"${RUST_TOOLCHAIN}\"" rust-toolchain.toml
RUN --mount=type=cache,id=cargo-registry-bookworm-${TARGETARCH},target=/usr/local/cargo/registry \
    --mount=type=cache,id=cargo-git-bookworm-${TARGETARCH},target=/usr/local/cargo/git \
    --mount=type=cache,id=cargo-target-bookworm-${TARGETARCH},target=/src/target \
    cargo build --locked --profile dist -p walle \
    && mkdir -p /out && cp target/dist/walle /out/walle \
    && cargo about generate --locked -m crates/bin/walle/Cargo.toml about.hbs -o /out/THIRD-PARTY-LICENSES.html

# Release tarballs need glibc 2.36 or newer (the bookworm build above).
FROM scratch AS tarball
COPY --from=portable /out/walle /walle
COPY --from=portable /out/THIRD-PARTY-LICENSES.html /THIRD-PARTY-LICENSES.html
COPY --from=ui /ui/dist/THIRD-PARTY-LICENSES.txt /THIRD-PARTY-LICENSES-UI.txt

FROM ${RUNTIME_IMAGE} AS runtime
# GHCR shows the description of a multi-arch image from its index annotation, which edge.yml and
# release.yml set to the same text (IMAGE_DESCRIPTION); this label covers each platform image.
LABEL org.opencontainers.image.source="https://github.com/walle-io/walle" \
      org.opencontainers.image.description="Postgres change data capture to webhooks, queues and streams, with per-sink delivery guarantees and horizontal scale-out."
COPY --from=build /out/walle /usr/local/bin/walle
COPY LICENSE /usr/share/doc/walle/LICENSE
COPY --from=build /out/THIRD-PARTY-LICENSES.html /usr/share/doc/walle/THIRD-PARTY-LICENSES.html
COPY --from=ui /ui/dist/THIRD-PARTY-LICENSES.txt /usr/share/doc/walle/THIRD-PARTY-LICENSES-UI.txt
COPY licenses/C-LIBRARIES.md /usr/share/doc/walle/licenses/C-LIBRARIES.md
# Single-container mode keeps the system DB in a SQLite file under /var/lib/walle
# (`system_db: sqlite:///var/lib/walle/walle.db`). The directory is owned by the runtime user, so a
# volume mounted there is writable: Docker copies this ownership into a new named volume.
COPY --from=build --chown=65532:65532 /out/var-lib-walle /var/lib/walle
# `--config` reads WALLE_CONFIG, so `walle health` and the operator commands find the mounted file too.
# SQLITE_TMPDIR points SQLite's temporary files (statement journals that spill, large sorts) at the
# data directory: the root filesystem is read-only in the compose example and the Helm chart.
ENV WALLE_CONFIG=/etc/walle/walle.yaml \
    SQLITE_TMPDIR=/var/lib/walle
USER 65532
# 9464 is the admin listener, 8464 the management API (when the config has an `api` section).
EXPOSE 9464 8464
ENTRYPOINT ["/usr/local/bin/walle"]

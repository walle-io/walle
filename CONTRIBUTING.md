# Contributing to walle

Thanks for your interest in walle. Bug reports, documentation fixes and pull requests are welcome.
Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md). Report vulnerabilities
privately, as [SECURITY.md](SECURITY.md) describes, never in a public issue.

The user documentation is at <https://walle-io.github.io/walle/>. The design log is
[HANDOFF.md](HANDOFF.md).

## Tools

- Rust from `rust-toolchain.toml` (MSRV 1.100, edition 2024) and [just](https://github.com/casey/just).
- Docker, for the integration tests, the image, the workflow linter, the link check, the secret
  scan and the changelog.
- [bun](https://bun.sh) for the web UI (`ui/`) and the docs site (`site/`). The version is the
  `packageManager` field of each `package.json`.
- [cargo-deny](https://github.com/EmbarkStudios/cargo-deny) for `just deny`
  (`cargo install --locked cargo-deny`).

## Recipes

```bash
just ci              # fmt + clippy (-D warnings) + tests; must pass before every PR
just it              # integration tests (Docker)
just deny            # cargo-deny advisories, licenses and sources
just docker          # build the runtime image as walle:dev
just docker-smoke    # image checks: user, size, check, health, tarball on Debian
just docker-scan     # grype: fails on fixable High or Critical findings
just compose-smoke   # brings deploy/compose up, sends a change through, tears it down
just lint-actions    # actionlint on the workflows (Docker)
just licenses        # third-party license page (cargo-about)
just openapi         # regenerate openapi.json after a route change or a version bump
just ui              # build ui/dist (bun); the walle binary embeds it
just ui-check        # UI: generated client up to date, lint, types, tests, build, budget, licenses
just ui-dev          # Vite dev server on 5173, proxying /api and /auth to walle on 127.0.0.1:8464
just ui-e2e          # Playwright against a real walle, Postgres 17 and Dex (Docker)
just screenshots     # regenerate the docs site's UI screenshots (needs what ui-e2e needs)
just docs            # build the docs site into site/dist
just docs-dev        # Astro dev server for the docs site on 4321
just docs-check      # docs: lint, script tests, schema validation, README coverage, build
just docs-ref        # regenerate the configuration and CLI references from the code
just docs-links      # check the built site's internal links offline (Docker)
just secrets         # gitleaks over the full git history with .gitleaks.toml (Docker)
just changelog       # regenerate CHANGELOG.md from the commit subjects (git-cliff, Docker)
```

## JavaScript: bun only

The UI and the docs site are built and tested with **bun only**: `bun install --frozen-lockfile`,
`bun run`, `bun --bun` and `bunx`. Do not use npm, npx, pnpm, yarn or node, in scripts, workflows
or docs. bun is a build and test tool, never in the runtime image, and `just ci` does not need it.
See `ui/README.md` for the UI.

Site builds always run on the bun runtime, `bun --bun run build` (the `docs`, `docs-dev` and
`docs-check` recipes do this). A plain `bun run build` follows the tools' `#!/usr/bin/env node`
line, and Astro rejects the older node that CI runners ship.

`just ui-e2e` and `just screenshots` need a Chromium for Playwright.
`bun --bun x playwright install chromium` is **unverified in CI**: it failed on a development
machine with an older bun. When it cannot download a browser, set `WALLE_E2E_CHROMIUM` to a local
Chromium binary, for example one from your package manager (see `deploy/ui-e2e.sh`).

## Generated files

Some committed files are generated and are never edited by hand. Regenerate them ("re-bless")
and commit the result:

- `openapi.json`: `just openapi` (a test fails when it is out of date). Then `just ui-check`
  regenerates the UI's API client and fails if the committed one differs;
- the configuration JSON Schema and the configuration and CLI references under `site/`:
  `just docs-ref` (a test in `just ci` fails when they are out of date);
- the docs site's UI screenshots: `just screenshots`;
- `CHANGELOG.md`: `just changelog`.

## Integration tests

`just it` runs the `--ignored` tests against Postgres, Kafka and NATS in Docker:

- Postgres is `postgres:${WALLE_TEST_PG:-17}`; CI runs 15 to 19.
- Kafka is the JVM image `apache/kafka:${WALLE_TEST_KAFKA:-4.3.2}`. Not `apache/kafka-native`:
  on GitHub's runners it sometimes segfaults while starting and then hangs instead of exiting,
  and it cannot run a SASL listener.
- NATS is `nats:${WALLE_TEST_NATS:-2.15.3-alpine}`.

## The `kafka` feature

The `kafka` cargo feature (on by default) compiles the Kafka sink, which builds librdkafka from
source with vendored OpenSSL, zlib and zstd. It needs a C compiler, `make` and `perl`, all present
on `ubuntu-latest` and on macOS with the Xcode command line tools. The first build takes a few
minutes. Build without it, and without the `kafka` sink kind, with
`cargo build -p walle --no-default-features`. Only `cargo check` and `cargo build` skip librdkafka
that way: `cargo test -p walle --no-default-features` still builds it, because the e2e
dev-dependencies pull in the Kafka sink crate and the testkit's `kafka` feature unconditionally.

## Dependencies and cargo-deny

`just deny` (and CI's `deny` job) checks advisories, licenses and sources against `deny.toml`. Any
new advisory fails CI. Every ignored advisory in `deny.toml` carries its id and a reason; add one
only with a reason, and revisit it when the dependency moves. Only the listed git sources are
allowed. A new license needs an entry in `deny.toml` and in `about.toml`, which generates the
third-party notices shipped in the image.

## Pull requests

- **Commit and PR titles follow [Conventional Commits](https://www.conventionalcommits.org/):**
  `feat:`, `fix:`, `perf:`, `docs:`, `ci:`, `build:`, `refactor:`, `test:`, `chore:`, with an
  optional scope (`fix(worker): …`). git-cliff builds `CHANGELOG.md` from them, so write the title
  for a reader of the changelog.
- **PRs are squash-merged.** The PR title becomes the one commit on `main`, so keep it in the same
  format. Merge commits and rebase merges are not used.
- Run `just ci` before you open the PR, plus `just ui-check` for UI changes, `just docs-check` for
  site changes and `just it` for changes that touch Postgres, sinks or the log.
- Update the documentation under `site/` when behaviour, configuration or the API changes, and
  regenerate the generated files above.
- The site's sidebar is split into topics (Docs, Reference, Changelog), shown as tabs in the header.
  A new page in an existing `site/src/content/docs/` directory joins its group on its own; a new
  directory or top-level page also needs an entry in a topic in `site/astro.config.mjs`. Pages use
  Starlight's frontmatter; the extra `eyebrow` field is read only by the landing page's hero.
- Fill in the pull request template: a summary, how you tested it, and its two checkboxes.

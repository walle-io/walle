# Plan 11 decisions: docs site, continuous image, pre-publication audit

**Revision 2 (owner answers, 2026-11-30).** Approved as recommended: D1–D16 and D18–D20. D17 was resolved by the history rewrite; follow-up (a) is chosen, so a GitHub Support request to remove the PR refs and purge cached old commits is made before the flip (publication checklist, item 1). D18 and D19 go into the owner's checklist as recommendations and commands. D20: GitHub private vulnerability reporting, with no email address.

These questions are for the owner, about [plan 11](2026-12-05-docs-site.md). The plan's tasks follow the recommended answers. Each entry says what it would change and which tasks it touches. When execution starts, this file becomes the execution record (rulings and deferred minors), as for earlier plans.

Phase 1 (this commit) is research, the plan and the audit. Nothing was implemented, nothing was pushed, and no repository, package or Pages setting was changed.

## Facts the answers rest on

- **The repo is private on the Free plan.** GitHub Pages, branch protection and rulesets, and artifact attestations are unavailable until it is public (`gh api …/branches/main/protection` answers 403 "Upgrade to GitHub Pro or make this repository public"). The GHCR package is private and changes visibility separately from the repo.
- **No release has been made yet.** The remote has `main` and the six closed Dependabot PR refs. There are no releases, no Actions secrets and no Actions variables, so `vars.WALLE_ARM64_RUNNER` is unset and `release.yml` would use the native `ubuntu-24.04-arm` runner.
- **`release.yml` already pushes by digest** with BuildKit `provenance: mode=max` and `sbom: true`, scans each arch with grype first, and merges a manifest with `docker buildx imagetools create`. The Dockerfile already sets `org.opencontainers.image.source="https://github.com/walle-io/walle"`.
- **`docker.yml` builds amd64 on main pushes** (path-filtered), smoke-tests, scans and runs the compose smoke. It never pushes.
- **Config is serde structs with doc comments.** `crates/bin/walle/src/config.rs` has `Config` (`deny_unknown_fields`), custom `deserialize_with` for durations and byte sizes, and `SinkConfig { kind, config: serde_json::Value, delivery }`. Each sink crate and `walle-api` and `walle-transform` have their own `config.rs`. Nothing derives a schema today.
- **The CLI is clap derive** (`crates/bin/walle/src/cli.rs`): `Cli` plus a `Command` subcommand enum with doc comments on every command and flag.
- **The OpenAPI document already has a bless test**: `openapi_json_is_current` with `WALLE_BLESS_OPENAPI=1` (`just openapi`). The generated references copy that pattern.
- **Screenshots are taken by hand** (plan 8b R5, with the browser preview tools). `HANDOFF.md` says they predate plan 10: the overview, pipeline and mobile shots lack the log card and the backlog/discard views.
- **bun 1.3.10 locally. GitHub's Ubuntu runners ship node**, so a plain `bun run build` follows a tool's `#!/usr/bin/env node` line and may run under that node instead of bun.

## Framework research (D1)

Researched 2026-11-30 from the GitHub API (repos, releases), npm dist-tags and the projects' docs. Every JS candidate was scaffolded with bun and built three ways: `bun run build` with node 22.18 on PATH, `bun --bun run build` (forces the bun runtime), and with no node on PATH at all.

| | Starlight | VitePress | Docusaurus | Fumadocs | Nextra | Zensical | MkDocs Material | mdBook |
|---|---|---|---|---|---|---|---|---|
| Latest release | 0.43.2 (2026-11-26), Astro 7.4 | 1.6.4 (2025-08-05); 2.0 alpha since 2025 | 3.10.2 (2026-07-10) | 16.19.8 (2026-11-30) | 4.6.1 (2025-12-04) | 0.1.4 (2026-11-27) | 9.8.2 (2026-11-19) | 0.5.4 (2026-07-06) |
| Backing | Astro core team | Vue org; stable line stalled | Meta | one maintainer | stalled | former Material team | maintenance only, end of life 2027-05-05 | rust-lang |
| Stars / open issues | 9.7k / 26 | 18.5k / 391 | 66.8k / 463 | 13.7k / 1 | 14.0k / 321 | 6.3k / 0 | 27.7k / 1 | 22.3k / 634 |
| Builds on the bun runtime | **yes** (`bun --bun`, and with no node) | yes | yes | **no**: a Bun CommonJS bug, also with webpack | build failed | n/a (Python, uv) | n/a | n/a (Rust binary) |
| Static output | yes | yes | yes | yes (`output: 'export'`) | yes | yes | yes | yes |
| Offline search | Pagefind, built in | MiniSearch, built in | third-party plugin | Orama static index | Pagefind, manual | built in | built in | built in |
| Versioned docs | plugin `starlight-versions` | none | native | none | none | a `mike` fork | `mike` | none |
| OpenAPI 3.1 reference | `starlight-openapi` 0.27 (3.1 supported, static pages) | `vitepress-openapi` 0.2 | `docusaurus-openapi-docs` 5.2 | `fumadocs-openapi` | none | none (embed Scalar/Redoc) | plugins | none |
| Generated Markdown drop-in | plain `.md`, or content loaders | plain `.md` | MDX v3 only; `{` and `<` need escaping | MDX only | MDX only | plain `.md` | plain `.md` | plain `.md`, listed in `SUMMARY.md` |
| Dark mode / skip link (built output) | yes / yes | yes / yes | yes / yes | yes / no | yes / not checked | yes / yes | yes / yes | themes / no |
| Authoring | Markdown, MDX, Markdoc | Markdown + Vue | MDX | MDX | MDX | Markdown | Markdown | CommonMark |
| License | MIT | MIT | MIT | MIT | MIT | MIT | MIT | MPL-2.0 |
| Pages base path | `site` + `base` | `base` | `baseUrl` | `basePath` | `basePath` | `site_url` | `site_url` | `site-url` |

Build results (one-page sites, so timings are mostly startup): Starlight `bun install` 3 s, `bun --bun run build` 5 s, 1.1 MB with the Pagefind index. Plain `bun run build` **failed** under node 22.18 (Astro 7 needs node ≥ 22.23), which is exactly the trap on CI runners. VitePress 2 s, Docusaurus 5 to 8 s, Zensical 0.2 s, mdBook under 1 s.

**D1. Framework. Recommended: Starlight**, built only with `bun install --frozen-lockfile` and `bun --bun run build`.
- It is the only candidate that meets every criterion and was verified on the pure bun runtime.
- It has offline Pagefind search, a static OpenAPI 3.1 reference (`starlight-openapi`), versioning (`starlight-versions`) for when it is needed, plain Markdown for generated pages, and a skip link plus a theme toggle out of the box. MIT.
- Risk: both key plugins come from one maintainer (HiDeoo, who is on the Starlight team). Mitigation: neither is load-bearing for the content. Without `starlight-openapi` the fallback is a static Scalar or Redoc page; without `starlight-versions`, a per-version build under `/v/<x>/`.
- Runners-up:
  - **Docusaurus**, if native versioning matters most: the most mature OpenAPI plugin, and it builds on bun. But it is heavier, MDX v3 is strict about generated Markdown, and offline search is third-party.
  - **VitePress**: the leanest. But the stable line has had no release for 15 months, v2 is alpha, and it has no versioning.
  - **Zensical**: promising but 0.x, with no OpenAPI, and it needs Python in CI instead of bun.
- Rejected:
  - Fumadocs fails on the bun runtime.
  - Nextra is stalled.
  - MkDocs Material reaches end of life in 2027-05.
  - mdBook has neither versioning nor OpenAPI.
- Touches: Tasks 3 to 7, 10.

## Docs site

**D2. Where the site lives. Recommended: `site/` at the repo root**, a bun project like `ui/`, with its own `package.json`, `bun.lock` and `biome.json` (Biome + Ultracite, as in `ui/`). `docs/` keeps the design records. Screenshots move to `site/src/assets/screenshots/`, so Astro optimizes them. The README links to the site instead of embedding them. Alternative: `docs/site/`, which nests a build tree under the records. Touches: Tasks 3 to 7.

**D3. Versioning. Recommended: one unversioned site that tracks `main` until 0.1.0 (non-alpha).**
- Every page shows a banner: "walle is alpha; these docs track `main`. Latest release: `<tag>`" (or "no release yet"). The tag is read at build time from `git describe --tags --abbrev=0 --match 'v*'`.
- A tag push redeploys from `main`, so the banner and the changelog pick up the new release.
- `starlight-versions` is added when 0.1.0 ships, archiving that version.
- Alternative: archive a version per alpha tag now. That is noise while alphas change config weekly.
- Touches: Tasks 3, 7.

**D4. Config reference generated from code. Recommended: `schemars` 1.x (maintained: 1.2.3, 2026-10, about 276M downloads) derives `JsonSchema` on every config struct.**
- A bless test writes two committed files:
  - `site/public/schema/walle.schema.json`, a JSON Schema that editors can use through `# yaml-language-server: $schema=…`;
  - `site/src/content/docs/reference/configuration.md`, rendered from that schema by a small Rust renderer.
- The test fails when either is stale, as `openapi_json_is_current` does.
- schemars reads serde's attributes (`default`, `rename_all`, `deny_unknown_fields`, `tag`) and the existing doc comments. Fields with `deserialize_with` get `#[schemars(with = "String")]` plus a format note.
- `SinkConfig.config` (a `serde_json::Value`) becomes an `if kind == "<k>" then config: <that sink's schema>` per registered sink kind. So the schema validates sink configs too, and the reference gets one section per sink.
- A test checks that the schema accepts every shipped example config. It uses the `jsonschema` crate (maintained, the common Rust JSON Schema validator), as a dev-dependency only.
- A renderer is about 150 lines of new code. The alternative is `@adobe/jsonschema2md` under bun, a second toolchain for a page whose structure we want to control, so the renderer is preferred.
- Touches: Task 1.

**D5. CLI reference generated from code. Recommended: a walker over `clap::Command` (clap's own stable API).**
- For each subcommand it writes a heading, the `about` text and `render_long_help()` in a code block, into `site/src/content/docs/reference/cli.md`, under the same bless test pattern.
- `clap-markdown` (0.1.5, last release 2025-05, one maintainer) was considered and rejected as less maintained than the 40 lines it replaces.
- `clap_mangen` (official, maintained) is deferred until packaging wants man pages.
- Touches: Task 2.

**D6. API reference. Recommended: `starlight-openapi` reading `../openapi.json` at build time.** No copy is made, so it cannot drift from the committed document, which `openapi_json_is_current` already guards. Touches: Task 4.

**D7. `HANDOFF.md` and `docs/superpowers/plans`. Recommended: keep both in place as internal design records, unpublished. Publish a short, curated "Design" section on the site instead.**
- The design section covers architecture, the internal log, delivery guarantees, exactly-once and retention. It is written for users and links to the records on GitHub for depth.
- Reasons:
  - The records are long working documents: 180 KB, agent instructions, "the owner", task ledgers.
  - Agents and sessions use their paths.
  - Moving them breaks links in history for no gain.
  - Publishing them verbatim would put unreviewed competitor commentary on the site (see A6).
- `HANDOFF.md` gets a three-line preface saying what it is: a design log, not user documentation. The first paragraph, which addresses an agent, stays as history.
- Alternative: move both to `docs/design/` and publish them. Not recommended.
- Touches: Tasks 6, 11.

**D8. README. Recommended: under 80 lines.** It covers a one-paragraph pitch, status, a 10-line compose quickstart, links to the site sections, the image pull command, a build-from-source note, license and third-party code. Every other section moves to the site. It keeps `## Third-party code` (vendored etl attribution) verbatim, because the release tarballs ship `README.md`. Touches: Task 6.

**D9. Changelog. Recommended: `git-cliff` (maintained, Rust, run via its Docker image) generates `CHANGELOG.md` from the conventional squash-commit subjects (`feat:`, `fix:`, `ci:`…).**
- `just changelog` regenerates the file. The release checklist runs it before tagging.
- The site's changelog page imports `CHANGELOG.md`.
- The CI check only asserts that the file parses and the page builds, not freshness, because unreleased entries would otherwise fail every PR.
- Alternative: a hand-kept Keep a Changelog file.
- Touches: Task 7.

**D10. Link checking. Recommended:**
- `starlight-links-validator` (build-time, internal links and anchors; same maintainer as D1's plugins) on every docs build;
- `lychee` (maintained, Rust; `lycheeverse/lychee-action`) in `--offline` mode on PRs over `site/dist`;
- a weekly scheduled full external check that opens no issue and only fails its own run.

External links never gate PRs. Touches: Task 7.

**D11. Pages deploy while private. Recommended: the deploy job is skipped with `if: ${{ !github.event.repository.private }}`.**
- The build job still runs and uploads the Pages artifact, so the workflow stays green and proves the build.
- A notice step says "repository is private: Pages deploy skipped".
- After the flip, the owner sets Settings → Pages → Source: GitHub Actions once. The workflow never configures Pages itself (no `actions/configure-pages` with `enablement: true`).
- Touches: Task 7.

**D12. Screenshots. Recommended: make them reproducible with a Playwright spec, `ui/e2e/screenshots.spec.ts`.**
- It runs only with `WALLE_SCREENSHOTS=1` (`just screenshots`), against the existing e2e stack.
- It writes light and dark shots at 1280 px and mobile at 375 px into `site/src/assets/screenshots/`.
- It adds backlog/discard states: a pipeline with `discard: old` over its `max_messages`, and a blocked backlog.
- Not in CI: pixels differ across machines, so CI only checks that every image referenced from the site exists (the build fails on a missing asset).
- Touches: Task 8.

## Image

**D13. Edge image workflow shape. Recommended: a new `edge.yml`. `release.yml`'s build path stays untouched, apart from adding the same signing and attestation steps.**
- `edge.yml` runs on main pushes, except docs-only pushes (`paths-ignore: site/**, docs/**, '**.md'`).
- It has a two-arch matrix: `ubuntu-24.04` and `ubuntu-24.04-arm`. Per arch it builds `--target runtime`, scans with grype (same policy), and pushes by digest with `provenance: mode=max` and `sbom: true`. A merge job tags `edge` and `sha-<7>` through `docker/metadata-action` (`type=edge,branch=main` and `type=sha,prefix=sha-`).
- Concurrency group `edge`, `cancel-in-progress: true`.
- About 50 lines duplicate `release.yml`. Each file names the other in a comment.
- Why not a shared reusable workflow: the release path has never run, and refactoring it before its first real tag adds risk with no test. Unify after the first alpha has shipped through both.
- Touches: Task 9.

**D14. arm64 for edge.**
- Recommended: native `ubuntu-24.04-arm`, which is free for public repos.
- While private, or if `vars.WALLE_ARM64_RUNNER == 'emulated'`, edge publishes **amd64 only** and logs a warning, instead of a 1 to 2 hour QEMU build on every push.
- Alternative: no edge image until public.
- Touches: Task 9.

**D15. Signing and attestations.**
- Recommended: on both `edge.yml` and `release.yml`'s `image` job, `actions/attest-build-provenance` and `actions/attest-sbom` (the SBOM from `anchore/sbom-action`, which is maintained). Also `cosign sign --yes <image>@<digest>`, keyless with GitHub OIDC (`sigstore/cosign-installer`).
- All three run only `if: ${{ !github.event.repository.private }}`:
  - Artifact attestations need a public repo on this plan.
  - Keyless signing writes the repo name and commit to the public Rekor log, which a private repo should not do.
- BuildKit's own provenance and SBOM stay on unconditionally.
- Permissions: `packages: write` on the push jobs only. `id-token: write` and `attestations: write` only on the merge/sign job.
- Docs show `cosign verify ghcr.io/walle-io/walle:edge --certificate-identity-regexp '^https://github.com/walle-io/walle/\.github/workflows/(edge|release)\.yml@' --certificate-oidc-issuer https://token.actions.githubusercontent.com` and `gh attestation verify oci://ghcr.io/walle-io/walle:edge -R walle-io/walle`.
- Touches: Task 9.

**D16. docker.yml on main pushes. Recommended: drop its `push: branches: [main]` trigger.** `edge.yml` now builds, scans and pushes on every main push. `docker.yml` keeps PRs, the weekly schedule (new CVEs) and dispatch, with its smoke, UI and compose checks. Edge runs the `--version` and `check` smoke on the amd64 leg before pushing. Touches: Task 9.

**Owner steps to make the package public** (documented in the site's install page, done by the owner only):
1. Org settings → Packages → allow public packages.
2. github.com/orgs/walle-io/packages/container/walle/settings → "Manage Actions access": confirm `walle-io/walle` has write. "Danger zone" → Change visibility → Public.

**Making a package public cannot be undone.** Until then, pulls need `docker login ghcr.io` with a token that has `read:packages`.

## Pre-publication audit (run 2026-11-30)

Scope: every commit reachable from any local ref (27 commits, including the six Dependabot PR heads) and the working tree at `674951b`. The remote holds `main` and `refs/pull/1..6/head`, all included.

**History rewritten after this audit (2026-11-30).** At the owner's request (D17), the coordinating session rewrote every commit's author and committer email to the GitHub noreply address and force-pushed `main`. Trees are unchanged and only the SHAs changed. `674951b` is now `a53b8cd`. Commit SHAs quoted in `HANDOFF.md` and in earlier plans name the old history and no longer resolve on `main`. They are left as they are: records, not links.

**A1. Secrets: none real.**
- gitleaks 8.28.0 (Docker, `git --log-opts=--all --redact`) reported 13 findings, all expected:
  - test-only NATS operator, account and user JWTs and `.creds`, and TLS keys under `crates/testkit/fixtures/nats/`, whose README says they are test-only;
  - OIDC test RSA keys under `crates/api/tests/fixtures/`;
  - the public demo API token in the README compose section, documented as a demo, with its hash the compose default;
  - golden test strings (`key_token_golden`, a CEL redaction test's `SECRET`);
  - two `idempotency_key` values in README examples.
- trufflehog 3.90.0 (Docker, `git file://`) found **0 verified** secrets. Its unverified hits are the same fixture keys, `postgres://user:pass@…` URLs in unit tests and the compose example (`walle:walle`, `postgres:postgres`), and a git commit SHA flagged as a GitHub token.
- The repo has no Actions secrets or variables, and no releases.
- Recommend:
  - `.gitleaks.toml` allowlisting exactly those fixture paths and the demo token;
  - a `secrets` CI job running gitleaks from its pinned Docker image (not `gitleaks-action`, which needs a paid license for organization accounts).
- No history rewrite needed. Task 10.

**A2. Personal information.**
- **Every non-Dependabot commit (21) had the owner's personal email address as author and committer.** Resolved on `main` by the D17 rewrite. **Not resolved on the PR refs:** after the force-push, `refs/pull/1..6/head` on GitHub still point at the six closed Dependabot commits (`74890b72` … `9bcf42f0`). Their ancestry is the old history, and `refs/pull/1/head` alone reaches 12 commits with the personal address. Those refs become public with the repo. Users cannot delete them: GitHub does not garbage-collect PR refs, and only GitHub Support can remove them. See D17.
- Older commits name the repo by its earlier path under the owner's personal GitHub account, in `Cargo.toml`, the Dockerfile label, `release.yml`, the README and HANDOFF. HEAD still has it only in two plan files (packaging plan and decisions). It is a public username, so this is harmless; leave it.
- No local filesystem paths, home directories or machine names were found anywhere in history.
- The bench sections name the dev machine model and Docker Desktop version. Harmless.
- The UI screenshots show only demo data (pipelines `orders`/`failing`, `127.0.0.1`, `token:operator`).
- The README's Dex demo users (`alice@example.com` / `bob@example.com`) are test-only and labelled.
- See D17.

**A3. Other organizations and unrelated projects: none.**
- The tree, every commit's content and every commit message were searched (case-insensitive) for the owner's other organizations' names and domains. Nothing matched.
- External projects named are the ones walle builds on or replaces: supabase/etl, Sequin, NATS, Kafka, Dex, Chainguard. Sequin is covered in A6.

**A4. License and notices: in order.**
- `LICENSE` is the full Apache-2.0 text. Its appendix placeholder line is part of the standard text.
- `Cargo.toml` says `license = "Apache-2.0"`.
- `supabase/etl` has no `NOTICE` file (checked through the GitHub API), so the vendored `text_codec.rs` needs only its existing header and the README's "Third-party code" section.
- Third-party notices are generated: cargo-about with an allow-list kept in sync with `deny.toml`, `ui/dist/THIRD-PARTY-LICENSES.txt`, and `licenses/C-LIBRARIES.md` for librdkafka, OpenSSL, zlib and zstd. All three ship in the image and the tarballs.
- Nit: `ui/package.json` has `"private": true` and no `license` field. Add `"license": "Apache-2.0"` there and to the new `site/package.json`. Task 11.

**A5. Repo hygiene missing:**
- `SECURITY.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`;
- issue templates (bug, feature) and a PR template;
- the repo description and topics (both empty);
- branch protection (not available while private).

Task 11 adds the files and lists the settings for the owner (D18, D19).

**A6. Design records: nothing secret. Two things to know before they are public.**
- **Agent working notes.** HANDOFF's first paragraph instructs an agent ("You are continuing a design conversation…"). The plans speak of "the owner", subagents, ledgers and `Co-Authored-By: Claude` commit trailers. `.gitignore` lists `.superpowers/` and `.dockerignore` lists `.claude`. Nothing sensitive; it shows the project is built with an AI agent. Recommend: keep as is, plus the D7 preface.
- **Competitor commentary.** HANDOFF's "Sequin problems to design against" and "Verification results" sections make claims about Sequin's team, activity ("effectively stalled") and README wording. They were accurate notes at the time, but they read as commentary once public.
  - Recommend: leave HANDOFF as a dated record.
  - Do not repeat those claims on the site. The site's FAQ gets a short factual "How does walle relate to Sequin?" entry: same problem space; walle's design differences (horizontal scaling, internal log, real DLQ), each linked to the concept page.
- Touches: Tasks 6, 11.

**A7. What else becomes public with the flip.** All Actions run logs and their artifacts (grype SARIF reports, Playwright traces, which use demo data only), the six closed Dependabot PRs, and every `refs/pull/*` ref. No workflow has ever used a secret besides `GITHUB_TOKEN`, which is masked and expires. Nothing to clean up.

### Decisions for the owner from the audit

**D17. Author email in history. Decided and done: rewritten.**
- The owner chose the rewrite. The coordinating session rewrote every commit to the noreply address and force-pushed `main` (now `e9006ce`). The repo's git config uses the noreply address for new commits. Still recommended before the flip: turn on GitHub's "Keep my email addresses private" and "Block command line pushes that expose my email".
- **Open item, decision needed before the flip.** The six closed Dependabot PR refs (`refs/pull/1..6/head`) still reach the old commits, so the personal address stays reachable through them (A2). Options:
  - (a) Recommended: ask GitHub Support to remove those PR refs, and purge cached views of the old commits, before making the repo public. This is the documented route for removing sensitive data from PR refs.
  - (b) Accept it. Anyone who fetches `refs/pull/*` sees the address.
  - (c) Re-create the repository from the rewritten history (new repo, push `main` only). This drops all PR refs, but it also drops Actions history, and it re-does the org/GHCR package link.
- Nothing further will be rewritten or deleted without the owner's explicit approval.

**D18. Branch protection after the flip.** Recommended: a ruleset on `main`:
- require a PR;
- require status checks `check`, `msrv`, `integration (15…19)`, `deny`, `ui`, `ui-e2e`, `docs`, `secrets`;
- require a linear history (matches squash-only);
- block force-pushes and deletion;
- allow only squash merges (repo setting: disable merge commits and rebase merges);
- require conversation resolution;
- the owner may bypass.

Not "require approvals" while there is a single maintainer. Also enable Dependabot alerts, secret scanning and push protection (free on public repos), and private vulnerability reporting (SECURITY.md points to it).

**D19. Description and topics.**
- Recommended description (the owner-approved tagline, identical to the README and to checklist step 7): "Postgres change data capture to webhooks, Kafka and NATS, with per-sink delivery guarantees, built to scale out (distributed mode is on the roadmap)"
- Topics: `cdc`, `change-data-capture`, `postgres`, `postgresql`, `logical-replication`, `rust`, `kafka`, `nats`, `webhooks`, `event-streaming`, `data-pipeline`.
- Homepage: `https://walle-io.github.io/walle/`.
- The owner sets these. The plan only writes them down.

**D20. Code of Conduct and security contact.**
- Recommended: Contributor Covenant 2.1 verbatim.
- Recommended reporting channel for both conduct and vulnerabilities: GitHub private vulnerability reporting (Security → Report a vulnerability), which publishes no personal address. Conduct reports also go through it, until the owner names a project email.
- Owner: confirm, or give a project contact address.
- Touches: Task 11.

## Execution record

- **Task 9.** D15's SBOM attestation uses `actions/attest@v4` in SBOM mode instead of `actions/attest-sbom`, which is deprecated. The SBOM it attests is the linux/amd64 image (`SYFT_PLATFORM`). cosign signs with `--recursive`, so the index and each platform image are signed. The first `edge` run URL is still to be recorded. `edge.yml` uses `cancel-in-progress: false` (final review): runs queue, so a published `sha-` tag is never left unsigned by a cancelled run.
- **Task 1.** No `preserve_order`: it would change the group-key bytes for JSON-valued keys, and serde_json features unify across the workspace. `crates/bin/walle/tests/serde_json_features.rs` pins serde_json's features to exactly `alloc`, `arbitrary_precision`, `default`, `raw_value` and `std`. The `jsonschema` dev-dependency was dropped because it enables `float_roundtrip`, and boon was not used (no release since 2025-01). This amends D4: config-schema validation moved to the site as `site/scripts/validate-config-schema.ts` with ajv 8.20 and yaml 2.9 (dev-only), and `crates/bin/walle/src/docs.rs` is compiled into the binary at about 570 lines (about 650 by the end of the plan) against D4's estimate of 150.
- **Task 3.** Exact pins: astro 7.4.13, starlight 0.43.2; bun 1.4.5.
- **Task 4.** starlight-openapi 0.27.1 accepted `openapi.json` as it is, so the Scalar fallback was not needed.
- **Task 5.** The README wrongly said `exactly_once` is Kafka-only; the site says Kafka and NATS.
- **Task 7.** The lychee arguments differ from the plan: `--index-files index.html` and a `--remap` of `file://…/site/dist/walle/` onto `site/dist/`, so the built site is checked as Pages serves it under `/walle/`. `pages.yml` deploys only from `main` or a `v*` tag of a public repository (its `skipped` job is the exact inverse, so every run ends green), and `docs-links.yml` skips while the repository is private.
- **Task 8.** The screenshot fixture uses `pipelines[].backlog`, not the plan's `limits`, and pins `HOSTNAME` to `walle-demo` for the walle it starts so the screenshots are reproducible.
- **Task 10.** `.gitleaks.toml` extends the default rules with three allowlists: the test-only NATS fixtures (`crates/testkit/fixtures/nats/`), the two OIDC test RSA keys, and four exact anchored values (the compose demo API token, the example `idempotency_key`, `key_token_golden` and the CEL redaction test's made-up `SECRET`). They are the audit's 13 history findings (A1); inline `gitleaks:allow` comments would not cover old commits.
- **Task 11.** D13's docs-only exclusion is now an ordered `paths` list in `edge.yml` instead of `paths-ignore`: `'**'`, `'!site/**'`, `'!docs/**'`, `'!**/*.md'`, then `'licenses/**'` and `'about.*'` re-included, because the third-party license inputs ship inside the image (`licenses/C-LIBRARIES.md` would otherwise be skipped as Markdown). On GitHub, the last matching pattern decides. The owner approved rewording the tagline: the README, the site's landing page, the D19 description below, the `walle` crate description and the CLI's `about` (so the generated CLI reference) no longer claim scale-out today, in line with the FAQ (only the API scales out; one active reader per source and one worker process per pipeline).
- **Docs redesign (owner request).** Amends D1: the site keeps Starlight and adds starlight-theme-black 0.7.2 (MIT, single maintainer, pinned exactly; walle's overrides wrap its components rather than copy them, so its code can be vendored if releases stop) and starlight-sidebar-topics 0.9.0 (MIT) for the Docs / Reference / Changelog topics, shown as header tabs. Geist and Geist Mono come from `@fontsource-variable/geist` and `@fontsource-variable/geist-mono` 5.3.0, bundled at build time; the theme's Astro Fonts API download is removed, so builds still need no network. The accent is cobalt `#3048c8` (`#7c8dff` on dark), matching the product UI, and is kept for links, the active state and focus rings. The alpha banner (D3) became a status pill beside the site title, still fed by `WALLE_RELEASE`. Below 50rem the sidebar is Starlight's stock popover rather than the theme's drawer, which listed only one level of links and dropped the API's tag groups. `src/styles/walle.css` turns off Biome's `noDescendingSpecificity`: it overrides third-party markup grouped by page region, where source order does not follow specificity. A post-build check, `site/scripts/check-offline-fonts.ts`, fails the build if the output references a remote font host or the Astro Fonts API ran. On a theme or Starlight bump, recheck the mobile popover and the 50–64rem layout.
- **Still to record (coordinator).** The URLs of the first live runs of `edge.yml`, `pages.yml` and `docs-links.yml`.

### Publication checklist

Owner steps, in order. Nothing here has been run by the implementing sessions; the `gh` commands are recommendations to check before use.

1. **Before the flip: PR refs and cached commits (D17 (a)).** Ask GitHub Support (<https://support.github.com/request>) to remove `refs/pull/1/head` … `refs/pull/6/head` from `walle-io/walle`, because they still reach the pre-rewrite commits with the old email, and to purge cached views of those old commits. **Wait for their confirmation before going further.** Check afterwards: `git ls-remote https://github.com/walle-io/walle 'refs/pull/*'` lists nothing.
2. **Land plan 11.** Squash-merge this branch onto `main`. Then run `just changelog` on `main` and commit the result (`docs: regenerate changelog`), because `CHANGELOG.md` currently lists this branch's per-task commits, whose SHAs the squash removes.
3. **Account email privacy.** At <https://github.com/settings/emails>, turn on "Keep my email addresses private" and "Block command line pushes that expose my email" (D17).
4. **Make the repository public.** `gh repo edit walle-io/walle --visibility public --accept-visibility-change-consequences`. A7 lists what becomes public with it.
5. **Security features, right after the flip.** SECURITY.md and the Code of Conduct must have a working reporting channel from the moment the repository is public, so do this immediately after step 4. Enable private vulnerability reporting, secret scanning, push protection and Dependabot alerts (SECURITY.md and the Code of Conduct point to the first):
   ```bash
   gh api -X PATCH repos/walle-io/walle --input - <<'JSON'
   { "security_and_analysis": { "secret_scanning": { "status": "enabled" }, "secret_scanning_push_protection": { "status": "enabled" } } }
   JSON
   gh api -X PUT repos/walle-io/walle/vulnerability-alerts
   gh api -X PUT repos/walle-io/walle/private-vulnerability-reporting
   ```
6. **Pages.** Settings → Pages → Source: **GitHub Actions** (or `gh api -X POST repos/walle-io/walle/pages -f build_type=workflow`), then re-run `pages.yml` (`gh workflow run pages.yml --ref main`). Then check the `github-pages` environment's deployment branch and tag rules (Settings → Environments → github-pages): they must allow `main` **and** `v*` tags, or tag deploys are rejected. First show the current policy:
   ```bash
   gh api repos/walle-io/walle/environments/github-pages --jq .deployment_branch_policy
   ```
   Adding policies by `POST` fails with 422 unless the environment uses **custom** branch policies. If it does not, switch in Settings → Environments → github-pages (Deployment branches and tags → Selected branches and tags), or with a `PUT` on the environment (`gh api -X PUT repos/walle-io/walle/environments/github-pages` with `deployment_branch_policy` set to `{"protected_branches": false, "custom_branch_policies": true}`). Note that `PUT` replaces the environment's protection rules (reviewers, wait timer), so include any you want to keep. Then list and add the `main` and `v*` (type tag) policies:
   ```bash
   gh api repos/walle-io/walle/environments/github-pages/deployment-branch-policies
   gh api -X POST repos/walle-io/walle/environments/github-pages/deployment-branch-policies -f name='main' -f type=branch
   gh api -X POST repos/walle-io/walle/environments/github-pages/deployment-branch-policies -f name='v*' -f type=tag
   ```
   The site should then answer at <https://walle-io.github.io/walle/>.
7. **Description, topics and homepage (D19).** The description uses the owner-approved tagline (see the owner wording decision below):
   ```bash
   gh repo edit walle-io/walle \
     --description "Postgres change data capture to webhooks, Kafka and NATS, with per-sink delivery guarantees, built to scale out (distributed mode is on the roadmap)" \
     --homepage "https://walle-io.github.io/walle/" \
     --add-topic cdc,change-data-capture,postgres,postgresql,logical-replication,rust,kafka,nats,webhooks,event-streaming,data-pipeline
   ```
8. **Merge settings and the ruleset (D18).** Squash only, with the PR title as the commit title (it feeds git-cliff):
   ```bash
   gh repo edit walle-io/walle --enable-squash-merge --enable-merge-commit=false --enable-rebase-merge=false --delete-branch-on-merge
   gh api -X PATCH repos/walle-io/walle -f squash_merge_commit_title=PR_TITLE -f squash_merge_commit_message=PR_BODY
   ```
   The ruleset on the default branch, with the required checks named as `ci.yml`'s jobs report them (`integration` is a matrix over Postgres 15 to 19). The owner bypasses through the repository admin role (`actor_id` 5); no approvals are required while there is a single maintainer:
   ```bash
   gh api -X POST repos/walle-io/walle/rulesets --input - <<'JSON'
   {
     "name": "main",
     "target": "branch",
     "enforcement": "active",
     "conditions": { "ref_name": { "include": ["~DEFAULT_BRANCH"], "exclude": [] } },
     "bypass_actors": [ { "actor_id": 5, "actor_type": "RepositoryRole", "bypass_mode": "always" } ],
     "rules": [
       { "type": "deletion" },
       { "type": "non_fast_forward" },
       { "type": "required_linear_history" },
       { "type": "pull_request", "parameters": {
           "required_approving_review_count": 0,
           "dismiss_stale_reviews_on_push": false,
           "require_code_owner_review": false,
           "require_last_push_approval": false,
           "required_review_thread_resolution": true,
           "allowed_merge_methods": ["squash"] } },
       { "type": "required_status_checks", "parameters": {
           "strict_required_status_checks_policy": false,
           "required_status_checks": [
             { "context": "check" }, { "context": "msrv" },
             { "context": "integration (15)" }, { "context": "integration (16)" },
             { "context": "integration (17)" }, { "context": "integration (18)" },
             { "context": "integration (19)" },
             { "context": "deny" }, { "context": "ui" }, { "context": "ui-e2e" },
             { "context": "docs" }, { "context": "secrets" } ] } }
     ]
   }
   JSON
   ```
   If a job in `ci.yml` is renamed or the Postgres matrix changes, update the required checks with it, or PRs wait forever for a check that never reports.
9. **The package.** Org settings → Packages → allow public packages; then make the `walle` package public, as "Owner steps to make the package public" above describes. **This cannot be undone.**
10. **Re-run `edge.yml`** (`gh workflow run edge.yml --ref main`) to get the arm64 leg, the attestations and the cosign signature, which run only on a public repository (D14, D15). Check:
    ```bash
    cosign verify ghcr.io/walle-io/walle:edge \
      --certificate-identity-regexp '^https://github.com/walle-io/walle/\.github/workflows/(edge|release)\.yml@' \
      --certificate-oidc-issuer https://token.actions.githubusercontent.com
    gh attestation verify oci://ghcr.io/walle-io/walle:edge -R walle-io/walle
    docker manifest inspect ghcr.io/walle-io/walle:edge   # lists linux/amd64 and linux/arm64
    ```

**Owner wording decision: done.** The README tagline said "horizontally scalable change data capture", while the FAQ and the Kubernetes page say that readers and workers run once per source or pipeline and only the API scales out. The owner approved a rewording, and Task 11 applied it to the README, the site's landing page, the crate description, the CLI's `about` and the D19 description above: "Postgres change data capture to webhooks, Kafka and NATS, with per-sink delivery guarantees, built to scale out (distributed mode is on the roadmap)".

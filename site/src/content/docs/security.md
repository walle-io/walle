---
title: Security
description: walle's threat model in short, what protects each listener, what is redacted, and how to report a vulnerability.
---

walle holds credentials for your databases and sinks and can read every row it streams, so it is
built to keep those out of logs, API answers and the browser. This page summarizes what protects
what; each section links to the details.

## Reporting a vulnerability

Report vulnerabilities privately through GitHub's private vulnerability reporting (the
repository's **Security** tab → **Report a vulnerability**), not in a public issue. The policy is
in [`SECURITY.md`](https://github.com/walle-io/walle/blob/main/SECURITY.md).

## The two listeners

- **The admin listener** (`/livez`, `/readyz`, `/metrics`, default port `9464`) has **no
  authentication**. Keep it on the cluster network, never behind an Ingress or a public Service
  (see [Ports and probes](/walle/deployment/docker/#ports-and-probes)).
- **The management API and web UI** (default `127.0.0.1:8464`) authenticate every request.
  Auth `none` is accepted only on a loopback address; on any other address walle refuses to start
  without `tokens` or `proxy` (see [Enabling](/walle/operations/api-and-tokens/#enabling)).
  Unauthenticated callers get `401` on every path, unknown ones included, so routes cannot be
  enumerated without a credential.

## Who can do what

- **Tokens** are static bearer tokens. The config holds only their Argon2id hash, ideally through
  the environment; an unknown token id costs the same verification as a known one, so timing does
  not reveal which ids exist (see [Tokens](/walle/operations/api-and-tokens/#tokens)).
- **A reverse proxy** can authenticate users and pass the identity in headers, which walle
  believes only from peers in `trusted_cidrs` (see [`proxy`](/walle/operations/api-and-tokens/#proxy)).
- **OIDC** signs users in to the web UI with the authorization code flow, PKCE `S256`, `state`
  and `nonce`; walle checks the ID token's signature, issuer, audience, expiry and nonce, and
  refuses users whose groups map to no role (see [OIDC sign-in](/walle/operations/oidc/)).
- **Roles**: `viewer` reads status, `operator` also changes things (DLQ actions, backfills, pause
  and resume), `admin` also reads the audit log. **Row data** is behind a separate permission,
  `data:read`, that no role implies (see [Roles](/walle/operations/api-and-tokens/#roles-and-dataread)).
- **Audit**: every mutation through the API, and every sign-in and sign-out, is recorded in the
  system DB before it runs; if that record cannot be written, the change is refused (see
  [Audit](/walle/operations/api-and-tokens/#audit)). A replay's keys are not recorded, only their number,
  but a value typed in the place of a pipeline's name is kept, cut to 32 characters (see
  [Replay](/walle/operations/replay/#by-command-line-api-or-web-ui)).
- **Rate limits** cap mutations per principal and authentication failures per peer IP (see
  [Rate limits](/walle/operations/api-and-tokens/#rate-limits)).

## Browsers

- **Sessions** are server-side, in the system DB. The cookie is encrypted, `HttpOnly`,
  `SameSite=Strict`, and `Secure` by an automatic rule: without OIDC, on with TLS or on a
  non-loopback listener; with OIDC, on unless `redirect_url` is plain `http://` on a loopback host
  (see [Cookies](/walle/operations/web-ui/#sessions-cookies-and-csrf)). A role is recomputed on every request, so a config change applies at once.
- **CSRF** has three layers: `SameSite=Strict`, the browser checks (a JSON content type and the
  request's own `Origin` on every `POST`), and a per-session token in the `x-walle-csrf` header.
- **DNS rebinding and cross-site forms**: with auth `none`, the `Host` must be a loopback name.
- **Content Security Policy**: the UI sends a strict CSP (`default-src 'none'`, scripts and styles
  from its own origin only, no framing) and has no inline scripts.

See [Sessions, cookies and CSRF](/walle/operations/web-ui/#sessions-cookies-and-csrf) and
[Browsers, CORS and TLS](/walle/operations/api-and-tokens/#browsers-cors-and-tls).

## TLS

- **The API** can serve TLS itself with [`api.tls`](/walle/reference/configuration/#apitls); a
  reverse proxy that terminates TLS stays the recommended deployment.
- **Postgres**: with `sslmode=require` or a `verify-*` mode, `sslrootcert` is mandatory and the
  replication connection verifies the server, hostname included; `prefer` streams without TLS
  (see [Connection URLs and TLS](/walle/sources/postgres/#connection-urls-and-tls)).
- **Kafka and NATS** sinks take their own TLS and authentication settings (see
  [Kafka](/walle/sinks/kafka/#config) and [NATS](/walle/sinks/nats/#config)).
- **SQS and SNS** talk to AWS over HTTPS (rustls) and sign with the AWS credential chain; walle's
  config never holds access keys. **Redis** takes `rediss://` and a `tls` block with a private CA
  and client certificate (see [Redis](/walle/sinks/redis/#config)).

## Sink credentials and permissions

Give each sink the least it needs, and keep keys out of walle's config:

- **SQS**: `sqs:SendMessage` on the queue (it covers `SendMessageBatch`), plus
  `sqs:GetQueueAttributes` if you run `walle check --connect`. **SNS**: `sns:Publish` on the topic,
  plus `sns:GetTopicAttributes` for the check. For a queue or topic encrypted with a customer
  managed KMS key, also `kms:GenerateDataKey` and `kms:Decrypt` on the key. walle never creates,
  alters or purges a queue or topic, so it needs nothing else (see
  [SQS: IAM permissions](/walle/sinks/sqs/#iam-permissions)).
- **AWS credentials** come from the SDK's default chain (environment, profile, SSO,
  `credential_process`, web identity, EKS Pod Identity, ECS and EC2 credentials), optionally
  followed by `auth.assume_role`. Prefer a role attached to the workload: IRSA or Pod Identity on
  Kubernetes (see [Helm](/walle/deployment/helm/#cloud-identities-irsa-and-pod-identity)). There is
  no access-key field. `assume_role.external_id` is a secret: use `${ENV}`.
- **Redis**: an ACL user limited to `+xadd` on the stream keys (plus `+waitaof` with `wait_aof` and
  `+cluster|slots` with `cluster: true`, `+select` with a non-zero `/db` in the URL; see
  [Redis: ACL permissions](/walle/sinks/redis/#acl-permissions)), with the password in
  `auth.password` as `${ENV}`.

## What is redacted

- **Logs and errors**: an interpolated `${ENV}` value is shown as its reference in config, build
  and connection errors, and every log line is masked the same way. Passwords are never printed by
  `walle check`. A value under 8 characters is masked only where it is a whole token (see
  [Run it](/walle/getting-started/installation/#run-it)).
- **Sink secrets** (`auth.password`, `assume_role.external_id`, credentials inside a Redis URL or
  an SQS or SNS endpoint) never appear in `Debug` output, errors or logs.
- **The API** never returns a secret: sink config, connection strings and passwords, tokens and
  their hashes. A pipeline's `filter` and `route` are served as written, with `${ENV}` references
  uninterpolated; text written literally into an expression is visible to every viewer, so put
  secrets in `${ENV}`.
- **Row data** (DLQ payloads, keys, full sink errors, backfill filters and the live tail) is left
  out without `data:read`, and the `x-walle-redacted` header names what was left out.
- **The session key** is never logged or returned, and the CSRF header's value is never logged.

**Not redacted:** spans exported over OTLP do not pass through the log masking, and can carry
error text that quotes an interpolated value. Send traces only to a collector you trust (see
[Known limitations](/walle/limitations/#running-walle)).

## The image

The container image has no shell, runs as the non-root user `65532`, and works with a read-only
root filesystem. Once the repository is public, images are signed with cosign and carry build
provenance and SBOM attestations (see [Verifying the image](/walle/deployment/docker/#verifying-the-image)).

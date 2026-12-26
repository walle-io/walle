---
title: API and tokens
description: The management API, its authentication methods, tokens, roles, endpoints, pause, live tail, audit and limits.
sidebar:
  order: 2
---

The management API is an HTTP API under `/api/v1` for the status and operations of a deployment: instances, sources,
pipelines, the dead-letter queue, backfills, replays, schemas, pause and resume, a live tail of a
pipeline's changes, and an audit log of every change made through it. It does what `walle dlq`,
`walle backfill` and `walle replay` do, from anywhere that reaches the listener, with authentication, roles and an
audit trail. Configuration stays in the YAML: sources and pipelines are read-only resources
(`"managed_by": "yaml"`), named by their YAML ids. Every process serving the API reads the
system DB only; it never connects to a source, and it never returns a secret (sink config,
connection strings and passwords, tokens and their hashes). A pipeline's `filter` and `route`
are served as written: a `${ENV}` in them stays a reference, and its value is never shown, nor
quoted by a config or compile error, nor by an evaluation error (one in a log, `walle dlq` or the
API names only its kind and the types involved, such as `cel: unsupported operator add (string,
int)`). What a route expression returns is delivered, though: a value in a header value is sent
and never quoted, but one in a topic, path or header name can appear in the sink's own errors.
Other text you write into an expression literally, such as a token pasted into a `route.headers`
string, is served to every viewer; put secrets in `${ENV}`.

The contract is [`openapi.json`](https://github.com/walle-io/walle/blob/main/openapi.json) (OpenAPI 3.1) at the repository root, also served
at `GET /api/v1/openapi.json`; the [API reference](/walle/reference/api/) on this site is rendered from it. Errors are `application/problem+json` (RFC 9457: `type`, `title`,
`status`, `detail`, `request_id`), with status `400`, `401`, `403`, `404`, `409`, `413`, `415`,
`429`, `503` or `500`. Every response carries an `x-request-id` (a client's own id is kept when it
is at most 64 printable ASCII characters).

## Enabling

The listener starts when the config has an `api` section and the process runs the `api` role
(`--roles=all`, the default, or a list holding `api`). `api: {}` is a complete section: it listens
on `127.0.0.1:8464` with auth `none`, where every caller is an admin with `data:read`. `none` is
accepted only on a loopback address, so `walle check` and the start refuse `0.0.0.0` or `::`
with it; anywhere else, configure `tokens` or `proxy`. `WALLE_API_AUTH` (comma-separated, for
example `tokens,proxy`) overrides `api.auth.methods` when set and non-empty.

`--roles=api` alone runs only the API: it still applies (or, under `verify`, checks) the system-DB
migrations and keeps its instance heartbeat, so API-only processes can run apart from the readers
and workers. The API has its own pool of `system_db_pool.api` connections (default
`log.partitions + 4`: one tail reader per partition of each source being tailed, besides the
heartbeat, the rate sampler and audit writes), and its own log `LISTEN` and notifier connections (see the pool accounting under
[Tuning](/walle/operations/tuning/)). The image
exposes `8464` next to the admin port `9464`; publish it only with authentication configured.

```sh
walle --config walle.yaml                                       # with `api: {}` in walle.yaml
curl -s http://127.0.0.1:8464/api/v1/me                         # who the API thinks you are
curl -s http://127.0.0.1:8464/api/v1/pipelines
```

## The `api` section

Every key, with the defaults except where marked as an example. Unknown keys are refused. The
[configuration reference](/walle/reference/configuration/#api) describes each one.

```yaml
api:
  listen: "127.0.0.1:8464" # auth none needs a loopback address
  auth:
    methods: [ tokens, proxy, oidc ] # example; default [none]. none must be alone
    tokens: # example entry; `walle token create` prints one
      - id: ci-bot
        hash: "${WALLE_API_TOKEN_CI_BOT}"
        role: operator
        permissions: []
    proxy: # example; required with method proxy
      trusted_cidrs: [ "10.0.0.0/8", "fd00::/8" ] # the proxy's addresses; required, non-empty
      user_header: x-forwarded-user
      groups_header: x-forwarded-groups # null: no groups
      groups_separator: ","
      allow_any_peer: false # true lets trusted_cidrs hold 0.0.0.0/0 and ::/0
    group_roles: # example
      walle-admins: admin
      walle-ops: operator
      walle-view: viewer
    group_permissions: # example
      walle-data: [ "data:read" ]
    oidc: # example; required with method oidc (needs api.session)
      issuer: https://idp.example/realms/walle # https, or http on loopback (or allow_http)
      client_id: walle
      client_secret: "${WALLE_OIDC_CLIENT_SECRET}" # omit for a public client
      redirect_url: https://walle.example/auth/callback # the path must be /auth/callback
      scopes: [ groups ] # on top of openid profile email, always sent
      groups_claim: groups # an array of strings or one string
      username_claim: email # falls back to preferred_username, then sub
      userinfo: false # true: also read the userinfo endpoint
      id_token_algs: [ RS256, ES256 ]
      post_logout_redirect_url: https://walle.example/signed-out # default <redirect_url origin>/signed-out
      refresh_interval: 1h # discovery and signing keys; at least 1m
      allow_http: false
      display_name: Single sign-on # the sign-in button
  # session: { key, idle_timeout, max_age, cookie_secure }   # required by oidc and the UI's token
  #                                     # sign-in; not shown here so that no key is copy-pasted: see
  #                                     # "Sessions, cookies and CSRF" below
  ui:
    enabled: true # false: every path outside /api/v1 and /auth is a 404
    token_sign_in: true # the sign-in page's "paste a token" form (method tokens)
    proxy_logout_url: null # example: https://sso.example/oauth2/sign_out (method proxy)
  cors:
    allowed_origins: [ "https://console.example" ] # example; default [] (no CORS). "*" is refused
  rate_limit:
    mutations_per_minute: 60 # per principal
    mutation_burst: 10 # per principal
    auth_failures_per_minute: 10 # per peer IP
  tail:
    max_streams: 8 # open live tail streams per process
    max_duration: 1h # a stream closes after this long
    buffer: 1024 # changes queued per stream before a slow client lags
  audit:
    retention: 90d # at least 1d; pruned hourly
  tls: # example; default off
    cert_file: /etc/walle/api.crt
    key_file: /etc/walle/api.key
```

## Authentication

`api.auth.methods` is tried in order; the first method that recognizes the caller wins. A method
that recognizes a credential and refuses it ends the request with `401` (a bad token is never
retried as another identity), and a request no method recognizes gets `401` with
`WWW-Authenticate: Bearer realm="walle"`. Unauthenticated callers get `401` on every path,
unknown ones included: a `404` only goes to callers who authenticated, so the routes cannot be
enumerated without a credential.

### `none`

No credential; every caller is `anonymous`, an admin with `data:read`. Loopback only, for a
laptop or a sidecar.

### `tokens`

Static bearer tokens, `Authorization: Bearer walle.<id>.<secret>`. Make each one
with [`walle token create`](/walle/reference/cli/#walle-token-create), which prints the token
once and the config entry holding only its Argon2id hash:

```sh
walle token create --id ci-bot --role operator     # --data-read also grants data:read
# token: walle.ci-bot.…            (shown once; store it in your secret manager)
# config:
#   - { id: "ci-bot", hash: "$argon2id$v=19$…", role: operator, permissions: [] }
```

Put the entry under `api.auth.tokens`, with the hash through the environment
(`hash: "${WALLE_API_TOKEN_CI_BOT}"`) so the file holds no hash. To revoke a token, remove its
entry and restart. The `<id>` picks the one hash to verify; an unknown id still costs one
verification against a dummy hash, so timing does not tell which ids exist. That parity
assumes the default Argon2 cost, which `walle token create` uses: a hash made elsewhere with
other parameters makes its id distinguishable by timing. A verified token is cached for 5
minutes, so steady traffic pays the Argon2 cost (a few tens of milliseconds) once per token
per 5 minutes, and at most one verification per CPU runs at a time.

### `proxy`

A reverse proxy in front of walle authenticates the user (OIDC, SSO, mTLS) and
passes the identity in headers: the user in `user_header`, the groups in `groups_header`,
split on `groups_separator` (at most 64 groups are kept). The headers are believed only when
the direct TCP peer, never `X-Forwarded-For`, is inside `trusted_cidrs`; a request carrying the
user header from any other peer is refused with `401` and a warning, since it means a
misrouted deployment or a forged identity. A user's role is the highest one its groups map to
in `group_roles`, and its permissions are the union of `group_permissions`; a user whose groups
map to no role is authenticated but gets `403` everywhere.

A proxy example (nginx with an `auth_request` service such as an OIDC proxy; methods `[proxy]`):

```nginx
location /api/ {
    auth_request /oauth2/auth;
    auth_request_set $user   $upstream_http_x_auth_request_user;
    auth_request_set $groups $upstream_http_x_auth_request_groups;
    proxy_set_header X-Forwarded-User   $user;     # set, never passed through from the client
    proxy_set_header X-Forwarded-Groups $groups;
    proxy_set_header Host $host;                   # keep the browser's Host (see "Browsers")
    proxy_pass http://walle:8464;
}
```

```yaml
api:
  listen: "0.0.0.0:8464"
  auth:
    methods: [ proxy ]
    proxy:
      trusted_cidrs: [ "10.0.3.7/32" ] # the proxy's own address
    group_roles:
      platform: operator
      sre: admin
```

Notes on `proxy`:

- The proxy must overwrite both headers on every request. Anyone who can reach the listener from
  inside `trusted_cidrs` can claim any identity, so list the proxy's addresses only and keep
  walle's port unreachable from elsewhere.
- Peers are compared as IPv4 when they arrive IPv4-mapped (`::ffff:10.1.2.3` matches
  `10.0.0.0/8`), and `::ffff:…` entries are refused (write the IPv4 form). The same
  normalization means `::/0` does not cover IPv4 peers: with `allow_any_peer: true`, a catch-all
  needs both `0.0.0.0/0` and `::/0`.
- The authentication-failure budget (10 per minute) is per peer IP, so behind a proxy (or any
  load balancer or ingress) every client shares that hop's budget: a client who keeps failing can
  make the others get `429`. This matters with `[tokens, proxy]`, where token failures through
  the proxy count against it.
- With `[tokens, proxy]`, an `Authorization` header that is not a walle token is refused rather
  than passed on to `proxy`, so a proxy that uses Basic authentication must not forward its
  `Authorization` header.

### `oidc`

Sign-in in the browser against an OpenID Connect provider, into a server-side
session (needs `api.session`). It is for the [web UI](/walle/operations/web-ui/); automation keeps using
tokens. See [OIDC sign-in](/walle/operations/oidc/). A session also authenticates the API calls the UI
makes, and the UI's token sign-in creates the same kind of session. Unsafe requests
authenticated by a session cookie also need the `x-walle-csrf` header (see
[Sessions, cookies and CSRF](/walle/operations/web-ui/#sessions-cookies-and-csrf)); bearer tokens and proxy headers do
not.

## Roles and `data:read`

Three roles, each including the ones below it: `viewer` reads status, `operator` also changes
things (DLQ actions, backfills, replays, pause and resume), `admin` also reads the audit log. Row data is
behind a separate permission, `data:read`, that no role implies, admin included: it is granted per
token (`permissions: ["data:read"]`, or `walle token create --data-read`) or per group
(`group_permissions`). Row data means DLQ `change` payloads, group keys (they come from primary
keys, which can be emails), the full `last_error` text (sink errors can quote row values),
backfill `filter`s (SQL that can quote row values), the keys a backfill gave up on and the bounds of
its key ranges (key values), a replay's `keys`, and the live tail.

Without `data:read`, DLQ reads leave out `last_error`, `key` and `change` and name the fields left
out in the `x-walle-redacted` response header (`last_error,key,change`; `key` for tombstones).
`error_kind` (`retryable`, `fatal`, `transform`, or `unknown` for entries that never failed or
predate this release) and `error_status` (the sink's status, such as the webhook's HTTP status)
are always shown, so a viewer can still triage. Backfill responses leave out `filter`, the given-up keys
(`gave_up.recent_keys`) and the bounds of each key range (`ranges[].lo`, `ranges[].hi`), which are
row data (the counts stay), the same way
(`x-walle-redacted: filter,gave_up.recent_keys,ranges.lo,ranges.hi`); the audit log, which only admins read, keeps it.
Replay responses leave out `keys` (`x-walle-redacted: keys`) and keep `key_count`. A replay's error is
always shown: why a change failed is walle's own text, which quotes no sink, no function and no row. Only
an error at the start of a run can quote the message of a function's import or of the sink's setup, and
that run has read no change yet. The audit log keeps only how
many keys were given and their table. What is typed as a pipeline or replay that does not exist stays in the
audit record's `resource`, cut to 32 characters, so do not put a key there. `GET /api/v1/me` shows the caller's role and
permissions.

## Endpoints

All under `/api/v1`; V = viewer, O = operator, A = admin, D = `data:read` also needed.
Each operation's parameters and responses are in the [API reference](/walle/reference/api/).

| Route                                          | Needs              | What                                                                                                                                                                                                                                             |
| ---------------------------------------------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `GET /me`                                      | V                  | the caller: subject, kind, role, permissions, groups                                                                                                                                                                                             |
| `GET /openapi.json`                            | V                  | the OpenAPI document                                                                                                                                                                                                                             |
| `GET /instances`                               | V                  | every process with a heartbeat: version, roles, readiness, staleness, config digest and whether it matches this instance's                                                                                                                       |
| `GET /sources`, `GET /sources/{source}`        | V                  | sources with readiness, slot statistics and change rates                                                                                                                                                                                         |
| `GET /sources/{source}/schemas?table=`         | V                  | the registered schema versions of the source's tables                                                                                                                                                                                            |
| `GET /pipelines`, `GET /pipelines/{pipeline}`  | V                  | pipelines with their sink (kind and delivery only), transform, state (`running`, `paused`, `degraded`, `stopped`), log lag, parked usage, rates and pause state                                                                                  |
| `GET /log`                                     | V                  | the internal log: partitions, size, who blocks appends, orphaned groups, see [Retention](/walle/concepts/retention/)                                                                                                                             |
| `GET /pipelines/{pipeline}/discards`           | V                  | ranges the pipeline gave up under `discard: old`: `after` (the last `seq`), `limit` (default 100, at most 500)                                                                                                                                   |
| `GET /pipelines/{pipeline}/dlq`                | V (D for row data) | parked changes: `status`, `partition`, `limit` (default 50, at most 1,000), `after` (the last id of the previous page)                                                                                                                           |
| `GET /pipelines/{pipeline}/dlq/{id}`           | V (D for row data) | one parked change                                                                                                                                                                                                                                |
| `GET /pipelines/{pipeline}/dlq/tombstones`     | V (D for keys)     | what left the pipeline undelivered                                                                                                                                                                                                               |
| `POST /pipelines/{pipeline}/dlq/retry`         | O                  | `{"ids": [12, 15]}` or `{"all_dead": true}`; with `exhausted: skip` the response carries the out-of-order warning                                                                                                                                |
| `POST /pipelines/{pipeline}/dlq/skip`          | O                  | `{"ids": [12]}`                                                                                                                                                                                                                                  |
| `POST /pipelines/{pipeline}/dlq/discard`       | O                  | `{"ids": [...]}`, `{"all_dead": true}` or `{"all": true, "confirm": true}`                                                                                                                                                                       |
| `POST /pipelines/{pipeline}/pause`, `…/resume` | O                  | `{"reason": "..."}` (optional), see below                                                                                                                                                                                                        |
| `GET /backfills`, `GET /backfills/{id}`        | V (D for row data) | backfills, filtered by `source` and `state`                                                                                                                                                                                                      |
| `POST /backfills`                              | O                  | `{"source": "main", "tables": ["public.orders"], "filter": "...", "pipelines": [...], "parallelism": 4}`; `201` with one backfill per table                                                                                                      |
| `POST /backfills/{id}/cancel`                  | O                  | cancel a pending or running backfill                                                                                                                                                                                                             |
| `POST /pipelines/{pipeline}/replays`           | O                  | start a [replay](/walle/operations/replay/): `{"since": "...", "until": "...", "tables": [...], "keys": [...], "target": "...", "rate": 100}`, or `ranges` in place of the times; `201`. With `"dry_run": true` only what it would replay; `200` |
| `GET /replays`, `GET /replays/{id}`            | V (D for row data) | replays, newest first, filtered by `pipeline` and `state`                                                                                                                                                                                        |
| `POST /replays/{id}/cancel`                    | O                  | cancel a pending or running replay; `200` also when it was cancelled already                                                                                                                                                                     |
| `GET /pipelines/{pipeline}/tail`               | V + D              | the live tail (Server-Sent Events), see below                                                                                                                                                                                                    |
| `GET /audit`                                   | A                  | the audit log, see below                                                                                                                                                                                                                         |

The operations share their code with `walle dlq`, `walle backfill` and `walle replay` and behave the same: a
backfill request only records intent, which the source's reader picks up within its poll interval.
A `POST` must send `Content-Type: application/json` (`415` otherwise), even with an empty body
(`{}`). Request bodies are capped at 64 KiB (`413`) and requests other than the tail time out
after 30 s (`503`).

```sh
TOKEN=walle.ci-bot.…
curl -s -H "authorization: Bearer $TOKEN" http://walle:8464/api/v1/pipelines/users-to-hook
curl -s -H "authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"ids": [12, 15]}' http://walle:8464/api/v1/pipelines/users-to-hook/dlq/retry
```

## Pausing a pipeline

```sh
curl -X POST -H 'content-type: application/json' -d '{"reason": "sink maintenance"}' \
  http://127.0.0.1:8464/api/v1/pipelines/users-to-hook/pause
curl -X POST -H 'content-type: application/json' -d '{}' \
  http://127.0.0.1:8464/api/v1/pipelines/users-to-hook/resume
```

A pause stops the pipeline's workers only. Its reader keeps streaming into walle's log, so the
replication slot keeps advancing, the source's WAL does not grow and nothing changes in the
source. A batch in flight finishes and commits first (under `exactly_once` the pause falls between
sink transactions); then the workers read, deliver and redeliver nothing, parked redelivery
included, and stay ready. The resume delivers everything that arrived meanwhile, in order, once.
The pause is a row in the system DB's `walle.pipeline_controls`, so it holds across restarts and
for every instance: each process listens for changes (`NOTIFY walle_control`) and also re-reads
every 4 s, so a pause applies within that poll even when a notification is missed (plus the time
the batch in flight needs). Repeating a pause or a resume answers `200` and changes nothing but
who, when and the reason; both are audited. `GET /api/v1/pipelines/{pipeline}` shows the
requested state and, per instance, whether it reports the pipeline paused: an instance does so
once its workers have received the pause, while a batch in flight may still be finishing (under
`exactly_once`, possibly a sink transaction being retried). The state is `paused` once every
instance running a worker reports it.

**What a long pause costs.** A paused pipeline's backlog grows by the source's change rate, in the
system DB, until it reaches the pipeline's `backlog` limits (`max_bytes` 10 GiB by default; see
[Retention and backlog limits](/walle/concepts/retention/)). Under `discard: block`
its source then stops reading and its WAL is retained on the source (other sources keep reading);
under `discard: old` the
oldest changes are dropped and recorded. The pipeline's
[replays](/walle/operations/replay/) are paused with it: they stay `running` and go on at the resume. `on_failure.limits` apply to parked changes only. The
whole backlog that is left is delivered on resume. The pause response and the pipeline status show
the `backlog` (`changes`, the log lag, and `ingest_per_sec`, the source's change rate), and carry a
warning built from the pipeline's limits, for example "while paused the backlog grows by the
source's change rate; at 10 GiB (backlog.max_bytes) its source stops reading and the WAL is
retained on it (discard: block)". With every limit `null` the warning says the log keeps
growing.

**Upgrade order.** Workers older than this release ignore pauses and keep delivering, and they
write no heartbeat, so the pipeline status cannot show them. Upgrade every worker before relying
on pause.

## Live tail

`GET /api/v1/pipelines/{pipeline}/tail` streams the pipeline's changes as Server-Sent Events, as
its sink would receive them: after its table and op selection, filter and columns, in payload v1.
It needs viewer and `data:read`. Parameters: `table` (`schema.table`), `op`, and `limit` (close
after that many changes, 1 to 10,000).

```sh
curl -N -H "authorization: Bearer $TOKEN" \
  'http://walle:8464/api/v1/pipelines/users-to-hook/tail?table=public.users&limit=100'
```

- `event: change` has `id: <partition>-<offset>` and the change as `data`. A change the pipeline
  fans out (`explode`) gives one event per output, in order, all with the same `id`; the
  `output_index` in `data` tells them apart.
- `event: lagged` (`{"dropped": n}`) says the client fell behind, or retention trimmed entries
  before the tail read them, and changes were lost. `dropped`
  counts log entries before the pipeline's source and transform are applied, so it is an upper
  bound on the pipeline's changes the client missed. A slow client costs at most `api.tail.buffer`
  changes of memory and never slows the workers or other streams.
- `event: end` is the last one, with `reason` `limit`, `max_duration` or `shutdown`.
- A comment line goes out every 15 s while nothing else does.

A stream starts at the log's end when it opens: no history and no resume (`Last-Event-ID` is
ignored), and changes the filter dropped are not shown. At most `api.tail.max_streams` (default 8) streams are open per process (`429` beyond), and each closes after `api.tail.max_duration`
(default 1 h). One set of log readers per process serves every stream, so another stream adds no
reads of the system DB; they start with the first stream and stop 30 s after the last. Streams are not
audited, but each open and close is logged with the caller and the pipeline.

## Audit

Every mutation through the API is recorded in the system DB's `walle.audit`: who (`actor`, its
kind, the peer address), what (`action`, `resource`, the request parameters with payloads left
out), the request id, when it started and finished, and the result. It is written in two phases:
a row with `result: started` before the change, then the outcome (`ok`, `error` with the status
and detail, or `denied` for a `403`). If the `started` row cannot be written, the change is
refused with `503`: no change is unaudited. Once started, the change runs to the end even if the
client disconnects or the request times out, and the audit row, not the HTTP response, says what
happened. A row left `started` (the process died between the two phases) means the outcome is
unknown: check the resource itself.

Authentication failures are not audited (a flood would fill the table); they are logged, counted
in `walle.api.auth.failures` and rate-limited. A `denied` mutation spends the caller's mutation
budget like an allowed one, so beyond it the caller gets `429` and no row is written; a denied
row stores the `count` of an id list, not the ids. Each audit event is also a `tracing` event on
target `walle::audit` and a count in `walle.api.audit{action,result}`. `GET /api/v1/audit` (admin)
pages newest first: `limit` (default 100, at most 1,000), `after` (the previous page's `next`),
`actor` and `action` (for example `pause_pipeline`, `replay.start` or `replay.cancel`). A dry run of a replay is
recorded and rate-limited like a start, with `dry_run` in its parameters. Every API process deletes rows older than
`api.audit.retention` (default 90 days) every hour.

## Rate limits

Mutations are limited per principal (`api.rate_limit.mutations_per_minute`, default 60, with a
burst of `mutation_burst`, default 10), and authentication failures per peer IP
(`auth_failures_per_minute`, default 10; once used up, the peer's requests get `429` without being
authenticated). Beyond either, `429` with `Retry-After`. A request with no credentials at all (no
`Authorization` header and no session cookie the key decrypts) and a session that only ran past its
idle timeout or `max_age` are `401` but spend no budget, since a signed-out browser sends several;
bad tokens, forged or undecryptable cookies and revoked tokens do. All are counted in
`walle.api.auth.failures{method,reason}`. The limits are per process. The peer is
the TCP peer, so behind a load balancer, ingress or auth proxy every client shares that hop's
authentication-failure budget: one client that keeps failing can make the others get `429`. Requests are
counted in `http.server.request.duration` (by route, method and status) and `429`s in
`walle.api.rate_limited`.

## Browsers, CORS and TLS

A page in the operator's browser can reach a loopback API (a cross-site form, DNS rebinding), so
the API checks before authentication:

- with auth `none`, the `Host` must be `localhost`, `127.0.0.1` or `[::1]` (any port), else `403`;
- in every mode, a `POST` must send `Content-Type: application/json` (`415`), which a plain form
  cannot and which forces a CORS preflight;
- in every mode, a `POST` carrying an `Origin` must come from the request's own origin or an
  allowed CORS origin (`403`). The own-origin check is a literal match: the `Origin` must equal
  `http://` or `https://` followed by the `Host` header. Behind a proxy that rewrites `Host`
  (nginx's `proxy_pass` does by default), a browser's own origin does not match: keep the `Host`
  (`proxy_set_header Host $host`) or list the origin in `api.cors.allowed_origins`.

CORS is off by default. `api.cors.allowed_origins` lists the browser origins
(`scheme://host[:port]`, exactly as a browser sends them) that may call the API, with methods GET
and POST and request headers `authorization` and `content-type`, without credentials (cookies);
`*` is refused.

`api.tls` serves the API over TLS in the process (PEM certificate chain, leaf first, and a PKCS#8,
PKCS#1 or SEC1 key). The files are read once at startup: restart to rotate them. A reverse proxy
that terminates TLS stays the recommended deployment. On stop, the listener waits at most 2 s for
requests in flight, with TLS or without, and live tail streams end with `reason: shutdown`.

## Where the state lives

All in the system DB, created by the forward-only migrations `0010` to `0014` and `0021` (retention's tables are in `0015`, see [Retention](/walle/concepts/retention/)):

| Table                                         | Migration                | What                                                                                                                                                                                                        |
| --------------------------------------------- | ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `walle.audit`                                 | `0010_audit`             | the audit log                                                                                                                                                                                               |
| `walle.instances`                             | `0011_instances`         | one heartbeat row per process (every 5 s; stale after 30 s, deleted on a clean stop and by any instance after 1 h stale): roles, readiness, config digest, slot statistics, counter totals, observed pauses |
| `walle.parked` (`error_kind`, `error_status`) | `0012_parked_error_kind` | the structured part of a parked change's last error                                                                                                                                                         |
| `walle.pipeline_controls`                     | `0013_pipeline_controls` | requested pauses, with reason and who changed them                                                                                                                                                          |
| `walle.replays`                               | `0021_replays`           | replays with their selection, keys, ranges, state and counts; ended ones are kept                                                                                                                           |
| `walle.sessions`                              | `0014_sessions`          | browser sessions of the web UI (id, payload, expiry); used only with `api.session`                                                                                                                          |

Each API process answers from the system DB, so every instance serves the same status and
operations. Rates are per second over the last 60 s, from the heartbeats' counter totals (the
counters Prometheus shows). The config is each instance's own: `GET /api/v1/instances` reports
each instance's config digest and whether it matches.

## The OpenAPI document

`openapi.json` is generated from walle's routes and committed with the code, and a test fails when
it is out of date, so it always matches the binary built from the same commit. `info.version` is
the `walle-api` crate version. Clients can be generated from the file. walle bundles no Swagger
UI; the [API reference](/walle/reference/api/) on this site is rendered from the same file.

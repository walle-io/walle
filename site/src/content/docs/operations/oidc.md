---
title: OIDC sign-in
description: Sign users in to the web UI through an OpenID Connect provider, with Dex, Keycloak and Entra ID examples.
sidebar:
  order: 4
---

walle can sign users in through an OpenID Connect provider (authorization code with PKCE `S256`,
plus `state` and `nonce`) and give them a [session](/walle/operations/web-ui/#sessions-cookies-and-csrf). It is for the web
UI; scripts keep using [tokens](/walle/operations/api-and-tokens/#tokens). Needs `api.session`, and `oidc` in
`api.auth.methods`.

## Configuration

```yaml
api:
  listen: "0.0.0.0:8464"
  auth:
    methods: [ oidc, tokens ]
    group_roles:
      walle-admins: admin
      walle-operators: operator
      walle-viewers: viewer
    group_permissions:
      walle-data: [ "data:read" ]
    oidc:
      issuer: https://idp.example/realms/walle # exactly as the provider's discovery says
      client_id: walle
      client_secret: "${WALLE_OIDC_CLIENT_SECRET}" # omit for a public client
      redirect_url: https://walle.example/auth/callback # register this at the provider
      scopes: [ groups ] # on top of openid profile email
      groups_claim: groups
      username_claim: email
      post_logout_redirect_url: https://walle.example/signed-out
  session:
    key: "${WALLE_API_SESSION_KEY}"
```

The keys, under [`api.auth.oidc`](/walle/reference/configuration/#apiauthoidc):

| Key                        | Default                            |                                                                                                                                                                                                                                                                                                     |
| -------------------------- | ---------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `issuer`                   | required                           | `https`, or `http` on loopback or with `allow_http`. **Compared byte for byte** with the discovery document's `issuer` and the ID token's `iss`: write it exactly as the provider publishes it, a trailing `/` included (Auth0 publishes one, Keycloak and Dex do not). A mismatch fails discovery. |
| `client_id`                | required                           |                                                                                                                                                                                                                                                                                                     |
| `client_secret`            | none                               | Makes walle a confidential client (`client_secret_basic`); normally `${WALLE_OIDC_CLIENT_SECRET}`. Without it walle is a public client (PKCE only). Never logged or returned.                                                                                                                       |
| `redirect_url`             | required                           | The callback as registered at the provider. The path must be exactly `/auth/callback`.                                                                                                                                                                                                              |
| `scopes`                   | `[]`                               | Sent on top of `openid profile email`, which are always requested.                                                                                                                                                                                                                                  |
| `groups_claim`             | `groups`                           | The claim with the user's groups: an array of strings or one string.                                                                                                                                                                                                                                |
| `username_claim`           | `email`                            | Shown in the UI and used as the audit actor; falls back to `preferred_username`, then `sub`. The audit parameters always carry `iss` and `sub`.                                                                                                                                                     |
| `userinfo`                 | `false`                            | Also read the userinfo endpoint. It is read anyway when the ID token lacks the groups claim; userinfo wins where both have a claim.                                                                                                                                                                 |
| `id_token_algs`            | `[RS256, ES256]`                   | Accepted signature algorithms (public-key only; `HS*` and `none` are refused).                                                                                                                                                                                                                      |
| `post_logout_redirect_url` | `<redirect_url origin>/signed-out` | Where the provider sends the browser after logout.                                                                                                                                                                                                                                                  |
| `refresh_interval`         | `1h`                               | How often discovery and the signing keys are re-read; at least 1 minute.                                                                                                                                                                                                                            |
| `allow_http`               | `false`                            | Accept a plain `http://` issuer on a host that is not loopback. Demos only.                                                                                                                                                                                                                         |
| `display_name`             | `Single sign-on`                   | The sign-in button's text.                                                                                                                                                                                                                                                                          |

## Roles

Groups map to a role through the same `api.auth.group_roles` and `group_permissions` as
the `proxy` method (the highest role wins; permissions are the union). **A user whose groups map
to no role is refused**: no session is created, the attempt is audited `denied`, and the UI says
"Your account has no role in this walle". (The `proxy` method keeps its behavior, authenticated and
then `403` everywhere, because walle cannot refuse a proxy's login.)

## What walle checks in the ID token

The signature, `iss`, `aud`, `azp` (when present it must be the
client id), `exp` and `nonce`, with 60 s of clock skew. Plain `http://` issuers are refused unless
loopback or `allow_http`.

## The flow

`GET /auth/login` redirects to the provider and sets a short-lived flow cookie
(`__Host-walle_oidc` or `walle_oidc`, `SameSite=Lax`, 10 minutes, encrypted with the session key)
that carries the state, nonce, PKCE verifier and the page to return to; a `Strict` session cookie
would not survive the redirect back from the provider. The callback validates everything, writes
the sign-in audit row, creates the session and answers `200` with a tiny page whose meta refresh
goes to the page the user wanted. (A `302` would lose the `Strict` cookie once.) Only a local path
is kept as the return target; `//host`, `/\host` and absolute URLs become `/`. The whole callback,
every call to the provider included, has a **20 s deadline**; a slow provider ends as an audited
refusal. Callbacks with a missing or invalid flow cookie or a wrong `state` are logged, counted
(`walle.api.auth.failures{method="oidc"}`) and limited per peer, not audited. Since the browser
navigates to `/auth/login` and `/auth/callback`, every refusal there is a small page that returns
to the sign-in page with a message (`/sign-in?error=sign_in_failed`, `no_role` or
`idp_unavailable`), keeping the status code; never a raw JSON error.

## Logout

`POST /auth/logout` (session and `x-walle-csrf`) deletes the session and clears the
cookie, audits `sign_out`, and answers `{ "redirect": url }`. When the provider advertises an
`end_session_endpoint` (Keycloak always, Dex with sessions enabled), the URL is its RP-initiated
logout: `id_token_hint`, `client_id` and `post_logout_redirect_uri`
(`post_logout_redirect_url`). **The provider must have that URL registered**: in Dex it is
`postLogoutRedirectURIs` on the client, and without it Dex answers `400 Unregistered
post_logout_redirect_uri` at logout; Keycloak calls it "Valid post logout redirect URIs". Without
an end-session endpoint, and for token sessions, the redirect is `/signed-out`.

## Discovery, key rotation and outages

Discovery runs in the background at startup and never
blocks it (pipelines do not depend on the provider). Until the first discovery succeeds
`/auth/login` answers `503` with a page back to the sign-in page, which says the identity
provider cannot be reached, and discovery retries with a backoff
from 1 s to 60 s; `/readyz` is not affected. Discovery and the signing keys are re-read every
`refresh_interval`, and a failed refresh keeps the last good copy and logs a warning. When an ID
token is signed with an unknown `kid`, or fails verification against the cached keys, walle
re-fetches the keys once and retries (at most one re-fetch per 60 s however many bad tokens
arrive), so a key rotation at the provider needs no restart. During a provider outage existing
sessions keep working, since they need no provider calls; only new sign-ins fail. Metrics:
`walle.api.oidc.discovery{result}`, `walle.api.oidc.jwks_refresh{reason,result}` and
`walle.api.oidc.sign_ins{result}`.

## Audit

Every sign-in that reaches the callback with a valid flow is audited in `walle.audit`
(`action` `sign_in` or `sign_out`, `actor_kind` `oidc` or `token`, result `ok`, `denied` or
`error`, parameters `{iss, sub, groups, role}`). The `started` row is written before the session
exists; if it cannot be written, sign-in answers `503` (for OIDC, a page back to the sign-in page),
so no sign-in goes unaudited. Mutations
made through a session are audited as usual, with the user as the actor.

## Try it with Dex (compose)

`deploy/compose/` has an `oidc` profile with [Dex](https://dexidp.io) as a demo provider and a
walle config (`walle.oidc.yaml`, methods `[oidc, tokens]`) wired to it:

```bash
cd deploy/compose
WALLE_CONFIG_FILE=walle.oidc.yaml docker compose --profile oidc up -d --wait
# open http://localhost:8464 and choose "Dex (demo)":
#   alice@example.com / alice-test-password   group walle-operators: operator
#   bob@example.com   / bob-test-password     no group: refused ("no role")
docker compose --profile oidc down -v
```

The issuer is `http://dex.localhost:5556/dex` on purpose: browsers resolve `*.localhost` to
loopback and reach the published port 5556, and compose gives the Dex service the same name as a
network alias, so the browser and the walle container read the same issuer. Everything in it is a
public demo secret (the Dex client secret `WALLE_OIDC_CLIENT_SECRET`, the session key, the user
passwords), `allow_http: true` accepts Dex's plain HTTP, and `cookie_secure: false` is there only
because the demo is plain HTTP on a non-loopback listener. **Never copy those into a real
deployment.**

## Other providers

- **Keycloak.** Issuer `https://keycloak.example/realms/<realm>` (no trailing slash). Create an
  OpenID Connect client with the standard flow, set the valid redirect URI to
  `https://walle.example/auth/callback` and the valid post-logout redirect URI to
  `https://walle.example/signed-out`. Groups are not in the token by default: add a **Group
  Membership** mapper to the client (token claim name `groups`, **Full group path off** so the
  names match `group_roles`, add to ID token), or put it on a client scope and list that scope in
  `scopes`. Or set `userinfo: true` and add the mapper to userinfo.
- **Microsoft Entra ID.** Issuer `https://login.microsoftonline.com/<tenant-id>/v2.0` (v2.0
  endpoints; an `issuer` ending differently fails the byte-for-byte check). Register a web app
  with the redirect URI `https://walle.example/auth/callback`. Under Token configuration, add a
  **groups** claim (security groups, ID tokens). Entra sends group **object IDs**, so
  `group_roles` keys are the IDs (`"8c1e…": admin`). Past about 200 groups Entra sends a
  "groups overage" link instead of the claim, which walle does not follow: assign the app's roles
  to fewer groups ("groups assigned to the application") to stay under the limit.
- **Others.** Anything that publishes `/.well-known/openid-configuration`, signs ID tokens with
  RS256 or ES256 and returns groups in a claim (or from userinfo) works. For a provider that has
  no groups, only a username, use `proxy` or tokens instead.

# Traefik provider authentication

Traefik's HTTP provider polls `GET /api/traefik-config/` (every 15 s) for the
custom-domain routers (`pod_manager/views/api.py`, `traefik_config_api`). This
page explains how that endpoint is protected and how the token is rotated.

Code: `pod_manager/services/traefik_auth.py`, models `TraefikProviderToken` and
`TraefikProviderRejection`, staff page `pod_manager/views/traefik_token.py`.

## What it protects

The response lists custom-domain hostnames (public DNS anyway) and, when
`TRAEFIK_SERVICE_URL` is set, the upstream service URL. It is read-only. The
mechanism is deliberately light: one random bearer token, rotatable from a
staff page, kept out of URLs and logs.

## Design

- **Token**: `vtp_` + 32 random bytes (urlsafe base64): 256 bits.
- **Stored as SHA-256 only.** Vecto only checks the token and never reads it
  back, so it is hashed, not encrypted. A database or backup leak gives nothing
  usable, and it does not depend on `CRYPTOGRAPHY_KEY`, so the planned
  MultiFernet key rotation can't break it. (`EncryptedCharField` returns `None`
  when it can't decrypt, which would have turned a key change into a silent
  outage.) A random 256-bit token needs no salt or slow hash. If the token is
  lost, generate a new one.
- **Shown once**, on the response to the Generate button. It is not stored
  anywhere in Vecto. The page sends `Cache-Control: no-store` and htmx history is
  disabled for it.
- **Comparison** is `hmac.compare_digest` against every valid token (no early exit).
- **Rejections** (time, source IP, reason, header/query) are kept: the newest 20,
  at most one per IP and reason every 10 s. The token sent is never recorded or logged.
- **Last use** (time, IP, header/query) is recorded on each token, at most once a
  minute.

### Where the token is read from

1. `Authorization: Bearer <token>` (preferred). Any other `Authorization` scheme
   counts as no token.
2. `?token=<token>`: **deprecated**, still accepted only when no `Authorization`
   header is present. A warning, without the value, is logged at most hourly.
   Query strings end up in access logs and error reports; headers don't.
   Remove the query form once every deployment sends the header.

### Order of checks

1. **Source allowlist** (`TRAEFIK_ALLOWED_CIDRS`, optional): the TCP peer address
   (`REMOTE_ADDR`) must be in one of the CIDRs. `X-Forwarded-For` is never consulted:
   Traefik calls the published port directly, so that header would be
   client-controlled. If the variable is set but no entry parses, every request is refused.
2. **Which tokens are valid**:
   - Once any token has been generated in Vecto (even if all are since revoked),
     only Vecto's tokens count. `TRAEFIK_API_TOKEN` is ignored and the staff page
     warns while it is still set.
   - Before that, `TRAEFIK_API_TOKEN` (env) is a **bootstrap token**: for fresh
     deployments and tests.
   - With neither, **every request is refused** (403). There is no default token
     any more (it used to fall back to a public `fallback-dev-token`).

Every failure is a plain `403 Unauthorized access.`

### Rotation and the grace period

Generating a token gives every other still-valid token an expiry: none (revoke
at once), 15 min, 1 h (default) or 24 h. A new grace never extends an earlier
one. Any token can be revoked by hand on the staff page.

On the very first generation, if `TRAEFIK_API_TOKEN` is set and a grace period is
chosen, its hash is imported as an "env import" token with that expiry, so moving
from the env token to a Vecto-managed one has no gap.

**What Traefik does on a 403:** its HTTP provider
(`pkg/provider/http/http.go`) treats any non-200 as an error. It logs it, retries
with backoff, and sends no new configuration, so the routes it already has stay
in place. (This was read from the source, not tested.) A short gap while
Traefik's config is edited therefore only delays new custom domains appearing; it
does not take existing ones down. A Traefik *restart* while it is refused would
start with no custom-domain routes, so restart Traefik only with the new token
already in its config.

### Is the allowlist alone enough?

No, keep the token. Custom-domain routers send every path to Vecto, so
`/api/traefik-config/` is also reachable from the internet *through* Traefik, and
those requests arrive from Traefik's own address: the same address an allowlist
for Traefik would admit. Depending on Docker's port publishing (userland proxy
or hairpin NAT), the address Vecto sees for LAN callers may also be a shared
bridge gateway. Given how little the endpoint exposes, the allowlist is an
optional extra, useful only if the address Vecto sees for Traefik's polls is
specific to it. The staff page shows that address under "Last successful fetch".

## Staff page

Admin Console → **Traefik Token** (`/admin-console/traefik-token/`, superusers
only). It shows:
- whether a token is set, and whether the env bootstrap is in use or ignored;
- the allowlist in effect;
- the last successful fetch: time, source IP, header or query, which token;
- every token with its creator, state and last use, with a Revoke button;
- the last rejected requests;
- a Generate button with a choice of grace period.

## Settings

| Variable | Used by | Meaning |
|---|---|---|
| `TRAEFIK_PROVIDER_TOKEN` | repo `docker-compose.yml`, Traefik only | Token Traefik sends in its `Authorization` header |
| `TRAEFIK_API_TOKEN` | Vecto | Optional bootstrap token; ignored once a token is generated in Vecto |
| `TRAEFIK_ALLOWED_CIDRS` | Vecto | Optional comma-separated CIDRs matched against `REMOTE_ADDR` |

Traefik reads provider settings only from its static configuration, so the
token Traefik sends always lives in Traefik's static config (file, CLI flags or
an env-rendered file). What this design adds is that the token is rotatable,
revocable, and out of URLs and logs.

## Fresh deployment (repo docker-compose)

1. Start the stack. Traefik's provider gets 403 until step 3; the main domain
   (Docker labels) works regardless.
2. Admin Console → Traefik Token → Generate (grace: none).
3. Put the token in `.env` as `TRAEFIK_PROVIDER_TOKEN=…` and run
   `docker compose up -d traefik`.
4. Check that "Last successful fetch" shows the new token.

Alternatively, set the same random value in both `TRAEFIK_API_TOKEN` and
`TRAEFIK_PROVIDER_TOKEN` to work from the start, then rotate it once from the page
and drop `TRAEFIK_API_TOKEN`.

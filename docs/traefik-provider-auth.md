# Traefik provider authorisation

Traefik's HTTP provider polls `GET /api/traefik-config/` every 15 s for the
custom-domain routers (`pod_manager/views/api.py`, `traefik_config_api`).

Code:
- `pod_manager/services/traefik_auth.py`: the checks;
- models `TraefikProviderToken`, `TraefikProviderStatus`, `TraefikProviderRejection`;
- staff page `pod_manager/views/traefik_token.py`.

## What it protects

The response lists custom-domain hostnames (public DNS anyway) and, when
`TRAEFIK_SERVICE_URL` is set, the upstream service URL. It is read-only. The
goal is to keep an arbitrary caller from reading it without leaving a secret
in Traefik's static config, which ends up in every appdata backup.

## Two exclusive modes

`TRAEFIK_AUTH_MODE` selects exactly one mode. The two never mix.

| | `network` (default for Docker setups) | `token` (fallback) |
|---|---|---|
| Allowed when | `REMOTE_ADDR` is in `TRAEFIK_ALLOWED_CIDRS` | `Authorization: Bearer <token>` matches a valid token |
| Tokens, `Authorization`, `?token=` | ignored entirely | Bearer header only; `?token=` is refused |
| `TRAEFIK_ALLOWED_CIDRS` | required; none valid → refuse all | optional extra check; set but none valid → refuse all |
| Secret in Traefik's config | none | the token |
| Use when | Traefik and Vecto share a dedicated Docker network | Traefik can't share a network with Vecto (e.g. another machine) |

**No default.** If `TRAEFIK_AUTH_MODE` is unset or misspelt, every request is
refused, and the startup log and staff page say why. An upgrade should never
quietly pick a trust model. Both modes need deliberate configuration anyway:
an address, or a generated token. The documented choice, and the one in
`.env.example` and the repo's `docker-compose.yml`, is `network`.

**`TRAEFIK_API_TOKEN` is gone** in both modes. If it is still set, every
process logs once at startup that it's ignored, without the value. Remove it.

Every refusal is a plain `403 Unauthorized access.` Traefik treats any non-200
as an error: it logs, retries with backoff, and **keeps the routes it already
has**. A Traefik *restart* while refused starts with no Vecto routes, so only
restart Traefik once Vecto accepts it.

## Network mode: what makes "trust this address" hold

1. **`REMOTE_ADDR` is the real TCP peer.** Hypercorn runs with no
   proxy-header options and `config/asgi.py` has no ProxyFix-style wrapper.
   Turning on proxy-header handling would let any caller choose its address
   and **breaks network mode**. That includes Hypercorn/uvicorn
   `--forwarded-allow-ips`, `ProxyFixMiddleware`, `ProxyHeadersMiddleware`, or a
   middleware that copies `X-Forwarded-For`/`Forwarded`/`X-Real-IP` into
   `REMOTE_ADDR`. Comments in `config/asgi.py` and the `Dockerfile` say so, and
   tests prove that those three headers never change the decision. (Code that
   wants an end user's IP reads `X-Forwarded-For` itself, as
   `pod_manager/security.py` does, and never writes it back to `REMOTE_ADDR`.)
2. **Narrow CIDRs.** `0.0.0.0/0` and `::/0` are refused. Ranges wider than
   8 addresses (bigger than a `/29`) are accepted with a warning on the staff
   page and in the startup log. Use `/32` (or `/128`): Traefik pinned to one
   address. IPv4-mapped IPv6 peers (`::ffff:a.b.c.d`) are normalised to IPv4.
3. **A dedicated network that only Traefik and Vecto's web container join**,
   with Traefik's address reserved (below).
4. **Visible.** The staff page shows:
   - the mode and the CIDRs;
   - any configuration problem;
   - the last successful fetch, with its source address and mode;
   - the last 20 refusals: time, source address, mode, reason, and whether a
     token was offered as a header or a query.

   It also flags addresses refused since the last success that never
   succeeded. A sudden run of refusals from a new address means Traefik's
   address changed.

Never allowlist a **Docker gateway address** (the subnet's `.1`). A request to
a published port that goes through Docker's userland proxy arrives with the
gateway as its source, so allowing the gateway would allow anyone who can
reach the published port. The same goes for any address that Docker's NAT
gives to traffic from many sources.

### Compose: one stack (repo `docker-compose.yml`)

```yaml
services:
  traefik:
    command:
      - "--providers.http.endpoint=http://vecto-web:8000/api/traefik-config/"
      - "--providers.http.pollInterval=15s"
    networks:
      proxy:
      traefik_provider:
        ipv4_address: 172.30.250.2      # outside ip_range below
  web:
    environment:                         # or in the env file
      - TRAEFIK_AUTH_MODE=network
      - TRAEFIK_ALLOWED_CIDRS=172.30.250.2/32
    networks:
      proxy:
      traefik_provider:
        aliases: [vecto-web]

networks:
  # ONLY these two containers. An address on this network is the credential.
  traefik_provider:
    internal: true          # no route out, no published ports
    enable_ipv6: false      # unless TRAEFIK_ALLOWED_CIDRS covers its IPv6 too
    ipam:
      config:
        - subnet: 172.30.250.0/28
          ip_range: 172.30.250.8/29   # dynamic addresses: .8-.15 only
          gateway: 172.30.250.1       # never allowlist this
```

`ip_range` keeps Docker from ever giving Traefik's `.2` to another container,
even while Traefik is stopped. Containers attached without a fixed address get
`.8` to `.15`.

### Compose: separate stacks (Traefik and Vecto in different projects)

Create the network once, outside both projects:

```sh
docker network create --internal \
  --subnet 172.30.250.0/28 --ip-range 172.30.250.8/29 --gateway 172.30.250.1 \
  vecto_traefik_provider
```

then in each stack:

```yaml
networks:
  vecto_traefik_provider:
    external: true
```

Traefik's service sets `ipv4_address: 172.30.250.2` on it, and Vecto's web
service sets `aliases: [vecto-web]`. Pick any private subnet that is free on
the host; keep the pinned address outside `--ip-range`.

## Token mode

- **Token**: `vtp_` + 32 random bytes (urlsafe base64): 256 bits. It's
  generated on the staff page and shown **once**, on a no-store response that
  is excluded from htmx history.
- **Stored as SHA-256 only.** Vecto only checks the token and never reads it
  back, so a database or backup leak gives nothing usable, and it doesn't
  depend on `CRYPTOGRAPHY_KEY`. A random 256-bit token needs no salt or slow
  hash. If it's lost, generate another.
- **Compared** with `hmac.compare_digest` against every valid token, with no
  early exit.
- **Sent only as `Authorization: Bearer <token>`**, through Traefik's
  `providers.http.headers`. `?token=` is refused: query strings end up in
  access logs and error reports.
- **Rotation**: generating a token gives the other valid tokens an expiry:
  none (revoke now), 15 min, 1 h or 24 h. A new grace never extends an earlier
  one. Any token can be revoked on the page.
- **Over a network, use HTTPS.** A bearer token sent in plain HTTP across a
  LAN can be sniffed. Put Vecto's endpoint behind TLS and configure the
  provider's TLS options:

  ```yaml
  providers:
    http:
      endpoint: "https://vecto.example.internal/api/traefik-config/"
      headers:
        Authorization: "Bearer <token>"
      tls:
        ca: /etc/traefik/vecto-ca.pem   # trust Vecto's certificate
        # cert/key: client certificate, if the endpoint wants mTLS
  ```

- `TRAEFIK_ALLOWED_CIDRS`, if set, is an extra check: both the address and the
  token must pass.

### Token rotation steps

1. Staff page → Generate, with grace 1 h (24 h for slow edits).
2. Put the new token in Traefik's static config (`providers.http.headers`)
   and restart Traefik.
3. Confirm that "Last successful fetch" updates and the new token shows a
   recent "Last used".
4. Revoke the old token, or let its grace run out.

## Settings

| Variable | Meaning |
|---|---|
| `TRAEFIK_AUTH_MODE` | `network` or `token`; anything else refuses every request |
| `TRAEFIK_ALLOWED_CIDRS` | Comma-separated CIDRs matched against `REMOTE_ADDR` only |
| `TRAEFIK_API_TOKEN` | **Removed.** Ignored, with a startup warning if set |

## Staff page

Admin Console → **Traefik Provider** (`/admin-console/traefik-token/`,
superusers only).

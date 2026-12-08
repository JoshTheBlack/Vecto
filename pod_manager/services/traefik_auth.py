"""Authentication for Traefik's HTTP provider endpoint (``/api/traefik-config/``).

Design (docs/traefik-provider-auth.md):

* Tokens are random (256 bits), stored only as SHA-256 in ``TraefikProviderToken``;
  the plaintext is shown once when a superuser generates it.
* Traefik sends ``Authorization: Bearer <token>``. ``?token=`` still works but is
  deprecated: query strings end up in access logs and error reports.
* ``TRAEFIK_API_TOKEN`` (env) is a bootstrap token, honoured only while no token
  has ever been generated in Vecto. Nothing configured → every request refused.
* Optional ``TRAEFIK_ALLOWED_CIDRS``: checked against ``REMOTE_ADDR`` only. Traefik
  calls the published port directly, so ``X-Forwarded-For`` is client-controlled
  here and is never consulted.
* Rejections are recorded (time, IP, reason, header/query) — never the token.
"""
import hashlib
import hmac
import ipaddress
import logging
import secrets
from datetime import timedelta

from django.conf import settings
from django.core.cache import cache
from django.db import transaction
from django.utils import timezone

from ..models import TraefikProviderRejection, TraefikProviderToken

logger = logging.getLogger(__name__)

TOKEN_PREFIX = 'vtp_'
# Grace periods offered on the staff page, in minutes (0 = revoke at once).
GRACE_CHOICES = [(0, 'None: old token stops now'), (15, '15 minutes'), (60, '1 hour'), (1440, '24 hours')]
DEFAULT_GRACE_MINUTES = 60
MAX_GRACE_MINUTES = 7 * 24 * 60

REJECTIONS_KEPT = 20
_REJECT_THROTTLE_SECONDS = 10      # at most one stored rejection per IP+reason per window
_SUCCESS_WRITE_SECONDS = 60        # last_used_* is refreshed at most this often
_QUERY_WARN_SECONDS = 3600         # deprecation warning at most hourly

VIA_HEADER = 'header'
VIA_QUERY = 'query'


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode('utf-8')).hexdigest()


def new_token() -> str:
    return TOKEN_PREFIX + secrets.token_urlsafe(32)


def client_ip(request):
    """``REMOTE_ADDR`` as a normalised IP string, or None. Deliberately ignores
    ``X-Forwarded-For``: this endpoint is reached directly, not through a proxy."""
    raw = (request.META.get('REMOTE_ADDR') or '').strip()
    try:
        return str(ipaddress.ip_address(raw))
    except ValueError:
        return None


def extract_token(request):
    """``(token_or_None, via)``. A Bearer header wins over the query string; an
    ``Authorization`` header of another scheme counts as no token."""
    auth = request.headers.get('Authorization', '')
    if auth:
        scheme, _, value = auth.strip().partition(' ')
        if scheme.lower() == 'bearer' and value.strip():
            return value.strip(), VIA_HEADER
        return None, VIA_HEADER
    if 'token' in request.GET:
        return (request.GET.get('token') or None), VIA_QUERY
    return None, ''


def allowed_networks():
    """``(networks, configured)`` from ``settings.TRAEFIK_ALLOWED_CIDRS``. Bad
    entries are skipped and logged; if every entry is bad the list is empty
    while ``configured`` stays True, so the endpoint fails closed."""
    entries = list(getattr(settings, 'TRAEFIK_ALLOWED_CIDRS', []) or [])
    nets = []
    for entry in entries:
        try:
            nets.append(ipaddress.ip_network(entry, strict=False))
        except ValueError:
            logger.error("TRAEFIK_ALLOWED_CIDRS: ignoring invalid entry %r", entry)
    return nets, bool(entries)


def source_allowed(ip):
    nets, configured = allowed_networks()
    if not configured:
        return True
    if ip is None:
        return False
    addr = ipaddress.ip_address(ip)
    return any(addr.version == n.version and addr in n for n in nets)


def env_token():
    return (getattr(settings, 'TRAEFIK_API_TOKEN', '') or '').strip()


def db_managed():
    """True once any token has been generated in Vecto (even if all are now
    revoked): from then on the env token is ignored."""
    return TraefikProviderToken.objects.exists()


def _match(presented_hash, candidates):
    """Constant-time match of ``presented_hash`` against every candidate hash.
    Every candidate is compared (no early exit). Returns the matched key or None."""
    matched = None
    for key, candidate in candidates:
        if hmac.compare_digest(candidate.encode(), presented_hash.encode()) and matched is None:
            matched = key
    return matched


def authenticate(request):
    """Check a provider request. Returns ``(ok, reason, via, token_row)``;
    ``token_row`` is None when the env bootstrap token matched."""
    ip = client_ip(request)
    token, via = extract_token(request)

    if not source_allowed(ip):
        return False, TraefikProviderRejection.Reason.SOURCE, via, None

    now = timezone.now()
    if db_managed():
        rows = [t for t in TraefikProviderToken.objects.filter(revoked_at__isnull=True) if t.is_valid(now)]
        candidates = [(t.pk, t.token_hash) for t in rows]
    else:
        rows = []
        env = env_token()
        candidates = [('env', hash_token(env))] if env else []

    if not candidates:
        return False, TraefikProviderRejection.Reason.NOT_CONFIGURED, via, None
    if not token:
        return False, TraefikProviderRejection.Reason.MISSING, via, None

    matched = _match(hash_token(token), candidates)
    if matched is None:
        return False, TraefikProviderRejection.Reason.INVALID, via, None

    if via == VIA_QUERY and cache.add('traefik_query_token_warned', 1, _QUERY_WARN_SECONDS):
        logger.warning("Traefik provider authenticated with the deprecated ?token= query parameter; "
                       "send 'Authorization: Bearer <token>' via providers.http.headers instead.")
    row = next((t for t in rows if t.pk == matched), None)
    return True, '', via, row


def record_success(row, ip, via):
    """Refresh the token's last_used_* at most once a minute (Traefik polls every 15 s)."""
    if row is None:
        return
    now = timezone.now()
    stale = row.last_used_at is None or now - row.last_used_at >= timedelta(seconds=_SUCCESS_WRITE_SECONDS)
    if stale or row.last_used_ip != ip or row.last_used_via != via:
        TraefikProviderToken.objects.filter(pk=row.pk).update(
            last_used_at=now, last_used_ip=ip, last_used_via=via)


def record_rejection(ip, reason, via):
    """Store and log a refused request — throttled per IP+reason so a flood can
    neither fill the table nor the logs. Never records the token."""
    try:
        if not cache.add(f'traefik_reject:{ip}:{reason}', 1, _REJECT_THROTTLE_SECONDS):
            return
    except Exception:  # noqa: BLE001 — a cache outage must not break the endpoint
        return
    logger.warning("Traefik provider request refused: ip=%s reason=%s via=%s", ip, reason, via or 'none')
    TraefikProviderRejection.objects.create(ip=ip, reason=reason, via=via)
    stale_ids = list(TraefikProviderRejection.objects.order_by('-created_at', '-id')
                     .values_list('id', flat=True)[REJECTIONS_KEPT:])
    if stale_ids:
        TraefikProviderRejection.objects.filter(id__in=stale_ids).delete()


@transaction.atomic
def generate_token(user, grace_minutes=DEFAULT_GRACE_MINUTES):
    """Create a new token and start the grace period for every other valid one.
    Returns ``(plaintext, row)``; the plaintext is never stored.

    On the very first generation the env bootstrap token (if set) is imported as
    a hash with the same grace, so switching from env to Vecto causes no gap."""
    grace_minutes = max(0, min(int(grace_minutes), MAX_GRACE_MINUTES))
    now = timezone.now()
    until = now + timedelta(minutes=grace_minutes)

    if not db_managed():
        env = env_token()
        if env and grace_minutes:
            TraefikProviderToken.objects.create(
                token_hash=hash_token(env), hint='', source=TraefikProviderToken.Source.ENVIRONMENT,
                expires_at=until)
    else:
        for old in TraefikProviderToken.objects.select_for_update().filter(revoked_at__isnull=True):
            if not old.is_valid(now):
                continue
            if grace_minutes == 0:
                old.revoked_at = now
                old.save(update_fields=['revoked_at'])
            elif old.expires_at is None or old.expires_at > until:
                old.expires_at = until
                old.save(update_fields=['expires_at'])

    plaintext = new_token()
    row = TraefikProviderToken.objects.create(
        token_hash=hash_token(plaintext), hint=plaintext[-4:],
        source=TraefikProviderToken.Source.GENERATED, created_by=user)
    logger.info("Traefik provider token ...%s generated by %s (grace %s min)",
                row.hint, getattr(user, 'username', None), grace_minutes)
    return plaintext, row


def revoke_token(row, user=None):
    if row.revoked_at is None:
        row.revoked_at = timezone.now()
        row.save(update_fields=['revoked_at'])
        logger.info("Traefik provider token ...%s revoked by %s", row.hint or '(env)',
                    getattr(user, 'username', None))

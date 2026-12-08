"""Authorisation for Traefik's HTTP provider endpoint (``/api/traefik-config/``).

Two exclusive modes, chosen by ``settings.TRAEFIK_AUTH_MODE`` (docs/traefik-provider-auth.md):

* ``network`` (recommended): allowed only when ``REMOTE_ADDR`` is inside
  ``TRAEFIK_ALLOWED_CIDRS``. Tokens, headers and ``?token=`` are ignored. No
  secret exists anywhere. Safe only while REMOTE_ADDR is the real TCP peer (see
  config/asgi.py) and the allowed address belongs to Traefik alone.
* ``token``: ``Authorization: Bearer <token>`` matched against the SHA-256 of
  tokens generated on the staff page (constant-time). ``?token=`` is refused.
  ``TRAEFIK_ALLOWED_CIDRS``, if set, is an extra check.

Anything else (unset, misspelt) refuses every request. ``TRAEFIK_API_TOKEN`` is
no longer read. ``X-Forwarded-For``, ``Forwarded`` and ``X-Real-IP`` are never
consulted: Traefik's provider calls Vecto directly, so they'd be caller-controlled.
Rejections are recorded (time, IP, mode, reason, how a token was offered),
never a token.
"""
import hashlib
import hmac
import ipaddress
import logging
import os
import secrets
from dataclasses import dataclass, field
from datetime import timedelta

from django.conf import settings
from django.core.cache import cache
from django.db import transaction
from django.utils import timezone

from ..models import TraefikProviderRejection, TraefikProviderStatus, TraefikProviderToken

logger = logging.getLogger(__name__)

MODE_NETWORK = 'network'
MODE_TOKEN = 'token'
MODES = (MODE_NETWORK, MODE_TOKEN)

TOKEN_PREFIX = 'vtp_'
# Grace periods offered on the staff page, in minutes (0 = revoke at once).
GRACE_CHOICES = [(0, 'None: old token stops now'), (15, '15 minutes'), (60, '1 hour'), (1440, '24 hours')]
DEFAULT_GRACE_MINUTES = 60
MAX_GRACE_MINUTES = 7 * 24 * 60

# A CIDR holding more addresses than this gets a warning (/29 = 8 addresses).
# /32 (or /128) is the recommendation: Traefik pinned to one address.
BROAD_CIDR_ADDRESSES = 8

REJECTIONS_KEPT = 20
_REJECT_THROTTLE_SECONDS = 10      # at most one stored rejection per IP+reason per window
_SUCCESS_WRITE_SECONDS = 60        # last-success fields are refreshed at most this often
_CONFIG_LOG_SECONDS = 3600         # config problems are logged at most hourly

VIA_HEADER = 'header'
VIA_QUERY = 'query'

Reason = TraefikProviderRejection.Reason


# ── configuration ──────────────────────────────────────────────────────────
def auth_mode():
    """The configured mode, or '' when unset or invalid (→ refuse everything)."""
    mode = (getattr(settings, 'TRAEFIK_AUTH_MODE', '') or '').strip().lower()
    return mode if mode in MODES else ''


@dataclass
class CidrReport:
    entries: list = field(default_factory=list)    # raw strings from the setting
    networks: list = field(default_factory=list)   # accepted ip_network objects
    invalid: list = field(default_factory=list)    # unparsable entries (skipped)
    refused: list = field(default_factory=list)    # /0: refused outright (skipped)
    broad: list = field(default_factory=list)      # accepted, but more than BROAD_CIDR_ADDRESSES

    @property
    def configured(self):
        return bool(self.entries)

    @property
    def problems(self):
        msgs = []
        if self.invalid:
            msgs.append(f"ignored invalid entries: {', '.join(self.invalid)}")
        if self.refused:
            msgs.append(f"refused match-everything entries: {', '.join(self.refused)}")
        if self.broad:
            msgs.append(f"broad ranges (allow more than {BROAD_CIDR_ADDRESSES} addresses; "
                        f"use /32 or /128): {', '.join(str(n) for n in self.broad)}")
        return msgs


def cidr_report():
    """Parse ``settings.TRAEFIK_ALLOWED_CIDRS``. Bad and /0 entries are dropped;
    if none survive, nothing is allowed (fail closed)."""
    report = CidrReport(entries=list(getattr(settings, 'TRAEFIK_ALLOWED_CIDRS', []) or []))
    for entry in report.entries:
        try:
            net = ipaddress.ip_network(entry, strict=False)
        except ValueError:
            report.invalid.append(entry)
            continue
        if net.prefixlen == 0:
            report.refused.append(entry)
            continue
        if net.num_addresses > BROAD_CIDR_ADDRESSES:
            report.broad.append(net)
        report.networks.append(net)
    return report


def config_problems():
    """Human-readable configuration problems, for the startup log and staff page."""
    raw_mode = (getattr(settings, 'TRAEFIK_AUTH_MODE', '') or '').strip()
    mode = auth_mode()
    report = cidr_report()
    msgs = []
    if not mode:
        msgs.append(f"TRAEFIK_AUTH_MODE is {('invalid: ' + repr(raw_mode)) if raw_mode else 'not set'}; "
                    "the provider endpoint refuses every request. Set it to 'network' or 'token'.")
    if mode == MODE_NETWORK and not report.networks:
        msgs.append("Network mode with no valid TRAEFIK_ALLOWED_CIDRS: the provider endpoint "
                    "refuses every request.")
    if mode == MODE_TOKEN and report.configured and not report.networks:
        msgs.append("TRAEFIK_ALLOWED_CIDRS is set but has no valid entry: the provider endpoint "
                    "refuses every request.")
    msgs.extend(f"TRAEFIK_ALLOWED_CIDRS: {m}" for m in report.problems)
    if os.environ.get('TRAEFIK_API_TOKEN'):
        msgs.append("TRAEFIK_API_TOKEN is set but no longer used; remove it from the environment.")
    return msgs


def log_startup_config():
    """Called once per process from AppConfig.ready(). Never logs a value."""
    for msg in config_problems():
        logger.warning("Traefik provider auth: %s", msg)


def _log_config_once(key, msg):
    try:
        if not cache.add(f'traefik_cfg_log:{key}', 1, _CONFIG_LOG_SECONDS):
            return
    except Exception:  # noqa: BLE001
        pass
    logger.error("Traefik provider auth: %s", msg)


# ── request inspection ─────────────────────────────────────────────────────
def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode('utf-8')).hexdigest()


def new_token() -> str:
    return TOKEN_PREFIX + secrets.token_urlsafe(32)


def client_ip(request):
    """``REMOTE_ADDR`` as a normalised IP string, or None.

    Deliberately ignores X-Forwarded-For, Forwarded and X-Real-IP. Network mode
    is only as trustworthy as REMOTE_ADDR being the real TCP peer: never enable
    proxy-header rewriting in front of this app (see config/asgi.py)."""
    raw = (request.META.get('REMOTE_ADDR') or '').strip()
    try:
        addr = ipaddress.ip_address(raw)
    except ValueError:
        return None
    if addr.version == 6 and addr.ipv4_mapped:
        addr = addr.ipv4_mapped
    return str(addr)


def _ip_allowed(ip, networks):
    if ip is None:
        return False
    addr = ipaddress.ip_address(ip)
    return any(addr.version == n.version and addr in n for n in networks)


def _bearer(request):
    """``(token_or_None, via)``. Only ``Authorization: Bearer`` carries a token;
    a ``?token=`` parameter is noted (via='query') but never accepted."""
    auth = request.headers.get('Authorization', '')
    if auth:
        scheme, _, value = auth.strip().partition(' ')
        if scheme.lower() == 'bearer' and value.strip():
            return value.strip(), VIA_HEADER
        return None, VIA_HEADER
    if 'token' in request.GET:
        return None, VIA_QUERY
    return None, ''


def _match(presented_hash, candidates):
    """Constant-time match of ``presented_hash`` against every candidate hash
    (no early exit). Returns the matched key or None."""
    matched = None
    for key, candidate in candidates:
        if hmac.compare_digest(candidate.encode(), presented_hash.encode()) and matched is None:
            matched = key
    return matched


@dataclass
class AuthResult:
    ok: bool
    mode: str
    reason: str = ''
    via: str = ''
    token: object = None


def authenticate(request):
    mode = auth_mode()
    ip = client_ip(request)
    if not mode:
        _log_config_once('mode', "TRAEFIK_AUTH_MODE is not set or invalid; refusing every request.")
        return AuthResult(False, '', Reason.NO_MODE)

    report = cidr_report()

    if mode == MODE_NETWORK:
        # Tokens, headers and ?token= play no part here.
        if not report.networks:
            _log_config_once('cidrs', "network mode with no valid TRAEFIK_ALLOWED_CIDRS; refusing every request.")
            return AuthResult(False, mode, Reason.NO_CIDRS)
        if not _ip_allowed(ip, report.networks):
            return AuthResult(False, mode, Reason.SOURCE)
        return AuthResult(True, mode)

    # Token mode.
    token, via = _bearer(request)
    now = timezone.now()
    rows = [t for t in TraefikProviderToken.objects.filter(revoked_at__isnull=True) if t.is_valid(now)]
    if not rows:
        return AuthResult(False, mode, Reason.NO_TOKEN, via)
    if report.configured:
        if not report.networks:
            _log_config_once('cidrs', "TRAEFIK_ALLOWED_CIDRS has no valid entry; refusing every request.")
            return AuthResult(False, mode, Reason.NO_CIDRS, via)
        if not _ip_allowed(ip, report.networks):
            return AuthResult(False, mode, Reason.SOURCE, via)
    if not token:
        return AuthResult(False, mode, Reason.MISSING, via)
    matched = _match(hash_token(token), [(t.pk, t.token_hash) for t in rows])
    if matched is None:
        return AuthResult(False, mode, Reason.INVALID, via)
    return AuthResult(True, mode, via=via, token=next(t for t in rows if t.pk == matched))


# ── bookkeeping ────────────────────────────────────────────────────────────
def record_success(result, ip):
    """Refresh the last-success row (and the token's last use) at most once a
    minute, or at once when the source address or mode changes."""
    now = timezone.now()
    status = TraefikProviderStatus.objects.filter(pk=1).first()
    if (status is None or status.last_success_at is None
            or now - status.last_success_at >= timedelta(seconds=_SUCCESS_WRITE_SECONDS)
            or status.last_success_ip != ip or status.last_success_mode != result.mode):
        TraefikProviderStatus.objects.update_or_create(
            pk=1, defaults={'last_success_at': now, 'last_success_ip': ip, 'last_success_mode': result.mode})
    row = result.token
    if row is not None and (row.last_used_at is None or row.last_used_ip != ip
                            or now - row.last_used_at >= timedelta(seconds=_SUCCESS_WRITE_SECONDS)):
        TraefikProviderToken.objects.filter(pk=row.pk).update(last_used_at=now, last_used_ip=ip)


def record_rejection(result, ip):
    """Store and log a refused request, throttled per IP+reason so a flood can
    neither fill the table nor the logs. Never records a token."""
    try:
        if not cache.add(f'traefik_reject:{ip}:{result.reason}', 1, _REJECT_THROTTLE_SECONDS):
            return
    except Exception:  # noqa: BLE001 — a cache outage must not break the endpoint
        return
    logger.warning("Traefik provider request refused: ip=%s mode=%s reason=%s via=%s",
                   ip, result.mode or 'unset', result.reason, result.via or 'none')
    TraefikProviderRejection.objects.create(ip=ip, mode=result.mode, reason=result.reason, via=result.via)
    stale_ids = list(TraefikProviderRejection.objects.order_by('-created_at', '-id')
                     .values_list('id', flat=True)[REJECTIONS_KEPT:])
    if stale_ids:
        TraefikProviderRejection.objects.filter(id__in=stale_ids).delete()


def new_source_addresses():
    """Addresses refused for their source since the last success that differ
    from the last successful address: the sign Traefik's address changed."""
    status = TraefikProviderStatus.objects.filter(pk=1).first()
    qs = TraefikProviderRejection.objects.filter(reason=Reason.SOURCE)
    if status and status.last_success_at:
        qs = qs.filter(created_at__gt=status.last_success_at)
        if status.last_success_ip:
            qs = qs.exclude(ip=status.last_success_ip)
    return sorted({ip for ip in qs.values_list('ip', flat=True) if ip})


# ── token management (token mode) ──────────────────────────────────────────
@transaction.atomic
def generate_token(user, grace_minutes=DEFAULT_GRACE_MINUTES):
    """Create a new token and start the grace period for every other valid one.
    Returns ``(plaintext, row)``; the plaintext is never stored."""
    grace_minutes = max(0, min(int(grace_minutes), MAX_GRACE_MINUTES))
    now = timezone.now()
    until = now + timedelta(minutes=grace_minutes)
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
        token_hash=hash_token(plaintext), hint=plaintext[-4:], created_by=user)
    logger.info("Traefik provider token ...%s generated by %s (grace %s min)",
                row.hint, getattr(user, 'username', None), grace_minutes)
    return plaintext, row


def revoke_token(row, user=None):
    if row.revoked_at is None:
        row.revoked_at = timezone.now()
        row.save(update_fields=['revoked_at'])
        logger.info("Traefik provider token ...%s revoked by %s", row.hint, getattr(user, 'username', None))

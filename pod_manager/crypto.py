"""Keys for EncryptedCharField: the current CRYPTOGRAPHY_KEY plus optional previous keys.

Each configured key string is turned into a Fernet key the same way it always was
(SHA-256 of the string, URL-safe base64), so values written before key rotation
existed still decrypt with the same key string.

    CRYPTOGRAPHY_KEY            (env DJANGO_CRYPTOGRAPHY_KEY)           encrypts and decrypts
    CRYPTOGRAPHY_KEY_PREVIOUS   (env DJANGO_CRYPTOGRAPHY_KEY_PREVIOUS)  decrypt only, newest first

New values are always encrypted with the current key. ``rotate_encryption_keys``
re-encrypts stored values with it, after which previous keys can be dropped.
See docs/key-rotation.md.
"""
import base64
import hashlib

from cryptography.fernet import Fernet, InvalidToken, MultiFernet
from django.conf import settings

__all__ = ["InvalidToken", "derive_fernet_key", "key_strings", "multi_fernet", "fernets", "which_key"]


def derive_fernet_key(raw: str) -> bytes:
    """The historical derivation: SHA-256 of the key string, URL-safe base64."""
    return base64.urlsafe_b64encode(hashlib.sha256(raw.encode()).digest())


def key_strings():
    """``(current, previous_tuple)`` from settings. A previous key equal to the current
    one is dropped. Accepts PREVIOUS as one string or a list."""
    current = settings.CRYPTOGRAPHY_KEY
    previous = getattr(settings, 'CRYPTOGRAPHY_KEY_PREVIOUS', None) or []
    if isinstance(previous, str):
        previous = [previous]
    seen = {current}
    prev = []
    for k in previous:
        if k and k not in seen:
            seen.add(k)
            prev.append(k)
    return current, tuple(prev)


_cache = {}


def fernets():
    """``[current, *previous]`` Fernet objects, cached per key set (so override_settings
    in tests and a changed environment are both honoured)."""
    current, previous = key_strings()
    cache_key = (current, previous)
    found = _cache.get(cache_key)
    if found is None:
        found = [Fernet(derive_fernet_key(k)) for k in (current, *previous)]
        _cache.clear()
        _cache[cache_key] = found
    return found


def multi_fernet():
    return MultiFernet(fernets())


def which_key(token: bytes):
    """Index of the key that decrypts ``token`` (0 = current, n = n-th previous), or None."""
    for i, f in enumerate(fernets()):
        try:
            f.decrypt(token)
            return i
        except InvalidToken:
            continue
    return None

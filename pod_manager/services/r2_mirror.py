"""Mirror subscriber audio into Cloudflare R2.

Phase 3 of the audio-mirror feature (see planned_features.txt). The single
public entry point is mirror_episode_audio(); everything else is a private
helper. The mirror is a pure ADDITIONAL consumer of the audio bytes — it never
mutates the audio (byte-exact backup) and never moves/deletes the local file it
is handed.

KEY INVARIANTS (section B / I):
  - SUBSCRIBER AUDIO ONLY. Public/Megaphone is never mirrored; dead-S3 has no
    fetchable source and is refused.
  - Key = {prefix}{network_id}/{podcast_id}/{stem}-{shorthash}.mp3, where the
    shorthash is the first 16 hex of the SHA-256 of the audio bytes. A changed
    file -> a new hash -> a new key -> a new public URL (the cache-bust token).
    An owner upload uses its own filename, unchanged, as the stem.
  - Episode.r2_url is the single source of truth. Re-versioning records the old
    key as an orphan (left in place); re-adoption clears an orphan row when a key
    becomes referenced again. Object stays immutable forever — keys never mutate.
"""

import hashlib
import logging
import tempfile
from pathlib import Path
from urllib.parse import unquote, urlparse

import requests
from botocore.exceptions import ClientError
from django.conf import settings
from django.db import transaction
from django.utils import timezone
from django.utils.text import slugify

from pod_manager.services.r2_client import (
    get_r2_client,
    key_from_public_url,
    prefixed_key,
    public_url,
)
from pod_manager.services import gdrive_download
from pod_manager.services.audio_sniff import is_audio_file
from pod_manager.services.transcription import source_audio_filename
from pod_manager.utils import validate_public_url

logger = logging.getLogger(__name__)

# Audio container extensions we strip when normalizing a filename to a stem.
_AUDIO_EXTS = {
    'mp3', 'm4a', 'm4b', 'aac', 'ogg', 'oga', 'wav', 'flac', 'opus', 'mp4', 'm4v',
}
_CONTENT_TYPE_BY_EXT = {
    'mp3': 'audio/mpeg', 'm4a': 'audio/mp4', 'm4b': 'audio/mp4',
    'aac': 'audio/aac', 'ogg': 'audio/ogg', 'oga': 'audio/ogg',
    'wav': 'audio/wav', 'flac': 'audio/flac', 'opus': 'audio/opus',
    'mp4': 'audio/mp4', 'm4v': 'audio/mp4',
}
_CACHE_CONTROL = "public, max-age=31536000, immutable"
_HASH_PREFIX_LEN = 16  # 64 bits — see section B birthday-bound rationale.


class MirrorSkipped(Exception):
    """Raised when an episode cannot/should not be mirrored (not an error):
    mirror disabled, no subscriber source, public/dead-S3 audio, etc."""


# ---------------------------------------------------------------------------
# Filename / key helpers
# ---------------------------------------------------------------------------

def _split_stem_ext(filename: str) -> tuple[str, str]:
    """Return (stem, ext) by stripping ALL trailing audio extensions.

    Many source filenames end in ".mp3.mp3"; we strip every trailing audio
    extension and keep the OUTERMOST one as the canonical container so the R2
    object gets a correct Content-Type (.m4a/.m4b stay audio/mp4). Defaults to
    "mp3" when no audio extension is present.
    """
    parts = filename.split('.')
    chosen_ext = 'mp3'
    stripped = False
    while len(parts) > 1 and parts[-1].lower() in _AUDIO_EXTS:
        if not stripped:
            chosen_ext = parts[-1].lower()
            stripped = True
        parts = parts[:-1]
    stem = '.'.join(parts) or filename
    return stem, chosen_ext


def object_key_bare(episode, content_hash: str) -> str:
    """The R2 object key WITHOUT the bucket prefix:
    {network_id}/{podcast_id}/{stem}-{shorthash}.{ext}.

    Folders are IMMUTABLE network_id/podcast_id (slug changes are free); meaning
    is carried by the readable filename stem. Reuses transcription's
    source_audio_filename() so GDrive /uc?... links resolve to episode_{pk}.mp3
    instead of a garbage "uc" stem.

    Exposed (not underscore-private) because the local WHISPER_KEEP_SOURCE_AUDIO
    copy reuses this byte-for-byte, so the on-disk mirror and the R2 object share
    one naming scheme (folders + filename) and stay in lockstep.
    """
    raw_name = source_audio_filename(episode)
    # Drop any query string / tracking prefix that slipped through.
    raw_name = unquote(urlparse(raw_name).path).rsplit('/', 1)[-1] or raw_name
    stem, ext = _split_stem_ext(raw_name)
    safe_stem = slugify(stem) or f"episode-{episode.pk}"
    shorthash = content_hash[:_HASH_PREFIX_LEN]
    return f"{episode.podcast.network_id}/{episode.podcast_id}/{safe_stem}-{shorthash}.{ext}"


_MAX_UPLOAD_NAME = 200  # characters; R2 keys allow 1024 bytes, this leaves room


def uploaded_filename(name: str) -> str:
    """An uploaded file's own name, kept as the user had it: just the final path
    component, with control characters removed, trimmed to a sane length (the
    extension is kept). Empty if nothing usable is left."""
    name = Path(str(name or '').replace('\\', '/')).name
    name = ''.join(ch for ch in name if ch.isprintable()).strip()
    if len(name) > _MAX_UPLOAD_NAME:
        stem, dot, ext = name.rpartition('.')
        if dot and len(ext) <= 10:
            name = stem[:_MAX_UPLOAD_NAME - len(ext) - 1].rstrip() + '.' + ext
        else:
            name = name[:_MAX_UPLOAD_NAME]
    return name if name not in ('', '.', '..') else ''


def upload_key_bare(episode, content_hash: str, filename: str) -> str:
    """The R2 key WITHOUT the bucket prefix for an owner-uploaded file:
    {network_id}/{podcast_id}/{stem}-{shorthash}.{ext}, where stem is the uploaded
    file's own name, unchanged (not slugified), so
    direct_016_edgar_wright_the_worlds_end.mp3 is stored as
    direct_016_edgar_wright_the_worlds_end-{shorthash}.mp3. The hash suffix is kept
    as for every mirror: a corrected re-upload under the same name gets a new URL
    (objects are cached as immutable). public_url() percent-encodes any spaces."""
    stem, ext = _split_stem_ext(filename)
    shorthash = content_hash[:_HASH_PREFIX_LEN]
    return f"{episode.podcast.network_id}/{episode.podcast_id}/{stem}-{shorthash}.{ext}"


def _object_key(episode, content_hash: str, filename: str = '') -> tuple[str, str]:
    """Build the (prefixed_key, content_type) for an episode's mirror. With a
    filename (an owner upload) the file keeps that name; otherwise the name is
    derived from the source URL."""
    if filename:
        bare = upload_key_bare(episode, content_hash, filename)
        _, ext = _split_stem_ext(filename)
    else:
        bare = object_key_bare(episode, content_hash)
        ext = bare.rsplit('.', 1)[-1]
    content_type = _CONTENT_TYPE_BY_EXT.get(ext, 'audio/mpeg')
    return prefixed_key(bare), content_type


# ---------------------------------------------------------------------------
# Byte acquisition + hashing
# ---------------------------------------------------------------------------

def _hash_file(path: Path) -> str:
    """SHA-256 hexdigest of a file, streamed (never buffers the whole file)."""
    h = hashlib.sha256()
    with path.open('rb') as fp:
        for chunk in iter(lambda: fp.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def _download_to_temp(url: str) -> tuple[Path, str]:
    """Stream a URL to a temp file, hashing as we go. Returns (path, sha256).

    SSRF-guarded with the same validator the chapter fetch uses. The audio-vs-
    non-audio check happens once at the mirror chokepoint (mirror_episode_audio),
    so both this download and a caller-supplied local_path are guarded the same
    way. Caller owns the returned temp file and must unlink it.
    """
    ok, reason = validate_public_url(url)
    if not ok:
        raise MirrorSkipped(f"refusing to fetch unsafe URL: {reason}")

    session = requests.Session()
    session.headers['User-Agent'] = gdrive_download.USER_AGENT
    resp = session.get(url, stream=True, timeout=300)
    resp.raise_for_status()
    # GDrive serves large files behind a "couldn't scan for viruses" HTML page
    # (HTTP 200); click through to the confirmed download so the real bytes stream.
    if gdrive_download.is_gdrive_url(url) and gdrive_download.looks_like_interstitial(resp):
        resp = gdrive_download.follow_confirmation(session, url, resp, 300)
        resp.raise_for_status()

    h = hashlib.sha256()
    tmp = tempfile.NamedTemporaryFile(suffix='.mp3', delete=False)
    tmp_path = Path(tmp.name)
    try:
        for chunk in resp.iter_content(chunk_size=65536):
            if not chunk:
                continue
            tmp.write(chunk)
            h.update(chunk)
        tmp.close()
    except BaseException:
        tmp.close()
        tmp_path.unlink(missing_ok=True)
        raise
    return tmp_path, h.hexdigest()


def _head_signature(url: str) -> str:
    """Cheap change-detection fingerprint via HTTP HEAD: "{etag}:{length}".

    Returns '' when HEAD is unsupported or gives us nothing usable (e.g. GDrive),
    in which case the caller falls back to mirror-once.
    """
    ok, _ = validate_public_url(url)
    if not ok:
        return ''
    try:
        resp = requests.head(url, timeout=30, allow_redirects=True)
        if not resp.ok:
            return ''
        etag = (resp.headers.get('ETag') or '').strip('"')
        length = resp.headers.get('Content-Length') or ''
        sig = f"{etag}:{length}"
        return sig if sig != ':' else ''
    except requests.RequestException:
        return ''


# ---------------------------------------------------------------------------
# R2 object helpers
# ---------------------------------------------------------------------------

def _object_exists(client, bucket: str, key: str) -> bool:
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        code = exc.response.get('Error', {}).get('Code', '')
        if code in ('404', 'NoSuchKey', 'NotFound'):
            return False
        raise


def _key_referenced_by_other(key: str, exclude_episode_id: int) -> bool:
    """True if any OTHER episode's r2_url resolves to this key (content-hash
    dedupe means a key can legitimately be shared). Cheap targeted query."""
    from pod_manager.models import Episode
    host = settings.R2_PUBLIC_HOST
    candidate_url = public_url(key)
    qs = Episode.objects.exclude(pk=exclude_episode_id).filter(r2_url__isnull=False)
    # r2_url stores the full public URL; match on exact URL (host + key).
    return qs.filter(r2_url=candidate_url).exists()


def _clear_orphan_row(key: str):
    """Re-adoption: a key is referenced again, so it is no longer an orphan."""
    from pod_manager.models import R2OrphanedObject
    R2OrphanedObject.objects.filter(key=key).delete()


def _record_orphan(key: str, episode, reason: str):
    """Record a superseded key as a deletion candidate (left in place in R2).
    No-op if the key is still referenced by some episode."""
    from pod_manager.models import R2OrphanedObject
    R2OrphanedObject.objects.get_or_create(
        key=key,
        defaults={'episode': episode, 'reason': reason, 'orphaned_at': timezone.now()},
    )


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def mirror_episode_audio(episode_id: int, local_path=None, force: bool = False, manual: bool = False,
                         filename: str = '') -> dict:
    """Mirror one episode's subscriber audio to R2.

    local_path : if given (e.g. transcription's temp MP3, or a manual owner
                 upload), upload it directly with NO re-download. Only READ;
                 never moved or deleted here.
    force      : re-mirror even if r2_url is already set / source unchanged.
    manual     : True for an owner-initiated upload (episode_detail's "Upload
                 Audio File"). Skips every check that depends on the episode's
                 EXISTING audio_url_subscriber being present/fetchable/premium —
                 that URL may be unset, or set but dead (e.g. a private feed
                 link that's since gone 404), and neither should block
                 attaching a freshly-supplied file. Requires local_path.
    filename   : with manual, the name the file was uploaded under. The R2 object
                 is named after it, unchanged ({stem}-{shorthash}.{ext}); without
                 one the name is derived from the source URL as usual.

    Returns a small result dict: {'status': 'mirrored'|'deduped'|'skipped',
    'r2_url': ..., 'key': ..., 'reason': ...}. Raises MirrorSkipped for
    not-applicable episodes so callers can log-and-continue.
    """
    from pod_manager.models import Episode

    if manual and local_path is None:
        raise ValueError("manual=True requires local_path")

    if not getattr(settings, 'R2_MIRROR_ENABLED', True):
        raise MirrorSkipped("R2_MIRROR_ENABLED is False")

    episode = Episode.objects.select_related('podcast', 'podcast__network').get(pk=episode_id)

    # SUBSCRIBER ONLY — never mirror public/Megaphone; dead-S3 has no source.
    audio_url = episode.audio_url_subscriber

    if not manual:
        if not audio_url:
            raise MirrorSkipped(f"episode {episode_id} has no subscriber audio")
        if not episode.is_premium:
            raise MirrorSkipped(f"episode {episode_id} subscriber audio is the public URL")
        origin = episode.audio_origin()
        if origin == 's3_dead':
            raise MirrorSkipped(f"episode {episode_id} source is the dead S3 bucket (unfetchable)")

    old_key = key_from_public_url(episode.r2_url) if episode.r2_url else None

    # Idempotency gate: only re-mirror when forced or when HEAD proves the source
    # changed. If we can't tell (no usable signature), mirror-once -> skip.
    # Manual uploads bypass this entirely — the existing audio_url (if any) may
    # be dead, so there's nothing to HEAD, and a fresh owner-supplied file
    # should always win.
    if manual:
        signature = None
    elif episode.r2_url and not force:
        fresh_sig = _head_signature(audio_url)
        if not (fresh_sig and episode.r2_source_signature and fresh_sig != episode.r2_source_signature):
            return {'status': 'skipped', 'r2_url': episode.r2_url, 'key': old_key,
                    'reason': 'r2_url set and source unchanged'}
        signature = fresh_sig
    else:
        signature = _head_signature(audio_url) if audio_url else None

    # Acquire bytes + content hash.
    tmp_path = None
    try:
        if local_path is not None:
            src = Path(local_path)
            if not src.exists():
                raise MirrorSkipped(f"local_path does not exist: {src}")
            content_hash = _hash_file(src)
            upload_path = src
        else:
            tmp_path, content_hash = _download_to_temp(audio_url)
            upload_path = tmp_path

        # Single audio chokepoint — a download AND a caller-supplied local_path
        # (transcription's temp MP3) both converge here, so neither can ever
        # upload a non-audio body (an HTTP-200 HTML error page: GDrive quota /
        # "couldn't scan for viruses", a Patreon login wall). Positive magic-byte
        # detection; raises MirrorSkipped so a later re-run can still succeed.
        if not is_audio_file(upload_path):
            raise MirrorSkipped(f"episode {episode_id} source is not recognized audio "
                                f"(no audio signature in header)")

        key, content_type = _object_key(
            episode, content_hash, uploaded_filename(filename) if manual else '')
        new_url = public_url(key)
        client = get_r2_client()
        bucket = settings.R2_BUCKET

        # DEDUPE + RE-ADOPTION: identical bytes+name already in R2 -> skip upload.
        if _object_exists(client, bucket, key):
            status = 'deduped'
            logger.info("r2_mirror: object already present for episode %d at %s", episode_id, key)
        else:
            client.upload_file(
                str(upload_path), bucket, key,
                ExtraArgs={'ContentType': content_type, 'CacheControl': _CACHE_CONTROL},
            )
            # Verify before committing the DB pointer (section I, strict order).
            if not _object_exists(client, bucket, key):
                raise RuntimeError(f"R2 upload verify failed for {key}")
            status = 'mirrored'
            logger.info("r2_mirror: uploaded episode %d -> %s", episode_id, key)

        # Commit pointer + clear any orphan row for the now-live key, then record
        # the superseded key as an orphan — all atomically.
        with transaction.atomic():
            episode.r2_url = new_url
            episode.r2_uploaded_at = timezone.now()
            episode.r2_source_signature = signature or ''
            episode.save(update_fields=['r2_url', 'r2_uploaded_at', 'r2_source_signature'])
            _clear_orphan_row(key)
            if old_key and old_key != key and not _key_referenced_by_other(old_key, episode_id):
                _record_orphan(old_key, episode, reason='reversion')

        return {'status': status, 'r2_url': new_url, 'key': key, 'reason': ''}
    finally:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)

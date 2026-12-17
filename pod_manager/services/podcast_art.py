"""Podcast artwork on R2: processing, storing, mirroring the feed's art, removal.

Podcast.image_upload holds the artwork as served — everywhere in the app and in the
show's RSS feed (Podcast.display_image). It is one of two things:

  - a COPY of the feed's artwork (image_source_url = the feed URL it came from).
    mirror_feed_artwork() makes it, and re-makes it when ingest sees the feed's
    image change. Nothing a creator did is ever overwritten by this.
  - a CREATOR UPLOAD (image_source_url blank). It stays until removed; removing it
    goes back to a copy of the feed's artwork.

Artwork is stored as an RGB JPEG, centre-cropped square and at most 3000px a side:
Apple Podcasts accepts JPEG/PNG only (not the WebP the app's other images use), RGB,
1400-3000px square. Smaller images are kept (a feed's art is what it is) and
reported, so a creator can be told.

Keys are versioned (podcast-art/<network>/<podcast>/v<N>.jpg, see
models.podcast_artwork_path) because the feed URL must end in .jpg and so can't carry
a ?v= cache-bust. Each store writes the NEW key, commits the row, then deletes the
previous object, so a failure at any step leaves the old artwork in place and served.
"""

import logging
from io import BytesIO

import requests
from django.core.cache import cache
from django.core.files.base import ContentFile
from django.db import transaction
from PIL import Image, ImageOps

from pod_manager.utils import validate_public_url

logger = logging.getLogger(__name__)

MAX_SIDE = 3000
APPLE_MIN_SIDE = 1400
JPEG_QUALITY = 90
MAX_DOWNLOAD_BYTES = 25 * 1024 * 1024
MAX_UPLOAD_BYTES = 25 * 1024 * 1024
DOWNLOAD_TIMEOUT = 30
USER_AGENT = 'Mozilla/5.0 (compatible; VectoBot/1.0)'


class ArtworkError(Exception):
    """The image could not be fetched or processed; the existing artwork is untouched."""


def process_artwork(fileobj):
    """Return (jpeg_bytes, side_px) for an image: first frame, EXIF orientation
    applied, transparency flattened onto white, centre-cropped square, downscaled
    to MAX_SIDE (never upscaled). Raises ArtworkError on anything unreadable."""
    try:
        with Image.open(fileobj) as img:
            img.seek(0)
            img = ImageOps.exif_transpose(img)
            if img.mode in ('RGBA', 'LA') or (img.mode == 'P' and 'transparency' in img.info):
                rgba = img.convert('RGBA')
                flat = Image.new('RGB', rgba.size, (255, 255, 255))
                flat.paste(rgba, mask=rgba.getchannel('A'))
                img = flat
            else:
                img = img.convert('RGB')
            side = min(img.size)
            left, top = (img.width - side) // 2, (img.height - side) // 2
            img = img.crop((left, top, left + side, top + side))
            if side > MAX_SIDE:
                img = img.resize((MAX_SIDE, MAX_SIDE), Image.LANCZOS)
                side = MAX_SIDE
            buf = BytesIO()
            img.save(buf, format='JPEG', quality=JPEG_QUALITY, optimize=True, progressive=True)
            return buf.getvalue(), side
    except ArtworkError:
        raise
    except Exception as exc:
        raise ArtworkError(f'not a readable image ({exc})') from exc


def invalidate_feed_artwork(podcast):
    """Drop the cached feed headers that carry the artwork URL."""
    cache.delete(f'feed_shell_public_{podcast.pk}')
    cache.delete(f'feed_shell_private_{podcast.pk}')


def store_artwork(podcast, jpeg_bytes, source_url=''):
    """Write processed artwork as the podcast's next version and commit it.

    source_url '' marks a creator upload; otherwise the feed URL it was copied from.
    The previous object is deleted only after the row points at the new one."""
    old_name = podcast.image_upload.name if podcast.image_upload else ''
    podcast.image_version = (podcast.image_version or 0) + 1
    podcast.image_upload.save('artwork.jpg', ContentFile(jpeg_bytes), save=False)
    podcast.image_source_url = source_url or ''
    podcast.save(update_fields=['image_upload', 'image_version', 'image_source_url'])
    if old_name and old_name != podcast.image_upload.name:
        _delete_object(podcast, old_name)
    invalidate_feed_artwork(podcast)


def remove_artwork(podcast):
    """Clear the stored artwork (the feed URL, if any, is shown until re-copied)."""
    old_name = podcast.image_upload.name if podcast.image_upload else ''
    podcast.image_upload = None
    podcast.image_source_url = ''
    podcast.save(update_fields=['image_upload', 'image_source_url'])
    if old_name:
        _delete_object(podcast, old_name)
    invalidate_feed_artwork(podcast)


def _delete_object(podcast, name):
    try:
        podcast.image_upload.storage.delete(name)
    except Exception as exc:  # best effort: an orphaned old version is harmless
        logger.warning('podcast_art: could not delete old artwork %s for podcast %s: %s',
                       name, podcast.pk, exc)


def download_image(url):
    """Fetch an image URL (public hosts only, size-capped). Returns the bytes."""
    ok, reason = validate_public_url(url)
    if not ok:
        raise ArtworkError(f'refusing to fetch {url}: {reason}')
    try:
        with requests.get(url, stream=True, timeout=DOWNLOAD_TIMEOUT,
                          headers={'User-Agent': USER_AGENT}) as resp:
            if resp.status_code != 200:
                raise ArtworkError(f'HTTP {resp.status_code} from {url}')
            buf = BytesIO()
            for chunk in resp.iter_content(1 << 16):
                buf.write(chunk)
                if buf.tell() > MAX_DOWNLOAD_BYTES:
                    raise ArtworkError(f'{url} is larger than {MAX_DOWNLOAD_BYTES // (1024 * 1024)} MB')
            return buf.getvalue()
    except requests.RequestException as exc:
        raise ArtworkError(f'could not fetch {url}: {exc}') from exc


def needs_mirror(podcast, force=False):
    """Why the feed's artwork should be (re)copied to R2, or None if it shouldn't."""
    if podcast.has_custom_image:
        return None
    if not podcast.image_url:
        return None
    if not podcast.image_upload:
        return 'no R2 copy yet'
    if podcast.image_source_url != podcast.image_url:
        return 'feed artwork changed'
    if force:
        return 'forced'
    return None


def mirror_feed_artwork(podcast_id, force=False):
    """Copy a podcast's feed artwork to R2 if needed. Returns a result dict:
    {'status': 'mirrored'|'skipped', 'reason': ..., 'side': px or None}.
    Raises ArtworkError if the image can't be fetched or read (nothing changes)."""
    from pod_manager.models import Podcast

    podcast = Podcast.objects.get(pk=podcast_id)
    reason = needs_mirror(podcast, force=force)
    if reason is None:
        return {'status': 'skipped', 'reason': 'custom artwork' if podcast.has_custom_image
                else ('no feed artwork' if not podcast.image_url else 'already copied'), 'side': None}
    url = podcast.image_url
    jpeg, side = process_artwork(BytesIO(download_image(url)))
    with transaction.atomic():
        podcast = Podcast.objects.select_for_update().get(pk=podcast_id)
        # Re-check under the lock: a creator may have uploaded meanwhile, or ingest
        # may have moved the feed URL on — never overwrite either.
        if podcast.has_custom_image or podcast.image_url != url:
            return {'status': 'skipped', 'reason': 'changed while fetching', 'side': None}
        store_artwork(podcast, jpeg, source_url=url)
    logger.info('podcast_art: copied feed artwork for podcast %s (%spx) from %s', podcast_id, side, url)
    return {'status': 'mirrored', 'reason': reason, 'side': side}

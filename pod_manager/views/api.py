"""
Misc API & utility endpoints: Traefik dynamic config, audio status check,
avatar preferences, custom avatar uploads, the polled feed-import streamer
(start + poll), and profile preference toggles.
"""
import logging
import os

import requests

from django.conf import settings
from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core.cache import cache
from django.core.files.base import ContentFile
from django.http import JsonResponse, HttpResponseForbidden
from django.shortcuts import redirect
from django.views.decorators.http import require_POST

from django.shortcuts import get_object_or_404

from ..models import NetworkMembership, Network, PatronProfile, Podcast, Episode, Transcript
from ..services import traefik_auth
from ..services.images import image_size_error
from ..utils import get_membership, validate_public_url

logger = logging.getLogger(__name__)


def process_mix_image_url(image_url, mix_instance):
    if not image_url: return None
    ok, reason = validate_public_url(image_url)
    if not ok:
        return reason
    try:
        res = requests.get(image_url, timeout=5)
        if res.status_code == 200:
            temp_name = os.path.basename(image_url).split('?')[0] or "cover.jpg"
            mix_instance.image_upload.save(temp_name, ContentFile(res.content), save=False)
            mix_instance.image_url = ""
            return None
        logger.warning(f"Mix image fetch returned {res.status_code} for URL: {image_url}")
        return f"Server returned status {res.status_code}."
    except requests.exceptions.RequestException as e:
        logger.warning(f"Mix image fetch failed for URL {image_url}: {e}")
        return "URL invalid or unreachable."


@login_required(login_url='/login/')
@require_POST
def update_avatar_preference(request):
    """Set the avatar source and hand back the resulting avatar URL.

    The URL is returned because the navbar avatar lives OUTSIDE #boosted-region
    (it persists across boosted swaps), so nothing re-renders it after this POST
    — the profile page pushes the new src itself. Without it the navbar keeps
    the old avatar until a full page load.
    """
    source = request.POST.get('source')
    # Validate against the model's own choices: this list used to be hardcoded
    # as patreon/discord/custom, which silently 400'd the Gravatar option the
    # profile UI offers and display_avatar honours.
    if source not in dict(NetworkMembership.AVATAR_CHOICES):
        return JsonResponse({'status': 'error', 'message': 'Invalid source'}, status=400)

    membership = get_membership(request)
    if not membership:
        return JsonResponse({'status': 'error', 'message': 'No membership'}, status=404)

    # .update() rather than .save() so the model's upload-processing save path
    # stays out of a preference-only write; mirror it onto the in-memory copy
    # so display_avatar below reflects the new source.
    NetworkMembership.objects.filter(pk=membership.pk).update(preferred_avatar_source=source)
    membership.preferred_avatar_source = source
    return JsonResponse({'status': 'success', 'avatar_url': membership.display_avatar})


@login_required(login_url='/login/')
@require_POST
def upload_custom_avatar(request):
    membership = get_membership(request)
    if membership:
        upload = request.FILES.get('custom_image_upload')
        if upload and image_size_error(upload):
            # 8 MB — an avatar is small art. Keep the existing one.
            messages.error(request, image_size_error(upload))
            return redirect('user_profile')
        if upload:
            # No pre-delete: the stable key is deterministic and storage
            # overwrites in place, so save() PUTs over any existing object —
            # an explicit delete would just add a round-trip and a momentary
            # 404 gap before the PUT lands.
            membership.custom_image_upload = upload
            membership.custom_image_url = ""

        elif request.POST.get('custom_image_url'):
            candidate_url = request.POST.get('custom_image_url').strip()
            ok, reason = validate_public_url(candidate_url)
            if not ok:
                messages.error(request, f"Avatar URL rejected: {reason}")
                return redirect('user_profile')

            membership.custom_image_url = candidate_url

            if membership.custom_image_upload:
                membership.custom_image_upload.delete(save=False)

        membership.preferred_avatar_source = 'custom'
        membership.save()
        messages.success(request, "Custom avatar updated!")

    return redirect('user_profile')


def traefik_config_api(request):
    """Dynamic config for Traefik's HTTP provider. Auth lives in
    services/traefik_auth.py: Bearer token (hashed in the DB), optional source
    allowlist, fails closed when nothing is configured."""
    ok, reason, via, token_row = traefik_auth.authenticate(request)
    ip = traefik_auth.client_ip(request)
    if not ok:
        traefik_auth.record_rejection(ip, reason, via)
        return HttpResponseForbidden("Unauthorized access.")
    traefik_auth.record_success(token_row, ip, via)

    service_url = (getattr(settings, 'TRAEFIK_SERVICE_URL', '') or '').strip()
    # A service defined in this same provider is referenced without an @provider suffix.
    service = 'vecto-service' if service_url else (
        getattr(settings, 'TRAEFIK_SERVICE', '') or 'vecto-service@file')
    middlewares = list(getattr(settings, 'TRAEFIK_MIDDLEWARES', []) or [])
    wildcard = getattr(settings, 'TRAEFIK_WILDCARD_DOMAIN', '') or ''

    routers = {}
    networks = Network.objects.exclude(custom_domain__isnull=True).exclude(custom_domain__exact='')

    for network in networks:
        router = {
            "rule": f"Host(`{network.custom_domain}`)",
            "entryPoints": ["https"],
            "service": service,
            "tls": ({} if _covered_by_wildcard(network.custom_domain, wildcard)
                    else {"certResolver": "http_resolver"}),
        }
        if middlewares:
            router["middlewares"] = list(middlewares)
        routers[f"custom-domain-{network.id}"] = router

    http = {"routers": routers}
    if service_url:
        # Always returned, even with no routers, so the service exists before the
        # first custom domain is added.
        http["services"] = {
            "vecto-service": {"loadBalancer": {"servers": [{"url": service_url}]}},
        }
    return JsonResponse({"http": http})


def _covered_by_wildcard(domain, wildcard):
    """True if ``*.<wildcard>`` (plus its apex) covers ``domain``. A wildcard
    certificate matches exactly one label, so ``a.b.<wildcard>`` is NOT covered
    and keeps its own resolver — a bare ``tls: {}`` there would serve the wrong cert."""
    if not wildcard:
        return False
    domain = domain.strip().lower().rstrip('.')
    wildcard = wildcard.strip().lower().removeprefix('*.').strip('.')
    if domain == wildcard:
        return True
    suffix = '.' + wildcard
    if not domain.endswith(suffix):
        return False
    label = domain[:-len(suffix)]
    return bool(label) and '.' not in label


@login_required(login_url='/login/')
@require_POST
def import_feed_start(request, show_id):
    """Kick a live feed import and seed its log buffer. The browser then polls
    ``import_feed_poll`` for the streamed output (polling, not SSE — more reliable
    behind gunicorn/Traefik, mirroring the admin console)."""
    get_object_or_404(Podcast, id=show_id, network=request.network)
    task_id = f"import_logs_{show_id}"
    try:
        from ..tasks import task_ingest_feed as _task_ingest_feed
    except ImportError:
        return JsonResponse(
            {'error': 'Celery/tasks unavailable in this environment. Deploy to Docker to run imports.'},
            status=503,
        )
    # Clear any prior run's buffer so a re-import starts fresh, then dispatch.
    cache.set(task_id, "data: [QUEUED] Waiting for Celery worker...\n\n", timeout=3600)
    try:
        _task_ingest_feed.delay(show_id)
    except Exception as exc:  # noqa: BLE001 — broker down → clean 503, not a 500
        cache.delete(task_id)
        logger.warning("import_feed_start: could not enqueue show %s: %s", show_id, exc, exc_info=True)
        return JsonResponse(
            {'error': 'Celery broker unavailable — the import could not be queued.'}, status=503,
        )
    return JsonResponse({'ok': True})


@login_required(login_url='/login/')
def import_feed_poll(request, show_id):
    """Return the live import log delta since ``offset`` (polling delivery).

    Shape ``{chunk, offset, done}``; the buffer is the same SSE-framed cache key the
    worker writes (``import_logs_{show_id}``), so the client parses ``data: …\\n\\n``
    frames and stops on ``[DONE]``."""
    get_object_or_404(Podcast, id=show_id, network=request.network)
    task_id = f"import_logs_{show_id}"
    try:
        offset = int(request.GET.get('offset', 0))
    except (TypeError, ValueError):
        offset = 0
    buf = cache.get(task_id, "") or ""
    chunk = buf[offset:] if offset <= len(buf) else buf
    return JsonResponse({'chunk': chunk, 'offset': len(buf), 'done': "[DONE]" in buf})


def check_audio_status(request):
    """Async endpoint for the frontend to verify MP3 reachability without blocking page loads."""
    url = request.GET.get('url')
    if not url:
        return JsonResponse({'reachable': False})
    # Endpoint is publicly callable, so the URL is fully attacker-controlled —
    # block redirects and any URL that resolves to a non-public address.
    ok, _ = validate_public_url(url)
    if not ok:
        return JsonResponse({'reachable': False})
    try:
        # allow_redirects=False so a redirect chain can't bounce us into a
        # private network the initial host wouldn't have allowed.
        res = requests.head(url, timeout=3, allow_redirects=False)
        return JsonResponse({'reachable': res.status_code < 400})
    except requests.RequestException:
        return JsonResponse({'reachable': False})


@login_required(login_url='/login/')
@require_POST
def toggle_totp_mode(request):
    mode = request.POST.get('mode', '')
    if mode not in (PatronProfile.TOTP_REPLACE, PatronProfile.TOTP_MFA):
        return JsonResponse({'error': 'Invalid mode'}, status=400)

    if mode == PatronProfile.TOTP_MFA and not request.user.totpdevice_set.filter(confirmed=True).exists():
        return JsonResponse({'error': 'No authenticator configured'}, status=400)

    profile, _ = PatronProfile.objects.get_or_create(user=request.user)
    profile.totp_mode = mode
    profile.save(update_fields=['totp_mode'])
    logger.info(f"TOTP mode set to '{mode}' for user {request.user.username}")
    return JsonResponse({'ok': True, 'totp_mode': mode})


@require_POST
def backfill_transcripts_api(request):
    """
    Staff-only endpoint to queue transcript backfill for a podcast or all podcasts.

    POST body (JSON):
        podcast_slug   str | null   Filter to a single podcast. Null/omit = all.
        stagger        int          Celery countdown seconds between dispatches (default 30).
        model          str | null   Whisper model override (e.g. 'large'). Null = use defaults.
        language       str | null   Language code override (e.g. 'es'). Null = use defaults.
        initial_prompt str | null   Vocabulary hint override. Null = use defaults.
        min_speakers   int | null   Min speaker count override. Null = use defaults.
        num_speakers   int | null   Expected speaker count override. Null = use defaults.
        max_speakers   int | null   Max speaker count override. Null = use defaults.

    Episodes are only queued if they have subscriber audio and no completed/pending/processing
    transcript. Failed transcripts are re-queued.

    Returns: {"queued": N, "podcast": slug|"all"}
    """
    if not request.user.is_staff:
        return JsonResponse({'error': 'Forbidden'}, status=403)

    import json as _json
    try:
        body = _json.loads(request.body or '{}')
    except ValueError:
        return JsonResponse({'error': 'Invalid JSON'}, status=400)

    podcast_slug = body.get('podcast_slug') or None

    # Collect optional transcription overrides — only pass non-null values
    transcription_kwargs = {}
    for key in ('model', 'language', 'initial_prompt'):
        val = body.get(key)
        if val is not None and str(val).strip():
            transcription_kwargs[key] = str(val).strip()
    for key in ('min_speakers', 'num_speakers', 'max_speakers'):
        val = body.get(key)
        if val is not None:
            try:
                transcription_kwargs[key] = int(val)
            except (TypeError, ValueError):
                pass

    if podcast_slug:
        try:
            podcast = Podcast.objects.get(slug=podcast_slug)
        except Podcast.DoesNotExist:
            return JsonResponse({'error': f'Podcast not found: {podcast_slug}'}, status=404)

    from django.db.models import Q
    episodes = (
        Episode.objects
        .select_related('podcast__network')
        .filter(audio_url_subscriber__isnull=False)
        .exclude(audio_url_subscriber='')
        .filter(
            Q(transcript__isnull=True) | Q(transcript__status=Transcript.Status.FAILED)
        )
        .order_by('pub_date')
    )
    if podcast_slug:
        episodes = episodes.filter(podcast__slug=podcast_slug)

    from pod_manager.tasks import transcribe_episode
    from pod_manager.services.transcription import run_transcription, route_transcription
    from django.utils import timezone

    episode_list = list(episodes)
    queued = 0
    for ep in episode_list:
        Transcript.objects.update_or_create(
            episode=ep,
            defaults={
                'status': Transcript.Status.PENDING,
                'requested_at': timezone.now(),
                'error_message': None,
            },
        )
        if settings.IS_IDE:
            run_transcription(ep.pk, **transcription_kwargs)
        else:
            queue, priority = route_transcription(ep, model=transcription_kwargs.get('model'))
            transcribe_episode.apply_async(
                args=[ep.pk],
                kwargs=transcription_kwargs,
                queue=queue,
                priority=priority,
            )
        queued += 1

    # When source audio retention is on, also verify completed episodes have their files.
    audio_checked = 0
    if settings.WHISPER_KEEP_SOURCE_AUDIO:
        from pod_manager.tasks import task_ensure_source_audio
        completed = (
            Episode.objects
            .filter(audio_url_subscriber__isnull=False)
            .exclude(audio_url_subscriber='')
            .filter(transcript__status=Transcript.Status.COMPLETED)
        )
        if podcast_slug:
            completed = completed.filter(podcast__slug=podcast_slug)
        for ep in completed:
            task_ensure_source_audio.apply_async(args=[ep.pk])
            audio_checked += 1

    logger.info(
        "backfill_transcripts_api: queued=%d audio_checked=%d podcast=%s by %s",
        queued, audio_checked, podcast_slug or 'all', request.user.username,
    )
    return JsonResponse({'queued': queued, 'audio_checked': audio_checked, 'podcast': podcast_slug or 'all'})


@require_POST
@login_required
def retranscribe_episode_api(request, episode_id):
    """Queue a forced re-transcription for a single episode.

    Network-owner only. Accepts optional transcription overrides in POST body.
    Resets transcript to pending and re-queues regardless of current status.

    POST body (JSON):
        model, language, initial_prompt, min_speakers, num_speakers, max_speakers
        priority   "high" | "default" | "low"   queue priority (default if omitted)
    """
    import json as _json
    ep = get_object_or_404(Episode, id=episode_id)
    if not ep.podcast.network.owners.filter(id=request.user.id).exists():
        return JsonResponse({'error': 'Forbidden'}, status=403)

    if not ep.audio_url_subscriber:
        return JsonResponse({'error': 'Episode has no subscriber audio'}, status=400)

    try:
        body = _json.loads(request.body or '{}')
    except ValueError:
        return JsonResponse({'error': 'Invalid JSON'}, status=400)

    transcription_kwargs = {}
    for key in ('model', 'language', 'initial_prompt'):
        val = body.get(key)
        if val is not None and str(val).strip():
            transcription_kwargs[key] = str(val).strip()
    for key in ('min_speakers', 'num_speakers', 'max_speakers'):
        val = body.get(key)
        if val is not None:
            try:
                transcription_kwargs[key] = int(val)
            except (TypeError, ValueError):
                pass

    # Optional explicit audio source (R2 / private / public). Default null =
    # current behavior (cache-or-subscriber). A chosen source forces a fresh
    # download from it and clears the cached file. Must be one of THIS episode's
    # own audio URLs — validate here for a clean 400 (run_transcription re-checks).
    audio_source_url = body.get('audio_source_url')
    if audio_source_url is not None and str(audio_source_url).strip():
        audio_source_url = str(audio_source_url).strip()
        allowed = {u for u in (ep.r2_url, ep.audio_url_subscriber, ep.audio_url_public) if u}
        if audio_source_url not in allowed:
            return JsonResponse({'error': 'Invalid audio source for this episode'}, status=400)
        transcription_kwargs['audio_source_url'] = audio_source_url

    # Priority level (high|default|low). route_transcription maps it to the
    # right queue + Redis priority band for the episode's effective model.
    level = str(body.get('priority', '')).lower()
    if level not in ('high', 'default', 'low'):
        level = 'default'

    from pod_manager.models import Transcript
    transcript, _ = Transcript.objects.get_or_create(episode=ep)
    transcript.status = Transcript.Status.PENDING
    transcript.error_message = None
    transcript.save(update_fields=['status', 'error_message'])

    from pod_manager.tasks import transcribe_episode
    from pod_manager.services.transcription import run_transcription, route_transcription
    if settings.IS_IDE:
        run_transcription(ep.pk, **transcription_kwargs)
        queue = priority = None
    else:
        queue, priority = route_transcription(ep, level=level, model=transcription_kwargs.get('model'))
        transcribe_episode.apply_async(args=[ep.pk], kwargs=transcription_kwargs, queue=queue, priority=priority)

    logger.info(
        "retranscribe_episode_api: episode %d re-queued by %s (level=%s, queue=%s, priority=%s, kwargs=%s)",
        ep.pk, request.user.username, level, queue, priority, transcription_kwargs,
    )
    return JsonResponse({'status': 'queued', 'episode_id': ep.pk})

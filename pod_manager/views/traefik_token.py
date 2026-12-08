"""Superuser page for the Traefik HTTP-provider token (docs/traefik-provider-auth.md).

GET  /admin-console/traefik-token/                    status page
POST /admin-console/traefik-token/generate/           new token, shown once in the response
POST /admin-console/traefik-token/<id>/revoke/        revoke one token now
"""
from django.shortcuts import get_object_or_404, redirect, render
from django.utils import timezone
from django.utils.cache import add_never_cache_headers
from django.views.decorators.http import require_GET, require_POST

from ..models import TraefikProviderRejection, TraefikProviderToken
from ..services import traefik_auth
from .staff import superuser_required


def _context(new_token=None, new_row=None, error=None):
    now = timezone.now()
    tokens = list(TraefikProviderToken.objects.select_related('created_by')[:20])
    for t in tokens:
        t.valid = t.is_valid(now)
    managed = bool(tokens) or traefik_auth.db_managed()
    env_set = bool(traefik_auth.env_token())
    last_fetch = (TraefikProviderToken.objects.exclude(last_used_at__isnull=True)
                  .order_by('-last_used_at').first())
    nets, cidrs_configured = traefik_auth.allowed_networks()
    return {
        'tokens': tokens,
        'valid_count': sum(1 for t in tokens if t.valid),
        'managed': managed,
        'env_set': env_set,
        'env_in_use': env_set and not managed,
        'env_ignored': env_set and managed,
        'last_fetch': last_fetch,
        'rejections': TraefikProviderRejection.objects.all()[:traefik_auth.REJECTIONS_KEPT],
        'cidrs': [str(n) for n in nets],
        'cidrs_configured': cidrs_configured,
        'grace_choices': traefik_auth.GRACE_CHOICES,
        'default_grace': traefik_auth.DEFAULT_GRACE_MINUTES,
        'new_token': new_token,
        'new_row': new_row,
        'error': error,
    }


def _render(request, **kw):
    response = render(request, 'pod_manager/traefik_token.html', _context(**kw))
    add_never_cache_headers(response)  # the generate response carries the plaintext token
    return response


@superuser_required
@require_GET
def traefik_token_page(request):
    return _render(request)


@superuser_required
@require_POST
def traefik_token_generate(request):
    try:
        grace = int(request.POST.get('grace_minutes', traefik_auth.DEFAULT_GRACE_MINUTES))
    except (TypeError, ValueError):
        return _render(request, error="Pick a grace period.")
    if grace not in {m for m, _ in traefik_auth.GRACE_CHOICES}:
        return _render(request, error="Pick a grace period.")
    plaintext, row = traefik_auth.generate_token(request.user, grace)
    # Rendered, not redirected: the plaintext exists only in this response.
    return _render(request, new_token=plaintext, new_row=row)


@superuser_required
@require_POST
def traefik_token_revoke(request, token_id):
    row = get_object_or_404(TraefikProviderToken, pk=token_id)
    traefik_auth.revoke_token(row, request.user)
    return redirect('traefik_token_page')

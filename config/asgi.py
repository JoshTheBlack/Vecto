"""
ASGI config for config project.

It exposes the ASGI callable as a module-level variable named ``application``.

For more information on this file, see
https://docs.djangoproject.com/en/6.0/howto/deployment/asgi/
"""

################################################################################
# SECURITY: REMOTE_ADDR MUST STAY THE REAL TCP PEER.
#
# Traefik provider auth in network mode (TRAEFIK_AUTH_MODE=network, see
# docs/traefik-provider-auth.md) trusts request.META['REMOTE_ADDR'] and nothing
# else. Do NOT wrap `application` in anything that rewrites the client address
# from request headers: a ProxyFix-style wrapper, ProxyHeadersMiddleware,
# Hypercorn/uvicorn --forwarded-allow-ips / proxy-headers options, or a Django
# middleware that copies X-Forwarded-For / Forwarded / X-Real-IP into
# REMOTE_ADDR. Any of these lets a caller pick its own address and BREAKS
# network mode. Code that wants the end user's IP reads X-Forwarded-For itself
# (pod_manager/security.py) and must never feed it back into REMOTE_ADDR.
################################################################################
import os

from django.core.asgi import get_asgi_application

os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'config.settings')

application = get_asgi_application()

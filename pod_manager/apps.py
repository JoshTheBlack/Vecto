from django.apps import AppConfig


class PodManagerConfig(AppConfig):
    name = 'pod_manager'

    def ready(self):
        # Warn once per process about Traefik provider auth misconfiguration
        # (mode unset, no usable CIDRs, a leftover TRAEFIK_API_TOKEN). No DB access.
        from .services import traefik_auth
        traefik_auth.log_startup_config()

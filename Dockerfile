# Docker's official python image, pulled from its AWS Public ECR mirror (same digests as
# Docker Hub): CI runners share IPs and Docker Hub refuses their anonymous pulls.
FROM public.ecr.aws/docker/library/python:3.12-slim

# Prevent Python from writing .pyc files and keep stdout unbuffered for Docker logs
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Install system dependencies (wkhtmltopdf for invoices, libpq-dev for postgres)
# wkhtmltopdf was removed from Debian bookworm repos — install from official release
RUN apt-get update && apt-get install -y \
    gcc \
    libpq-dev \
    tzdata \
    wget \
    fontconfig \
    libxrender1 \
    xfonts-75dpi \
    xfonts-base \
    nano \
    gnupg \
    lsb-release \
    && install -d /usr/share/postgresql-common/pgdg \
    && wget -qO /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc https://www.postgresql.org/media/keys/ACCC4CF8.asc \
    && echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" > /etc/apt/sources.list.d/pgdg.list \
    && apt-get update && apt-get install -y postgresql-client-15 \
    && wget -q https://github.com/wkhtmltopdf/packaging/releases/download/0.12.6.1-3/wkhtmltox_0.12.6.1-3.bookworm_amd64.deb \
    && apt-get install -y ./wkhtmltox_0.12.6.1-3.bookworm_amd64.deb \
    && rm wkhtmltox_0.12.6.1-3.bookworm_amd64.deb \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

# Fail the build if the dependency set is broken: inconsistent metadata, or a module
# the Celery worker imports at startup is missing (kombu 5.7 needs `packaging`).
RUN pip check \
    && python -c "import kombu.transport.redis, celery, django_celery_beat, redis, packaging"

COPY . /app/

# Expose port 8000 for Hypercorn
EXPOSE 8000

# Start Hypercorn using your ASGI config.
# SECURITY: no proxy-header options here (no --forwarded-allow-ips, proxy-headers or
# similar). REMOTE_ADDR must be the real TCP peer: Traefik provider auth in network
# mode trusts it (see config/asgi.py and docs/traefik-provider-auth.md). The same
# applies to the `command:` overrides in docker-compose.yml.
CMD ["hypercorn", "config.asgi:application", "--bind", "0.0.0.0:8000"]
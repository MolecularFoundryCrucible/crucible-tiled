# crucible-tiled: Tiled serving Crucible datasets (see README.md).
#
#   docker build -t crucible-tiled:dev .
#   docker run --rm -p 8000:8000 -e CRUCIBLE_URL=https://crucible.example.org/api/v4 \
#     -v crucible-tiled-cache:/cache crucible-tiled:dev
#
# Runs as an unprivileged user and writes only to /cache (local copies of files) and /tmp,
# so it can run with a read-only root filesystem.

FROM ghcr.io/astral-sh/uv:0.13.9@sha256:d3b601f0c7b118bc1753febf7c41cc80981df678445e0254284eecf84db79a7d AS uv

FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64 AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/app/.venv
WORKDIR /app
# Dependencies first, so code changes do not reinstall them.
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-project
COPY README.md ./
COPY crucible_tiled ./crucible_tiled
# --reinstall-package: uv's cache decides whether to rebuild a local project from
# pyproject.toml alone, so without it a code change can reuse a stale wheel.
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable --reinstall-package crucible-tiled

FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64
RUN groupadd --system --gid 10001 tiled \
 && useradd --system --uid 10001 --gid tiled --home-dir /nonexistent --shell /usr/sbin/nologin tiled \
 && mkdir -p /cache \
 && chown tiled:tiled /cache
COPY --from=build /app/.venv /app/.venv
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp \
    CRUCIBLE_TILED_CACHE_DIR=/cache \
    PROMETHEUS_MULTIPROC_DIR=/tmp/prometheus \
    UVICORN_HOST=0.0.0.0 \
    UVICORN_PORT=8000 \
    WEB_CONCURRENCY=2
USER tiled
VOLUME /cache
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=4)"]
# Prometheus keeps per-process metrics in PROMETHEUS_MULTIPROC_DIR when there are several
# workers; it must exist and start empty.
CMD ["sh", "-c", "rm -rf \"$PROMETHEUS_MULTIPROC_DIR\" && mkdir -p \"$PROMETHEUS_MULTIPROC_DIR\" && exec uvicorn --factory crucible_tiled.app:create_app --proxy-headers"]

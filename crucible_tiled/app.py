"""Build the ASGI app: Tiled serving CrucibleTree, behind the credential middleware.

Run it with uvicorn's factory mode:

    CRUCIBLE_URL=https://crucible.lbl.gov/api/v4 CRUCIBLE_TILED_CACHE_DIR=/var/cache/crucible-tiled \\
    uvicorn --factory crucible_tiled.app:create_app --port 8000

Settings (environment variables). Sizes take bytes, "500G" or "80%" (of the cache volume):

    CRUCIBLE_URL                    Crucible API base URL (required): https://host/api/v4, or the
                                    API's internal address, e.g. http://api:8000 in crucible-selfhost
    CRUCIBLE_TILED_CACHE_DIR        where local copies of files are kept (required)
    CRUCIBLE_TILED_CACHE_MAX        cache budget (default 80%)
    CRUCIBLE_TILED_CACHE_LOW_WATER  evict down to this when the budget is reached (default 7/8 of the budget)
    CRUCIBLE_TILED_CACHE_MIN_FREE   free space the volume must keep (default 1G)
    CRUCIBLE_TILED_STORAGE_CONNECT_TO
                                    optional host:port=host:port[,...]: download signed URLs for the
                                    first address by connecting to the second, keeping the Host
                                    header (plain HTTP only; see local_cache.parse_connect_to)
    CRUCIBLE_TILED_VERIFY_SHA256    "warn" (default): log and count content that does not match the
                                    sha256 in Crucible's record, which is the uploader's unverified
                                    claim, and serve it; "strict": refuse it
    CRUCIBLE_TILED_DOWNLOAD_WAIT    seconds a request waits for a copy before 503 + Retry-After while
                                    the copy continues (default 45; keep under the proxy's timeout)
    CRUCIBLE_TILED_COPY_MAX         HDF5 files larger than this are read in byte ranges through their
                                    signed URL instead of copied first (default 2G; empty: copy all)
    CRUCIBLE_TILED_RANGE_READS      "auto" (default): range-read large HDF5 files when the signed URL
                                    serves byte ranges and the installed Tiled is a tested version,
                                    else copy them; "off": copy every file
    CRUCIBLE_TILED_BACKGROUND_COPY  "true": also copy range-read files in the background, so later
                                    requests read the local copy (default false)

uvicorn's own options can also be set as UVICORN_* variables (UVICORN_ROOT_PATH=/tiled when served
under a path prefix), and WEB_CONCURRENCY sets the number of worker processes.
"""

from __future__ import annotations

import os

from tiled.config import Authentication
from tiled.server.app import build_app

from .credentials import CrucibleCredentialsMiddleware
from . import remote_hdf5
from .login_page import LoginPage
from .tree import CrucibleTree


def create_app(crucible_url: str | None = None, *, cache_dir: str | None = None, max_bytes=None, low_water_bytes=None,
               min_free_bytes=None, storage_connect_to=None, verify_sha256=None, download_wait=None,
               copy_max=None, range_reads=None, background_copy=None, transport=None):
    env = os.environ.get
    tree = CrucibleTree(
        crucible_url or os.environ["CRUCIBLE_URL"],
        cache_dir or os.environ["CRUCIBLE_TILED_CACHE_DIR"],
        max_bytes=max_bytes or env("CRUCIBLE_TILED_CACHE_MAX", "80%"),
        low_water_bytes=low_water_bytes or env("CRUCIBLE_TILED_CACHE_LOW_WATER"),
        min_free_bytes=min_free_bytes if min_free_bytes is not None else env("CRUCIBLE_TILED_CACHE_MIN_FREE", "1G"),
        storage_connect_to=storage_connect_to if storage_connect_to is not None else env("CRUCIBLE_TILED_STORAGE_CONNECT_TO"),
        verify_sha256=verify_sha256 or env("CRUCIBLE_TILED_VERIFY_SHA256", "warn"),
        download_wait=download_wait if download_wait is not None else env("CRUCIBLE_TILED_DOWNLOAD_WAIT", "45"),
        copy_max=copy_max if copy_max is not None else env("CRUCIBLE_TILED_COPY_MAX", "2G"),
        range_reads=range_reads or env("CRUCIBLE_TILED_RANGE_READS", "auto"),
        background_copy=background_copy if background_copy is not None
        else env("CRUCIBLE_TILED_BACKGROUND_COPY", "false").lower() in ("1", "true", "yes"),
        transport=transport,
    )
    # Tiled's HDF5 adapter patches (remote_hdf5.py): range reads, and direct h5py slices for copies too.
    remote_hdf5.available()
    # No Tiled authentication and no Tiled access policy: Crucible decides access.
    # allow_anonymous_access lets requests through Tiled's single-user check, after
    # the middleware has taken the caller's credential off them.
    tiled_app = build_app(tree, authentication=Authentication(allow_anonymous_access=True))
    # /login: a sign-in page for Tiled's web interface (login_page.py).
    app = LoginPage(MetricsEndpoint(CrucibleCredentialsMiddleware(tiled_app)))
    app.tiled_app = tiled_app
    app.tree = tree
    return app


class MetricsEndpoint:
    """Prometheus metrics at /metrics: Tiled's request metrics and the cache's.

    Tiled's own /api/v1/metrics needs a "metrics" scope, which this deployment (no Tiled
    authentication) never grants. Like Crucible's, these metrics are for the internal
    network: the reverse proxy must not route /metrics (deploy/site-tiled.caddy blocks it).
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and _local_path(scope) == "/metrics":
            from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, CollectorRegistry, generate_latest

            if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
                from prometheus_client import multiprocess

                registry = CollectorRegistry()
                multiprocess.MultiProcessCollector(registry)
            else:
                registry = REGISTRY
            body = generate_latest(registry)
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-type", CONTENT_TYPE_LATEST.encode()), (b"cache-control", b"no-store")]})
            await send({"type": "http.response.body", "body": body})
            return
        await self.app(scope, receive, send)

    def __getattr__(self, name):
        return getattr(self.app, name)


def _local_path(scope) -> str:
    """The request path without the root path (uvicorn may or may not include it in path)."""
    path, root = scope.get("path", ""), scope.get("root_path", "")
    return path[len(root):] if root and path.startswith(root) else path

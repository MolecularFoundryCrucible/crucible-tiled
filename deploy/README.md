# Deploying crucible-tiled

crucible-tiled runs as its own service next to the Crucible API. It is Tiled, unmodified, serving a Crucible-backed tree.

| It needs | |
|---|---|
| The Crucible API | Reached over HTTP: the public URL, or the API's internal address |
| The object store | Reached only through the signed download URLs Crucible returns |
| A volume for the cache | Copies of the files it serves. Size it with `CRUCIBLE_TILED_CACHE_MAX` |

It needs no database and no storage credentials. Each caller's Crucible API key or access token is passed to Crucible on every request, so Crucible decides what each caller can read.

## Image

```bash
docker build -t crucible-tiled:dev .     # in the repository root
```

The image installs the locked dependencies, including Tiled 0.2.23 from PyPI, and runs uvicorn as an unprivileged user (uid 10001):
- **Writes:** only `/cache` and `/tmp`, so it runs with a read-only root filesystem.
- **Health check:** `GET /healthz`.
- **Metrics:** Prometheus at `/metrics` (Tiled's request metrics and the cache's). This endpoint is for the internal network; don't route it publicly.

| Variable | Default | |
|---|---|---|
| `CRUCIBLE_URL` | (required) | Crucible API base: `https://crucible.example.org/api/v4`, or an internal address such as `http://api:8000` |
| `CRUCIBLE_TILED_CACHE_DIR` | `/cache` | |
| `CRUCIBLE_TILED_CACHE_MAX` | `80%` | Cache budget, as bytes, `500G` or a percentage of the volume |
| `CRUCIBLE_TILED_CACHE_LOW_WATER` | ⅞ of the budget | Evict down to this when the budget is reached |
| `CRUCIBLE_TILED_CACHE_MIN_FREE` | `1G` | Free space the volume must keep |
| `CRUCIBLE_TILED_STORAGE_CONNECT_TO` | (none) | `host:port=host:port`: download signed URLs for the first address by connecting to the second, keeping the original `Host` header. Plain HTTP only |
| `WEB_CONCURRENCY` | `2` | Worker processes. They share the cache safely |
| `UVICORN_ROOT_PATH` | (none) | The path prefix the proxy serves it under, e.g. `/tiled` |
| `UVICORN_FORWARDED_ALLOW_IPS` | `127.0.0.1` | Proxies whose `X-Forwarded-*` headers are trusted |

## With crucible-selfhost's Docker Compose bundle

`compose.tiled.yaml` adds a `tiled` service to the [crucible-selfhost](https://github.com/MolecularFoundryCrucible/crucible-selfhost) bundle, and `site-tiled.caddy` routes `/tiled/` to it. The setup below was tested with crucible-selfhost at `f8ab20f` (API 4.3.0).

1. Build the image, as above, or set `CRUCIBLE_TILED_IMAGE` to an image you published.
2. Copy the Caddy route into the bundle. The bundle's Caddyfile imports `local/site-*.caddy`:
   ```bash
   cp deploy/site-tiled.caddy /path/to/crucible-selfhost/compose/local/
   ```
3. In the bundle's `.env`, add this file to `COMPOSE_FILE`, using its absolute path:
   ```
   COMPOSE_FILE=compose.yaml:/path/to/crucible-tiled/deploy/compose.tiled.yaml
   ```
   Keep any other files you already list, such as `compose.hub.yaml`.
4. Start it:
   ```bash
   docker compose up -d --wait
   curl http://localhost:8080/tiled/api/v1/
   ```
5. Connect with a Crucible API key:
   ```python
   from tiled.client import from_uri
   c = from_uri("http://localhost:8080/tiled", api_key="crucible_...")
   list(c["datasets"])
   ```

How the overlay is set up:
- **API calls** go to `http://api:8000` on the bundle's `crucible` network, without going through the proxy.
- **File downloads.** Signed URLs carry the bundle's public address, `http://localhost:8080` by default, and inside the container that address is the container itself. So the overlay sets `CRUCIBLE_TILED_STORAGE_CONNECT_TO=localhost:8080=proxy:80`. The download connects to the proxy, sends `Host: localhost:8080`, and the store's signature check passes.
- **With a public HTTPS address** (`CRUCIBLE_PUBLIC_URL`) that the container can reach, set `CRUCIBLE_TILED_STORAGE_CONNECT_TO=` (empty) in `.env`. The same applies with external S3 storage whose `public_url` the container can reach.
- **The `tiled-cache` volume** only holds copies. Deleting it is safe: files are downloaded again when they are next read.
- **Routing:** the proxy returns 404 for `/tiled/metrics` and `/tiled/api/v1/metrics`. Request bodies are limited to 1 MiB, because the service is read-only.

To remove it, take the file out of `COMPOSE_FILE`, delete `local/site-tiled.caddy`, then run `docker compose up -d --wait --remove-orphans` and `docker volume rm <project>_tiled-cache`.

## Testing a deployment

`tests/test_selfhost.py` can test a running service instead of starting one. Seed the deployment first (see the main README), then:

```bash
CRUCIBLE_TILED_URL=http://localhost:8080/tiled CRUCIBLE_SELFHOST_CONFIG=selfhost.json uv run pytest tests/test_selfhost.py
```

Run this way, one test is skipped, because it inspects the cache of an in-process server.

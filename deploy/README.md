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
| `CRUCIBLE_TILED_DOWNLOAD_WAIT` | `45` | Seconds a request waits for a file to be copied. After that it gets `503` with `Retry-After` while the copy continues, and the Tiled client retries. Keep it under the proxy's upstream timeout |
| `CRUCIBLE_TILED_COPY_MAX` | `2G` | HDF5 files larger than this are read in byte ranges through their signed URL, with Tiled's own HDF5 adapter, instead of being copied first. Every other format, and HDF5 files up to this size, are copied. Empty: copy every file |
| `CRUCIBLE_TILED_RANGE_READS` | `auto` | `auto`: range-read large HDF5 files when the signed URL serves byte ranges and the installed Tiled is a version the patches were tested with; otherwise copy them. `off`: copy every file |
| `CRUCIBLE_TILED_BACKGROUND_COPY` | `false` | `true`: also copy range-read files in the background, so later requests read a local copy |
| `CRUCIBLE_TILED_VERIFY_SHA256` | `warn` | Crucible's `sha256_hash` is the uploader's claim, which the API never checks. `warn` logs and counts a mismatch (`crucible_tiled_cache_sha256_mismatches`) and serves the file anyway; `strict` refuses it. A size mismatch is always refused |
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

## Behind a production front door

These points come from checking the plan against the Molecular Foundry's GKE deployment:
- **Network access to the API.** crucible-tiled calls the API directly. If network policies admit only the front-door proxy to the API pods, add a rule for the crucible-tiled pods. Calling the public URL instead works, but sends every call through the CDN and the proxy.
- **Signed URLs.** Google Cloud Storage and S3 signed URLs are public HTTPS addresses, so no `CRUCIBLE_TILED_STORAGE_CONNECT_TO` is needed; the pod only needs outbound HTTPS. The service holds no storage credentials.
- **Timeouts.** A request for a file that isn't cached yet waits up to `CRUCIBLE_TILED_DOWNLOAD_WAIT` seconds. Keep that under the proxy's upstream read timeout (nginx defaults to 60 s) and the CDN's limit (Cloudflare cuts proxied requests at about 100 s). Larger files then return 503 while they copy, and are cached for the retry. Users can let the Tiled client wait longer with `TILED_RETRY_TIMEOUT=600`.
- **Logs.** A credential sent as `?api_key=` is part of the URL. A proxy access log that records `$request` or `$request_uri` would store it, so log the path only (`$uri`) for `/tiled/`. Clients should prefer the `Authorization` header, which is what `from_uri(..., api_key=...)` sends.
- **Cache volume.** Give the pod a persistent volume for `/cache` and run one replica per volume. Replicas with separate volumes each download their own copies.
- **Image architecture.** Build for the nodes' architecture, e.g. `docker buildx build --platform linux/amd64`.
- **Forwarded headers.** Set `UVICORN_FORWARDED_ALLOW_IPS` to the proxy's address, and `UVICORN_ROOT_PATH` to the path prefix the proxy serves it under.

## Testing a deployment

`tests/test_selfhost.py` can test a running service instead of starting one. Seed the deployment first (see the main README), then:

```bash
CRUCIBLE_TILED_URL=http://localhost:8080/tiled CRUCIBLE_SELFHOST_CONFIG=selfhost.json uv run pytest tests/test_selfhost.py
```

Run this way, one test is skipped, because it inspects the cache of an in-process server.

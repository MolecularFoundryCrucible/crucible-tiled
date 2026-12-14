# crucible-tiled

Serving data via Tiled from the Crucible data platform

This package serves Crucible datasets through [Tiled](https://github.com/bluesky/tiled). Tiled reads Crucible **live through its REST API** using **each caller's own Crucible credential**, so Crucible's permission checks decide what each caller can see. There is no metadata sync and no copy of permissions in Tiled.

Tiled's adapters read local files, so files are read in one of two ways:
- **Copied on first access.** Most files are **copied from object storage to a local cache on the server** and read with **Tiled's own adapters**: HDF5, TIFF, CSV, Parquet, Excel, NPY, NetCDF, and the rest of Tiled's formats. The cache has a size budget and evicts the least recently used copies when it fills.
- **Read in byte ranges.** Large HDF5 files are read in byte ranges through their signed URL, still with Tiled's own HDF5 adapter, so a slice fetches only what it needs (see "Large HDF5 files").

The Molecular Foundry runs it on staging at `https://staging.crucible.lbl.gov/tiled/`, deployed from [mf-crucible-deploy](https://github.com/MolecularFoundryCrucible/mf-crucible-deploy).

```python
from tiled.client import from_uri
c = from_uri("https://staging.crucible.lbl.gov/tiled", api_key=CRUCIBLE_API_KEY)   # an ordinary Crucible API key
ds = c["datasets"]["<dataset mfid>"]
ds.metadata["scientific_metadata"]
ds.metadata["samples"]                     # the dataset's samples, with their own scientific metadata
ds["scan.h5"]["measurement/hyperspec/spec_map"][50, 50, :]
ds["image.tif"].read()

s = c["samples"]["<sample mfid>"]
s.metadata["parents"], s.metadata["children"]
list(s["datasets"])                        # the sample's datasets, browsable like c["datasets"]

p = c["projects"]["<project_id>"]          # list(c["projects"]): your projects
p.metadata["crucible"]["title"]
list(p["datasets"]), list(p["samples"])   # what of the project you may read
```

**Tiled's web interface** is at `/tiled/ui/browse/`. Sign in first at **`/tiled/login`**: paste a Crucible API key, and the page checks it with Crucible, stores it in the browser where the web interface reads it, and opens the browser view. "Sign out" there removes it. The web interface ignores `?api_key=` in the page address, so without signing in it silently shows the signed-out view. The key is kept in the browser's storage for the site, which every page on that site can read; a sign-in handed over by Crucible Hub would replace this (`login_page.py`).

## Run locally

```bash
uv sync --group dev
uv run pytest                     # unit tests for the cache, and end-to-end tests against a fake Crucible
uv run python scripts/measure.py  # Crucible calls and timings per operation, cold and warm

CRUCIBLE_URL=https://crucible.lbl.gov/api/v4 CRUCIBLE_TILED_CACHE_DIR=/var/cache/crucible-tiled \
  uv run uvicorn --factory crucible_tiled.app:create_app --port 8000
```

As a container, or as a service in crucible-selfhost's Docker Compose bundle at `/tiled/`: see [deploy/README.md](deploy/README.md) (`Dockerfile`, `deploy/compose.tiled.yaml`, `deploy/site-tiled.caddy`).

Tiled is pinned to the 0.2.23 release. To work against a local Tiled checkout, run `uv add --editable ../tiled`.


## Settings

Sizes are given in bytes, as `500G`, or as a percentage of the cache volume (`80%`).

| Setting | Meaning |
|---|---|
| `CRUCIBLE_URL` | Crucible API base URL: `https://host/api/v4`, or an internal address such as `http://api:8000` |
| `CRUCIBLE_TILED_CACHE_DIR` | Where local copies are kept (required) |
| `CRUCIBLE_TILED_CACHE_MAX` | Cache budget. Default `80%` |
| `CRUCIBLE_TILED_CACHE_LOW_WATER` | When the budget is reached, evict down to this. Default ⅞ of the budget (70% of the volume) |
| `CRUCIBLE_TILED_CACHE_MIN_FREE` | Free space the volume must keep, whatever else uses it. Default `1G` |
| `CRUCIBLE_TILED_COPY_MAX` | HDF5 files larger than this (default `2G`) are read in byte ranges through their signed URL instead of being copied; see "Large HDF5 files" |
| `CRUCIBLE_TILED_RANGE_READS` | `auto` (default) or `off` (copy every file) |
| `CRUCIBLE_TILED_BACKGROUND_COPY` | `true`: also copy range-read files in the background. Default `false` |
| `CRUCIBLE_TILED_DOWNLOAD_WAIT` | Seconds a request waits for a copy before 503 + `Retry-After`. Default 45 |
| `CRUCIBLE_TILED_VERIFY_SHA256` | `warn` (default) or `strict`; see "Integrity" under "The cache" |
| `CRUCIBLE_TILED_STORAGE_CONNECT_TO` | Optional `host:port=host:port`. Downloads signed URLs for the first address by connecting to the second, keeping the `Host` header (see [deploy/README.md](deploy/README.md)) |

The container's own settings (`WEB_CONCURRENCY`, `UVICORN_ROOT_PATH`, `UVICORN_FORWARDED_ALLOW_IPS`) are in [deploy/README.md](deploy/README.md).

## How it works

- **`credentials.py`** is an ASGI middleware in front of Tiled. It takes the Crucible credential from `Authorization: Bearer …`, from `Authorization: Apikey …` (which is how the Tiled client sends `api_key=`), or from `?api_key=`. It holds the credential in a context variable for the request and removes it before Tiled sees the request. It also marks every response `Cache-Control: private, no-store` and `Vary: Authorization`.
- **`app.py`** calls Tiled's `build_app` with `allow_anonymous_access=True`. Tiled runs with no authentication and no access policy of its own. It also serves `/healthz` and the Prometheus metrics at `/metrics`.
- **`tree.py`** defines `CrucibleTree` (`/datasets/{mfid}/{dir}/{file}/…`, `/samples/{mfid}/datasets/…` and `/projects/{project_id}/{datasets,samples}/…`). Each node is created from Crucible responses fetched with the caller's credential:
  - Crucible answers 403 or 404 → Tiled returns 404.
  - Crucible answers 401 → Tiled returns 401.
  - A file is only reached through its dataset's node. So a local copy is only served to a caller Crucible has just listed the file for, and lost access applies on the next request.
- **Files.** A file becomes a node when Tiled has an adapter for its extension: Tiled's own extension table plus `.emd`, `.he5`, `.nx5`, `.tif` and `.tiff`. Raw bytes and zarr directories are skipped. A filename that would point outside its dataset (`../x`) is never served. The dataset's `files` metadata lists every file and says whether it is served.
- **Samples.**
  - **On a dataset:** its `samples` metadata lists the samples linked to it that the caller may read, each with its own scientific metadata (`GET /samples?dataset_mfid=`). Parents and children aren't included there.
  - **Under `samples/{mfid}`:** the sample's metadata, plus its `parents` and `children` by id, name and type. Its `datasets` child lists the datasets linked to it, the same as `datasets/` filtered by `sample_mfid`.
  - **Filtering:** `samples/` takes `Eq` and `In` on `sample_name`, `sample_type`, `public`, `project_id`, `project_mfid` and `dataset_mfid`, or `FullText` (see Search).
  - **Limits:** at most 100 samples, parents or children are listed; `samples_truncated`, `parents_truncated` or `children_truncated` says there were more.
  - **Extra calls only when needed:** Tiled looks up every segment of a path in turn, so a dataset or sample checks the request's path. It fetches its samples, or parents and children, only when it is the request's target, not when a file inside it is read.
- **Projects.**
  - **Under `projects/`:** the caller's projects (`GET /projects`: those they are a member of, every project for a platform reader).
  - **Under `projects/{project_id}`:** projects are keyed by `project_id`, matched ignoring case, not by mfid; a project renamed in Crucible moves to its new key. It shows the project's mfid (`unique_id`), title, organization, status, owner (name, id and ORCID, never email), the caller's `role`, and its scientific metadata. Its `datasets` and `samples` children are `datasets/` and `samples/` filtered by `project_mfid`, so they show only what the caller may read.
  - **Non-members:** Crucible lets any signed-in user read a project's basic record, so `projects/{project_id}` opens for a project the caller isn't in, with empty scientific metadata and only the datasets and samples shared with them.
  - **Filtering:** `projects/` takes `Eq` and `In` on `project_id`, or `FullText`, which matches title and `project_id` across all projects as Crucible's project search does (`GET /projects/search`, at most 50).
- **Search** supports:
  - `Eq` and `In` (one value) on the `GET /datasets` filter fields, with or without the `crucible.` prefix.
  - `FullText` on `datasets/`, which lists, in this order and each dataset once:
    1. datasets whose name matches (`GET /datasets/search`);
    2. datasets with the words anywhere in their scientific metadata (`GET /resources/metadata/search`);
    3. the datasets of samples matching by name (`GET /samples/search`) or scientific metadata, for the first 10 such samples (`SAMPLE_SEARCH_DATASETS`, one `GET /datasets?sample_mfid=` each).
  - `FullText` on `samples/`: samples whose name or scientific metadata matches, name matches first.
  - `FullText` on `projects/`: projects whose title or `project_id` matches.

  Several words must all match in metadata. Numbers aren't matched. Each Crucible search returns at most 50 results, and metadata search shares its 50 between datasets, samples and other records. Text under 3 characters returns a 400. A full-text query can't be combined with other queries.

  Any other query returns a 400.
- **`login_page.py`** serves `/login`, the sign-in page for Tiled's web interface.
- **`local_cache.py`** is the cache. Its module docstring gives the full design.

### The cache

```
{cache}/datasets/{dataset mfid}/{relative filename}   copies; Tiled's adapters open these
{cache}/meta/{dataset mfid}/{file mfid}.json          sha256, size and path of each copy
{cache}/partial/  {cache}/reservations/  {cache}/locks/
```

- **When a copy is used.** It is current when its version (the file record's `etag`, which changes on every replacement) and size match Crucible's file record. Otherwise the file is downloaded byte for byte from a signed URL and renamed into place. Requests already reading an old copy keep their open handle.
- **Integrity.** A download whose size differs from the record is refused. Crucible's `sha256_hash` is the uploader's claim, which the API never checks, so by default a mismatch is logged and counted but the file is still served (`CRUCIBLE_TILED_VERIFY_SHA256=strict` refuses it).
- **Slow first copies.** A request waits up to `CRUCIBLE_TILED_DOWNLOAD_WAIT` seconds (default 45, under the proxy's read timeout: 75 s for `/tiled/` on the Molecular Foundry's nginx, and Cloudflare cuts requests at about 100 s). After that it gets a 503 with `Retry-After` while the copy continues, so the Tiled client's retry finds the file cached.
- **Budget and eviction.** Before downloading, the file's size (known from Crucible's record) is reserved. If copies plus reservations would exceed the budget, or the volume would drop below its minimum free space, the least recently used copies are evicted until usage plus the new file fits under the low-water mark. Reservations are never evicted. Those left by processes that are no longer running are cleared. A file larger than the whole budget gets a **507**. If the space can't be freed because other downloads hold it, the response is a **503** with `Retry-After`.
- **Last use** is the copy's mtime, which the cache sets itself at most once a minute per file. It survives restarts and doesn't depend on the volume's atime setting.
- **Several processes on one VM.** Reserving and evicting run under a `flock` on the cache directory. Each file downloads under its own lock, so it is downloaded once, even when several requests or processes ask for it at the same time.
- **Eviction while opening.** Deleting a copy that a request has open is safe on POSIX. If a copy is evicted between the lookup and the moment Tiled opens it, it is downloaded again once.
- **Metrics on `/metrics`** (served by crucible-tiled, because Tiled's `/api/v1/metrics` requires a scope this deployment never grants): `crucible_tiled_cache_hits`, `_misses`, `_evictions`, `_evicted_bytes`, `_bytes`, `_download_seconds`, and `_sha256_mismatches`. A falling hit rate means the disk is too small.

### Large HDF5 files

HDF5 files larger than `CRUCIBLE_TILED_COPY_MAX` are not copied first. `remote_hdf5.py` opens them with **Tiled's own HDF5 adapter** on an fsspec file over the signed URL, so a slice fetches only the file's metadata and the chunks it touches, with no wait for a copy. Every other format reads the whole file anyway, so it is still copied.

- **Small patches to Tiled internals** make Tiled's HDF5 adapter accept an `http(s)://` URI: `tiled.adapters.hdf5.path_from_uri` opens it as an fsspec file, and the external-link guard is given the name h5py reports for a file object. A third hands a simple slice of a single-file array straight to h5py: Tiled otherwise reads whole HDF5 chunks, and treats an unchunked (contiguous) dataset as one chunk, so any slice of it would read the entire dataset. That one applies to copies too. The patches know nothing about Crucible, and are applied only to a Tiled version they were tested with (`TESTED_TILED_VERSIONS`, now 0.2.23). On any other version, or when the URL does not answer a ranged GET with 206, the file is copied instead.
- **Tiled is given the signed URL.** The size comes from the probe's `Content-Range`, so fsspec never sends a HEAD request, which signed GET URLs refuse. Tiled reopens the URI for each array, so open files are kept per URI and share one block cache. The URL can appear in Tiled's error messages and logs; it is the one Crucible would give the same caller from `download_link`, valid for its remaining lifetime.
- **Reuse.** An opened file is reused for the same credential until 2 minutes before its signed URL expires, so repeated requests reuse its parsed structure and block cache (256 KiB blocks, up to 64 MiB per file, up to 32 open files per worker process). Each request still checks the dataset with Crucible first, so lost access applies at once.
- **External links.** HDF5 cannot follow an external link out of a file opened through a file object, and Tiled's guard is strict as well (`readable_directories=[]`). For copies, which are real files, the guard limited to the dataset's own directory is what refuses such links; a test shows that without it a crafted file reads a file elsewhere on the server.
- **Speed** follows the file's layout: slices that match the chunking are quick, while reads across it, or walks through many small groups, take one round trip per block. `CRUCIBLE_TILED_BACKGROUND_COPY=true` copies such files for later requests.

## What the initial testing showed

`scripts/measure.py`: a 100 MB HDF5 file with chunks of (10, 10, 2500) float32 and 50 small settings groups. Everything ran locally, so there is no S3 latency.

| Operation | Crucible calls | Downloads | Time |
|---|---|---|---|
| First access (copies the file) | 3 | 1 | 284 ms, plus the S3 transfer |
| File metadata after that | 2 | 0 | 91 ms |
| One spectrum `[50, 50, :]` | 2 | 0 | 21 ms |
| One image plane `[:, :, 1000]` (against the chunking) | 2 | 0 | 77 ms |
| Full 100 MB array | 2 | 0 | 428 ms |
| Walk 50 settings groups | 2 | 0 | 17 ms |

- **Permissions hold.** Tests confirm that:
  - A user can't list, open or read another user's dataset, including by a direct `/array/full/...` URL.
  - A user can't reach a dataset through a search it doesn't match.
  - A user who loses access is refused at once, even though the copy is still on disk.
  - A second user who is allowed to read the file is served from the copy, after Crucible checks their access with their own credential.
- **Compared with the first version, which read every HDF5 file through signed URLs with its own HDF5 reader:**
  - Walking the 50 groups went from 204 Crucible calls to 2. Tiled's HDF5 adapter returns a group's children in a single response. Today's range reads for large files go through that same adapter, so they keep this.
  - Reading a copy against the chunking doesn't touch the network at all.
  - About 400 lines of custom HDF5 and range-reading code are gone.
- **After the first access, each request still makes 2 Crucible calls,** `GET /datasets/{mfid}` and `GET /datasets/{mfid}/files`. These are the permission check, so they stay unless you accept a few seconds' delay before lost access applies. A request for the dataset itself, or a listing, makes a third: `GET /samples?dataset_mfid=`.
- **Tiled quirks found:**
  - Tiled treats a root tree that has a `.context` attribute as its own SQL catalog.
  - `allow_anonymous_access` must be passed through `Authentication`, not `server_settings`.
  - The Tiled client can't read back API keys that contain `-`, which Crucible keys can. The key is still sent and works.
- **Crucible changes that would help:**
  - A file count or file list in `GET /datasets` list responses. A page of N datasets currently costs N×2 extra calls.
  - A single call that returns a dataset with its files.

## Known limitations

- **Listing a dataset's contents with full details downloads every file in it** that isn't cached, except large HDF5 files, which are opened by range instead: a few requests each, but no copy. Tiled needs each file's structure to describe it, and the Tiled web UI and `ds.items()` ask for those details. Asking only for the names (`list(ds)`) does not download anything. Fixes:
  - Pre-fetch recent datasets with a worker on `crucible.postprocessing`, filling only space below the low-water mark.
  - Or describe files that aren't copied yet with a placeholder.
- **The first request for a large file** waits up to `CRUCIBLE_TILED_DOWNLOAD_WAIT` seconds, then gets a 503 while the copy continues.
- **Usage is computed by scanning the cache** when a download needs space. That's fine up to about 10^5 files; a larger cache should keep an index in SQLite.
- **Formats that span several files** (zarr stores, TIFF sequences) aren't served yet. Their files do land at the right relative paths, so serving them is a matter of mapping them to Tiled's sequence and zarr adapters.
- **Several servers** (pods or VMs) would each keep their own cache. The Molecular Foundry runs one replica per cache volume.
- **Not done:** cursor paging, `Eq` filters on `scientific_metadata` keys, MRC/SER/DM4 adapters, and writes.
- **Memory for range reads.** Each worker process keeps up to 32 range-read files open, with up to 64 MiB of blocks each: up to 2 GiB per worker, so 8 GiB with the 4 workers on the Molecular Foundry's GKE pod, its whole memory limit. Neither number can be set from the environment yet (`remote_hdf5.py`).
- **The web interface signs in with a pasted API key** at `/tiled/login`, not with the Hub's ORCID sign-in (see the top of this README).
- **Tested** against crucible-selfhost (Crucible API 4.3.0, SeaweedFS behind Caddy) and on the Molecular Foundry's staging (GKE, Google Cloud Storage signed URLs). Range reads of large HDF5 files have not yet run against Google Cloud Storage. Not tested against AWS S3.

## Run against a test Crucible instance (crucible-selfhost)

`tests/test_selfhost.py` runs against a live deployment and is skipped unless `CRUCIBLE_SELFHOST_CONFIG` is set. With the compose bundle from [crucible-selfhost](https://github.com/MolecularFoundryCrucible/crucible-selfhost/blob/main/compose/README.md):

```bash
# in a copy of crucible-selfhost/compose, after its quick-start steps 1–3 (secrets, .env, docker compose up)
docker compose run --rm -T api python -m app.cli admin create --first-name Tiled --last-name Tester --no-input > admin.json

# in crucible-tiled
uv run python scripts/seed_selfhost.py --api-url http://localhost:8080/api/v4 --admin-key-file admin.json --out selfhost.json
CRUCIBLE_SELFHOST_CONFIG=selfhost.json uv run pytest tests/test_selfhost.py -v
```

The seed creates a project and two datasets:
- **A:** private to the administrator. It holds an HDF5 file shaped like a ScopeFoundry file, a TIFF, a CSV and a text file.
- **B:** shared at `viewer` with a new service account that has no platform role.

Both get scientific metadata (`SCIENTIFIC_METADATA` in the seed script): nested objects, lists, numbers, booleans, `null` and non-ASCII text. The tests check that Tiled reports it exactly, and that an edit in Crucible shows up at once. To give datasets seeded earlier the current metadata, without creating new ones, run `uv run python scripts/seed_selfhost.py --update-metadata selfhost.json`.

The seed also creates samples (`SAMPLES`): a substrate, a film made from it that is linked to both datasets and shared with the reader, and a control on dataset B that only the administrator may read. To add them to a seed made earlier, run `uv run python scripts/seed_selfhost.py --add-samples selfhost.json`.

If `admin.json` still has its one-time password link, the seed also sets the administrator's password. The tests then sign in the way nano-crucible does and use a real OAuth access token. `admin.json` and `selfhost.json` hold credentials, so keep them out of git and synced folders.

The tests cover:
- **Credentials:** a real `crucible_` API key through the Tiled client, as `Bearer`, as `Apikey` and as `?api_key=`; a nano-crucible sign-in token; 401 for a missing or bad credential.
- **Permissions:** the reader sees only dataset B and gets 404 for dataset A, including direct data URLs. Revoking the reader's grant applies at once while the copy is still cached.
- **Scientific metadata:** reported exactly, with its nesting and JSON types, through the Tiled client and plain HTTP. The reader sees dataset B's. An edit in Crucible (a `PATCH`, which merges) shows up on the next request.
- **Data:** HDF5 metadata and slices, TIFF, CSV, and search through the real `GET /datasets`, `/datasets/search` and `/resources/metadata/search`, including that metadata matches respect permissions.
- **Samples:** a dataset's samples with their metadata, per caller; a sample's parents, children and datasets, without the ones the reader may not read; filters on samples; full-text search for samples, and for datasets through their samples' names and metadata.
- **Projects:** the seed's project with its datasets and samples, found by `project_id`; the reader, not a member, sees its basics and only dataset B and the shared film.
- **The cache:** a file is copied once and served to every caller who is allowed to read it. A file replaced in Crucible is served fresh.
- **Range reads:** large HDF5 files read through real SeaweedFS signed URLs, with revoked access and a replaced file. These tests run their own server with a copy threshold of 1 byte, so the small seeded files are range-read.

## Images and releases

`.github/workflows/release-image.yml` runs the tests, then publishes `ghcr.io/molecularfoundrycrucible/crucible-tiled` for linux/amd64 and linux/arm64:
- **A push to `main`** publishes `:main` and `:sha-<commit>`. The Molecular Foundry's staging follows `:main`.
- **A tag `vX.Y.Z`** publishes `:X.Y.Z` and `:X.Y`. The tag must match `version` in `pyproject.toml`. The tag opens a pull request in mf-crucible-deploy that pins the release for production.

The images are labelled with their version and commit (`org.opencontainers.image.version`, `.revision`) and with the Tiled release they bundle (`gov.lbl.crucible.tiled.version`). `ci.yml` runs the tests and builds the image for pull requests.

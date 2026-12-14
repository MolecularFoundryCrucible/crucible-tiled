"""The Tiled tree that presents Crucible, read live through Crucible's REST API.

    /                                   CrucibleTree
      datasets/                         DatasetsContainer   (GET /datasets, searchable)
        {dataset mfid}/                 DatasetNode         (GET /datasets/{mfid} + /files, and
                                                             GET /samples?dataset_mfid= for its samples)
          {directory}/ ...              DirectoryNode       (from the files' relative paths)
            {file}/                     Tiled's own adapter for the file type, reading a
                                        local copy (see local_cache.py)
      samples/                          SamplesContainer    (GET /samples, searchable)
        {sample mfid}/                  SampleNode          (GET /samples/{mfid}, and its parents
                                                             and children when it is the target)
          datasets/                     DatasetsContainer   (GET /datasets?sample_mfid=)
      projects/                         ProjectsContainer   (GET /projects: the caller's projects, searchable)
        {project_id}/                   ProjectNode         (GET /projects?project_id=)
          datasets/                     DatasetsContainer   (GET /datasets?project_mfid=)
          samples/                      SamplesContainer    (GET /samples?project_mfid=)

Every Crucible call is made with the caller's own credential (see credentials.py),
so Crucible's permission checks decide what each caller can see. Tiled's own
access-control layer is not used. A node is only ever created from Crucible
responses obtained with the credential of the request it serves. The only thing
kept between requests is the local copy of each file's bytes, and it is only
reached through such a node.

Container methods that need Crucible are async (lookup_adapter, keys_page,
items_page, exact_len): Tiled awaits those. The sync methods (metadata,
structure, keys, __getitem__ for directories) only return data the node was
created with.
"""

from __future__ import annotations

import asyncio
import logging
import mimetypes
import posixpath
import threading
from dataclasses import dataclass, field

import anyio
import httpx
from fastapi import HTTPException

from tiled.adapters.container import ContainerAdapter
from tiled.mimetypes import DEFAULT_ADAPTERS_BY_MIMETYPE, DEFAULT_MIMETYPES_BY_FILE_EXT, ZARR_MIMETYPE
from tiled.queries import Eq, FullText, In, QueryValueError
from tiled.server.core import NoEntry
from tiled.structures.container import ContainerStructure
from tiled.utils import ensure_uri

from .credentials import current_credential, is_request_target
from .crucible import CrucibleClient, CrucibleNotFound
from . import remote_hdf5
from .local_cache import CacheFull, FileTooLarge, LocalFileCache, file_version, parse_size, safe_relative_path
from .remote_hdf5 import RemoteHDF5

logger = logging.getLogger(__name__)

# Extensions Tiled does not map itself, added to its DEFAULT_MIMETYPES_BY_FILE_EXT.
EXTRA_MIMETYPES_BY_FILE_EXT = {
    ".emd": "application/x-hdf5",  # Velox EMD
    ".he5": "application/x-hdf5",
    ".nx5": "application/x-hdf5",
    ".tif": "image/tiff",
    ".tiff": "image/tiff",
}
# Not served: raw bytes are what Crucible's download links are for, and a zarr
# store is a directory of many files.
SKIPPED_MIMETYPES = {None, "application/octet-stream", ZARR_MIMETYPE}

# Tiled Eq/In keys that map onto GET /datasets filter parameters. A key may also be
# written with the "crucible." prefix, matching where these fields sit in the metadata.
FILTER_FIELDS = {
    "dataset_name", "data_format", "data_type", "measurement", "session_name",
    "keyword", "public", "instrument_mfid", "instrument_id", "project_mfid",
    "project_id", "sample_mfid",
}
# Tiled Eq/In keys that map onto GET /samples filter parameters.
SAMPLE_FILTER_FIELDS = {"sample_name", "sample_type", "public", "project_id", "project_mfid", "dataset_mfid"}
# Tiled Eq/In keys that map onto GET /projects filter parameters.
PROJECT_FILTER_FIELDS = {"project_id"}
# Fields kept from a Crucible project record in a node's "crucible" metadata. role is the
# caller's own role in the project (None when not a member).
PROJECT_FIELDS = (
    "unique_id", "project_id", "title", "organization", "status", "role",
    "creation_time", "modification_time", "last_activity_at",
)
# A project owner's public profile: Crucible never sends an email here.
OWNER_FIELDS = ("unique_id", "first_name", "last_name", "orcid")
# Fields kept from a Crucible sample record: in a sample node's "crucible" metadata, and in
# the "samples" list of a dataset (with the sample's scientific_metadata).
SAMPLE_FIELDS = (
    "unique_id", "sample_name", "sample_type", "description", "timestamp", "public", "project",
    "creation_time", "modification_time",
)
# A sample's parents and children are listed by these fields.
RELATED_SAMPLE_FIELDS = ("unique_id", "sample_name", "sample_type")
# A full-text search on datasets also lists the datasets of the first this-many samples
# matching the text (by name or scientific metadata): one Crucible call per sample.
SAMPLE_SEARCH_DATASETS = 10
# At most this many samples of a dataset, or parents or children of a sample, are listed;
# "..._truncated": true in the metadata says there were more.
SAMPLE_LIST_LIMIT = 100
# Fields kept from a Crucible dataset record in a node's "crucible" metadata.
DATASET_FIELDS = (
    "unique_id", "dataset_name", "public", "timestamp", "size", "data_format",
    "measurement", "data_type", "session_name", "instrument", "project",
    "creation_time", "modification_time",
)


@dataclass
class Context:
    client: CrucibleClient
    cache: LocalFileCache
    # A request waits this long for a copy to finish, then gets 503 while the copy
    # continues. Keep it under the front door's upstream timeout (nginx: 60 s by default).
    download_wait: float = 45.0
    # Downloads run in their own threads so a few large ones cannot take every thread
    # that Tiled uses to read files.
    download_limiter: anyio.CapacityLimiter = field(default_factory=lambda: anyio.CapacityLimiter(8))
    # The hybrid: HDF5 files larger than copy_max are read in byte ranges through their
    # signed URL with Tiled's own HDF5 adapter (remote_hdf5.py), when range_reads is "auto"
    # and that is possible; every other file is copied first.
    copy_max: int | None = None  # None: copy every file
    range_reads: str = "auto"  # "auto" or "off"
    background_copy: bool = False  # also copy range-read files, for later requests
    remote: RemoteHDF5 | None = None
    background: set = field(default_factory=set)  # file mfids being copied in the background


async def _crucible(coro):
    """Await a Crucible call, mapping its failures onto Tiled's responses."""
    try:
        return await coro
    except CrucibleNotFound as err:
        raise NoEntry(err.args) from None
    except PermissionError:
        raise HTTPException(status_code=401, detail="Crucible rejected the credential. Send a valid Crucible API key or access token.") from None
    except httpx.HTTPStatusError as err:
        # e.g. 409 storage_location_invalid, 503 store_unavailable: pass Crucible's reason on.
        status = err.response.status_code
        detail = f"Crucible answered {status} for {err.request.url.path}: {err.response.text[:500]}"
        if status == 503:
            raise HTTPException(status_code=503, detail=detail, headers={"Retry-After": "30"}) from None
        if status == 422:  # e.g. a search text under 3 characters: the caller's request, not a server fault
            raise HTTPException(status_code=400, detail=detail) from None
        raise HTTPException(status_code=502, detail=detail) from None
    except httpx.TransportError as err:
        raise HTTPException(status_code=502, detail=f"Could not reach Crucible: {err}") from None


def _filters_for(query, filters: dict, fields: set, noun: str) -> dict:
    """The filters of a container narrowed by a Tiled Eq or In query on one of fields."""
    key = query.key.removeprefix("crucible.")
    if key not in fields:
        raise QueryValueError(f"Cannot filter {noun} on {query.key!r}. Supported keys: {sorted(fields)}")
    if key in filters:
        raise QueryValueError(f"Only one filter on {key!r} is supported.")
    if isinstance(query, In):
        if len(query.value) != 1:
            raise QueryValueError("In() takes exactly one value for now.")
        value = query.value[0]
    else:
        value = query.value
    if isinstance(value, bool):
        value = str(value).lower()
    return {**filters, key: value}


class _StaticContainer(ContainerAdapter):
    """Shared plumbing for containers whose children are known when they are created."""

    def __init__(self, keys: list[str], metadata: dict | None = None):
        self._keys = keys
        super().__init__(ContainerStructure(keys=keys), metadata=metadata)

    def __iter__(self):
        return iter(self._keys)

    def __len__(self):
        return len(self._keys)

    def keys(self):
        return list(self._keys)

    def search(self, query):
        raise QueryValueError(f"{type(self).__name__} does not support search.")

    # Paging through lookup_adapter keeps all opening of files async.
    async def cursor_for_offset(self, offset):
        return str(offset or 0)

    async def keys_page(self, cursor, limit):
        start = int(cursor or 0)
        keys = self._keys[start : start + limit]
        return keys, (str(start + limit) if start + limit < len(self._keys) else None)

    async def items_page(self, cursor, limit):
        keys, next_cursor = await self.keys_page(cursor, limit)
        values = await asyncio.gather(*(self.lookup_adapter([key]) for key in keys))
        return list(zip(keys, values)), next_cursor

    async def exact_len(self):
        return len(self._keys)

    async def lookup_adapter(self, segments):
        node = self
        for segment in segments:
            if hasattr(node, "_child"):
                node = await node._child(segment)
            elif hasattr(node, "lookup_adapter"):
                node = await node.lookup_adapter([segment])
            else:  # inside a file: Tiled's adapter for it
                try:
                    node = node[segment]
                except KeyError:
                    raise NoEntry([segment]) from None
        return node

    def __getitem__(self, key):
        raise KeyError(key)  # Tiled uses lookup_adapter on these containers

    async def _child(self, key):
        raise NoEntry([key])


class CrucibleTree(_StaticContainer):
    """The root. Mount it in Tiled config as ``tree: crucible_tiled.tree:CrucibleTree``."""

    def __init__(self, crucible_url: str, cache_dir: str, *, max_bytes="80%", low_water_bytes=None,
                 min_free_bytes="1G", storage_connect_to=None, verify_sha256="warn", download_wait=45.0,
                 copy_max=None, range_reads="auto", background_copy=False, transport=None):
        if range_reads not in ("auto", "off"):
            raise ValueError("range_reads must be 'auto' or 'off'")
        cache = LocalFileCache(cache_dir, max_bytes=max_bytes, low_water_bytes=low_water_bytes, min_free_bytes=min_free_bytes,
                               connect_to=storage_connect_to, verify_sha256=verify_sha256)
        self._ctx = Context(
            client=CrucibleClient(crucible_url, transport=transport),
            cache=cache,
            download_wait=float(download_wait),
            copy_max=parse_size(copy_max, 0) if copy_max not in (None, "") else None,
            range_reads=range_reads,
            background_copy=bool(background_copy),
            remote=RemoteHDF5(route=cache._route),
        )
        super().__init__(["datasets", "samples", "projects"], metadata={"crucible_url": crucible_url})

    async def _child(self, key):
        if key == "datasets":
            return DatasetsContainer(self._ctx, current_credential())
        if key == "samples":
            return SamplesContainer(self._ctx, current_credential())
        if key == "projects":
            return ProjectsContainer(self._ctx, current_credential())
        raise NoEntry([key])


class DatasetsContainer(ContainerAdapter):
    """The datasets this caller can read, as Crucible lists them."""

    def __init__(self, context: Context, credential: str | None, filters: dict | None = None, text: str | None = None):
        self._ctx = context
        self.credential = credential
        self.filters = filters or {}
        self.text = text
        super().__init__(ContainerStructure(keys=[]), metadata={})

    # --- search -------------------------------------------------------------------
    def search(self, query):
        if isinstance(query, FullText):
            if self.filters or self.text:
                raise QueryValueError("A full-text query cannot be combined with other queries yet.")
            return DatasetsContainer(self._ctx, self.credential, text=query.text)
        if self.text:
            raise QueryValueError("A full-text query cannot be combined with other queries yet.")
        if isinstance(query, (Eq, In)):
            return DatasetsContainer(self._ctx, self.credential, _filters_for(query, self.filters, FILTER_FIELDS, "datasets"))
        raise QueryValueError(f"Query type {type(query).__name__} is not supported on Crucible datasets.")

    # --- listing --------------------------------------------------------------------
    async def _text_results(self):
        """Datasets matching the text, in this order: by name, by scientific metadata, then
        the datasets of samples matching it by name or scientific metadata.

        Each Crucible search returns at most 50 results, and the datasets of at most
        SAMPLE_SEARCH_DATASETS samples (50 each) are added.
        """
        client = self._ctx.client
        by_name, by_metadata, samples_by_name = await asyncio.gather(
            _crucible(client.search_datasets(self.credential, self.text)),
            _crucible(client.search_metadata(self.credential, self.text)),
            _crucible(client.search_samples(self.credential, self.text)),
        )
        sample_ids = _unique_ids([*samples_by_name, *_of_type(by_metadata, "sample")])[:SAMPLE_SEARCH_DATASETS]
        via_samples = await asyncio.gather(*(self._sample_datasets(mfid) for mfid in sample_ids))
        return _unique([*by_name, *_of_type(by_metadata, "dataset"), *(r for page in via_samples for r in page)])

    async def _sample_datasets(self, sample_mfid):
        try:
            page = await _crucible(self._ctx.client.list_datasets(
                self.credential, offset=0, limit=50, filters={"sample_mfid": sample_mfid}, include_total=False))
        except NoEntry:
            return []  # e.g. a sample removed since the search
        return page.items

    async def exact_len(self):
        if self.text:
            return len(await self._text_results())
        page = await _crucible(self._ctx.client.list_datasets(self.credential, offset=0, limit=1, filters=self.filters, include_total=True))
        return page.total

    async def cursor_for_offset(self, offset):
        return str(offset or 0)

    async def _page(self, cursor, limit):
        start = int(cursor or 0)
        if self.text:
            records = (await self._text_results())[start : start + limit]
            more = False
        else:
            page = await _crucible(self._ctx.client.list_datasets(self.credential, offset=start, limit=limit, filters=self.filters, include_total=False))
            records = page.items
            more = len(records) == limit
        return records, (str(start + limit) if more else None)

    async def keys_page(self, cursor, limit):
        records, next_cursor = await self._page(cursor, limit)
        return [r["unique_id"] for r in records], next_cursor

    async def items_page(self, cursor, limit):
        records, next_cursor = await self._page(cursor, limit)
        nodes = await asyncio.gather(*(self._dataset_node(r["unique_id"]) for r in records))
        return [(n.mfid, n) for n in nodes], next_cursor

    async def lookup_adapter(self, segments):
        mfid, *rest = segments
        if self.filters or self.text:
            # Reached through a search: the dataset must also match the search.
            if self.text:
                matches = {r["unique_id"] for r in await self._text_results()}
            else:
                page = await _crucible(self._ctx.client.list_datasets(
                    self.credential, offset=0, limit=1, filters={**self.filters, "mfid": mfid}, include_total=False))
                matches = {r["unique_id"] for r in page.items}
            if mfid not in matches:
                raise NoEntry(segments)
        # Its samples only when the dataset itself is asked for, not a file inside it.
        node = await self._dataset_node(mfid, with_samples=not rest and is_request_target(mfid))
        return await node.lookup_adapter(rest) if rest else node

    async def _dataset_node(self, mfid, with_samples=True):
        client = self._ctx.client
        calls = [_crucible(client.get_dataset(self.credential, mfid)), _crucible(client.list_files(self.credential, mfid))]
        if with_samples:
            calls.append(_dataset_samples(client, self.credential, mfid))
        dataset, files, *samples = await asyncio.gather(*calls)
        return DatasetNode(self._ctx, self.credential, dataset, files, samples[0] if samples else None)

    def __getitem__(self, key):
        raise KeyError(key)

    def __iter__(self):
        return iter(())

    def __len__(self):
        return 0  # Tiled calls exact_len instead


def _of_type(results: list[dict], resource_type: str) -> list[dict]:
    return [r for r in results if r.get("resource_type") == resource_type]


def _unique(records: list[dict]) -> list[dict]:
    """records without repeats of a unique_id, in their first order."""
    seen, out = set(), []
    for record in records:
        if record["unique_id"] not in seen:
            seen.add(record["unique_id"])
            out.append(record)
    return out


def _unique_ids(records: list[dict]) -> list[str]:
    return [r["unique_id"] for r in _unique(records)]


class SamplesContainer(ContainerAdapter):
    """The samples this caller can read, as Crucible lists them."""

    def __init__(self, context: Context, credential: str | None, filters: dict | None = None, text: str | None = None):
        self._ctx = context
        self.credential = credential
        self.filters = filters or {}
        self.text = text
        super().__init__(ContainerStructure(keys=[]), metadata={})

    def search(self, query):
        if isinstance(query, FullText):
            if self.filters or self.text:
                raise QueryValueError("A full-text query cannot be combined with other queries yet.")
            return SamplesContainer(self._ctx, self.credential, text=query.text)
        if self.text:
            raise QueryValueError("A full-text query cannot be combined with other queries yet.")
        if isinstance(query, (Eq, In)):
            return SamplesContainer(self._ctx, self.credential, _filters_for(query, self.filters, SAMPLE_FILTER_FIELDS, "samples"))
        raise QueryValueError(f"Query type {type(query).__name__} is not supported on Crucible samples.")

    async def _text_results(self):
        """Samples whose name or scientific metadata matches the text: name matches first.

        Each Crucible search returns at most 50 results, so at most 100 are listed. The
        matches are then read in one call, so each is the full record with its metadata.
        """
        client = self._ctx.client
        by_name, by_metadata = await asyncio.gather(
            _crucible(client.search_samples(self.credential, self.text)),
            _crucible(client.search_metadata(self.credential, self.text)),
        )
        ids = _unique_ids([*by_name, *_of_type(by_metadata, "sample")])
        if not ids:
            return []
        page = await _crucible(client.list_samples(self.credential, offset=0, limit=len(ids), filters={"mfid": ids},
                                                   include_total=False, include_metadata=True))
        records = {r["unique_id"]: r for r in page.items}
        return [records[mfid] for mfid in ids if mfid in records]

    async def exact_len(self):
        if self.text:
            return len(await self._text_results())
        page = await _crucible(self._ctx.client.list_samples(self.credential, offset=0, limit=1, filters=self.filters, include_total=True))
        return page.total

    async def cursor_for_offset(self, offset):
        return str(offset or 0)

    async def _page(self, cursor, limit, include_metadata):
        start = int(cursor or 0)
        if self.text:
            records = await self._text_results()
            return records[start : start + limit], (str(start + limit) if start + limit < len(records) else None)
        page = await _crucible(self._ctx.client.list_samples(
            self.credential, offset=start, limit=limit, filters=self.filters, include_total=False, include_metadata=include_metadata))
        return page.items, (str(start + limit) if len(page.items) == limit else None)

    async def keys_page(self, cursor, limit):
        records, next_cursor = await self._page(cursor, limit, include_metadata=False)
        return [r["unique_id"] for r in records], next_cursor

    async def items_page(self, cursor, limit):
        # Listed from the page itself: parents and children only when a sample is asked for.
        records, next_cursor = await self._page(cursor, limit, include_metadata=True)
        return [(r["unique_id"], SampleNode(self._ctx, self.credential, r)) for r in records], next_cursor

    async def lookup_adapter(self, segments):
        mfid, *rest = segments
        client = self._ctx.client
        if self.text:
            if mfid not in {r["unique_id"] for r in await self._text_results()}:
                raise NoEntry(segments)
        elif self.filters:
            # Reached through a search: the sample must also match it.
            page = await _crucible(client.list_samples(
                self.credential, offset=0, limit=1, filters={**self.filters, "mfid": mfid}, include_total=False))
            if mfid not in {r["unique_id"] for r in page.items}:
                raise NoEntry(segments)
        if rest or not is_request_target(mfid):  # e.g. samples/{mfid}/datasets/...: its own record is enough
            node = SampleNode(self._ctx, self.credential, await _crucible(client.get_sample(self.credential, mfid)))
            return await node.lookup_adapter(rest)
        sample, parents, children = await asyncio.gather(
            _crucible(client.get_sample(self.credential, mfid)),
            _crucible(client.related_samples(self.credential, mfid, "parents", limit=SAMPLE_LIST_LIMIT)),
            _crucible(client.related_samples(self.credential, mfid, "children", limit=SAMPLE_LIST_LIMIT)),
        )
        return SampleNode(self._ctx, self.credential, sample, parents, children)

    def __getitem__(self, key):
        raise KeyError(key)

    def __iter__(self):
        return iter(())

    def __len__(self):
        return 0  # Tiled calls exact_len instead


class SampleNode(_StaticContainer):
    """One sample: its metadata, and the datasets linked to it under datasets/.

    Its parents and children are in the metadata when the sample itself is asked for
    (not when it is listed, or passed through on the way to its datasets).
    """

    def __init__(self, context, credential, sample: dict, parents=None, children=None):
        self._ctx = context
        self.credential = credential
        self.mfid = sample["unique_id"]
        metadata = {
            "crucible": {k: sample.get(k) for k in SAMPLE_FIELDS},
            "scientific_metadata": sample.get("scientific_metadata") or {},
        }
        for key, page in (("parents", parents), ("children", children)):
            if page is not None:
                _limited(metadata, key, page.items, lambda r: {k: r.get(k) for k in RELATED_SAMPLE_FIELDS}, page.total)
        super().__init__(["datasets"], metadata=metadata)

    async def _child(self, key):
        if key == "datasets":
            return DatasetsContainer(self._ctx, self.credential, {"sample_mfid": self.mfid})
        raise NoEntry([key])


class ProjectsContainer(ContainerAdapter):
    """The caller's projects, as Crucible lists them, keyed by project_id.

    project_id is unique ignoring case and safe in a path (3-25 letters, digits, _ and -).
    A project renamed in Crucible moves to its new key.

    A full-text search covers every project, as Crucible's project search does, so it
    can find projects the caller is not a member of. Inside such a project the caller
    sees only the datasets and samples Crucible lets them read.
    """

    def __init__(self, context: Context, credential: str | None, filters: dict | None = None, text: str | None = None):
        self._ctx = context
        self.credential = credential
        self.filters = filters or {}
        self.text = text
        super().__init__(ContainerStructure(keys=[]), metadata={})

    def search(self, query):
        if isinstance(query, FullText):
            if self.filters or self.text:
                raise QueryValueError("A full-text query cannot be combined with other queries yet.")
            return ProjectsContainer(self._ctx, self.credential, text=query.text)
        if self.text:
            raise QueryValueError("A full-text query cannot be combined with other queries yet.")
        if isinstance(query, (Eq, In)):
            return ProjectsContainer(self._ctx, self.credential, _filters_for(query, self.filters, PROJECT_FILTER_FIELDS, "projects"))
        raise QueryValueError(f"Query type {type(query).__name__} is not supported on Crucible projects.")

    async def _text_results(self):
        """Projects matching the text by title or project_id, best first: at most 50."""
        return await _crucible(self._ctx.client.search_projects(self.credential, self.text))

    async def exact_len(self):
        if self.text:
            return len(await self._text_results())
        page = await _crucible(self._ctx.client.list_projects(self.credential, offset=0, limit=1, filters=self.filters, include_total=True))
        return page.total

    async def cursor_for_offset(self, offset):
        return str(offset or 0)

    async def _page(self, cursor, limit):
        start = int(cursor or 0)
        if self.text:
            records = await self._text_results()
            return records[start : start + limit], (str(start + limit) if start + limit < len(records) else None)
        page = await _crucible(self._ctx.client.list_projects(self.credential, offset=start, limit=limit, filters=self.filters, include_total=False))
        return page.items, (str(start + limit) if len(page.items) == limit else None)

    async def keys_page(self, cursor, limit):
        records, next_cursor = await self._page(cursor, limit)
        return [r["project_id"] for r in records], next_cursor

    async def items_page(self, cursor, limit):
        records, next_cursor = await self._page(cursor, limit)
        return [(r["project_id"], ProjectNode(self._ctx, self.credential, r)) for r in records], next_cursor

    async def lookup_adapter(self, segments):
        key, *rest = segments
        if self.text:
            # Reached through a full-text search: the project must be in its results.
            if key.casefold() not in {r["project_id"].casefold() for r in await self._text_results()}:
                raise NoEntry(segments)
        if key.casefold() != self.filters.get("project_id", key).casefold():
            raise NoEntry(segments)  # reached through an Eq search on another project_id
        # An exact project_id lookup finds any project, as GET /projects/{ref} does: a
        # non-member gets the basic record without scientific metadata.
        page = await _crucible(self._ctx.client.list_projects(
            self.credential, offset=0, limit=1, filters={**self.filters, "project_id": key}, include_total=False))
        if not page.items:
            raise NoEntry(segments)
        node = ProjectNode(self._ctx, self.credential, page.items[0])
        return await node.lookup_adapter(rest) if rest else node

    def __getitem__(self, key):
        raise KeyError(key)

    def __iter__(self):
        return iter(())

    def __len__(self):
        return 0  # Tiled calls exact_len instead


class ProjectNode(_StaticContainer):
    """One project: its metadata, and its datasets and samples under datasets/ and samples/."""

    def __init__(self, context, credential, project: dict):
        self._ctx = context
        self.credential = credential
        self.mfid = project["unique_id"]
        owner = project.get("owner") or project.get("lead")
        metadata = {
            "crucible": {
                **{k: project.get(k) for k in PROJECT_FIELDS},
                "owner": {k: owner.get(k) for k in OWNER_FIELDS} if owner else None,
            },
            "scientific_metadata": project.get("scientific_metadata") or {},
        }
        super().__init__(["datasets", "samples"], metadata=metadata)

    async def _child(self, key):
        if key == "datasets":
            return DatasetsContainer(self._ctx, self.credential, {"project_mfid": self.mfid})
        if key == "samples":
            return SamplesContainer(self._ctx, self.credential, {"project_mfid": self.mfid})
        raise NoEntry([key])


class FileRef:
    """A leaf of the file tree: one Crucible file record and the Tiled mimetype to read it as."""

    def __init__(self, record: dict, mimetype: str):
        self.record = record
        self.mimetype = mimetype


def mimetype_for(filename: str) -> str | None:
    """The Tiled mimetype for a filename, or None if no Tiled adapter reads single files of this kind."""
    ext = posixpath.splitext(filename)[1].lower()
    mimetype = EXTRA_MIMETYPES_BY_FILE_EXT.get(ext) or DEFAULT_MIMETYPES_BY_FILE_EXT.get(ext) or mimetypes.guess_type(filename)[0]
    if mimetype in SKIPPED_MIMETYPES or mimetype not in DEFAULT_ADAPTERS_BY_MIMETYPE:
        return None
    return mimetype


def _file_tree(files: list[dict]) -> dict:
    """Nest servable files by their relative paths: {"dir": {"a.h5": FileRef}}."""
    root: dict = {}
    for record in files:
        if not record.get("store_id"):
            continue  # catalog-only record: nothing stored to read
        try:
            path = safe_relative_path(record["filename"])
        except ValueError:
            continue  # never let a filename point outside its dataset's cache directory
        mimetype = mimetype_for(path.name)
        if mimetype is None:
            continue
        *dirs, name = path.parts
        node = root
        for d in dirs:
            node = node.setdefault(d, {})
            if not isinstance(node, dict):
                break
        else:
            node[name] = FileRef(record, mimetype)
    return root


class DirectoryNode(_StaticContainer):
    def __init__(self, context, credential, dataset_mfid: str, tree: dict, metadata: dict | None = None):
        self._ctx = context
        self.credential = credential
        self.dataset_mfid = dataset_mfid
        self._tree = tree
        super().__init__(sorted(tree), metadata=metadata or {})

    async def _child(self, key):
        if key not in self._tree:
            raise NoEntry([key])
        child = self._tree[key]
        if isinstance(child, dict):
            return DirectoryNode(self._ctx, self.credential, self.dataset_mfid, child)
        return await open_file(self._ctx, self.credential, self.dataset_mfid, child)


async def _dataset_samples(client: CrucibleClient, credential, mfid: str) -> list[dict]:
    """The samples linked to a dataset that this caller may read, one more than SAMPLE_LIST_LIMIT."""
    try:
        page = await _crucible(client.list_samples(credential, offset=0, limit=SAMPLE_LIST_LIMIT + 1, filters={"dataset_mfid": mfid},
                                                   include_total=False, include_metadata=True))
    except NoEntry:
        return []  # the dataset itself was readable; Crucible just lists no samples for it
    return page.items


def _sample_entry(record: dict) -> dict:
    return {**{k: record.get(k) for k in SAMPLE_FIELDS}, "scientific_metadata": record.get("scientific_metadata") or {}}


def _limited(metadata: dict, key: str, records: list[dict], make, total: int | None = None) -> None:
    """metadata[key]: the first SAMPLE_LIST_LIMIT records, and key_truncated when there were more."""
    metadata[key] = [make(r) for r in records[:SAMPLE_LIST_LIMIT]]
    if len(records) > SAMPLE_LIST_LIMIT or (total is not None and total > len(metadata[key])):
        metadata[f"{key}_truncated"] = True


class DatasetNode(DirectoryNode):
    def __init__(self, context, credential, dataset: dict, files: list[dict], samples: list[dict] | None = None):
        self.mfid = dataset["unique_id"]
        tree = _file_tree(files)
        served = {ref.record["mfid"] for ref in _iter_files(tree)}
        metadata = {
            "crucible": {k: dataset.get(k) for k in DATASET_FIELDS},
            "scientific_metadata": dataset.get("scientific_metadata") or {},
            "files": [
                {"filename": f["filename"], "mfid": f["mfid"], "size": f["size"], "sha256": f["sha256_hash"], "served": f["mfid"] in served}
                for f in files
            ],
        }
        if samples is not None:  # None: a request for a file inside the dataset
            _limited(metadata, "samples", samples, _sample_entry)
        super().__init__(context, credential, self.mfid, tree, metadata)


def _iter_files(tree: dict):
    for value in tree.values():
        if isinstance(value, FileRef):
            yield value
        else:
            yield from _iter_files(value)


async def open_file(context: Context, credential, dataset_mfid: str, ref: FileRef):
    """Open a file the caller has just been allowed to see, downloading it first if needed.

    The caller's access was checked when their dataset node was built from Crucible's
    responses. A local copy is only reached through that node, so a cached copy is
    never served to someone Crucible did not just list the file for.
    """
    cache = context.cache
    record = ref.record
    for attempt in range(2):
        path = await anyio.to_thread.run_sync(cache.lookup, dataset_mfid, record)
        url = None
        if path is None and attempt == 0 and _reads_ranges(context, ref):
            adapter, url = await _open_remote(context, credential, dataset_mfid, record)
            if adapter is not None:
                return adapter
        if path is None:
            if url is None:
                url, _ = await _crucible(context.client.download_link(credential, record["mfid"]))
            if not url:
                raise NoEntry([record["filename"]])
            try:
                path = await _fetch_within_wait(context, dataset_mfid, record, url)
            except FileTooLarge as err:
                raise HTTPException(status_code=507, detail=str(err)) from None
            except CacheFull as err:
                raise HTTPException(status_code=503, detail=str(err), headers={"Retry-After": "30"}) from None
            except (OSError, httpx.HTTPError) as err:
                raise HTTPException(status_code=502, detail=f"Could not copy {record['filename']} from storage: {err}") from None
        try:
            return await anyio.to_thread.run_sync(_open_adapter, cache, dataset_mfid, ref, path)
        except FileNotFoundError:
            if attempt:  # evicted twice in a row: the cache is badly undersized
                raise HTTPException(status_code=503, detail="File was evicted while opening; try again.", headers={"Retry-After": "5"}) from None
            # Evicted between lookup and open: download it again.


def _reads_ranges(context: Context, ref: FileRef) -> bool:
    return (context.range_reads == "auto" and context.copy_max is not None and context.remote is not None
            and ref.mimetype == "application/x-hdf5" and ref.record["size"] > context.copy_max
            and remote_hdf5.available())


async def _open_remote(context: Context, credential, dataset_mfid: str, record: dict):
    """Tiled's HDF5 adapter over the signed URL, or (None, url) when the file must be copied.

    Returns the signed URL it fetched, if any, so the copy path need not ask again.
    """
    version = file_version(record)
    adapter = context.remote.cached(credential, record, version)
    if adapter is not None:
        return adapter, None
    url, expires_in = await _crucible(context.client.download_link(credential, record["mfid"]))
    if not url:
        raise NoEntry([record["filename"]])
    try:
        adapter = await anyio.to_thread.run_sync(context.remote.open, credential, record, version, url, expires_in)
    except remote_hdf5.RangeNotSupported as err:
        logger.warning("range reads unavailable for %s/%s, copying instead: %s", dataset_mfid, record["filename"], err)
        return None, url
    except Exception as err:
        raise HTTPException(status_code=502, detail=f"Could not read {record['filename']} as HDF5 from storage: {err}") from None
    if context.background_copy:
        _start_background_copy(context, dataset_mfid, record, url)
    return adapter, url


def _start_background_copy(context: Context, dataset_mfid: str, record: dict, url: str) -> None:
    """Copy a range-read file in the background; later requests then read the local copy."""
    if record["mfid"] in context.background:
        return
    context.background.add(record["mfid"])

    def run():
        try:
            _fetch_logged(context.cache, dataset_mfid, record, url)
        except Exception:
            pass  # logged by _fetch_logged; the file keeps being read by range
        finally:
            context.background.discard(record["mfid"])

    threading.Thread(target=run, name=f"copy-{record['mfid']}", daemon=True).start()


async def _fetch_within_wait(context: Context, dataset_mfid: str, record: dict, url: str):
    """Copy the file, waiting at most context.download_wait; then 503 while it continues.

    The download thread is abandoned, not stopped, when the wait ends: it finishes the
    copy, so the client's retry (the Tiled client retries 5xx) finds it in the cache.
    """
    with anyio.move_on_after(context.download_wait):
        return await anyio.to_thread.run_sync(_fetch_logged, context.cache, dataset_mfid, record, url,
                                              abandon_on_cancel=True, limiter=context.download_limiter)
    size_mb = record["size"] / 1e6
    raise HTTPException(status_code=503, headers={"Retry-After": "15"},
                        detail=f"{record['filename']} ({size_mb:.0f} MB) is still being copied from storage; try again shortly.")


def _fetch_logged(cache: LocalFileCache, dataset_mfid: str, record: dict, url: str):
    try:
        return cache.fetch(dataset_mfid, record, url)
    except Exception:
        # A download whose request stopped waiting has nobody to report to but the log.
        logger.exception("copying %s/%s failed", dataset_mfid, record["filename"])
        raise


def _open_adapter(cache: LocalFileCache, dataset_mfid: str, ref: FileRef, path):
    adapter_class = DEFAULT_ADAPTERS_BY_MIMETYPE[ref.mimetype]
    kwargs = {}
    if getattr(adapter_class, "accepts_readable_directories", False):
        # HDF5 external links and virtual datasets may only reach this dataset's files.
        kwargs["readable_directories"] = [str(cache.dataset_dir(dataset_mfid))]
    try:
        return adapter_class.from_uris(ensure_uri(str(path)), **kwargs)
    except FileNotFoundError:
        raise
    except Exception as err:
        raise HTTPException(status_code=502, detail=f"Could not read {ref.record['filename']} as {ref.mimetype}: {err}") from None

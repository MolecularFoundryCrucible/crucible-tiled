"""Serve large HDF5 files with Tiled's own HDF5 adapter, reading byte ranges over HTTP.

Tiled's HDF5 adapter opens files by path: every entry point calls
``tiled.adapters.hdf5.path_from_uri``, which accepts only ``file://``. h5py itself
reads any Python file object, and an fsspec HTTP file is one that fetches byte
ranges on demand. Two patches connect them. They know nothing about Crucible: they
make Tiled's HDF5 adapter accept an ``http(s)://`` URI, such as a signed URL. They
are applied only to a Tiled version they were tested with (``TESTED_TILED_VERSIONS``);
on any other version range reads are off and every file is copied (``available()``
is False):

1. ``path_from_uri`` opens an ``http://`` or ``https://`` URI as an fsspec file
   (``open_http``), and defers to Tiled for every other URI.
2. ``ReferenceGuard`` (Tiled's check on external links, virtual datasets and
   external raw data) is given the name h5py reports for a file object, so the
   check keeps working. Remote files are opened with ``readable_directories=[]``:
   no local file may be reached from one. HDF5 itself cannot follow an external
   link out of a file opened through a file object (it tries the same driver on the
   target and fails), so this is a second line of defence: a crafted upload cannot
   make the server read other files on its disk, other datasets' copies included.
   (For copies, which are real files, the guard limited to the dataset's own
   directory is what stops such links; see tree._open_adapter.)
3. ``HDF5ArrayAdapter.read`` and ``read_block`` hand a simple slice straight to h5py
   (``_direct_read``). Tiled serves an HDF5 dataset as a dask array with one task per
   HDF5 chunk; a task reads its whole chunk and the slice is cut out afterwards. A
   contiguous (unchunked) dataset has no chunks, so Tiled makes the whole dataset one
   chunk, and every slice of it, however small, reads all of it: gigabytes of byte
   ranges for one image plane, longer than any proxy waits. h5py reads only the bytes a
   selection covers. Only arrays from a single file, with no slice or squeeze option,
   read directly (the other cases keep Tiled's path), and only selections h5py takes as
   numpy does: integers, slices with a positive step, and Ellipsis. This applies to
   copies as well as to remote files.

``open_http`` first sends ``Range: bytes=0-0`` and requires a 206 answer: a server
that ignores ranges would make fsspec fetch the whole file for every block. The
size comes from that answer's ``Content-Range``, so fsspec never sends a HEAD
request, which signed GET URLs refuse. Tiled reopens the URI for each array it
serves, so open files are kept per URI, sharing one block cache.

Tiled holds the URI, so a signed URL can appear in error messages and logs, as the
name h5py reports for the file. It is the URL Crucible would give the same caller
from ``/files/{id}/download_link``. ``RemoteHDF5`` keeps opened adapters per
credential (SHA-256 of it, file mfid, file version) until ``URL_MARGIN`` seconds
before the URL expires. Each request still reaches the file through its dataset
node, built from Crucible's answers for that request's credential, so lost access
applies at once.
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
import threading
import time
from collections import OrderedDict
from typing import Any, Callable

logger = logging.getLogger(__name__)

TESTED_TILED_VERSIONS = {"0.2.23"}
URL_MARGIN = 120  # seconds before a signed URL expires that its adapter stops being reused


class RangeNotSupported(OSError):
    """The URL does not serve byte ranges, so the file is copied instead."""


class _Settings:
    block_size = 256 * 1024
    max_blocks = 256  # per file: max_blocks * block_size bytes of cache
    max_files = 32
    # Maps a URL to the URL to connect to and extra headers (CRUCIBLE_TILED_STORAGE_CONNECT_TO).
    route: Callable[[str], tuple[str, dict]] = staticmethod(lambda url: (url, {}))


settings = _Settings()
_files: OrderedDict[str, Any] = OrderedDict()  # URI -> open fsspec file
_files_lock = threading.Lock()
_fs = None
_patched = False
_patch_error: str | None = None


def configure(*, block_size: int | None = None, max_blocks: int | None = None, max_files: int | None = None,
              route: Callable[[str], tuple[str, dict]] | None = None) -> None:
    """Set how HTTP files are opened, for every adapter in this process."""
    if block_size is not None:
        settings.block_size = block_size
    if max_blocks is not None:
        settings.max_blocks = max_blocks
    if max_files is not None:
        settings.max_files = max_files
    if route is not None:
        settings.route = route


def _install_patches() -> None:
    global _patched, _patch_error
    if _patched or _patch_error:
        return
    try:
        import dask.array
        import tiled
        import tiled.adapters.hdf5 as th
        from tiled.ndslice import NDSlice

        if tiled.__version__ not in TESTED_TILED_VERSIONS:
            raise RuntimeError(f"Tiled {tiled.__version__} is not one of the tested versions {sorted(TESTED_TILED_VERSIONS)}")
        original_path_from_uri = th.path_from_uri
        original_guard_init = th.ReferenceGuard.__init__

        def path_from_uri(uri):
            if isinstance(uri, str) and uri.startswith(("http://", "https://")):
                return open_http(uri)
            return original_path_from_uri(uri)

        def guard_init(self, filename, directories, open_kwargs=None):
            if not isinstance(filename, (str, bytes, os.PathLike)):
                filename = repr(filename)  # the name h5py reports for a file object
            return original_guard_init(self, filename, directories, open_kwargs)

        original_array_from_uris = th.HDF5ArrayAdapter.from_uris.__func__
        original_read = th.HDF5ArrayAdapter.read
        original_read_block = th.HDF5ArrayAdapter.read_block

        def array_from_uris(cls, *data_uris, dataset=None, slice=None, squeeze=False, **kwargs):
            adapter = original_array_from_uris(cls, *data_uris, dataset=dataset, slice=slice, squeeze=squeeze, **kwargs)
            array = adapter._array
            # Tiled's own per-chunk graph (not the object-dtype or empty/scalar cases) of one file.
            if (len(data_uris) == 1 and not slice and not squeeze and isinstance(array, dask.array.Array)
                    and array.name.startswith("hdf5-stack-") and array.shape == tuple(adapter.structure().shape)):
                adapter._direct = (data_uris[0], dataset, kwargs)
            return adapter

        def read(self, slice=NDSlice(...)):
            selection = tuple(slice) if slice else ()
            if getattr(self, "_direct", None) and _h5py_selection(selection):
                return _direct_read(th, self._direct, selection)
            return original_read(self, slice)

        def read_block(self, block, slice=NDSlice(...)):
            if getattr(self, "_direct", None):  # the block is plain slices; the rest is cut by numpy
                data = _direct_read(th, self._direct, tuple(block.slice_from_chunks(self.structure().chunks)))
                return data[tuple(slice)] if slice else data
            return original_read_block(self, block, slice)

        th.path_from_uri = path_from_uri
        th.ReferenceGuard.__init__ = guard_init
        th.HDF5ArrayAdapter.from_uris = classmethod(array_from_uris)
        th.HDF5ArrayAdapter.read = read
        th.HDF5ArrayAdapter.read_block = read_block
        _patched = True
    except Exception as err:  # any surprise: no range reads, files are copied
        _patch_error = str(err)
        logger.warning("HDF5 range reads are off: %s", err)


def _h5py_selection(selection: tuple) -> bool:
    """Whether h5py reads this selection exactly as numpy would index it."""
    return all(
        item is Ellipsis or (isinstance(item, int) and not isinstance(item, bool))
        or (isinstance(item, slice) and (item.step is None or item.step > 0))
        for item in selection
    )


def _direct_read(th, direct: tuple, selection: tuple):
    """Read a selection of a dataset with h5py, which fetches only the bytes it covers."""
    uri, dataset, open_kwargs = direct
    with th.h5open(th.path_from_uri(uri), dataset, **open_kwargs) as ds:
        return ds[selection]


def available() -> bool:
    _install_patches()
    return _patched


def unavailable_reason() -> str | None:
    _install_patches()
    return _patch_error


def open_http(uri: str):
    """An fsspec file reading the URI in byte ranges, reused for repeated opens of the same URI."""
    with _files_lock:
        fileobj = _files.get(uri)
        if fileobj is not None:
            _files.move_to_end(uri)
            return fileobj
    connect_url, headers = settings.route(uri)
    size = _probe(connect_url, headers)
    global _fs
    if _fs is None:
        import fsspec

        _fs = fsspec.filesystem("https", skip_instance_cache=True)
    fileobj = _fs.open(
        connect_url, "rb", size=size, block_size=settings.block_size,
        cache_type="blockcache", cache_options={"maxblocks": settings.max_blocks}, headers=headers,
    )
    with _files_lock:
        fileobj = _files.setdefault(uri, fileobj)
        _files.move_to_end(uri)
        while len(_files) > settings.max_files:
            _files.popitem(last=False)  # not closed: an adapter may still read it
    return fileobj


def forget(uri: str) -> None:
    with _files_lock:
        _files.pop(uri, None)


_CONTENT_RANGE = re.compile(r"bytes\s+0-0/(\d+)$")


def _probe(url: str, headers: dict) -> int:
    """The file's size, or RangeNotSupported if the server ignores Range."""
    import httpx

    try:
        # Streamed and closed after the status line: a server that ignores Range would
        # otherwise send the whole file here.
        with httpx.stream("GET", url, headers={**headers, "Range": "bytes=0-0"}, timeout=15) as response:
            status = response.status_code
            content_range = response.headers.get("content-range", "")
    except httpx.HTTPError as err:
        raise RangeNotSupported(f"probe failed: {err}") from err
    if status != 206:
        raise RangeNotSupported(f"ranged GET answered {status}, not 206")
    match = _CONTENT_RANGE.match(content_range.strip())
    if not match:
        raise RangeNotSupported(f"206 without a usable Content-Range: {content_range!r}")
    return int(match.group(1))


class RemoteHDF5:
    """Opens HDF5 files at signed URLs with Tiled's HDF5Adapter, and reuses them per credential."""

    def __init__(self, *, max_files: int = 32, route: Callable[[str], tuple[str, dict]] | None = None,
                 clock: Callable[[], float] = time.time):
        self.max_files = max_files
        self.clock = clock
        self.opens = 0
        self.hits = 0
        self._adapters: OrderedDict[tuple, tuple[Any, str, float]] = OrderedDict()
        self._lock = threading.Lock()
        configure(max_files=max_files, route=route)

    def cached(self, credential: str | None, record: dict, version: str):
        """The adapter opened earlier for this credential and file version, if still valid."""
        key = _key(credential, record, version)
        with self._lock:
            entry = self._adapters.get(key)
            if entry is None:
                return None
            adapter, url, expires_at = entry
            if self.clock() >= expires_at:
                self._adapters.pop(key, None)
                forget(url)
                return None
            self._adapters.move_to_end(key)
            self.hits += 1
            return adapter

    def open(self, credential: str | None, record: dict, version: str, url: str, expires_in: int | None):
        """Open the file at a signed URL (blocking: run it in a worker thread)."""
        import tiled.adapters.hdf5 as th

        try:
            adapter = th.HDF5Adapter.from_uris(url, readable_directories=[])
        except Exception:
            forget(url)
            raise
        self.opens += 1
        lifetime = (expires_in if expires_in is not None else 3600) - URL_MARGIN
        if lifetime > 0:
            with self._lock:
                self._adapters[_key(credential, record, version)] = (adapter, url, self.clock() + lifetime)
                while len(self._adapters) > self.max_files:
                    _, (_, old_url, _) = self._adapters.popitem(last=False)
                    forget(old_url)
        else:
            forget(url)
        return adapter


def _key(credential: str | None, record: dict, version: str) -> tuple:
    who = "anonymous" if credential is None else hashlib.sha256(credential.encode()).hexdigest()
    return (who, record["mfid"], version)

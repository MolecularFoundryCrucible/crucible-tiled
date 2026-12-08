"""Copies of Crucible files on the Tiled VM's disk, with a size budget and LRU eviction.

Layout under the cache root::

    datasets/{dataset mfid}/{relative filename}   the copies; Tiled's adapters open these
    meta/{dataset mfid}/{file mfid}.json          version, sha256, size and path of each copy
    partial/{id}.part                             downloads in progress
    reservations/{id}.json                        space claimed by downloads in progress
    locks/                                        lock files (cross-process coordination)

Files keep their relative paths inside their dataset, so formats that span several
files (HDF5 external links, TIFF stacks) find their neighbouring files. A copy is
current when its meta file records the version (the file record's ``etag``, which
changes whenever the stored object changes) and the size in Crucible's file record.
A file replaced in Crucible gets a new etag, so it is downloaded again and renamed
over the old copy. Requests already reading the old copy keep their open handle.

Integrity
---------
Downloads are taken byte for byte (``Accept-Encoding: identity``), and a body that
is shorter or longer than the recorded size is refused. Crucible's ``sha256_hash``
is the uploading client's claim, which the API does not check, so a mismatch is by
default logged and counted (``crucible_tiled_cache_sha256_mismatches``) but the copy
is kept: refusing it would make the file unreadable through Tiled. ``verify_sha256=
"strict"`` refuses such copies instead.

Eviction
--------
* Budget: ``max_bytes`` for copies, downloads in progress and their reservations.
  When a new download would go over it, the least recently used copies are deleted
  until usage plus the new file fits under ``low_water_bytes``. The gap between the
  two keeps eviction from running on every download.
* Free disk: the volume must also keep ``min_free_bytes`` free after the download,
  whatever else is using it. If it would not, more copies are evicted.
* Reservation: Crucible's record gives a file's size before downloading, so its
  space is reserved first. Reservations (not partial files) count toward usage.
  They are never evicted, and are removed when their process is no longer running.
* Last access is the copy's mtime, set on use at most once per ``touch_interval``.
  It survives restarts and does not depend on how the volume handles atime.
* Deleting a copy that a request has open is safe on POSIX: the open handle keeps
  working. If a copy is evicted between "it is here" and "Tiled opens it", the
  caller gets FileNotFoundError and calls ``ensure`` again (see tree.py).
* Several worker processes share one cache. The reserve-and-evict step runs under
  an exclusive ``flock`` on ``locks/budget.lock``. Each file is downloaded under
  its own lock, so two processes do not fetch the same file. Downloads themselves
  run outside the budget lock.

Usage is computed by scanning the cache when a download needs space, which is
fine up to around 10^5 files. A larger cache would want an index (e.g. SQLite).
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Callable

import httpx

try:
    from prometheus_client import Counter, Gauge, Histogram
except ImportError:  # metrics are optional
    Counter = Gauge = Histogram = None

logger = logging.getLogger(__name__)

_http = httpx.Client(timeout=httpx.Timeout(60.0, connect=10.0), follow_redirects=True)


class CacheFull(Exception):
    """Not enough space can be freed right now (other downloads hold reservations)."""


class FileTooLarge(Exception):
    """The file is larger than the whole cache budget."""


def safe_relative_path(filename: str) -> PurePosixPath:
    """A Crucible filename as a path that cannot leave its dataset's directory."""
    path = PurePosixPath(filename.replace("\\", "/"))
    parts = [p for p in path.parts if p not in ("", ".", "/")]
    if not parts or any(p == ".." for p in parts) or any(p.startswith(".crucible") for p in parts):
        raise ValueError(f"Unsafe filename {filename!r}")
    return PurePosixPath(*parts)


def file_version(record: dict) -> str:
    """What changes whenever a file's stored content changes: its etag, else its sha256."""
    return record.get("etag") or f"sha256:{record['sha256_hash']}"


_SAFE_SEGMENT = re.compile(r"^[A-Za-z0-9._:@+-]+$")


def _segment(value: str) -> str:
    if not _SAFE_SEGMENT.match(value) or value in (".", ".."):
        raise ValueError(f"Unsafe identifier {value!r}")
    return value


def parse_connect_to(value: str | None) -> dict[str, str]:
    """'localhost:8080=proxy:80,other:80=store:8333' -> {'localhost:8080': 'proxy:80', ...}.

    For a container that cannot reach the address in signed URLs (a single-host bundle
    whose public address is http://localhost:8080): the download connects to the
    mapped address instead but sends the original Host header, so the store's
    signature check still passes. Plain HTTP only: over HTTPS the certificate would
    not match the mapped address.
    """
    mapping = {}
    for item in (value or "").split(","):
        item = item.strip()
        if not item:
            continue
        source, sep, target = item.partition("=")
        if not sep or not source.strip() or not target.strip():
            raise ValueError(f"Bad connect-to entry {item!r}; expected host:port=host:port")
        mapping[source.strip().lower()] = target.strip()
    return mapping


def parse_size(value: str | int | float | None, total: int) -> int | None:
    """'500G', '80%' (of the volume), or a number of bytes."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return int(value)
    text = value.strip().upper()
    if text.endswith("%"):
        return int(total * float(text[:-1]) / 100)
    units = {"K": 1 << 10, "M": 1 << 20, "G": 1 << 30, "T": 1 << 40}
    if text[-1:] == "B":
        text = text[:-1]
    if text[-1:] in units:
        return int(float(text[:-1]) * units[text[-1]])
    return int(text)


@dataclass
class CacheStats:
    hits: int = 0
    downloads: int = 0
    downloaded_bytes: int = 0
    evictions: int = 0
    evicted_bytes: int = 0
    sha256_mismatches: int = 0


class _Metrics:
    def __init__(self):
        self.enabled = Counter is not None
        if not self.enabled:
            return
        self.hits = Counter("crucible_tiled_cache_hits", "Requests served from a local copy")
        self.misses = Counter("crucible_tiled_cache_misses", "Requests that had to download the file")
        self.evictions = Counter("crucible_tiled_cache_evictions", "Copies evicted")
        self.evicted_bytes = Counter("crucible_tiled_cache_evicted_bytes", "Bytes evicted")
        self.sha256_mismatches = Counter("crucible_tiled_cache_sha256_mismatches",
                                         "Downloads whose content did not match the sha256 in Crucible's record")
        self.bytes_used = Gauge("crucible_tiled_cache_bytes", "Bytes used by copies and reservations", multiprocess_mode="max")
        self.download_seconds = Histogram("crucible_tiled_cache_download_seconds", "Time to download one file",
                                          buckets=(0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 900))


_METRICS: _Metrics | None = None


def _metrics() -> _Metrics:
    global _METRICS
    if _METRICS is None:
        _METRICS = _Metrics()
    return _METRICS


class LocalFileCache:
    def __init__(self, root: str | Path, *, max_bytes: str | int | None = "80%", low_water_bytes: str | int | None = None,
                 min_free_bytes: str | int | None = "1G", touch_interval: float = 60.0,
                 connect_to: str | dict | None = None, verify_sha256: str = "warn",
                 client: httpx.Client | None = None, clock: Callable[[], float] = time.time):
        self.root = Path(root).resolve()
        for sub in ("datasets", "meta", "partial", "reservations", "locks"):
            (self.root / sub).mkdir(parents=True, exist_ok=True)
        total = shutil.disk_usage(self.root).total
        self.max_bytes = parse_size(max_bytes, total) or int(total * 0.8)
        self.low_water_bytes = parse_size(low_water_bytes, total) or int(self.max_bytes * 0.875)
        if self.low_water_bytes > self.max_bytes:
            raise ValueError("low_water_bytes must not exceed max_bytes")
        self.min_free_bytes = parse_size(min_free_bytes, total) or 0
        self.touch_interval = touch_interval
        self.connect_to = connect_to if isinstance(connect_to, dict) else parse_connect_to(connect_to)
        if verify_sha256 not in ("warn", "strict"):
            raise ValueError("verify_sha256 must be 'warn' or 'strict'")
        self.verify_sha256 = verify_sha256
        self.clock = clock
        self.stats = CacheStats()
        self._client = client or _http
        self._metrics = _metrics()
        self._clean_partials()

    # --- paths -----------------------------------------------------------------------
    def dataset_dir(self, dataset_mfid: str) -> Path:
        return self.root / "datasets" / _segment(dataset_mfid)

    def path_for(self, dataset_mfid: str, filename: str) -> Path:
        return self.dataset_dir(dataset_mfid) / safe_relative_path(filename)

    def _meta_path(self, dataset_mfid: str, file_mfid: str) -> Path:
        return self.root / "meta" / _segment(dataset_mfid) / f"{_segment(file_mfid)}.json"

    # --- lookup ---------------------------------------------------------------------
    def lookup(self, dataset_mfid: str, record: dict) -> Path | None:
        """The current local copy of this file, or None. Marks it as used."""
        path = self.path_for(dataset_mfid, record["filename"])
        meta = self._read_meta(dataset_mfid, record["mfid"])
        if meta is None or meta.get("version") != file_version(record) or meta.get("path") != record["filename"]:
            return None
        try:
            st = path.stat()
        except FileNotFoundError:
            return None
        if st.st_size != record["size"]:
            return None
        now = self.clock()
        if now - st.st_mtime >= self.touch_interval:
            try:
                os.utime(path, (now, now))
            except FileNotFoundError:
                return None  # evicted just now
        self.stats.hits += 1
        if self._metrics.enabled:
            self._metrics.hits.inc()
        return path

    def _read_meta(self, dataset_mfid, file_mfid):
        try:
            return json.loads(self._meta_path(dataset_mfid, file_mfid).read_text())
        except (FileNotFoundError, ValueError):
            return None

    # --- download -------------------------------------------------------------------
    def fetch(self, dataset_mfid: str, record: dict, url: str) -> Path:
        """Download this file into the cache, unless another process just did. Returns its path."""
        target = self.path_for(dataset_mfid, record["filename"])
        size = record["size"]
        with self._flock(f"file-{_segment(record['mfid'])}.lock"):
            if (path := self.lookup(dataset_mfid, record)) is not None:
                return path
            if self._metrics.enabled:
                self._metrics.misses.inc()
            reservation = self._reserve(size)
            partial = self.root / "partial" / f"{reservation.stem}.part"
            started = time.monotonic()
            try:
                digest = hashlib.sha256()
                received = 0
                connect_url, headers = self._route(url)
                headers["Accept-Encoding"] = "identity"  # the stored bytes, never a transcoded form
                with open(partial, "wb") as out, self._client.stream("GET", connect_url, headers=headers) as response:
                    response.raise_for_status()
                    for chunk in response.iter_bytes(1 << 20):
                        received += len(chunk)
                        if received > size:
                            raise OSError(f"{record['filename']}: more data than the {size} bytes Crucible recorded")
                        digest.update(chunk)
                        out.write(chunk)
                if received != size:
                    raise OSError(f"{record['filename']}: received {received} bytes, Crucible recorded {size}")
                actual = digest.hexdigest()
                if actual != record["sha256_hash"]:
                    if self.verify_sha256 == "strict":
                        raise OSError(f"{record['filename']}: downloaded content does not match Crucible's sha256")
                    self.stats.sha256_mismatches += 1
                    if self._metrics.enabled:
                        self._metrics.sha256_mismatches.inc()
                    logger.warning("sha256 mismatch for %s/%s (file %s): record says %s, content is %s; keeping the copy",
                                   dataset_mfid, record["filename"], record["mfid"], record["sha256_hash"], actual)
                target.parent.mkdir(parents=True, exist_ok=True)
                os.replace(partial, target)  # readers of an older copy keep their handle
                now = self.clock()
                os.utime(target, (now, now))
                self._write_meta(dataset_mfid, record)
            finally:
                partial.unlink(missing_ok=True)
                reservation.unlink(missing_ok=True)
            self.stats.downloads += 1
            self.stats.downloaded_bytes += size
            if self._metrics.enabled:
                self._metrics.download_seconds.observe(time.monotonic() - started)
            logger.info("cached %s/%s (%d bytes) in %.1fs", dataset_mfid, record["filename"], size, time.monotonic() - started)
            return target

    def _route(self, url: str) -> tuple[str, dict]:
        """Apply connect_to: the address to connect to, and the Host header to send."""
        parsed = httpx.URL(url)
        authority = f"{parsed.host}:{parsed.port or (443 if parsed.scheme == 'https' else 80)}".lower()
        target = self.connect_to.get(authority)
        if target is None:
            return url, {}
        if parsed.scheme != "http":
            raise OSError(f"connect_to applies to plain HTTP only, not {parsed.scheme}://{authority}")
        host, _, port = target.rpartition(":")
        original_host = parsed.netloc.decode("ascii")
        return str(parsed.copy_with(host=host, port=int(port))), {"Host": original_host}

    def _write_meta(self, dataset_mfid, record):
        meta_path = self._meta_path(dataset_mfid, record["mfid"])
        meta_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = meta_path.with_suffix(f".{secrets.token_hex(4)}.tmp")
        tmp.write_text(json.dumps({"path": record["filename"], "version": file_version(record),
                                   "sha256": record["sha256_hash"], "size": record["size"],
                                   "file_mfid": record["mfid"], "dataset_mfid": dataset_mfid}))
        os.replace(tmp, meta_path)

    # --- budget ---------------------------------------------------------------------
    def _reserve(self, size: int) -> Path:
        if size > self.max_bytes:
            raise FileTooLarge(f"File of {size} bytes is larger than the cache budget of {self.max_bytes} bytes")
        with self._flock("budget.lock"):
            copies, reserved = self._scan()
            used = sum(s for _, s, _ in copies) + reserved
            if used + size > self.max_bytes or self._free_bytes() < size + self.min_free_bytes:
                target = max(self.low_water_bytes - size, 0)
                for path, file_size, _ in sorted(copies, key=lambda c: c[2]):  # least recently used first
                    if used <= target and self._free_bytes() >= size + self.min_free_bytes:
                        break
                    if self._evict(path):
                        used -= file_size
                if used + size > self.max_bytes or self._free_bytes() < size + self.min_free_bytes:
                    raise CacheFull(f"Cannot free {size} bytes: {used} bytes in use or reserved, "
                                    f"{self._free_bytes()} bytes free on the volume")
            reservation = self.root / "reservations" / f"{secrets.token_hex(8)}.json"
            reservation.write_text(json.dumps({"size": size, "pid": os.getpid()}))
            if self._metrics.enabled:
                self._metrics.bytes_used.set(used + size)
            return reservation

    def _free_bytes(self) -> int:
        return shutil.disk_usage(self.root).free

    def _scan(self):
        """Return ([(path, size, last_access)] for copies, bytes reserved by live downloads)."""
        copies = []
        for dirpath, _, filenames in os.walk(self.root / "datasets"):
            for name in filenames:
                path = Path(dirpath) / name
                try:
                    st = path.stat()
                except FileNotFoundError:
                    continue
                copies.append((path, st.st_size, st.st_mtime))
        reserved = 0
        for reservation in (self.root / "reservations").glob("*.json"):
            try:
                info = json.loads(reservation.read_text())
            except (FileNotFoundError, ValueError):
                continue
            if _process_alive(info.get("pid")):
                reserved += int(info.get("size", 0))
            else:  # left behind by a process that died mid-download
                reservation.unlink(missing_ok=True)
                (self.root / "partial" / f"{reservation.stem}.part").unlink(missing_ok=True)
        return copies, reserved

    def _evict(self, path: Path) -> bool:
        try:
            size = path.stat().st_size
            path.unlink()
        except FileNotFoundError:
            return False
        # Drop the meta file that points at this copy.
        try:
            rel = path.relative_to(self.root / "datasets")
            dataset_mfid, filename = rel.parts[0], PurePosixPath(*rel.parts[1:]).as_posix()
            for meta_path in (self.root / "meta" / dataset_mfid).glob("*.json"):
                try:
                    if json.loads(meta_path.read_text()).get("path") == filename:
                        meta_path.unlink(missing_ok=True)
                except (FileNotFoundError, ValueError):
                    continue
            _remove_empty_parents(path.parent, self.root / "datasets")
        except (ValueError, IndexError):
            pass
        self.stats.evictions += 1
        self.stats.evicted_bytes += size
        if self._metrics.enabled:
            self._metrics.evictions.inc()
            self._metrics.evicted_bytes.inc(size)
        logger.info("evicted %s (%d bytes)", path, size)
        return True

    def usage(self) -> int:
        copies, reserved = self._scan()
        return sum(s for _, s, _ in copies) + reserved

    # --- housekeeping ---------------------------------------------------------------
    def _clean_partials(self):
        """On startup: drop downloads and reservations left by processes that are gone."""
        with self._flock("budget.lock"):
            self._scan()
            live = {r.stem for r in (self.root / "reservations").glob("*.json")}
            for partial in (self.root / "partial").glob("*.part"):
                if partial.stem not in live:
                    partial.unlink(missing_ok=True)

    @contextmanager
    def _flock(self, name: str):
        with open(self.root / "locks" / name, "a") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)


def _process_alive(pid) -> bool:
    if not isinstance(pid, int):
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _remove_empty_parents(directory: Path, stop: Path):
    while directory != stop and stop in directory.parents:
        try:
            directory.rmdir()
        except OSError:
            return
        directory = directory.parent

"""Unit tests for the local file cache: budget, LRU eviction, reservations, locking."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import threading

import httpx
import pytest

from crucible_tiled import tree as tree_module
from crucible_tiled.local_cache import CacheFull, FileTooLarge, LocalFileCache, parse_connect_to, parse_size, safe_relative_path


class Clock:
    def __init__(self):
        self.now = 1_700_000_000.0

    def __call__(self):
        return self.now


class Storage:
    """Serves file contents at http://storage/{file mfid}, counting downloads."""

    def __init__(self):
        self.blobs: dict[str, bytes] = {}
        self.downloads: list[str] = []
        self.gate: threading.Event | None = None

    def handler(self, request):
        mfid = request.url.path.strip("/")
        self.downloads.append(mfid)
        if self.gate is not None:
            self.gate.wait(5)
        return httpx.Response(200, content=self.blobs[mfid])

    def client(self):
        return httpx.Client(transport=httpx.MockTransport(self.handler))

    def add(self, mfid, filename, content: bytes):
        self.blobs[mfid] = content
        return {"mfid": mfid, "filename": filename, "size": len(content), "sha256_hash": hashlib.sha256(content).hexdigest()}


@pytest.fixture
def storage():
    return Storage()


@pytest.fixture
def clock():
    return Clock()


def make_cache(tmp_path, storage, clock, **kwargs):
    kwargs.setdefault("min_free_bytes", 0)
    return LocalFileCache(tmp_path / "cache", client=storage.client(), clock=clock, touch_interval=10, **kwargs)


def fetch(cache, record, dataset="ds"):
    return cache.fetch(dataset, record, f"http://storage/{record['mfid']}")


def test_fetch_then_lookup(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=1000)
    record = storage.add("f1", "dir/a.h5", b"x" * 100)
    assert cache.lookup("ds", record) is None
    path = fetch(cache, record)
    assert path == cache.root / "datasets" / "ds" / "dir" / "a.h5"
    assert path.read_bytes() == b"x" * 100
    assert cache.lookup("ds", record) == path
    assert fetch(cache, record) == path  # already there: no second download
    assert storage.downloads == ["f1"]
    assert not list((cache.root / "reservations").iterdir()) and not list((cache.root / "partial").iterdir())


def test_sha256_mismatch_is_kept_and_counted_by_default(tmp_path, storage, clock):
    # Crucible's sha256 is the uploader's unverified claim; refusing would hide the file.
    cache = make_cache(tmp_path, storage, clock, max_bytes=1000)
    record = storage.add("f1", "a.h5", b"x" * 100)
    storage.blobs["f1"] = b"y" * 100
    path = fetch(cache, record)
    assert path.read_bytes() == b"y" * 100
    assert cache.stats.sha256_mismatches == 1
    assert cache.lookup("ds", record) == path


def test_sha256_mismatch_is_refused_when_strict(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=1000, verify_sha256="strict")
    record = storage.add("f1", "a.h5", b"x" * 100)
    storage.blobs["f1"] = b"y" * 100
    with pytest.raises(OSError, match="does not match"):
        fetch(cache, record)
    assert cache.lookup("ds", record) is None
    assert cache.usage() == 0
    assert not list((cache.root / "partial").iterdir())


@pytest.mark.parametrize("content", [b"x" * 99, b"x" * 101])
def test_size_mismatch_is_always_refused(tmp_path, storage, clock, content):
    cache = make_cache(tmp_path, storage, clock, max_bytes=1000)
    record = storage.add("f1", "a.h5", b"x" * 100)
    storage.blobs["f1"] = content
    with pytest.raises(OSError):
        fetch(cache, record)
    assert cache.usage() == 0


def test_new_etag_means_a_new_copy_even_with_the_same_claimed_sha256(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=1000)
    record = {**storage.add("f1", "a.h5", b"x" * 100), "etag": '"v1"'}
    fetch(cache, record)
    storage.blobs["f1"] = b"z" * 100  # replaced, by a client that sent the old hash again
    replaced = {**record, "etag": '"v2"'}
    assert cache.lookup("ds", replaced) is None
    assert fetch(cache, replaced).read_bytes() == b"z" * 100


def test_downloads_ask_for_the_stored_bytes(tmp_path, clock):
    seen = []

    def handler(request):
        seen.append(request.headers.get("accept-encoding"))
        return httpx.Response(200, content=b"x")

    cache = LocalFileCache(tmp_path / "cache", client=httpx.Client(transport=httpx.MockTransport(handler)), clock=clock, min_free_bytes=0)
    cache.fetch("ds", {"mfid": "f1", "filename": "a", "size": 1, "sha256_hash": hashlib.sha256(b"x").hexdigest()}, "http://s/f1")
    assert seen == ["identity"]


def test_replaced_file_is_downloaded_again(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=1000)
    old = storage.add("f1", "a.h5", b"old")
    path = fetch(cache, old)
    handle = open(path, "rb")  # a request still reading the old copy
    new = storage.add("f1", "a.h5", b"new!")
    assert cache.lookup("ds", new) is None
    assert fetch(cache, new).read_bytes() == b"new!"
    assert handle.read() == b"old"
    handle.close()


def test_least_recently_used_copies_are_evicted_down_to_low_water(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=400, low_water_bytes=300)
    records = {name: storage.add(f"f-{name}", f"{name}.h5", b"x" * 100) for name in "abcde"}
    for name in "abcd":
        fetch(cache, records[name])
        clock.now += 100
    cache.lookup("ds", records["a"])  # a is now the most recently used
    clock.now += 100
    fetch(cache, records["e"])  # 400 + 100 > 400: evict b, c until 300 - 100 = 200 used
    assert [cache.lookup("ds", records[n]) is not None for n in "abcde"] == [True, False, False, True, True]
    assert cache.usage() == 300
    assert cache.stats.evictions == 2
    # Evicting removes the copy's meta file and empty directories with it.
    assert sorted(p.name for p in (cache.root / "meta" / "ds").iterdir()) == ["f-a.json", "f-d.json", "f-e.json"]


def test_last_access_is_only_touched_every_interval(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=1000)
    path = fetch(cache, storage.add("f1", "a.h5", b"x"))
    first = path.stat().st_mtime
    clock.now += 5
    cache.lookup("ds", storage.add("f1", "a.h5", b"x"))
    assert path.stat().st_mtime == first
    clock.now += 10
    cache.lookup("ds", storage.add("f1", "a.h5", b"x"))
    assert path.stat().st_mtime == clock.now


def test_file_larger_than_budget(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=100)
    with pytest.raises(FileTooLarge):
        fetch(cache, storage.add("f1", "a.h5", b"x" * 101))
    assert storage.downloads == []


def test_reservations_of_running_downloads_count_and_are_not_evicted(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=300, low_water_bytes=300)
    fetch(cache, storage.add("f1", "a.h5", b"x" * 100))
    # Another live process is downloading 250 bytes.
    (cache.root / "reservations" / "other.json").write_text(json.dumps({"size": 250, "pid": os.getppid()}))
    with pytest.raises(CacheFull):
        fetch(cache, storage.add("f2", "b.h5", b"x" * 100))
    assert storage.downloads == ["f1"]  # nothing downloaded for the refused file


def test_reservations_of_dead_processes_are_cleared(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=300)
    dead = subprocess.run([sys.executable, "-c", "import os; print(os.getpid())"], capture_output=True, text=True)
    pid = int(dead.stdout)
    (cache.root / "reservations" / "gone.json").write_text(json.dumps({"size": 250, "pid": pid}))
    (cache.root / "partial" / "gone.part").write_bytes(b"x" * 50)
    fetch(cache, storage.add("f1", "a.h5", b"x" * 100))
    assert not (cache.root / "reservations" / "gone.json").exists()
    assert not (cache.root / "partial" / "gone.part").exists()


def test_startup_removes_leftover_partials(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=300)
    (cache.root / "partial" / "crashed.part").write_bytes(b"x")
    make_cache(tmp_path, storage, clock, max_bytes=300)
    assert not (cache.root / "partial" / "crashed.part").exists()


def test_volume_free_space_is_kept(tmp_path, storage, clock, monkeypatch):
    cache = make_cache(tmp_path, storage, clock, max_bytes=10_000, min_free_bytes=200)
    a = storage.add("fa", "a.h5", b"x" * 100)
    fetch(cache, a)
    clock.now += 100
    # Something else filled the volume: 250 bytes free, and only evicting "a" helps.
    free = {"bytes": 250}
    monkeypatch.setattr(cache, "_free_bytes", lambda: free["bytes"] + (0 if cache.lookup("ds", a) else 100))
    fetch(cache, storage.add("fb", "b.h5", b"x" * 100))
    assert cache.lookup("ds", a) is None
    free["bytes"] = 0
    with pytest.raises(CacheFull):
        fetch(cache, storage.add("fc", "c.h5", b"x" * 100))


def test_concurrent_requests_download_once(tmp_path, storage, clock):
    cache = make_cache(tmp_path, storage, clock, max_bytes=1000)
    record = storage.add("f1", "a.h5", b"x" * 100)
    storage.gate = threading.Event()
    results = []
    threads = [threading.Thread(target=lambda: results.append(fetch(cache, record))) for _ in range(5)]
    for t in threads:
        t.start()
    storage.gate.set()
    for t in threads:
        t.join()
    assert len(set(results)) == 1 and len(results) == 5
    assert storage.downloads == ["f1"]


def test_unsafe_names():
    assert str(safe_relative_path("/a/./b.h5")) == "a/b.h5"
    for bad in ("../b.h5", "a/../../b.h5", "", "/", ".crucible/x"):
        with pytest.raises(ValueError):
            safe_relative_path(bad)


def test_parse_size():
    assert parse_size("80%", 1000) == 800
    assert parse_size("2G", 0) == 2 << 30
    assert parse_size("512MB", 0) == 512 << 20
    assert parse_size(123, 0) == 123
    assert parse_size(None, 0) is None


async def test_copy_evicted_while_opening_is_downloaded_again(tmp_path, storage, clock, monkeypatch):
    cache = make_cache(tmp_path, storage, clock, max_bytes=1000)
    record = {**storage.add("f1", "a.h5", b"x" * 10), "store_id": "s"}

    class FakeCrucible:
        async def download_link(self, credential, file_mfid):
            return f"http://storage/{file_mfid}", 3600

    real_open = tree_module._open_adapter
    attempts = []

    def flaky_open(cache_, dataset_mfid, ref, path):
        attempts.append(path)
        if len(attempts) == 1:
            path.unlink()  # evicted by another process just before Tiled opens it
            raise FileNotFoundError(path)
        return "adapter"

    monkeypatch.setattr(tree_module, "_open_adapter", flaky_open)
    context = tree_module.Context(client=FakeCrucible(), cache=cache)
    ref = tree_module.FileRef(record, "application/x-hdf5")
    assert await tree_module.open_file(context, "alice-key", "ds", ref) == "adapter"
    assert storage.downloads == ["f1", "f1"]
    assert real_open is not flaky_open


def test_connect_to_keeps_the_signed_host(tmp_path, clock):
    seen = []

    def handler(request):
        seen.append((str(request.url), request.headers["host"]))
        return httpx.Response(200, content=b"x" * 10)

    cache = LocalFileCache(tmp_path / "cache", client=httpx.Client(transport=httpx.MockTransport(handler)), clock=clock,
                           min_free_bytes=0, connect_to="localhost:8080=proxy:80")
    record = {"mfid": "f1", "filename": "a.h5", "size": 10, "sha256_hash": hashlib.sha256(b"x" * 10).hexdigest()}
    cache.fetch("ds", record, "http://localhost:8080/crucible-files/ds/_files/u1?X-Amz-Signature=abc")
    assert seen == [("http://proxy/crucible-files/ds/_files/u1?X-Amz-Signature=abc", "localhost:8080")]
    # Other addresses are fetched as given.
    record2 = {**record, "mfid": "f2", "filename": "b.h5"}
    cache.fetch("ds", record2, "http://store.example:9000/b?sig=1")
    assert seen[-1] == ("http://store.example:9000/b?sig=1", "store.example:9000")
    with pytest.raises(ValueError):
        parse_connect_to("localhost:8080")


def test_connect_to_refuses_https(tmp_path, clock):
    cache = LocalFileCache(tmp_path / "cache", clock=clock, min_free_bytes=0, connect_to="example.org:443=proxy:443")
    with pytest.raises(OSError, match="plain HTTP only"):
        cache._route("https://example.org/x")


async def test_slow_copy_returns_503_and_keeps_copying(tmp_path, storage, clock, monkeypatch):
    import anyio
    from fastapi import HTTPException

    cache = make_cache(tmp_path, storage, clock, max_bytes=1000)
    record = {**storage.add("f1", "big.h5", b"x" * 100), "store_id": "s"}
    storage.gate = threading.Event()

    class FakeCrucible:
        async def download_link(self, credential, file_mfid):
            return f"http://storage/{file_mfid}", 3600

    monkeypatch.setattr(tree_module, "_open_adapter", lambda cache_, ds, ref, path: path)
    context = tree_module.Context(client=FakeCrucible(), cache=cache, download_wait=0.2)
    ref = tree_module.FileRef(record, "application/x-hdf5")
    with pytest.raises(HTTPException) as caught:
        await tree_module.open_file(context, "key", "ds", ref)
    assert caught.value.status_code == 503 and caught.value.headers["Retry-After"]
    storage.gate.set()  # the copy finishes in the background
    for _ in range(50):
        if cache.lookup("ds", record):
            break
        await anyio.sleep(0.05)
    assert await tree_module.open_file(context, "key", "ds", ref) == cache.path_for("ds", "big.h5")
    assert storage.downloads == ["f1"]


@pytest.mark.parametrize("status,expected", [(409, 502), (503, 503), (500, 502)])
async def test_crucible_errors_are_passed_on(status, expected):
    from fastapi import HTTPException

    request = httpx.Request("GET", "http://crucible/files/f1/download_link")
    response = httpx.Response(status, request=request, text='{"detail": {"code": "storage_location_invalid"}}')

    async def failing():
        raise httpx.HTTPStatusError("boom", request=request, response=response)

    with pytest.raises(HTTPException) as caught:
        await tree_module._crucible(failing())
    assert caught.value.status_code == expected
    assert "storage_location_invalid" in caught.value.detail

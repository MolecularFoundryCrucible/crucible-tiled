"""The hybrid: large HDF5 files read in byte ranges through signed URLs, everything else copied.

End to end against the fake Crucible, whose storage serves Range requests and refuses HEAD,
as a signed S3 or GCS URL does. copy_max=1 makes every HDF5 file "large".
"""

from __future__ import annotations

import time

import httpx
import numpy
import pytest
import uvicorn

from tiled.client import from_uri
from tiled.server.simple import ThreadedServer

from crucible_tiled import remote_hdf5
from crucible_tiled.app import create_app

from . import fake_crucible


def _serve(app):
    return ThreadedServer(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning")).run_in_thread()


@pytest.fixture(scope="module")
def crucible_url():
    with _serve(fake_crucible.app) as url:
        yield url


def _app(crucible_url, tmp_path_factory, **kwargs):
    return create_app(crucible_url, cache_dir=str(tmp_path_factory.mktemp("cache")), min_free_bytes=0, **kwargs)


@pytest.fixture(scope="module")
def hybrid(crucible_url, tmp_path_factory):
    app = _app(crucible_url, tmp_path_factory, copy_max=1)
    with _serve(app) as url:
        app.url = url
        yield app


@pytest.fixture
def url(hybrid):
    """Each test starts with no copies and no opened remote files."""
    ctx = hybrid.tree._ctx
    for path, _, _ in ctx.cache._scan()[0]:
        ctx.cache._evict(path)
    ctx.remote._adapters.clear()
    remote_hdf5._files.clear()
    fake_crucible.CALLS.clear()
    fake_crucible.BLOB_CALLS.clear()
    fake_crucible.IGNORE_RANGE = False
    return hybrid.url


def links():
    return [user for path, user in fake_crucible.CALLS if path.endswith("/download_link")]


EXPECTED = numpy.arange(600 * 400, dtype="float32").reshape(600, 400)


def test_patches_apply_to_the_pinned_tiled():
    assert remote_hdf5.available(), remote_hdf5.unavailable_reason()


def test_large_hdf5_is_read_in_ranges_without_a_copy(hybrid, url):
    data = from_uri(url, api_key="alice-key")["datasets/ds-a/scan.h5/measurement/data"]
    numpy.testing.assert_array_equal(data[10:20, 300:350], EXPECTED[10:20, 300:350])
    assert hybrid.tree._ctx.cache.usage() == 0  # nothing copied
    blob_calls = [rng for mfid, rng in fake_crucible.BLOB_CALLS if mfid == "file-scan"]
    assert blob_calls and all(rng is not None for rng in blob_calls)  # only ranged GETs, never HEAD or the whole file


def test_tiled_is_given_the_signed_url_and_probes_it_once(hybrid, url):
    scan = from_uri(url, api_key="alice-key")["datasets/ds-a/scan.h5"]
    scan["measurement/data"][0:2, 0:2]
    scan["measurement/wavelengths"].read()
    probes = [rng for mfid, rng in fake_crucible.BLOB_CALLS if mfid == "file-scan" and rng == "bytes=0-0"]
    assert len(probes) == 1  # Tiled reopens the URI for each array; the open file is reused
    assert any(uri.startswith("http") for uri in remote_hdf5._files)


def _range_bytes(mfid):
    total = 0
    for file_mfid, rng in fake_crucible.BLOB_CALLS:
        if file_mfid == mfid and rng:
            start, end = rng.removeprefix("bytes=").split("-")
            total += int(end) - int(start) + 1
    return total


def test_slice_of_a_contiguous_dataset_reads_only_its_bytes(url):
    frames = from_uri(url, api_key="alice-key")["datasets/ds-a/scan.h5/raw/frames"]
    assert frames.structure().chunks == tuple((n,) for n in fake_crucible.FRAMES.shape)  # one chunk: unchunked
    plane = fake_crucible.FRAMES[2, 3].nbytes  # 128 KiB of the 2.6 MB dataset
    fake_crucible.BLOB_CALLS.clear()
    numpy.testing.assert_array_equal(frames[2, 3, :, :], fake_crucible.FRAMES[2, 3])
    assert _range_bytes("file-scan") <= 2 * remote_hdf5.settings.block_size  # Tiled alone would read all 2.6 MB
    numpy.testing.assert_array_equal(frames[1, :, 5, 10:20], fake_crucible.FRAMES[1, :, 5, 10:20])
    numpy.testing.assert_array_equal(frames[..., ::7], fake_crucible.FRAMES[..., ::7])
    assert plane < remote_hdf5.settings.block_size


def test_selections_h5py_cannot_take_still_work(url):
    frames = from_uri(url, api_key="alice-key")["datasets/ds-a/scan.h5/raw/frames"]
    numpy.testing.assert_array_equal(frames[0, 0, ::-1, -3:], fake_crucible.FRAMES[0, 0, ::-1, -3:])
    numpy.testing.assert_array_equal(frames[-1, -2], fake_crucible.FRAMES[-1, -2])
    numpy.testing.assert_array_equal(frames.read(), fake_crucible.FRAMES)


def test_chunked_dataset_reads_directly_too(url):
    data = from_uri(url, api_key="alice-key")["datasets/ds-a/scan.h5/measurement/data"]
    numpy.testing.assert_array_equal(data[5, 7:9], EXPECTED[5, 7:9])
    numpy.testing.assert_array_equal(data[::3, 399], EXPECTED[::3, 399])


def test_metadata_and_structure_match_the_copy(url):
    scan = from_uri(url, api_key="alice-key")["datasets/ds-a/scan.h5"]
    assert scan.metadata["instrument"] == "hyperspec"
    assert scan["measurement"].metadata["exposure_s"] == 0.25
    assert sorted(scan["measurement"]) == ["data", "wavelengths"]
    numpy.testing.assert_array_equal(scan["measurement/data"].read(), EXPECTED)


def test_other_formats_are_still_copied(hybrid, url):
    ds = from_uri(url, api_key="alice-key")["datasets/ds-a"]
    assert ds["table.csv"].read()["y"].tolist() == [2, 4, 6]
    assert ds["image.tif"].read().shape == (64, 48)
    assert hybrid.tree._ctx.cache.usage() > 0


def test_opened_file_is_reused_by_the_same_caller(hybrid, url):
    alice = from_uri(url, api_key="alice-key")
    for _ in range(3):
        alice["datasets/ds-a/scan.h5/measurement/data"][0:2, 0:2]
    assert links() == ["alice"]
    assert hybrid.tree._ctx.remote.hits > 0


def test_opened_file_is_not_shared_between_callers(url):
    from_uri(url, api_key="alice-key")["datasets/ds-b/b.h5/image"].read()
    from_uri(url, api_key="bob-key")["datasets/ds-b/b.h5/image"].read()
    assert sorted(links()) == ["alice", "bob"]


def test_permissions_still_come_from_crucible(url):
    path = f"{url}/api/v1/array/full/datasets/ds-a/scan.h5/measurement/data"
    assert httpx.get(path, headers={"Authorization": "Bearer bob-key"}).status_code == 404
    assert httpx.get(path, headers={"Authorization": "Bearer alice-key"}).status_code == 200  # now opened and kept
    readers = fake_crucible.DATASETS["ds-a"]["readers"]
    readers.discard("alice")
    try:
        assert httpx.get(path, headers={"Authorization": "Bearer alice-key"}).status_code == 404
    finally:
        readers.add("alice")


def test_storage_without_range_support_falls_back_to_copy(hybrid, url):
    fake_crucible.IGNORE_RANGE = True
    data = from_uri(url, api_key="alice-key")["datasets/ds-a/scan.h5/measurement/data"]
    numpy.testing.assert_array_equal(data[0:3, 0:3], EXPECTED[0:3, 0:3])
    assert hybrid.tree._ctx.cache.usage() > 0  # copied instead


def test_external_link_to_a_local_file_is_never_followed(url):
    # Range mode: HDF5 cannot follow a link out of a file-object file, and Tiled's guard is
    # strict (readable_directories=[]) as a second line.
    linked = from_uri(url, api_key="alice-key")["datasets/ds-c/linked.h5"]
    assert linked["ok"].read().tolist() == [0, 1, 2, 3, 4]
    response = httpx.get(f"{url}/api/v1/array/full/datasets/ds-c/linked.h5/leak", headers={"Authorization": "Bearer alice-key"})
    assert response.status_code in (404, 410)
    assert "1234567" not in response.text


def test_external_link_is_not_followed_from_a_copy_either(crucible_url, tmp_path_factory):
    # Copy mode: the copy is a real file, so HDF5 could follow the link; Tiled's guard,
    # limited to the dataset's own directory, is what refuses it (without it: 200 and the secret).
    app = _app(crucible_url, tmp_path_factory)  # default copy_max: linked.h5 is copied
    with _serve(app) as url:
        response = httpx.get(f"{url}/api/v1/array/full/datasets/ds-c/linked.h5/leak", headers={"Authorization": "Bearer alice-key"})
        assert response.status_code in (404, 410)
        assert app.tree._ctx.cache.usage() > 0


def test_range_reads_off_copies_everything(crucible_url, tmp_path_factory):
    app = _app(crucible_url, tmp_path_factory, copy_max=1, range_reads="off")
    with _serve(app) as url:
        numpy.testing.assert_array_equal(
            from_uri(url, api_key="alice-key")["datasets/ds-a/scan.h5/measurement/data"][0:2, 0:2], EXPECTED[0:2, 0:2])
        assert app.tree._ctx.cache.usage() > 0
        assert app.tree._ctx.remote.opens == 0


def test_untested_tiled_version_copies_instead(crucible_url, tmp_path_factory, monkeypatch):
    monkeypatch.setattr(remote_hdf5, "available", lambda: False)
    app = _app(crucible_url, tmp_path_factory, copy_max=1)
    with _serve(app) as url:
        from_uri(url, api_key="alice-key")["datasets/ds-b/b.h5/image"].read()
        assert app.tree._ctx.remote.opens == 0
        assert app.tree._ctx.cache.usage() > 0


def test_background_copy_takes_over(crucible_url, tmp_path_factory):
    app = _app(crucible_url, tmp_path_factory, copy_max=1, background_copy=True)
    with _serve(app) as url:
        alice = from_uri(url, api_key="alice-key")
        alice["datasets/ds-b/b.h5/image"].read()  # range read, starts the copy
        assert app.tree._ctx.remote.opens == 1
        for _ in range(50):
            if app.tree._ctx.cache.usage() > 0 and not app.tree._ctx.background:
                break
            time.sleep(0.05)
        assert app.tree._ctx.cache.usage() > 0
        app.tree._ctx.remote._adapters.clear()  # forget the remote file: the local copy must serve
        alice["datasets/ds-b/b.h5/image"].read()
        assert app.tree._ctx.remote.opens == 1

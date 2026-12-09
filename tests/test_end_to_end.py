"""End to end: Tiled Python client -> crucible-tiled (uvicorn) -> fake Crucible (uvicorn)."""

from __future__ import annotations

import httpx
import numpy
import pytest
import uvicorn

from tiled.client import from_uri
from tiled.queries import Eq, FullText
from tiled.server.simple import ThreadedServer

from crucible_tiled.app import create_app

from . import fake_crucible


def _serve(app):
    return ThreadedServer(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning")).run_in_thread()


@pytest.fixture(scope="module")
def crucible_url():
    with _serve(fake_crucible.app) as url:
        yield url


@pytest.fixture(scope="module")
def tiled_app(crucible_url, tmp_path_factory):
    app = create_app(crucible_url, cache_dir=str(tmp_path_factory.mktemp("cache")), min_free_bytes=0)
    with _serve(app) as url:
        app.url = url
        yield app


@pytest.fixture
def tiled_url(tiled_app):
    """Each test starts with an empty cache."""
    cache = tiled_app.tree._ctx.cache
    for path, _, _ in cache._scan()[0]:
        cache._evict(path)
    return tiled_app.url


def download_link_calls():
    return [c for c in fake_crucible.CALLS if c[0].endswith("/download_link")]


def client(tiled_url, key):
    return from_uri(tiled_url, api_key=key)


def test_each_user_sees_only_what_crucible_allows(tiled_url):
    assert sorted(client(tiled_url, "alice-key")["datasets"]) == ["ds-a", "ds-b", "ds-c"]
    bob = client(tiled_url, "bob-key")
    assert list(bob["datasets"]) == ["ds-b"]
    with pytest.raises(KeyError):
        bob["datasets"]["ds-a"]
    # Direct URL access to the forbidden dataset's data is refused too.
    response = httpx.get(f"{tiled_url}/api/v1/array/full/datasets/ds-a/scan.h5/measurement/data",
                         headers={"Authorization": "Bearer bob-key"})
    assert response.status_code == 404


def test_metadata_and_structure(tiled_url):
    ds = client(tiled_url, "alice-key")["datasets"]["ds-a"]
    assert ds.metadata["crucible"]["dataset_name"] == "Hyperspectral scan"
    assert ds.metadata["scientific_metadata"] == {"temperature_K": 295, "sample": {"name": "graphene flake"}}
    # Files Tiled has an adapter for become nodes; every file is listed in the metadata.
    assert sorted(ds) == ["image.tif", "scan.h5", "sub", "table.csv"]
    assert {f["filename"]: f["served"] for f in ds.metadata["files"]} == {
        "scan.h5": True, "notes.txt": False, "sub/second.h5": True, "image.tif": True, "table.csv": True,
        "../ds-b/b.h5": False,  # a filename that would leave the dataset's directory is never served
    }
    assert ds["sub"]["second.h5"]["image"].shape == (32, 32)
    scan = ds["scan.h5"]
    assert scan.metadata["instrument"] == "hyperspec"
    assert scan["measurement"].metadata["exposure_s"] == 0.25


def test_array_slicing(tiled_url):
    data = client(tiled_url, "alice-key")["datasets/ds-a/scan.h5/measurement/data"]
    expected = numpy.arange(600 * 400, dtype="float32").reshape(600, 400)
    assert data.shape == (600, 400)
    assert data.dtype == numpy.float32
    numpy.testing.assert_array_equal(data[10:20, 300:350], expected[10:20, 300:350])
    numpy.testing.assert_array_equal(data.read(), expected)


def test_search(tiled_url):
    datasets = client(tiled_url, "alice-key")["datasets"]
    assert list(datasets.search(Eq("crucible.data_format", "ScopeFoundryH5"))) == ["ds-a"]
    assert list(datasets.search(FullText("second"))) == ["ds-b"]  # name and metadata both match: listed once
    # A dataset outside the search results cannot be reached through it.
    with pytest.raises(KeyError):
        datasets.search(Eq("data_format", "Other"))["ds-a"]


def test_full_text_searches_scientific_metadata(tiled_url):
    alice = client(tiled_url, "alice-key")["datasets"]
    assert list(alice.search(FullText("graphene"))) == ["ds-a"]  # nested metadata; the sample resource is left out
    assert list(alice.search(FullText("graphene flake"))) == ["ds-a"]
    assert list(alice.search(FullText("hyperspectral"))) == ["ds-a", "ds-c"]  # name match first, then metadata match
    assert alice.search(FullText("graphene"))["ds-a"].metadata["scientific_metadata"]["sample"]["name"] == "graphene flake"
    bob = client(tiled_url, "bob-key")["datasets"]
    assert list(bob.search(FullText("graphene"))) == []  # ds-a's metadata matches, but bob cannot read ds-a
    with pytest.raises(KeyError):
        bob.search(FullText("graphene"))["ds-a"]


def test_too_short_search_text_is_a_client_error(tiled_url):
    response = httpx.get(f"{tiled_url}/api/v1/search/datasets", params={"filter[fulltext][condition][text]": "ab"},
                         headers={"Authorization": "Bearer alice-key"})
    assert response.status_code == 400, response.text
    assert "at least 3 characters" in response.text


def test_unsupported_query_is_rejected(tiled_url):
    datasets = client(tiled_url, "alice-key")["datasets"]
    with pytest.raises(Exception, match="Cannot filter datasets"):
        list(datasets.search(Eq("scientific_metadata.temperature_K", 295)))


def test_credentials_never_reach_tiled_and_responses_are_private(tiled_url):
    response = httpx.get(f"{tiled_url}/api/v1/search/datasets", params={"api_key": "bob-key"})
    assert response.status_code == 200
    assert [d["id"] for d in response.json()["data"]] == ["ds-b"]
    assert response.headers["cache-control"] == "private, no-store"
    assert "bob-key" not in response.text  # pagination links must not echo the credential


def test_bad_credential_is_401(tiled_url):
    response = httpx.get(f"{tiled_url}/api/v1/search/datasets", headers={"Authorization": "Bearer nope"})
    assert response.status_code == 401


def test_other_formats_use_tiled_adapters(tiled_url):
    ds = client(tiled_url, "alice-key")["datasets/ds-a"]
    numpy.testing.assert_array_equal(ds["image.tif"].read(), numpy.arange(64 * 48, dtype="uint16").reshape(64, 48))
    assert ds["table.csv"].read()["y"].tolist() == [2, 4, 6]


def test_copy_is_downloaded_once_and_reused(tiled_app, tiled_url):
    alice = client(tiled_url, "alice-key")
    fake_crucible.CALLS.clear()
    downloads_before = tiled_app.tree._ctx.cache.stats.downloads
    measurement = alice["datasets/ds-a/scan.h5/measurement"]
    for key in measurement:
        measurement[key].shape
    alice["datasets/ds-a/scan.h5/measurement/data"][0:5, 0:5]
    assert len(download_link_calls()) == 1
    assert tiled_app.tree._ctx.cache.stats.downloads - downloads_before == 1
    # The dataset is still checked with Crucible on every request.
    assert sum(1 for path, _ in fake_crucible.CALLS if path == "/datasets/ds-a") > 3


def test_copy_serves_every_caller_crucible_allows(tiled_url):
    client(tiled_url, "alice-key")["datasets/ds-b/b.h5/image"].read()
    fake_crucible.CALLS.clear()
    client(tiled_url, "bob-key")["datasets/ds-b/b.h5/image"].read()
    # Bob's access is checked with his own credential; the bytes come from the copy.
    assert ("/datasets/ds-b", "bob") in fake_crucible.CALLS
    assert download_link_calls() == []


def test_lost_access_applies_at_once_despite_local_copy(tiled_url):
    alice = client(tiled_url, "alice-key")
    alice["datasets/ds-a/scan.h5/measurement/data"][0:5, 0:5]  # downloads the copy
    readers = fake_crucible.DATASETS["ds-a"]["readers"]
    readers.discard("alice")
    try:
        response = httpx.get(f"{tiled_url}/api/v1/array/full/datasets/ds-a/scan.h5/measurement/data",
                             headers={"Authorization": "Bearer alice-key"})
        assert response.status_code == 404
    finally:
        readers.add("alice")


def test_evicted_copy_is_downloaded_again(tiled_app, tiled_url):
    alice = client(tiled_url, "alice-key")
    alice["datasets/ds-b/b.h5/image"].read()
    cache = tiled_app.tree._ctx.cache
    for path, _, _ in cache._scan()[0]:
        cache._evict(path)
    fake_crucible.CALLS.clear()
    assert alice["datasets/ds-b/b.h5/image"].read().shape == (32, 32)
    assert len(download_link_calls()) == 1


def test_metrics_endpoint(tiled_url):
    client(tiled_url, "alice-key")["datasets/ds-b/b.h5/image"].read()
    response = httpx.get(f"{tiled_url}/metrics")
    assert response.status_code == 200
    assert "crucible_tiled_cache_hits" in response.text or "crucible_tiled_cache_misses" in response.text


def test_copy_of_a_contiguous_dataset_is_sliced_by_h5py(tiled_app, tiled_url, monkeypatch):
    from crucible_tiled import remote_hdf5

    selections = []
    direct_read = remote_hdf5._direct_read
    monkeypatch.setattr(remote_hdf5, "_direct_read", lambda th, d, sel: selections.append(sel) or direct_read(th, d, sel))
    frames = client(tiled_url, "alice-key")["datasets/ds-a/scan.h5/raw/frames"]
    numpy.testing.assert_array_equal(frames[2, 3, 10:20], fake_crucible.FRAMES[2, 3, 10:20])
    assert selections == [(2, 3, slice(10, 20, 1), slice(0, 256, 1))]  # the requested slice, not the whole dataset

"""Live tests against a real Crucible deployment (e.g. crucible-selfhost's compose bundle).

Skipped unless CRUCIBLE_SELFHOST_CONFIG names the JSON written by scripts/seed_selfhost.py:

    CRUCIBLE_SELFHOST_CONFIG=/path/selfhost.json uv run pytest tests/test_selfhost.py -v

By default the tests start crucible-tiled in this process. With CRUCIBLE_TILED_URL they test a
running service instead, e.g. the container from deploy/compose.tiled.yaml:

    CRUCIBLE_TILED_URL=http://localhost:8080/tiled CRUCIBLE_SELFHOST_CONFIG=... uv run pytest tests/test_selfhost.py

Uses real Crucible API keys (crucible_…), real OAuth access tokens from the
nano-crucible sign-in flow, real permission grants, and real signed URLs to the
deployment's object store.
"""

from __future__ import annotations

import io
import json
import os
import sys
from pathlib import Path

import h5py
import httpx
import numpy
import pytest
import uvicorn

from tiled.client import from_uri
from tiled.queries import Eq, FullText
from tiled.server.simple import ThreadedServer

from crucible_tiled.app import create_app

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import seed_selfhost  # noqa: E402

SEEDED = seed_selfhost.SCIENTIFIC_METADATA  # seeded datasets older than this: run the seed with --update-metadata
CONFIG = os.environ.get("CRUCIBLE_SELFHOST_CONFIG")
EXTERNAL_URL = os.environ.get("CRUCIBLE_TILED_URL")
pytestmark = pytest.mark.skipif(not CONFIG, reason="set CRUCIBLE_SELFHOST_CONFIG to run against a live Crucible")


@pytest.fixture(scope="module")
def cfg():
    return json.loads(Path(CONFIG).read_text())


@pytest.fixture(scope="module")
def tiled_app(cfg, tmp_path_factory):
    if EXTERNAL_URL:
        yield None
        return
    app = create_app(cfg["api_url"], cache_dir=str(tmp_path_factory.mktemp("cache")), min_free_bytes=0)
    with ThreadedServer(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning")).run_in_thread() as url:
        app.url = url
        yield app


@pytest.fixture(scope="module")
def url(tiled_app):
    return EXTERNAL_URL.rstrip("/") if EXTERNAL_URL else tiled_app.url


@pytest.fixture
def in_process(tiled_app):
    if tiled_app is None:
        pytest.skip("inspects the cache of an in-process server")
    return tiled_app


@pytest.fixture(scope="module")
def admin(cfg):
    return seed_selfhost.Crucible(cfg["api_url"], cfg["admin_key"])


def api_get(url, path, credential):
    return httpx.get(f"{url}/api/v1/{path}", headers={"Authorization": f"Bearer {credential}"}, timeout=60)


# --- credentials ----------------------------------------------------------------------

def test_api_key_works_with_the_tiled_client(url, cfg):
    c = from_uri(url, api_key=cfg["admin_key"])
    assert {cfg["dataset_a"], cfg["dataset_b"]} <= set(c["datasets"])


@pytest.mark.parametrize("how", ["bearer", "apikey", "query"])
def test_every_credential_form_works(url, cfg, how):
    key = cfg["reader_key"]
    kwargs = {
        "bearer": {"headers": {"Authorization": f"Bearer {key}"}},
        "apikey": {"headers": {"Authorization": f"Apikey {key}"}},
        "query": {"params": {"api_key": key}},
    }[how]
    response = httpx.get(f"{url}/api/v1/search/datasets", timeout=60, **kwargs)
    assert response.status_code == 200
    assert [d["id"] for d in response.json()["data"]] == [cfg["dataset_b"]]
    assert key not in response.text


def test_nano_crucible_sign_in_token_works(url, cfg):
    if not cfg.get("admin_password"):
        pytest.skip("seed was run without the password link")
    tokens = seed_selfhost.sign_in(cfg["api_url"], cfg["admin_username"], cfg["admin_password"])
    c = from_uri(url, api_key=tokens["access_token"])
    assert cfg["dataset_a"] in set(c["datasets"])
    assert tokens["expires_in"] <= 900  # why API keys suit long Tiled sessions better


def test_missing_or_bad_credential_is_401(url):
    assert httpx.get(f"{url}/api/v1/search/datasets", timeout=60).status_code == 401
    assert httpx.get(f"{url}/api/v1/search/datasets", headers={"Authorization": "Bearer crucible_not-a-key"}, timeout=60).status_code == 401


# --- permissions ----------------------------------------------------------------------

def test_reader_sees_only_what_is_shared(url, cfg):
    reader = from_uri(url, api_key=cfg["reader_key"])
    assert list(reader["datasets"]) == [cfg["dataset_b"]]
    with pytest.raises(KeyError):
        reader["datasets"][cfg["dataset_a"]]
    for path in (f"metadata/datasets/{cfg['dataset_a']}",
                 f"array/full/datasets/{cfg['dataset_a']}/scan.h5/measurement/hyperspec_map/spec_map"):
        assert api_get(url, path, cfg["reader_key"]).status_code == 404


def test_revoked_access_applies_at_once_despite_local_copy(url, cfg, admin):
    path = f"array/full/datasets/{cfg['dataset_b']}/b.h5/image"
    assert api_get(url, path, cfg["reader_key"]).status_code == 200  # now cached on disk
    admin.call("DELETE", f"/resources/{cfg['dataset_b']}/access/users/{cfg['reader_name']}")
    try:
        assert api_get(url, path, cfg["reader_key"]).status_code == 404
    finally:
        admin.call("PUT", f"/resources/{cfg['dataset_b']}/access/users/{cfg['reader_name']}", {"permission": "viewer"})
    assert api_get(url, path, cfg["reader_key"]).status_code == 200


# --- data -----------------------------------------------------------------------------

def test_metadata(url, cfg):
    a = from_uri(url, api_key=cfg["admin_key"])["datasets"][cfg["dataset_a"]]
    assert a.metadata["crucible"]["data_format"] == "ScopeFoundryH5"
    assert a.metadata["scientific_metadata"] == SEEDED["dataset_a"]
    assert {f["filename"]: f["served"] for f in a.metadata["files"]} == {
        "scan.h5": True, "images/frame.tif": True, "table.csv": True, "notes.txt": False}
    assert sorted(a) == ["images", "scan.h5", "table.csv"]
    scan = a["scan.h5"]
    assert scan.metadata["ScopeFoundry_type"] == "Measurement"
    assert scan["measurement/hyperspec_map"].metadata["exposure_s"] == 0.25
    assert sorted(scan["hardware"]) == [f"device{i}" for i in range(5)]


def test_scientific_metadata_keeps_its_structure_and_types(url, cfg):
    sm = from_uri(url, api_key=cfg["admin_key"])["datasets"][cfg["dataset_a"]].metadata["scientific_metadata"]
    assert sm["sample"]["name"] == "MoS₂ monolayer flake"  # non-ASCII text
    assert sm["sample"]["tags"] == ["2D", "TMD", "exfoliated"]  # lists
    assert sm["hardware"]["laser"]["wavelength_nm"] == 532.0 and isinstance(sm["hardware"]["laser"]["wavelength_nm"], float)
    assert sm["hardware"]["spectrometer"]["grating_lines_per_mm"] == 600 and isinstance(sm["hardware"]["spectrometer"]["grating_lines_per_mm"], int)
    assert sm["hardware"]["laser"]["connected"] is True and sm["scan"]["snake"] is False
    assert sm["hardware"]["camera"]["gain"] is None and "gain" in sm["hardware"]["camera"]  # null is kept, not dropped
    assert sm["scan"]["origin_um"] == {"x": -3.0, "y": -2.0}
    # The same JSON over plain HTTP, for clients other than Tiled's.
    raw = api_get(url, f"metadata/datasets/{cfg['dataset_a']}", cfg["admin_key"]).json()
    assert raw["data"]["attributes"]["metadata"]["scientific_metadata"] == SEEDED["dataset_a"]


def test_shared_dataset_metadata_is_visible_to_its_reader(url, cfg):
    b = from_uri(url, api_key=cfg["reader_key"])["datasets"][cfg["dataset_b"]]
    assert b.metadata["scientific_metadata"] == SEEDED["dataset_b"]
    assert b.metadata["scientific_metadata"]["illumination"]["led_nm"] == [470, 530, 625]


def test_metadata_edit_is_seen_at_once(url, cfg, admin):
    datasets = from_uri(url, api_key=cfg["admin_key"])["datasets"]
    admin.call("PATCH", f"/resources/{cfg['dataset_a']}/metadata", {"hardware": {"laser": {"power_mW": 3.0}}, "reviewed": True})
    try:
        sm = datasets[cfg["dataset_a"]].metadata["scientific_metadata"]
        assert sm["hardware"]["laser"] == {**SEEDED["dataset_a"]["hardware"]["laser"], "power_mW": 3.0}  # merged, not replaced
        assert sm["reviewed"] is True
    finally:
        admin.call("POST", f"/resources/{cfg['dataset_a']}/metadata?overwrite=true", SEEDED["dataset_a"])
    assert datasets[cfg["dataset_a"]].metadata["scientific_metadata"] == SEEDED["dataset_a"]


def test_hdf5_slicing(url, cfg):
    arr = from_uri(url, api_key=cfg["admin_key"])[f"datasets/{cfg['dataset_a']}/scan.h5/measurement/hyperspec_map/spec_map"]
    expected = numpy.arange(20 * 30 * 64, dtype="float32").reshape(20, 30, 64)
    assert arr.shape == (20, 30, 64) and arr.dtype == numpy.float32
    numpy.testing.assert_array_equal(arr[2, 3, :], expected[2, 3, :])
    numpy.testing.assert_array_equal(arr[:, :, 10], expected[:, :, 10])
    numpy.testing.assert_array_equal(arr.read(), expected)


def test_tiff_and_csv(url, cfg):
    a = from_uri(url, api_key=cfg["admin_key"])["datasets"][cfg["dataset_a"]]
    numpy.testing.assert_array_equal(a["images"]["frame.tif"].read(), numpy.arange(64 * 48, dtype="uint16").reshape(64, 48))
    assert a["table.csv"].read().to_dict("list") == {"x": [1, 3, 5], "y": [2, 4, 6]}


def test_search(url, cfg):
    datasets = from_uri(url, api_key=cfg["admin_key"])["datasets"]
    assert cfg["dataset_a"] in set(datasets.search(Eq("crucible.data_format", "ScopeFoundryH5")))
    assert cfg["dataset_b"] not in set(datasets.search(Eq("crucible.data_format", "ScopeFoundryH5")))
    assert cfg["dataset_b"] in set(datasets.search(FullText("Shared image")))
    reader = from_uri(url, api_key=cfg["reader_key"])["datasets"]
    assert cfg["dataset_a"] not in set(reader.search(FullText("Hyperspectral")))


def test_full_text_searches_scientific_metadata(url, cfg):
    datasets = from_uri(url, api_key=cfg["admin_key"])["datasets"]
    # Words from nested values, written as stored: subscripts, slashes, hyphens.
    for text in ("monolayer", "exfoliated flake", "MoS₂", "SiO₂/Si", "Room-temperature"):
        assert cfg["dataset_a"] in set(datasets.search(FullText(text))), text
    assert cfg["dataset_b"] in set(datasets.search(FullText("brightfield")))
    assert cfg["dataset_a"] not in set(datasets.search(FullText("brightfield")))
    # Metadata matches respect permissions: dataset A's words find nothing for the reader.
    reader = from_uri(url, api_key=cfg["reader_key"])["datasets"]
    assert cfg["dataset_a"] not in set(reader.search(FullText("monolayer")))
    assert list(reader.search(FullText("brightfield"))) == [cfg["dataset_b"]]
    # Crucible's 422 for a search text under 3 characters reaches the caller as 400.
    response = httpx.get(f"{url}/api/v1/search/datasets", params={"filter[fulltext][condition][text]": "ab"},
                         headers={"Authorization": f"Bearer {cfg['admin_key']}"}, timeout=60)
    assert response.status_code == 400, response.text


# --- the local cache ------------------------------------------------------------------

def test_file_is_copied_once_and_shared_by_permitted_callers(in_process, url, cfg):
    tiled_app = in_process
    stats = tiled_app.tree._ctx.cache.stats
    path = f"array/full/datasets/{cfg['dataset_b']}/b.h5/image"
    cache = tiled_app.tree._ctx.cache
    for p, _, _ in cache._scan()[0]:
        cache._evict(p)
    before = stats.downloads
    assert api_get(url, path, cfg["admin_key"]).status_code == 200
    assert api_get(url, path, cfg["reader_key"]).status_code == 200
    assert api_get(url, path, cfg["admin_key"]).status_code == 200
    assert stats.downloads - before == 1


def test_replaced_file_is_served_fresh(url, cfg, admin):
    c = from_uri(url, api_key=cfg["admin_key"])
    numpy.testing.assert_array_equal(c[f"datasets/{cfg['dataset_b']}/b.h5/image"].read(), numpy.ones((32, 32), dtype="uint16"))
    buffer = io.BytesIO()
    with h5py.File(buffer, "w") as f:
        f.create_dataset("image", data=numpy.full((32, 32), 7, dtype="uint16"))
    admin.upload(cfg["dataset_b"], "b.h5", buffer.getvalue(), replace_file_mfid=cfg["files_b"]["b.h5"])
    try:
        numpy.testing.assert_array_equal(c[f"datasets/{cfg['dataset_b']}/b.h5/image"].read(), numpy.full((32, 32), 7, dtype="uint16"))
    finally:
        admin.upload(cfg["dataset_b"], "b.h5", seed_selfhost.small_h5(), replace_file_mfid=cfg["files_b"]["b.h5"])


# --- the hybrid: large HDF5 files read in byte ranges through real signed URLs ------------

@pytest.fixture(scope="module")
def range_app(cfg, tmp_path_factory):
    if EXTERNAL_URL:
        pytest.skip("starts its own in-process server in range mode")
    app = create_app(cfg["api_url"], cache_dir=str(tmp_path_factory.mktemp("range-cache")), min_free_bytes=0, copy_max=1)
    with ThreadedServer(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning")).run_in_thread() as u:
        app.url = u
        yield app


def test_range_reads_through_real_signed_urls(range_app, cfg):
    arr = from_uri(range_app.url, api_key=cfg["admin_key"])[f"datasets/{cfg['dataset_a']}/scan.h5/measurement/hyperspec_map/spec_map"]
    expected = numpy.arange(20 * 30 * 64, dtype="float32").reshape(20, 30, 64)
    numpy.testing.assert_array_equal(arr[2, 3, :], expected[2, 3, :])
    numpy.testing.assert_array_equal(arr.read(), expected)
    assert range_app.tree._ctx.remote.opens >= 1
    assert range_app.tree._ctx.cache.usage() == 0  # read by range, never copied


def test_range_reads_respect_revoked_access(range_app, cfg, admin):
    path = f"array/full/datasets/{cfg['dataset_b']}/b.h5/image"
    assert api_get(range_app.url, path, cfg["reader_key"]).status_code == 200
    admin.call("DELETE", f"/resources/{cfg['dataset_b']}/access/users/{cfg['reader_name']}")
    try:
        assert api_get(range_app.url, path, cfg["reader_key"]).status_code == 404
    finally:
        admin.call("PUT", f"/resources/{cfg['dataset_b']}/access/users/{cfg['reader_name']}", {"permission": "viewer"})


def test_range_reads_see_a_replaced_file(range_app, cfg, admin):
    c = from_uri(range_app.url, api_key=cfg["admin_key"])
    numpy.testing.assert_array_equal(c[f"datasets/{cfg['dataset_b']}/b.h5/image"].read(), numpy.ones((32, 32), dtype="uint16"))
    buffer = io.BytesIO()
    with h5py.File(buffer, "w") as f:
        f.create_dataset("image", data=numpy.full((32, 32), 9, dtype="uint16"))
    admin.upload(cfg["dataset_b"], "b.h5", buffer.getvalue(), replace_file_mfid=cfg["files_b"]["b.h5"])
    try:
        numpy.testing.assert_array_equal(c[f"datasets/{cfg['dataset_b']}/b.h5/image"].read(), numpy.full((32, 32), 9, dtype="uint16"))
    finally:
        admin.upload(cfg["dataset_b"], "b.h5", seed_selfhost.small_h5(), replace_file_mfid=cfg["files_b"]["b.h5"])


# --- samples --------------------------------------------------------------------------

SAMPLES = seed_selfhost.SAMPLES


@pytest.fixture(scope="module")
def samples(cfg):
    if not all(key in cfg for key in SAMPLES):
        pytest.skip("seed has no samples: run the seed with --add-samples")
    return {key: cfg[key] for key in SAMPLES}


def test_dataset_metadata_lists_its_samples(url, cfg, samples):
    c = from_uri(url, api_key=cfg["admin_key"])
    listed = c["datasets"][cfg["dataset_a"]].metadata["samples"]
    assert [s["unique_id"] for s in listed] == [samples["sample_film"]]
    name, sample_type, description, metadata = SAMPLES["sample_film"]
    assert (listed[0]["sample_name"], listed[0]["sample_type"], listed[0]["description"]) == (name, sample_type, description)
    assert listed[0]["scientific_metadata"] == metadata
    assert listed[0]["project"]["unique_id"] == cfg["project_mfid"]
    on_b = c["datasets"][cfg["dataset_b"]].metadata["samples"]
    assert sorted(s["unique_id"] for s in on_b) == sorted([samples["sample_film"], samples["sample_control"]])


def test_reader_sees_only_the_samples_shared_with_it(url, cfg, samples):
    reader = from_uri(url, api_key=cfg["reader_key"])
    assert [s["unique_id"] for s in reader["datasets"][cfg["dataset_b"]].metadata["samples"]] == [samples["sample_film"]]
    assert list(reader["samples"]) == [samples["sample_film"]]
    film = reader["samples"][samples["sample_film"]]
    assert film.metadata["parents"] == []  # the substrate is not shared with the reader
    assert list(film["datasets"]) == [cfg["dataset_b"]]  # dataset A is not shared either
    with pytest.raises(KeyError):
        reader["samples"][samples["sample_control"]]


def test_sample_node_has_parents_children_and_datasets(url, cfg, samples):
    c = from_uri(url, api_key=cfg["admin_key"])
    film = c["samples"][samples["sample_film"]]
    assert film.metadata["scientific_metadata"] == SAMPLES["sample_film"][3]
    assert [p["unique_id"] for p in film.metadata["parents"]] == [samples["sample_substrate"]]
    assert film.metadata["children"] == []
    assert sorted(film["datasets"]) == sorted([cfg["dataset_a"], cfg["dataset_b"]])
    substrate = c["samples"][samples["sample_substrate"]]
    assert sorted(ch["unique_id"] for ch in substrate.metadata["children"]) == sorted([samples["sample_film"], samples["sample_control"]])
    arr = c[f"samples/{samples['sample_film']}/datasets/{cfg['dataset_b']}/b.h5/image"]
    numpy.testing.assert_array_equal(arr.read(), numpy.ones((32, 32), dtype="uint16"))


def test_samples_can_be_filtered(url, cfg, samples):
    c = from_uri(url, api_key=cfg["admin_key"])
    flakes = c["samples"].search(Eq("sample_type", "flake")).search(Eq("project_mfid", cfg["project_mfid"]))
    assert list(flakes) == [samples["sample_film"]]
    assert list(c["samples"].search(Eq("dataset_mfid", cfg["dataset_a"]))) == [samples["sample_film"]]


def test_samples_full_text_matches_names_and_metadata(url, cfg, samples):
    c = from_uri(url, api_key=cfg["admin_key"])
    assert samples["sample_substrate"] in set(c["samples"].search(FullText("wafer")))  # name
    found = c["samples"].search(FullText("PDMS stamp"))  # a nested metadata value
    assert samples["sample_film"] in set(found)
    assert found[samples["sample_film"]].metadata["scientific_metadata"] == SAMPLES["sample_film"][3]
    reader = from_uri(url, api_key=cfg["reader_key"])
    assert samples["sample_substrate"] not in set(reader["samples"].search(FullText("wafer")))


def test_dataset_full_text_finds_datasets_through_their_samples(url, cfg, samples):
    admin = from_uri(url, api_key=cfg["admin_key"])["datasets"]
    assert {cfg["dataset_a"], cfg["dataset_b"]} <= set(admin.search(FullText("PDMS stamp")))  # the film's metadata
    assert cfg["dataset_b"] in set(admin.search(FullText("Bare oxide control")))  # the control's name
    reader = from_uri(url, api_key=cfg["reader_key"])["datasets"]
    assert list(reader.search(FullText("PDMS stamp"))) == [cfg["dataset_b"]]  # dataset A is not shared
    assert cfg["dataset_b"] not in set(reader.search(FullText("Bare oxide control")))  # the control is not shared


# --- projects -------------------------------------------------------------------------

@pytest.fixture(scope="module")
def project_id(url, cfg):
    """The seed's project's project_id, the key under projects/ (the seed records its mfid)."""
    projects = from_uri(url, api_key=cfg["admin_key"])["projects"]
    matches = [key for key, p in projects.items() if p.metadata["crucible"]["unique_id"] == cfg["project_mfid"]]
    assert len(matches) == 1
    return matches[0]


def test_project_lists_its_datasets_and_samples(url, cfg, samples, project_id):
    c = from_uri(url, api_key=cfg["admin_key"])
    project = c["projects"][project_id]
    crucible = project.metadata["crucible"]
    assert project_id.startswith("tiled-") and crucible["organization"] == "Tiled test"
    assert crucible["role"] == "owner" and crucible["owner"]["unique_id"]
    assert "email" not in str(project.metadata)
    assert {cfg["dataset_a"], cfg["dataset_b"]} <= set(project["datasets"])  # the seed's, and any a test added
    assert sorted(project["samples"]) == sorted(samples.values())
    assert c["projects"][project_id.upper()].metadata["crucible"]["unique_id"] == cfg["project_mfid"]  # any case
    arr = c[f"projects/{project_id}/datasets/{cfg['dataset_b']}/b.h5/image"]
    numpy.testing.assert_array_equal(arr.read(), numpy.ones((32, 32), dtype="uint16"))


def test_projects_can_be_searched_by_project_id(url, cfg, project_id):
    c = from_uri(url, api_key=cfg["admin_key"])
    assert list(c["projects"].search(Eq("project_id", project_id))) == [project_id]
    assert project_id in set(c["projects"].search(FullText(project_id)))


def test_non_member_sees_only_what_is_shared_in_a_project(url, cfg, samples, project_id):
    reader = from_uri(url, api_key=cfg["reader_key"])
    assert project_id not in set(reader["projects"])  # not a member
    project = reader["projects"][project_id]  # Crucible gives any signed-in caller the basics
    assert project.metadata["crucible"]["role"] is None
    assert project.metadata["scientific_metadata"] == {}
    assert list(project["datasets"]) == [cfg["dataset_b"]]
    assert list(project["samples"]) == [samples["sample_film"]]
    assert api_get(url, f"metadata/projects/{project_id}/datasets/{cfg['dataset_a']}", cfg["reader_key"]).status_code == 404

"""Samples: listed in each dataset's metadata, and browsable under /samples with their datasets."""

from __future__ import annotations

import httpx
import pytest
import uvicorn

from tiled.client import from_uri
from tiled.queries import Eq, FullText
from tiled.server.simple import ThreadedServer

from crucible_tiled import tree
from crucible_tiled.app import create_app

from . import fake_crucible


def _serve(app):
    return ThreadedServer(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning")).run_in_thread()


@pytest.fixture(scope="module")
def crucible_url():
    with _serve(fake_crucible.app) as url:
        yield url


@pytest.fixture(scope="module")
def url(crucible_url, tmp_path_factory):
    app = create_app(crucible_url, cache_dir=str(tmp_path_factory.mktemp("cache")), min_free_bytes=0)
    with _serve(app) as url:
        yield url


@pytest.fixture
def alice(url):
    fake_crucible.CALLS.clear()
    return from_uri(url, api_key="alice-key")


@pytest.fixture
def bob(url):
    return from_uri(url, api_key="bob-key")


def sample_calls():
    return [path for path, _ in fake_crucible.CALLS if path.startswith("/samples")]


def test_root_has_samples(alice):
    assert list(alice) == ["datasets", "samples", "projects"]


def test_dataset_metadata_lists_its_samples_with_their_metadata(alice):
    samples = alice["datasets"]["ds-a"].metadata["samples"]
    assert [s["unique_id"] for s in samples] == ["smp-film"]
    film = samples[0]
    assert film["sample_name"] == "TF004272" and film["sample_type"] == "thin film"
    assert film["scientific_metadata"] == {"composition": "MAPbI3", "anneal_C": 100}
    # Direct samples only: no parents or children on a dataset.
    assert "parents" not in film and "children" not in film
    assert "samples_truncated" not in alice["datasets"]["ds-a"].metadata


def test_dataset_samples_follow_each_callers_access(alice, bob):
    assert sorted(s["unique_id"] for s in alice["datasets"]["ds-b"].metadata["samples"]) == ["smp-film", "smp-private"]
    assert [s["unique_id"] for s in bob["datasets"]["ds-b"].metadata["samples"]] == ["smp-film"]


def test_dataset_without_samples_has_an_empty_list(alice):
    assert alice["datasets"]["ds-c"].metadata["samples"] == []


def test_listed_datasets_carry_their_samples_too(alice):
    listed = dict(alice["datasets"].items())
    assert [s["unique_id"] for s in listed["ds-a"].metadata["samples"]] == ["smp-film"]


def test_reading_a_file_does_not_ask_for_samples(url, alice):
    table = alice["datasets"]["ds-a"]["table.csv"]
    fake_crucible.CALLS.clear()
    table.read()
    assert sample_calls() == []


def test_samples_are_listed_per_caller(alice, bob):
    assert sorted(alice["samples"]) == ["smp-film", "smp-private", "smp-sub"]
    assert sorted(bob["samples"]) == ["smp-film", "smp-sub"]
    with pytest.raises(KeyError):
        bob["samples"]["smp-private"]


def test_sample_node_has_metadata_parents_and_children(alice):
    film = alice["samples"]["smp-film"]
    assert film.metadata["crucible"]["sample_name"] == "TF004272"
    assert film.metadata["scientific_metadata"]["composition"] == "MAPbI3"
    assert film.metadata["parents"] == [{"unique_id": "smp-sub", "sample_name": "Si wafer 7", "sample_type": "substrate"}]
    assert film.metadata["children"] == []
    substrate = alice["samples"]["smp-sub"]
    assert sorted(c["unique_id"] for c in substrate.metadata["children"]) == ["smp-film", "smp-private"]


def test_children_follow_each_callers_access(bob):
    assert [c["unique_id"] for c in bob["samples"]["smp-sub"].metadata["children"]] == ["smp-film"]


def test_sample_datasets_are_browsable_and_readable(alice, bob):
    assert sorted(alice["samples"]["smp-film"]["datasets"]) == ["ds-a", "ds-b"]
    assert list(bob["samples"]["smp-film"]["datasets"]) == ["ds-b"]  # bob may not read ds-a
    data = alice["samples"]["smp-film"]["datasets"]["ds-a"]["scan.h5"]["measurement"]["data"]
    assert data[0:2, 0:2].shape == (2, 2)
    with pytest.raises(KeyError):
        alice["samples"]["smp-sub"]["datasets"]["ds-a"]  # not linked to the substrate


def test_passing_through_a_sample_skips_its_parents_and_children(alice):
    alice["samples"]["smp-film"]  # the sample itself: parents and children asked for
    assert any(path.endswith("/parents") for path in sample_calls())
    fake_crucible.CALLS.clear()
    alice["samples/smp-film/datasets/ds-b"]  # one request, through the sample
    assert sample_calls() and not any(path.endswith(("/parents", "/children")) for path in sample_calls())


def test_samples_can_be_filtered(alice):
    assert sorted(alice["samples"].search(Eq("sample_type", "thin film"))) == ["smp-film", "smp-private"]
    assert list(alice["samples"].search(Eq("crucible.sample_type", "substrate"))) == ["smp-sub"]
    films = alice["samples"].search(Eq("sample_type", "thin film"))
    with pytest.raises(KeyError):
        films["smp-sub"]  # not in the search results


def test_unsupported_sample_filter_is_rejected(url):
    response = httpx.get(f"{url}/api/v1/search/samples", params={"filter[eq][condition][key]": "color", "filter[eq][condition][value]": '"red"'},
                         headers={"Authorization": "Bearer alice-key"})
    assert response.status_code == 400 and "Cannot filter samples" in response.text


def test_long_sample_lists_are_marked_truncated(alice, monkeypatch):
    monkeypatch.setattr(tree, "SAMPLE_LIST_LIMIT", 1)
    assert len(alice["datasets"]["ds-b"].metadata["samples"]) == 1
    assert alice["datasets"]["ds-b"].metadata["samples_truncated"] is True
    substrate = alice["samples"]["smp-sub"]
    assert len(substrate.metadata["children"]) == 1 and substrate.metadata["children_truncated"] is True


# --- full-text search -------------------------------------------------------------------

def test_samples_full_text_matches_names_and_metadata(alice, bob):
    assert list(alice["samples"].search(FullText("TF004272"))) == ["smp-film"]  # name
    assert list(alice["samples"].search(FullText("MAPbI3"))) == ["smp-film"]  # scientific metadata
    found = alice["samples"].search(FullText("wafer"))
    assert list(found) == ["smp-sub"]
    assert found["smp-sub"].metadata["scientific_metadata"]["orientation"] == "100"  # full records
    assert list(alice["samples"].search(FullText("control"))) == ["smp-private"]
    assert list(bob["samples"].search(FullText("control"))) == []  # not readable by bob
    with pytest.raises(KeyError):
        bob["samples"].search(FullText("control"))["smp-private"]
    with pytest.raises(KeyError):
        alice["samples"].search(FullText("wafer"))["smp-film"]  # not in the results


def test_dataset_full_text_finds_datasets_through_their_samples(alice, bob):
    # "TF004272" names the film; its datasets are ds-a and ds-b.
    assert sorted(alice["datasets"].search(FullText("TF004272"))) == ["ds-a", "ds-b"]
    assert list(bob["datasets"].search(FullText("TF004272"))) == ["ds-b"]  # bob cannot read ds-a
    # Sample metadata too: only the private control has "control": true.
    assert list(alice["datasets"].search(FullText("control"))) == ["ds-b"]
    assert list(bob["datasets"].search(FullText("control"))) == []


def test_dataset_matches_come_before_sample_matches(alice):
    # "Hyperspectral" names ds-a and is in ds-c's metadata; "anneal" only in the film's metadata.
    assert list(alice["datasets"].search(FullText("hyperspectral"))) == ["ds-a", "ds-c"]
    assert sorted(alice["datasets"].search(FullText("anneal"))) == ["ds-a", "ds-b"]


def test_dataset_search_uses_at_most_sample_search_datasets_samples(alice, monkeypatch):
    monkeypatch.setattr(tree, "SAMPLE_SEARCH_DATASETS", 0)
    assert list(alice["datasets"].search(FullText("TF004272"))) == []


def test_sample_full_text_cannot_be_combined(alice):
    with pytest.raises(Exception, match="cannot be combined"):
        list(alice["samples"].search(FullText("wafer")).search(Eq("sample_type", "substrate")))

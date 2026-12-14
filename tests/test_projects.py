"""Projects: browsable under /projects, each with the datasets and samples the caller may read."""

from __future__ import annotations

import httpx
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


def test_projects_are_the_callers_own(alice, bob):
    assert list(alice["projects"]) == ["MF-1001", "MF-1002"]  # Crucible's order: by project_id
    assert list(bob["projects"]) == ["MF-1001"]
    assert len(bob["projects"]) == 1


def test_project_metadata(alice):
    project = alice["projects"]["MF-1001"]
    crucible = project.metadata["crucible"]
    assert crucible["unique_id"] == "prj-perov" and crucible["title"] == "Perovskite films"
    assert crucible["role"] == "owner"
    assert crucible["owner"] == {"unique_id": "usr-alice", "first_name": "Alice", "last_name": "A", "orcid": None}
    assert project.metadata["scientific_metadata"] == {"funding": "BES"}
    assert list(project) == ["datasets", "samples"]
    assert alice["projects"]["MF-1002"].metadata["crucible"]["owner"] is None


def test_listed_projects_carry_their_metadata(alice):
    listed = dict(alice["projects"].items())
    assert listed["MF-1001"].metadata["scientific_metadata"] == {"funding": "BES"}


def test_project_datasets_follow_each_callers_access(alice, bob):
    assert sorted(alice["projects"]["MF-1001"]["datasets"]) == ["ds-a", "ds-b"]
    assert list(bob["projects"]["MF-1001"]["datasets"]) == ["ds-b"]  # bob may not read ds-a
    with pytest.raises(KeyError):
        bob["projects"]["MF-1001"]["datasets"]["ds-a"]
    with pytest.raises(KeyError):
        alice["projects"]["MF-1001"]["datasets"]["ds-c"]  # in the other project


def test_project_files_are_readable(alice):
    data = alice["projects/MF-1001/datasets/ds-a/scan.h5/measurement/data"]
    assert data[0:2, 0:3].shape == (2, 3)


def test_project_samples(alice, bob):
    assert sorted(alice["projects"]["MF-1001"]["samples"]) == ["smp-film", "smp-sub"]
    film = alice["projects"]["MF-1001"]["samples"]["smp-film"]
    assert film.metadata["parents"][0]["unique_id"] == "smp-sub"
    assert sorted(film["datasets"]) == ["ds-a", "ds-b"]
    assert list(bob["projects/MF-1001/samples/smp-film/datasets"]) == ["ds-b"]


def test_project_datasets_can_be_searched(alice):
    datasets = alice["projects"]["MF-1001"]["datasets"]
    assert list(datasets.search(Eq("data_format", "ScopeFoundryH5"))) == ["ds-a"]
    with pytest.raises(Exception, match="Only one filter"):
        list(datasets.search(Eq("project_mfid", "prj-links")))  # already narrowed to this project


def test_a_non_member_sees_basics_but_none_of_the_private_content(bob):
    # Crucible lets any signed-in user read a project's basic record, so its search can
    # find projects to join. Scientific metadata and the datasets and samples stay private.
    project = bob["projects"]["MF-1002"]
    assert project.metadata["crucible"]["title"] == "Link safety"
    assert project.metadata["crucible"]["role"] is None
    assert project.metadata["scientific_metadata"] == {}
    assert list(project["datasets"]) == ["ds-b"]  # the one dataset of it that bob may read anyway
    assert list(project["samples"]) == []


def test_unknown_project(alice):
    with pytest.raises(KeyError):
        alice["projects"]["MF-9999"]
    with pytest.raises(KeyError):
        alice["projects"]["prj-perov"]  # keyed by project_id, not mfid


def test_project_id_is_matched_ignoring_case(alice):
    assert alice["projects"]["mf-1001"].metadata["crucible"]["project_id"] == "MF-1001"


def test_projects_filter_on_project_id(alice):
    found = alice["projects"].search(Eq("project_id", "MF-1002"))
    assert list(found) == ["MF-1002"]
    assert list(alice["projects"].search(Eq("crucible.project_id", "MF-1001"))) == ["MF-1001"]
    with pytest.raises(KeyError):
        found["MF-1001"]  # not in the search results


def test_unsupported_project_filter_is_rejected(url):
    response = httpx.get(f"{url}/api/v1/search/projects", params={"filter[eq][condition][key]": "status", "filter[eq][condition][value]": '"active"'},
                         headers={"Authorization": "Bearer alice-key"})
    assert response.status_code == 400 and "Cannot filter projects" in response.text


def test_projects_full_text(alice, bob):
    assert list(alice["projects"].search(FullText("perovskite"))) == ["MF-1001"]
    assert list(alice["projects"].search(FullText("MF-100"))) == ["MF-1001", "MF-1002"]
    # Search covers every project, as Crucible's does: bob finds one he is not a member of.
    found = bob["projects"].search(FullText("link safety"))
    assert list(found) == ["MF-1002"]
    assert list(found["MF-1002"]["samples"]) == []
    with pytest.raises(KeyError):
        alice["projects"].search(FullText("perovskite"))["MF-1002"]


def test_project_full_text_cannot_be_combined(alice):
    with pytest.raises(Exception, match="cannot be combined"):
        list(alice["projects"].search(FullText("perovskite")).search(Eq("project_id", "MF-1001")))


def test_no_key_is_refused(url):
    assert httpx.get(f"{url}/api/v1/metadata/projects/MF-1001").status_code == 401

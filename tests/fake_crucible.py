"""A stand-in for the Crucible API: just the endpoints the tree calls, with per-user access.

Signed download URLs point at /blobs/..., which serves Range requests, refuses HEAD
(as a signed S3 GET URL does) and rejects requests without the signature.
"""

from __future__ import annotations

import hashlib
import json
import io
import os
import secrets
import tempfile

import h5py
import numpy
from fastapi import FastAPI, Header, HTTPException, Query, Request, Response

USERS = {"alice-key": "alice", "bob-key": "bob"}


def make_h5(build) -> bytes:
    buffer = io.BytesIO()
    with h5py.File(buffer, "w") as f:
        build(f)
    return buffer.getvalue()


FRAMES = numpy.arange(4 * 5 * 128 * 256, dtype="float32").reshape(4, 5, 128, 256)


def _scan(f):
    f.attrs["instrument"] = "hyperspec"
    group = f.create_group("measurement")
    group.attrs["exposure_s"] = 0.25
    group.create_dataset("data", data=numpy.arange(600 * 400, dtype="float32").reshape(600, 400), chunks=(100, 100))
    group.create_dataset("wavelengths", data=numpy.linspace(400, 800, 400))
    f.create_dataset("settings/name", data="sample A")
    # Contiguous (unchunked), as many instruments write: 2.6 MB, any slice of it is a few ranges.
    f.create_dataset("raw/frames", data=FRAMES)


def _second(f):
    f.create_dataset("image", data=numpy.ones((32, 32), dtype="uint16"))


def make_tiff() -> bytes:
    import tifffile

    buffer = io.BytesIO()
    tifffile.imwrite(buffer, numpy.arange(64 * 48, dtype="uint16").reshape(64, 48))
    return buffer.getvalue()


# A file on the server's own disk that no Crucible user may read. linked.h5 (dataset ds-c)
# holds an external link to it: the server must never follow that link.
SECRET_DIR = tempfile.mkdtemp(prefix="crucible-tiled-secret-")
SECRET_PATH = os.path.join(SECRET_DIR, "secret.h5")
with h5py.File(SECRET_PATH, "w") as _f:
    _f.create_dataset("data", data=numpy.full((4,), 1234567, dtype="int64"))


def _linked(f):
    f.create_dataset("ok", data=numpy.arange(5))
    f["leak"] = h5py.ExternalLink(SECRET_PATH, "/data")


BLOBS = {
    "file-scan": make_h5(_scan),
    "file-second": make_h5(_second),
    "file-notes": b"some notes",
    "file-image": make_tiff(),
    "file-table": b"x,y\n1,2\n3,4\n5,6\n",
    "file-evil": make_h5(_second),
    "file-b": make_h5(_second),
    "file-linked": make_h5(_linked),
}


def _file(mfid, dataset_mfid, filename):
    content = BLOBS[mfid]
    return {
        "mfid": mfid, "dataset_id": 1, "dataset_mfid": dataset_mfid, "filename": filename,
        "storage_path": f"bucket/{dataset_mfid}/_files/{mfid}", "storage_backend": "s3", "store_id": "default",
        "size": len(content), "sha256_hash": hashlib.sha256(content).hexdigest(),
    }


DATASETS = {
    "ds-a": {
        "record": {"unique_id": "ds-a", "public": False, "dataset_name": "Hyperspectral scan", "data_format": "ScopeFoundryH5",
                   "measurement": "hyperspec", "scientific_metadata": {"temperature_K": 295, "sample": {"name": "graphene flake"}}},
        "files": [_file("file-scan", "ds-a", "scan.h5"), _file("file-notes", "ds-a", "notes.txt"), _file("file-second", "ds-a", "sub/second.h5"),
                  _file("file-image", "ds-a", "image.tif"), _file("file-table", "ds-a", "table.csv"),
                  _file("file-evil", "ds-a", "../ds-b/b.h5")],
        "readers": {"alice"},
    },
    "ds-c": {
        "record": {"unique_id": "ds-c", "public": False, "dataset_name": "Crafted links", "data_format": "Other",
                   "measurement": "none", "scientific_metadata": {"comment": "copied from a hyperspectral run"}},
        "files": [_file("file-linked", "ds-c", "linked.h5")],
        "readers": {"alice"},
    },
    "ds-b": {
        "record": {"unique_id": "ds-b", "public": False, "dataset_name": "Second sample", "data_format": "Other",
                   "measurement": "imaging", "scientific_metadata": {"note": "second pass"}},
        "files": [_file("file-b", "ds-b", "b.h5")],
        "readers": {"alice", "bob"},
    },
}

# Samples: a substrate, a film made from it (linked to ds-a and ds-b), and one only alice may read.
SAMPLES = {
    "smp-sub": {"record": {"unique_id": "smp-sub", "sample_name": "Si wafer 7", "sample_type": "substrate", "public": False,
                           "description": "100 mm silicon", "scientific_metadata": {"orientation": "100", "thickness_um": 525}},
                "readers": {"alice", "bob"}, "parents": [], "datasets": []},
    "smp-film": {"record": {"unique_id": "smp-film", "sample_name": "TF004272", "sample_type": "thin film", "public": False,
                            "description": "perovskite film", "scientific_metadata": {"composition": "MAPbI3", "anneal_C": 100}},
                 "readers": {"alice", "bob"}, "parents": ["smp-sub"], "datasets": ["ds-a", "ds-b"]},
    "smp-private": {"record": {"unique_id": "smp-private", "sample_name": "Alice's control", "sample_type": "thin film", "public": False,
                               "description": None, "scientific_metadata": {"control": True}},
                    "readers": {"alice"}, "parents": ["smp-sub"], "datasets": ["ds-b"]},
}


# Projects: alice and bob are both members of the perovskite project; only alice of the other.
# As in Crucible, GET /projects lists the caller's projects, while any signed-in user may read a
# project's basic record or find it by search; its scientific metadata is for members only.
PROJECTS = {
    "prj-perov": {"record": {"unique_id": "prj-perov", "project_id": "MF-1001", "title": "Perovskite films", "organization": "Molecular Foundry",
                             "status": "active", "owner": {"unique_id": "usr-alice", "first_name": "Alice", "last_name": "A", "orcid": None,
                                                           "username": "alice"},
                             "scientific_metadata": {"funding": "BES"}},
                  "members": {"alice": "owner", "bob": "viewer"}, "datasets": ["ds-a", "ds-b"], "samples": ["smp-sub", "smp-film"]},
    "prj-links": {"record": {"unique_id": "prj-links", "project_id": "MF-1002", "title": "Link safety", "organization": "Molecular Foundry",
                             "status": "active", "owner": None, "scientific_metadata": {"internal": True}},
                  "members": {"alice": "owner"}, "datasets": ["ds-c", "ds-b"], "samples": ["smp-private"]},
}


def _project_out(project, user, include_metadata=True):
    record = dict(project["record"])
    role = project["members"].get(user)
    record["role"] = role
    record["scientific_metadata"] = record["scientific_metadata"] if include_metadata and role else None
    return record


def _sample_out(sample, include_metadata):
    record = dict(sample["record"])
    if not include_metadata:
        record.pop("scientific_metadata")
    return record


SIGNATURES: dict[str, str] = {}  # signature -> file mfid
BLOB_CALLS: list[tuple[str, str | None]] = []  # (file mfid, Range header) for every storage request
IGNORE_RANGE = False  # storage that answers every GET with the whole file
CALLS: list[tuple[str, str | None]] = []  # (path, user) for every API call

app = FastAPI()


def _user(authorization: str | None) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "Not authenticated")
    user = USERS.get(authorization.removeprefix("Bearer "))
    if user is None:
        raise HTTPException(401, "Invalid or expired API key.")
    return user


def _readable(user, mfid):
    ds = DATASETS.get(mfid)
    if ds is None or user not in ds["readers"]:
        raise HTTPException(404 if ds is None else 403)
    return ds


@app.middleware("http")
async def record(request: Request, call_next):
    user = USERS.get((request.headers.get("authorization") or "").removeprefix("Bearer "))
    if not request.url.path.startswith("/blobs"):
        CALLS.append((request.url.path, user))
    return await call_next(request)


@app.get("/datasets")
def list_datasets(offset: int = 0, limit: int = 100, include_total: bool = False, include_owner: bool = True,
                  data_format: str | None = None, sample_mfid: str | None = None, project_mfid: str | None = None,
                  mfid: list[str] | None = Query(None), authorization: str | None = Header(None)):
    user = _user(authorization)
    rows = [d["record"] for d in DATASETS.values() if user in d["readers"]]
    if project_mfid:
        rows = [r for r in rows if r["unique_id"] in PROJECTS.get(project_mfid, {}).get("datasets", ())]
    if data_format:
        rows = [r for r in rows if r["data_format"] == data_format]
    if sample_mfid:
        sample = SAMPLES.get(sample_mfid)
        if sample is None or user not in sample["readers"]:
            raise HTTPException(404)
        rows = [r for r in rows if r["unique_id"] in sample["datasets"]]
    if mfid:
        rows = [r for r in rows if r["unique_id"] in mfid]
    rows = sorted(rows, key=lambda r: r["unique_id"], reverse=True)
    return {"items": rows[offset : offset + limit], "total": len(rows) if include_total else None, "limit": limit, "offset": offset}


# Other kinds of resources also have metadata; metadata search returns them too.
OTHER_RESOURCES = [{"unique_id": "project-1", "resource_type": "project", "readers": {"alice", "bob"},
                    "scientific_metadata": {"material": "graphene"}}]


@app.get("/datasets/search")
def search(q: str = Query(min_length=3, max_length=200), limit: int = 50, authorization: str | None = Header(None)):
    user = _user(authorization)
    rows = [d["record"] for d in DATASETS.values() if user in d["readers"] and q.lower() in d["record"]["dataset_name"].lower()]
    return {"items": rows[:limit], "limit": limit}


@app.get("/resources/metadata/search")
def search_metadata(q: str = Query(min_length=3), limit: int = 20, authorization: str | None = Header(None)):
    user = _user(authorization)
    resources = ([{**d["record"], "resource_type": "dataset", "readers": d["readers"]} for d in DATASETS.values()]
                 + [{**s["record"], "resource_type": "sample", "readers": s["readers"]} for s in SAMPLES.values()]
                 + OTHER_RESOURCES)
    terms = q.lower().split()
    rows = [{"unique_id": r["unique_id"], "resource_type": r["resource_type"], "scientific_metadata": r["scientific_metadata"]}
            for r in resources
            if user in r["readers"] and all(t in json.dumps(r["scientific_metadata"], ensure_ascii=False).lower() for t in terms)]
    return {"items": rows[:limit], "limit": limit, "next_cursor": None}


@app.get("/samples")
def list_samples(offset: int = 0, limit: int = 100, include_total: bool = False, include_owner: bool = True,
                 include_metadata: bool = False, sample_type: str | None = None, dataset_mfid: str | None = None,
                 project_mfid: str | None = None, mfid: list[str] | None = Query(None), authorization: str | None = Header(None)):
    user = _user(authorization)
    samples = [s for s in SAMPLES.values() if user in s["readers"]]
    if project_mfid:
        samples = [s for s in samples if s["record"]["unique_id"] in PROJECTS.get(project_mfid, {}).get("samples", ())]
    if dataset_mfid:
        _readable(user, dataset_mfid)
        samples = [s for s in samples if dataset_mfid in s["datasets"]]
    if sample_type:
        samples = [s for s in samples if s["record"]["sample_type"] == sample_type]
    if mfid:
        samples = [s for s in samples if s["record"]["unique_id"] in mfid]
    samples = sorted(samples, key=lambda s: s["record"]["unique_id"], reverse=True)
    rows = [_sample_out(s, include_metadata) for s in samples]
    return {"items": rows[offset : offset + limit], "total": len(rows) if include_total else None, "limit": limit, "offset": offset}


def _readable_sample(user, mfid):
    sample = SAMPLES.get(mfid)
    if sample is None or user not in sample["readers"]:
        raise HTTPException(404 if sample is None else 403)
    return sample


@app.get("/samples/search")
def search_samples(q: str = Query(min_length=3, max_length=200), limit: int = 50, include_owner: bool = True,
                   authorization: str | None = Header(None)):
    user = _user(authorization)
    rows = [_sample_out(s, False) for s in SAMPLES.values()
            if user in s["readers"] and q.lower() in s["record"]["sample_name"].lower()]
    return {"items": rows[:limit], "limit": limit}


@app.get("/samples/{mfid}")
def get_sample(mfid: str, include_metadata: bool = False, authorization: str | None = Header(None)):
    return _sample_out(_readable_sample(_user(authorization), mfid), include_metadata)


@app.get("/samples/{mfid}/{relation}")
def related_samples(mfid: str, relation: str, limit: int = 100, offset: int = 0, authorization: str | None = Header(None)):
    user = _user(authorization)
    sample = _readable_sample(user, mfid)
    if relation == "parents":
        related = [SAMPLES[p] for p in sample["parents"]]
    elif relation == "children":
        related = [s for s in SAMPLES.values() if mfid in s["parents"]]
    else:
        raise HTTPException(404)
    rows = [_sample_out(s, False) for s in related if user in s["readers"]]
    return {"items": rows[offset : offset + limit], "total": len(rows), "limit": limit, "offset": offset}


@app.get("/projects")
def list_projects(offset: int = 0, limit: int = 100, include_total: bool | None = None, include_metadata: bool = False,
                  project_id: str | None = None, mfid: list[str] | None = Query(None), authorization: str | None = Header(None)):
    user = _user(authorization)
    if project_id is not None or mfid:  # exact lookups find any project
        projects = [p for p in PROJECTS.values() if (project_id is None or p["record"]["project_id"].casefold() == project_id.casefold())
                    and (not mfid or p["record"]["unique_id"] in mfid)]
    else:
        projects = [p for p in PROJECTS.values() if user in p["members"]]
    projects = sorted(projects, key=lambda p: p["record"]["project_id"])
    rows = [_project_out(p, user, include_metadata) for p in projects]
    return {"items": rows[offset : offset + limit], "total": None if include_total is False else len(rows),
            "limit": limit, "offset": offset, "next_cursor": None}


@app.get("/projects/search")
def search_projects(q: str = Query(min_length=3, max_length=200), limit: int = 50, authorization: str | None = Header(None)):
    user = _user(authorization)
    rows = [_project_out(p, user, include_metadata=False) for p in PROJECTS.values()
            if q.lower() in p["record"]["title"].lower() or q.lower() in p["record"]["project_id"].lower()]
    return {"items": rows[:limit], "limit": limit}


@app.get("/projects/{ref}")
def get_project(ref: str, include_metadata: bool = False, authorization: str | None = Header(None)):
    user = _user(authorization)
    project = PROJECTS.get(ref)
    if project is None:
        raise HTTPException(404, "Project not found")
    return _project_out(project, user, include_metadata)


@app.get("/datasets/{mfid}")
def get_dataset(mfid: str, authorization: str | None = Header(None)):
    return _readable(_user(authorization), mfid)["record"]


@app.get("/datasets/{mfid}/files")
def files(mfid: str, authorization: str | None = Header(None)):
    return _readable(_user(authorization), mfid)["files"]


@app.get("/files/{file_mfid}/download_link")
def download_link(file_mfid: str, request: Request, authorization: str | None = Header(None)):
    user = _user(authorization)
    for ds in DATASETS.values():
        if any(f["mfid"] == file_mfid for f in ds["files"]):
            _readable(user, ds["record"]["unique_id"])
            signature = secrets.token_hex(8)
            SIGNATURES[signature] = file_mfid
            return {"url": f"{request.base_url}blobs/{file_mfid}?sig={signature}", "expires_in": 3600}
    raise HTTPException(404)


@app.head("/blobs/{file_mfid}")
def blob_head(file_mfid: str):
    raise HTTPException(403, "SignatureDoesNotMatch")


@app.get("/blobs/{file_mfid}")
def blob(file_mfid: str, sig: str, range: str | None = Header(None)):
    if SIGNATURES.get(sig) != file_mfid:
        raise HTTPException(403, "SignatureDoesNotMatch")
    content = BLOBS[file_mfid]
    BLOB_CALLS.append((file_mfid, range))
    if range is None or IGNORE_RANGE:
        return Response(content, media_type="application/octet-stream")
    start, end = range.removeprefix("bytes=").split("-")
    start, end = int(start), min(int(end), len(content) - 1)
    return Response(content[start : end + 1], status_code=206, media_type="application/octet-stream",
                    headers={"Content-Range": f"bytes {start}-{end}/{len(content)}"})

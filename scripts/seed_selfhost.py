"""Load test data into a Crucible deployment (e.g. crucible-selfhost's compose bundle).

Creates, as the given administrator:

* a project;
* dataset A, private to the administrator: an HDF5 file shaped like a ScopeFoundry
  file, a TIFF, a CSV and a text file, uploaded the way clients upload;
* dataset B, with one HDF5 file, shared at "viewer" with a new service account
  that has no platform role, so it sees only what is shared with it;
* scientific metadata on both (``SCIENTIFIC_METADATA``): nested objects, lists,
  numbers, booleans, null and non-ASCII text;
* samples (``SAMPLES``): a substrate, a film made from it linked to both datasets
  and shared with the service account, and a control on dataset B that only the
  administrator may read, each with its own scientific metadata;
* if the admin JSON still has its one-time ``password_link``: a password for the
  administrator, so tests can sign in as nano-crucible does and get a real
  OAuth access token.

Writes what the live tests need (API URL, both keys, MFIDs) to a JSON file. The
file holds API keys: keep it out of version control and synced folders.

    uv run python scripts/seed_selfhost.py --api-url http://localhost:8080/api/v4 \\
        --admin-key-file admin.json --out selfhost.json

To replace the scientific metadata of datasets seeded earlier with the current
``SCIENTIFIC_METADATA``, without creating new ones:

    uv run python scripts/seed_selfhost.py --update-metadata selfhost.json

To add the samples to a seed made before they existed (adds their MFIDs to the file):

    uv run python scripts/seed_selfhost.py --add-samples selfhost.json
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import html
import io
import json
import re
import secrets
import sys
import urllib.parse
from pathlib import Path
from uuid import uuid4

import h5py
import httpx
import numpy
import tifffile

_CRC32C_TABLE = []
for _byte in range(256):
    _value = _byte
    for _ in range(8):
        _value = (_value >> 1) ^ 0x82F63B78 if _value & 1 else _value >> 1
    _CRC32C_TABLE.append(_value)


# Scientific metadata for the seeded datasets, as an instrument's acquisition software
# would record it. The live tests check that Tiled reports it exactly.
SCIENTIFIC_METADATA = {
    "dataset_a": {
        "objective": "100x",
        "temperature_K": 295,
        "sample": {
            "name": "MoS₂ monolayer flake",
            "substrate": "SiO₂/Si",
            "thickness_nm": 0.65,
            "tags": ["2D", "TMD", "exfoliated"],
        },
        "hardware": {
            "laser": {"wavelength_nm": 532.0, "power_mW": 1.5, "connected": True},
            "spectrometer": {"grating_lines_per_mm": 600, "center_wavelength_nm": 600.0, "slit_um": 50},
            "camera": {"exposure_s": 0.25, "gain": None, "roi": [0, 0, 1340, 100]},
        },
        "scan": {
            "shape": [20, 30],
            "step_um": [0.2, 0.2],
            "origin_um": {"x": -3.0, "y": -2.0},
            "snake": False,
        },
        "operator": "Crucible test",
        "notes": "Room-temperature PL map; 2 Å spot drift corrected.",
    },
    "dataset_b": {
        "detector": "CMOS",
        "binning": 2,
        "pixel_size_um": 6.5,
        "illumination": {"mode": "brightfield", "led_nm": [470, 530, 625]},
        "calibrated": True,
    },
}

# Samples: name, type, description, scientific metadata. The film is made from the
# substrate, is linked to both datasets and is shared with the service account; the
# substrate and the control are the administrator's only.
SAMPLES = {
    "sample_substrate": ("Si wafer 7", "substrate", "100 mm silicon, thermal oxide",
                         {"orientation": "100", "oxide_nm": 285, "supplier": "Tiled test"}),
    "sample_film": ("MoS₂ flake F12", "flake", "Exfoliated monolayer on the wafer",
                    {"layers": 1, "area_um2": 140.5, "transfer": {"method": "PDMS stamp", "annealed": False}}),
    "sample_control": ("Bare oxide control", "control", None, {"cleaned": True}),
}


def add_samples(admin, cfg: dict) -> dict:
    """Create SAMPLES and their links in the seed's project; return their MFIDs by key."""
    ids = {}
    for key, (name, sample_type, description, metadata) in SAMPLES.items():
        body = {"sample_name": name, "sample_type": sample_type, "project_mfid": cfg["project_mfid"]}
        if description:
            body["description"] = description
        ids[key] = admin.call("POST", "/samples", body)["unique_id"]
        admin.call("POST", f"/resources/{ids[key]}/metadata", metadata)
    admin.call("POST", f"/samples/{ids['sample_substrate']}/children/{ids['sample_film']}")
    admin.call("POST", f"/samples/{ids['sample_substrate']}/children/{ids['sample_control']}")
    for dataset in ("dataset_a", "dataset_b"):
        admin.call("POST", f"/datasets/{cfg[dataset]}/samples/{ids['sample_film']}")
    admin.call("POST", f"/datasets/{cfg['dataset_b']}/samples/{ids['sample_control']}")
    admin.call("PUT", f"/resources/{ids['sample_film']}/access/users/{cfg['reader_name']}", {"permission": "viewer"})
    return ids


def add_samples_to(config_path: str) -> None:
    cfg = json.loads(Path(config_path).read_text())
    if all(key in cfg for key in SAMPLES):
        sys.exit(f"{config_path} already has its samples")
    cfg.update(add_samples(Crucible(cfg["api_url"], cfg["admin_key"]), cfg))
    Path(config_path).write_text(json.dumps(cfg, indent=2))
    print("added samples: " + ", ".join(f"{key} {cfg[key]}" for key in SAMPLES))


def crc32c(data: bytes) -> str:
    value = 0xFFFFFFFF
    for byte in data:
        value = _CRC32C_TABLE[(value ^ byte) & 0xFF] ^ (value >> 8)
    return base64.b64encode((value ^ 0xFFFFFFFF).to_bytes(4, "big")).decode()


class Crucible:
    def __init__(self, base: str, key: str):
        self.http = httpx.Client(base_url=base.rstrip("/"), headers={"Authorization": f"Bearer {key}"}, timeout=120)

    def call(self, method, path, body=None, headers=None, expect=200):
        response = self.http.request(method, path, json=body, headers=headers)
        if response.status_code != expect:
            sys.exit(f"{method} {path}: HTTP {response.status_code} {response.text[:500]}")
        return response.json() if response.content else None

    def upload(self, dataset_mfid: str, filename: str, data: bytes, *, replace_file_mfid: str | None = None) -> dict:
        """One-part multipart upload: signed part URL straight to the store, then completion."""
        digest = hashlib.sha256(data).hexdigest()
        if replace_file_mfid:
            start, body = f"/files/{replace_file_mfid}/upload/multipart/initiate", {}
        else:
            start, body = f"/datasets/{dataset_mfid}/upload/multipart/initiate", {"filename": filename}
        started = self.call("POST", start, {**body, "size": len(data), "sha256_hash": digest}, {"Idempotency-Key": uuid4().hex})
        if started.get("part_count") != 1:
            sys.exit(f"expected a one-part upload, got {started}")
        upload_id = started["upload_id"]
        signed = self.call("POST", f"/datasets/{dataset_mfid}/upload/multipart/{upload_id}/parts",
                           {"parts": [{"part_number": 1, "crc32c": crc32c(data)}]})
        part = signed["parts"][0]
        headers = {k: v for k, v in part["headers"].items() if k.lower() != "content-length"}
        put = httpx.put(part["url"], content=data, headers=headers, timeout=120)
        if put.status_code != 200:
            sys.exit(f"PUT part for {filename}: HTTP {put.status_code} {put.text[:300]}")
        return self.call("POST", f"/datasets/{dataset_mfid}/upload/multipart/complete",
                         {"upload_id": upload_id, "sha256_hash": digest, "crc32c": crc32c(data)})


def scopefoundry_like_h5() -> bytes:
    buffer = io.BytesIO()
    with h5py.File(buffer, "w") as f:
        f.attrs["ScopeFoundry_type"] = "Measurement"
        app = f.create_group("app/settings")
        app.attrs["save_dir"] = "/data"
        for i in range(5):
            f.create_group(f"hardware/device{i}/settings").attrs["connected"] = True
        m = f.create_group("measurement/hyperspec_map")
        m.attrs["exposure_s"] = 0.25
        m.create_dataset("spec_map", data=numpy.arange(20 * 30 * 64, dtype="float32").reshape(20, 30, 64), chunks=(5, 5, 64))
        m.create_dataset("wls", data=numpy.linspace(400, 800, 64))
    return buffer.getvalue()


def small_h5() -> bytes:
    buffer = io.BytesIO()
    with h5py.File(buffer, "w") as f:
        f.create_dataset("image", data=numpy.ones((32, 32), dtype="uint16"))
    return buffer.getvalue()


def tiff() -> bytes:
    buffer = io.BytesIO()
    tifffile.imwrite(buffer, numpy.arange(64 * 48, dtype="uint16").reshape(64, 48))
    return buffer.getvalue()


def set_password(base: str, link: str) -> str:
    """Set a password through the administrator's one-time password link; returns the password."""
    password = "tiled test " + secrets.token_urlsafe(12)
    with httpx.Client(follow_redirects=False, timeout=60) as browser:
        opened = browser.get(link)
        form = browser.get(opened.headers["location"])
        token = re.search(r'name="form_token" value="([^"]+)"', form.text)
        if opened.status_code != 303 or not token:
            sys.exit(f"password link: unexpected response {opened.status_code}/{form.status_code}")
        done = browser.post(f"{base.rstrip('/')}/oauth/password-link",
                            data={"password": password, "confirm": password, "form_token": token.group(1)})
        if done.status_code != 200 or "Password set" not in done.text:
            sys.exit(f"password link: could not set the password (HTTP {done.status_code})")
    return password


def sign_in(base: str, username: str, password: str, client_id: str = "nano-crucible") -> dict:
    """Sign in the way the nano-crucible command line does (PKCE, loopback redirect, password form).

    Returns the token response: access_token (15 minutes), refresh_token, expires_in.
    """
    base = base.rstrip("/")
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    redirect_uri, state = "http://127.0.0.1:53682/callback", secrets.token_urlsafe(16)
    query = urllib.parse.urlencode({"response_type": "code", "client_id": client_id, "redirect_uri": redirect_uri, "state": state,
                                    "code_challenge": challenge, "code_challenge_method": "S256"})
    with httpx.Client(follow_redirects=False, timeout=60) as browser:
        form_url = browser.get(f"{base}/oauth/authorize?{query}").headers["location"]
        form_state = urllib.parse.parse_qs(urllib.parse.urlsplit(form_url).query)["state"][0]
        page = browser.post(f"{base}/oauth/password", data={"username": username, "password": password, "state": form_state})
        allow = re.search(r'class="button primary" href="([^"]+)"', page.text)
        if not allow:
            sys.exit(f"sign in: no confirmation page (HTTP {page.status_code})")
        code = urllib.parse.parse_qs(urllib.parse.urlsplit(html.unescape(allow.group(1))).query)["code"][0]
        tokens = browser.post(f"{base}/oauth/token", data={"grant_type": "authorization_code", "code": code, "redirect_uri": redirect_uri,
                                                            "code_verifier": verifier, "client_id": client_id})
    if tokens.status_code != 200:
        sys.exit(f"sign in: token exchange failed (HTTP {tokens.status_code})")
    return tokens.json()


def update_metadata(config_path: str) -> None:
    """Replace the scientific metadata of the datasets named in a seed's JSON file."""
    cfg = json.loads(Path(config_path).read_text())
    admin = Crucible(cfg["api_url"], cfg["admin_key"])
    for key, metadata in SCIENTIFIC_METADATA.items():
        admin.call("POST", f"/resources/{cfg[key]}/metadata?overwrite=true", metadata)
    print(f"updated scientific metadata: dataset A {cfg['dataset_a']}, dataset B {cfg['dataset_b']}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--api-url")
    parser.add_argument("--admin-key-file", help="JSON printed by `app.cli admin create` (uses its api_key and, once, its password_link)")
    parser.add_argument("--out")
    parser.add_argument("--update-metadata", metavar="SEED_JSON", help="only replace the scientific metadata of the datasets in this seed's JSON")
    parser.add_argument("--add-samples", metavar="SEED_JSON", help="only add the samples to a seed made before they existed")
    args = parser.parse_args()
    if args.update_metadata:
        return update_metadata(args.update_metadata)
    if args.add_samples:
        return add_samples_to(args.add_samples)
    if not (args.api_url and args.admin_key_file and args.out):
        parser.error("--api-url, --admin-key-file and --out are required to seed")

    admin_info = json.loads(Path(args.admin_key_file).read_text())
    admin_key = admin_info["api_key"]
    admin = Crucible(args.api_url, admin_key)
    me = admin.call("GET", "/account/profile")
    suffix = uuid4().hex[:8]

    project = admin.call("POST", "/projects", {"project_id": f"tiled-{suffix}", "organization": "Tiled test", "project_lead": me["username"]})
    a = admin.call("POST", "/datasets", {"dataset_name": f"Hyperspectral map {suffix}", "project_mfid": project["unique_id"],
                                         "data_format": "ScopeFoundryH5", "measurement": "hyperspec_map"})
    b = admin.call("POST", "/datasets", {"dataset_name": f"Shared image {suffix}", "project_mfid": project["unique_id"],
                                         "data_format": "Other", "measurement": "imaging"})
    admin.call("POST", f"/resources/{a['unique_id']}/metadata", SCIENTIFIC_METADATA["dataset_a"])
    admin.call("POST", f"/resources/{b['unique_id']}/metadata", SCIENTIFIC_METADATA["dataset_b"])

    files_a = {
        "scan.h5": admin.upload(a["unique_id"], "scan.h5", scopefoundry_like_h5()),
        "images/frame.tif": admin.upload(a["unique_id"], "images/frame.tif", tiff()),
        "table.csv": admin.upload(a["unique_id"], "table.csv", b"x,y\n1,2\n3,4\n5,6\n"),
        "notes.txt": admin.upload(a["unique_id"], "notes.txt", b"some notes\n"),
    }
    files_b = {"b.h5": admin.upload(b["unique_id"], "b.h5", small_h5())}

    reader_name = f"tiled-reader-{suffix}"
    reader = admin.call("POST", "/service_accounts", {"username": reader_name})
    admin.call("PATCH", f"/service_accounts/{reader_name}", {"platform_role": "none"})
    admin.call("PUT", f"/resources/{b['unique_id']}/access/users/{reader_name}", {"permission": "viewer"})

    # Lets the live tests sign in as nano-crucible does and use a real access token.
    password = None
    if admin_info.get("password_link"):
        password = set_password(args.api_url, admin_info["password_link"])
        sign_in(args.api_url, me["username"], password)  # check it works now

    out = {
        "api_url": args.api_url,
        "admin_key": admin_key,
        "admin_username": me["username"],
        "admin_password": password,
        "reader_key": reader["api_key"],
        "reader_name": reader_name,
        "project_mfid": project["unique_id"],
        "dataset_a": a["unique_id"],
        "dataset_b": b["unique_id"],
        "files_a": {name: f["mfid"] for name, f in files_a.items()},
        "files_b": {name: f["mfid"] for name, f in files_b.items()},
    }
    out.update(add_samples(admin, out))
    Path(args.out).write_text(json.dumps(out, indent=2))
    Path(args.out).chmod(0o600)
    print(f"seeded: dataset A {a['unique_id']} (private), dataset B {b['unique_id']} (shared with {reader_name})")


if __name__ == "__main__":
    main()

"""Count what each Tiled request costs, cold (file not yet copied) and warm.

Runs the fake Crucible and crucible-tiled locally with a ~100 MB chunked HDF5 file
and reports, per client operation: Crucible API calls, files downloaded, and wall
time. Local timings leave out the network; add the time to download the file
from S3 to the first (cold) access.

    uv run python scripts/measure.py
"""

from __future__ import annotations

import sys
import tempfile
import time
from pathlib import Path

import numpy
import uvicorn

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tiled.client import from_uri  # noqa: E402
from tiled.server.simple import ThreadedServer  # noqa: E402

from crucible_tiled.app import create_app  # noqa: E402
from tests import fake_crucible  # noqa: E402


def big_file(f):
    group = f.create_group("measurement/hyperspec")
    group.attrs["exposure_s"] = 0.1
    # 100 x 100 pixel map x 2500-point spectra, float32 = 100 MB, chunked per spectrum block.
    group.create_dataset("spec_map", shape=(100, 100, 2500), dtype="float32", chunks=(10, 10, 2500),
                         data=numpy.random.default_rng(0).random((100, 100, 2500), dtype="float32"))
    group.create_dataset("wls", data=numpy.linspace(400, 900, 2500))
    for i in range(50):  # many small settings, as ScopeFoundry files have
        f.create_dataset(f"hardware/device{i}/settings/value", data=float(i))


def serve(app):
    return ThreadedServer(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning")).run_in_thread()


def main():
    blob = fake_crucible.make_h5(big_file)
    fake_crucible.BLOBS["file-big"] = blob
    fake_crucible.DATASETS["ds-big"] = {
        "record": {"unique_id": "ds-big", "public": False, "dataset_name": "Big", "data_format": "ScopeFoundryH5", "scientific_metadata": {}},
        "files": [fake_crucible._file("file-big", "ds-big", "big.h5")],
        "readers": {"alice"},
    }
    print(f"file size: {len(blob) / 1e6:.1f} MB\n")

    with tempfile.TemporaryDirectory() as cache_dir, serve(fake_crucible.app) as crucible_url:
        app = create_app(crucible_url, cache_dir=cache_dir, min_free_bytes=0)
        cache = app.tree._ctx.cache
        with serve(app) as tiled_url:
            c = from_uri(tiled_url, api_key="alice-key")

            def measure(label, fn):
                fake_crucible.CALLS.clear()
                downloads = cache.stats.downloads
                started = time.perf_counter()
                fn()
                elapsed = time.perf_counter() - started
                print(f"{label:<44} crucible calls {len(fake_crucible.CALLS):>3}   downloads {cache.stats.downloads - downloads}   "
                      f"{elapsed * 1000:>8.1f} ms")

            path = "datasets/ds-big/big.h5/measurement/hyperspec/spec_map"
            measure("list datasets", lambda: list(c["datasets"]))
            measure("file metadata (cold: downloads the file)", lambda: c["datasets/ds-big/big.h5"].metadata)
            measure("file metadata (warm)", lambda: c["datasets/ds-big/big.h5"].metadata)
            arr = c[path]
            measure("one spectrum  [50, 50, :]", lambda: arr[50, 50, :])
            measure("one image plane  [:, :, 1000]", lambda: arr[:, :, 1000])
            measure("10x10 block  [0:10, 0:10, :]", lambda: arr[0:10, 0:10, :])
            measure("full array (100 MB)", lambda: arr.read())
            hardware = c["datasets/ds-big/big.h5/hardware"]
            measure("walk all 50 settings groups", lambda: [hardware[k] for k in hardware])

            for p, _, _ in cache._scan()[0]:
                cache._evict(p)
            measure("one spectrum after eviction (re-download)", lambda: c[path][50, 50, :])


if __name__ == "__main__":
    main()

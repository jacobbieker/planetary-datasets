"""Offline tests for the MRMS virtual store: GRIB2 codec and day ingest.

Synthetic gzipped GRIB2 files (PNG- and simple-packed, like MRMS's) are written under
``tmp_path`` and referenced through a local virtual chunk container, so listing, reference
writing and the codec's decode on read run without the network.
"""

from __future__ import annotations

import datetime
import gzip
import io
import struct

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("icechunk")
pytest.importorskip("PIL")

from planetary_datasets.providers.virtualized import mrms_3d  # noqa: E402
from planetary_datasets.providers.virtualized.mrms_grib2_codec import (  # noqa: E402
    decode_grib2,
    decode_grib2_gz,
)
from planetary_datasets.providers.virtualized.virtual_repo import (  # noqa: E402
    OutOfOrderPartition,
)

NY, NX = 6, 8
DAY = datetime.date(2026, 12, 20)


def grib2(values: np.ndarray, *, template: int = 41, bitmap: bool = False) -> bytes:
    """Encode ``values`` (``-999`` masked when ``bitmap``) with one decimal digit."""
    nj, ni = values.shape
    flat = values.ravel()
    keep = flat != -999 if bitmap else np.ones(flat.size, bool)
    scaled = np.round(flat[keep] * 10).astype(np.int64)
    ref = float(scaled.min())
    packed = (scaled - int(ref)).astype(">u2")
    if template == 41:
        from PIL import Image

        buf = io.BytesIO()
        Image.fromarray(packed.astype("<u2").reshape(1, -1).astype(np.uint16)).save(buf, "PNG")
        data = buf.getvalue()
    else:
        data = packed.tobytes()
    s1 = struct.pack(">IB", 21, 1) + bytes(16)
    s3 = bytearray(72)
    struct.pack_into(">IB", s3, 0, 72, 3)
    struct.pack_into(">H", s3, 12, 0)
    struct.pack_into(">II", s3, 30, ni, nj)
    s5 = struct.pack(">IBIHfHHBB", 21, 5, int(keep.sum()), template, ref, 0, 1, 16, 0)
    s6 = (
        struct.pack(">IBB", 6 + (flat.size + 7) // 8, 6, 0) + np.packbits(keep).tobytes()
        if bitmap
        else struct.pack(">IBB", 6, 6, 255)
    )
    s7 = struct.pack(">IB", 5 + len(data), 7) + data
    body = s1 + bytes(s3) + s5 + s6 + s7 + b"7777"
    return b"GRIB" + bytes(2) + bytes([0, 2]) + struct.pack(">Q", 16 + len(body)) + body


@pytest.mark.parametrize(("template", "bitmap"), [(41, False), (0, False), (41, True), (0, True)])
def test_decode_roundtrip(template, bitmap):
    values = np.round(np.random.default_rng(0).uniform(-30, 60, (NY, NX)), 1).astype("f4")
    if bitmap:
        values[1, 2] = values[4, 5] = -999
    out = decode_grib2(grib2(values, template=template, bitmap=bitmap))
    np.testing.assert_array_equal(out, values)
    assert out.dtype == np.dtype("<f4")


def test_decode_rejects_other_grid():
    raw = bytearray(grib2(np.zeros((NY, NX), "f4")))
    raw[16 + 21 + 71] = 64
    with pytest.raises(ValueError, match="scanning mode"):
        decode_grib2(bytes(raw))


def test_gz_decode():
    values = np.arange(NY * NX, dtype="f4").reshape(NY, NX)
    np.testing.assert_array_equal(decode_grib2_gz(gzip.compress(grib2(values))), values)


@pytest.fixture
def source(tmp_path, monkeypatch):
    """A fake bucket with two time steps of three heights of reflectivity and MESH."""
    monkeypatch.setattr(mrms_3d, "EXTENT", (NY * 0.01, NX * 0.01))
    monkeypatch.setattr(mrms_3d, "HEIGHTS_KM", (0.5, 0.75, 1.0))
    root = tmp_path / "bucket"
    truth = {}
    stamps = ["20261220-000037", "20261220-000241"]
    for product, offset in ((mrms_3d._level(h), 0) for h in mrms_3d.HEIGHTS_KM):
        for k, stamp in enumerate(stamps):
            _put(root, product, stamp, truth, seed=hash((product, k)) % 1000)
    for k, stamp in enumerate(["20261220-000000", "20261220-000200"]):
        _put(root, "MESH_00.50", stamp, truth, seed=500 + k)
    files = {}
    for path in root.rglob("*.grib2.gz"):
        product = path.parent.parent.name
        files.setdefault(product, {})[mrms_3d.stamp_of(path.name)] = (
            str(path.relative_to(root)),
            path.stat().st_size,
        )

    def lister(product, day):
        return files.get(product, {})

    return root, lister, truth


def _put(root, product, stamp, truth, seed):
    values = np.round(np.random.default_rng(seed).uniform(0, 50, (NY, NX)), 1).astype("f4")
    path = root / "CONUS" / product / "20261220" / f"MRMS_{product}_{stamp}.grib2.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(grib2(values)))
    truth[(product, stamp)] = values


def test_ingest_day_reads_back(local_config, source):
    root, lister, truth = source
    url = f"file://{root}"
    repo = mrms_3d.open_repo("bkr/mrms/test.icechunk", source_url=url)
    assert mrms_3d.ingest_day(repo, DAY, lister=lister, source_url=url) == 4

    refl = mrms_3d.open_mrms("reflectivity_3d", "bkr/mrms/test.icechunk", url)
    assert refl.reflectivity.dims == ("time", "height", "latitude", "longitude")
    assert list(refl.time.values) == [
        np.datetime64("2026-12-20T00:00:37"),
        np.datetime64("2026-12-20T00:02:41"),
    ]
    got = refl.reflectivity.isel(time=1, height=2).values
    np.testing.assert_array_equal(got, truth[("MergedReflectivityQC_01.00", "20261220-000241")])
    mesh = mrms_3d.open_mrms("mesh", "bkr/mrms/test.icechunk", url)
    np.testing.assert_array_equal(
        mesh.mesh.isel(time=0).values, truth[("MESH_00.50", "20261220-000000")]
    )
    # A product with no files reads as all-missing rather than failing.
    assert bool(mesh.mesh_max_60min.isel(time=0).isnull().all())


def test_rerun_is_out_of_order(local_config, source):
    root, lister, _ = source
    url = f"file://{root}"
    repo = mrms_3d.open_repo("bkr/mrms/test2.icechunk", source_url=url)
    mrms_3d.ingest_day(repo, DAY, lister=lister, source_url=url)
    with pytest.raises(OutOfOrderPartition):
        mrms_3d.ingest_day(repo, DAY, lister=lister, source_url=url)


def test_grid_spacing():
    lat, lon = mrms_3d.grid(0.005)
    assert (len(lat), len(lon)) == (7000, 14000)
    assert lat[0] == 54.9975 and lon[0] == -129.9975
    lat, lon = mrms_3d.grid(0.01)
    assert (lat[0], lat[-1], lon[0], lon[-1]) == (54.995, 20.005, -129.995, -60.005)


def test_stamp_and_nearest():
    assert mrms_3d.stamp_of("a/MRMS_MESH_00.50_20261221-000037.grib2.gz") == pd.Timestamp(
        "2026-12-21 00:00:37"
    )
    times = np.array(["2026-12-20T00:00:00", "2026-12-20T00:02:00"], dtype="datetime64[ns]")
    tol = pd.Timedelta(seconds=90)
    assert mrms_3d._nearest(times, pd.Timestamp("2026-12-20 00:00:30"), tol) == 0
    assert mrms_3d._nearest(times, pd.Timestamp("2026-12-20 00:01:10"), tol) == 1
    assert mrms_3d._nearest(times, pd.Timestamp("2026-12-20 00:10:00"), tol) is None

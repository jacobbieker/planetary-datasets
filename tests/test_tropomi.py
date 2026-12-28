"""Offline tests for the TROPOMI granule index and in-place reader."""

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common.period_index import read_ledger
from planetary_datasets.providers.polar import tropomi as tp

STEM = "meeo-s5p/NRTI/L2__NO2___/2026/12/20/S5P_NRTI_L2__NO2____{}_{}_47593_03_030000_{}.nc"


def entry(start, stop, created="20261220T010536", size=66_000_000):
    return {"name": STEM.format(start, stop, created), "size": size}


def test_index_keeps_every_version_and_marks_the_latest():
    entries = [
        entry("20261220T001310", "20261220T001810"),
        entry("20261220T000310", "20261220T000810", created="20261220T010000", size=5),
        entry("20261220T000310", "20261220T000810", created="20261221T020000", size=7),
        {"name": "meeo-s5p/NRTI/L2__NO2___/2026/12/20/catalog.json", "size": 1},
    ]
    ds = tp.index_day("NRTI", "NO2___", pd.Timestamp("2026-12-20"), entries=entries)
    assert ds.sizes["time"] == 3 and ds["size_bytes"].dtype == "int64"
    assert ds["created"].values[:2].tolist() == sorted(ds["created"].values[:2].tolist())
    assert ds.attrs["stream"] == "NRTI" and ds.attrs["product"] == "L2__NO2___"
    marked = tp.mark_latest(ds)
    assert marked["is_latest"].values.tolist() == [False, True, True]
    assert marked["superseded_by"].values[0].endswith("20261221T020000.nc")
    assert marked["superseded_by"].values[1] == ""
    with pytest.raises(ValueError):
        tp.index_day("NRTI", "NO2___", pd.Timestamp("2026-12-20"), entries=[])


def test_a_version_behind_later_days_is_kept_as_a_full_row(local_config):
    import zarr

    repo = local_config.icechunk_repo("test/tropomi_late.icechunk")
    settled = pd.Timestamp("2027-01-10")
    day1, day2 = pd.Timestamp("2026-12-20"), pd.Timestamp("2026-12-21")
    first = entry("20261220T000310", "20261220T000810")
    later_day = {
        "name": STEM.format("20261221T000310", "20261221T000810", "20261221T010536").replace(
            "2026/12/20", "2026/12/21"
        ),
        "size": 9,
    }
    assert tp.append_day(repo, "NRTI", "NO2___", day1, entries=[first], now=settled) == 1
    assert tp.append_day(repo, "NRTI", "NO2___", day2, entries=[later_day], now=settled) == 1
    reprocessed = entry("20261220T000310", "20261220T000810", created="20261225T000000")
    assert (
        tp.append_day(repo, "NRTI", "NO2___", day1, entries=[first, reprocessed], now=settled) == 0
    )
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    late = root.attrs["late_versions"]
    assert [r["key"] for r in late] == [reprocessed["name"]]
    assert late[0]["size_bytes"] == 66_000_000 and late[0]["created"].startswith("2026-12-25")
    assert (
        tp.append_day(repo, "NRTI", "NO2___", day1, entries=[first, reprocessed], now=settled) == 0
    )
    assert (
        len(zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["late_versions"])
        == 1
    )
    assert root["time"].shape == (2,)


def test_list_day_filters_files_and_tolerates_a_missing_folder():
    class FS:
        def ls(self, folder, detail=False):
            if folder.endswith("2026/12/21"):
                raise FileNotFoundError(folder)
            return [
                {"name": folder + "/a.nc", "size": 1},
                {"name": folder + "/catalog.json", "size": 2},
            ]

    assert [e["name"] for e in tp.list_day("NRTI", "NO2___", pd.Timestamp("2026-12-20"), FS())] == [
        "meeo-s5p/NRTI/L2__NO2___/2026/12/20/a.nc"
    ]
    assert tp.list_day("NRTI", "NO2___", pd.Timestamp("2026-12-21"), FS()) == []


def test_partial_and_empty_days_are_ledgered(local_config):
    repo = local_config.icechunk_repo("test/tropomi_index.icechunk")
    day, live = pd.Timestamp("2026-12-20"), pd.Timestamp("2026-12-20 12:00")
    a, b = entry("20261220T000310", "20261220T000810"), entry("20261220T001310", "20261220T001810")
    assert tp.append_day(repo, "NRTI", "NO2___", day, entries=[a], now=live) == 1
    assert tp.append_day(repo, "NRTI", "NO2___", day, entries=[a, b], now=live) == 1
    assert (
        tp.append_day(repo, "NRTI", "NO2___", day, entries=[a, b], now=pd.Timestamp("2026-12-30"))
        == 0
    )
    assert read_ledger(repo)["2026-12-20"]["rows"] == 2
    assert (
        tp.append_day(
            repo,
            "NRTI",
            "NO2___",
            pd.Timestamp("2026-12-21"),
            entries=[],
            now=pd.Timestamp("2026-12-30"),
        )
        == 0
    )
    assert read_ledger(repo)["2026-12-21"]["complete"] is True
    assert tp.store_prefix("NRTI", "NO2___") == "bkr/polar/tropomi_nrti_no2_index.icechunk"


def test_read_crops_a_granule(tmp_path, monkeypatch):
    lat, lon = np.meshgrid(np.linspace(0, 9, 10), np.linspace(0, 19, 20), indexing="ij")
    path = tmp_path / "g.nc"
    ds = xr.Dataset(
        {
            "no2": (("time", "scanline", "ground_pixel"), (lat + lon)[None]),
            "latitude": (("time", "scanline", "ground_pixel"), lat[None]),
            "longitude": (("time", "scanline", "ground_pixel"), lon[None]),
        }
    )
    ds.to_netcdf(path, engine="h5netcdf", group="PRODUCT")

    class FS:
        def open(self, key, mode, block_size=0):
            return open(path, "rb")

    out = tp.read("meeo-s5p/x.nc", bbox=(5, 2, 8, 4), variables=["no2"], fs=FS())
    assert out.sizes["scanline"] == 3 and out.sizes["ground_pixel"] == 4
    assert float(out["no2"].min()) == 7.0 and out.attrs["source_key"] == "meeo-s5p/x.nc"


def test_read_keeps_source_dtypes_and_fill_values_and_defaults_to_anonymous_s3(
    tmp_path, monkeypatch
):
    path = tmp_path / "g.nc"
    ds = xr.Dataset(
        {
            "qa_value": (
                ("time", "scanline", "ground_pixel"),
                np.array([[[0, 100], [50, 255]]], "uint8"),
            ),
            "no2": (
                ("time", "scanline", "ground_pixel"),
                np.array([[[1.0, 9.96921e36], [2.0, 3.0]]], "float32"),
            ),
        }
    )
    ds["no2"].attrs["_FillValue"] = np.float32(9.96921e36)
    ds["qa_value"].attrs["_FillValue"] = np.uint8(255)
    ds["delta_time"] = (("time", "scanline"), np.array([[0, 1000]], "timedelta64[ms]"))
    ds.to_netcdf(path, engine="h5netcdf", group="PRODUCT")
    seen = {}

    class FS:
        def __init__(self, **kwargs):
            seen.update(kwargs)

        def open(self, key, mode, block_size=0):
            return open(path, "rb")

    import s3fs

    monkeypatch.setattr(s3fs, "S3FileSystem", FS)
    out = tp.read("meeo-s5p/x.nc")
    assert seen == {"anon": True}
    assert out["qa_value"].dtype == "uint8" and int(out["qa_value"].max()) == 255
    assert out["no2"].dtype == "float32" and float(out["no2"].max()) == pytest.approx(9.96921e36)
    assert not np.isnan(out["no2"].values).any()

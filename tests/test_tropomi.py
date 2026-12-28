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


def test_index_sorted_newest_reprocessing_kept():
    entries = [
        entry("20261220T001310", "20261220T001810"),
        entry("20261220T000310", "20261220T000810", created="20261220T010000"),
        entry("20261220T000310", "20261220T000810", created="20261221T020000"),
        {"name": "meeo-s5p/NRTI/L2__NO2___/2026/12/20/catalog.json", "size": 1},
    ]
    ds = tp.index_day("NRTI", "NO2___", pd.Timestamp("2026-12-20"), entries=entries)
    assert ds.sizes["time"] == 2
    assert ds["time"].values[0] == np.datetime64("2026-12-20T00:03:10")
    assert ds["end_time"].values[0] == np.datetime64("2026-12-20T00:08:10")
    assert ds["key"].values[0].endswith("20261221T020000.nc") and ds["orbit"].values[0] == 47593
    with pytest.raises(ValueError):
        tp.index_day("NRTI", "NO2___", pd.Timestamp("2026-12-20"), entries=[])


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

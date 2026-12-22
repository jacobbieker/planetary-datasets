from __future__ import annotations

import pathlib
import shutil

import numpy as np
import pandas as pd
import xarray as xr
from helpers import read_store

from planetary_datasets.providers import esa_cci_sea_ice_thickness as mod
from planetary_datasets.providers.esa_cci_sea_ice_thickness import PROVIDERS


def _month_file(path):
    n = 4
    ds = xr.Dataset(
        {
            "sea_ice_thickness": (("time", "yc", "xc"), np.full((1, n, n), 1.5, "float32")),
            "quality_flag": (("time", "yc", "xc"), np.zeros((1, n, n), "int8")),
            "time_bnds": (("time", "nv"), np.zeros((1, 2))),
        },
        coords={
            "time": [pd.Timestamp("2023-01-16")],
            "yc": np.arange(n) * 25.0,
            "xc": np.arange(n) * 25.0,
            "lat": (("yc", "xc"), np.full((n, n), 80.0)),
            "lon": (("yc", "xc"), np.full((n, n), 10.0)),
        },
    )
    ds.to_netcdf(path)


def test_providers_cover_missions():
    assert set(PROVIDERS) == set(mod.SPANS)
    assert PROVIDERS[("ers2", "NH")].store_prefix == "bkr/obs/esa_cci_sit_ers2_nh.icechunk"
    assert len(PROVIDERS[("envisat", "SH")]().months()) == 114


def test_run_partition_times_at_month_start(local_config, tmp_path, monkeypatch):
    src = tmp_path / "f.nc"
    _month_file(src)

    class P(PROVIDERS[("cryosat2", "NH")]):
        def _year_files(self, year):
            return {"202301": "f.nc"}

    def fake(url, dest):
        dest = pathlib.Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(src, dest)
        return dest

    monkeypatch.setattr(mod, "download_one", fake)
    p = P()
    assert p.run_partition(pd.Timestamp("2023-01-01"))
    assert not p.run_partition(pd.Timestamp("2023-02-01"))
    ds = read_store(p)
    assert pd.Timestamp(ds.time.values[0]) == pd.Timestamp("2023-01-01")
    assert "sea_ice_thickness" in ds and "time_bnds" not in ds
    assert not p.run_partition(pd.Timestamp("2023-01-01"))

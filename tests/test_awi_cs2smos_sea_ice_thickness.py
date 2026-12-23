from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import xarray as xr
from helpers import read_store

from planetary_datasets.providers import awi_cs2smos_sea_ice_thickness as mod
from planetary_datasets.providers.awi_cs2smos_sea_ice_thickness import PROVIDERS

NAME = "W_XX-ESA,SMOS_CS2_S3A_S3B,NH_12P5KM_EASE2_20240102_20240108_r_v300_01_l4sit.nc"


def _file(path):
    n = 4
    f = lambda v, dt: (("time", "yc", "xc"), np.full((1, n, n), v, dt))  # noqa: E731
    ds = xr.Dataset(
        {
            "sea_ice_thickness": f(1.5, "float64"),
            "sea_ice_thickness_uncertainty": f(0.3, "float64"),
            "sea_ice_concentration": f(95.0, "float64"),
            "status_flag": f(0, "int32"),
            "quality_flag": f(1, "int32"),
            "density_of_ocean": (("yc", "xc"), np.ones((n, n), "float32")),
            "Lambert_Azimuthal_Equal_Area": ((), 0, {"proj4_str": "+proj=laea"}),
        },
        coords={
            "time": [pd.Timestamp("2024-01-05T12:00")],
            "yc": np.arange(n) * 12.5,
            "xc": np.arange(n) * 12.5,
            "lat": (("yc", "xc"), np.full((n, n), 80.0)),
            "lon": (("yc", "xc"), np.full((n, n), 10.0)),
        },
    )
    ds.to_netcdf(path)


def test_file_regex_prefers_reprocessed():
    p = mod.AwiCs2SmosProvider()
    assert mod.FILE_RE.search(NAME).group(1) == "20240102"
    assert PROVIDERS["sh"].store_prefix == "bkr/obs/awi_cs2smos_sit_sh.icechunk"
    assert p.centres("2024-01-01", "2024-01-10")[0] == pd.Timestamp("2024-01-04")


def test_run_partition_times_at_centre_day(local_config, tmp_path, monkeypatch):
    src = tmp_path / "f.nc"
    _file(src)

    class P(mod.AwiCs2SmosProvider):
        def _month_files(self, year, month):
            return {"20240102": NAME} if (year, month) == (2024, 1) else {}

        def fetch(self, it, temp_dir=None, **kwargs):
            if self._find(it) is None:
                return []
            dest = pathlib.Path(temp_dir) / NAME
            dest.write_bytes(src.read_bytes())
            return [str(dest)]

    p = P()
    assert p.run_partition(pd.Timestamp("2024-01-05"))
    assert not p.run_partition(pd.Timestamp("2024-01-06"))
    ds = read_store(p)
    assert pd.Timestamp(ds.time.values[0]) == pd.Timestamp("2024-01-05")
    assert ds["sea_ice_thickness"].dtype == np.float32
    assert "density_of_ocean" not in ds
    assert "snapshot_date" in ds.attrs and "Ricker" in ds.attrs["attribution"]


def test_find_looks_in_the_centre_month_directory():
    """A window starting in one month but centred in the next is filed under the next."""

    class P(mod.AwiCs2SmosProvider):
        def _month_files(self, year, month):
            return {"20241029": NAME} if (year, month) == (2024, 11) else {}

    found = P()._find(pd.Timestamp("2024-11-01"))
    assert found is not None and found[0].endswith(f"/2024/11/{NAME}")

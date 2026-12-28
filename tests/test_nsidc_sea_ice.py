from __future__ import annotations

import numpy as np
import pandas as pd
import xarray as xr
from helpers import read_store

from planetary_datasets.providers import nsidc_sea_ice as mod
from planetary_datasets.providers.nsidc_sea_ice import (
    NsidcSeaIceProvider,
    NsidcSeaIceSouthProvider,
)

Y, X = 4, 3


def _write_daily(path, day, value):
    conc = np.full((1, Y, X), value, dtype="float64")
    conc[0, 0, 0] = np.nan
    ds = xr.Dataset(
        {
            "cdr_seaice_conc": (("time", "y", "x"), conc),
            "cdr_seaice_conc_stdev": (("time", "y", "x"), np.full((1, Y, X), 0.1, "float32")),
            "cdr_seaice_conc_qa_flag": (("time", "y", "x"), np.ones((1, Y, X), "uint8")),
        },
        coords={"time": [pd.Timestamp(day)], "y": np.arange(Y) * 25e3, "x": np.arange(X) * 25e3},
    )
    ds.to_netcdf(path)


def _anc():
    return xr.Dataset(
        {
            "latitude": (("y", "x"), np.linspace(60, 90, Y * X).reshape(Y, X)),
            "longitude": (("y", "x"), np.linspace(-180, 180, Y * X).reshape(Y, X)),
        }
    )


def test_name_regex():
    assert mod._NAME.match("sic_psn25_20260102_am2_v06r00.nc")
    assert mod._NAME.match("sic_pss25_20260917_am2_icdr_v04r00.nc")
    assert not mod._NAME.match("sic_psn25_20260101-20261215_v06r00.nc")


def test_to_dataset_flags_nrt(tmp_path):
    _write_daily(tmp_path / "sic_psn25_20260101_am2_v06r00.nc", "2026-01-01", 0.5)
    _write_daily(tmp_path / "sic_psn25_20261220_am2_icdr_v04r00.nc", "2026-12-20", 0.7)
    files = sorted(str(p) for p in tmp_path.glob("*.nc"))
    ds = NsidcSeaIceProvider().to_dataset(files, _anc())
    assert ds.is_nrt.values.tolist() == [0, 1]
    assert ds.sea_ice_concentration.dtype == np.float32
    assert ds.latitude.dims == ("y", "x")
    assert "No constraints" in ds.attrs["license"]


def test_run_partition_prefers_cdr_then_nrt(local_config, tmp_path, monkeypatch):
    src = tmp_path / "src"
    src.mkdir()
    _write_daily(src / "sic_psn25_20260101_am2_v06r00.nc", "2026-01-01", 0.5)
    _write_daily(src / "sic_psn25_20261220_am2_icdr_v04r00.nc", "2026-12-20", 0.7)
    urls = {
        "20260101": ("sic_psn25_20260101_am2_v06r00.nc", False),
        "20261220": ("sic_psn25_20261220_am2_icdr_v04r00.nc", True),
    }

    class P(NsidcSeaIceProvider):
        def url_for(self, it):
            hit = urls.get(f"{it:%Y%m%d}")
            return (str(src / hit[0]), hit[1]) if hit else None

        def ancillary(self, temp_dir):
            return _anc()

    monkeypatch.setattr(mod, "download_one", lambda url, dest: _copy(url, dest))
    p = P()
    assert p.run_partition(pd.Timestamp("2026-01-01"))
    assert p.run_partition(pd.Timestamp("2026-12-20"))
    assert not p.run_partition(pd.Timestamp("2026-06-01"))
    ds = read_store(p).sortby("time")
    assert ds.is_nrt.values.tolist() == [0, 1]
    assert ds.sizes == {"time": 2, "y": Y, "x": X}
    assert not p.run_partition(pd.Timestamp("2026-01-01"))


def _copy(url, dest):
    import pathlib
    import shutil

    dest = pathlib.Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(url, dest)
    return dest


def test_south_store_prefix():
    assert NsidcSeaIceSouthProvider.store_prefix.endswith("_sh.icechunk")
    assert NsidcSeaIceSouthProvider().tag == "pss25"

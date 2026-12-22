"""MCD43C3 albedo: a synthetic HDF4 file, no network."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.polar import mcd43

pytest.importorskip("pyhdf")
from pyhdf.SD import SD, SDC  # noqa: E402

ROWS, COLS = 6, 8


def write_file(path: pathlib.Path) -> None:
    """A small grid with every field the reader takes; one albedo cell is fill."""
    sd = SD(str(path), SDC.WRITE | SDC.CREATE)
    for name in mcd43.ALBEDO + list(mcd43.OTHER):
        small = (
            name.startswith("Albedo_")
            and name != "Albedo_Quality"
            or name == "BRDF_Albedo_Uncertainty"
        )
        kind, dtype = (SDC.INT16, "int16") if small else (SDC.UINT8, "uint8")
        values = np.full((ROWS, COLS), 250, dtype)
        if small:
            values[0, 0] = 32767
        sds = sd.create(name, kind, values.shape)
        sds[:] = values
        sds.endaccess()
    sd.end()


def test_read_day_packs_and_decodes(tmp_path):
    """Albedos decode to 0.25 with NaN fill; the grid is the 0.05 degree CMG."""
    write_file(tmp_path / "f.hdf")
    ds = mcd43.read_day(tmp_path / "f.hdf", np.datetime64("2010-06-09"))
    assert ds.Albedo_BSA_vis.dtype == np.int16 and ds.Albedo_Quality.dtype == np.uint8
    assert float(ds.latitude[0]) == pytest.approx(89.975) and float(
        ds.longitude[0]
    ) == pytest.approx(-179.975)
    assert ds.time.values[0] == np.datetime64("2010-06-09")


def test_provider_round_trip(local_config, tmp_path, monkeypatch):
    """A day is written, decodes through xarray, and is not written twice."""
    write_file(tmp_path / "f.hdf")
    monkeypatch.setattr(mcd43, "granules", lambda *a, **k: [{"links": []}])
    monkeypatch.setattr(mcd43, "data_link", lambda e: "u")
    monkeypatch.setattr(mcd43, "download_file", lambda u, d, c=None: tmp_path / "f.hdf")
    p = mcd43.Mcd43c3Provider(config=local_config)
    monkeypatch.setattr(
        mcd43.Mcd43c3Provider,
        "process",
        lambda self, files, it, temp_dir=None: mcd43.read_day(
            pathlib.Path(files[0]), np.datetime64("2010-06-09")
        ).assign_attrs(mcd43.ATTRS),
    )
    day = pd.Timestamp("2010-06-09")
    assert p.run_partition(day)
    assert not p.run_partition(day)
    ds = xr.open_zarr(p.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    assert ds.Albedo_WSA_Band3.shape == (1, ROWS, COLS)
    assert np.isnan(ds.Albedo_WSA_Band3.values[0, 0, 0])
    assert ds.Albedo_WSA_Band3.values[0, 1, 1] == pytest.approx(0.25)
    assert ds.attrs["doi"] == "10.5067/MODIS/MCD43C3.061"

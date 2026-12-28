"""MCD43C3 albedo references: a synthetic HDF4 file, no network."""

from __future__ import annotations

import pathlib
import shutil

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.polar import mcd43

pytest.importorskip("pyhdf")
from pyhdf.SD import SD, SDC  # noqa: E402

ROWS, COLS = 6, 8
URL = (
    "https://data.lpdaac.earthdatacloud.nasa.gov/lp-prod-protected/MCD43C3.061/"
    "MCD43C3.A2010160.061.2021162163724/MCD43C3.A2010160.061.2021162163724.hdf"
)
ENTRY = {"title": "MCD43C3.A2010160.061.2021162163724", "links": [{"href": URL}]}


#: Distinct source fill values, so a fill that is lost or replaced shows up.
FILLS = {
    name: 32700 + i
    for i, name in enumerate([*mcd43.ALBEDO, "BRDF_Albedo_Uncertainty"])
}


def write_file(path: pathlib.Path) -> None:
    """A small deflate-compressed grid with every field the provider takes."""
    sd = SD(str(path), SDC.WRITE | SDC.CREATE)
    for name in mcd43.ALBEDO + list(mcd43.OTHER):
        small = (
            name.startswith("Albedo_")
            and name != "Albedo_Quality"
            or name == "BRDF_Albedo_Uncertainty"
        )
        kind, dtype = (SDC.INT16, "int16") if small else (SDC.UINT8, "uint8")
        sds = sd.create(name, kind, (ROWS, COLS))
        sds.setcompress(SDC.COMP_DEFLATE, 6)
        sds.setfillvalue(FILLS[name] if small else 255)
        sds[:] = np.full((ROWS, COLS), 250, dtype)
        sds.endaccess()
    sd.end()


def test_granule_day_is_the_name_day():
    """The partition day is the granule's name (the centre of its 16-day window)."""
    assert mcd43.granule_day(ENTRY) == np.datetime64("2010-06-09", "ns")


def test_list_granules_keeps_the_named_one(local_config, monkeypatch):
    """CMR lists the window's neighbours too; only the granule named for the day is kept."""
    asked = []
    other = {"title": "MCD43C3.A2010161.061.2021162212832", "links": []}

    def fake(short_name, version, start, end, *args):
        asked.append((start, end))
        return [ENTRY, other]

    monkeypatch.setattr(mcd43, "granules", fake)
    p = mcd43.Mcd43c3Provider(config=local_config)
    assert p.list_granules(pd.Timestamp("2010-06-09")) == [ENTRY]
    assert asked == [(pd.Timestamp("2010-06-01"), pd.Timestamp("2010-06-10"))]


def test_open_granule_references_decode_attrs(local_config, tmp_path):
    """A time step on latitude x longitude: albedos scaled with fill, flags as published."""
    write_file(tmp_path / "f.hdf")
    p = mcd43.Mcd43c3Provider(config=local_config)
    ds = p.open_granule(tmp_path / "f.hdf", ENTRY)
    assert ds.Albedo_BSA_vis.dims == ("time", "latitude", "longitude")
    assert ds.Albedo_BSA_vis.shape == (1, ROWS, COLS)
    assert ds.Albedo_BSA_vis.attrs["scale_factor"] == 0.001
    assert ds.Albedo_BSA_vis.attrs["_FillValue"] == FILLS["Albedo_BSA_vis"]
    assert "scale_factor" not in ds.Albedo_Quality.attrs
    assert ds.time.values[0] == np.datetime64("2010-06-09")
    assert float(ds.latitude[0]) == pytest.approx(89.975)
    assert float(ds.longitude[0]) == pytest.approx(-179.975)
    assert ds.latitude.dtype == "float64" and ds.longitude.dtype == "float64"


def test_every_source_fill_is_kept(local_config, tmp_path):
    """Each variable keeps the _FillValue the HDF declares; nothing is dropped or replaced."""
    write_file(tmp_path / "f.hdf")
    ds = mcd43.Mcd43c3Provider(config=local_config).open_granule(tmp_path / "f.hdf", ENTRY)
    for name in [*mcd43.ALBEDO, *mcd43.OTHER]:
        small = name in FILLS
        assert ds[name].attrs["_FillValue"] == (FILLS[name] if small else 255), name


def test_provider_writes_references(local_config, tmp_path, monkeypatch):
    """A day is written as chunk references to LP DAAC's bucket and not written twice."""
    write_file(tmp_path / "f.hdf")

    def fetcher(url: str, directory: pathlib.Path) -> pathlib.Path:
        dest = directory / url.rsplit("/", 1)[1]
        shutil.copy(tmp_path / "f.hdf", dest)
        return dest

    p = mcd43.Mcd43c3Provider(config=local_config, fetcher=fetcher)
    monkeypatch.setattr(p, "list_granules", lambda day: [ENTRY])
    day = pd.Timestamp("2010-06-09")
    assert p.run_partition(day)
    assert not p.run_partition(day)
    assert list(p.stored_times()) == [np.datetime64("2010-06-09", "ns")]

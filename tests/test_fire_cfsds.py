"""CFSDS per-fire day-of-burning rasters onto one Canada-wide burn-date grid."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import rasterio
from rasterio.transform import from_origin

from planetary_datasets.fire import store
from planetary_datasets.providers.fire import cfsds

#: 2 x 3 chunks of 4 x 4 cells on the CFSDS lattice.
GRID = cfsds.Grid(x0=-2_249_970.0, y0=9_399_960.0, nx=12, ny=8, chunk=4)
NODATA = 4294967295


def fire_tif(path, row, col, doy):
    """A CFSDS-style raster whose top-left cell is ``row``/``col`` of :data:`GRID`."""
    doy = np.asarray(doy, dtype="uint32")
    transform = from_origin(GRID.x0 + col * 90, GRID.y0 - row * 90, 90, 90)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=doy.shape[0],
        width=doy.shape[1],
        count=1,
        dtype="uint32",
        nodata=NODATA,
        crs=cfsds.LCC,
        transform=transform,
    ) as dst:
        dst.write(doy, 1)
    return path


def test_a_fire_across_chunk_edges_lands_on_its_cells(tmp_path):
    # 3 x 3 fire from row 3, col 3: it touches four chunks; one corner did not burn.
    doy = np.full((3, 3), 200, dtype="uint32")
    doy[0, 0] = NODATA
    doy[2, 2] = 202
    fire = cfsds.read_fire(fire_tif(tmp_path / "2021_17_krig.tif", 3, 3, doy), GRID)
    assert (fire.number, fire.row, fire.col) == (17, 3, 3)
    chunks = cfsds.chunk_arrays([fire], 2021, GRID)
    assert set(chunks) == {(0, 1), (1, 0), (1, 1)}  # the (0, 0) part is the unburned corner
    days = chunks[(1, 1)]["burn_time"][1, 1]
    assert cfsds.EPOCH + pd.Timedelta(days=int(days)) == pd.Timestamp("2021-07-21")  # DOY 202
    assert chunks[(1, 1)]["src_fire_number"][1, 1] == 17
    assert chunks[(0, 1)]["burn_status"][3, 0] == 1 and chunks[(0, 1)]["burn_status"][3, 1] == 1
    assert (chunks[(1, 0)]["burn_status"][:, :3] == -1).all()


def test_overlapping_fires_are_refused(tmp_path):
    a = cfsds.read_fire(fire_tif(tmp_path / "2021_1_krig.tif", 0, 0, [[150, 150]]), GRID)
    b = cfsds.read_fire(fire_tif(tmp_path / "2021_2_krig.tif", 0, 1, [[160]]), GRID)
    with pytest.raises(ValueError, match="overlaps"):
        cfsds.chunk_arrays([a, b], 2021, GRID)


def test_off_lattice_rasters_are_refused(tmp_path):
    path = fire_tif(tmp_path / "2021_3_krig.tif", 0, 0, [[150]])
    with rasterio.open(path, "r+") as dst:
        dst.transform = from_origin(GRID.x0 + 45, GRID.y0, 90, 90)
    with pytest.raises(ValueError, match="lattice"):
        cfsds.read_fire(path, GRID)


def test_years_append_and_decode_as_dates(local_config, tmp_path):
    repo = store.repo("burn_date", cfsds.SOURCE, local_config)
    fire = cfsds.read_fire(fire_tif(tmp_path / "2003_5_krig.tif", 5, 9, [[100, 101]]), GRID)
    assert cfsds.write_year(repo, 2003, [fire], GRID)
    other = cfsds.read_fire(fire_tif(tmp_path / "2004_6_krig.tif", 0, 0, [[300]]), GRID)
    assert cfsds.write_year(repo, 2004, [other], GRID)
    assert not cfsds.write_year(repo, 2004, [other], GRID)
    ds = store.open_layer(repo).load()
    assert ds.sizes == {"time": 2, "y": 8, "x": 12}
    assert list(ds["time"].values) == [np.datetime64("2003-01-01"), np.datetime64("2004-01-01")]
    assert ds["burn_time"].values[0, 5, 10] == np.datetime64("2003-04-11")  # DOY 101
    assert ds["burn_time"].values[1, 0, 0] == np.datetime64("2004-10-26")  # leap-year DOY 300
    assert np.isnat(ds["burn_time"].values[0, 0, 0])
    assert ds["burn_status"].values[0, 0, 0] == -1 and ds["src_fire_number"].values[0, 5, 9] == 5
    assert store.written(repo) == {"2003", "2004"}
    assert ds["x"].values[0] == GRID.x0 + 45 and ds["y"].values[0] == GRID.y0 - 45

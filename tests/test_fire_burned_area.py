"""MCD64A1/VNP64A1 monthly burned area into the shared burn-date layout."""

from __future__ import annotations

import dataclasses
import shutil

import numpy as np
import pandas as pd

from planetary_datasets.fire import scoring, store
from planetary_datasets.providers.fire import burned_area

#: 3 x 2 tiles of 4 x 4 cells, each tile 10 degrees of the sphere wide.
GRID = burned_area.TileGrid(nh=3, nv=2, px=4, tile_m=1111950.5197665233)


def test_day_codes_land_in_the_nearest_year():
    days = burned_area.doy_to_days(np.array([365, 1, 31, 0, -1, -2]), pd.Timestamp("2021-01-01"))
    as_dates = burned_area.EPOCH + pd.to_timedelta(days[:3], unit="D")
    assert list(as_dates) == [pd.Timestamp(d) for d in ("2020-12-30", "2021-01-01", "2021-01-31")]
    assert (days[3:] == burned_area.DATE_FILL).all()
    dec = burned_area.doy_to_days(np.array([2, 336]), pd.Timestamp("2020-12-01"))
    assert list(burned_area.EPOCH + pd.to_timedelta(dec, unit="D")) == [
        pd.Timestamp("2021-01-02"),
        pd.Timestamp("2020-12-01"),
    ]


def tile(burn_day: int, water: bool = False):
    burn = np.zeros((4, 4), dtype="int16")
    burn[0, 0] = burn_day
    burn[3, 3] = burned_area.WATER if water else burned_area.UNMAPPED
    return lambda: {
        "Burn_Date": burn,
        "Burn_Date_Uncertainty": np.full((4, 4), 2, dtype="uint8"),
        "QA": np.full((4, 4), 3, dtype="uint8"),
    }


def test_months_append_and_decode_as_dates(local_config):
    repo = store.repo("burn_date", burned_area.MCD64A1.source, local_config)
    july, aug = pd.Timestamp("2021-07-01"), pd.Timestamp("2021-08-01")
    assert burned_area.write_month(repo, july, {(1, 0): tile(190)}, grid=GRID, workers=2)
    assert burned_area.write_month(repo, aug, {(1, 0): tile(220, water=True)}, grid=GRID)
    assert not burned_area.write_month(repo, aug, {(1, 0): tile(220)}, grid=GRID)
    ds = store.open_layer(repo)
    assert ds.sizes == {"time": 2, "y": 8, "x": 12}
    assert list(ds["time"].values) == [july.to_datetime64(), aug.to_datetime64()]
    burn = ds["burn_time"]
    assert burn.dtype.kind == "M"
    assert burn.values[0, 0, 4] == np.datetime64("2021-07-09")
    assert burn.values[1, 0, 4] == np.datetime64("2021-08-08")
    assert np.isnat(burn.values).sum() == 2 * 8 * 12 - 2
    status = ds["burn_status"].values
    assert status[0, 0, 4] == 1 and status[0, 1, 4] == 0 and status[0, 3, 7] == -1
    assert status[1, 3, 7] == -2 and status[0, 0, 0] == -1, "an absent tile is unmapped"
    unc = ds["burn_time_uncertainty"].values
    assert unc[0, 0, 4] == 2 and np.isnan(unc[0, 1, 4]), "only burned cells have one"
    assert burned_area.written(repo) == {"2021-07", "2021-08"}
    assert "+proj=sinu" in ds["crs"].attrs["crs_wkt"] or "Sinusoidal" in ds["crs"].attrs["crs_wkt"]

    # Scored on a lon/lat grid, the July burn lands in the tile's first cell.
    first = burn.min("time")
    lat = np.arange(19.75, 0, -0.5)
    lon = np.arange(-9.75, 0, 0.5)
    arrival = scoring.arrival_from_burn_dates(first, scoring.Grid.from_coords(lat, lon))
    hit = np.argwhere(~np.isnat(arrival))
    assert len(hit) >= 1 and (arrival[~np.isnat(arrival)] == np.datetime64("2021-07-09")).all()
    # The cell spans 7.5-10 N and about 5.1-2.5 W; min resampling also takes the cells
    # it only touches.
    assert {lat[i] for i, _ in hit} <= set(np.arange(7.75, 10.5, 0.5))
    assert {lon[j] for _, j in hit} <= set(np.arange(-5.25, -2.5, 0.5))


def test_only_complete_months_are_copied(local_config, monkeypatch):
    product = dataclasses.replace(burned_area.MCD64A1, tiles=2)
    items = {
        pd.Timestamp("2000-11-01"): {(0, 0): None, (1, 0): None},
        pd.Timestamp("2000-12-01"): {(0, 0): None},
        pd.Timestamp("2001-01-01"): {(0, 0): None, (1, 0): None},
    }
    monkeypatch.setattr(burned_area, "listed", lambda product, start, end: items)
    copied = []
    monkeypatch.setattr(
        burned_area,
        "write_month",
        lambda repo, month, readers, product: copied.append(month) or True,
    )
    assert burned_area.run(local_config, now=pd.Timestamp("2001-02-15"), product=product) == 2
    assert copied == [pd.Timestamp("2000-11-01"), pd.Timestamp("2001-01-01")]


def test_vnp64a1_tiles_are_listed_from_cmr_by_month(monkeypatch):
    entries = [
        {
            "title": "VNP64A1.A2012061.h07v07.002.2024040132044",
            "time_start": "2012-03-01T00:00:00.000Z",
        },
        {
            "title": "VNP64A1.A2012092.h23v08.002.2024040132117",
            "time_start": "2012-04-01T00:00:00.000Z",
        },
    ]
    for e in entries:
        e["links"] = [{"href": f"s3://lp-prod-protected/VNP64A1.002/{e['title']}/{e['title']}.hdf"}]
    asked = []
    monkeypatch.setattr(
        burned_area.earthdata, "granules", lambda *a: asked.append(a) or iter(entries)
    )
    start, end = pd.Timestamp("2012-03-01"), pd.Timestamp("2012-04-01")
    months = burned_area.listed(burned_area.PRODUCTS["vnp64a1"], start, end)
    assert asked == [("VNP64A1", "002", start, pd.Timestamp("2012-05-01"))]
    assert months[start] == {(7, 7): entries[0]["links"][0]["href"]}
    assert list(months[end]) == [(23, 8)]


def test_a_vnp64a1_tile_reads_as_the_mcd64a1_layers(tmp_path):
    """VNP64A1 names its layers with spaces and stores them big-endian."""
    import netCDF4

    path = tmp_path / "VNP64A1.A2021182.h01v00.002.1.hdf"
    with netCDF4.Dataset(path, "w") as nc:
        nc.createDimension("YDim", 4)
        nc.createDimension("XDim", 4)
        burn = nc.createVariable("Burn Date", ">i2", ("YDim", "XDim"), endian="big")
        burn[:] = tile(190)()["Burn_Date"]
        for name in ("Burn Date Uncertainty", "QA"):
            nc.createVariable(name, "u1", ("YDim", "XDim"))[:] = np.full((4, 4), 3)

    class Filesystem:
        def get_file(self, url, local):
            shutil.copy(path, local)

    class S3:
        def filesystem(self):
            return Filesystem()

    read = burned_area._read_hdf(f"s3://bucket/{path.name}", S3())
    assert set(read) == set(burned_area.ASSETS)
    assert read["Burn_Date"].dtype == np.dtype("int16") and read["Burn_Date"].dtype.isnative
    np.testing.assert_array_equal(read["Burn_Date"], tile(190)()["Burn_Date"])
    encoded = burned_area.encode_tile(read, pd.Timestamp("2021-07-01"))
    assert (encoded["burn_status"] == 1).sum() == (tile(190)()["Burn_Date"] >= 1).sum()

"""Global Fire Atlas day-of-burn seasons onto the MODIS burn-date grid."""

from __future__ import annotations

import zipfile

import numpy as np
import pandas as pd
import rasterio
from rasterio.transform import from_origin

from planetary_datasets.fire import store
from planetary_datasets.providers.fire import burned_area, gfa

GRID = burned_area.TileGrid(nh=3, nv=2, px=4, tile_m=1111950.5197665233)


def as_date(days) -> pd.Timestamp:
    return gfa.EPOCH + pd.to_timedelta(int(days), unit="D")


def test_a_season_across_new_year_decodes_into_both_years():
    # A June-to-May season labelled 2015: day 20 is in January 2016, day 200 in July 2015.
    days = gfa.decode(np.array([20, 200, 152, 151, 0]), 2015, 6)
    assert [as_date(d) for d in days[:4]] == [
        pd.Timestamp("2016-01-20"),
        pd.Timestamp("2015-07-19"),
        pd.Timestamp("2015-06-01"),  # first day of the season
        pd.Timestamp("2016-05-30"),  # day 151 of leap 2016, the season's last days
    ]
    assert days[4] == gfa.DATE_FILL
    # A calendar-year season keeps every day in its own year.
    assert as_date(gfa.decode(np.array([5]), 2015, 1)[0]) == pd.Timestamp("2015-01-05")


def test_the_start_month_is_where_matches_switch_years():
    votes = np.zeros((12, 2), dtype="int64")
    votes[5:, 0] = 100  # June-December confirmed in the first year
    votes[:5, 1] = 80  # January-May in the following one
    votes[2, 0] = 3  # a little noise
    assert gfa.best_start(votes) == 6
    # Without burns crossing New Year every start up to the first burn month ties; the
    # climatological guess decides.
    calendar = np.zeros((12, 2), dtype="int64")
    calendar[6:9, 0] = 50
    assert gfa.best_start(calendar) == 1
    assert gfa._best(gfa._scores(calendar), prefer=3) == 3
    assert gfa.fallback_start(np.array([12, 12, 12, 1, 11])) == 6


class FakeMcd:
    """MCD64A1 burn days: a June-May season, cell (0, 0) burning 2016-01-20."""

    def days(self, season, ys, xs):
        out = np.full((24, 4, 4), gfa.DATE_FILL, dtype="int16")
        out[12, :, :] = (pd.Timestamp("2016-01-20") - gfa.EPOCH).days
        out[6, :, :2] = (pd.Timestamp("2015-07-19") - gfa.EPOCH).days
        return out


def test_season_start_from_matching_cells(monkeypatch):
    monkeypatch.setattr(gfa, "MIN_VOTES", 1)
    doy = np.zeros((4, 4), dtype="int16")
    doy[:, 2:] = 20  # January, confirmed only in the following year
    doy[:, :2] = 200  # July, confirmed in the first year
    start = gfa.season_start_month({2015: doy}, FakeMcd(), slice(0, 4), slice(0, 4))
    assert 2 <= start <= 7  # any start between February and July splits them correctly
    assert gfa.season_start_month({2015: np.zeros((4, 4))}, FakeMcd(), None, None) is None


def test_seasons_append_on_the_modis_grid(local_config):
    repo = store.repo("burn_date", gfa.SOURCE, local_config)
    band = np.zeros((4, 12), dtype="int16")
    band[1, 5] = 20  # tile h1, in January of the following year
    speed = np.zeros((4, 12), dtype="float32")
    speed[1, 5] = 2.5
    direction = np.zeros((4, 12), dtype="int8")
    direction[1, 5] = 3
    layers = {"day_of_burn": band, "fire_line": band, "speed": speed, "direction": direction}
    starts = {(1, 1): 6, (2, 1): 1}
    assert gfa.write_season(repo, 2015, lambda layer, v: layers[layer], starts, GRID)
    empty = {k: np.zeros_like(a) for k, a in layers.items()}
    assert gfa.write_season(repo, 2016, lambda layer, v: empty[layer], starts, GRID)
    assert not gfa.write_season(repo, 2016, lambda layer, v: layers[layer], starts, GRID)
    ds = store.open_layer(repo).load()
    assert ds.sizes == {"time": 2, "y": 8, "x": 12}
    assert ds["burn_time"].values[0, 5, 5] == np.datetime64("2016-01-20")
    assert ds["burn_status"].values[0, 5, 5] == 1 and ds["burn_status"].values[1, 5, 5] == -1
    assert np.isnat(ds["burn_time"].values[1]).all()
    assert ds["src_fire_line_time"].values[0, 5, 5] == np.datetime64("2016-01-20")
    assert ds["src_speed"].values[0, 5, 5] == 2.5 and np.isnan(ds["src_speed"].values[0, 5, 4])
    assert ds["src_direction"].values[0, 5, 5] == 3 and ds["src_direction"].values[0, 5, 4] == 0
    assert ds["src_season_start_month"].values[5, 5] == 6
    assert ds["src_season_start_month"].values[5, 9] == 1
    assert ds["src_season_start_month"].values[0, 0] == 0
    assert store.written(repo) == {"2015", "2016"}


def test_rasters_read_a_row_of_tiles_below_the_top_offset(tmp_path):
    """The rasters start one tile row down; rows above them read as zeros."""
    width, height = 12, 4
    for layer, (name, dtype) in gfa.LAYERS.items():
        tif = tmp_path / f"GFA_v20260408_{layer}_2015.tif"
        top = GRID.nv / 2 * GRID.tile_m - 4 * GRID.cell_m
        with rasterio.open(
            tif,
            "w",
            driver="GTiff",
            width=width,
            height=height,
            count=1,
            dtype="float64" if layer == "speed" else "int32",
            nodata=0,
            transform=from_origin(-GRID.nh / 2 * GRID.tile_m, top, GRID.cell_m, GRID.cell_m),
        ) as dst:
            dst.write(np.arange(48).reshape(1, height, width))
        with zipfile.ZipFile(tmp_path / name, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.write(tif, f"gpfs/deep/path/{tif.name}")
        tif.unlink()
    rasters = gfa.Rasters(tmp_path, GRID, row_offset=4)
    assert rasters.seasons() == [2015]
    assert not rasters.band("day_of_burn", 2015, 0).any()
    row = rasters.band("speed", 2015, 1)
    assert row.dtype == np.float32 and row[2, 7] == 31
    assert (tmp_path / "extracted" / "direction" / "GFA_v20260408_direction_2015.tif").exists()
    assert gfa.Rasters(tmp_path, GRID, row_offset=4).band("direction", 2015, 1)[0, 1] == 1

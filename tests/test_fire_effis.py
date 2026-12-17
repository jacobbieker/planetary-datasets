"""EFFIS burnt areas into the shared fire layout."""

from __future__ import annotations

import datetime as dt

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
from shapely.geometry import box

from planetary_datasets.fire import schema
from planetary_datasets.providers.fire import agency, effis

NOW = dt.datetime(2026, 12, 14)


def layer(rows):
    return gpd.GeoDataFrame(
        {
            "id": [r[0] for r in rows],
            "FIREDATE": "2023-09-11 10:34:00",
            "FINALDATE": [r[1] for r in rows],
            "LASTUPDATE": "2023-09-22 08:46:18.391045",
            "COUNTRY": "PT",
            "PROVINCE": "Viseu Dão Lafões",
            "COMMUNE": "Cabril",
            "AREA_HA": [r[2] for r in rows],
            "CLASS": [r[3] for r in rows],
        },
        geometry=[box(-8, 40, -7.99 + 0.01 * i, 40.01) for i in range(len(rows))],
        crs=4326,
    )


def test_rows_map_times_kinds_and_versions():
    rows = effis.perimeter_rows(
        layer(
            [
                ("220714", "2023-09-13 09:05:00", "145", "FireSeason"),
                ("292202", "2026-12-13", "24", "7DAYS"),
                ("292202", "2026-12-13", "24", "FireSeason"),
            ]
        ),
        NOW,
    )
    assert rows["time"].iloc[0] == pd.Timestamp("2023-09-13 09:05")
    assert rows["time_start"].iloc[0] == pd.Timestamp("2023-09-11 10:34")
    assert rows["src_last_update"].iloc[0] == pd.Timestamp("2023-09-22 08:46:18.391045")
    assert list(rows["kind"]) == [1, 0, 1]
    assert np.allclose(rows["area_km2_reported"], [1.45, 0.24, 0.24])
    # The same fire moved to the season's archive is a new version.
    assert rows["src_version"].nunique() == 3
    ds = schema.perimeters_dataset(rows, [box(-8, 40, -7.99, 40.01)] * 3, "effis")
    assert (ds["method"].values == schema.METHODS["satellite_burned_area"]).all()


def test_a_download_without_shapes_is_refused():
    """A layer missing more than 1% of its shapes is refused, not ledgered."""
    shapes = np.array([box(0, 0, 1, 1)] * 200 + [None] * 3, dtype=object)
    with pytest.raises(agency.MissingShapes):
        agency.require_shapes(shapes, "effis")
    agency.require_shapes(shapes[:-1], "effis")  # 2 of 202 is within the limit
    agency.require_shapes(np.array([], dtype=object), "effis")

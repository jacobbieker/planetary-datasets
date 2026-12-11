"""FEDS perimeters and fronts into the shared fire layout."""

from __future__ import annotations

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
from shapely.geometry import LineString, box, mapping

from planetary_datasets.fire import geometry, schema, store
from planetary_datasets.providers.fire import feds


def test_overpass_time_is_the_local_solar_overpass_in_utc():
    times = feds.overpass_time(
        ["2026-07-18T00:00:00", "2026-07-18T12:00:00"], np.array([-120.0, 0.0])
    )
    # 01:30 local solar at 120 W is 09:30 UTC; 13:30 at 0 E is 13:30 UTC.
    assert times[0] == np.datetime64("2026-07-18T09:30")
    assert times[1] == np.datetime64("2026-07-18T13:30")


def nrt_frame(rows):
    return gpd.GeoDataFrame(
        {
            "t": [r[0] for r in rows],
            "primarykey": [f"CONUS|{r[1]}.0|{r[2]}" for r in rows],
            "region": "CONUS",
            "fireid": [float(r[1]) for r in rows],
            "farea": 1.0,
            "n_pixels": 7,
            "meanfrp": 3.5,
        },
        geometry=[box(-120, 40, -119.99, 40.01)] * len(rows),
        crs=4326,
    )


def test_a_row_is_dated_by_its_step_not_its_last_growth():
    gdf = nrt_frame(
        [
            ("2026-07-18T00:00:00", 5, "2026-07-18T00:00:00"),
            ("2026-07-18T00:00:00", 5, "2026-07-19T00:00:00"),
        ]
    )
    frame, geoms = feds.perimeter_rows(gdf)
    assert list(frame["src_time_label"]) == ["2026-07-18T00:00:00", "2026-07-19T00:00:00"]
    assert frame["time"].iloc[1] - frame["time"].iloc[0] == pd.Timedelta(days=1)
    assert list(frame["fire_id"]) == ["CONUS|5", "CONUS|5"]
    assert frame["src_mean_frp"].iloc[0] == 3.5 and np.isnan(frame["src_fireline_km"].iloc[0])
    ds = schema.perimeters_dataset(frame, geoms, "feds_nrt")
    assert ds["kind"].values[0] == schema.PERIMETER_KINDS["extent"]
    assert ds["method"].values[0] == schema.METHODS["satellite_active_fire"]


def test_archive_rows_reproject_and_keep_the_start():
    gdf = gpd.GeoDataFrame(
        {
            "t": ["2014-04-13T00:00:00"],
            "t_st": [pd.Timestamp("2014-04-12T12:00:00")],
            "fireID": [29732.0],
            "mergeid": [29732.0],
            "region": ["ArchiveCONUS2014"],
            "farea": [4.4],
            "meanFRP": [1.0],
            "primarykey": ["ArchiveCONUS2014|29732.0|2014-04-13T00:00:00"],
        },
        geometry=[box(0, 0, 1000, 1000)],
        crs="EPSG:9311",
    )
    frame, geoms = feds.perimeter_rows(gdf)
    assert frame["fire_id"].iloc[0] == "ArchiveCONUS2014|29732"
    assert frame["time"].iloc[0] - frame["time_start"].iloc[0] == pd.Timedelta(hours=12)
    assert -100 < geoms[0].centroid.x < -95, "EPSG:9311 origin is near 100 W, 45 N"


def _features(gdf):
    return [
        {
            "type": "Feature",
            "properties": row.drop("geometry").to_dict(),
            "geometry": mapping(row.geometry),
        }
        for _, row in gdf.iterrows()
    ]


def test_nrt_step_pages_in_order_and_drops_repeats(local_config):
    gdf = nrt_frame([("2026-07-18T00:00:00", i, "2026-07-18T00:00:00") for i in range(3)])
    lines = gdf.set_geometry([LineString([(-120, 40), (-119.99, 40.01)])] * 3)
    features = {"perimeter": _features(gdf), "fireline": _features(lines)}
    calls = []

    class Response:
        def __init__(self, body):
            self.body = body

        def raise_for_status(self):
            pass

        def json(self):
            return self.body

    class Session:
        def get(self, url, params=None, timeout=None):
            calls.append(params)
            kind = "fireline" if "fireline" in url else "perimeter"
            if url.endswith("page2"):  # the second page repeats a feature of the first
                return Response({"features": features[kind][1:], "links": []})
            nxt = [{"rel": "next", "href": f"{url}/page2"}]
            return Response({"features": features[kind][:2], "links": nxt})

    assert feds.write_nrt_step(pd.Timestamp("2026-07-18T00:00"), local_config, Session()) == 6
    assert calls[0]["sortby"] == "primarykey" and calls[1] is None
    per = store.open_layer(store.repo("perimeters", "feds_nrt", local_config))
    assert per.sizes["perimeter"] == 3 and len(geometry.decode(per)) == 3
    fl = store.open_layer(store.repo("firelines", "feds_nrt", local_config))
    assert fl.sizes["fireline"] == 3 and fl.attrs["geometry_type"] == "line"
    assert feds.write_nrt_step(pd.Timestamp("2026-07-18T00:00"), local_config, Session()) == 0


def test_nrt_steps_wait_for_the_settle_time():
    steps = feds.nrt_steps(pd.Timestamp("2025-03-13T13:00"))
    assert steps[0] == feds.NRT_START
    assert steps[-1] == pd.Timestamp("2025-03-07T12:00")
    with pytest.raises(ValueError):
        schema.store_prefix("nonsense", "feds")

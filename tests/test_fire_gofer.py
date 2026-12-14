"""GOFER hourly perimeters and fire lines into the shared fire layout."""

from __future__ import annotations

import geopandas as gpd
import numpy as np
import pandas as pd
from shapely.geometry import LineString, box

from planetary_datasets.fire import schema, store
from planetary_datasets.providers.fire import gofer

COMMON = {
    "fname": ["Kincade", "Kincade"],
    "fyear": [2019, 2019],
    "tUTC": ["2019-10-24 05:00:00", "2019-10-24 06:00:00"],
    "tLocal": ["2019-10-23 22:00:00", "2019-10-23 23:00:00"],
    "timestep": [1.0, 2.0],
}


def archive(root):
    """A two-hour, one-fire GOFER archive, as unpacked from GOFER.zip."""
    folder = root / "GOFER_Combined"
    folder.mkdir(parents=True)
    pd.DataFrame(
        {
            "fname": ["Kincade"],
            "fyear": [2019],
            "acres_official": [77758],
            "GOESIg_UTC": ["2019-10-24 04"],
        }
    ).to_csv(root / "fireData.csv", index=False)
    gpd.GeoDataFrame(
        {**COMMON, "farea": [8.468, 31.727], "fareaPer": [2.4, 9.1], "fperim": [11.3, 21.8]},
        geometry=[box(-122.8, 38.7, -122.77, 38.73), box(-122.8, 38.7, -122.7, 38.8)],
        crs=4326,
    ).to_file(folder / "GOFERC_fireProg.shp")
    lines = []
    for conf in (0.05, 0.5):
        for hour, state in ((0, 1.0), (1, 0.0)):
            lines.append(
                {
                    **{k: v[hour] for k, v in COMMON.items()},
                    "cflinelen": 11.3,
                    "fconf": conf,
                    "fstate": state,
                    "geometry": LineString([(-122.8, 38.7), (-122.77, 38.73)]),
                }
            )
    gpd.GeoDataFrame(lines, crs=4326).to_file(folder / "GOFERC_cfireLine.shp")


def test_hourly_perimeters_and_active_lines(local_config, tmp_path):
    archive(tmp_path)
    assert gofer.write_variant(tmp_path, "gofer", local_config) == 3
    perimeters = store.open_layer(store.repo("perimeters", "gofer", local_config)).load()
    assert list(perimeters["fire_id"].values) == ["2019|Kincade", "2019|Kincade"]
    assert list(perimeters["time"].values) == list(
        pd.to_datetime(["2019-10-24 05:00", "2019-10-24 06:00"]).to_numpy()
    )
    assert (perimeters["time_start"].values == np.datetime64("2019-10-24T04:00")).all()
    assert (perimeters["kind"].values == schema.PERIMETER_KINDS["extent"]).all()
    np.testing.assert_allclose(perimeters["area_km2_reported"], [8.468, 31.727])
    assert perimeters["area_km2"].values[1] > perimeters["area_km2"].values[0] > 0
    # One line: the default confidence, in its active hour; the dormant repeat is dropped.
    lines = store.open_layer(store.repo("firelines", "gofer", local_config)).load()
    assert lines.sizes["fireline"] == 1
    assert lines["time"].values[0] == np.datetime64("2019-10-24T05:00")
    assert perimeters.attrs["source"] == "gofer"
    # Copied once.
    assert gofer.write_variant(tmp_path, "gofer", local_config) == 0

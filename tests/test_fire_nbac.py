"""NBAC burned-area perimeters into the shared fire layout."""

from __future__ import annotations

import datetime as dt
import types
import zipfile

import geopandas as gpd
import numpy as np
from shapely.geometry import box

from planetary_datasets.fire import schema, store
from planetary_datasets.providers.fire import nbac

NOW = dt.datetime(2026, 12, 14)


def day(text):
    return None if text is None else dt.date.fromisoformat(text)


def year_zip(tmp_path, name, rows):
    gdf = gpd.GeoDataFrame(
        {
            "YEAR": 2023.0,
            "NFIREID": [float(r[0]) for r in rows],
            "GID": [f"2023_{r[0]}" for r in rows],
            "BASRC": "MAFiMS",
            "FIREMAPS": [r[1] for r in rows],
            "FIREMAPM": "Processed imagery",
            "FIRECAUS": "Natural",
            # DBF date fields, as NBAC's are.
            "CAPDATE": [day(r[2]) for r in rows],
            "HS_SDATE": [day("2023-07-13")] * len(rows),
            "HS_EDATE": [day("2023-08-08")] * len(rows),
            "AG_SDATE": [None] * len(rows),
            "AG_EDATE": [None] * len(rows),
            "POLY_HA": [r[3] for r in rows],
            "ADJ_HA": [r[4] for r in rows],
            "ADMIN_NAME": "NT",
            "PRESCRIBED": None,
            "VERSION": "20260513",
        },
        # Canada Lambert, as NBAC ships it.
        geometry=[box(-1.0e6, 2.0e6, -0.99e6, 2.01e6)] * len(rows),
        crs=3978,
    )
    folder = tmp_path / name.removesuffix(".zip")
    folder.mkdir()
    gdf.to_file(folder / f"{folder.name}.shp")
    path = tmp_path / name
    with zipfile.ZipFile(path, "w") as zf:
        for member in folder.iterdir():
            zf.write(member, member.name)
    return path


def test_method_from_the_mapping_source():
    methods = nbac.map_method(["Landsat", "Sentinel-2", "Ground survey", "Aerial survey", None])
    assert list(methods) == [
        schema.METHODS["satellite_imagery"],
        schema.METHODS["satellite_imagery"],
        schema.METHODS["ground"],
        schema.METHODS["unknown"],
        schema.METHODS["unknown"],
    ]


def test_releases_pick_each_years_newest_file(monkeypatch):
    page = (
        '<a href="NBAC_2024_20250506.zip"></a><a href="NBAC_2024_20260513.zip"></a>'
        '<a href="NBAC_2025_20260513.zip"></a><a href="NBAC_1972to2025_20260513_shp.zip"></a>'
    )

    class Session:
        def get(self, url, timeout):
            response = types.SimpleNamespace(text=page)
            response.raise_for_status = lambda: None
            return response

    assert nbac.releases(Session()) == {
        2024: "NBAC_2024_20260513.zip",
        2025: "NBAC_2025_20260513.zip",
    }


def test_a_revised_year_adds_only_changed_fires(local_config, tmp_path):
    repo = store.repo("perimeters", "nbac", local_config)
    have: set[str] = set()
    first = year_zip(
        tmp_path,
        "NBAC_2023_20250506.zip",
        [(1, "Landsat", "2023-08-30", 679.7, 679.7), (2, "Undefined", None, 10.0, 0.0)],
    )
    assert nbac.copy_file(first, repo, NOW, have) == 2
    revised = year_zip(
        tmp_path,
        "NBAC_2023_20260513.zip",
        [(1, "Landsat", "2023-08-30", 679.7, 679.7), (2, "Sentinel-2", "2023-09-01", 12.0, 11.0)],
    )
    assert nbac.copy_file(revised, repo, NOW, have) == 1
    ds = store.open_layer(repo)
    assert list(ds["fire_id"].values) == ["2023_1", "2023_2", "2023_2"]
    # No capture date: the last hotspot stands in.
    assert ds["time"].values[1] == np.datetime64("2023-08-08", "ns")
    assert ds["time"].values[2] == np.datetime64("2023-09-01", "ns")
    assert np.allclose(ds["area_km2_reported"].values, [6.797, 0.10, 0.11])
    assert (ds["time_start"].values == np.datetime64("2023-07-13", "ns")).all()
    # Reprojected from Canada Lambert to lon/lat.
    assert -120 < float(ds["node_x"].values[0]) < -100

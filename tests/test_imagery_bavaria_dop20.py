"""Bavaria DOP20 reader: tile naming, availability probing and window reads, offline."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin

from planetary_datasets.providers.imagery import _cog
from planetary_datasets.providers.imagery import bavaria_dop20 as dop

EAST, NORTH = 698000.0, 5331000.0


def box(west, south, east, north):
    to_wgs = Transformer.from_crs(dop.CRS, "EPSG:4326", always_xy=True)
    lon, lat = to_wgs.transform([west, east], [south, north])
    return min(lon), min(lat), max(lon), max(lat)


def test_tile_names_cover_the_box_across_a_tile_edge():
    frame = dop.tiles(box(EAST - 100, NORTH - 900, EAST + 100, NORTH - 700), check=False)
    assert list(frame["id"]) == ["32697_5330", "32698_5330"]
    assert frame["href"][1] == "https://download1.bayernwolke.de/a/dop20/data/32698_5330.tif"
    with pytest.raises(ValueError):
        dop.tiles((2.0, 1.0, 1.0, 2.0))


def test_availability_probe_keeps_only_held_tiles(monkeypatch):
    area = box(EAST - 100, NORTH - 900, EAST + 100, NORTH - 700)
    monkeypatch.setattr(_cog, "url_status", lambda url: 200 if "32698_" in url else 404)
    assert list(dop.tiles(area)["id"]) == ["32698_5330"]
    monkeypatch.setattr(_cog, "url_status", lambda url: 500)
    with pytest.raises(RuntimeError, match="unexpected status 500"):
        dop.tiles(area)


def test_read_merges_two_tiles(tmp_path):
    paths = []
    for i, value in enumerate((50, 200)):
        path = tmp_path / f"t{i}.tif"
        with rasterio.open(
            path, "w", driver="GTiff", width=500, height=500, count=3, dtype="uint8",
            crs=dop.CRS, transform=from_origin(EAST + 100 * i, NORTH, 0.2, 0.2),
        ) as dst:  # fmt: skip
            dst.write(np.full((3, 500, 500), value, dtype="uint8"))
        paths.append(str(path))
    area = box(EAST + 90, NORTH - 90, EAST + 110, NORTH - 70)
    array = dop.read(area, pd.DataFrame({"href": paths}))
    assert array.dims == ("band", "y", "x") and list(array.band.values) == ["red", "green", "blue"]
    assert array.dtype == np.uint8 and abs(float(array.x[1] - array.x[0]) - 0.2) < 1e-9
    assert {50, 200} <= set(np.unique(array.values))
    assert array.attrs["license"] == "CC BY 4.0"
    assert array.attrs["attribution"] == "Bayerische Vermessungsverwaltung - www.geodaten.bayern.de"
    with pytest.raises(ValueError, match="no Bavarian tiles"):
        dop.read(area, pd.DataFrame({"href": []}))


def test_a_box_of_too_many_tiles_is_refused_before_any_request(monkeypatch):
    def fail(url):
        raise AssertionError("probed")

    monkeypatch.setattr(_cog, "url_status", fail)
    with pytest.raises(ValueError, match="use a smaller box"):
        dop.tiles((9.0, 47.5, 13.0, 50.0))

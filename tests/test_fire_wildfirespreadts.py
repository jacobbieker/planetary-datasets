"""WildfireSpreadTS per-fire daily cubes into one store."""

from __future__ import annotations

import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from planetary_datasets.providers.fire import wildfirespreadts as wsts

BANDS = ["M11", "I2", "total_precipitation_surface_sum", "active fire"]


def image(value: float, bands=BANDS, origin=(994875.0, 4748250.0), epsg=32610) -> bytes:
    """A 3 x 2 image of ``bands``, every cell ``value`` (active fire NaN but one cell)."""
    data = np.full((len(bands), 3, 2), value, dtype="float32")
    data[-1] = np.nan
    data[-1, 0, 0] = 1230
    with MemoryFile() as memfile:
        with memfile.open(
            driver="GTiff",
            height=3,
            width=2,
            count=len(bands),
            dtype="float32",
            crs=f"EPSG:{epsg}",
            transform=from_origin(*origin, 375, 375),
        ) as dst:
            dst.write(data)
            dst.descriptions = tuple(bands)
        return memfile.read()


def archive(path, fires):
    with zipfile.ZipFile(path, "w") as zf:
        for fire, days in fires.items():
            for day, data in days.items():
                zf.writestr(f"WildfireSpreadTS/{fire}/{day}.tif", data)
        zf.writestr("WildfireSpreadTS/README.txt", "x")
    return path


def test_band_names_become_variables():
    assert wsts.variable_name("forecast wind speed") == "forecast_wind_speed"
    assert wsts.variable_name("total_precipitation_surface_last") == "total_precipitation_surface"
    assert wsts.variable_name("LC_Type1") == "lc_type1"


def test_fires_are_copied_once_each_as_a_daily_cube(local_config, tmp_path):
    zip_path = archive(
        tmp_path / "w.zip",
        {
            "2018/fire_1": {"2018-07-13": image(2.0), "2018-07-12": image(1.0)},
            "2019/fire_2": {"2019-08-01": image(5.0, origin=(1443000.0, 3894375.0))},
        },
    )
    assert wsts.run(zip_path, local_config) == 2
    repo = local_config.icechunk_repo(wsts.PREFIX)
    assert wsts.written(repo) == {"2018/fire_1", "2019/fire_2"}
    ds = xr.open_zarr(repo.readonly_session("main").store, group="2018/fire_1", consolidated=False)
    assert list(ds["time"].values) == [np.datetime64("2018-07-12"), np.datetime64("2018-07-13")]
    assert ds["m11"].values[:, 0, 0].tolist() == [1.0, 2.0]
    assert (
        ds["total_precipitation_surface"].attrs["src_band_name"]
        == "total_precipitation_surface_sum"
    )
    assert ds["active_fire"].values[0, 0, 0] == 1230 and np.isnan(ds["active_fire"].values[0, 1, 1])
    assert ds["x"].values[0] == 994875.0 + 187.5 and ds["y"].values[0] == 4748250.0 - 187.5
    assert ds["crs"].attrs["crs_wkt"].startswith("PROJCRS")
    assert wsts.run(zip_path, local_config) == 0


def test_a_fire_whose_days_differ_in_grid_is_refused():
    days = [
        (np.datetime64("2018-07-12"), image(1.0)),
        (np.datetime64("2018-07-13"), image(1.0, origin=(995250.0, 4748250.0))),
    ]
    with pytest.raises(ValueError, match="differ"):
        wsts.fire_dataset("2018/fire_1", [(pd.Timestamp(d), b) for d, b in days])
    with pytest.raises(ValueError, match="EPSG:32610"):
        wsts.fire_dataset("2018/fire_1", [(pd.Timestamp("2018-07-12"), image(1.0, epsg=32611))])

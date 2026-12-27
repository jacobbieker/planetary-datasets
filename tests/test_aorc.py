from __future__ import annotations

import numpy as np
import pandas as pd
import xarray as xr
import zarr
from helpers import read_store  # noqa: F401

from planetary_datasets.providers.virtualized import aorc as mod
from planetary_datasets.providers.virtualized.aorc import AorcProvider

NT, NY, NX = 10, 4, 6


def _write_source(root, year):
    """A tiny Zarr v2 store shaped like an AORC year (packed int16, float _FillValue coords)."""
    group = zarr.open_group(str(root / f"{year}.zarr"), mode="w", zarr_format=2)
    seconds = (pd.Timestamp(f"{year}-01-01") + pd.to_timedelta(np.arange(NT), "h")).astype(
        "datetime64[s]"
    )
    for name, values, dims in (
        ("time", seconds.astype("int64").astype("float64"), ["time"]),
        ("latitude", np.linspace(25, 26, NY), ["latitude"]),
        ("longitude", np.linspace(-125, -124, NX), ["longitude"]),
    ):
        arr = group.create_array(name, data=values, chunks=(len(values),))
        arr.attrs.update({"_ARRAY_DIMENSIONS": dims, "_FillValue": -32767.0})
    for k, name in enumerate(mod.VARIABLES):
        arr = group.create_array(
            name,
            data=np.full((NT, NY, NX), 2800 + k, dtype="int16"),
            chunks=(NT, NY, NX),
            compressors=None,
        )
        arr.attrs.update(
            {
                "_ARRAY_DIMENSIONS": ["time", "latitude", "longitude"],
                "_FillValue": -32767,
                "scale_factor": 0.1,
            }
        )


def test_regenerated_years_are_gated(local_config):
    assert 2024 not in mod.REGENERATED_YEARS and 2025 in mod.REGENERATED_YEARS
    provider = AorcProvider()
    assert provider.fetch(pd.Timestamp("2024-01-01")) == []
    assert provider.fetch(pd.Timestamp("2025-01-01")) == [mod.year_url(2025)]


def test_year_group_roundtrip(local_config, tmp_path, monkeypatch):
    from obstore.store import LocalStore
    from virtualizarr.registry import ObjectStoreRegistry

    src = tmp_path / "src"
    src.mkdir()
    _write_source(src, 2025)
    monkeypatch.setattr(mod, "year_url", lambda year: f"file://{src}/{year}.zarr")
    monkeypatch.setattr(mod, "_registry", lambda: ObjectStoreRegistry({"file://": LocalStore()}))
    monkeypatch.setattr(
        mod, "_source_group", lambda year: zarr.open_group(str(src / f"{year}.zarr"), mode="r")
    )
    monkeypatch.setattr(AorcProvider, "virtual_bucket", f"file://{src}/")
    monkeypatch.setattr(mod, "REGENERATED_YEARS", (2025,))

    provider = AorcProvider()
    day = pd.Timestamp("2025-01-01")
    assert provider.run_partition(day)
    assert not provider.run_partition(day)
    assert mod.stored_years(provider.get_icechunk_repo()) == {2025}

    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        group="2025",
        consolidated=False,
    )
    assert ds.sizes == {"time": NT, "latitude": NY, "longitude": NX}
    assert ds.time.values[0] == np.datetime64("2025-01-01T00:00")
    assert float(ds["TMP_2maboveground"].isel(time=0, latitude=0, longitude=0)) == 2805 * 0.1
    assert "CC BY" not in ds.attrs["license"] and "NOAA" in ds.attrs["license"]

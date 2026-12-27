from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import nwm_retro as mod
from planetary_datasets.providers.virtualized.nwm_retro import NwmRetroProvider

NT, NY, NX = 6, 3, 4


def _write_source(root):
    """A tiny Zarr v2 store shaped like NWM ldasout (packed int32, time in hours)."""
    group = zarr.open_group(str(root / "ldasout.zarr"), mode="w", zarr_format=2)
    for name, values in (
        ("time", np.arange(NT, dtype="int64") * 3),
        ("x", np.arange(NX) * 1000.0 - 1.5e3),
        ("y", np.arange(NY) * 1000.0),
    ):
        arr = group.create_array(name, data=values, chunks=(len(values),))
        arr.attrs["_ARRAY_DIMENSIONS"] = [name]
    group["time"].attrs.update({"units": "hours since 1979-02-01T03:00:00", "calendar": "standard"})
    arr = group.create_array(
        "SNEQV", data=np.full((NT, NY, NX), 25, dtype="int32"), chunks=(NT, NY, NX), compressors=None
    )
    arr.attrs.update(
        {
            "_ARRAY_DIMENSIONS": ["time", "y", "x"],
            "scale_factor": 0.1,
            "add_offset": 0.0,
            "missing_value": -99990,
            "units": "kg m-2",
        }
    )


def test_unknown_product_is_refused():
    with pytest.raises(ValueError):
        NwmRetroProvider("rtout")


def test_group_roundtrip(local_config, tmp_path, monkeypatch):
    from obstore.store import LocalStore
    from virtualizarr.registry import ObjectStoreRegistry

    src = tmp_path / "src"
    src.mkdir()
    _write_source(src)
    monkeypatch.setattr(mod, "product_url", lambda product: f"file://{src}/{product}.zarr")
    monkeypatch.setattr(mod, "_registry", lambda: ObjectStoreRegistry({"file://": LocalStore()}))
    monkeypatch.setattr(NwmRetroProvider, "virtual_bucket", f"file://{src}/")

    provider = NwmRetroProvider("ldasout")
    assert provider.run_partition(mod.START)
    assert not provider.run_partition(mod.START)
    assert mod.stored_products(provider.get_icechunk_repo()) == {"ldasout"}

    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        group="ldasout",
        consolidated=False,
    )
    assert ds.sizes == {"time": NT, "y": NY, "x": NX}
    assert ds.time.values[0] == np.datetime64("1979-02-01T03:00")
    assert pytest.approx(float(ds["SNEQV"].isel(time=0, y=0, x=0)), rel=1e-6) == 2.5
    assert "NOAA" in ds.attrs["license"]

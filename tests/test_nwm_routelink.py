"""NWM reach-geometry references: synthetic manifests, no network."""

from __future__ import annotations

import numpy as np
import pytest
import xarray as xr
from virtualizarr.manifests import ChunkManifest, ManifestArray
from virtualizarr.manifests.utils import create_v3_array_metadata

from planetary_datasets.providers.virtualized import nwm_routelink as n


def reach_array(dtype: str, n_reach: int = 5):
    """A one-chunk array of references along ``feature_id``."""
    meta = create_v3_array_metadata(
        shape=(n_reach,),
        data_type=np.dtype(dtype),
        chunk_shape=(n_reach,),
        dimension_names=["feature_id"],
    )
    entries = {"0": {"path": "s3://b/x/0", "offset": 0, "length": 10}}
    return xr.Variable(
        ("feature_id",),
        ManifestArray(chunkmanifest=ChunkManifest(entries, shape=(1,)), metadata=meta),
    )


def source(extra: dict | None = None) -> xr.Dataset:
    """A stand-in for the opened chrtout Zarr: static reach variables plus a streamflow cube."""
    data = {v: reach_array("float32") for v in n.STATIC_VARIABLES if v != "feature_id"}
    data.update(extra or {})
    ds = xr.Dataset(data)
    ds["feature_id"] = ("feature_id", np.arange(5, dtype="int64"))
    ds["streamflow"] = (("time", "feature_id"), np.zeros((2, 5), dtype="float32"))
    return ds


def test_static_reaches_keeps_only_time_independent_variables():
    """The streamflow cube and ``time`` are dropped; reach fields and attrs stay."""
    out = n.static_reaches(source())
    assert set(out.variables) == set(n.STATIC_VARIABLES)
    assert "time" not in out.dims
    assert out.attrs["nwm_version"] == "3.0"
    assert "open to the public" in out.attrs["license"]


def test_static_reaches_refuses_a_source_without_reach_fields():
    """A source lacking a reach variable is an error, not a silent partial store."""
    with pytest.raises(ValueError, match="gage_id"):
        n.static_reaches(source().drop_vars("gage_id"))


def test_store_location_is_the_hydrology_prefix():
    """The store lives under bkr/obs/hydrology and ends in .icechunk."""
    assert n.NwmRouteLinkProvider.store_prefix == "bkr/obs/hydrology/nwm_routelink.icechunk"

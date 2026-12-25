"""Write and read the fire stores (:mod:`planetary_datasets.fire.schema`).

Each source has one store per layer, appended a partition (a day, a year, a file) at a
time with :func:`planetary_datasets.common.multidim.append_partition`, which keeps a
ledger of the partitions written. The perimeter geometry's dimensions (``part``,
``node``) grow with ``perimeter`` in the same commit, so a perimeter is never stored
without its vertices.
"""

from __future__ import annotations

from typing import Sequence

import icechunk
import xarray as xr
import zarr

from planetary_datasets.common import multidim
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.config import get_config
from planetary_datasets.fire import geometry, schema

#: Variables only describing the geometry: their attributes go to the store instead.
_SCALARS = ("geometry_container",)


def repo(layer: str, source: str, config=None) -> icechunk.Repository:
    """The store of one ``layer`` for ``source``, created if new."""
    return (config or get_config()).icechunk_repo(schema.store_prefix(layer, source))


def _has_rows(repo: icechunk.Repository) -> bool:
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError, FileNotFoundError):
        return False
    return "time" in group and group["time"].shape[0] > 0


def write(
    repo: icechunk.Repository,
    ds: xr.Dataset,
    partition: str | None,
    label: str,
    also: Sequence[str] = (),
) -> bool:
    """Append one partition of a common-layout dataset; False if already written.

    ``also`` lists further partitions the rows cover, recorded in the same commit (see
    :func:`planetary_datasets.common.multidim.append_partition`).

    A partition without rows is only recorded in the ledger, and only once the store
    holds rows: a store created from an empty partition would take its arrays' dtypes
    from nothing (text columns as floats), and refuse every later row. Until then an
    empty partition is not recorded, and False is returned, so it is asked for again.
    """
    if ds["time"].size == 0:
        if partition is None or not _has_rows(repo):
            return False
        for name in (partition, *also):
            multidim.mark_written(repo, name, label=label)
        return True
    ds = ds.drop_vars([v for v in _SCALARS if v in ds.variables])
    attrs = dict(ds.attrs)
    kind = {"perimeters": "polygon", "smoke": "polygon", "firelines": "line"}.get(attrs.get("fire_schema"))
    if kind:
        # The CF container's attributes, flattened (store attributes hold no mappings):
        # geometry_type, node_count, node_coordinates, part_node_count, interior_ring.
        attrs.update(geometry.container_attrs(kind))
        attrs["crs"] = geometry.CRS
        attrs["Conventions"] = "CF-1.8"
    ds.attrs = attrs
    # Every store of a layer keeps the schema's dtypes, rather than the narrowest each
    # first partition allows, so stores compare and later partitions never widen them.
    return multidim.append_partition(
        repo, ds, partition, label=label, keep_dtypes=list(ds.data_vars), also=also
    )


def written(repo: icechunk.Repository) -> set[str]:
    """Partitions the store holds."""
    return multidim.ledger(repo)


def open_layer(repo: icechunk.Repository) -> xr.Dataset:
    """A fire store as one dataset."""
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)

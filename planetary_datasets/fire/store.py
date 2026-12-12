"""Write and read the fire stores (:mod:`planetary_datasets.fire.schema`).

Each source has one store per layer, appended a partition (a day, a year, a file) at a
time with :func:`planetary_datasets.common.multidim.append_partition`, which keeps a
ledger of the partitions written. The perimeter geometry's dimensions (``part``,
``node``) grow with ``perimeter`` in the same commit, so a perimeter is never stored
without its vertices.
"""

from __future__ import annotations

import icechunk
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.config import get_config
from planetary_datasets.fire import geometry, schema

#: Variables only describing the geometry: their attributes go to the store instead.
_SCALARS = ("geometry_container",)


def repo(layer: str, source: str, config=None) -> icechunk.Repository:
    """The store of one ``layer`` for ``source``, created if new."""
    return (config or get_config()).icechunk_repo(schema.store_prefix(layer, source))


def write(repo: icechunk.Repository, ds: xr.Dataset, partition: str | None, label: str) -> bool:
    """Append one partition of a common-layout dataset; False if already written."""
    ds = ds.drop_vars([v for v in _SCALARS if v in ds.variables])
    attrs = dict(ds.attrs)
    kind = {"perimeters": "polygon", "firelines": "line"}.get(attrs.get("fire_schema"))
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
        repo, ds, partition, label=label, keep_dtypes=list(ds.data_vars)
    )


def written(repo: icechunk.Repository) -> set[str]:
    """Partitions the store holds."""
    return multidim.ledger(repo)


def open_layer(repo: icechunk.Repository) -> xr.Dataset:
    """A fire store as one dataset."""
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)

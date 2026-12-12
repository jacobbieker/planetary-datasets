"""Polygons and lines as CF-1.8 geometry arrays, so they can be appended to a store.

A perimeter is a ragged thing: a fire has one polygon or several, each with an outer
ring and perhaps holes, each ring as many vertices as it needs. CF-1.8 geometries
(`CF conventions, section 7.5
<https://cfconventions.org/Data/cf-conventions/cf-conventions-1.8/cf-conventions.html#geometries>`_)
flatten that into plain arrays along three dimensions, which
:func:`planetary_datasets.common.multidim.append_partition` can grow in one commit:

* ``node`` -- ``node_x`` (longitude) and ``node_y`` (latitude), every ring's vertices
  one after another. Rings are closed (their last vertex repeats the first); exterior
  rings run anticlockwise, holes clockwise, as CF asks.
* ``part`` -- ``part_node_count`` (vertices in each ring or line part) and, for polygons,
  ``interior_ring`` (1 for a hole).
* the feature dimension (``perimeter``, ``fireline``) -- ``node_count`` (vertices in each
  feature) and ``part_count`` (parts in each feature; not a CF variable, but it lets one
  feature be found without summing every count before it).

The counts are all that ties a vertex to its feature, so features appended in later
partitions simply follow the stored ones. :func:`decode` turns the arrays back into
Shapely geometries; :func:`feature_offsets` finds one feature's slice without decoding
the rest.
"""

from __future__ import annotations

from typing import Sequence

import numpy as np
import shapely
import xarray as xr
from shapely.geometry import LineString, MultiLineString, MultiPolygon, Polygon
from shapely.geometry.polygon import orient

#: CRS of every stored vertex: longitude and latitude in degrees, WGS 84.
CRS = "EPSG:4326"
#: Attributes of the CF geometry container variable, by geometry type.
_CONTAINER = {
    "polygon": {
        "geometry_type": "polygon",
        "node_count": "node_count",
        "node_coordinates": "node_x node_y",
        "part_node_count": "part_node_count",
        "interior_ring": "interior_ring",
        "grid_mapping": "crs",
    },
    "line": {
        "geometry_type": "line",
        "node_count": "node_count",
        "node_coordinates": "node_x node_y",
        "part_node_count": "part_node_count",
        "grid_mapping": "crs",
    },
}


def _polygons(geom) -> list[Polygon]:
    if geom is None or geom.is_empty:
        return []
    if isinstance(geom, Polygon):
        return [geom]
    if isinstance(geom, MultiPolygon):
        return list(geom.geoms)
    if hasattr(geom, "geoms"):
        # A GeometryCollection, such as make_valid leaves from a self-touching ring: its
        # polygons, without the lines or points of collapsed slivers beside them.
        return [
            p
            for g in geom.geoms
            if isinstance(g, (Polygon, MultiPolygon)) or g.geom_type == "GeometryCollection"
            for p in _polygons(g)
        ]
    raise TypeError(f"not a polygon: {geom.geom_type}")


def _lines(geom) -> list[LineString]:
    if geom is None or geom.is_empty:
        return []
    if isinstance(geom, LineString):
        return [geom]
    if isinstance(geom, MultiLineString):
        return list(geom.geoms)
    if hasattr(geom, "geoms"):
        return [p for g in geom.geoms for p in _lines(g)]
    raise TypeError(f"not a line: {geom.geom_type}")


def encode(geometries: Sequence, kind: str = "polygon", dim: str = "perimeter") -> xr.Dataset:
    """``geometries`` as CF-1.8 arrays along ``dim``, ``part`` and ``node``.

    An empty or missing geometry is kept, with no parts, so rows stay aligned with the
    caller's other variables.
    """
    if kind not in _CONTAINER:
        raise ValueError(f"kind must be 'polygon' or 'line', not {kind!r}")
    xs: list[np.ndarray] = []
    ys: list[np.ndarray] = []
    part_nodes: list[int] = []
    interior: list[int] = []
    node_count = np.zeros(len(geometries), dtype="int64")
    part_count = np.zeros(len(geometries), dtype="int32")
    for i, geom in enumerate(geometries):
        if kind == "polygon":
            rings = []
            for poly in _polygons(geom):
                poly = orient(poly, sign=1.0)  # exterior anticlockwise, holes clockwise
                rings.append((poly.exterior.coords, 0))
                rings += [(hole.coords, 1) for hole in poly.interiors]
        else:
            rings = [(line.coords, 0) for line in _lines(geom)]
        for coords, hole in rings:
            arr = np.asarray(coords, dtype="float64")[:, :2]
            xs.append(arr[:, 0])
            ys.append(arr[:, 1])
            part_nodes.append(len(arr))
            interior.append(hole)
            node_count[i] += len(arr)
        part_count[i] = len(rings)
    node_x = np.concatenate(xs) if xs else np.zeros(0)
    node_y = np.concatenate(ys) if ys else np.zeros(0)
    ds = xr.Dataset(
        {
            "node_x": (("node",), node_x, {"units": "degrees_east", "axis": "X"}),
            "node_y": (("node",), node_y, {"units": "degrees_north", "axis": "Y"}),
            "part_node_count": (("part",), np.asarray(part_nodes, dtype="int64")),
            "node_count": ((dim,), node_count),
            "part_count": ((dim,), part_count),
        }
    )
    ds["node_x"].attrs["standard_name"] = "longitude"
    ds["node_y"].attrs["standard_name"] = "latitude"
    if kind == "polygon":
        ds["interior_ring"] = (("part",), np.asarray(interior, dtype="int8"))
    return ds


def container_attrs(kind: str = "polygon") -> dict:
    """Attributes of the CF geometry container variable for ``kind``."""
    return dict(_CONTAINER[kind])


def feature_offsets(ds: xr.Dataset, dim: str = "perimeter") -> tuple[np.ndarray, np.ndarray]:
    """Where each feature's parts and nodes start: ``(first_part, first_node)``."""
    parts = np.asarray(ds["part_count"].values, dtype="int64")
    nodes = np.asarray(ds["node_count"].values, dtype="int64")
    return (
        np.concatenate([[0], np.cumsum(parts)[:-1]]).astype("int64"),
        np.concatenate([[0], np.cumsum(nodes)[:-1]]).astype("int64"),
    )


def decode(ds: xr.Dataset, kind: str = "polygon", dim: str = "perimeter") -> list:
    """Shapely geometries from the arrays :func:`encode` wrote, one per ``dim`` row.

    ``ds`` may be a selection of rows along ``dim`` as long as it still holds every part
    and node those rows use and nothing before them (as :func:`select` returns).
    """
    node_x = np.asarray(ds["node_x"].values)
    node_y = np.asarray(ds["node_y"].values)
    part_nodes = np.asarray(ds["part_node_count"].values, dtype="int64")
    part_count = np.asarray(ds["part_count"].values, dtype="int64")
    interior = (
        np.asarray(ds["interior_ring"].values, dtype=bool)
        if "interior_ring" in ds
        else np.zeros(len(part_nodes), dtype=bool)
    )
    part_start = np.concatenate([[0], np.cumsum(part_nodes)]).astype("int64")
    out = []
    part = 0
    for n_parts in part_count:
        rings = []
        for p in range(part, part + n_parts):
            coords = np.column_stack(
                [
                    node_x[part_start[p] : part_start[p + 1]],
                    node_y[part_start[p] : part_start[p + 1]],
                ]
            )
            rings.append((coords, bool(interior[p])))
        part += n_parts
        if kind == "line":
            lines = [LineString(c) for c, _ in rings]
            out.append(
                None if not lines else lines[0] if len(lines) == 1 else MultiLineString(lines)
            )
            continue
        polys: list[Polygon] = []
        shell, holes = None, []
        for coords, hole in rings:
            if hole:
                holes.append(coords)
                continue
            if shell is not None:
                polys.append(Polygon(shell, holes))
            shell, holes = coords, []
        if shell is not None:
            polys.append(Polygon(shell, holes))
        out.append(None if not polys else polys[0] if len(polys) == 1 else MultiPolygon(polys))
    return out


def select(ds: xr.Dataset, rows: np.ndarray | Sequence[int], dim: str = "perimeter") -> xr.Dataset:
    """Rows ``rows`` along ``dim`` with just the parts and nodes they use, decodable alone."""
    rows = np.asarray(rows, dtype="int64")
    first_part, first_node = feature_offsets(ds, dim)
    parts = np.asarray(ds["part_count"].values, dtype="int64")
    nodes = np.asarray(ds["node_count"].values, dtype="int64")
    part_index = np.concatenate(
        [np.arange(first_part[r], first_part[r] + parts[r]) for r in rows] or [np.zeros(0, "int64")]
    )
    node_index = np.concatenate(
        [np.arange(first_node[r], first_node[r] + nodes[r]) for r in rows] or [np.zeros(0, "int64")]
    )
    out = ds.isel({dim: rows})
    if "part" in ds.dims:
        out = out.isel(part=part_index)
    if "node" in ds.dims:
        out = out.isel(node=node_index)
    return out


def geodesic_area_km2(geometries: Sequence) -> np.ndarray:
    """Each polygon's area on the WGS 84 ellipsoid, km² (NaN for a missing geometry)."""
    from pyproj import Geod

    geod = Geod(ellps="WGS84")
    out = np.full(len(geometries), np.nan)
    for i, geom in enumerate(geometries):
        if geom is None or geom.is_empty:
            continue
        polys = _polygons(shapely.make_valid(geom))
        if not polys:
            continue
        area, _ = geod.geometry_area_perimeter(MultiPolygon(polys))
        out[i] = abs(area) / 1e6
    return out

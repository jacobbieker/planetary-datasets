"""Aggregate building footprints onto a regular longitude/latitude grid.

A licence-neutral helper for the footprint readers (it holds no data and no licence terms of its
own): given footprint centres, plan areas and optionally heights, it counts the buildings in each
cell and derives the plan-area fraction, the mean height and the building volume per ground
area. Cells are ``cell_deg`` degrees on a side, anchored at the box's west and south edges.

The centre of a footprint is the centre of its bounding box, which is accurate to a few metres
for buildings and avoids decoding the polygon.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:  # pragma: no cover
    import xarray as xr

EARTH_RADIUS_M = 6371008.8
#: Heights at or below this value (e.g. the -999 of GlobalBuildingAtlas) mean "no height".
NO_HEIGHT = 0.0


def cell_area_m2(lat_south: np.ndarray, lat_north: np.ndarray, dlon_deg: float) -> np.ndarray:
    """Area in square metres of lon/lat cells between two latitudes (spherical Earth)."""
    south, north = np.radians(lat_south), np.radians(lat_north)
    return EARTH_RADIUS_M**2 * math.radians(dlon_deg) * (np.sin(north) - np.sin(south))


def aggregate(
    lon: np.ndarray,
    lat: np.ndarray,
    area_m2: np.ndarray,
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    cell_deg: float,
    height_m: np.ndarray | None = None,
) -> "xr.Dataset":
    """Count footprints, their plan area and their heights per grid cell.

    Args:
        lon: Footprint centre longitudes.
        lat: Footprint centre latitudes.
        area_m2: Plan area of each footprint, square metres.
        west: West edge of the grid, degrees east.
        south: South edge, degrees north.
        east: East edge; the box must be a whole number of cells wide.
        north: North edge; the box must be a whole number of cells high.
        cell_deg: Cell size in degrees.
        height_m: Height of each footprint in metres; values at or below zero (and NaN) mean
            no height and are left out of the height statistics.

    Returns:
        A Dataset on ``lat`` (descending) and ``lon`` cell centres with ``count`` (int32),
        ``plan_fraction`` (footprint area over cell area, 0 to about 1), ``mean_height_m``
        (mean over footprints that have a height, NaN where none) and ``volume_m3_m2``
        (sum of height times area over footprints with a height, over the cell's ground area).
        Footprints whose centre is outside the box are ignored. A centre exactly on a cell edge
        belongs to the cell east of a meridian edge and to the cell south of a parallel edge: cells
        are half-open, ``[west, east)`` in longitude and ``(south, north]`` in latitude.

    Raises:
        ValueError: For a non-positive cell size, a box that is empty, crosses the antimeridian
            (``west > east``) or is not a whole number of cells, or arrays of different lengths.
    """
    import xarray as xr

    if west > east:
        raise ValueError(
            f"west={west} is east of east={east}: a box across the antimeridian is two boxes"
        )
    if cell_deg <= 0 or not (west < east and south < north):
        raise ValueError("need cell_deg > 0, west < east and south < north")
    lon, lat, area_m2 = (np.asarray(a, dtype="f8") for a in (lon, lat, area_m2))
    if not (lon.shape == lat.shape == area_m2.shape):
        raise ValueError("lon, lat and area_m2 must have the same length")
    if height_m is not None and np.shape(height_m) != lon.shape:
        raise ValueError("height_m must have the same length as lon")
    wide, high = (east - west) / cell_deg, (north - south) / cell_deg
    if abs(wide - round(wide)) > 1e-6 or abs(high - round(high)) > 1e-6:
        raise ValueError("the box must be a whole number of cells wide and high")
    n_cols, n_rows = round(wide), round(high)
    # Rounding to 9 decimals keeps a centre on an edge from flipping cells through float error.
    col = np.floor(np.round((lon - west) / cell_deg, 9)).astype("i8")
    row = np.floor(np.round((north - lat) / cell_deg, 9)).astype("i8")
    keep = (col >= 0) & (col < n_cols) & (row >= 0) & (row < n_rows)
    flat = row[keep] * n_cols + col[keep]
    size = n_rows * n_cols
    count = np.bincount(flat, minlength=size)
    plan = np.bincount(flat, weights=area_m2[keep], minlength=size)
    if height_m is None:
        has_height = np.zeros(keep.sum(), dtype=bool)
        height = np.zeros(keep.sum())
    else:
        height = np.asarray(height_m, dtype="f8")[keep]
        has_height = np.isfinite(height) & (height > NO_HEIGHT)
    n_height = np.bincount(flat[has_height], minlength=size)
    height_sum = np.bincount(flat[has_height], weights=height[has_height], minlength=size)
    volume = np.bincount(
        flat[has_height], weights=(height * area_m2[keep])[has_height], minlength=size
    )

    lat_north = north - cell_deg * np.arange(n_rows)
    lat_south = np.maximum(lat_north - cell_deg, -90.0)
    ground = cell_area_m2(lat_south, np.minimum(lat_north, 90.0), cell_deg)[:, None]
    shape = (n_rows, n_cols)
    with np.errstate(invalid="ignore", divide="ignore"):
        mean_height = np.where(n_height > 0, height_sum / np.maximum(n_height, 1), np.nan)
    return xr.Dataset(
        {
            "count": (("lat", "lon"), count.reshape(shape).astype("i4")),
            "plan_fraction": (("lat", "lon"), plan.reshape(shape) / ground),
            "mean_height_m": (("lat", "lon"), mean_height.reshape(shape)),
            "volume_m3_m2": (("lat", "lon"), volume.reshape(shape) / ground),
        },
        coords={
            "lat": lat_north - cell_deg / 2,
            "lon": west + cell_deg * (np.arange(n_cols) + 0.5),
        },
    )

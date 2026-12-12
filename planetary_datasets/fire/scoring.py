"""Score a fire-spread model against any of the fire stores, on the model's own grid.

Every observation layer (:mod:`planetary_datasets.fire.schema`) is reduced to the same
thing: the **arrival time** of fire in each cell of the model's grid -- the earliest time
an observation shows the cell burning, NaT where none does. A model gives the same (or a
series of burned masks, which :func:`arrival_from_masks` turns into it), and the scores
compare the two:

* :func:`overlap_scores` -- the burned areas at a time: Jaccard index (threat score,
  IoU), Sørensen-Dice (F1), precision, recall and area bias.
* :func:`arrival_time_errors` -- over cells both burned: mean, median and RMS error,
  in hours (positive when the model arrives late).
* :func:`fractions_skill_score` -- the burned areas compared over neighbourhoods, which
  forgives a cell or two of misplacement (Roberts and Lean 2008).
* :func:`score` -- all of these at a list of times, as a table.

Arrival times from observations are only as fine as their sampling: a perimeter mapped
nightly, or a satellite passing twice a day, gives the first *observed* time, which can
trail the true arrival by up to the gap between observations. Compare at times when the
source observed, or allow for that gap.

The grid is :class:`Grid`: an affine transform and shape in a CRS, the same description
rasterio uses; :meth:`Grid.from_coords` builds one from regular 1-D cell-centre
coordinates.
"""

from __future__ import annotations

import dataclasses
from typing import Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.fire import geometry, schema

NAT = np.datetime64("NaT", "ns")


@dataclasses.dataclass(frozen=True)
class Grid:
    """A regular grid: ``transform`` maps (col, row) to the cell's upper-left corner."""

    transform: object  # affine.Affine
    shape: tuple[int, int]  # (rows, cols)
    crs: str = geometry.CRS

    @classmethod
    def from_coords(cls, y: Sequence[float], x: Sequence[float], crs: str = geometry.CRS) -> "Grid":
        """From evenly spaced cell centres (``y`` may run either way)."""
        from affine import Affine

        y = np.asarray(y, dtype="float64")
        x = np.asarray(x, dtype="float64")
        if len(x) < 2 or len(y) < 2:
            raise ValueError("need at least two cells along each axis")
        dx, dy = x[1] - x[0], y[1] - y[0]
        if not (np.allclose(np.diff(x), dx) and np.allclose(np.diff(y), dy)):
            raise ValueError("cell centres must be evenly spaced")
        transform = Affine(dx, 0.0, x[0] - dx / 2, 0.0, dy, y[0] - dy / 2)
        return cls(transform, (len(y), len(x)), crs)

    def coords(self) -> tuple[np.ndarray, np.ndarray]:
        """Cell-centre ``(y, x)``."""
        t = self.transform
        rows, cols = self.shape
        x = t.c + t.a * (np.arange(cols) + 0.5)
        y = t.f + t.e * (np.arange(rows) + 0.5)
        return y, x

    def to_dataarray(self, values: np.ndarray, name: str) -> xr.DataArray:
        """``values`` on this grid, with cell-centre ``y``/``x`` coordinates."""
        y, x = self.coords()
        return xr.DataArray(values, dims=("y", "x"), coords={"y": y, "x": x}, name=name)


def _to_ns(times) -> np.ndarray:
    return pd.to_datetime(pd.Series(np.asarray(times).ravel())).to_numpy("datetime64[ns]")


def _earliest(grid: Grid, shapes: list, times: np.ndarray, all_touched: bool) -> np.ndarray:
    """Rasterise ``shapes`` with the earliest of their ``times`` in each cell."""
    from rasterio.features import rasterize

    empty = np.iinfo("int32").max
    keep = [i for i, s in enumerate(shapes) if s is not None and not s.is_empty]
    order = sorted(keep, key=lambda i: times[i])  # rank 0 is the earliest shape
    best = np.full(grid.shape, empty, dtype="int32")
    for start in range(0, len(order), 10_000):
        batch = order[start : start + 10_000]
        # Drawn latest first: rasterize replaces in draw order, so each cell keeps the
        # lowest rank (the earliest shape) of the batch.
        drawn = rasterize(
            [(shapes[i], start + rank) for rank, i in reversed(list(enumerate(batch)))],
            out_shape=grid.shape,
            transform=grid.transform,
            fill=empty,
            all_touched=all_touched,
            dtype="int32",
        )
        np.minimum(best, drawn, out=best)
    result = np.full(grid.shape, NAT)
    hit = best != empty
    ranked = np.asarray([times[i] for i in order], dtype="datetime64[ns]")
    result[hit] = ranked[best[hit]]
    return result


def _reproject_shapes(shapes: list, crs: str) -> list:
    if crs in (geometry.CRS, "EPSG:4326", "epsg:4326"):
        return shapes
    import pyproj
    from shapely.ops import transform

    project = pyproj.Transformer.from_crs(geometry.CRS, crs, always_xy=True).transform
    return [None if s is None else transform(project, s) for s in shapes]


def arrival_from_perimeters(
    perimeters: xr.Dataset,
    grid: Grid,
    *,
    kinds: Sequence[str] = ("extent", "increment"),
    start: object = None,
    end: object = None,
    all_touched: bool = False,
) -> np.ndarray:
    """Arrival time per cell from a perimeter store's rows (``datetime64[ns]``, NaT if none).

    Only the ``kinds`` given are used: by default the timed ones. A ``final`` perimeter
    says where burned by the fire's end, not when; pass ``kinds=("final",)`` to draw the
    final footprint (stamped with its ``time``).
    """
    codes = [schema.PERIMETER_KINDS[k] for k in kinds]
    times = _to_ns(perimeters["time"].values)
    keep = np.isin(perimeters["kind"].values, codes) & ~np.isnat(times)
    if start is not None:
        keep &= times >= np.datetime64(pd.Timestamp(start), "ns")
    if end is not None:
        keep &= times <= np.datetime64(pd.Timestamp(end), "ns")
    rows = np.flatnonzero(keep)
    shapes = geometry.decode(geometry.select(perimeters, rows), "polygon")
    return _earliest(grid, _reproject_shapes(shapes, grid.crs), times[rows], all_touched)


def detection_footprints(detections: xr.Dataset) -> list:
    """Each detection as the rectangle it stands for, in lon/lat (approximate, small)."""
    from shapely.geometry import box

    lat = detections["latitude"].values.astype("float64")
    lon = detections["longitude"].values.astype("float64")
    w = detections["pixel_width_km"].values.astype("float64")
    h = detections["pixel_height_km"].values.astype("float64")
    w = np.where(np.isfinite(w), w, 0.375)  # unknown footprint: a VIIRS I-band pixel
    h = np.where(np.isfinite(h), h, 0.375)
    half_lat = h / 2 / 111.32
    half_lon = w / 2 / (111.32 * np.clip(np.cos(np.radians(lat)), 0.01, None))
    return [
        box(x - dx, y - dy, x + dx, y + dy) for x, y, dx, dy in zip(lon, lat, half_lon, half_lat)
    ]


def arrival_from_detections(
    detections: xr.Dataset,
    grid: Grid,
    *,
    min_confidence: str = "nominal",
    start: object = None,
    end: object = None,
    all_touched: bool = True,
) -> np.ndarray:
    """Arrival time per cell from active-fire detections, each drawn as its footprint."""
    times = _to_ns(detections["time"].values)
    keep = detections["confidence"].values >= schema.CONFIDENCE[min_confidence]
    if start is not None:
        keep &= times >= np.datetime64(pd.Timestamp(start), "ns")
    if end is not None:
        keep &= times <= np.datetime64(pd.Timestamp(end), "ns")
    rows = np.flatnonzero(keep)
    shapes = detection_footprints(detections.isel(detection=rows))
    return _earliest(grid, _reproject_shapes(shapes, grid.crs), times[rows], all_touched)


def arrival_from_burn_dates(
    burn_time: xr.DataArray, grid: Grid, src_crs: str | None = None
) -> np.ndarray:
    """A burn-date grid moved onto ``grid``, keeping the earliest date in each cell.

    ``burn_time`` has 1-D ``y``/``x`` (or ``latitude``/``longitude``) cell centres; its
    CRS is ``src_crs``, else its ``crs_wkt``/``spatial_ref`` attribute, else lon/lat.
    """
    from rasterio.warp import Resampling, reproject

    ydim, xdim = burn_time.dims[-2:]
    src = Grid.from_coords(
        burn_time[ydim].values, burn_time[xdim].values, src_crs or _crs_of(burn_time)
    )
    values = _to_ns(burn_time.values).reshape(burn_time.shape).astype("int64").astype("float64")
    values[np.isnat(_to_ns(burn_time.values).reshape(burn_time.shape))] = np.nan
    out = np.full(grid.shape, np.nan)
    reproject(
        values,
        out,
        src_transform=src.transform,
        src_crs=src.crs,
        dst_transform=grid.transform,
        dst_crs=grid.crs,
        src_nodata=np.nan,
        dst_nodata=np.nan,
        resampling=Resampling.min,
    )
    result = np.full(grid.shape, NAT)
    ok = np.isfinite(out)
    result[ok] = out[ok].astype("int64").view("datetime64[ns]")
    return result


def _crs_of(da: xr.DataArray) -> str:
    for key in ("crs_wkt", "spatial_ref"):
        if key in da.attrs:
            return da.attrs[key]
    for name in ("spatial_ref", "crs"):
        if name in da.coords and "crs_wkt" in da.coords[name].attrs:
            return da.coords[name].attrs["crs_wkt"]
    return geometry.CRS


def arrival_from_masks(masks: np.ndarray, times: Sequence) -> np.ndarray:
    """Arrival time from burned masks ``(time, y, x)``: the first time each cell is burned."""
    masks = np.asarray(masks, dtype=bool)
    times = _to_ns(times)
    if masks.shape[0] != len(times):
        raise ValueError(f"{masks.shape[0]} mask(s) but {len(times)} time(s)")
    order = np.argsort(times)
    masks, times = masks[order], times[order]
    burned = masks.any(axis=0)
    first = masks.argmax(axis=0)
    out = np.full(masks.shape[1:], NAT)
    out[burned] = times[first[burned]]
    return out


def burned_at(arrival: np.ndarray, when) -> np.ndarray:
    """Cells burned by ``when``."""
    arrival = np.asarray(arrival, dtype="datetime64[ns]")
    return ~np.isnat(arrival) & (arrival <= np.datetime64(pd.Timestamp(when), "ns"))


def overlap_scores(
    model: np.ndarray, observed: np.ndarray, valid: np.ndarray | None = None
) -> dict:
    """Burned-area agreement of two boolean grids (``valid`` masks out unobserved cells)."""
    model = np.asarray(model, dtype=bool)
    observed = np.asarray(observed, dtype=bool)
    if valid is not None:
        model = model & valid
        observed = observed & valid
    tp = int(np.sum(model & observed))
    fp = int(np.sum(model & ~observed))
    fn = int(np.sum(~model & observed))

    def ratio(a, b):
        return a / b if b else np.nan

    return {
        "hits": tp,
        "false_alarms": fp,
        "misses": fn,
        "jaccard": ratio(tp, tp + fp + fn),
        "sorensen": ratio(2 * tp, 2 * tp + fp + fn),
        "precision": ratio(tp, tp + fp),
        "recall": ratio(tp, tp + fn),
        "area_bias": ratio(tp + fp, tp + fn),
    }


def arrival_time_errors(model: np.ndarray, observed: np.ndarray) -> dict:
    """Arrival-time differences (model minus observed, hours) over cells both burned."""
    model = np.asarray(model, dtype="datetime64[ns]")
    observed = np.asarray(observed, dtype="datetime64[ns]")
    both = ~np.isnat(model) & ~np.isnat(observed)
    diff = (model[both] - observed[both]).astype("int64") / 3.6e12
    if not diff.size:
        return {
            "cells": 0,
            "mean_hours": np.nan,
            "median_hours": np.nan,
            "mae_hours": np.nan,
            "rmse_hours": np.nan,
        }
    return {
        "cells": int(diff.size),
        "mean_hours": float(diff.mean()),
        "median_hours": float(np.median(diff)),
        "mae_hours": float(np.abs(diff).mean()),
        "rmse_hours": float(np.sqrt((diff**2).mean())),
    }


def fractions_skill_score(model: np.ndarray, observed: np.ndarray, window: int) -> float:
    """Fractions Skill Score of two boolean grids over ``window`` x ``window`` cells."""
    from scipy.ndimage import uniform_filter

    if window < 1:
        raise ValueError("window must be at least 1")
    fm = uniform_filter(np.asarray(model, dtype="float64"), size=window, mode="constant")
    fo = uniform_filter(np.asarray(observed, dtype="float64"), size=window, mode="constant")
    mse = np.mean((fm - fo) ** 2)
    ref = np.mean(fm**2) + np.mean(fo**2)
    return float(1 - mse / ref) if ref else np.nan


def score(
    model_arrival: np.ndarray,
    observed_arrival: np.ndarray,
    times: Sequence,
    *,
    windows: Sequence[int] = (1, 3, 9),
    valid: np.ndarray | None = None,
) -> pd.DataFrame:
    """Every score at each of ``times``, one row per time.

    Arrival-time errors are over cells both have burned by that time.
    """
    rows = []
    for when in times:
        m = burned_at(model_arrival, when)
        o = burned_at(observed_arrival, when)
        row = {"time": pd.Timestamp(when), **overlap_scores(m, o, valid)}
        ma = np.where(m, model_arrival, NAT)
        oa = np.where(o, observed_arrival, NAT)
        row.update({f"arrival_{k}": v for k, v in arrival_time_errors(ma, oa).items()})
        for w in windows:
            mm, oo = (m & valid, o & valid) if valid is not None else (m, o)
            row[f"fss_{w}"] = fractions_skill_score(mm, oo, w)
        rows.append(row)
    return pd.DataFrame(rows)

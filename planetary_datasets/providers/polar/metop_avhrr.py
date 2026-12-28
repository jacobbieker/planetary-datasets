"""MetOp AVHRR level 1B imagery from the EUMETSAT Data Store.

AVHRR EPS products are read with satpy's ``avhrr_l1b_eps`` reader, one orbit per granule.
Orbits vary in length, so each is padded to a fixed swath size before being concatenated.

Replaces ``dags/assets/icechunky/metop.py``, which held source.coop credentials inline and
could only ever append (its initial-write branch was ``if False``).
"""

from __future__ import annotations

import pathlib
import re
from typing import Any, List, Mapping

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.providers.polar._eumdac import EumdacProvider
from planetary_datasets.providers.polar._granule import (
    mid_time,
    pad_dim,
    pad_values,
    serialize_dataset_attrs,
)

#: Channels and geometry loaded from each orbit.
AVHRR_VARIABLES = [
    "1",
    "2",
    "3a",
    "3b",
    "4",
    "5",
    "cloud_flags",
    "latitude",
    "longitude",
    "satellite_azimuth_angle",
    "satellite_zenith_angle",
    "solar_azimuth_angle",
    "solar_zenith_angle",
]

#: Swath size every orbit is padded up to. Orbits larger than this are dropped rather than
#: silently truncated.
SWATH_SHAPE = {"y": 37800, "x": 2048}

#: Variables that keep full precision; everything else is stored as float16.
FULL_PRECISION = ("latitude", "longitude", "start_time", "end_time", "platform_name")


#: Scan lines per block when expanding the 20 km tie points to every pixel. Each block
#: costs about 2048 x 2048 x 8 bytes x 8 of temporaries, rather than 8x a whole orbit.
INTERP_ROWS = 2048

#: Start and end times in an AVHRR EPS product name.
_NATIVE_TIMES = re.compile(r"AVHR_xxx_1B_[^_]+_(\d{14})Z_(\d{14})Z_")

#: How far outside the partition window an orbit's name-derived midpoint has to be before
#: the orbit is skipped unread. The stored time comes from satpy's attributes, which are
#: parsed from the same name; the margin only guards against that ever changing.
SKIP_MARGIN = pd.Timedelta(10, "min")


def _interpolate_rows(lons_like: np.ndarray, lats_like: np.ndarray) -> np.ndarray:
    """Expand one block of 20 km tie points to 1 km, as satpy does for a whole orbit."""
    from geotiepoints import metop20kmto1km

    return np.stack(metop20kmto1km(lons_like, lats_like))


def _same(block: np.ndarray) -> np.ndarray:
    return block


def blockwise_interpolate(handler: Any, lons_like: Any, lats_like: Any) -> tuple[Any, Any]:
    """``EPSAVHRRFile._interpolate``, one dask task per :data:`INTERP_ROWS` scan lines.

    satpy wraps ``geotiepoints.metop20kmto1km`` in a single ``dask.delayed`` over the whole
    orbit, which peaks near 8x its 600 MB output, and lon/lat and the two angle pairs run
    at the same time. ``metop20kmto1km`` puts the tie points on every scan line
    (``rows20km == rows1km``), so geotiepoints fits a cross-track spline per line and the
    lon/lat <-> xyz conversions are elementwise: splitting by lines gives the same bits.

    The blocks are joined back into one chunk under the name satpy's array would have had,
    because satpy writes the swath's repr (array names and chunk sizes included) into
    every channel's ``area`` attribute, and that is stored. Keeping the angles in blocks
    instead made no measurable difference to the peak.
    """
    shape = (handler.scanlines, handler.pixels)
    if handler["NAV_SAMPLE_RATE"] != 20 or handler.pixels != 2048 or lons_like.shape[0] != shape[0]:
        return _SATPY["_interpolate"](handler, lons_like, lats_like)
    import dask.array as da
    from satpy.readers import eps_l1b

    lons = da.asarray(lons_like).rechunk((INTERP_ROWS, -1))
    lats = da.asarray(lats_like).rechunk((INTERP_ROWS, -1))
    both = da.map_blocks(
        _interpolate_rows,
        lons,
        lats,
        new_axis=0,
        chunks=((2,), lons.chunks[0], (handler.pixels,)),
        dtype=lons_like.dtype,
        meta=np.empty((0, 0, 0), dtype=lons_like.dtype),
    )
    # Built only for their names; satpy's whole-orbit task is never computed.
    shipped = eps_l1b._interpolate_20km_to_1km(lons_like, lats_like)
    names = [da.from_delayed(shipped[i], dtype=lons_like.dtype, shape=shape).name for i in (0, 1)]
    meta = np.empty((0, 0), dtype=lons_like.dtype)
    return tuple(
        both[i].rechunk(-1).map_blocks(_same, name=names[i], dtype=lons_like.dtype, meta=meta)
        for i in (0, 1)
    )


#: satpy's own methods, kept by :func:`use_blockwise_reader` when it replaces them.
_SATPY: dict[str, Any] = {}


def use_blockwise_reader() -> None:
    """Point satpy's EPS AVHRR reader at :func:`blockwise_interpolate`.

    satpy's ``CHUNK_SIZE`` is left alone: 2048 (decode chunks of 2048 rather than 8192
    lines) did not lower a full orbit's peak, and since the tie points' dask names follow
    their chunks, it would also change the stored ``area`` attribute.
    """
    from satpy.readers import eps_l1b

    if _SATPY:
        return
    cls = eps_l1b.EPSAVHRRFile
    _SATPY["_interpolate"] = cls._interpolate
    cls._interpolate = blockwise_interpolate


def native_mid_time(filename: str) -> pd.Timestamp | None:
    """Midpoint of an orbit from its product name, or None when the name does not parse."""
    match = _NATIVE_TIMES.search(pathlib.Path(filename).name)
    if match is None:
        return None
    start, end = (pd.to_datetime(t, format="%Y%m%d%H%M%S") for t in match.groups())
    return mid_time(start, end)


def pad_variable(var: xr.Variable, shape: Mapping[str, int], value: Any) -> xr.Variable:
    """Pad one variable as :meth:`GranuleProvider.fit_to_shape` pads it inside a dataset."""
    for dim, size in shape.items():
        current = var.sizes.get(dim, 0)
        if current == 0 or current >= size:
            continue
        var = var.pad(
            {dim: (0, size - current)}, mode="constant", constant_values=value, keep_attrs=True
        )
    return var


def spill_swath(
    ds: xr.Dataset, path: pathlib.Path, pad_to: Mapping[str, int] | None = None
) -> xr.Dataset:
    """``ds`` with its swath-sized arrays moved to a local zarr store and read back lazily.

    A partition holds several orbits of 37800 x 2048 pixels per variable; kept in memory,
    with the copies concatenation and sorting make, they peaked past 70 GB. Spilled, the
    partition is written to icechunk a chunk at a time. Values, dtypes, attributes and
    encodings are unchanged: the spill is uncompressed, declares no fill value and is read
    back without masking or decoding, and each array gets its own attributes and encoding
    back. The files live in the partition's temporary directory, which outlasts the write.

    With ``pad_to``, the result is what ``fit_to_shape(ds, pad_to)`` would have been spilled,
    but the swath arrays are padded and written one at a time, so the padded copy of the
    whole orbit never exists in memory.
    """
    big = [v for v in ds.data_vars if {"y", "x"} <= set(ds[v].dims)]
    if not big:
        return ds if pad_to is None else _pad_dataset(ds, pad_to)
    fills = pad_values(ds)
    rest = ds.drop_vars(big)
    if pad_to is not None:
        rest = _pad_dataset(rest, pad_to)
    variables = {}
    for i, v in enumerate(big):
        var = ds[v].variable
        if pad_to is not None:
            var = pad_variable(var, pad_to, fills[v])
        variables[v] = (dict(var.attrs), dict(var.encoding))
        # A bare array: no coordinates, attributes or encodings to carry into the spill
        # (and the source dataset's variables are left untouched).
        part = xr.Dataset({v: xr.Variable(var.dims, var.data)})
        part.to_zarr(
            path,
            mode="w" if i == 0 else "a",
            consolidated=False,
            zarr_format=3,
            encoding={v: {"_FillValue": None, "compressors": None, "chunks": var.shape}},
        )
        del part, var
    back = xr.open_zarr(
        path, consolidated=False, chunks={}, mask_and_scale=False, decode_times=False
    )
    out = rest.copy()
    for v in big:
        lazy = back[v].variable
        lazy.attrs, lazy.encoding = variables[v]
        out[v] = lazy
    out = out[list(ds.variables)]  # the source's order, as ``ds.copy()`` kept it
    out.attrs = dict(ds.attrs)
    out.encoding = dict(ds.encoding)
    return out


def _pad_dataset(ds: xr.Dataset, shape: Mapping[str, int]) -> xr.Dataset:
    """The padding half of :meth:`GranuleProvider.fit_to_shape`."""
    for dim, size in shape.items():
        ds = pad_dim(ds, dim, size, constant_values=pad_values(ds))
    return ds


class MetopAvhrrProvider(EumdacProvider):
    """AVHRR level 1B imagery for the MetOp series."""

    name = "metop_avhrr"
    append_dim = "time"
    store_prefix = "bkr/polar/metop_avhrr.icechunk"
    collection_id = "EO:EUM:DAT:METOP:AVHRRL1"
    window = pd.Timedelta(4, "h")
    swath_shape = SWATH_SHAPE

    def process_granule(self, filename: str) -> xr.Dataset:
        """Read one AVHRR orbit into a single-timestep dataset."""
        from satpy import Scene

        use_blockwise_reader()
        scene = Scene([filename], reader="avhrr_l1b_eps")
        scene.load(AVHRR_VARIABLES)
        ds = scene.to_xarray_dataset()

        longitude, latitude = scene[AVHRR_VARIABLES[0]].attrs["area"].get_lonlats()
        ds["latitude"] = (("y", "x"), latitude)
        ds["longitude"] = (("y", "x"), longitude)

        start = pd.Timestamp(ds.attrs["start_time"])
        end = pd.Timestamp(ds.attrs["end_time"])
        ds = ds.expand_dims("time").assign_coords(time=[mid_time(start, end)])
        ds["start_time"] = xr.DataArray([start], dims=["time"]).astype("datetime64[ns]")
        ds["end_time"] = xr.DataArray([end], dims=["time"]).astype("datetime64[ns]")
        ds["platform_name"] = xr.DataArray([str(ds.attrs["platform_name"])], dims=["time"])

        # Cast inside the lazy graph and load once: loading at satpy's precision first held
        # every channel at full width and then again cast.
        for var in list(ds.data_vars):
            if var in ("latitude", "longitude"):
                ds[var] = ds[var].astype(np.float32)
            elif var not in FULL_PRECISION:
                ds[var] = ds[var].astype(np.float16)
        ds = ds.load()

        ds = serialize_dataset_attrs(ds, drop=("start_time", "end_time", "platform_name"))
        return ds.drop_vars("crs", errors="ignore")

    def align(self, ds: xr.Dataset) -> xr.Dataset | None:
        """Pad an orbit to :attr:`swath_shape`, or return None if it is larger than that."""
        return self.fit_to_shape(ds, self.swath_shape)

    def fits(self, ds: xr.Dataset) -> bool:
        """Whether an orbit fits in :attr:`swath_shape`; :meth:`align` drops it otherwise."""
        for dim, size in self.swath_shape.items():
            if ds.sizes.get(dim, 0) > size:
                logger.warning(
                    f"{self.name}: granule has {dim}={ds.sizes[dim]} > {size}, skipping it"
                )
                return False
        return True

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Unpack, read, pad and concatenate every AVHRR orbit in the partition."""
        datasets = []
        swaths = self.workdir(temp_dir) / "swaths"
        start, end = self.partition_window(it)
        for native in self.iter_natives(input_files, temp_dir=temp_dir):
            middle = native_mid_time(native)
            if middle is not None and not start - SKIP_MARGIN <= middle < end + SKIP_MARGIN:
                logger.info(f"{self.name}: {native} is centred at {middle}, outside the window")
                continue
            try:
                granule = self.process_granule(native)
            except Exception as exc:  # noqa: BLE001 - one bad orbit must not lose the window
                logger.warning(f"{self.name}: {native} failed: {exc}")
                continue
            if self.fits(granule):
                path = swaths / f"{len(datasets)}.zarr"
                datasets.append(spill_swath(granule, path, pad_to=self.swath_shape))
            del granule

        ds = self.restrict_to_window(self.concat_granules(datasets), it)
        if ds.sizes.get(self.append_dim, 0) == 0:
            return ds
        return ds.chunk({"time": 1, "y": -1, "x": -1})

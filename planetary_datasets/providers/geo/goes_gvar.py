"""GVAR-era GOES imager full disks (GOES-8 to GOES-15), ordered from NOAA CLASS.

The NODD buckets start with GOES-16; the earlier imagers' GVAR data, 1994 to 2020, are
only in CLASS (product family ``GVAR_IMG``). One store per satellite,
``bkr/geo/gvar/goes<NN>_imager_fd.icechunk``, with one step along ``time`` per full-disk
scan. Partitions are days: each orders that day's full disks not yet stored.

**What is ordered.** Full-disk scans (coverage ``FD``) on every schedule, as NetCDF at 16
bits per pixel, with the visible band reduced by a factor of 4 to the infrared bands'
resolution so all bands share one grid, and every band the scan has. CLASS delivers each
scan as one NetCDF file per band (plus a ``.meta`` text file), each a McIDAS AREA converted to
NetCDF: ``data(time, yc, xc)`` with 2-D ``lat``/``lon`` and scalars describing the image
(``imageDate``, ``imageTime``, ``startLine``, ``startElem``, ``lineRes``, ``elemRes``,
``bands``).

**How it is stored.** Each scan is placed on a fixed canvas in the satellite's own image
coordinates (``line``/``element``, at visible resolution, stepping by
:data:`RESOLUTION`), so a pixel is the same scan position from one time to the next. The
canvas covers lines and elements 1 to :data:`CANVAS_LINES`/:data:`CANVAS_ELEMENTS`; a scan
that does not fit raises rather than being cropped. Per scan:

``band_<NN>``
    The detector counts exactly as CLASS delivers them (16-bit), uint16, 65535 where the
    scan has no data. Not calibrated. Band numbers are the imager's own: GOES-8 to
    GOES-11 have bands 1-5, GOES-12 to GOES-15 bands 1, 2, 3, 4 and 6.
``latitude``/``longitude``
    Per-pixel navigation from the file, float32, NaN off the scan and off the Earth. It
    changes whenever the satellite is repositioned, so it is kept per scan.
``start_line``/``start_element``
    The scan's exact upper-left image coordinate; the canvas rounds it down to
    :data:`RESOLUTION`.

Ordering needs a CLASS account (``CLASS_USERNAME`` / ``CLASS_PASSWORD``); see
:mod:`planetary_datasets.common.noaa_class`.
"""

from __future__ import annotations

import datetime
import pathlib
import re
import tarfile
from collections import defaultdict
from typing import ClassVar, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.noaa_class import Granule
from planetary_datasets.providers.noaa_class import NoaaClassProvider

#: Canvas step, in visible-resolution image coordinates (the infrared sampling).
RESOLUTION = 4

#: Canvas extent in visible-resolution image coordinates, from 1. Covers the GVAR imager
#: frame with margin; a scan reaching outside it raises.
CANVAS_LINES = 16384
CANVAS_ELEMENTS = 32768

#: Fill value of the band counts.
COUNT_FILL = np.uint16(65535)

#: Days each satellite's imager data may exist in CLASS, for the partition range.
#: Generous: a day with no full disks is an empty partition, not an error.
SATELLITE_DATES: Dict[int, Tuple[datetime.date, datetime.date]] = {
    8: (datetime.date(1994, 6, 1), datetime.date(2003, 5, 5)),
    9: (datetime.date(1995, 6, 1), datetime.date(2007, 6, 15)),
    10: (datetime.date(1997, 6, 1), datetime.date(2009, 12, 2)),
    11: (datetime.date(2000, 6, 1), datetime.date(2011, 12, 16)),
    12: (datetime.date(2001, 8, 1), datetime.date(2013, 8, 17)),
    13: (datetime.date(2006, 6, 1), datetime.date(2018, 1, 8)),
    14: (datetime.date(2009, 7, 1), datetime.date(2020, 3, 2)),
    15: (datetime.date(2010, 4, 1), datetime.date(2020, 3, 2)),
}

_FILE = re.compile(r"goes(\d{2})\.(\d{4})\.(\d{3})\.(\d{6})\.BAND_(\d{2})\.nc$", re.I)


def _scalar(ds: xr.Dataset, name: str) -> int:
    return int(np.asarray(ds[name].values).ravel()[0])


def image_time(ds: xr.Dataset) -> pd.Timestamp:
    """Nominal image time from McIDAS ``imageDate`` and ``imageTime`` (HHMMSS).

    ``imageDate`` is CCYYDDD in CLASS NetCDF (2010152) and CYYDDD in McIDAS AREA headers
    (110152, years since 1900); both are read.
    """
    date, hms = _scalar(ds, "imageDate"), _scalar(ds, "imageTime")
    year = date // 1000 if date >= 1_000_000 else 1900 + date // 1000
    day = pd.Timestamp(year=year, month=1, day=1) + pd.Timedelta(days=date % 1000 - 1)
    return day + pd.Timedelta(hours=hms // 10000, minutes=hms // 100 % 100, seconds=hms % 100)


def scan_key(path: str) -> Tuple[str, int]:
    """``(scan, band)`` from a CLASS GVAR NetCDF name like ``goes13.2010.151.234518.BAND_01.nc``."""
    match = _FILE.search(pathlib.Path(path).name)
    if not match:
        raise ValueError(f"not a CLASS GVAR imager NetCDF name: {path}")
    return ".".join(match.group(1, 2, 3, 4)), int(match.group(5))


def _counts(values: np.ndarray, path: str) -> np.ndarray:
    """Float counts as uint16, refusing anything that is not a 16-bit count."""
    finite = np.isfinite(values)
    v = values[finite]
    if v.size and (v.min() < 0 or v.max() >= COUNT_FILL or not np.array_equal(v, np.round(v))):
        raise ValueError(f"{path}: data are not 16-bit counts")
    out = np.full(values.shape, COUNT_FILL, dtype=np.uint16)
    out[finite] = v.astype(np.uint16)
    return out


def unpack(paths: Sequence[str]) -> List[str]:
    """The files inside CLASS's per-scan ``.tar`` deliveries; other paths pass through.

    Each tar is extracted next to itself, into a directory named after it, and removed.
    """
    out: List[str] = []
    for path in paths:
        if not path.endswith(".tar"):
            out.append(path)
            continue
        dest = pathlib.Path(path).with_suffix("")
        with tarfile.open(path) as tar:
            tar.extractall(dest, filter="data")
        out.extend(sorted(str(f) for f in dest.rglob("*") if f.is_file()))
        pathlib.Path(path).unlink()
    return out


class GoesGvarImagerProvider(NoaaClassProvider):
    """GVAR GOES imager full disks from NOAA CLASS, one store per satellite."""

    datatype_family: ClassVar[str] = "GVAR_IMG"
    append_dim = "time"

    #: Never rounded: these are counts and navigation.
    keepbits = None

    def __init__(self, satellite: int = 13, config=None):
        """Provider for GOES-``satellite`` (8 to 15)."""
        if satellite not in SATELLITE_DATES:
            raise ValueError(f"GVAR imager satellites are 8-15, not {satellite}")
        super().__init__(config)
        self.satellite = satellite

    @property
    def name(self) -> str:  # type: ignore[override]
        """Asset and log name."""
        return f"goes{self.satellite:02d}-gvar-imager"

    @property
    def store_prefix(self) -> str:  # type: ignore[override]
        """One store per satellite."""
        return f"bkr/geo/gvar/goes{self.satellite:02d}_imager_fd.icechunk"

    def search_criteria(self) -> Dict[str, Sequence[str]]:
        """This satellite's full disks."""
        return {"Satellite": [f"G{self.satellite:02d}"], "Coverage": ["FD"]}

    def order_options(self) -> Mapping[str, object]:
        """NetCDF, 16-bit, visible at the infrared resolution, all bands."""
        return {"format": "NetCDF", "bits": "16", "vis": str(RESOLUTION), "ir": "1"}

    def wanted(self, granule: Granule) -> bool:
        """Full disks of this satellite only (the search criteria, checked again)."""
        return granule.attributes.get("Satellite") == f"G{self.satellite:02d}" and (
            "(FD)" in granule.attributes.get("Coverage", "FD")
        )

    def fetch(
        self, it: pd.Timestamp, temp_dir: Optional[pathlib.Path] = None, **kwargs
    ) -> List[str]:
        """The day's band files.

        CLASS delivers a scan's bands as separate NetCDF files plus a ``.meta`` text
        file, which is dropped; a scan delivered as one ``.tar`` of them is unpacked.
        """
        return [f for f in unpack(super().fetch(it, temp_dir, **kwargs)) if _FILE.search(f)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: Optional[pathlib.Path] = None,
        **kwargs,
    ) -> xr.Dataset:
        """Put each scan's band files on the canvas, one step per scan.

        The canvases are built lazily, a scan at a time as the writer reaches them: a
        day's full disks on the canvas run to tens of GB.
        """
        import dask
        import dask.array as da

        scans: Dict[str, Dict[int, str]] = defaultdict(dict)
        for path in input_files:
            scan, band = scan_key(path)
            scans[scan][band] = path
        metas = [self._check_scan(bands) for _, bands in sorted(scans.items())]
        metas.sort(key=lambda m: m["time"])
        band_numbers = sorted({b for m in metas for b in m["bands"]})
        shape = (CANVAS_LINES // RESOLUTION, CANVAS_ELEMENTS // RESOLUTION)
        chunks = (1, *CHUNKS)

        def stack(kind: str, dtype, fill) -> da.Array:
            layers = []
            for m in metas:
                path = m["bands"].get(kind) if isinstance(kind, int) else m["first"]
                if path is None:
                    layers.append(da.full(shape, fill, dtype=dtype, chunks=CHUNKS))
                    continue
                task = dask.delayed(_canvas)(path, kind, m["window"], shape)
                layers.append(da.from_delayed(task, shape=shape, dtype=dtype))
            return da.stack(layers).rechunk(chunks)

        dims = ("time", "line", "element")
        data_vars = {}
        for band in band_numbers:
            data_vars[f"band_{band:02d}"] = xr.Variable(
                dims,
                stack(band, np.uint16, COUNT_FILL),
                attrs={
                    "long_name": f"GOES imager band {band} detector counts",
                    "units": "1",
                    "bits_per_pixel": 16,
                    "calibration": "none; raw GVAR counts as delivered by NOAA CLASS",
                },
                encoding={"_FillValue": COUNT_FILL},
            )
        for name, units in (("latitude", "degrees_north"), ("longitude", "degrees_east")):
            data_vars[name] = xr.Variable(
                dims, stack(name, np.float32, np.nan), attrs={"units": units}
            )
        ds = xr.Dataset(
            data_vars,
            coords={
                "time": [m["time"] for m in metas],
                "line": np.arange(shape[0], dtype=np.int32) * RESOLUTION + 1,
                "element": np.arange(shape[1], dtype=np.int32) * RESOLUTION + 1,
            },
        )
        ds["start_line"] = ("time", np.array([m["start"][0] for m in metas], dtype=np.int32))
        ds["start_element"] = ("time", np.array([m["start"][1] for m in metas], dtype=np.int32))
        ds["line"].attrs["long_name"] = "image line, visible-resolution coordinates"
        ds["element"].attrs["long_name"] = "image element, visible-resolution coordinates"
        ds.attrs.update(
            {
                "title": f"GOES-{self.satellite} imager full disk (GVAR), NOAA CLASS",
                "source": "NOAA CLASS GVAR_IMG",
                "platform": f"GOES-{self.satellite}",
            }
        )
        return ds

    @staticmethod
    def _check_scan(bands: Dict[int, str]) -> dict:
        """One scan's time and placement, checked to agree across its band files."""
        rows = CANVAS_LINES // RESOLUTION
        cols = CANVAS_ELEMENTS // RESOLUTION
        meta: dict = {"bands": bands, "first": bands[min(bands)]}
        for band, path in sorted(bands.items()):
            with xr.open_dataset(path, mask_and_scale=False) as src:
                res = (_scalar(src, "lineRes"), _scalar(src, "elemRes"))
                if res != (RESOLUTION, RESOLUTION):
                    raise ValueError(
                        f"{path}: resolution {res}, the canvas needs ({RESOLUTION}, "
                        f"{RESOLUTION}); check the order's vis/ir options"
                    )
                found = {
                    "time": image_time(src),
                    "start": (_scalar(src, "startLine"), _scalar(src, "startElem")),
                    "size": tuple(src["data"].shape[-2:]),
                }
            if "time" in meta and any(meta[k] != v for k, v in found.items()):
                raise ValueError(f"{path}: band {band} is not the same scan as the others")
            meta.update(found)
        r0 = (meta["start"][0] - 1) // RESOLUTION
        c0 = (meta["start"][1] - 1) // RESOLUTION
        n, m = meta["size"]
        if r0 < 0 or c0 < 0 or r0 + n > rows or c0 + m > cols:
            raise ValueError(
                f"{meta['first']}: scan at {meta['start']} {meta['size']} is off the canvas"
            )
        meta["window"] = (r0, c0, n, m)
        return meta


#: Chunk shape along ``line``/``element``; one scan per chunk along ``time``.
CHUNKS = (512, 512)


def _canvas(path: str, kind, window: Tuple[int, int, int, int], shape) -> np.ndarray:
    """One band (``kind`` an int) or navigation field of one scan on the canvas."""
    r0, c0, n, m = window
    with xr.open_dataset(path, mask_and_scale=False) as src:
        if isinstance(kind, int):
            out = np.full(shape, COUNT_FILL, dtype=np.uint16)
            data = np.asarray(src["data"].values, dtype=np.float64).reshape(n, m)
            out[r0 : r0 + n, c0 : c0 + m] = _counts(data, path)
            return out
        values = np.asarray(src["lat" if kind == "latitude" else "lon"].values, dtype=np.float32)
    # McIDAS marks pixels off the Earth with very large magnitudes.
    values[np.abs(values) > 360] = np.nan
    out = np.full(shape, np.nan, dtype=np.float32)
    out[r0 : r0 + n, c0 : c0 + m] = values
    return out

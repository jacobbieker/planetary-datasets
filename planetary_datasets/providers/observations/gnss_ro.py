"""GNSS radio-occultation profiles (COSMIC-2 and Metop) as an obs-native point table.

Source: the AWS Open Data "Earth Radio Occultation" archive ``s3://gnss-ro-data`` (us-east-1,
anonymous), ``contributed/v2.0/gnssro_<mission>_<centre>_l2a/YYYY/MM/DD/``: one NetCDF4 file
per occultation holding the Abel-retrieved bending angle and refractivity (level 2A). The
default products are COSMIC-2 as processed by UCAR (``cosmic2_ucar``) and Metop as processed
by the ROM SAF (``metop_romsaf``); ``metop_ucar`` and the other missions are selectable.

One row per retained profile level (the store is a *ragged table*: ``time`` repeats for every
level of a profile and ``profile_id`` groups the rows). Levels are thinned to at most one per
:attr:`GnssRoProvider.level_spacing_m` metres of altitude (native spacing is 10-100 m) because
the native 3,800 levels per COSMIC-2 profile carry far more rows than the roughly
100 m-1 km vertical resolution of the retrieval supports. Set ``level_spacing_m = 0`` to keep
every level.

Bending angle is indexed by impact parameter and refractivity by altitude in the source; both
arrays share the same level index, so each row carries the pair stored at that index. They are
not at the same height: ``impact_parameter - radius_of_curvature - geoid_undulation`` is the
impact height of the bending-angle value.

Licence: UCAR-processed data are CC BY 4.0 (https://www.ucar.edu/terms-of-use/data); the
ROM SAF products are CC BY 4.0 by EUMETSAT (https://rom-saf.eumetsat.int/). The store keeps
each profile's ``processing_center`` and ``data_use_license``. Cite :data:`CITATION`.
"""

from __future__ import annotations

import pathlib
import re
from concurrent.futures import ThreadPoolExecutor
from typing import List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.download import _with_retries
from planetary_datasets.common.row_dim import ROW_DIM
from planetary_datasets.providers.observations._points import PointObservationProvider

BUCKET = "gnss-ro-data"
ROOT = f"{BUCKET}/contributed/v2.0"
LEVEL = "l2a"
#: Mission/centre products read by default, newest archive first within a day.
DEFAULT_PRODUCTS = ("cosmic2_ucar", "metop_romsaf")
START = pd.Timestamp("2019-10-01")
#: Last day each product has in the AWS archive (checked 2026-12-27; it is not updated any more).
PRODUCT_END = {
    "cosmic2_ucar": pd.Timestamp("2025-07-29"),
    "metop_romsaf": pd.Timestamp("2025-06-30"),
    "metop_ucar": pd.Timestamp("2025-05-31"),
}
END = max(PRODUCT_END.values())
#: A profile's own time differs from the stamp in its file name by up to a few minutes
#: (measured: COSMIC-2 files stamped 00:00-00:02 hold profiles from 23:56-23:59 of the day
#: before, Metop files stamped 23:59 hold profiles up to 00:02 of the day after; about 0.1 %
#: of the files). Files within this margin of midnight in a neighbouring day's directory are
#: read too, so every profile lands in the partition of its own time.
EDGE_MARGIN = pd.Timedelta(minutes=10)
_STAMP = re.compile(r"-(\d{12})\.nc4$")
S3_OPTIONS = {"anon": True, "client_kwargs": {"region_name": "us-east-1"}}
LIST_ATTEMPTS = 4
READ_ATTEMPTS = 5
STRING_WIDTH = 24
CITATION = (
    "COSMIC-2 and Metop GNSS radio occultation level 2A bending angle and refractivity "
    "(version 2.0) from the Earth Radio Occultation archive in the AWS Registry of Open Data "
    "(managed by Verisk Atmospheric and Environmental Research; funded by NASA ESDS/ACCESS), "
    "https://registry.opendata.aws/gnss-ro-opendata/. Processing centres: UCAR COSMIC Data "
    "Analysis and Archive Center (COSMIC-2, doi:10.5067/XWYNF9VAP6TE) and EUMETSAT ROM SAF "
    "(Metop, doi:10.15770/EUM_SAF_GRM_0006)."
)
LICENSES = {
    "ucar": "CC BY 4.0 (https://www.ucar.edu/terms-of-use/data)",
    "romsaf": "CC BY 4.0 by EUMETSAT (https://rom-saf.eumetsat.int/)",
}

#: ``post_Abel`` variables, stored as float32 columns under the same name.
POST_ABEL = (
    "altitude",
    "geopotential",
    "latitude",
    "longitude",
    "refractivity",
    "dry_pressure",
    "quality",
)
#: ``pre_Abel`` variables indexed by the same level.
PRE_ABEL = (
    "impact_parameter",
    "bending_angle",
    "optimized_bending_angle",
    "bending_angle_uncertainty",
)
COLUMNS = (*POST_ABEL, *PRE_ABEL)
UNITS = {
    "altitude": "m",
    "geopotential": "J kg-1",
    "latitude": "degrees_north",
    "longitude": "degrees_east",
    "refractivity": "N-units",
    "dry_pressure": "Pa",
    "quality": "1",
    "impact_parameter": "m",
    "bending_angle": "rad",
    "optimized_bending_angle": "rad",
    "bending_angle_uncertainty": "rad",
}


def thin_levels(altitude: np.ndarray, spacing_m: float) -> np.ndarray:
    """Indices keeping the first level in every ``spacing_m`` altitude bin (all if 0)."""
    if spacing_m <= 0:
        return np.arange(altitude.size)
    bins = np.floor(np.asarray(altitude, dtype="float64") / spacing_m)
    _, first = np.unique(bins, return_index=True)
    return np.sort(first)


def read_profile(raw: bytes | str, spacing_m: float, profile_id: str) -> dict | None:
    """Decode one level-2A NetCDF4 profile into thinned column arrays.

    Args:
        raw: File contents, or a local path.
        spacing_m: Altitude spacing of the retained levels, 0 for all.
        profile_id: Identifier written to every row (the file's ``GranuleID``).

    Returns:
        A dict of equal-length arrays plus ``time`` and the profile's scalar metadata, or
        None when the profile has no usable level.
    """
    import netCDF4

    kwargs = {"memory": raw} if isinstance(raw, bytes) else {}
    path = "profile.nc4" if isinstance(raw, bytes) else raw
    with netCDF4.Dataset(path, **kwargs) as nc:
        post, pre = nc["post_Abel"], nc["pre_Abel"]
        altitude = np.ma.filled(post["altitude"][:].astype("float64"), np.nan)
        keep = np.flatnonzero(np.isfinite(altitude))
        keep = keep[thin_levels(altitude[keep], spacing_m)]
        if keep.size == 0:
            return None
        out = {}
        for name in POST_ABEL:
            out[name] = np.ma.filled(post[name][:].astype("float32"), np.nan)[keep]
        for name in PRE_ABEL:
            out[name] = np.ma.filled(pre[name][:].astype("float64"), np.nan)[keep]
        second = float(nc.getncattr("second"))
        stamp = pd.Timestamp(
            year=int(nc.getncattr("year")),
            month=int(nc.getncattr("month")),
            day=int(nc.getncattr("day")),
            hour=int(nc.getncattr("hour")),
            minute=int(nc.getncattr("minute")),
        ) + pd.Timedelta(second, unit="s")
        center = str(nc.getncattr("institution"))
        meta = {
            "mission": str(nc.getncattr("mission")),
            "receiver": str(nc.getncattr("receiver")),
            "transmitter": str(nc.getncattr("transmitter")),
            "processing_center": center,
            "data_use_license": LICENSES.get(center) or str(getattr(nc, "data_use_license", "")),
            "profile_id": profile_id,
            "setting": int(np.ma.filled(nc["setting"][:], -1)),
            "reference_latitude": float(nc["reference_latitude"][:]),
            "reference_longitude": float(nc["reference_longitude"][:]),
            "radius_of_curvature": float(pre["radius_of_curvature"][:]),
            "geoid_undulation": float(pre["geoid_undulation"][:]),
        }
    return {"time": stamp, "columns": out, "meta": meta}


def profiles_to_dataset(profiles: list[dict]) -> xr.Dataset:
    """Concatenate decoded profiles into one table along the repeating ``time`` dimension."""
    if not profiles:
        raise ValueError("no profiles to tabulate")
    profiles = sorted(profiles, key=lambda p: (p["time"], p["meta"]["profile_id"]))
    counts = np.array([p["columns"]["altitude"].size for p in profiles])
    repeat = lambda values: np.repeat(np.asarray(values), counts)  # noqa: E731
    data = {
        name: ("time", np.concatenate([p["columns"][name] for p in profiles])) for name in COLUMNS
    }
    for name in ("reference_latitude", "reference_longitude"):
        data[name] = ("time", repeat([p["meta"][name] for p in profiles]).astype("float32"))
    for name in ("radius_of_curvature", "geoid_undulation"):
        data[name] = ("time", repeat([p["meta"][name] for p in profiles]).astype("float64"))
    data["setting"] = ("time", repeat([p["meta"]["setting"] for p in profiles]).astype("int8"))
    data["level_index"] = (
        "time",
        np.concatenate([np.arange(n) for n in counts]).astype("int16"),
    )
    for name in ("mission", "receiver", "transmitter", "processing_center"):
        values = repeat([p["meta"][name] for p in profiles])
        data[name] = ("time", values.astype(f"<U{STRING_WIDTH}"))
    data["profile_id"] = (
        "time",
        repeat([p["meta"]["profile_id"] for p in profiles]).astype("<U64"),
    )
    times = np.repeat(
        np.array([p["time"].to_datetime64() for p in profiles], dtype="datetime64[ns]"), counts
    )
    ds = xr.Dataset(data, coords={"time": times})
    for name, unit in UNITS.items():
        ds[name].attrs["units"] = unit
    ds["altitude"].attrs["long_name"] = "altitude of the retained level (source post_Abel altitude)"
    ds["bending_angle"].attrs["long_name"] = "bending angle at the level's impact parameter"
    ds["quality"].attrs["comment"] = "UCAR quality flag; NaN where the centre gives none"
    ds["setting"].attrs["long_name"] = "1 setting occultation, 0 rising occultation"
    centers = sorted({p["meta"]["processing_center"] for p in profiles})
    ds.attrs = {
        "title": "GNSS radio occultation level 2A bending angle and refractivity profiles",
        "source": "AWS Registry of Open Data s3://gnss-ro-data (contributed/v2.0, level 2A)",
        "source_url": "https://registry.opendata.aws/gnss-ro-opendata/",
        "license": "CC BY 4.0 (UCAR COSMIC-2; EUMETSAT ROM SAF Metop); attribution required",
        "data_use_license": "; ".join(LICENSES[c] for c in centers if c in LICENSES),
        "attribution": CITATION,
        "layout": "one row per retained profile level; rows of a profile share time and "
        "profile_id; level_index counts retained levels from the lowest",
    }
    return ds


def _is_not_found(exc: BaseException) -> bool:
    """True only for a missing object or directory (HTTP 404)."""
    return isinstance(exc, FileNotFoundError)


class GnssRoProvider(PointObservationProvider):
    """Daily COSMIC-2 and Metop radio-occultation profiles from the AWS archive."""

    name = "gnss-ro"
    append_dim = "time"
    #: New stores put rows on an unindexed ``observation`` dimension (``common.row_dim``).
    row_dim = ROW_DIM
    store_prefix = "bkr/obs/gnss_ro_v2.icechunk"
    partition_freq = "D"
    #: Mission/centre products to read, ``<mission>_<centre>``.
    products: tuple[str, ...] = DEFAULT_PRODUCTS
    #: Altitude spacing of retained levels in metres (0 keeps every level).
    level_spacing_m = 250.0
    #: Threads fetching profile files.
    read_threads = 6

    def _fs(self):
        import s3fs

        return s3fs.S3FileSystem(**S3_OPTIONS)

    def _list(self, fs, product: str, day: pd.Timestamp) -> list[str]:
        """The ``.nc4`` keys of one product's day directory.

        A directory that does not exist (404) lists as empty. Every other failure, permission
        errors included, is retried and then raised, so a product is never dropped silently.
        """
        prefix = f"{ROOT}/gnssro_{product}_{LEVEL}/{day:%Y/%m/%d}/"
        found = _with_retries(
            lambda: fs.ls(prefix, detail=False),
            prefix,
            retries=LIST_ATTEMPTS,
            backoff=2.0,
            is_permanent=_is_not_found,
        )
        return [key for key in found or [] if key.endswith(".nc4")]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """List the files holding the day's profiles (as ``s3://`` URIs).

        The day's own directory plus the files of the neighbouring directories that are
        stamped within :data:`EDGE_MARGIN` of midnight, since their profiles may belong to
        this day. Nothing is returned beyond the archive's last day (:data:`END`).
        """
        start, _ = self.partition_bounds(it)
        if start < START or start > END:
            return []
        fs = self._fs()
        files: list[str] = []
        for product in self.products:
            last = PRODUCT_END.get(product, END)
            for offset in (-1, 0, 1):
                day = start + pd.Timedelta(days=offset)
                # The directory after the product's last day can still hold files stamped just
                # after midnight whose profiles belong to that last day.
                if day > last + pd.Timedelta(days=1):
                    continue
                for key in self._list(fs, product, day):
                    stamp = _STAMP.search(key)
                    if offset and not (stamp and self._near_midnight(stamp.group(1), start)):
                        continue
                    files.append(f"s3://{key}")
        return sorted(files)

    @staticmethod
    def _near_midnight(stamp: str, day: pd.Timestamp) -> bool:
        """True when a ``YYYYMMDDhhmm`` file stamp is within the margin of ``day``'s ends."""
        moment = pd.Timestamp(
            year=int(stamp[:4]),
            month=int(stamp[4:6]),
            day=int(stamp[6:8]),
            hour=int(stamp[8:10]),
            minute=int(stamp[10:12]),
        )
        return day - EDGE_MARGIN <= moment < day + pd.Timedelta(days=1) + EDGE_MARGIN

    def _read_bytes(self, uri: str) -> bytes | None:
        """The object's bytes, retried; None only when it is gone (404).

        401/403 (``PermissionError``), timeouts and 5xx are retried and then raised: the
        shared ``read_bytes`` helper treats denials as "unavailable" and would let a denied
        file pass for a missing one.
        """
        fs = self._fs()
        return _with_retries(
            lambda: fs.cat_file(uri.removeprefix("s3://")),
            uri,
            retries=READ_ATTEMPTS,
            backoff=2.0,
            is_permanent=_is_not_found,
        )

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Decode the profiles into the level table, clipped to the day.

        A listed file that is gone (404) is skipped and counted; any other failure to read
        or decode a file fails the partition, so a short day is never marked done.
        """
        profiles, gone = [], []
        # netCDF4/HDF5 is not thread-safe: only the S3 reads overlap, decoding stays on
        # the calling thread.
        with ThreadPoolExecutor(self.read_threads) as pool:
            for uri, raw in zip(input_files, pool.map(self._read_bytes, input_files)):
                if raw is None:
                    gone.append(uri)
                    continue
                profile_id = pathlib.PurePosixPath(uri).name.removesuffix(".nc4")
                try:
                    decoded = read_profile(raw, self.level_spacing_m, profile_id)
                except (OSError, KeyError, ValueError, AttributeError) as exc:
                    raise RuntimeError(f"{self.name}: cannot decode {uri}: {exc}") from exc
                if decoded:
                    profiles.append(decoded)
        if gone:
            logger.warning(f"{self.name}: {len(gone)} listed files returned 404, e.g. {gone[0]}")
        start, end = self.partition_bounds(it)
        in_window = [p for p in profiles if start <= p["time"] < end]
        if not in_window:
            raise ValueError(f"no radio-occultation profiles in {start} .. {end}")
        ds = profiles_to_dataset(in_window)
        return ds.chunk({"time": ds.sizes["time"]})


__all__ = ["GnssRoProvider", "read_profile", "profiles_to_dataset", "thin_levels"]

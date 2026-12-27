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
from concurrent.futures import ThreadPoolExecutor
from typing import List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

BUCKET = "gnss-ro-data"
ROOT = f"{BUCKET}/contributed/v2.0"
LEVEL = "l2a"
#: Mission/centre products read by default, newest archive first within a day.
DEFAULT_PRODUCTS = ("cosmic2_ucar", "metop_romsaf")
START = pd.Timestamp("2019-10-01")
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


class GnssRoProvider(PointObservationProvider):
    """Daily COSMIC-2 and Metop radio-occultation profiles from the AWS archive."""

    name = "gnss-ro"
    append_dim = "time"
    store_prefix = "bkr/obs/gnss_ro.icechunk"
    partition_freq = "D"
    #: Mission/centre products to read, ``<mission>_<centre>``.
    products: tuple[str, ...] = DEFAULT_PRODUCTS
    #: Altitude spacing of retained levels in metres (0 keeps every level).
    level_spacing_m = 250.0
    #: Threads fetching profile files.
    read_threads = 6

    def _fs(self):
        import s3fs

        return s3fs.S3FileSystem(anon=True, client_kwargs={"region_name": "us-east-1"})

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """List the day's profile files (as ``s3://`` URIs) of every selected product."""
        start, _ = self.partition_bounds(it)
        if start < START:
            return []
        fs = self._fs()
        files: list[str] = []
        for product in self.products:
            prefix = f"{ROOT}/gnssro_{product}_{LEVEL}/{start:%Y/%m/%d}/"
            try:
                found = fs.ls(prefix, detail=False)
            except FileNotFoundError:
                continue
            files.extend(f"s3://{key}" for key in found if key.endswith(".nc4"))
        return sorted(files)

    def _download(self, fs, uri: str) -> tuple[str, bytes] | None:
        """Read one profile file's bytes, or None when the object cannot be read."""
        key = uri.removeprefix("s3://")
        try:
            with fs.open(key, "rb") as handle:
                return key, handle.read()
        except OSError as exc:
            logger.warning(f"{self.name}: skipping unreadable profile {key}: {exc}")
            return None

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Decode the day's profiles into the level table, clipped to the day."""
        fs = self._fs()
        profiles = []
        # netCDF4/HDF5 is not thread-safe: only the S3 reads overlap, decoding stays on
        # the calling thread.
        with ThreadPoolExecutor(self.read_threads) as pool:
            for item in pool.map(lambda uri: self._download(fs, uri), input_files):
                if item is None:
                    continue
                key, raw = item
                profile_id = pathlib.PurePosixPath(key).name.removesuffix(".nc4")
                try:
                    decoded = read_profile(raw, self.level_spacing_m, profile_id)
                except (OSError, KeyError, ValueError, AttributeError) as exc:
                    logger.warning(f"{self.name}: skipping undecodable profile {key}: {exc}")
                    continue
                if decoded:
                    profiles.append(decoded)
        start, end = self.partition_bounds(it)
        ds = clip_to_window(profiles_to_dataset(profiles), start, end)
        if ds.sizes["time"] == 0:
            raise ValueError(f"no radio-occultation levels in {start} .. {end}")
        return ds.chunk({"time": min(500_000, ds.sizes["time"])})


__all__ = ["GnssRoProvider", "read_profile", "profiles_to_dataset", "thin_levels"]

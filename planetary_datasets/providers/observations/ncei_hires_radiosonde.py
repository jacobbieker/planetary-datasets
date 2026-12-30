"""High-resolution radiosonde ascents from NCEI's BUFR archives.

One row per *level* of an ascent, on a ragged ``time`` dimension: the absolute time of the
level (launch time plus the per-level time offset the sonde reports, 1-2 s apart), the
drifted position, pressure, geopotential height, temperature, dewpoint, wind and the
vertical-sounding significance flags. Rows of one ascent are contiguous; the ascent is
identified by ``launch_time`` plus ``station_id``.

Source
    NOAA NCEI "ECMWF global upper-air BUFR" archive,
    ``https://www.ncei.noaa.gov/data/ecmwf-global-upper-air-bufr/archive/``, one
    ``Upperair-BUFR_ECMWF_dYYYYMM_c*.tar.gz`` per month from 2014-10, about 2.5 GB each.
    ECMWF collects the global radiosonde BUFR stream; each tar holds one file per
    synoptic hour. A file mixes (a) native high-resolution BUFR reports (template
    3 09 057, valid per-level time displacements) and (b) traditional alphanumeric
    reports re-encoded to BUFR. Only (a) is decoded here: a report is kept when it
    has more than :data:`MIN_LEVELS` levels with a valid time offset. Where an ascent was
    sent twice (surface to 100 hPa, and the whole profile) the longer report is kept.

Units are SI: pressure in Pa, geopotential height in m, temperature and dewpoint in K,
wind in m s-1 and degrees, time offset in s, positions in degrees. ``u_wind`` and
``v_wind`` are derived from direction and speed. Relative humidity is not stored: the
reports carry dewpoint, and a humidity formula would be an assumption of the reader's.
``sounding_significance`` is the BUFR 0 08 042 flag word as reported. The last levels of
a report that the sonde sends as a second block (for example the termination level) have
no temperature or wind and carry ``is_extra_level``.

Licence: NCEI metadata record gov.noaa.ncdc:C01549 states "Cite this dataset when used as a
source" and a no-warranty liability notice; it sets no other use restriction. NOAA data are
free for download. The station positions ECMWF appends come from the WMO list.
"""

from __future__ import annotations

import pathlib
import re
import shutil
import tarfile
from typing import Callable, List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.common.row_dim import ROW_DIM
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    stored_windows,
)

ARCHIVE_URL = "https://www.ncei.noaa.gov/data/ecmwf-global-upper-air-bufr/archive"
USER_AGENT = "planetary-datasets (ncei hires radiosonde)"
#: First month of the ECMWF archive at NCEI.
ARCHIVE_START = pd.Timestamp("2014-10-01")
#: Reports with at most this many timed levels are not high resolution and are skipped.
MIN_LEVELS = 300
#: Rows per zarr chunk.
CHUNK_ROWS = 1_000_000

_INT_MISSING = 2147483647
_FLOAT_MISSING = 1e90
#: Key stems repeated once per level.
LEVEL_KEYS = (
    "timePeriod",
    "extendedVerticalSoundingSignificance",
    "pressure",
    "nonCoordinateGeopotentialHeight",
    "latitudeDisplacement",
    "longitudeDisplacement",
    "airTemperature",
    "dewpointTemperature",
    "windDirection",
    "windSpeed",
)
_FILE_DAY = re.compile(r"(\d{4})(\d{2})(\d{2})(\d{2})\.[A-Z0-9]+\.DAT$")


def _clean(values: np.ndarray) -> np.ndarray:
    """``values`` as float64 with BUFR missing values as NaN."""
    out = np.asarray(values, dtype="float64")
    return np.where(
        np.abs(out) >= _FLOAT_MISSING, np.nan, np.where(out == _INT_MISSING, np.nan, out)
    )


def _scalar(get: Callable[[str], np.ndarray], key: str, index: int = 0):
    """The ``index``-th value of ``key``; None when the key is absent or missing."""
    try:
        values = get(key)
    except Exception:  # eccodes raises its own KeyValueNotFoundError
        return None
    if len(values) <= index:
        return None
    value = values[index]
    if isinstance(value, (bytes, str)):
        return str(value).strip() or None
    if value == _INT_MISSING or abs(float(value)) >= _FLOAT_MISSING:
        return None
    return value


def decode_report(get: Callable[[str], np.ndarray]) -> dict | None:
    """One native high-resolution report as a dict of per-level arrays and scalars.

    Args:
        get: ``key -> array`` accessor over an unpacked BUFR message (``codes_get_array``).

    Returns:
        None when the report is not high resolution: no per-level times, or at most
        :data:`MIN_LEVELS` of them.
    """
    try:
        pressure = _clean(get("pressure"))
    except Exception:
        return None
    total = len(pressure)
    if total <= MIN_LEVELS:
        return None
    levels = {"pressure": pressure.astype("float32")}
    for key in LEVEL_KEYS:
        if key == "pressure":
            continue
        try:
            values = _clean(get(key))
        except Exception:
            values = np.full(0, np.nan)
        if len(values) > total:
            return None
        # The second block (termination levels) repeats only time, flags, pressure and
        # displacements, so the other keys are shorter and end where it begins.
        levels[key] = np.concatenate([values, np.full(total - len(values), np.nan)]).astype(
            "float32"
        )
    if int(np.isfinite(levels["timePeriod"]).sum()) <= MIN_LEVELS:
        return None
    main = None
    try:
        main = int(get("extendedDelayedDescriptorReplicationFactor")[0])
    except Exception:
        pass
    parts = [_scalar(get, name) for name in ("year", "month", "day", "hour", "minute", "second")]
    if any(p is None for p in parts):
        return None
    launch = pd.Timestamp(*(int(p) for p in parts))
    latitude, longitude = _scalar(get, "latitude"), _scalar(get, "longitude")
    if latitude is None or longitude is None:
        latitude, longitude = _scalar(get, "latitude", 1), _scalar(get, "longitude", 1)
    if latitude is None or longitude is None:
        return None
    block, number = _scalar(get, "blockNumber"), _scalar(get, "stationNumber")
    wmo_id = (
        f"{int(block):02d}{int(number):03d}" if block is not None and number is not None else ""
    )
    wigos = _scalar(get, "wigosLocalIdentifierCharacter") or ""
    mobile = _scalar(get, "shipOrMobileLandStationIdentifier") or ""
    return {
        "levels": levels,
        "main_levels": main if main is not None else total,
        "launch_time": launch,
        "launch_latitude": float(latitude),
        "launch_longitude": float(longitude),
        "station_altitude": _scalar(get, "heightOfStationGroundAboveMeanSeaLevel"),
        "wmo_id": wmo_id,
        "station_id": wmo_id or mobile or wigos,
        "radiosonde_type": _scalar(get, "radiosondeType"),
        "software": _scalar(get, "softwareVersionNumber") or "",
    }


def source_day(path: str | pathlib.Path) -> pd.Timestamp | None:
    """The day a BUFR file is named for (not necessarily the day of its launches)."""
    found = _FILE_DAY.search(pathlib.Path(path).name)
    if not found:
        return None
    return pd.Timestamp(int(found.group(1)), int(found.group(2)), int(found.group(3)))


def read_reports(path: str | pathlib.Path) -> tuple[List[dict], int]:
    """Every high-resolution report in a BUFR file, and how many messages it held."""
    import eccodes

    reports, count = [], 0
    with open(path, "rb") as handle:
        while True:
            message = eccodes.codes_bufr_new_from_file(handle)
            if message is None:
                break
            count += 1
            try:
                eccodes.codes_set(message, "unpack", 1)
                if eccodes.codes_get(message, "numberOfSubsets") != 1:
                    continue
                report = decode_report(lambda key: eccodes.codes_get_array(message, key))
            except Exception as exc:  # an undecodable message must not stop the file
                logger.debug(f"{path}: skipping a message ({type(exc).__name__}: {exc})")
                continue
            finally:
                eccodes.codes_release(message)
            if report is not None:
                report["source_day"] = source_day(path)
                reports.append(report)
    return reports, count


def keep_longest(reports: List[dict]) -> List[dict]:
    """One report per ascent: the one with most levels for each station and launch time."""
    best: dict[tuple, dict] = {}
    for report in reports:
        key = (report["station_id"], report["launch_time"].floor("min"))
        held = best.get(key)
        if held is None or len(report["levels"]["pressure"]) > len(held["levels"]["pressure"]):
            best[key] = report
    return list(best.values())


def reports_to_dataset(reports: List[dict]) -> xr.Dataset:
    """Shape decoded reports into the store's per-level layout, ordered by time."""
    if not reports:
        raise ValueError("no high-resolution reports to shape")
    reports = sorted(reports, key=lambda r: (r["launch_time"], r["station_id"]))
    sizes = [len(r["levels"]["pressure"]) for r in reports]

    def per_level(key: str) -> np.ndarray:
        return np.concatenate([r["levels"][key] for r in reports])

    def per_report(key: str, dtype="float64") -> np.ndarray:
        values = [np.nan if r[key] is None else r[key] for r in reports]
        return np.repeat(np.asarray(values, dtype=dtype), sizes)

    def per_report_text(key: str, width: int = 32) -> np.ndarray:
        return np.repeat(np.asarray([r[key] for r in reports], dtype=f"<U{width}"), sizes)

    launch = np.repeat(
        np.asarray([r["launch_time"].to_datetime64() for r in reports], dtype="datetime64[ns]"),
        sizes,
    )
    offset = per_level("timePeriod")
    time = launch + np.where(np.isnan(offset), 0, offset).astype("int64").astype(
        "timedelta64[s]"
    ).astype("timedelta64[ns]")
    file_day = np.repeat(
        np.asarray(
            [(r.get("source_day") or r["launch_time"].floor("D")).to_datetime64() for r in reports],
            dtype="datetime64[ns]",
        ),
        sizes,
    ).astype("datetime64[D]")
    extra = np.concatenate([np.arange(n) >= r["main_levels"] for r, n in zip(reports, sizes)])
    direction, speed = per_level("windDirection"), per_level("windSpeed")
    radians = np.deg2rad(direction)
    significance = per_level("extendedVerticalSoundingSignificance")
    f32 = "float32"
    data = {
        "launch_time": ("time", launch),
        "time_offset": ("time", offset.astype(f32)),
        "latitude": ("time", per_report("launch_latitude") + per_level("latitudeDisplacement")),
        "longitude": ("time", per_report("launch_longitude") + per_level("longitudeDisplacement")),
        "pressure": ("time", per_level("pressure").astype(f32)),
        "geopotential_height": ("time", per_level("nonCoordinateGeopotentialHeight").astype(f32)),
        "temperature": ("time", per_level("airTemperature").astype(f32)),
        "dewpoint": ("time", per_level("dewpointTemperature").astype(f32)),
        "wind_direction": ("time", direction.astype(f32)),
        "wind_speed": ("time", speed.astype(f32)),
        "u_wind": ("time", (-speed * np.sin(radians)).astype(f32)),
        "v_wind": ("time", (-speed * np.cos(radians)).astype(f32)),
        "sounding_significance": (
            "time",
            np.where(np.isnan(significance), -1, significance).astype("int32"),
        ),
        "is_extra_level": ("time", extra),
        "source_day": ("time", file_day),
        "station_id": ("time", per_report_text("station_id")),
        "wmo_id": ("time", per_report_text("wmo_id", 8)),
        "station_altitude": ("time", per_report("station_altitude").astype(f32)),
        "radiosonde_type": (
            "time",
            np.where(
                np.isnan(per_report("radiosonde_type")), -1, per_report("radiosonde_type")
            ).astype("int16"),
        ),
        "software": ("time", per_report_text("software")),
    }
    blank = np.all(
        [np.isnan(per_level(key)) for key in ("pressure", "airTemperature", "windSpeed")]
        + [np.isnan(per_level("nonCoordinateGeopotentialHeight"))],
        axis=0,
    )
    order = np.flatnonzero(~blank)
    order = order[np.argsort(time[order], kind="stable")]
    ds = xr.Dataset(
        {name: (dims, values[order]) for name, (dims, values) in data.items()},
        coords={"time": ("time", time[order])},
        attrs={
            "source": "NOAA NCEI global upper-air BUFR archive from ECMWF (hi-res reports)",
            "source_url": ARCHIVE_URL + "/",
            "license": "NOAA NCEI open data: cite the dataset when used as a source",
            "attribution": "NOAA NCEI, dataset C01549; reports collected by ECMWF",
            "reference": "Ingleby et al. 2016, BAMS 97, 2149, doi:10.1175/BAMS-D-15-00169.1",
            "remarks": "relative humidity not stored; u_wind/v_wind derived from direction, speed",
        },
    )
    for name, units in {
        "time_offset": "s",
        "latitude": "degrees_north",
        "longitude": "degrees_east",
        "pressure": "Pa",
        "geopotential_height": "m",
        "temperature": "K",
        "dewpoint": "K",
        "wind_direction": "degree",
        "wind_speed": "m s-1",
        "u_wind": "m s-1",
        "v_wind": "m s-1",
        "station_altitude": "m",
    }.items():
        ds[name].attrs["units"] = units
    return ds


class NCEIHiresRadiosondeProvider(PointObservationProvider):
    """Daily high-resolution radiosonde levels from NCEI's ECMWF BUFR archive.

    A partition is one day of the monthly tar's four synoptic-hour files. The month's
    tar is downloaded and unpacked once into ``<data_dir>/ncei_hires/<YYYYMM>`` and
    reused by the day partitions; unpacking another month removes the older month dir
    (see :meth:`release_month`).
    """

    name = "ncei_hires_radiosonde"
    append_dim = "time"
    #: New stores put rows on an unindexed ``observation`` dimension (``common.row_dim``).
    row_dim = ROW_DIM
    store_prefix = "bkr/obs/ncei_hires_radiosonde.icechunk"
    partition_freq = "D"

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """The days whose source files are not yet stored.

        Answered from ``source_day``, the day of the file a level came from, because a
        day's 00 UTC file holds the previous evening's launches: asking the observation
        times would count a day as stored once its successor was.
        """
        desired = list(desired)
        windows = [self.partition_bounds(it) for it in desired]
        covered = stored_windows(self.get_icechunk_repo(), windows, append_dim="source_day")
        return [it for it, done in zip(desired, covered) if not done]

    def month_dir(self, month: pd.Timestamp) -> pathlib.Path:
        """Where a month's unpacked files live."""
        return self.local_dir("ncei_hires") / f"{month:%Y%m}"

    def release_month(self, month: pd.Timestamp) -> None:
        """Delete a month's downloaded and unpacked files."""
        shutil.rmtree(self.month_dir(month), ignore_errors=True)

    def _unpack_month(self, month: pd.Timestamp) -> pathlib.Path:
        target = self.month_dir(month)
        done = target / ".complete"
        if done.exists():
            return target
        for old in target.parent.iterdir():
            if old.is_dir() and old != target:
                shutil.rmtree(old, ignore_errors=True)
        shutil.rmtree(target, ignore_errors=True)
        target.mkdir(parents=True)
        listing = requests.get(ARCHIVE_URL + "/", headers={"User-Agent": USER_AGENT}, timeout=120)
        listing.raise_for_status()
        found = re.findall(rf"Upperair-BUFR_ECMWF_d{month:%Y%m}_c\d+\.tar\.gz", listing.text)
        if not found:
            raise FileNotFoundError(f"NCEI archive holds no tar for {month:%Y-%m}")
        tar_path = target / "month.tar.gz"
        with requests.get(
            f"{ARCHIVE_URL}/{found[-1]}",
            stream=True,
            headers={"User-Agent": USER_AGENT},
            timeout=300,
        ) as response:
            response.raise_for_status()
            with open(tar_path, "wb") as out:
                shutil.copyfileobj(response.raw, out, 1 << 20)
        with tarfile.open(tar_path) as tar:
            for member in tar:
                if member.isfile() and _FILE_DAY.search(member.name):
                    member.name = pathlib.Path(member.name).name
                    tar.extract(member, target, filter="data")
        tar_path.unlink()
        done.touch()
        return target

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The BUFR files named for the day; ``[]`` when the archive has none."""
        start, _ = self.partition_bounds(it)
        target = self._unpack_month(start.replace(day=1))
        files = []
        for path in sorted(target.glob("*.DAT")):
            found = _FILE_DAY.search(path.name)
            if found and (int(found.group(1)), int(found.group(2)), int(found.group(3))) == (
                start.year,
                start.month,
                start.day,
            ):
                files.append(str(path))
        return files

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Decode the day's files into one level table."""
        reports: List[dict] = []
        total = 0
        for path in input_files:
            found, count = read_reports(path)
            reports += found
            total += count
        reports = keep_longest(reports)
        logger.info(f"{self.name}: {len(reports)} high-resolution ascents of {total} messages")
        if not reports:
            raise ValueError(f"{input_files} hold no high-resolution reports")
        ds = reports_to_dataset(reports)
        # In-memory arrays with a fixed zarr chunk: dask chunks cannot be appended at an offset
        # that is not a multiple of the stored chunk, and a day never ends on one.
        for name in ds.variables:
            ds[name].encoding["chunks"] = (CHUNK_ROWS,)
        return ds

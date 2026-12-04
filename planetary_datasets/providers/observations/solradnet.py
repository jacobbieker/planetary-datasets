"""AERONET SolRad-Net surface solar flux, pulled site by site, into one ragged store.

SolRad-Net is AERONET's solar flux network: broadband and filtered pyranometers, PAR,
UV-A and UV-B sensors, mostly at AERONET sun-photometer sites (~50 sites, 1999 onwards).
Unlike AERONET's aerosol products it has no "download all sites" file and no web
service: the only way to the data is the per-site download page,
``/cgi-bin/print_warning_flux``, which shows the network's data-use notice and builds a
ZIP for one site, sensor, level and date range under ``/zip_files_flux/``. The ZIP is
named after the dates and site only and is gone shortly after, so it is fetched straight
after its page, one request at a time.

Each ZIP holds one comma-separated text file of every measurement (``ALLPOINTS``,
typically every 2 minutes)::

    Level 1.5. Screened data.<p>...
    Location=GSFC,long=-76.840,lat=38.992,elev=87,Nmeas=452,PI=...,Email=...
    Pyranometer, Solar Flux Level 1.5,All Points
    Date(dd/mm/yyyy),Time(hh:mm:ss),JulianDay,SolarFlux[W/m^2],Solar_Zenith_Angle
    01:06:2008,09:34:00,153.398611,0.000000,92.411546

Level 1.5 (screened for anomalies, published within about a week) is copied by default;
Level 1.0 is unscreened and Level 2.0 (final calibration) is sparse. Values are kept
exactly as published (float64: six decimals), negative night-time offsets included.

Terms. The page states the data are public domain, contributed by the AERONET/SolRad-Net
federation, but that each site's principal investigator has priority use, should be told
of other uses and offered co-authorship where the data are central to a paper. There is no
formal licence. ``pi`` and ``pi_email`` are kept per series, and the store attributes
repeat the notice.

Layout (like :mod:`~planetary_datasets.providers.observations.openaq`), in
``bkr/obs/solradnet.icechunk``:

* ``observation``: ``time`` (UTC), ``series_index``, ``flux`` and ``solar_zenith_angle``
  (and any further column a file has, snake-cased). Within a month the rows are ordered by
  time, then series.
* ``series``: one row per site, sensor and position: ``site``, ``sensor_code``
  (:data:`SENSORS`), ``sensor``, ``flux_units``, ``level``, ``latitude``, ``longitude``,
  ``elevation``, ``pi``, ``pi_email``.
* ``day``: ``day_date``, ``day_start``, ``day_count``; :func:`open_solradnet` reads only the
  days asked for.

Partitions are calendar months (ledgered), written :data:`SETTLE_DAYS` after the month
ends. A month costs two requests per site and sensor that the network lists, ~130.
"""

from __future__ import annotations

import io
import pathlib
import re
import time
import zipfile
from typing import Dict, Iterable, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = "https://aeronet.gsfc.nasa.gov"
STORE_PREFIX = "bkr/obs/solradnet.icechunk"
FIRST_MONTH = "1999-01-01"
#: Days after a month's end before it is pulled: Level 1.5 is out within about a week.
SETTLE_DAYS = 10
#: Seconds between requests to the AERONET server.
REQUEST_PAUSE = 1.0
#: Seconds a sensor's site list is reused for.
SITES_TTL = 24 * 3600
#: :meth:`SolRadNetProvider.fetch`'s input for a settled month with no data at all.
EMPTY_SOURCE = "empty:"
#: SolRad-Net's sensor codes (``shef_code``).
SENSORS = {
    "P": "pyranometer",
    "E": "PAR energy",
    "K": "filtered pyranometer",
    "F": "PAR quantum",
    "A": "UV-A",
    "B": "UV-B",
    "D": "diffuse pyranometer",
}
#: Query flag, and map ``level`` argument, of each quality level.
LEVELS = {"1.0": ("LEV10", 1), "1.5": ("LEV15", 2), "2.0": ("LEV20", 3)}
NO_DATA = "No data is available"
TERMS = (
    "Public domain data contributed by the International AERONET/SolRad-Net Federation. "
    "Each site's principal investigator (series variables pi, pi_email) has priority use "
    "and should be informed of other uses; offer co-authorship where the data are a "
    "principal component of a paper. See https://aeronet.gsfc.nasa.gov/new_web/data_usage.html"
)
SERIES_COLUMNS = (
    "site",
    "sensor_code",
    "sensor",
    "flux_units",
    "level",
    "latitude",
    "longitude",
    "elevation",
    "pi",
    "pi_email",
)
DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "measurement time, UTC"},
    "series_index": {"long_name": "row of this measurement's series on the series dimension"},
    "flux": {"long_name": "measured flux, in the series' flux_units"},
    "solar_zenith_angle": {"units": "degree", "long_name": "solar zenith angle"},
    "site": {"long_name": "AERONET site name"},
    "sensor_code": {"long_name": "SolRad-Net sensor code (shef_code)"},
    "sensor": {"long_name": "sensor type, as the file names it"},
    "flux_units": {"long_name": "units of flux for this series"},
    "level": {"long_name": "SolRad-Net quality level"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "elevation": {"units": "m"},
    "pi": {"long_name": "principal investigator(s) of the site"},
    "pi_email": {"long_name": "principal investigator e-mail(s)"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

_SITE_RE = re.compile(r"site=([A-Za-z0-9_.\-]+)")
_ZIP_RE = re.compile(r"/zip_files_flux/[A-Za-z0-9_.\-]+\.zip")


def sites_url(sensor: str, level: str) -> str:
    """The network map page listing every site with ``sensor`` data at ``level``."""
    return (
        f"{BASE_URL}/cgi-bin/type_piece_of_map_flux?long1=-180&long2=180&lat1=-90&lat2=90"
        f"&multiplier=2&what_map=4&nachal=1&formatter=0&level={LEVELS[level][1]}"
        f"&data_type=flux&shef_code={sensor}"
    )


def parse_sites(html: str) -> List[str]:
    """The site names a map page links to."""
    return sorted(set(_SITE_RE.findall(html)))


def download_page_url(site: str, sensor: str, level: str, month: pd.Timestamp) -> str:
    """The download page building a ZIP of one site, sensor, level and month."""
    last = (month + pd.offsets.MonthEnd(0)).day
    year = month.year - 1900
    return (
        f"{BASE_URL}/cgi-bin/print_warning_flux?site={site}&year={year}&month={month.month}"
        f"&day=1&year2={year}&month2={month.month}&day2={last}&{LEVELS[level][0]}=1"
        f"&AVG=10&shef_code={sensor}"
    )


def zip_path(html: str) -> str | None:
    """The ZIP a download page built, or None if it says there is no data.

    Raises:
        ValueError: The page neither links a ZIP nor says there is no data.
    """
    match = _ZIP_RE.search(html)
    if match:
        return match.group(0)
    if NO_DATA in html:
        return None
    raise ValueError("solradnet: download page has neither a ZIP nor a no-data notice")


def _snake(name: str) -> str:
    return re.sub(r"_+", "_", re.sub(r"([a-z])([A-Z])", r"\1_\2", name)).strip("_").lower()


def parse_flux_file(text: str) -> Tuple[Dict[str, object], pd.DataFrame]:
    """One SolRad-Net ALLPOINTS file as its series attributes and its rows.

    Returns:
        The series attributes (:data:`SERIES_COLUMNS` less ``sensor_code``) and a frame of
        ``time``, ``flux`` and every further column, snake-cased, as float64.

    Raises:
        ValueError: The file does not have the four header lines.
    """
    lines = text.splitlines()
    if len(lines) < 4 or not lines[1].startswith("Location="):
        raise ValueError("solradnet: not a SolRad-Net flux file")
    fields = dict(part.split("=", 1) for part in lines[1].split(",") if "=" in part)
    level = re.search(r"Level (\d\.\d)", lines[0])
    header = [c.strip() for c in lines[3].split(",")]
    flux_column = header[3]
    units = re.search(r"\[(.*)\]", flux_column)
    attrs: Dict[str, object] = {
        "site": fields.get("Location", ""),
        "sensor": lines[2].split(",")[0].strip(),
        "flux_units": units.group(1).replace("^", "") if units else "",
        "level": level.group(1) if level else "",
        "latitude": float(fields.get("lat", "nan")),
        "longitude": float(fields.get("long", "nan")),
        "elevation": float(re.sub(r"[^0-9.\-]", "", fields.get("elev", "")) or "nan"),
        "pi": fields.get("PI", "").replace("_", " "),
        "pi_email": fields.get("Email", ""),
    }
    frame = pd.read_csv(io.StringIO("\n".join(lines[4:])), header=None, dtype=str)
    if frame.empty:
        return attrs, pd.DataFrame({"time": pd.Series(dtype="datetime64[ns]")})
    times = pd.to_datetime(frame[0] + " " + frame[1], format="%d:%m:%Y %H:%M:%S", errors="coerce")
    rows = pd.DataFrame({"time": times.to_numpy("datetime64[ns]")})
    for position, name in enumerate(header[3:], start=3):
        if position >= frame.shape[1]:
            break
        column = "flux" if position == 3 else _snake(re.sub(r"\[.*\]|\(.*\)", "", name))
        rows[column] = pd.to_numeric(frame[position], errors="coerce").to_numpy("float64")
    return attrs, rows[rows["time"].notna()].reset_index(drop=True)


def month_bounds(it) -> Tuple[pd.Timestamp, pd.Timestamp]:
    """The first instant of ``it``'s month and of the next."""
    start = naive_utc(it).normalize().replace(day=1)
    return start, start + pd.offsets.MonthBegin(1)


def settled(month: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether ``month`` ended at least :data:`SETTLE_DAYS` ago."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now - month_bounds(month)[1] >= pd.Timedelta(SETTLE_DAYS, "D")


def _series_key(frame: pd.DataFrame) -> pd.MultiIndex:
    key = frame[list(SERIES_COLUMNS)].astype(
        {
            c: "float64" if c in ("latitude", "longitude", "elevation") else str
            for c in SERIES_COLUMNS
        }
    )
    return pd.MultiIndex.from_frame(
        key.fillna({c: np.inf for c in ("latitude", "longitude", "elevation")})
    )


def to_dataset(rows: pd.DataFrame, stored: pd.DataFrame, start: int, first: bool) -> xr.Dataset:
    """A month's rows (with their series columns) in the store's layout.

    Args:
        rows: ``time``, the measurement columns and :data:`SERIES_COLUMNS`, ordered by
            time, then series.
        stored: The store's series rows, in order.
        start: The store's length on ``observation``.
        first: Whether this is the store's first write.
    """
    seen = rows[list(SERIES_COLUMNS)].drop_duplicates().reset_index(drop=True)
    seen_key = _series_key(seen)
    known = _series_key(stored)
    new = np.flatnonzero(~seen_key.isin(known))
    index = known.append(seen_key[new])
    series_index = index.get_indexer(_series_key(rows))
    if (series_index < 0).any():
        raise ValueError("solradnet: a row's series is missing from the series table")
    obs = "observation"
    times = rows["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    measured = [c for c in rows.columns if c not in SERIES_COLUMNS and c != "time"]
    new_rows = seen.iloc[new]
    data = {
        "time": (obs, times),
        "series_index": (obs, series_index.astype("int32")),
        **{c: (obs, rows[c].to_numpy("float64")) for c in measured},
        **{
            c: (
                "series",
                new_rows[c].to_numpy("float64")
                if c in ("latitude", "longitude", "elevation")
                else new_rows[c].astype(str).to_numpy(str),
            )
            for c in SERIES_COLUMNS
        },
        "day_date": ("day", day_dates),
        "day_start": ("day", (start + day_first).astype("int64")),
        "day_count": ("day", day_counts.astype("int64")),
    }
    ds = xr.Dataset(data)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    if first:
        ds.attrs.update(
            {
                "title": "AERONET SolRad-Net surface solar flux (all points)",
                "source": f"{BASE_URL}/new_web/solrad-net.html (per-site downloads)",
                "license": TERMS,
                "institution": "NASA GSFC AERONET / SolRad-Net",
            }
        )
    return ds


def _stored(repo: icechunk.Repository) -> Tuple[pd.DataFrame, int, bool]:
    """The store's series rows, its length on ``observation``, and whether it exists."""
    empty = pd.DataFrame({c: [] for c in SERIES_COLUMNS})
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return empty, 0, False
    if "site" not in group:
        return empty, 0, False
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    series = pd.DataFrame({c: store[c].values for c in SERIES_COLUMNS})
    return series, int(group["time"].shape[0]), True


class SolRadNetProvider(BaseProvider):
    """One month of every SolRad-Net site and sensor into ``bkr/obs/solradnet``.

    Args:
        config: The configuration; defaults to the process-wide one.
        level: Quality level to copy, ``"1.5"`` by default (see :data:`LEVELS`).
        sensors: Sensor codes to copy; every one in :data:`SENSORS` by default.
    """

    name = "solradnet"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names given here.
    names_in_writer = True

    def __init__(self, config=None, level: str = "1.5", sensors: Iterable[str] | None = None):
        """A provider for one level and some or all sensors."""
        super().__init__(config=config)
        if level not in LEVELS:
            raise ValueError(f"level must be one of {sorted(LEVELS)}, got {level!r}")
        self.level = level
        self.sensors = list(sensors) if sensors is not None else list(SENSORS)
        unknown = set(self.sensors) - set(SENSORS)
        if unknown:
            raise ValueError(f"unknown sensor code(s) {sorted(unknown)}")
        self._sites: Dict[str, Tuple[float, List[str]]] = {}
        self._last_request = 0.0

    def _get(self, url: str) -> bytes | None:
        """``url``'s body, one request at a time, :data:`REQUEST_PAUSE` apart."""
        wait = REQUEST_PAUSE - (time.monotonic() - self._last_request)
        if wait > 0:
            time.sleep(wait)
        try:
            return read_bytes(url, retries=5, backoff=5.0, timeout=300)
        finally:
            self._last_request = time.monotonic()

    def sites(self, sensor: str) -> List[str]:
        """The sites SolRad-Net lists for ``sensor`` at this level, cached for a day."""
        cached = self._sites.get(sensor)
        if cached is None or time.monotonic() - cached[0] > SITES_TTL:
            body = self._get(sites_url(sensor, self.level))
            if body is None:
                raise RuntimeError(f"{self.name}: no site list for sensor {sensor}")
            cached = (time.monotonic(), parse_sites(body.decode("latin-1")))
            self._sites[sensor] = cached
        return cached[1]

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Every site and sensor's file for the month, saved under ``temp_dir``.

        Returns:
            ``"<sensor>:<path>"`` per file; [] before the month has settled;
            :data:`EMPTY_SOURCE` for a settled month without any data.
        """
        month, _ = month_bounds(it)
        if not settled(month):
            return []
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.config.scratch_dir
        directory = directory / f"solradnet-{month:%Y%m}"
        directory.mkdir(parents=True, exist_ok=True)
        inputs = []
        for sensor in self.sensors:
            for site in self.sites(sensor):
                page = self._get(download_page_url(site, sensor, self.level, month))
                if page is None:
                    raise RuntimeError(f"{self.name}: no download page for {site} {sensor}")
                path = zip_path(page.decode("latin-1"))
                if path is None:
                    continue
                body = self._get(BASE_URL + path)
                if body is None:
                    raise RuntimeError(f"{self.name}: {path} was gone before it was fetched")
                with zipfile.ZipFile(io.BytesIO(body)) as archive:
                    for member in archive.namelist():
                        target = directory / f"{sensor}_{pathlib.PurePosixPath(member).name}"
                        target.write_bytes(archive.read(member))
                        inputs.append(f"{sensor}:{target}")
        logger.info(f"{self.name}: {len(inputs)} file(s) for {month:%Y-%m}")
        return inputs or [EMPTY_SOURCE]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Every file's rows in the month, with their series columns, on ``row``."""
        start, stop = month_bounds(it)
        frames = []
        for entry in input_files:
            if entry == EMPTY_SOURCE:
                continue
            sensor, path = entry.split(":", 1)
            attrs, rows = parse_flux_file(pathlib.Path(path).read_text(encoding="latin-1"))
            if attrs["level"] and attrs["level"] != self.level:
                raise ValueError(f"{self.name}: {path} is level {attrs['level']}, not {self.level}")
            rows = rows[(rows["time"] >= start) & (rows["time"] < stop)]
            frames.append(rows.assign(sensor_code=sensor, **{k: v for k, v in attrs.items()}))
        if frames:
            table = pd.concat(frames, ignore_index=True)
            table = table.drop_duplicates(["site", "sensor_code", "time"], keep="first")
            table = table.sort_values(["time", "site", "sensor_code"], kind="stable")
        else:
            table = pd.DataFrame({"time": pd.Series(dtype="datetime64[ns]")})
        ds = xr.Dataset({c: ("row", table[c].to_numpy()) for c in table.columns})
        ds.attrs["solradnet_month"] = f"{start:%Y-%m}"
        logger.info(f"{self.name}: {len(table)} row(s) for {start:%Y-%m}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the month's rows, new series and days, with the ledger."""
        month = processed.attrs["solradnet_month"]
        if processed.sizes.get("row", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, month, label=self.name)
                logger.info(f"{self.name}: {month} has no rows; recorded as empty")
            return False
        series, start, exists = _stored(repo)
        rows = processed.to_dataframe().reset_index(drop=True)
        return multidim.append_partition(
            repo, to_dataset(rows, series, start, not exists), month, label=self.name
        )


def open_solradnet(
    start,
    end,
    bbox: Tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Measurements between two times, with their series' attributes, as one table.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only sites inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, the measurements and the series'
        :data:`SERIES_COLUMNS`, ordered by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(group["day_start"][:])[wanted]
    count = np.asarray(group["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    names = [n for n in store.data_vars if store[n].dims == ("observation",)]
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    series = store[list(SERIES_COLUMNS)].load()
    index = obs["series_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = series["latitude"].values[index], series["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = series.isel(series=obs["series_index"].values.astype("int64")).rename(
        series="observation"
    )
    out = xr.merge([obs.drop_vars("series_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "FIRST_MONTH",
    "SENSORS",
    "STORE_PREFIX",
    "SolRadNetProvider",
    "download_page_url",
    "open_solradnet",
    "parse_flux_file",
    "parse_sites",
    "settled",
    "to_dataset",
    "zip_path",
]

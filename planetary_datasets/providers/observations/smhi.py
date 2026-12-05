"""SMHI hourly radiation and sunshine observations, from the open-data API.

SMHI (the Swedish Meteorological and Hydrological Institute) publishes its station
observations through ``https://opendata-download-metobs.smhi.se/api/version/1.0``, one
parameter at a time. Three of them are radiation, all measured at the ~20 ``Sol``
stations of its radiation network since 1983:

* parameter 11, global irradiance: hourly mean, W/m²;
* parameter 24, long-wave (downwelling) irradiance: hourly mean, W/m², from 2007;
* parameter 10, sunshine duration: hourly sum, seconds.

Each station's data come in "periods". ``corrected-archive`` is the quality-controlled
history as one CSV, up to the last three whole calendar months, whose correction is still
under way; ``latest-months`` has those months unchecked, and ``latest-day`` and
``latest-hour`` less. Only the corrected archive is copied here, so a month is written
once SMHI has checked it, about four months after it ends; the unchecked months would
otherwise have to be rewritten. Licence: CC BY 4.0 (attribution: SMHI).

Every value comes with SMHI's quality letter, kept as int8 (:data:`QUALITY_CODES`):
``G`` (green, checked and approved) and ``Y`` (yellow, suspect or aggregated); nothing is
filtered. Irradiance is published to two decimals and stored as float32; sunshine is
whole seconds.

Layout. Like :mod:`~planetary_datasets.providers.observations.openaq`, the store
``bkr/obs/smhi_radiation.icechunk`` is flat, with three growing dimensions:

* ``observation``: one row per station and hour with any of the three parameters:
  ``time`` (UTC, the end of the hour for means and sums), ``station_index``, each
  parameter (NaN where the station has none that hour) and its ``..._quality``. Within a
  month the rows are ordered by time, then station.
* ``station``: one row per station *position*: ``station_id``, ``station_name``,
  ``latitude``, ``longitude``, ``elevation`` and ``position_start`` (when the station
  took it up). A station that moved gets another row.
* ``day``: ``day_date``, ``day_start`` and ``day_count``, so
  :func:`open_smhi_radiation` reads only the days asked for.

Partitions are calendar months, recorded in the store's ledger.
"""

from __future__ import annotations

import gzip
import io
import json
import pathlib
import re
import time
from dataclasses import dataclass
from typing import Dict, Iterable, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

API = "https://opendata-download-metobs.smhi.se/api/version/1.0"
STORE_PREFIX = "bkr/obs/smhi_radiation.icechunk"
FIRST_MONTH = "1983-01-01"
LICENSE = "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/); attribution: SMHI"
#: :meth:`SMHIRadiationProvider.fetch`'s input for a checked month no station covers.
EMPTY_SOURCE = "empty:"
#: Seconds a downloaded archive or station list is reused for.
CACHE_TTL = 24 * 3600
#: Least width a fixed-width ``station_name`` array is widened to, in characters.
NAME_WIDTH = 64


@dataclass(frozen=True)
class Parameter:
    """One SMHI parameter and how it is stored."""

    key: int
    name: str
    units: str
    long_name: str


PARAMETERS = (
    Parameter(11, "global_irradiance", "W m-2", "global irradiance, mean over the hour"),
    Parameter(
        24, "longwave_irradiance", "W m-2", "downwelling long-wave irradiance, mean over the hour"
    ),
    Parameter(10, "sunshine_duration", "s", "sunshine duration in the hour"),
)
#: Quality letters, as stored.
QUALITY_CODES = {"G": 0, "Y": 1, "R": 2}
NO_CODE = -1
QUALITY_ATTRS = {
    "flag_values": [NO_CODE, 0, 1, 2],
    "flag_meanings": "no_value green_checked_approved yellow_suspect_or_aggregated red_wrong",
}
STATION_COLUMNS = (
    "station_id",
    "station_name",
    "latitude",
    "longitude",
    "elevation",
    "position_start",
)
DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "observation time, UTC (end of the hour for means and sums)"},
    "station_index": {"long_name": "row of this observation's station on the station dimension"},
    "station_id": {"long_name": "SMHI station number"},
    "station_name": {"long_name": "SMHI station name"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "elevation": {"units": "m", "long_name": "station height above sea level"},
    "position_start": {"long_name": "first time the station was at this position, UTC"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}
STORE_ATTRS = {
    "title": "SMHI hourly radiation and sunshine observations (corrected archive)",
    "source": f"{API} (parameters 11, 24, 10; period corrected-archive)",
    "license": LICENSE,
    "institution": "Swedish Meteorological and Hydrological Institute (SMHI)",
}

_ARCHIVE_END_RE = re.compile(r"Tidsperiod \(t\.o\.m\.\) = (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)")


def archive_url(parameter: int, station: int) -> str:
    """The corrected archive of one parameter at one station, as CSV."""
    return f"{API}/parameter/{parameter}/station/{station}/period/corrected-archive/data.csv"


def read_text(path: pathlib.Path) -> str:
    """A downloaded file's text, unzipped if the server sent it gzipped."""
    raw = pathlib.Path(path).read_bytes()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return raw.decode("utf-8")


@dataclass
class Archive:
    """One parsed corrected-archive file."""

    parameter: int
    station_id: int
    station_name: str
    #: ``from``, ``elevation``, ``latitude``, ``longitude`` per position, by ``from``.
    positions: pd.DataFrame
    #: The last time the archive holds (its "t.o.m."), or NaT if it does not say.
    end: pd.Timestamp
    #: ``time``, ``value`` (float64) and ``quality`` (the letter).
    rows: pd.DataFrame


def parse_archive(text: str, parameter: int) -> Archive:
    """A corrected-archive CSV as an :class:`Archive`.

    Args:
        text: The file's text (UTF-8, with or without its byte-order mark).
        parameter: The parameter it is of.

    Raises:
        ValueError: The text has no station line or no data header.
    """
    lines = text.lstrip("\ufeff").splitlines()
    try:
        station = lines[1].split(";")
        position_header = next(i for i, ln in enumerate(lines) if ln.startswith("Tidsperiod (fr"))
        data_header = next(i for i, ln in enumerate(lines) if ln.startswith("Datum;"))
    except (IndexError, StopIteration) as exc:
        raise ValueError("smhi: not a corrected-archive CSV") from exc
    positions = []
    for line in lines[position_header + 1 : data_header]:
        fields = line.split(";")
        if len(fields) >= 5 and fields[0][:1].isdigit():
            positions.append(
                {
                    "from": pd.Timestamp(fields[0]),
                    "elevation": float(fields[2]),
                    "latitude": float(fields[3]),
                    "longitude": float(fields[4]),
                }
            )
    match = _ARCHIVE_END_RE.search(text)
    rows = pd.read_csv(
        io.StringIO("\n".join(lines[data_header + 1 :])),
        sep=";",
        header=None,
        usecols=[0, 1, 2, 3],
        names=["date", "clock", "value", "quality"],
        dtype={"date": str, "clock": str, "value": "float64", "quality": str},
        na_values=[""],
        keep_default_na=False,
    )
    rows = rows.dropna(subset=["date", "clock"])
    times = pd.to_datetime(rows["date"] + " " + rows["clock"], format="%Y-%m-%d %H:%M:%S")
    return Archive(
        parameter=parameter,
        station_id=int(station[1]),
        station_name=station[0].strip(),
        positions=pd.DataFrame(positions, columns=["from", "elevation", "latitude", "longitude"])
        .sort_values("from")
        .reset_index(drop=True),
        end=pd.Timestamp(match.group(1)) if match else pd.NaT,
        rows=pd.DataFrame(
            {
                "time": times.to_numpy("datetime64[ns]"),
                "value": rows["value"].to_numpy("float64"),
                "quality": rows["quality"].fillna("").str.strip().to_numpy(object),
            }
        ),
    )


def month_bounds(it) -> Tuple[pd.Timestamp, pd.Timestamp]:
    """The first instant of ``it``'s month and of the next."""
    start = naive_utc(it).normalize().replace(day=1)
    return start, start + pd.offsets.MonthBegin(1)


def checked(archives: Iterable[Archive], month: pd.Timestamp) -> bool:
    """Whether SMHI's corrected archive has passed the end of ``month``.

    The archive is rolled forward for every station at once, so the station that reaches
    furthest says how far it has got; a closed station's archive ends with it.
    """
    ends = [a.end for a in archives if pd.notna(a.end)]
    _, stop = month_bounds(month)
    return bool(ends) and max(ends) >= stop - pd.Timedelta(1, "h")


def month_table(archives: List[Archive], month: pd.Timestamp) -> pd.DataFrame:
    """The month's rows of every archive, one row per station and hour.

    Returns:
        ``time``, the station columns (:data:`STATION_COLUMNS`), and per parameter its
        value (float64) and quality letter; ordered by time, then station.
    """
    start, stop = month_bounds(month)
    names = {p.key: p.name for p in PARAMETERS}
    frames = []
    for archive in archives:
        rows = archive.rows[(archive.rows["time"] >= start) & (archive.rows["time"] < stop)]
        if rows.empty:
            continue
        rows = rows.drop_duplicates("time", keep="first")
        rows = rows.rename(
            columns={
                "value": names[archive.parameter],
                "quality": f"{names[archive.parameter]}_quality",
            }
        ).assign(station_id=archive.station_id)
        frames.append(rows.set_index(["station_id", "time"]))
    if not frames:
        return pd.DataFrame()
    by_param: Dict[str, List[pd.DataFrame]] = {}
    for frame in frames:
        by_param.setdefault(frame.columns[0], []).append(frame)
    wide = pd.concat(
        [pd.concat(group) for group in by_param.values()], axis=1, join="outer"
    ).reset_index()
    for parameter in PARAMETERS:
        if parameter.name not in wide:
            wide[parameter.name] = np.nan
            wide[f"{parameter.name}_quality"] = ""
    positions = station_positions(archives)
    wide = wide.sort_values("time", kind="stable")
    wide = pd.merge_asof(
        wide,
        positions.sort_values("position_start"),
        left_on="time",
        right_on="position_start",
        by="station_id",
        direction="backward",
    )
    # Before a station's first stated position, its first one.
    first = positions.sort_values("position_start").drop_duplicates("station_id")
    missing = wide["position_start"].isna()
    if missing.any():
        fill = wide.loc[missing, ["station_id"]].merge(first, on="station_id", how="left")
        for column in STATION_COLUMNS[1:]:
            wide.loc[missing, column] = fill[column].to_numpy()
    return wide.sort_values(["time", "station_id"], kind="stable").reset_index(drop=True)


def station_positions(archives: Iterable[Archive]) -> pd.DataFrame:
    """Every station position the archives state, one row each (:data:`STATION_COLUMNS`)."""
    rows = []
    for archive in archives:
        for position in archive.positions.itertuples(index=False):
            rows.append(
                {
                    "station_id": archive.station_id,
                    "station_name": archive.station_name,
                    "latitude": position.latitude,
                    "longitude": position.longitude,
                    "elevation": position.elevation,
                    "position_start": position[0],
                }
            )
    frame = pd.DataFrame(rows, columns=list(STATION_COLUMNS))
    frame["position_start"] = pd.to_datetime(frame["position_start"]).astype("datetime64[ns]")
    frame = frame.drop_duplicates(["station_id", "position_start"]).sort_values(
        ["station_id", "position_start"], kind="stable"
    )
    # Each parameter's file starts its first position when that parameter starts, so one
    # place appears with several start times; only a change of place is a new position.
    place = ["station_id", "latitude", "longitude", "elevation"]
    moved = (frame[place] != frame[place].shift()).any(axis=1)
    return frame[moved].reset_index(drop=True)


def _station_key(frame: pd.DataFrame) -> pd.MultiIndex:
    key = frame[list(STATION_COLUMNS)].astype(
        {
            "station_id": "int64",
            "station_name": str,
            "latitude": "float64",
            "longitude": "float64",
            "elevation": "float64",
            "position_start": "datetime64[ns]",
        }
    )
    return pd.MultiIndex.from_frame(key)


def quality_codes(letters: pd.Series) -> np.ndarray:
    """Quality letters as :data:`QUALITY_CODES`; :data:`NO_CODE` for none.

    Raises:
        ValueError: A letter is not one of :data:`QUALITY_CODES`.
    """
    letters = letters.fillna("").astype(str)
    unknown = set(letters.unique()) - set(QUALITY_CODES) - {""}
    if unknown:
        raise ValueError(f"smhi: unknown quality code(s) {sorted(unknown)}")
    return letters.map({**QUALITY_CODES, "": NO_CODE}).to_numpy("int8")


def to_dataset(frame: pd.DataFrame, stored: pd.DataFrame, start: int, first: bool) -> xr.Dataset:
    """A month's rows in the store's layout.

    Args:
        frame: From :func:`month_table`.
        stored: The store's station rows, in order (:data:`STATION_COLUMNS`).
        start: The store's length on ``observation``.
        first: Whether this is the store's first write.
    """
    seen = frame[list(STATION_COLUMNS)].drop_duplicates().reset_index(drop=True)
    seen_key = _station_key(seen)
    known = _station_key(stored)
    new = np.flatnonzero(~seen_key.isin(known))
    index = known.append(seen_key[new])
    # A station row can be in the store twice (station names cut short by a fixed-width
    # array once failed to match); rows point at its first.
    unique = np.flatnonzero(~index.duplicated(keep="first"))
    station_index = index[unique].get_indexer(_station_key(frame))
    if (station_index < 0).any():
        raise ValueError("smhi: a row's station is missing from the station table")
    obs = "observation"
    times = frame["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    new_rows = seen.iloc[new]
    data = {
        "time": (obs, times),
        "station_index": (obs, unique[station_index].astype("int32")),
        "station_id": ("station", new_rows["station_id"].to_numpy("int64")),
        # Object, so stored as variable-length strings: a fixed width taken from the
        # first month cuts a later station's longer name short.
        "station_name": ("station", new_rows["station_name"].astype(str).to_numpy(object)),
        **{
            c: ("station", new_rows[c].to_numpy("float64"))
            for c in ("latitude", "longitude", "elevation")
        },
        "position_start": ("station", new_rows["position_start"].to_numpy("datetime64[ns]")),
        "day_date": ("day", day_dates),
        "day_start": ("day", (start + day_first).astype("int64")),
        "day_count": ("day", day_counts.astype("int64")),
    }
    for parameter in PARAMETERS:
        data[parameter.name] = (obs, frame[parameter.name].to_numpy("float32"))
        data[f"{parameter.name}_quality"] = (
            obs,
            quality_codes(frame[f"{parameter.name}_quality"]),
        )
    ds = xr.Dataset(data)
    for parameter in PARAMETERS:
        ds[parameter.name].attrs.update(
            {
                "units": parameter.units,
                "long_name": parameter.long_name,
                "smhi_parameter": parameter.key,
            }
        )
        ds[f"{parameter.name}_quality"].attrs.update(
            {"long_name": f"SMHI quality code of {parameter.name}", **QUALITY_ATTRS}
        )
    for name, attrs in DESCRIPTIONS.items():
        ds[name].attrs.update(attrs)
    if first:
        ds.attrs.update(STORE_ATTRS)
    return ds


def _stored(repo: icechunk.Repository) -> Tuple[pd.DataFrame, int, bool]:
    """The store's station rows, its length on ``observation``, and whether it exists."""
    empty = pd.DataFrame({c: [] for c in STATION_COLUMNS})
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return empty, 0, False
    if "station_id" not in group:
        return empty, 0, False
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    stations = pd.DataFrame({c: store[c].values for c in STATION_COLUMNS})
    return stations, int(group["time"].shape[0]), True


def fit_station_names(repo: icechunk.Repository, names: Dict[int, str], label: str) -> None:
    """Let a fixed-width ``station_name`` array hold ``names``, and undo earlier cuts.

    Stores first written before ``station_name`` was variable-length hold it at the width
    of the longest name of their first month; a longer name appended later was cut to it
    (``Svenska Högarn``). The array is widened to hold every name in ``names`` (station
    id to name), and stored names that are exactly such a cut of their station's name are
    restored.
    """
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return
    if "station_name" not in group or group["station_name"].dtype.kind != "U":
        return
    width = group["station_name"].dtype.itemsize // 4
    longest = max((len(n) for n in names.values()), default=0)
    if longest > width:
        multidim.widen(repo, "station_name", np.dtype(f"<U{max(longest, NAME_WIDTH)}"), label)
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, mode="a")
    array = group["station_name"]
    cut = [
        (row, names[int(sid)])
        for row, (sid, name) in enumerate(zip(group["station_id"][:], array[:]))
        if int(sid) in names
        and len(name) == width
        and names[int(sid)] != name
        and names[int(sid)].startswith(name)
    ]
    if not cut:
        return
    for row, name in cut:
        array[row] = name
    session.commit(
        f"{label}: restore {len(cut)} station name(s) cut to {width} characters",
        rebase_with=icechunk.ConflictDetector(),
    )
    logger.info(f"{label}: restored station names cut short: {sorted({n for _, n in cut})}")


class SMHIRadiationProvider(BaseProvider):
    """One month of SMHI's checked hourly radiation into ``bkr/obs/smhi_radiation``."""

    name = "smhi_radiation"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names given here.
    names_in_writer = True

    def __init__(self, config=None):
        """A provider caching files under the data directory."""
        super().__init__(config=config)
        self._parsed: Dict[Tuple[str, float], Archive] = {}

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where station lists and archives are kept between runs."""
        return self.config.data_dir / "smhi_radiation"

    def _cached(self, url: str, name: str) -> pathlib.Path:
        """``url`` downloaded to ``name`` in the cache, again once :data:`CACHE_TTL` old."""
        path = self.cache_dir / name
        if not path.exists() or time.time() - path.stat().st_mtime > CACHE_TTL:
            # Kept gzipped as sent (a sixth of the size): aiohttp fails to decode some of
            # SMHI's gzipped responses itself. :meth:`archive` unzips them.
            options = {"client_kwargs": {"auto_decompress": False}}
            if (
                download_one(
                    url, path, retries=5, backoff=5.0, overwrite=True, storage_options=options
                )
                is None
            ):
                raise RuntimeError(f"{self.name}: could not download {url}")
        return path

    def stations(self, parameter: int) -> List[dict]:
        """The stations SMHI lists for ``parameter``, with their ``from``/``to`` times."""
        path = self._cached(f"{API}/parameter/{parameter}.json", f"parameter-{parameter}.json")
        return json.loads(read_text(path))["station"]

    def archive(self, path: pathlib.Path, parameter: int) -> Archive:
        """A cached archive, parsed once per version of the file."""
        key = (str(path), path.stat().st_mtime)
        if key not in self._parsed:
            self._parsed = {k: v for k, v in self._parsed.items() if k[0] != str(path)}
            self._parsed[key] = parse_archive(read_text(path), parameter)
        return self._parsed[key]

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The archives of every station active in the month, once SMHI has checked it.

        Returns:
            ``"<parameter>:<path>"`` per archive; [] until the corrected archive covers the
            month; :data:`EMPTY_SOURCE` for a checked month no station covers.
        """
        start, stop = month_bounds(it)
        if stop > naive_utc(pd.Timestamp.now(tz="UTC")):
            return []
        inputs = []
        for parameter in PARAMETERS:
            for station in self.stations(parameter.key):
                first = pd.Timestamp(station["from"], unit="ms")
                last = pd.Timestamp(station["to"], unit="ms")
                if first >= stop or last < start:
                    continue
                path = self._cached(
                    archive_url(parameter.key, station["id"]),
                    f"archive-{parameter.key}-{station['id']}.csv",
                )
                inputs.append(f"{parameter.key}:{path}")
        archives = [
            self.archive(pathlib.Path(p.split(":", 1)[1]), int(p.split(":")[0])) for p in inputs
        ]
        if inputs and not checked(archives, start):
            logger.debug(f"{self.name}: {start:%Y-%m} is not in the corrected archive yet")
            return []
        return inputs or [EMPTY_SOURCE]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The month's rows of every archive, on ``row``."""
        start, _ = month_bounds(it)
        archives = [
            self.archive(pathlib.Path(p.split(":", 1)[1]), int(p.split(":")[0]))
            for p in input_files
            if p != EMPTY_SOURCE
        ]
        frame = month_table(archives, start)
        ds = xr.Dataset({c: ("row", frame[c].to_numpy()) for c in frame.columns})
        ds.attrs["smhi_month"] = f"{start:%Y-%m}"
        logger.info(
            f"{self.name}: {len(frame)} row(s) from {len(archives)} archive(s), {start:%Y-%m}"
        )
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the month's rows, new station positions and days, with the ledger."""
        month = processed.attrs["smhi_month"]
        if processed.sizes.get("row", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, month, label=self.name)
                logger.info(f"{self.name}: {month} has no rows; recorded as empty")
            return False
        frame = processed.to_dataframe().reset_index(drop=True)
        fit_station_names(
            repo,
            dict(zip(frame["station_id"].astype(int), frame["station_name"].astype(str))),
            self.name,
        )
        stations, start, exists = _stored(repo)
        return multidim.append_partition(
            repo, to_dataset(frame, stations, start, not exists), month, label=self.name
        )


def open_smhi_radiation(
    start,
    end,
    bbox: Tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Hourly rows between two times, with their stations' attributes, as one table.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only stations inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, the three parameters and their quality
        codes, and the station's :data:`STATION_COLUMNS`, ordered by time.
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
    names = ["time", "station_index"] + [
        n for p in PARAMETERS for n in (p.name, f"{p.name}_quality")
    ]
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    stations = store[list(STATION_COLUMNS)].load()
    # Variable-length strings read as StringDType, which xarray's where() cannot fill.
    stations["station_name"] = stations["station_name"].astype(object)
    index = obs["station_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = stations["latitude"].values[index], stations["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = stations.isel(station=obs["station_index"].values.astype("int64")).rename(
        station="observation"
    )
    out = xr.merge([obs.drop_vars("station_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "FIRST_MONTH",
    "PARAMETERS",
    "SMHIRadiationProvider",
    "STORE_PREFIX",
    "archive_url",
    "checked",
    "month_table",
    "open_smhi_radiation",
    "parse_archive",
    "to_dataset",
]

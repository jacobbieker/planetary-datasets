"""Station-time window index over other observation stores.

``bkr/obs/station_time_index.icechunk`` holds no observations. For each indexed table it
records where, in source row order, the rows of every UTC day (and, where the table is
laid out by station, of every station-day) lie, so that all the rows of a time window can
be read as a few row ranges without scanning the table:

``dynamical_asos`` (group)
    The dynamical.org ``asos-parquet`` GeoParquet archive, one file per year,
    ``s3://us-west-2.opendata.source.coop/dynamical/asos-parquet/year=YYYY/data.parquet``.
    Rows are ordered by station, then time, so a day is one short range *per station*.
    Row numbers count from the first row of the year's file.

``wis2/<group>`` (groups)
    One per ragged observation group of ``bkr/obs/wis2.icechunk`` (``aircraft``,
    ``land/reports``, ...). Rows are appended in arrival order, so time is almost, not
    exactly, sorted (the exceptions are counted in ``part_violations``); each day is a few
    ranges. Row numbers count along the group's ``observation`` dimension.

Every group has four dimensions, all append-only:

``part``
    A file (``part_key`` ``"2025@<size>-<mtime>"``; a changed file, which dynamical.org
    rewrites as it grows, is a new version of the year and the old rows are ignored by
    the reader) or a block of rows (``"rows:<start>-<stop>"``). ``part_sorted`` is whether
    the table is in the order described above, ``part_violations`` the rows that are not.
``run``
    A stretch of consecutive rows of one day (and, for ASOS, one station), ordered by day
    then row: ``run_part``, ``run_first`` (row), ``run_count``, ``run_station``
    (``station`` row, -1 where not recorded).
``day``
    The day table: ``day`` (UTC, days since 1970-01-01), ``day_part``, ``day_run_start`` /
    ``day_run_count`` (its slice of ``run``), ``day_rows`` and ``day_stations``.
    A day appears once per part holding it, so a wis2 day indexed in two passes has two
    rows.
``station``
    ``station_id``, ``latitude``, ``longitude`` where the source has them.

:func:`open_window` is the reader. Ranges cover whole UTC days: filter on the time column
for an exact window. Rows with no valid time are in day ``-2**31``.

The index is built from the source's time (and station) columns alone and copies no
values. Licence: the index carries counts and row numbers only; the sources are
dynamical.org / Iowa Environmental Mesonet (ASOS) and the WMO WIS2 Global Cache.
"""

from __future__ import annotations

import json
import time
from typing import Dict, Iterator, List, Sequence, Tuple

import icechunk
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.store import STORE_READ_ERRORS, StoreReadError, holds_data
from planetary_datasets.providers.observations._points import naive_utc

ASOS_ROOT = "us-west-2.opendata.source.coop/dynamical/asos-parquet"
ASOS_GROUP = "dynamical_asos"
WIS2_PREFIX = "bkr/obs/wis2.icechunk"
WIS2_BUCKET = "us-west-2.opendata.source.coop"
WIS2_GROUP = "wis2"
#: ``day`` of a row whose time is missing or absurd.
NO_DAY = np.iinfo("int32").min
#: Rows per read of a source's time column.
BLOCK_ROWS = 8_000_000
#: Largest wis2 group indexed by default; a pass reads 8 bytes a row (about 10 M rows/s).
MAX_ROWS = 2_000_000_000
#: Years either side of which a time is not believed.
VALID_YEARS = (1900, 2200)
#: Id variable of the wis2 groups that report stations or platforms.
WIS2_ID_VARS = {
    "aircraft": "aircraft_identifier",
    "land/reports": "station_id",
    "land/hydrometric": "station_id",
    "land/synop_tac": "station_id",
    "ocean/surface": "call_sign",
    "ocean/ship_tac": "call_sign",
    "ocean/profiles": "call_sign",
    "upper_air/wind_profiler": "station_id",
}
_UNIT_NS = {
    "nanoseconds": 1,
    "microseconds": 1_000,
    "milliseconds": 1_000_000,
    "seconds": 1_000_000_000,
}
_DAY_NS = 86_400 * 1_000_000_000

DESCRIPTIONS = {
    "part_key": {"long_name": "file version or block of rows this part indexes"},
    "part_version": {"long_name": "later versions of one file supersede earlier ones"},
    "part_rows": {"long_name": "rows of the file, or in the block"},
    "part_first": {"long_name": "row of the table at which the part starts"},
    "part_sorted": {"long_name": "1 if the table is in its documented order, else 0"},
    "part_violations": {"long_name": "rows out of the documented order"},
    "part_built": {"long_name": "when the part was indexed, UTC seconds since 1970"},
    "run_part": {"long_name": "row of this run's part on the part dimension"},
    "run_first": {"long_name": "first row of the run in the table"},
    "run_count": {"long_name": "rows in the run"},
    "run_station": {"long_name": "station row of the run's station, -1 if not recorded"},
    "day": {"long_name": "UTC day, days since 1970-01-01 (-2**31: no valid time)"},
    "day_part": {"long_name": "part this day entry belongs to"},
    "day_run_start": {"long_name": "first run of the day on the run dimension"},
    "day_run_count": {"long_name": "runs of the day"},
    "day_rows": {"long_name": "rows of the day"},
    "day_stations": {"long_name": "distinct stations with rows on the day, -1 if unknown"},
    "station_id": {"long_name": "station or platform identifier"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
}


# -- run tables -----------------------------------------------------------------------
def runs_of(day: np.ndarray, station: np.ndarray | None, first_row: int) -> Tuple[np.ndarray, ...]:
    """Maximal stretches of consecutive rows with one day (and one station).

    Args:
        day: Day of each row.
        station: Station index of each row, or None.
        first_row: Table row of ``day[0]``.

    Returns:
        ``(first, count, day, station)`` of every run, station -1 where not given.
    """
    n = len(day)
    if n == 0:
        z = np.zeros(0, "int64")
        return z, z, z.astype("int32"), z.astype("int32")
    change = np.empty(n, bool)
    change[0] = True
    change[1:] = day[1:] != day[:-1]
    if station is not None:
        change[1:] |= station[1:] != station[:-1]
    start = np.flatnonzero(change)
    count = np.diff(np.append(start, n))
    st = station[start].astype("int32") if station is not None else np.full(len(start), -1, "int32")
    return start + first_row, count, day[start].astype("int32"), st


def merge_runs(first, count, day, station):
    """Join runs that continue one another (the same day and station, adjacent rows)."""
    if len(first) < 2:
        return first, count, day, station
    cont = (first[1:] == first[:-1] + count[:-1]) & (day[1:] == day[:-1])
    cont &= station[1:] == station[:-1]
    head = np.concatenate([[True], ~cont])
    group = np.cumsum(head) - 1
    return (
        first[head],
        np.bincount(group, weights=count).astype("int64"),
        day[head],
        station[head],
    )


def day_table(first, count, day, station, part: int, run_offset: int, stations: bool):
    """Order runs by day, then row, and tabulate the days.

    Returns:
        ``(order, days)``: the permutation to apply to the runs and the day table as a
        dict of arrays (``day_run_start`` counted from ``run_offset``).
    """
    order = np.lexsort((first, day))
    d = day[order]
    c = count[order]
    heads = (
        np.flatnonzero(np.concatenate([[True], d[1:] != d[:-1]])) if len(d) else np.zeros(0, int)
    )
    ends = np.append(heads[1:], len(d))
    rows = np.add.reduceat(c, heads) if len(d) else np.zeros(0, "int64")
    if stations and len(d):
        st = station[order]
        nst = np.array([len(np.unique(st[a:b])) for a, b in zip(heads, ends)], "int32")
    else:
        nst = np.full(len(heads), -1, "int32")
    return order, {
        "day": d[heads].astype("int32"),
        "day_part": np.full(len(heads), part, "int32"),
        "day_run_start": (heads + run_offset).astype("int64"),
        "day_run_count": (ends - heads).astype("int32"),
        "day_rows": rows.astype("int64"),
        "day_stations": nst,
    }


def days_of(ns: np.ndarray) -> np.ndarray:
    """Day numbers of nanosecond timestamps; :data:`NO_DAY` for those not believed."""
    lo = np.datetime64(f"{VALID_YEARS[0]}-01-01", "ns").astype("int64")
    hi = np.datetime64(f"{VALID_YEARS[1]}-01-01", "ns").astype("int64")
    ok = (ns >= lo) & (ns < hi)
    return np.where(ok, ns // _DAY_NS, NO_DAY).astype("int32")


# -- stored state ---------------------------------------------------------------------
def _strings(array: zarr.Array) -> np.ndarray:
    """A string array's values as a numpy ``str`` array."""
    return np.asarray(array[:]).astype(object).astype(str)


def _stored(repo: icechunk.Repository, path: str) -> Dict[str, object]:
    """Sizes of a group's ``part``, ``run`` and ``station`` and what it already holds."""
    empty = {"parts": 0, "runs": 0, "stations": np.array([], dtype=object), "keys": {}, "rows": 0}
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=path, mode="r")
        if "part_key" not in node:
            return empty
        keys = _strings(node["part_key"])
        versions = np.asarray(node["part_version"][:])
        first = np.asarray(node["part_first"][:])
        rows = np.asarray(node["part_rows"][:])
        stations = (
            _strings(node["station_id"]).astype(object)
            if "station_id" in node
            else empty["stations"]
        )
        return {
            "parts": len(keys),
            "runs": int(node["run_first"].shape[0]),
            "stations": stations,
            "keys": dict(zip(keys, versions)),
            "rows": int((first + rows).max()) if len(keys) else 0,
        }
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError, KeyError) as exc:
        if holds_data(repo) and not isinstance(exc, (zarr.errors.GroupNotFoundError, KeyError)):
            raise StoreReadError(f"station_time_index: {path} unreadable: {exc}") from exc
        return empty


def pack(
    key: str, version: int, rows: int, first_row: int, sorted_: bool, violations: int,
    runs, days: dict, run_part: int, stations: pd.DataFrame, attrs: dict, write_attrs: bool,
) -> xr.Dataset:  # fmt: skip
    """One part's tables as a dataset with ``part``, ``run``, ``day`` and ``station``."""
    first, count, _day, station = runs
    data = {
        "part_key": ("part", np.array([key], dtype=object)),
        "part_version": ("part", np.array([version], "int32")),
        "part_rows": ("part", np.array([rows], "int64")),
        "part_first": ("part", np.array([first_row], "int64")),
        "part_sorted": ("part", np.array([int(sorted_)], "int8")),
        "part_violations": ("part", np.array([violations], "int64")),
        "part_built": ("part", np.array([int(time.time())], "int64")),
        "run_part": ("run", np.full(len(first), run_part, "int32")),
        "run_first": ("run", first.astype("int64")),
        "run_count": ("run", count.astype("int32")),
        "run_station": ("run", station.astype("int32")),
    }
    data.update({k: ("day", v) for k, v in days.items()})
    if len(stations):
        data["station_id"] = ("station", stations["station_id"].astype(str).to_numpy(object))
        data["latitude"] = ("station", stations["latitude"].to_numpy("float32"))
        data["longitude"] = ("station", stations["longitude"].to_numpy("float32"))
    ds = xr.Dataset(data)
    for name, described in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(described)
    if write_attrs:
        ds.attrs.update(attrs)
    return ds


# -- ASOS -----------------------------------------------------------------------------
def asos_filesystem(root: str = ASOS_ROOT) -> Tuple[pafs.FileSystem, str]:
    """Filesystem and path of the ASOS archive: anonymous S3, or a local directory."""
    if "://" in root or root.startswith("/"):
        fs, path = pafs.FileSystem.from_uri(root if "://" in root else f"file://{root}")
        return fs, path
    return pafs.S3FileSystem(anonymous=True, region="us-west-2"), root


def asos_token(fs: pafs.FileSystem, path: str) -> Tuple[str, int]:
    """Version token (size and modification time) and size of one year's file."""
    info = fs.get_file_info(path)
    mtime = int(info.mtime_ns // 1_000_000_000) if info.mtime_ns is not None else 0
    return f"{info.size}-{mtime}", int(info.size)


def asos_station_table(fs: pafs.FileSystem, root: str) -> pd.DataFrame:
    """Position of every station in the archive's ``_stations/v1.json``; empty if absent."""
    try:
        with fs.open_input_stream(f"{root}/_stations/v1.json") as f:
            blob = json.loads(f.read())
    except (FileNotFoundError, OSError, ValueError):
        return pd.DataFrame(columns=["station_id", "latitude", "longitude"])
    rows = [r for v in blob.values() for r in v.get("rows", [])]
    frame = pd.DataFrame(rows)
    if frame.empty:
        return pd.DataFrame(columns=["station_id", "latitude", "longitude"])
    frame = frame.rename(columns={"station": "station_id"}).drop_duplicates("station_id")
    return frame[["station_id", "latitude", "longitude"]]


def index_asos_file(
    fs: pafs.FileSystem, path: str, known: np.ndarray, batch_rows: int = 2_000_000
) -> Dict[str, object]:
    """Scan a year's ``station`` and ``valid`` columns into runs.

    Args:
        fs: Filesystem holding the file.
        path: Path of the parquet file.
        known: Station ids already on the store's ``station`` dimension, in order.
        batch_rows: Rows per read.

    Returns:
        ``runs`` (first, count, day, station), ``new_ids`` (stations to append),
        ``rows``, ``violations``.
    """
    index = pd.Index(np.asarray(known, dtype=object))
    new_ids: List[str] = []
    parts: List[Tuple[np.ndarray, ...]] = []
    row = 0
    violations = 0
    seen_switch = 0
    previous_station = None
    with fs.open_input_file(path) as f:
        pf = pq.ParquetFile(f)
        for batch in pf.iter_batches(batch_size=batch_rows, columns=["station", "valid"]):
            enc = pc.dictionary_encode(batch.column("station"))
            if isinstance(enc, pa.ChunkedArray):
                enc = enc.combine_chunks()
            dictionary = enc.dictionary.to_pylist()
            codes = enc.indices.to_numpy(zero_copy_only=False)
            mapping = index.get_indexer(dictionary)
            for i in np.flatnonzero(mapping < 0):
                new_ids.append(dictionary[i])
                index = index.append(pd.Index([dictionary[i]], dtype=object))
                mapping[i] = len(index) - 1
            station = mapping[codes].astype("int32")
            valid = batch.column("valid").cast(pa.timestamp("ns", tz="UTC"))
            ns = valid.cast(pa.int64()).to_numpy(zero_copy_only=False)
            ns = np.where(valid.is_null().to_numpy(zero_copy_only=False), np.iinfo("int64").min, ns)
            day = days_of(ns)
            same = station[1:] == station[:-1]
            violations += int(np.sum(same & (ns[1:] < ns[:-1])))
            seen_switch += int(np.sum(~same))
            if previous_station is not None:
                if station[0] == previous_station[0]:
                    violations += int(ns[0] < previous_station[1])
                else:
                    seen_switch += 1
            previous_station = (station[-1], ns[-1])
            parts.append(runs_of(day, station, row))
            row += len(day)
    runs = (
        merge_runs(*[np.concatenate(c) for c in zip(*parts)])
        if parts
        else runs_of(np.zeros(0, "int32"), np.zeros(0, "int32"), 0)
    )
    # Each station should be one block of rows: one more block than there are stations.
    blocks = seen_switch + 1 if row else 0
    stations_seen = len(np.unique(runs[3])) if row else 0
    violations += max(0, blocks - stations_seen)
    return {"runs": runs, "new_ids": new_ids, "rows": row, "violations": violations}


# -- WIS2 -----------------------------------------------------------------------------
def wis2_repo(prefix: str = WIS2_PREFIX) -> icechunk.Repository:
    """The WIS2 store, read anonymously."""
    storage = icechunk.s3_storage(
        bucket=WIS2_BUCKET, prefix=prefix, region="us-west-2", anonymous=True
    )
    return icechunk.Repository.open(storage)


def wis2_groups(root: zarr.Group, path: str = "") -> Iterator[Tuple[str, zarr.Group]]:
    """Every group holding a ``time`` array, by path."""
    if "time" in dict(root.arrays()):
        yield path, root
    for name, child in root.groups():
        yield from wis2_groups(child, f"{path}/{name}" if path else name)


def time_unit_ns(array: zarr.Array) -> int:
    """Nanoseconds in one unit of a CF ``time`` array (epoch 1970-01-01 only).

    Raises:
        ValueError: The units are not ``<unit> since 1970-01-01``.
    """
    units = str(array.attrs.get("units", ""))
    word, _, since = units.partition(" since ")
    if word not in _UNIT_NS or not since.startswith("1970-01-01"):
        raise ValueError(f"unsupported time units {units!r}")
    return _UNIT_NS[word]


def _positions(group: zarr.Group, name: str, a: int, b: int) -> np.ndarray:
    """Rows ``[a, b)`` of a position variable; NaN where the group has none."""
    if name not in group:
        return np.full(b - a, np.nan)
    return np.asarray(group[name][a:b], "float64")


def index_wis2_rows(
    group: zarr.Group, start: int, stop: int, id_var: str | None, known: np.ndarray
) -> Dict[str, object]:
    """Scan rows ``[start, stop)`` of a group's ``time`` (and station ids) into runs.

    Args:
        group: The wis2 group.
        start: First row.
        stop: End row, exclusive.
        id_var: Variable naming the station or platform, or None.
        known: Station ids already on the store, in order.

    Returns:
        ``runs``, ``new_ids``, ``new_lat``, ``new_lon``, ``violations`` and ``day_stations``
        (day -> station count, or None without ids).
    """
    unit = time_unit_ns(group["time"])
    index = pd.Index(np.asarray(known, dtype=object))
    new_ids: List[str] = []
    new_lat: List[float] = []
    new_lon: List[float] = []
    per_day: Dict[int, set] = {}
    parts = []
    violations = 0
    carry = None
    for a in range(start, stop, BLOCK_ROWS):
        b = min(a + BLOCK_ROWS, stop)
        raw = np.asarray(group["time"][a:b]).astype("int64")
        bad = raw <= 0
        ns = np.where(bad, np.iinfo("int64").min, raw * unit)
        day = days_of(ns)
        ok = ~bad
        if carry is not None:
            ok_prev = np.concatenate([[carry], raw])
            order_viol = (ok_prev[1:] < ok_prev[:-1]) & (raw > 0) & (ok_prev[:-1] > 0)
        else:
            order_viol = (raw[1:] < raw[:-1]) & ok[1:] & ok[:-1]
        violations += int(order_viol.sum())
        carry = raw[-1]
        parts.append(runs_of(day, None, a))
        if id_var:
            ids = pd.Series(np.asarray(group[id_var][a:b]).astype(object))
            codes, uniques = pd.factorize(ids)
            mapping = index.get_indexer(uniques)
            lat = _positions(group, "latitude", a, b)
            lon = _positions(group, "longitude", a, b)
            for u in np.flatnonzero(mapping < 0):
                at = int(np.argmax(codes == u))
                new_ids.append(str(uniques[u]))
                new_lat.append(float(lat[at]))
                new_lon.append(float(lon[at]))
                index = index.append(pd.Index([uniques[u]], dtype=object))
                mapping[u] = len(index) - 1
            gid = mapping[codes]
            frame = pd.DataFrame({"d": day, "s": gid}).drop_duplicates()
            for d, s in zip(frame["d"].to_numpy(), frame["s"].to_numpy()):
                per_day.setdefault(int(d), set()).add(int(s))
    runs = merge_runs(*[np.concatenate(c) for c in zip(*parts)])
    return {
        "runs": runs,
        "new_ids": new_ids,
        "new_lat": new_lat,
        "new_lon": new_lon,
        "violations": violations,
        "day_stations": {d: len(s) for d, s in per_day.items()} if id_var else None,
    }


# -- provider -------------------------------------------------------------------------
class StationTimeIndexProvider(BaseProvider):
    """Index the new rows of the ASOS archive and the WIS2 store.

    One ``run_partition`` call indexes whatever the sources hold that the index does not:
    the years of ASOS files whose size or modification time is new, and the rows of each
    wis2 group beyond those already indexed. The run for a day is therefore a catch-up;
    asking for the same day again finds nothing to do.
    """

    name = "station_time_index"
    append_dim = "run"
    store_prefix = "bkr/obs/station_time_index.icechunk"
    names_in_writer = True
    guard_memory = False

    def __init__(
        self,
        config=None,
        asos_years: Sequence[int] | None = None,
        wis2_groups_: Sequence[str] | None = None,
        sources: Sequence[str] = ("asos", "wis2"),
        max_rows: int = MAX_ROWS,
        asos_root: str = ASOS_ROOT,
        wis2_repo_: icechunk.Repository | None = None,
    ):
        """An indexer of ``sources`` (``"asos"``, ``"wis2"``).

        Args:
            config: Configuration; defaults to the process-wide one.
            asos_years: Years of ASOS files to index, newest first; default the last two.
            wis2_groups_: wis2 groups to index (e.g. ``"land/reports"``); default every
                group of at most ``max_rows`` rows.
            sources: Which sources to index.
            max_rows: Largest wis2 group indexed when no groups are named.
            asos_root: ASOS archive: an S3 path, or a local directory (for tests).
            wis2_repo_: The wis2 repository to read; default the public store.
        """
        super().__init__(config=config)
        self.asos_years = asos_years
        self.wis2_wanted = list(wis2_groups_) if wis2_groups_ is not None else None
        self.sources = tuple(sources)
        self.max_rows = max_rows
        self.asos_root = asos_root
        self._wis2 = wis2_repo_
        self._batches: List[Tuple[str, str, xr.Dataset]] = []
        self.skipped: Dict[str, int] = {}

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Every requested time: :meth:`fetch` decides whether anything is new."""
        return list(desired)

    # The tasks are plain strings: "asos:<year>" or "wis2:<group>".
    def fetch(self, it: pd.Timestamp, temp_dir=None, **kwargs) -> List[str]:
        """Sources' years and groups whose rows the index does not yet hold."""
        repo = self.get_icechunk_repo()
        tasks: List[str] = []
        if "asos" in self.sources:
            fs, root = asos_filesystem(self.asos_root)
            years = self.asos_years or range(it.year, it.year - 2, -1)
            have = _stored(repo, ASOS_GROUP)["keys"]
            for year in sorted(years, reverse=True):
                try:
                    token, _ = asos_token(fs, f"{root}/year={year}/data.parquet")
                except (FileNotFoundError, OSError):
                    continue
                if f"{year}@{token}" not in have:
                    tasks.append(f"asos:{year}")
        if "wis2" in self.sources:
            source = zarr.open_group(self._wis2_repo().readonly_session("main").store, mode="r")
            for path, group in wis2_groups(source):
                rows = int(group["time"].shape[0])
                if self.wis2_wanted is not None and path not in self.wis2_wanted:
                    continue
                if self.wis2_wanted is None and rows > self.max_rows:
                    self.skipped[path] = rows
                    continue
                if rows > _stored(repo, f"{WIS2_GROUP}/{path}")["rows"]:
                    tasks.append(f"wis2:{path}")
        if self.skipped:
            logger.info(
                f"{self.name}: skipped {len(self.skipped)} group(s) over {self.max_rows} rows"
            )
        return tasks

    def _wis2_repo(self) -> icechunk.Repository:
        if self._wis2 is None:
            self._wis2 = wis2_repo()
        return self._wis2

    def process(self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs):
        """Scan each task into the dataset to append, kept on ``self._batches``."""
        repo = self.get_icechunk_repo()
        self._batches = []
        for task in input_files:
            kind, _, what = task.partition(":")
            if kind == "asos":
                self._batches.append(self._asos(repo, int(what)))
            else:
                self._batches.append(self._wis2_group(repo, what))
        return xr.Dataset(attrs={"station_time_index_tasks": ",".join(input_files)})

    def _asos(self, repo: icechunk.Repository, year: int) -> Tuple[str, str, xr.Dataset]:
        fs, root = asos_filesystem(self.asos_root)
        path = f"{root}/year={year}/data.parquet"
        token, size = asos_token(fs, path)
        stored = _stored(repo, ASOS_GROUP)
        known = stored["stations"]
        t0 = time.time()
        scan = index_asos_file(fs, path, known)
        meta = asos_station_table(fs, root)
        new = pd.DataFrame({"station_id": scan["new_ids"]}).merge(meta, how="left", on="station_id")
        first, count, day, station = scan["runs"]
        order, days = day_table(first, count, day, station, stored["parts"], stored["runs"], True)
        runs = (first[order], count[order], day[order], station[order])
        key = f"{year}@{token}"
        version = 1 + max([v for k, v in stored["keys"].items() if k.startswith(f"{year}@")] or [0])
        logger.info(
            f"{self.name}: asos {year}: {scan['rows']} rows, {len(first)} runs, "
            f"{len(days['day'])} days in {time.time() - t0:.0f} s"
        )
        ds = pack(
            key, version, scan["rows"], 0, scan["violations"] == 0, scan["violations"],
            runs, days, stored["parts"], new, self.asos_attrs(), stored["parts"] == 0,
        )  # fmt: skip
        return ASOS_GROUP, key, ds

    def _wis2_group(self, repo: icechunk.Repository, path: str) -> Tuple[str, str, xr.Dataset]:
        source = zarr.open_group(self._wis2_repo().readonly_session("main").store, mode="r")
        group = source[path]
        total = int(group["time"].shape[0])
        target = f"{WIS2_GROUP}/{path}"
        stored = _stored(repo, target)
        start = stored["rows"]
        id_var = WIS2_ID_VARS.get(path)
        t0 = time.time()
        scan = index_wis2_rows(group, start, total, id_var, stored["stations"])
        first, count, day, station = scan["runs"]
        order, days = day_table(first, count, day, station, stored["parts"], stored["runs"], False)
        if scan["day_stations"] is not None:
            days["day_stations"] = np.array(
                [scan["day_stations"].get(int(d), 0) for d in days["day"]], "int32"
            )
        runs = (first[order], count[order], day[order], station[order])
        key = f"rows:{start}-{total}"
        new = pd.DataFrame(
            {
                "station_id": scan["new_ids"],
                "latitude": scan["new_lat"],
                "longitude": scan["new_lon"],
            }
        )
        logger.info(
            f"{self.name}: wis2 {path}: {total - start} rows, {len(first)} runs in "
            f"{time.time() - t0:.0f} s"
        )
        ds = pack(
            key, 1, total - start, start, scan["violations"] == 0, scan["violations"],
            runs, days, stored["parts"], new, self.wis2_attrs(path), stored["parts"] == 0,
        )  # fmt: skip
        return target, key, ds

    @staticmethod
    def asos_attrs() -> dict:
        """Attributes of the ASOS group."""
        return {
            "title": "Row index of the dynamical.org ASOS/AWOS GeoParquet archive",
            "source": f"s3://{ASOS_ROOT}",
            "source_url": "https://dynamical.org/catalog/asos-parquet/",
            "order": "rows ordered by station, then time; one file per year; row numbers per file",
            "attribution": "Observations: Iowa Environmental Mesonet; archive: dynamical.org",
        }

    @staticmethod
    def wis2_attrs(path: str) -> dict:
        """Attributes of a wis2 group."""
        return {
            "title": f"Row index of {path} in bkr/obs/wis2.icechunk",
            "source": f"s3://{WIS2_BUCKET}/{WIS2_PREFIX}",
            "order": "rows in arrival order: time nearly, not exactly, sorted",
            "attribution": "WMO WIS2 Global Cache",
        }

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append each scanned part to its group, with its ledger entry."""
        wrote = False
        for path, key, ds in self._batches:
            for attempt in range(1, multidim.COMMIT_ATTEMPTS + 1):
                try:
                    wrote |= multidim._append_once(repo, ds, key, set(), self.name, path=path)
                    break
                except (icechunk.ConflictError, icechunk.RebaseFailedError) as exc:
                    if attempt == multidim.COMMIT_ATTEMPTS:
                        raise
                    logger.warning(f"{self.name}: commit conflicted ({exc}); trying again")
                    time.sleep(attempt)
        self._batches = []
        return wrote


# -- reader ---------------------------------------------------------------------------
def open_window(
    start,
    end,
    source: str,
    group: str | None = None,
    repo: icechunk.Repository | None = None,
    bbox: tuple[float, float, float, float] | None = None,
) -> pd.DataFrame:
    """Row ranges holding the rows of a time window, without reading the source.

    The ranges cover every UTC day touched by ``[start, end)``: filter the source's time
    column for the exact window.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        source: ``"dynamical_asos"`` or ``"wis2"``.
        group: The wis2 group (``"land/reports"``); not used for ASOS.
        repo: The index store; defaults to the configured one.
        bbox: ``(west, south, east, north)``: keep only stations inside it (needs station
            positions; runs without a recorded station are kept).

    Returns:
        One row per range: ``part`` (the file, ``"2025@..."``, or the block), ``first_row``,
        ``row_count``, ``day`` (``datetime64[D]``), ``station_id`` (None where not recorded)
        and ``stop_row``. Rows are those of the file (ASOS) or of the wis2 group.

    Raises:
        KeyError: The source or group is not indexed.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(StationTimeIndexProvider.store_prefix)
    path = ASOS_GROUP if source == ASOS_GROUP or source == "asos" else f"{WIS2_GROUP}/{group}"
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=path, mode="r")
    except zarr.errors.GroupNotFoundError as exc:
        raise KeyError(f"{path} is not indexed") from exc
    lo = int(naive_utc(start).floor("D").value // _DAY_NS)
    hi = int(-(-naive_utc(end).value // _DAY_NS))
    days = np.asarray(node["day"][:])
    pick = np.flatnonzero((days >= lo) & (days < hi))
    keys = _strings(node["part_key"])
    versions = np.asarray(node["part_version"][:])
    newest: Dict[str, int] = {}
    for k, v in zip(keys, versions):
        stem = k.split("@")[0]
        newest[stem] = max(newest.get(stem, 0), int(v))
    current = np.array(
        [("@" not in k) or newest[k.split("@")[0]] == v for k, v in zip(keys, versions)]
    )
    out = []
    run_start = np.asarray(node["day_run_start"][:])
    run_count = np.asarray(node["day_run_count"][:])
    day_part = np.asarray(node["day_part"][:])
    stations = _strings(node["station_id"]) if "station_id" in node else None
    lat = np.asarray(node["latitude"][:]) if "latitude" in node else None
    lon = np.asarray(node["longitude"][:]) if "longitude" in node else None
    for i in pick:
        if not current[day_part[i]]:
            continue
        a, n = int(run_start[i]), int(run_count[i])
        first = np.asarray(node["run_first"][a : a + n])
        count = np.asarray(node["run_count"][a : a + n])
        station = np.asarray(node["run_station"][a : a + n])
        frame = pd.DataFrame(
            {
                "part": keys[day_part[i]],
                "first_row": first,
                "row_count": count.astype("int64"),
                "day": np.datetime64("1970-01-01", "D") + np.timedelta64(int(days[i]), "D"),
                "_station": station,
            }
        )
        out.append(frame)
    if not out:
        frame = pd.DataFrame({c: [] for c in ("part", "first_row", "row_count", "day", "_station")})
    else:
        frame = pd.concat(out, ignore_index=True)
    st = frame["_station"].to_numpy("int64")
    known = st >= 0
    ids = np.full(len(frame), None, dtype=object)
    if stations is not None and known.any():
        ids[known] = stations[st[known]]
    frame["station_id"] = ids
    if bbox is not None and lat is not None and known.any():
        west, south, east, north = bbox
        la, lo_ = np.full(len(frame), np.nan), np.full(len(frame), np.nan)
        la[known], lo_[known] = lat[st[known]], lon[st[known]]
        inside = (la >= south) & (la <= north) & (lo_ >= west) & (lo_ <= east)
        frame = frame[inside | ~known]
    frame["stop_row"] = frame["first_row"] + frame["row_count"]
    return frame.drop(columns="_station").reset_index(drop=True)


__all__ = [
    "StationTimeIndexProvider",
    "day_table",
    "index_asos_file",
    "index_wis2_rows",
    "merge_runs",
    "open_window",
    "runs_of",
]

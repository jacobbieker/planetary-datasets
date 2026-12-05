"""Météo-France hourly climatological station data, copied from its open-data bucket.

Météo-France publishes the hourly records of its climatological network (every station
it has ever run in metropolitan France and overseas, ~1,000 reporting today; radiation at
a few hundred) as gzipped, semicolon-separated CSV under::

    https://meteofrance.s3.sbg.io.cloud.ovh.net/data/synchro_ftp/BASE/HOR/

one file per department and period: ``H_<dep>_<yyyy>-<yyyy>.csv.gz`` for a closed decade,
``H_<dep>_previous-2020-2024.csv.gz`` and ``H_<dep>_latest-2025-2026.csv.gz`` for the
recent years (the latter rewritten every morning). The fields are described in
``H_descriptif_champs.csv`` next to them: station number, name, position and altitude,
the hour ``AAAAMMJJHH`` (UTC), and ~110 hourly variables, each followed by its quality
code ``Q<name>``. They include the hourly global, direct, diffuse, ultraviolet and
infrared radiation (``GLO``, ``DIR``, ``DIF``, ``UV``, ``INFRAR``, in J/cm² over the UTC
hour; the ``...2`` variants are over the true-solar-time hour) and sunshine (``INS``).
Licence: Etalab Open Licence 2.0 (attribution).

Every variable is kept, under its published name and in its published unit (see
:data:`FIELDS`); values are float32, which holds the published tenths exactly as
decimals are read. Quality codes are int8: 9 filtered (first-level checks passed),
1 validated, 0 protected (validated by a climatologist), 2 doubtful, and -1 where the
file has none. Nothing is filtered. A month is copied once, after it has settled, so its
codes are those of the day it was written; Météo-France validates the recent years
further over the following months.

Layout. Like :mod:`~planetary_datasets.providers.observations.openaq`, the store
``bkr/obs/meteofrance_hourly.icechunk`` is flat, with three growing dimensions:

* ``observation``: one row per station and hour: ``time``, ``station_index`` (row on
  ``station``), every variable and every quality code. Within a month the rows are
  ordered by time, then station.
* ``station``: one row per station *position*: ``station_id`` (the 8-digit
  ``NUM_POSTE``), ``station_name``, ``latitude``, ``longitude``, ``altitude``. A station
  that moved or was renamed gets a second row; rows are written when first seen.
* ``day``: one row per day with rows: ``day_date``, ``day_start`` (first row on
  ``observation``) and ``day_count``. :func:`open_meteofrance_hourly` reads only the days
  asked for.

Partitions are calendar months, recorded in the store's ledger. The source files are
decades, so each file is downloaded once and kept as parquet, a row group per month,
under the data directory (~15 GB for the whole archive); a file is fetched again when the
bucket shows it changed.
"""

from __future__ import annotations

import contextlib
import fcntl
import gzip
import pathlib
import re
import tempfile
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import Dict, Iterable, Iterator, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv
import pyarrow.parquet as pq
import requests
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc, read_station_days

ENDPOINT = "https://meteofrance.s3.sbg.io.cloud.ovh.net"
HOURLY_PREFIX = "data/synchro_ftp/BASE/HOR/"
STORE_PREFIX = "bkr/obs/meteofrance_hourly.icechunk"
#: The first decade any department has a file for.
FIRST_MONTH = "1770-01-01"
#: Days after a month's end before it is copied: the ``latest`` files are rewritten each
#: morning with the previous day's records.
SETTLE_DAYS = 5
#: :meth:`MeteoFranceHourlyProvider.fetch`'s input for a settled month no file covers.
EMPTY_SOURCE = "empty:"
#: Seconds a bucket listing is reused for.
LISTING_TTL = 6 * 3600
#: Least width a fixed-width station string array is widened to, in characters.
NAME_WIDTH = 64
LICENSE = "Etalab Open Licence 2.0 (https://www.etalab.gouv.fr/licence-ouverte-open-licence)"

FILE_RE = re.compile(
    r"H_(?P<dep>[0-9A-Z]+)_(?:(?P<kind>latest|previous)-)?(?P<first>\d{4})-(?P<last>\d{4})"
    r"\.csv\.gz$"
)
#: Station columns, by the name stored.
STATION_FIELDS = {
    "NUM_POSTE": "station_id",
    "NOM_USUEL": "station_name",
    "LAT": "latitude",
    "LON": "longitude",
    "ALTI": "altitude",
}
TIME_FIELD = "AAAAMMJJHH"
#: Integer code columns with no ``Q`` prefix.
STATUS_FIELDS = ("STATUS_FXI3S", "STATUS_DXI3S")
#: Quality code for a value the file gives no code for.
NO_CODE = -1

_TENTHS = "in tenths"
#: Published name to (units, description), from ``H_descriptif_champs.csv``. Times of day
#: (``HXY``, ``HTN``, ...) are ``hhmm`` UTC numbers. A field not listed is still stored.
FIELDS: Dict[str, Tuple[str, str]] = {
    "RR1": ("mm", "precipitation in the hour"),
    "DRR1": ("min", "duration of precipitation in the hour"),
    "FF": ("m s-1", "10-min mean wind speed at 10 m"),
    "DD": ("degree", "direction of FF"),
    "FXY": ("m s-1", "highest FF in the hour"),
    "DXY": ("degree", "direction of FXY"),
    "HXY": ("hhmm", "time of FXY"),
    "FXI": ("m s-1", "highest instantaneous wind speed in the hour, at 10 m"),
    "DXI": ("degree", "direction of FXI"),
    "HXI": ("hhmm", "time of FXI"),
    "FF2": ("m s-1", "10-min mean wind speed at 2 m"),
    "DD2": ("degree", "direction of FF2"),
    "FXI2": ("m s-1", "highest instantaneous wind speed in the hour, at 2 m"),
    "DXI2": ("degree", "direction of FXI2"),
    "HXI2": ("hhmm", "time of FXI2"),
    "FXI3S": ("m s-1", "highest 3-s mean wind speed in the hour"),
    "DXI3S": ("degree", "direction of FXI3S"),
    "HFXI3S": ("hhmm", "time of FXI3S"),
    "T": ("degC", "air temperature under shelter, instantaneous"),
    "TD": ("degC", "dew-point temperature"),
    "TN": ("degC", "lowest air temperature in the hour"),
    "HTN": ("hhmm", "time of TN"),
    "TX": ("degC", "highest air temperature in the hour"),
    "HTX": ("hhmm", "time of TX"),
    "DG": ("min", "duration of frost (T <= 0 degC) in the hour"),
    "T10": ("degC", "soil temperature 10 cm below ground"),
    "T20": ("degC", "soil temperature 20 cm below ground"),
    "T50": ("degC", "soil temperature 50 cm below ground"),
    "T100": ("degC", "soil temperature 1 m below ground"),
    "TNSOL": ("degC", "lowest temperature 10 cm above ground"),
    "TN50": ("degC", "lowest temperature 50 cm above ground"),
    "TCHAUSSEE": ("degC", "surface temperature on grass or tarmac"),
    "DHUMEC": ("min", "leaf wetness duration"),
    "U": ("%", "relative humidity"),
    "UN": ("%", "lowest relative humidity in the hour"),
    "HUN": ("hhmm", "time of UN"),
    "UX": ("%", "highest relative humidity in the hour"),
    "HUX": ("hhmm", "time of UX"),
    "DHUMI40": ("min", "duration with relative humidity <= 40%"),
    "DHUMI80": ("min", "duration with relative humidity >= 80%"),
    "TSV": ("hPa", "water vapour pressure"),
    "PMER": ("hPa", "mean sea-level pressure (stations at or below 750 m)"),
    "PSTAT": ("hPa", "station pressure"),
    "PMERMIN": ("hPa", "lowest mean sea-level pressure in the hour"),
    "GEOP": ("mgp", "geopotential (stations above 750 m)"),
    "N": ("okta", "total cloud cover; 9 = sky obscured"),
    "NBAS": ("okta", "cover of the lowest main cloud layer"),
    "CL": ("1", "SYNOP low cloud code"),
    "CM": ("1", "SYNOP middle cloud code"),
    "CH": ("1", "SYNOP high cloud code"),
    **{
        f"{kind}{layer}": (unit, f"{what} of cloud layer {layer}")
        for layer in range(1, 5)
        for kind, unit, what in (
            ("N", "okta", "cover"),
            ("C", "1", "WMO genus code (0 Ci ... 9 Cb)"),
            ("B", "m", "base"),
        )
    },
    "VV": ("m", "visibility"),
    "DVV200": ("min", "duration with visibility < 200 m"),
    "WW": ("1", "present weather, WMO code table 4677"),
    "W1": ("1", "past weather 1, WMO code table 4687"),
    "W2": ("1", "past weather 2, WMO code table 4687"),
    "SOL": ("1", "state of ground without snow, WMO code"),
    "SOLNG": ("1", "state of ground with snow, WMO code"),
    "TMER": ("degC", "sea temperature"),
    "VVMER": ("1", "visibility towards the sea, WMO code"),
    "ETATMER": ("1", "state of the sea, WMO code"),
    "DIRHOULE": ("degree", "swell direction; 999 = variable"),
    "HVAGUE": ("m", "wave height"),
    "PVAGUE": ("s", "wave period"),
    "HNEIGEF": ("cm", "fresh snow in 6 h"),
    "NEIGETOT": ("cm", "total snow depth"),
    "TSNEIGE": ("degC", "snow surface temperature"),
    "TUBENEIGE": ("cm", "snow tube penetration"),
    "HNEIGEFI3": ("cm", "fresh snow in 3 h"),
    "HNEIGEFI1": ("cm", "fresh snow in 1 h"),
    "ESNEIGE": ("1", "state of the snow surface code"),
    "CHARGENEIGE": ("kg m-2", "snow load"),
    "GLO": ("J cm-2", "global radiation over the UTC hour"),
    "GLO2": ("J cm-2", "global radiation over the true-solar-time hour"),
    "DIR": ("J cm-2", "direct radiation over the UTC hour"),
    "DIR2": ("J cm-2", "direct radiation over the true-solar-time hour"),
    "DIF": ("J cm-2", "diffuse radiation over the UTC hour"),
    "DIF2": ("J cm-2", "diffuse radiation over the true-solar-time hour"),
    "UV": ("J cm-2", "ultraviolet radiation over the UTC hour"),
    "UV2": ("J cm-2", "ultraviolet radiation over the true-solar-time hour"),
    "UV_INDICE": ("1", "UV index"),
    "INFRAR": ("J cm-2", "infrared radiation over the UTC hour"),
    "INFRAR2": ("J cm-2", "infrared radiation over the true-solar-time hour"),
    "INS": ("min", "sunshine over the UTC hour"),
    "INS2": ("min", "sunshine over the true-solar-time hour"),
    "TLAGON": ("1", "unused field"),
    "TVEGETAUX": ("1", "unused field"),
    "ECOULEMENT": ("1", "unused field"),
}
QUALITY_ATTRS = {
    "flag_values": [NO_CODE, 0, 1, 2, 9],
    "flag_meanings": "no_code protected validated doubtful filtered",
}
DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "end of the hour the values are for, UTC"},
    "station_index": {"long_name": "row of this observation's station on the station dimension"},
    "station_id": {"long_name": "Météo-France station number (NUM_POSTE)"},
    "station_name": {"long_name": "station name (NOM_USUEL)"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "altitude": {"units": "m", "long_name": "altitude of the shelter (or rain gauge)"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}
STORE_ATTRS = {
    "title": "Météo-France hourly climatological station data",
    "source": f"{ENDPOINT}/{HOURLY_PREFIX}",
    "references": "https://meteo.data.gouv.fr (Données climatologiques de base - horaires)",
    "license": LICENSE,
    "institution": "Météo-France",
}


@dataclass(frozen=True)
class SourceFile:
    """One department-period file in the bucket."""

    key: str
    department: str
    first_year: int
    last_year: int
    etag: str
    last_modified: str

    @property
    def url(self) -> str:
        """Where to download it."""
        return f"{ENDPOINT}/{self.key}"

    @property
    def name(self) -> str:
        """The file name, without directories."""
        return self.key.rsplit("/", 1)[-1]

    @property
    def cache_name(self) -> str:
        """Its parquet name in the cache: one per version of the file."""
        stem = self.name.removesuffix(".csv.gz")
        return f"{stem}.{re.sub(r'[^0-9a-f]', '', self.etag.lower())[:16] or 'x'}.parquet"


def parse_listing(xml_text: str) -> Tuple[List[SourceFile], str | None]:
    """The hourly files of one S3 ``ListObjectsV2`` page, and its continuation token.

    Args:
        xml_text: The response body.

    Returns:
        The files named like :data:`FILE_RE` (others are skipped), and the token for the
        next page, or None on the last.
    """
    root = ET.fromstring(xml_text)
    ns = {"s3": root.tag.split("}")[0].strip("{")} if root.tag.startswith("{") else {}
    prefix = "s3:" if ns else ""
    files = []
    for item in root.findall(f"{prefix}Contents", ns):
        key = item.findtext(f"{prefix}Key", "", ns)
        match = FILE_RE.search(key)
        if not match:
            continue
        files.append(
            SourceFile(
                key=key,
                department=match.group("dep"),
                first_year=int(match.group("first")),
                last_year=int(match.group("last")),
                etag=item.findtext(f"{prefix}ETag", "", ns).strip('"'),
                last_modified=item.findtext(f"{prefix}LastModified", "", ns),
            )
        )
    truncated = root.findtext(f"{prefix}IsTruncated", "false", ns).lower() == "true"
    token = root.findtext(f"{prefix}NextContinuationToken", None, ns) if truncated else None
    return files, token


def list_files(prefix: str = HOURLY_PREFIX, attempts: int = 5) -> List[SourceFile]:
    """Every hourly file in the bucket."""
    files: List[SourceFile] = []
    token = None
    while True:
        params = {"list-type": "2", "prefix": prefix, "max-keys": "1000"}
        if token:
            params["continuation-token"] = token
        for attempt in range(1, attempts + 1):
            try:
                response = requests.get(f"{ENDPOINT}/", params=params, timeout=60)
                response.raise_for_status()
                break
            except requests.RequestException:
                if attempt == attempts:
                    raise
                time.sleep(2**attempt)
        page, token = parse_listing(response.text)
        files.extend(page)
        if token is None:
            return files


def files_for_month(files: Iterable[SourceFile], month: pd.Timestamp) -> List[SourceFile]:
    """The files whose years hold ``month``, every department's."""
    return sorted(
        (f for f in files if f.first_year <= month.year <= f.last_year), key=lambda f: f.key
    )


def column_types(header: List[str]) -> Dict[str, pa.DataType]:
    """The type each column of a file is read as."""
    names = set(header)
    types: Dict[str, pa.DataType] = {}
    for column in header:
        if column in ("NUM_POSTE", "NOM_USUEL", TIME_FIELD):
            types[column] = pa.string()
        elif column in ("LAT", "LON", "ALTI"):
            types[column] = pa.float64()
        elif is_quality(column, names) or column in STATUS_FIELDS:
            types[column] = pa.int8()
        else:
            types[column] = pa.float32()
    return types


def is_quality(column: str, names: Iterable[str]) -> bool:
    """Whether ``column`` is the quality code of another column."""
    return column.startswith("Q") and column[1:] in set(names)


def read_csv(path: pathlib.Path | str) -> pa.Table:
    """One hourly file as a table with a ``time`` column, ordered by time, then station.

    Args:
        path: A file as published (gzipped or not).

    Returns:
        Every column of the file, typed by :func:`column_types`, plus ``time``
        (``timestamp[ns]``, from ``AAAAMMJJHH``); rows without a readable hour are dropped.
    """
    path = pathlib.Path(path)
    with open(path, "rb") as handle:
        opener = gzip.open if handle.read(2) == b"\x1f\x8b" else open
    with opener(path, "rt", encoding="utf-8-sig") as handle:
        header = handle.readline().strip().split(";")
    table = pcsv.read_csv(
        path,
        read_options=pcsv.ReadOptions(block_size=1 << 24),
        parse_options=pcsv.ParseOptions(delimiter=";"),
        convert_options=pcsv.ConvertOptions(
            column_types=column_types(header), strings_can_be_null=False
        ),
    )
    stamps = pc.strptime(table[TIME_FIELD], format="%Y%m%d%H", unit="ns", error_is_null=True)
    table = table.append_column("time", stamps).filter(pc.is_valid(stamps))
    order = pc.sort_indices(table, sort_keys=[("time", "ascending"), ("NUM_POSTE", "ascending")])
    return table.take(order)


def write_month_groups(table: pa.Table, path: pathlib.Path) -> None:
    """``table`` (ordered by time) as parquet at ``path``, one row group per month."""
    months = pc.strftime(table["time"], format="%Y%m").to_numpy(zero_copy_only=False)
    tmp = path.with_suffix(".tmp")
    with pq.ParquetWriter(tmp, table.schema, compression="zstd") as writer:
        if not len(months):
            writer.write_table(table)
        bounds = np.flatnonzero(months[1:] != months[:-1]) + 1
        for start, stop in zip(np.r_[0, bounds], np.r_[bounds, len(months)]):
            if stop > start:
                writer.write_table(table.slice(int(start), int(stop - start)))
    tmp.rename(path)


@contextlib.contextmanager
def _locked(path: pathlib.Path) -> Iterator[None]:
    """An exclusive lock on ``path`` while the block runs."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def read_month(path: pathlib.Path, month: pd.Timestamp) -> pa.Table:
    """The rows of ``month`` in a cached parquet file."""
    lo = pa.scalar(np.datetime64(month, "ns"), pa.timestamp("ns"))
    hi = pa.scalar(np.datetime64(month + pd.offsets.MonthBegin(1), "ns"), pa.timestamp("ns"))
    return pq.read_table(path, filters=[("time", ">=", lo), ("time", "<", hi)])


def month_table(tables: List[pa.Table]) -> pd.DataFrame:
    """Rows of several files as one frame, ordered by time then station.

    A station and hour in more than one file (two periods overlapping while the bucket
    rolls over a year) keeps the row of the later file in ``tables``.
    """
    if not tables:
        return pd.DataFrame()
    table = pa.concat_tables(tables, promote_options="default")
    frame = table.to_pandas(types_mapper=None, self_destruct=True)
    frame = frame.drop_duplicates(["NUM_POSTE", "time"], keep="last")
    return frame.sort_values(["time", "NUM_POSTE"], kind="stable").reset_index(drop=True)


def station_table(frame: pd.DataFrame) -> pd.DataFrame:
    """The distinct station positions in ``frame``, as stored on ``station``."""
    stations = frame[list(STATION_FIELDS)].drop_duplicates().rename(columns=STATION_FIELDS)
    return stations.reset_index(drop=True)


_POSITION = ("latitude", "longitude", "altitude")


def _station_key(stations: pd.DataFrame) -> pd.MultiIndex:
    """Station rows as an index, a missing position matching another missing one."""
    key = stations[list(STATION_FIELDS.values())].astype(
        {"station_id": str, "station_name": str, **{c: "float64" for c in _POSITION}}
    )
    return pd.MultiIndex.from_frame(key.fillna({c: np.inf for c in _POSITION}))


def to_dataset(frame: pd.DataFrame, stored: pd.DataFrame, start: int, first: bool) -> xr.Dataset:
    """A month's rows in the store's layout.

    Args:
        frame: From :func:`month_table`.
        stored: The stations the store has, in order (columns of :data:`STATION_FIELDS`).
        start: The store's length on ``observation``, where the rows will begin.
        first: Whether this is the store's first write (adds :data:`STORE_ATTRS`).

    Returns:
        Variables on ``observation``, on ``station`` (positions new to the store only) and
        on ``day``.
    """
    seen = station_table(frame)
    seen_key = _station_key(seen)
    known = _station_key(stored)
    new = np.flatnonzero(~seen_key.isin(known))
    index = known.append(seen_key[new])
    rows = _station_key(frame[list(STATION_FIELDS)].rename(columns=STATION_FIELDS))
    # A station row can be in the store twice (names cut short by a fixed-width array
    # once failed to match); rows point at its first.
    unique = np.flatnonzero(~index.duplicated(keep="first"))
    station_index = index[unique].get_indexer(rows)
    if (station_index < 0).any():
        raise ValueError("meteofrance: a row's station is missing from the station table")
    obs = "observation"
    names = [c for c in frame.columns if c not in STATION_FIELDS and c not in (TIME_FIELD, "time")]
    quality = [c for c in names if is_quality(c, names) or c in STATUS_FIELDS]
    values = [c for c in names if c not in quality]
    times = frame["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    data = {
        "time": (obs, times),
        "station_index": (obs, unique[station_index].astype("int32")),
        **{c: (obs, frame[c].to_numpy("float32", na_value=np.nan)) for c in values},
        **{c: (obs, frame[c].fillna(NO_CODE).to_numpy("int8")) for c in quality},
        # Object, so stored as variable-length strings: a fixed width taken from the
        # first month cuts a later station's longer name short.
        **{
            c: ("station", seen[c].astype(str).to_numpy(object)[new])
            for c in ("station_id", "station_name")
        },
        **{
            c: ("station", seen[c].to_numpy("float64")[new])
            for c in ("latitude", "longitude", "altitude")
        },
        "day_date": ("day", day_dates),
        "day_start": ("day", (start + day_first).astype("int64")),
        "day_count": ("day", day_counts.astype("int64")),
    }
    ds = xr.Dataset(data)
    for name in values:
        units, description = FIELDS.get(name, ("", ""))
        ds[name].attrs.update({"long_name": description or name, "units": units} if units else {})
    for name in quality:
        target = name[1:] if name.startswith("Q") else name
        ds[name].attrs.update(
            {"long_name": f"quality code of {target}", **QUALITY_ATTRS}
            if name not in STATUS_FIELDS
            else {"long_name": "how FXI3S/DXI3S was obtained (see H_descriptif_champs.csv)"}
        )
    for name, attrs in DESCRIPTIONS.items():
        ds[name].attrs.update(attrs)
    if first:
        ds.attrs.update(STORE_ATTRS)
    return ds


def _stored(repo: icechunk.Repository) -> Tuple[pd.DataFrame, int, bool]:
    """The store's stations, its length on ``observation``, and whether it exists."""
    empty = pd.DataFrame({c: [] for c in STATION_FIELDS.values()})
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return empty, 0, False
    if "station_id" not in group:
        return empty, 0, False
    stations = pd.DataFrame({c: group[c][:] for c in STATION_FIELDS.values()})
    return stations, int(group["time"].shape[0]), True


def fit_station_names(repo: icechunk.Repository, seen: pd.DataFrame, label: str) -> None:
    """Let fixed-width station string arrays hold ``seen``'s, and undo earlier cuts.

    Stores first written before ``station_id`` and ``station_name`` were variable-length
    hold them at the width of the first month's longest; a longer name appended later was
    cut to it (``LONS - ECOLE NORMA``). Each such array is widened to hold every value in
    ``seen`` (:func:`station_table`), and stored names that are exactly a cut of their
    station's name in ``seen`` are restored.
    """
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return
    widths = {}
    for name in ("station_id", "station_name"):
        if name not in group or group[name].dtype.kind != "U":
            continue
        widths[name] = group[name].dtype.itemsize // 4
        longest = int(seen[name].astype(str).str.len().max()) if len(seen) else 0
        if longest > widths[name]:
            multidim.widen(repo, name, np.dtype(f"<U{max(longest, NAME_WIDTH)}"), label)
    if "station_name" not in widths:
        return
    width = widths["station_name"]
    names = dict(zip(seen["station_id"].astype(str), seen["station_name"].astype(str)))
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, mode="a")
    array = group["station_name"]
    cut = [
        (row, names[sid])
        for row, (sid, name) in enumerate(zip(group["station_id"][:].astype(str), array[:]))
        if sid in names
        and len(name) == width
        and names[sid] != name
        and names[sid].startswith(name)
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


def settled(month: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether ``month`` ended at least :data:`SETTLE_DAYS` ago."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    end = naive_utc(month).normalize().replace(day=1) + pd.offsets.MonthBegin(1)
    return now - end >= pd.Timedelta(SETTLE_DAYS, "D")


class MeteoFranceHourlyProvider(BaseProvider):
    """One month of every Météo-France hourly station into ``meteofrance_hourly``.

    Args:
        config: The configuration; defaults to the process-wide one.
        departments: Only these departments (``"01"``, ``"971"``, ...); all by default.
    """

    name = "meteofrance_hourly"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the published names.
    names_in_writer = True

    def __init__(self, config=None, departments: Iterable[str] | None = None):
        """A provider over every department, or ``departments``."""
        super().__init__(config=config)
        self.departments = set(departments) if departments is not None else None
        self._listing: Tuple[float, List[SourceFile]] | None = None

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where the files are kept as parquet."""
        return self.config.data_dir / "meteofrance_hourly" / "parquet"

    def listing(self) -> List[SourceFile]:
        """The bucket's hourly files, listed at most every :data:`LISTING_TTL` seconds."""
        if self._listing is None or time.monotonic() - self._listing[0] > LISTING_TTL:
            files = list_files()
            if self.departments is not None:
                files = [f for f in files if f.department in self.departments]
            self._listing = (time.monotonic(), files)
        return self._listing[1]

    def cached(self, source: SourceFile) -> pathlib.Path:
        """``source`` as parquet in the cache, downloading and converting it if needed.

        Older versions of the same file are removed once the new one is in place.
        """
        path = self.cache_dir / source.cache_name
        stem = source.name.removesuffix(".csv.gz")
        with _locked(self.cache_dir / f"{stem}.lock"):
            if path.exists():
                return path
            with tempfile.TemporaryDirectory(dir=self.config.scratch_dir) as tmp:
                local = pathlib.Path(tmp) / source.name
                if download_one(source.url, local, retries=5, backoff=5.0) is None:
                    raise RuntimeError(f"{self.name}: could not download {source.url}")
                write_month_groups(read_csv(local), path)
            for old in self.cache_dir.glob(f"{stem}.*.parquet"):
                if old != path:
                    old.unlink(missing_ok=True)
        return path

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The month's files as cached parquet; :data:`EMPTY_SOURCE` if none covers it."""
        month = naive_utc(it).normalize().replace(day=1)
        if not settled(month):
            logger.debug(f"{self.name}: {month:%Y-%m} has not settled yet")
            return []
        sources = files_for_month(self.listing(), month)
        if not sources:
            return [EMPTY_SOURCE]
        self.config.scratch_dir.mkdir(parents=True, exist_ok=True)
        return [str(self.cached(s)) for s in sources]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The month's rows from every file, ordered by time then station, on ``row``."""
        month = naive_utc(it).normalize().replace(day=1)
        paths = [p for p in input_files if p != EMPTY_SOURCE]
        # Decade files before the rolling ones, so an overlap keeps the newer row.
        paths.sort(key=lambda p: ("latest" in p, "previous" in p, p))
        frame = month_table(
            [t for t in (read_month(pathlib.Path(p), month) for p in paths) if t.num_rows]
        )
        ds = xr.Dataset({c: ("row", frame[c].to_numpy()) for c in frame.columns})
        ds.attrs["meteofrance_month"] = f"{month:%Y-%m}"
        logger.info(f"{self.name}: {len(frame)} row(s) from {len(paths)} file(s) for {month:%Y-%m}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the month's rows, its new stations and its days, with the ledger.

        Returns:
            True if rows were written; False for a month without any.
        """
        month = processed.attrs["meteofrance_month"]
        if processed.sizes.get("row", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, month, label=self.name)
                logger.info(f"{self.name}: {month} has no rows; recorded as empty")
            return False
        frame = processed.to_dataframe().reset_index(drop=True)
        fit_station_names(repo, station_table(frame), self.name)
        stations, start, exists = _stored(repo)
        return multidim.append_partition(
            repo, to_dataset(frame, stations, start, not exists), month, label=self.name
        )


def open_meteofrance_hourly(
    start,
    end,
    variables: Iterable[str] | None = None,
    bbox: Tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Hourly rows between two times, with their stations' attributes, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        variables: Published names to read (``["T", "GLO", "DIF"]``) with their quality
            codes; every variable by default.
        bbox: Keep only stations inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, the variables and codes, and the
        station's ``station_id``, ``station_name``, ``latitude``, ``longitude`` and
        ``altitude``, ordered by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    names = None
    if variables is not None:
        wanted = set(variables) | {f"Q{v}" for v in variables}
        store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
        names = [n for n in store.data_vars if store[n].dims == ("observation",) and n in wanted]
    return read_station_days(repo, start, end, list(STATION_FIELDS.values()), bbox, names=names)


__all__ = [
    "FIELDS",
    "FIRST_MONTH",
    "MeteoFranceHourlyProvider",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "SourceFile",
    "files_for_month",
    "list_files",
    "open_meteofrance_hourly",
    "parse_listing",
    "read_csv",
    "settled",
    "to_dataset",
]

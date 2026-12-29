r"""Catalogue of the Brightband NNJA-AI Parquet row groups, kept as an Icechunk store.

Source: the anonymous Google Cloud Storage bucket ``gs://nnja-ai``. NNJA-AI is Brightband's
AI-ready conversion to Parquet of the NOAA-NASA Joint Archive (NNJA) of Observations for Earth
System Reanalysis: ``data/<version>/<family>/<feed>/<message type>/OBS_DATE=<day>/<file>.parquet``
for the amsua, amv, atms, conv, cris, geo, gps, iasi, mhs and seviri families. A daily CrIS file
is 13 GB and a Parquet file cannot be addressed by Zarr chunk references, so nothing is copied
and nothing is virtualised. Each store is a table, one row per (file, row group), which says
where a row group is and what it spans in time, latitude, longitude and platform. A reader asks
the table which row groups of which files it needs and reads those, in place, over HTTP range
reads; whole days are never downloaded.

Stores. One per NNJA-AI version, under ``bkr/obs/`` (the versions are never one axis):

* ``nnja_ai_v1_catalogue``: ``data/v1``, 1979 to 2026-12 (CrIS, ATMS and IASI end 2025-03-31).
* ``nnja_ai_v2_catalogue``: ``data/v2``, from 2025-07-10, hourly files and more feeds (amv,
  gps, prepbufr and convbufr message types).

``data/v1-preview`` is not catalogued: it is an earlier cut of the same datasets (see
:data:`SUPERSEDED`).

Layout. One group per dataset ``<family>/<feed>/<message type>`` (``cris/crisf4/NC021206``).
Files of one dataset differ in which columns they have (the conv feeds write only the BUFR
sequences present: 11 column sets in a week of one v2 feed) so a subgroup holds the union of the
columns; each row has a ``column_set`` id into the dataset's ``column_sets`` attribute (id ->
column names, first file), which readers can select on (``with_columns``). Only a real change of
a column's type opens another subgroup, ``s_<digest>_<n>`` (Arrow's ``null`` type, which a column
with no value in a file gets, matches any type: it varies from day to day). A subgroup has
one dimension, ``row_group``, and the arrays
``file_path``, ``file_size``, ``generation``, ``md5``, ``revision``, ``first_seen``, ``obs_date``,
``rg_index``, ``num_rows``, ``byte_offset``, ``byte_size``, ``time_min``, ``time_max``,
``lat_min``, ``lat_max``, ``lon_min``, ``lon_max``, ``said_min``, ``said_max`` and
``column_set``. Statistics
come from the Parquet footer; a column without statistics gives NaT, NaN or -1 (unknown), and an
unknown span always counts as a match. ``byte_offset`` and ``byte_size`` are the row group's
extent in the file (its compressed column chunks, contiguous as Brightband writes them).

Attributes. Dataset group: ``version``, ``dataset``, ``schemas`` (key -> subgroup, columns,
types, first file and day), ``column_sets``, ``revisions`` (every object seen rewritten),
``removed`` and ``restored`` (objects seen gone and back) and ``skipped`` (unparsable paths).
Store: ``license``, ``source``, ``source_url``, ``attribution``, ``citation``.

Appends only add rows. An object is identified by its path and its GCS ``generation`` (the
content version; the ETag also changes with metadata edits, which Brightband has done to every
object, so it is not used). A listed object whose generation differs from the one catalogued is
a rewrite: its new row groups are appended with the next ``revision``, the old rows stay, the
event goes into ``revisions``, and readers use the highest revision of each path only. A reader
checks the live generation and size of every file it opens (and again once it has read it) and
refuses on a mismatch (:class:`StaleObject`).

Rewrites and removals of objects in days older than a refresh window are found only by a
refresh with no window (``full_relist``), which lists the whole dataset: run one periodically.
An object that vanishes goes into the dataset's ``removed`` attribute, and into ``restored``
when it reappears. A parquet object whose path does not parse (no ``OBS_DATE=`` folder) is
logged and kept in the dataset's ``skipped`` attribute, never dropped silently. A file with no
row groups is recorded by one sentinel row (``rg_index`` -1, ``num_rows`` 0) so it is not read
again, and readers never select it.

Licence: CC BY 4.0 (https://psl.noaa.gov/data/nnja_obs/, "How to cite"; the NNJA-AI data "is
distributed with the same license as the original NNJA data"). Attribution: NOAA PSL NNJA, cite
Frolov et al. (2026), https://doi.org/10.1175/BAMS-D-25-0157.1 ; the Parquet conversion is by
Brightband, https://doi.org/10.5281/zenodo.14633508 (github.com/brightbandtech/nnja-ai).

    python -m planetary_datasets.providers.virtualized.nnja_ai_catalogue \
        --version v2 --start 2025-07-10 --end 2025-07-16
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Iterable, Sequence

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from loguru import logger

BUCKET = "nnja-ai"
ROOT = f"{BUCKET}/data"
#: Versions catalogued, each its own store. ``v1-preview`` is deliberately absent.
VERSIONS = ("v1", "v2")
#: Versions listed in the bucket but not catalogued, and why.
SUPERSEDED = {
    "v1-preview": (
        "an earlier cut of the v1 datasets (fewer days per feed, same layout); v1 is the "
        "release and reaches every feed further, so it is not catalogued"
    )
}
LICENSE = "CC-BY-4.0"
SOURCE_URL = "https://psl.noaa.gov/data/nnja_obs/"
ATTRIBUTION = (
    "NOAA-NASA Joint Archive (NNJA) of Observations for Earth System Reanalysis, NOAA Physical "
    "Sciences Laboratory, CC BY 4.0; Parquet conversion (NNJA-AI) by Brightband"
)
CITATION = (
    "Frolov, S., Knezha, J., Whitaker, J., Fredrick, S., Schneider, A., Winterbottom, H., "
    "De Souza, J., Woollen, J., Kleist, D., El Akkraoui, A., Cohen, S., Gelaro, R., "
    "Rothenberg, D., & Mohrmann, J. (2026). NNJA - A Curated Archive of Earth System "
    "Observations from the 1970s to the Present for Reanalysis and Data-Driven Model "
    "Development. Bulletin of the American Meteorological Society, 107(12), E3059-E3071. "
    "https://doi.org/10.1175/BAMS-D-25-0157.1 ; NNJA-AI: Brightband, "
    "https://doi.org/10.5281/zenodo.14633508"
)
#: Columns tried, in order, for the observation time, latitude, longitude and platform.
TIME_COLUMNS = ("OBS_TIMESTAMP", "OBS_TIME")
LAT_COLUMNS = ("LAT", "CLAT", "CLATH")
LON_COLUMNS = ("LON", "CLON", "CLONH")
SAID_COLUMNS = ("SAID",)
#: Rows per chunk of the catalogue arrays.
CHUNK_ROWS = 65536
#: Source request settings: a stalled read fails and is retried by gcsfs rather than hanging.
USER_AGENT = "planetary-datasets (nnja-ai-catalogue)"
_DATE = re.compile(r"OBS_DATE=(\d{4}-\d{2}-\d{2})")
UNKNOWN_SAID = -1

#: Arrays of a schema subgroup: name -> (zarr dtype, fill value).
ARRAYS: dict[str, tuple[str, object]] = {
    "file_path": ("str", ""),
    "file_size": ("int64", -1),
    "generation": ("int64", -1),
    "md5": ("str", ""),
    "revision": ("int32", 0),
    "first_seen": ("int64", 0),
    "obs_date": ("datetime64[s]", np.datetime64("NaT", "s")),
    "rg_index": ("int32", -1),
    "num_rows": ("int64", -1),
    "byte_offset": ("int64", -1),
    "byte_size": ("int64", -1),
    "time_min": ("datetime64[us]", np.datetime64("NaT", "us")),
    "time_max": ("datetime64[us]", np.datetime64("NaT", "us")),
    "lat_min": ("float64", np.nan),
    "lat_max": ("float64", np.nan),
    "lon_min": ("float64", np.nan),
    "lon_max": ("float64", np.nan),
    "said_min": ("int32", UNKNOWN_SAID),
    "said_max": ("int32", UNKNOWN_SAID),
    "column_set": ("int32", -1),
}


class StaleObject(RuntimeError):
    """A source object whose generation or size no longer matches the catalogue."""


class OldLayout(RuntimeError):
    """A catalogue subgroup written by an earlier layout: rebuild the store."""


class MissingFilterColumn(ValueError):
    """A filter was requested on a column a file does not have."""


class SchemaMismatch(ValueError):
    """A row group whose row count differs from the catalogue's (the file changed)."""


def store_prefix(version: str) -> str:
    """Store location under the bucket for one NNJA-AI version."""
    if version not in VERSIONS:
        raise KeyError(f"no catalogue for {version!r}; known: {VERSIONS}")
    return f"bkr/obs/nnja_ai_{version}_catalogue.icechunk"


def make_fs():
    """Anonymous GCS filesystem for the public bucket."""
    import gcsfs

    return gcsfs.GCSFileSystem(token="anon", session_kwargs={"headers": {"User-Agent": USER_AGENT}})


@dataclass(frozen=True)
class SourceObject:
    """One Parquet object of the bucket.

    Attributes:
        path: ``bucket/key`` path.
        size: Size in bytes.
        generation: GCS generation (content version).
        md5: Base64 MD5 as GCS reports it ("" when the filesystem has none).
        dataset: ``family/feed/message type``.
        obs_date: Day of the file's ``OBS_DATE=`` folder.
    """

    path: str
    size: int
    generation: int
    md5: str
    dataset: str
    obs_date: dt.date


def object_version(info: dict) -> tuple[int, int, str]:
    """``(generation, size, md5)`` of a filesystem ``info`` record.

    A filesystem with no generation (a local test double) is versioned by its mtime in
    nanoseconds.
    """
    generation = info.get("generation")
    if generation is None:
        mtime = info.get("mtime")
        if isinstance(mtime, (int, float)):
            generation = int(mtime * 1e9)
        elif mtime is not None:
            generation = int(pd.Timestamp(mtime).value)
        else:
            generation = 0
    return int(generation), int(info["size"]), str(info.get("md5Hash") or "")


def parse_path(path: str, root: str = ROOT) -> tuple[str, str, dt.date] | None:
    """``(version, dataset, obs_date)`` of an object path, or None when it is not a data file."""
    if not path.endswith(".parquet"):
        return None
    match = _DATE.search(path)
    if match is None:
        return None
    parts = path[len(root) :].strip("/").split("/") if path.startswith(root) else []
    if len(parts) < 6:
        return None
    version, family, feed, message = parts[:4]
    if family.startswith("_"):
        return None
    return version, f"{family}/{feed}/{message}", dt.date.fromisoformat(match.group(1))


def list_datasets(fs, version: str, root: str = ROOT) -> list[str]:
    """Datasets (``family/feed/message type``) of ``version``, from the folder structure."""
    out = []
    for family in fs.ls(f"{root}/{version}", detail=False):
        if family.rsplit("/", 1)[-1].startswith("_") or not fs.isdir(family):
            continue
        for feed in fs.ls(family, detail=False):
            if not fs.isdir(feed):
                continue
            for message in fs.ls(feed, detail=False):
                if fs.isdir(message):
                    out.append("/".join(message.split("/")[-3:]))
    return sorted(out)


def _months(start: dt.date, end: dt.date) -> list[str]:
    """``YYYY-MM`` of every month touched by the days ``start`` to ``end``."""
    return [p.strftime("%Y-%m") for p in pd.period_range(start, end, freq="M")]


def list_objects(
    fs,
    version: str,
    dataset: str,
    start: dt.date | None = None,
    end: dt.date | None = None,
    root: str = ROOT,
    skipped: list[str] | None = None,
) -> list[SourceObject]:
    """Parquet objects of one dataset, optionally only those of the days ``start`` to ``end``.

    A window is listed one month prefix at a time, so a refresh of the last few days costs a
    request or two rather than the dataset's whole listing. A parquet object whose path does
    not parse is logged and appended to ``skipped``.
    """
    base = f"{root}/{version}/{dataset}"
    if start is None and end is None:
        listing = fs.find(base, detail=True)
    else:
        first = start or dt.date(1970, 1, 1)
        last = end or dt.date.today()
        listing = {}
        for month in _months(first, last):
            listing.update(fs.find(base, prefix=f"OBS_DATE={month}", detail=True))
    out = []
    for path, info in sorted(listing.items()):
        parsed = parse_path(path, root)
        if parsed is None:
            if path.endswith(".parquet"):
                logger.warning("{}: parquet object with an unparsable path, skipped", path)
                if skipped is not None:
                    skipped.append(path)
            continue
        _, _, day = parsed
        if (start and day < start) or (end and day > end):
            continue
        generation, size, md5 = object_version(info)
        out.append(SourceObject(path, size, generation, md5, dataset, day))
    return out


def schema_digest(schema: pa.Schema) -> str:
    """Twelve-character digest of a file's column names, in order.

    Types are left out on purpose: a column with no value in a file is written with Arrow's
    ``null`` type, so one dataset's files differ in type from day to day (95 distinct
    name-and-type schemas in 243 sampled days of one conv feed, one name list). See
    :func:`resolve_schema` for how real type changes are caught.
    """
    return hashlib.sha1("\n".join(schema.names).encode()).hexdigest()[:12]


def resolve_schema(schemas: dict, digest: str, columns: Sequence[tuple[str, str]]) -> str:
    """Key in ``schemas`` of the subgroup a file with these columns belongs to, adding it if new.

    A subgroup holds the union of its files' columns. A file joins the first subgroup in which
    no column has a different non-null type (``null`` matches any type; the subgroup keeps the
    non-null one). A real type change opens a further subgroup, ``<digest>_<n>``. ``schemas``
    is updated in place.
    """
    types = dict(columns)
    for key, info in schemas.items():
        known = info["types"]
        if all(
            n not in known or "null" in (known[n], t) or known[n] == t for n, t in types.items()
        ):
            for name, kind in types.items():
                if known.get(name, "null") == "null":
                    known[name] = kind
            info["columns"] += [n for n, _ in columns if n not in info["columns"]]
            return key
    key = digest if digest not in schemas else f"{digest}_{len(schemas)}"
    schemas[key] = {"columns": [n for n, _ in columns], "types": types}
    return key


def column_set_id(column_sets: dict, digest: str, names: Sequence[str], obj: "SourceObject") -> int:
    """Id of a file's column-name set in the dataset's ``column_sets`` attribute, added if new."""
    if digest not in column_sets:
        column_sets[digest] = {
            "id": len(column_sets),
            "columns": list(names),
            "first_file": obj.path,
            "first_date": obj.obs_date.isoformat(),
        }
    return column_sets[digest]["id"]


def _first(names: Iterable[str], candidates: Sequence[str]) -> str | None:
    """The first of ``candidates`` that is in ``names``."""
    present = set(names)
    return next((c for c in candidates if c in present), None)


_UNIT_NS = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}


def column_to_ns(value, kind: pa.DataType) -> int | None:
    """A time column's value (or statistic) as UTC epoch nanoseconds; None for other types.

    The one conversion core of the statistics and of the exact filter: an integer column is
    epoch seconds, a timestamp column is UTC (a naive one is taken as UTC), in its own unit.
    """
    if pa.types.is_integer(kind):
        return int(value) * 10**9
    if not pa.types.is_timestamp(kind):
        return None
    if isinstance(value, (int, np.integer)):
        return int(value) * _UNIT_NS[kind.unit]
    stamp = pd.Timestamp(value)
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert("UTC").tz_localize(None)
    return stamp.value


def ns_to_column(nanos: int, kind: pa.DataType, ceil: bool) -> int:
    """Epoch nanoseconds as a whole number of the column's units, rounded up or down."""
    per_unit = 10**9 if pa.types.is_integer(kind) else _UNIT_NS[kind.unit]
    return -(-nanos // per_unit) if ceil else nanos // per_unit


def stat_to_us(value, kind: pa.DataType, ceil: bool) -> np.datetime64:
    """A Parquet statistic of a time column as a UTC ``datetime64[us]``.

    Sub-microsecond values round down for a minimum and up (``ceil``) for a maximum, so a
    statistic never excludes a row it covers.
    """
    if value is None or not (pa.types.is_integer(kind) or pa.types.is_timestamp(kind)):
        return np.datetime64("NaT", "us")
    nanos = column_to_ns(value, kind)
    return np.datetime64(ns_to_column(nanos, pa.timestamp("us"), ceil), "us")


def _time_bounds(stats, kind: pa.DataType) -> tuple[np.datetime64, np.datetime64]:
    """``(min, max)`` of a time column chunk as ``datetime64[us]``; NaT when unusable."""
    nat = np.datetime64("NaT", "us")
    if stats is None or not stats.has_min_max:
        return nat, nat
    return stat_to_us(stats.min, kind, False), stat_to_us(stats.max, kind, True)


def _bounds(stats, convert) -> tuple:
    """``(min, max)`` of a column chunk's statistics, or ``(None, None)`` when unusable."""
    if stats is None or not stats.has_min_max:
        return None, None
    return convert(stats.min), convert(stats.max)


def _float_bounds(stats) -> tuple[float, float]:
    low, high = _bounds(stats, lambda v: float(v) if isinstance(v, (int, float)) else None)
    if low is None or not (np.isfinite(low) and np.isfinite(high)):
        return np.nan, np.nan
    return low, high


@dataclass
class FileFooter:
    """What a file's Parquet footer says: its schema and one record per row group.

    Attributes:
        digest: :func:`schema_digest` of the file.
        columns: ``(name, type)`` of every column.
        row_groups: One dict per row group, with the keys of :data:`ARRAYS` that come from
            the footer.
    """

    digest: str
    columns: list[tuple[str, str]]
    row_groups: list[dict] = field(default_factory=list)


def read_footer(file) -> FileFooter:
    """Footer of an open Parquet file: schema digest and per-row-group extent and statistics.

    Only the footer is read (pyarrow seeks to the end of the file object).
    """
    metadata = pq.ParquetFile(file).metadata
    schema = metadata.schema.to_arrow_schema()
    names = list(metadata.schema.names)
    time_column = _first(names, TIME_COLUMNS)
    lat_column = _first(names, LAT_COLUMNS)
    lon_column = _first(names, LON_COLUMNS)
    said_column = _first(names, SAID_COLUMNS)
    index = {name: i for i, name in enumerate(names)}
    footer = FileFooter(
        digest=schema_digest(schema),
        columns=[(field.name, str(field.type)) for field in schema],
    )
    for number in range(metadata.num_row_groups):
        group = metadata.row_group(number)
        starts, size = [], 0
        for i in range(group.num_columns):
            chunk = group.column(i)
            first = chunk.dictionary_page_offset if chunk.has_dictionary_page else None
            starts.append(first if first else chunk.data_page_offset)
            size += chunk.total_compressed_size
        record = {
            "rg_index": number,
            "num_rows": group.num_rows,
            "byte_offset": min(starts) if starts else -1,
            "byte_size": size,
        }
        stats = {
            key: group.column(index[column]).statistics if column else None
            for key, column in (
                ("time", time_column),
                ("lat", lat_column),
                ("lon", lon_column),
                ("said", said_column),
            )
        }
        record["time_min"], record["time_max"] = _time_bounds(
            stats["time"], schema.field(time_column).type if time_column else pa.null()
        )
        record["lat_min"], record["lat_max"] = _float_bounds(stats["lat"])
        record["lon_min"], record["lon_max"] = _float_bounds(stats["lon"])
        low, high = _bounds(stats["said"], lambda v: int(v) if v is not None else None)
        record["said_min"] = UNKNOWN_SAID if low is None else low
        record["said_max"] = UNKNOWN_SAID if high is None else high
        footer.row_groups.append(record)
    return footer


def fetch_footer(fs, obj: SourceObject) -> FileFooter:
    """Footer of ``obj`` over range reads: one tail read, or two for a long footer."""
    with fs.open(obj.path, "rb", block_size=2**20, cache_type="readahead") as handle:
        return read_footer(handle)


def group_path(dataset: str, digest: str) -> str:
    """Zarr group of one dataset's schema."""
    return f"{dataset}/s_{digest}"


def _open_arrays(root, path: str, create: bool):
    """The arrays of a schema subgroup, created empty when ``create``."""
    import zarr

    group = zarr.open_group(root, mode="a" if create else "r", path=path)
    if "file_path" in group and "column_set" not in group:
        raise OldLayout(f"{path}: catalogue subgroup from an older layout (no column_set)")
    arrays = {}
    for name, (dtype, fill) in ARRAYS.items():
        if name in group:
            arrays[name] = group[name]
        elif create:
            kwargs = {} if dtype == "str" else {"fill_value": fill}
            arrays[name] = group.create_array(
                name,
                shape=(0,),
                chunks=(CHUNK_ROWS,),
                dtype=str if dtype == "str" else dtype,
                dimension_names=["row_group"],
                overwrite=False,
                **kwargs,
            )
    return group, arrays


def _append(arrays: dict, columns: dict[str, np.ndarray]) -> None:
    """Append equal-length columns to the arrays of a subgroup."""
    count = len(next(iter(columns.values())))
    for name, array in arrays.items():
        before = array.shape[0]
        array.resize((before + count,))
        values = columns[name]
        array[before : before + count] = (
            values.astype(object) if array.dtype.kind == "T" else values
        )


def read_group_table(root, path: str) -> pd.DataFrame:
    """One schema subgroup as a DataFrame, one row per row group."""
    import zarr

    group = zarr.open_group(root, mode="r", path=path)
    if "file_path" in group and "column_set" not in group:
        raise OldLayout(f"{path}: catalogue subgroup from an older layout (no column_set)")
    return pd.DataFrame({name: np.asarray(group[name][:]) for name in ARRAYS if name in group})


def dataset_schemas(root, dataset: str) -> dict:
    """The ``schemas`` attribute of a dataset group (digest -> description), {} if new."""
    import zarr

    try:
        return dict(zarr.open_group(root, mode="r", path=dataset).attrs.get("schemas", {}))
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        return {}


def read_dataset_table(root, dataset: str) -> pd.DataFrame:
    """All rows of a dataset across its schema subgroups, with the schema digest as a column."""
    frames = []
    for digest, info in dataset_schemas(root, dataset).items():
        frame = read_group_table(root, info["group"])
        frame["schema"] = digest
        frames.append(frame)
    if not frames:
        return pd.DataFrame(columns=[*ARRAYS, "schema"])
    return pd.concat(frames, ignore_index=True)


def latest_revisions(table: pd.DataFrame) -> pd.DataFrame:
    """Rows of the newest revision of each file path (superseded rewrites dropped)."""
    if table.empty:
        return table
    newest = table.groupby("file_path")["revision"].transform("max")
    return table[table["revision"] == newest].reset_index(drop=True)


def known_objects(root, dataset: str) -> dict[str, tuple[int, int, int]]:
    """``path -> (generation, size, revision)`` of the newest revision of each catalogued file."""
    table = read_dataset_table(root, dataset)
    if table.empty:
        return {}
    newest = table.sort_values("revision").drop_duplicates("file_path", keep="last")
    return {
        row.file_path: (int(row.generation), int(row.file_size), int(row.revision))
        for row in newest.itertuples()
    }


@dataclass
class RefreshReport:
    """What one :func:`refresh_dataset` did.

    Attributes:
        dataset: ``family/feed/message type``.
        listed: Objects listed.
        new: New objects catalogued.
        rewritten: Objects whose generation changed (new revision appended).
        unchanged: Objects already catalogued at the same generation.
        removed: Catalogued objects no longer listed (full listings only).
        restored: Objects recorded as removed that are listed again.
        skipped: Parquet objects whose path could not be parsed.
        row_groups: Row groups appended.
        seconds: Wall time.
    """

    dataset: str
    listed: int = 0
    new: int = 0
    rewritten: int = 0
    unchanged: int = 0
    removed: int = 0
    restored: int = 0
    skipped: int = 0
    row_groups: int = 0
    seconds: float = 0.0


def _rows(obj: SourceObject, footer: FileFooter, revision: int, now: int, column_set: int) -> dict:
    """Column arrays for the row groups of one file."""
    groups = footer.row_groups or [_sentinel()]
    count = len(groups)
    columns: dict[str, np.ndarray] = {
        "file_path": np.array([obj.path] * count, dtype=object),
        "file_size": np.full(count, obj.size, dtype="int64"),
        "generation": np.full(count, obj.generation, dtype="int64"),
        "md5": np.array([obj.md5] * count, dtype=object),
        "revision": np.full(count, revision, dtype="int32"),
        "first_seen": np.full(count, now, dtype="int64"),
        "obs_date": np.full(count, np.datetime64(obj.obs_date.isoformat(), "s")),
    }
    columns["column_set"] = np.full(count, column_set, dtype="int32")
    for name, (dtype, _) in ARRAYS.items():
        if name not in columns:
            columns[name] = np.array([r[name] for r in groups], dtype=dtype)
    return columns


def _sentinel() -> dict:
    """The record of a file with no row groups: kept so the file is not read again."""
    record = {name: fill for name, (_, fill) in ARRAYS.items()}
    record.update({"rg_index": -1, "num_rows": 0, "byte_size": 0})
    return record


def _concat(parts: list[dict]) -> dict:
    return {name: np.concatenate([p[name] for p in parts]) for name in parts[0]}


def refresh_dataset(
    fs,
    repo,
    version: str,
    dataset: str,
    start: dt.date | None = None,
    end: dt.date | None = None,
    workers: int = 8,
    commit_every: int = 2000,
    commit_message: str | None = None,
    root: str = ROOT,
    now: int | None = None,
) -> RefreshReport:
    """Catalogue the new and rewritten objects of one dataset, appending only.

    Lists the dataset (or the days ``start`` to ``end``), reads the footers of objects not
    catalogued at their current generation, and appends their row groups to the subgroup of
    their schema. A rewritten object is appended with the next revision and noted in the
    dataset's ``revisions`` attribute. With no window the listing is complete, so catalogued
    objects no longer listed go into ``removed`` (their rows stay).

    Args:
        fs: Filesystem with ``find``/``ls``/``open``.
        repo: Icechunk repository of the version's store; one commit per ``commit_every``
            objects, each in a fresh writable session.
        version: ``"v1"`` or ``"v2"``.
        dataset: ``family/feed/message type``.
        start: First day, or None for the beginning of the listing.
        end: Last day, or None for the end.
        workers: Threads reading footers.
        commit_every: Objects per commit.
        commit_message: Commit message prefix.
        root: Bucket data root.
        now: Seconds since the epoch recorded as ``first_seen`` (default: the clock).

    Returns:
        A :class:`RefreshReport`.
    """
    import zarr

    started = time.monotonic()
    now = int(time.time()) if now is None else now
    report = RefreshReport(dataset)
    unparsed: list[str] = []
    objects = list_objects(fs, version, dataset, start, end, root, unparsed)
    report.listed = len(objects)
    report.skipped = len(unparsed)
    known = known_objects(repo.readonly_session("main").store, dataset)
    todo: list[tuple[SourceObject, int]] = []
    for obj in objects:
        prior = known.get(obj.path)
        if prior is None:
            todo.append((obj, 0))
        elif (prior[0], prior[1]) != (obj.generation, obj.size):
            todo.append((obj, prior[2] + 1))
        else:
            report.unchanged += 1
    complete = start is None and end is None
    gone = sorted(set(known) - {o.path for o in objects}) if complete else []
    gone = sorted(set(gone) - active_removed(repo.readonly_session("main").store, dataset))
    report.removed = len(gone)

    def batch_write(
        store, batch: list[tuple[SourceObject, int]], footers: list[FileFooter]
    ) -> None:
        group = zarr.open_group(store, mode="a", path=dataset)
        schemas = dict(group.attrs.get("schemas", {}))
        revisions = list(group.attrs.get("revisions", []))
        column_sets = dict(group.attrs.get("column_sets", {}))
        by_schema: dict[str, list[dict]] = {}
        for (obj, revision), footer in zip(batch, footers):
            before = len(schemas)
            key = resolve_schema(schemas, footer.digest, footer.columns)
            if len(schemas) > before:
                schemas[key].update(
                    {
                        "group": group_path(dataset, key),
                        "n_columns": len(footer.columns),
                        "first_file": obj.path,
                        "first_date": obj.obs_date.isoformat(),
                    }
                )
                _open_arrays(store, schemas[key]["group"], create=True)
                logger.info("{}: new schema {} first seen in {}", dataset, key, obj.path)
            schemas[key]["n_columns"] = len(schemas[key]["columns"])
            names = [n for n, _ in footer.columns]
            number = column_set_id(column_sets, footer.digest, names, obj)
            by_schema.setdefault(key, []).append(_rows(obj, footer, revision, now, number))
            if revision:
                prior = known[obj.path]
                revisions.append(
                    {
                        "path": obj.path,
                        "revision": revision,
                        "generation_before": prior[0],
                        "size_before": prior[1],
                        "generation_after": obj.generation,
                        "size_after": obj.size,
                        "detected": now,
                    }
                )
                logger.warning(
                    "{} rewritten: generation {} -> {}", obj.path, prior[0], obj.generation
                )
        for digest, parts in by_schema.items():
            _, arrays = _open_arrays(store, schemas[digest]["group"], create=True)
            columns = _concat(parts)
            _append(arrays, columns)
            report.row_groups += len(columns["file_path"])
        group.attrs.update(
            {
                "version": version,
                "dataset": dataset,
                "schemas": schemas,
                "column_sets": column_sets,
                "revisions": revisions,
            }
        )

    for first in range(0, len(todo), commit_every):
        batch = todo[first : first + commit_every]
        with ThreadPoolExecutor(max_workers=workers) as pool:
            footers = list(pool.map(lambda item: fetch_footer(fs, item[0]), batch))
        session = repo.writable_session("main")
        batch_write(session.store, batch, footers)
        report.new += sum(1 for _, revision in batch if revision == 0)
        report.rewritten += sum(1 for _, revision in batch if revision)
        _commit(
            session, f"{commit_message or 'catalogue'} {dataset}: {first + len(batch)}/{len(todo)}"
        )
        logger.info("{} {}: {}/{} objects", version, dataset, first + len(batch), len(todo))
    ledgers = _ledger_events(repo, dataset, objects, gone, unparsed, now, report)
    if ledgers:
        session = repo.writable_session("main")
        group = zarr.open_group(session.store, mode="a", path=dataset)
        for name, items in ledgers.items():
            group.attrs[name] = [*group.attrs.get(name, []), *items]
        _commit(session, f"{commit_message or 'catalogue'} {dataset}: ledgers")
    report.seconds = time.monotonic() - started
    return report


def active_removed(store, dataset: str) -> set[str]:
    """Paths whose latest ledger event is ``removed`` (not yet ``restored``)."""
    import zarr

    try:
        attrs = dict(zarr.open_group(store, mode="r", path=dataset).attrs)
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        return set()
    last: dict[str, tuple[int, str]] = {}
    for kind in ("removed", "restored"):
        for item in attrs.get(kind, []):
            last[item["path"]] = max(last.get(item["path"], (0, "")), (item["detected"], kind))
    return {path for path, (_, kind) in last.items() if kind == "removed"}


def _ledger_events(repo, dataset, objects, gone, unparsed, now, report) -> dict[str, list]:
    """New ``removed``, ``restored`` and ``skipped`` ledger entries of one refresh."""
    store = repo.readonly_session("main").store
    active = active_removed(store, dataset)
    events: dict[str, list] = {}
    restored = [o.path for o in objects if o.path in active]
    if restored:
        events["restored"] = [{"path": p, "detected": now + 1} for p in restored]
        report.restored = len(restored)
        for path in restored:
            logger.warning("{} is listed again after being removed", path)
    if gone:
        events["removed"] = [{"path": p, "detected": now} for p in gone]
        for path in gone:
            logger.warning("{} is catalogued but no longer listed", path)
    if unparsed:
        import zarr

        try:
            seen = {
                item["path"]
                for item in zarr.open_group(store, mode="r", path=dataset).attrs.get("skipped", [])
            }
        except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
            seen = set()
        fresh = [p for p in unparsed if p not in seen]
        if fresh:
            events["skipped"] = [{"path": p, "detected": now} for p in fresh]
    return events


def _commit(session, message: str) -> None:
    """Commit the session (a no-op when nothing changed)."""
    import icechunk

    try:
        session.commit(message)
    except icechunk.IcechunkError as err:
        if "no changes" not in str(err).lower():
            raise


def store_attrs(version: str) -> dict:
    """Root attributes of a catalogue store."""
    return {
        "title": f"NNJA-AI {version} Parquet row-group catalogue",
        "version": version,
        "bucket": f"gs://{BUCKET}",
        "license": LICENSE,
        "source": "NOAA-NASA Joint Archive (NNJA); NNJA-AI Parquet conversion by Brightband",
        "source_url": SOURCE_URL,
        "attribution": ATTRIBUTION,
        "citation": CITATION,
        "superseded_versions": SUPERSEDED,
        "maintenance": (
            "Rewrites and removals of objects older than a refresh window are found only by a "
            "refresh with no window (full relist); run one periodically."
        ),
    }


def open_repo(version: str, config=None):
    """Open (creating if absent) the catalogue repository of one version."""
    from planetary_datasets.config import get_config

    config = config or get_config()
    return config.icechunk_repo(store_prefix(version))


def refresh(
    version: str,
    datasets: Sequence[str] | None = None,
    start: dt.date | None = None,
    end: dt.date | None = None,
    fs=None,
    repo=None,
    workers: int = 8,
    commit_every: int = 2000,
    root: str = ROOT,
) -> list[RefreshReport]:
    """Refresh the catalogue of ``version`` for ``datasets`` (default: every dataset).

    See :func:`refresh_dataset`. Writes the store attributes on the first run.
    """
    import zarr

    fs = fs or make_fs()
    repo = repo or open_repo(version)
    names = list(datasets) if datasets else list_datasets(fs, version, root)
    reports = []
    session = repo.writable_session("main")
    top = zarr.open_group(session.store, mode="a")
    if not top.attrs.get("license"):
        top.attrs.update(store_attrs(version))
        _commit(session, "catalogue: store attributes")
    for dataset in names:
        reports.append(
            refresh_dataset(
                fs, repo, version, dataset, start, end, workers, commit_every, root=root
            )
        )
    return reports


@dataclass
class Catalogue:
    """Read access to one version's catalogue and to the objects it points at.

    Attributes:
        version: ``"v1"`` or ``"v2"``.
        store: Read-only Zarr store of the catalogue (an Icechunk session store).
        fs: Filesystem the Parquet objects are read through.
    """

    version: str
    store: object
    fs: object = None

    @classmethod
    def open(cls, version: str, repo=None, fs=None, branch: str = "main") -> "Catalogue":
        """Open a version's catalogue from its Icechunk repository."""
        repo = repo or open_repo(version)
        return cls(version, repo.readonly_session(branch).store, fs or make_fs())

    def datasets(self) -> list[str]:
        """Datasets in the catalogue."""
        import zarr

        root = zarr.open_group(self.store, mode="r")
        found = []
        for family, group in root.groups():
            for feed, sub in group.groups():
                found += [f"{family}/{feed}/{name}" for name, _ in sub.groups()]
        return sorted(found)

    def table(self, dataset: str, latest: bool = True) -> pd.DataFrame:
        """Every row group of a dataset, one row each, newest revision of each file only."""
        table = read_dataset_table(self.store, dataset)
        return latest_revisions(table) if latest else table

    def select(
        self,
        dataset: str,
        start: str | pd.Timestamp | None = None,
        end: str | pd.Timestamp | None = None,
        bbox: tuple[float, float, float, float] | None = None,
        platforms: Sequence[int] | None = None,
        with_columns: Sequence[str] | None = None,
    ) -> pd.DataFrame:
        """Row groups of ``dataset`` that may hold observations in a window and area.

        Args:
            dataset: ``family/feed/message type``.
            start: Window start (inclusive), UTC.
            end: Window end (exclusive), UTC.
            bbox: ``(west, south, east, north)`` in degrees; ``west > east`` crosses the
                antimeridian.
            platforms: SAID codes (224 SNPP, 225 N20, 226 N21 ...).
            with_columns: Keep only row groups of files that have all these columns.

        Returns:
            The catalogue rows whose statistics overlap the request. A row group with an
            unknown span (no statistics) is kept: pruning only ever drops a row group that
            provably holds nothing requested.
        """
        table = self.table(dataset)
        table = table[table["rg_index"] >= 0]
        if with_columns:
            import zarr

            sets = zarr.open_group(self.store, mode="r", path=dataset).attrs["column_sets"]
            ids = [v["id"] for v in sets.values() if set(with_columns) <= set(v["columns"])]
            table = table[table["column_set"].isin(ids)]
        return prune(table, start, end, bbox, platforms)

    def read(
        self,
        dataset: str,
        start=None,
        end=None,
        bbox=None,
        platforms=None,
        columns: Sequence[str] | None = None,
        exact: bool = True,
        verify: bool = True,
        with_columns: Sequence[str] | None = None,
        return_excluded: bool = False,
    ) -> pa.Table | tuple[pa.Table, list[dict]]:
        """Read the matching row groups in place and return them as one Arrow table.

        See :meth:`select` for the selection. With ``exact`` the rows are also filtered to
        the window, box and platforms. A file without a column a filter needs cannot hold a
        match, so it is left out rather than over-returned: a warning names it and its row
        count, and with ``return_excluded`` the result is ``(table, excluded)``, ``excluded``
        being ``{"path", "rows", "missing"}`` per file left out (empty when none were).

        Raises:
            StaleObject: A file's generation or size differs from the catalogue.
            MissingFilterColumn: No file of the dataset has a column an exact filter needs
                (use ``exact=False`` to read without it).
        """
        import zarr

        rows = self.select(dataset, start, end, bbox, platforms, with_columns)
        window = (start, end) if exact else None
        box, plat = (bbox, platforms) if exact else (None, None)
        sets = zarr.open_group(self.store, mode="r", path=dataset).attrs.get("column_sets", {})
        union = [name for v in sets.values() for name in v["columns"]]
        absent = missing_filters(union, window, box, plat)
        if absent:
            raise MissingFilterColumn(f"{dataset}: no file has a {', '.join(absent)} column")
        excluded: list[dict] = []
        table = read_row_groups(
            self.fs,
            rows,
            columns=columns,
            window=window,
            bbox=box,
            platforms=plat,
            verify=verify,
            missing="skip",
            excluded=excluded,
        )
        for item in excluded:
            logger.warning(
                "{}: {} rows excluded, no {} column", item["path"], item["rows"], item["missing"]
            )
        return (table, excluded) if return_excluded else table


def _utc(value) -> pd.Timestamp | None:
    """A UTC, tz-naive timestamp for comparisons with the catalogue's UTC times."""
    if value is None:
        return None
    stamp = pd.Timestamp(value)
    return stamp.tz_convert("UTC").tz_localize(None) if stamp.tzinfo else stamp


def prune(
    table: pd.DataFrame,
    start=None,
    end=None,
    bbox: tuple[float, float, float, float] | None = None,
    platforms: Sequence[int] | None = None,
) -> pd.DataFrame:
    """Keep the rows of a catalogue table whose statistics overlap the request."""
    keep = np.ones(len(table), dtype=bool)
    start, end = _utc(start), _utc(end)
    if start is not None:
        tmax = table["time_max"].to_numpy()
        keep &= np.isnat(tmax) | (tmax >= start.to_datetime64())
    if end is not None:
        tmin = table["time_min"].to_numpy()
        keep &= np.isnat(tmin) | (tmin < end.to_datetime64())
    if bbox is not None:
        west, south, east, north = bbox
        lat_min, lat_max = table["lat_min"].to_numpy(), table["lat_max"].to_numpy()
        lon_min, lon_max = table["lon_min"].to_numpy(), table["lon_max"].to_numpy()
        keep &= np.isnan(lat_min) | ((lat_max >= south) & (lat_min <= north))
        if west <= east:
            keep &= np.isnan(lon_min) | ((lon_max >= west) & (lon_min <= east))
        else:  # crosses the antimeridian: [west, 180] or [-180, east]
            keep &= np.isnan(lon_min) | (lon_max >= west) | (lon_min <= east)
    if platforms is not None:
        wanted = np.asarray(sorted(set(platforms)))
        low, high = table["said_min"].to_numpy(), table["said_max"].to_numpy()
        hit = ((wanted[None, :] >= low[:, None]) & (wanted[None, :] <= high[:, None])).any(axis=1)
        keep &= (low == UNKNOWN_SAID) | hit
    return table[keep].reset_index(drop=True)


def check_object(fs, path: str, generation: int, size: int, cache: dict | None = None) -> None:
    """Raise :class:`StaleObject` unless ``path`` still has this generation and size."""
    if cache is not None and path in cache:
        live = cache[path]
    else:
        live = object_version(fs.info(path))
        if cache is not None:
            cache[path] = live
    if (live[0], live[1]) != (generation, size):
        raise StaleObject(
            f"{path}: catalogue has generation {generation}, size {size}; the object is now "
            f"generation {live[0]}, size {live[1]}. Refresh the catalogue."
        )


def _check_handle(handle, path: str, generation: int, size: int) -> None:
    """Raise :class:`StaleObject` when the opened handle's own details differ (gcsfs files)."""
    details = getattr(handle, "details", None)
    if isinstance(details, dict) and "size" in details:
        live = object_version(details)
        if (live[0], live[1]) != (generation, size):
            raise StaleObject(f"{path}: opened as generation {live[0]}, size {live[1]}")


def _time_scalar(stamp: pd.Timestamp, kind: pa.DataType) -> pa.Scalar:
    """``stamp`` (UTC) as a scalar comparable with a time column of type ``kind``.

    A column coarser than the stamp rounds it up, which is exact for both ``>= start`` and
    ``< end`` on whole units. Shares :func:`ns_to_column` with the statistics (which go
    through :func:`column_to_ns` first); a stamp is already UTC nanoseconds.
    """
    if not (pa.types.is_integer(kind) or pa.types.is_timestamp(kind)):
        raise MissingFilterColumn(f"time column of type {kind} cannot be filtered")
    return pa.scalar(ns_to_column(stamp.value, kind, ceil=True), type=kind)


def _filter_columns(window, bbox, platforms) -> dict[str, Sequence[str]]:
    """The column candidates each requested filter needs, by what it filters on."""
    needed: dict[str, Sequence[str]] = {}
    if window is not None and any(w is not None for w in window):
        needed["time"] = TIME_COLUMNS
    if bbox is not None:
        needed["latitude"], needed["longitude"] = LAT_COLUMNS, LON_COLUMNS
    if platforms is not None:
        needed["platform"] = SAID_COLUMNS
    return needed


def missing_filters(names: Iterable[str], window=None, bbox=None, platforms=None) -> list[str]:
    """Which requested filters (time, latitude, longitude, platform) have no column in ``names``."""
    names = list(names)
    needed = _filter_columns(window, bbox, platforms)
    return [what for what, candidates in needed.items() if _first(names, candidates) is None]


def _row_mask(table: pa.Table, window, bbox, platforms) -> pa.Array | None:
    """Boolean mask of the rows of ``table`` inside the window, box and platforms.

    A requested filter on an all-null column (Arrow ``null`` type, which a column with no value
    in a file gets) matches no row.

    Raises:
        MissingFilterColumn: A requested filter has no column in the table.
    """
    names = table.schema.names
    absent = missing_filters(names, window, bbox, platforms)
    if absent:
        raise MissingFilterColumn(f"no {', '.join(absent)} column to filter on")
    mask = None

    def both(left, right):
        return right if left is None else pc.and_(left, right)

    def column_of(candidates):
        column = table[_first(names, candidates)]
        return column, pa.types.is_null(column.type)

    nothing = pa.array(np.zeros(table.num_rows, dtype=bool))
    if "time" in _filter_columns(window, bbox, platforms):
        column, empty = column_of(TIME_COLUMNS)
        if empty:
            return nothing
        start, end = _utc(window[0]), _utc(window[1])
        if start is not None:
            mask = both(mask, pc.greater_equal(column, _time_scalar(start, column.type)))
        if end is not None:
            mask = both(mask, pc.less(column, _time_scalar(end, column.type)))
    if bbox is not None:
        (lat, empty_lat), (lon, empty_lon) = column_of(LAT_COLUMNS), column_of(LON_COLUMNS)
        if empty_lat or empty_lon:
            return nothing
        west, south, east, north = bbox
        mask = both(mask, pc.and_(pc.greater_equal(lat, south), pc.less_equal(lat, north)))
        inside = pc.and_(pc.greater_equal(lon, west), pc.less_equal(lon, east))
        if west > east:
            inside = pc.or_(pc.greater_equal(lon, west), pc.less_equal(lon, east))
        mask = both(mask, inside)
    if platforms is not None:
        said, empty = column_of(SAID_COLUMNS)
        if empty:
            return nothing
        mask = both(mask, pc.is_in(said, pa.array(sorted(set(platforms)), said.type)))
    return mask


def read_row_groups(
    fs,
    rows: pd.DataFrame,
    columns: Sequence[str] | None = None,
    window=None,
    bbox=None,
    platforms=None,
    verify: bool = True,
    missing: str = "raise",
    excluded: list | None = None,
) -> pa.Table:
    """Read the row groups listed in ``rows`` (a catalogue selection) in place.

    Each file is opened once, its generation and size checked against the catalogue (before,
    on the opened handle, and after the read), and only
    its listed row groups read, with only ``columns`` (plus the columns an exact filter needs).
    Files are concatenated in catalogue order; schemas that differ across files are unified
    (missing columns become null).

    A file lacking a column an exact filter needs cannot hold a match. With ``missing="raise"``
    that raises :class:`MissingFilterColumn`; with ``"skip"`` the file is left out, never
    over-returned, and ``{"path", "rows", "missing"}`` is appended to ``excluded``.

    Raises:
        StaleObject: A file changed since it was catalogued.
        SchemaMismatch: A row group's row count differs from the catalogue's.
        MissingFilterColumn: ``missing="raise"`` and a file lacks a filter column.
    """
    rows = rows[rows["rg_index"] >= 0]
    wanted = list(columns) if columns is not None else None
    filtering = any(x is not None for x in (window, bbox, platforms))
    tables = []
    live: dict = {}
    for path, group in rows.groupby("file_path", sort=False):
        first = group.iloc[0]
        if verify:
            check_object(fs, path, int(first["generation"]), int(first["file_size"]), live)
        with fs.open(path, "rb", block_size=2**20) as handle:
            if verify:
                _check_handle(handle, path, int(first["generation"]), int(first["file_size"]))
            parquet = pq.ParquetFile(handle)
            available = set(parquet.schema_arrow.names)
            absent = missing_filters(available, window, bbox, platforms)
            if absent and missing == "skip":
                if excluded is not None:
                    excluded.append(
                        {"path": path, "rows": int(group["num_rows"].sum()), "missing": absent}
                    )
                continue
            extra = {*TIME_COLUMNS, *LAT_COLUMNS, *LON_COLUMNS, *SAID_COLUMNS} & available
            read_columns = None
            if wanted is not None:
                read_columns = [c for c in wanted if c in available]
                if filtering:
                    read_columns += [c for c in sorted(extra) if c not in read_columns]
            for _, row in group.iterrows():
                number = int(row["rg_index"])
                if parquet.metadata.row_group(number).num_rows != int(row["num_rows"]):
                    raise SchemaMismatch(f"{path} row group {number}: row count changed")
                table = parquet.read_row_group(number, columns=read_columns)
                if filtering:
                    mask = _row_mask(table, window, bbox, platforms)
                    if mask is not None:
                        table = table.filter(mask)
                if wanted is not None:
                    table = table.select([c for c in wanted if c in table.schema.names])
                tables.append(table)
        if verify:
            # A rewrite while the row groups were being read: the bytes may mix two versions.
            recheck: dict = {}
            check_object(fs, path, int(first["generation"]), int(first["file_size"]), recheck)
    if not tables:
        return pa.table({})
    return pa.concat_tables(tables, promote_options="default")


def main() -> None:
    """Command line: catalogue (or refresh) datasets of one version."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--version", required=True, choices=VERSIONS)
    parser.add_argument("--dataset", action="append", help="family/feed/message type; repeatable")
    parser.add_argument("--start", type=dt.date.fromisoformat)
    parser.add_argument("--end", type=dt.date.fromisoformat)
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    for report in refresh(args.version, args.dataset, args.start, args.end, workers=args.workers):
        logger.info("{}", report)


if __name__ == "__main__":
    main()

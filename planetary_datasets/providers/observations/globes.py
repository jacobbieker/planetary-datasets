"""GLOBES moored-buoy wave observations, copied from the Zenodo release into one store.

GLOBES (the Global Library of Observations from Buoys for Evaluating Sea States;
Quadrado et al., ESSD discussions, https://doi.org/10.5194/essd-2026-961) gathers wave
records from 27 providers in 41 countries, 1969-2026, into 1,745 time series in one
text format. Each series is one file: a ``#`` header with the station's metadata, then
one row per time at the native resolution (10 min to 3 h)::

    yyyy/mm/dd hh:mm:ss  Hs  Hm  Tp  Tz  Tm  Dir  Sp  FL1  FL2

Times are UTC: GLOBES converted the providers that report local time (NOWPHAS, KMA,
CWA, KDI). The header's ``TIME ZONE HOURS`` is the offset the provider reported in and is
kept as metadata only. Missing values are ``-99.9999``. Variable definitions and the
direction convention follow each provider (see the GLOBES documentation), so the store
keeps them as published.

Values are stored as float32, which holds every published value to its four decimals,
and are not quality-controlled here. Version 0.1.0 still carries some provider error codes
that GLOBES did not mask, under ``qc_flag`` 0 and ``use_flag`` 1: Rijkswaterstaat's
``99999`` and ``9999.9``, and ``3276.8``. One Port Hedland Hs (2022-09-16 07:45) of about
4e106 is beyond float32 and is stored as ``inf``.

The release is :data:`ARCHIVE` in Zenodo record :data:`ZENODO_RECORD`, 2.6 GB zipped and
31 GB unzipped. It is read once into a parquet cache, one file per series with a row
group per year, so a year is read without parsing the text again.

Layout. Like :mod:`~planetary_datasets.providers.observations.openaq`, the store is flat,
with three dimensions:

* ``observation``: one row per time of a series: ``time``, ``series_index`` (row on
  ``series``), the seven wave variables (NaN where missing), ``qc_flag`` (FL1) and
  ``use_flag`` (FL2). Within a year, rows are ordered by time, then series. Rows with
  every wave variable missing (FL1 = 9) are dropped.
* ``series``: one row per GLOBES file, written with the first year: its ``series_id`` (the
  file name), station name and code, country, contributor, originator, position, depth,
  instrument, the provider's UTC offset and its ``usage`` terms.
* ``day``: one row per day written: ``day_date``, ``day_start`` (first row on
  ``observation``) and ``day_count``. :func:`open_globes` reads only the days asked for.

Usage terms differ between series. Most allow reuse with attribution, but some are
non-commercial only or forbid redistribution. ``usage`` keeps each series' terms
verbatim; check it before sharing data from the store.
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import io
import os
import pathlib
import zipfile
from concurrent.futures import ProcessPoolExecutor
from typing import Callable, Dict, Iterable, Iterator, List, Sequence, Tuple

import icechunk
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as pads
import pyarrow.parquet as pq
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

ZENODO_RECORD = "23600705"
VERSION = "0.1.0"
ARCHIVE = "GLOBES-1_ALL.zip"
ARCHIVE_URL = f"https://zenodo.org/records/{ZENODO_RECORD}/files/{ARCHIVE}?download=1"
ARCHIVE_MD5 = "d4909fcf67c336b7ed173fa4c2bba071"
STORE_PREFIX = "bkr/obs/globes.icechunk"
FIRST_YEAR = 1969
LAST_YEAR = 2026
NULL_VALUE = -99.9999
#: :meth:`GlobesProvider.fetch`'s input for a year no series covers.
EMPTY_SOURCE = "empty:"
#: Processes parsing the text files into the cache.
NS = "datetime64[ns]"
CACHE_WORKERS = 8

#: Text columns after date and time, and the names they are stored under.
WAVE_COLUMNS = {
    "Hs": "significant_wave_height",
    "Hm": "maximum_wave_height",
    "Tp": "peak_wave_period",
    "Tz": "zero_crossing_wave_period",
    "Tm": "mean_wave_period",
    "Dir": "wave_direction",
    "Sp": "directional_spread",
}
FLAG_COLUMNS = {"FL1": "qc_flag", "FL2": "use_flag"}
#: Missing-data code of FL1: every wave variable missing.
ALL_MISSING = 9

#: Header fields kept on ``series``, by the name stored.
HEADER_FIELDS = {
    "SITE NAME": "site_name",
    "SITE CODE": "site_code",
    "COUNTRY": "country",
    "CONTRIBUTOR": "contributor",
    "CONTRIBUTOR WEBSITE": "contributor_website",
    "ORIGINATOR": "originator",
    "ORIGINATOR WEBSITE": "originator_website",
    "LATITUDE": "latitude",
    "LONGITUDE": "longitude",
    "COORDINATE SYSTEM": "coordinate_system",
    "TIME ZONE HOURS": "source_utc_offset_hours",
    "BUOY DEPTH": "buoy_depth",
    "INSTRUMENT": "instrument",
    "PRECISION": "precision",
    "USAGE": "usage",
}
NUMERIC_FIELDS = ("latitude", "longitude", "source_utc_offset_hours")
SERIES_COLUMNS = ("series_id", *HEADER_FIELDS.values(), "first_time", "last_time")

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "observation time, UTC"},
    "series_index": {"long_name": "row of this observation's series on the series dimension"},
    "significant_wave_height": {
        "units": "m",
        "long_name": "significant wave height (Hs), time-domain or spectral per provider",
    },
    "maximum_wave_height": {"units": "m", "long_name": "maximum individual wave height (Hm)"},
    "peak_wave_period": {"units": "s", "long_name": "peak wave period (Tp)"},
    "zero_crossing_wave_period": {"units": "s", "long_name": "zero-crossing mean period (Tz)"},
    "mean_wave_period": {
        "units": "s",
        "long_name": "mean wave period (Tm), by the provider's estimator",
    },
    "wave_direction": {
        "units": "degree",
        "long_name": "representative wave direction (Dir), in the provider's convention",
    },
    "directional_spread": {"units": "degree", "long_name": "directional spread (Sp)"},
    "qc_flag": {
        "long_name": "GLOBES quality flag (FL1)",
        "flag_values": "0 1 2 3",
        "flag_meanings": "not_individually_checked passed advisory bad",
    },
    "use_flag": {
        "long_name": "GLOBES use flag (FL2): 1 to keep the observation, 0 to discard it",
    },
    "series_id": {"long_name": "GLOBES file name of the series"},
    "site_name": {"long_name": "station name"},
    "site_code": {"long_name": "station code at the provider"},
    "country": {"long_name": "ISO 3166 alpha-3 country code"},
    "contributor": {"long_name": "organisation that supplied the data to GLOBES"},
    "contributor_website": {"long_name": "contributor's website"},
    "originator": {"long_name": "organisation that made the observations"},
    "originator_website": {"long_name": "originator's website"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "coordinate_system": {"long_name": "datum of latitude/longitude, as the provider states it"},
    "source_utc_offset_hours": {
        "units": "hours",
        "long_name": "UTC offset the provider reported in; times here are already UTC",
    },
    "buoy_depth": {"long_name": "water depth at the buoy, as the provider states it"},
    "instrument": {"long_name": "buoy or sensor type"},
    "precision": {"long_name": "reporting precision, as the provider states it"},
    "usage": {"long_name": "conditions of use of this series; check before sharing"},
    "first_time": {"long_name": "first observation time of the series, UTC"},
    "last_time": {"long_name": "last observation time of the series, UTC"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

STORE_ATTRS = {
    "title": "GLOBES: Global Library of Observations from Buoys for Evaluating Sea States",
    "source": f"https://zenodo.org/records/{ZENODO_RECORD} ({ARCHIVE}, version {VERSION})",
    "references": "https://doi.org/10.5194/essd-2026-961",
    "license": (
        "Per series, in the usage variable; GLOBES does not grant rights beyond the "
        "original providers'. Cite GLOBES."
    ),
}


def parse_header(
    lines: List[str],
    header_fields: Dict[str, str] | None = None,
    numeric_fields: Iterable[str] | None = None,
) -> Dict[str, object]:
    """The :data:`HEADER_FIELDS` of a GLOBES header, from its ``#`` lines.

    GESLA files share this header layout; :mod:`.gesla` reads them with its own fields.

    Args:
        lines: The header lines, with or without their leading ``#``.
        header_fields: Header key to stored name; defaults to :data:`HEADER_FIELDS`.
            Several keys may share a name (a misspelt key, say); the first one found wins.
        numeric_fields: Stored names parsed as floats; defaults to :data:`NUMERIC_FIELDS`.

    Returns:
        Stored name to value: floats for the numeric fields (NaN if not a number),
        strings otherwise, empty for a field the header lacks.
    """
    header_fields = HEADER_FIELDS if header_fields is None else header_fields
    numeric_fields = NUMERIC_FIELDS if numeric_fields is None else numeric_fields
    fields: Dict[str, object] = dict.fromkeys(header_fields.values(), "")
    # Longer keys first, so "CONTRIBUTOR WEBSITE" is not read as "CONTRIBUTOR".
    keys = sorted(header_fields, key=len, reverse=True)
    for line in lines:
        text = line.lstrip("#").strip()
        for key in keys:
            if text == key or text.startswith(key + " "):
                if not fields[header_fields[key]]:
                    fields[header_fields[key]] = text[len(key) :].strip()
                break
    for name in numeric_fields:
        fields[name] = pd.to_numeric(fields[name], errors="coerce")
        fields[name] = float(fields[name]) if pd.notna(fields[name]) else float("nan")
    return fields


def read_series(raw: bytes) -> Tuple[Dict[str, object], pd.DataFrame]:
    """One GLOBES file as its header fields and its rows.

    Args:
        raw: The file's bytes.

    Returns:
        The header (:func:`parse_header`) and a frame of ``time``, the stored wave columns
        (float32, NaN where missing) and the flags (uint8), with the all-missing rows
        (FL1 = 9) dropped.
    """
    text = raw.decode("utf-8", errors="replace")
    header = [line for line in text.splitlines()[:200] if line.startswith("#")]
    names = ["date", "clock", *WAVE_COLUMNS, *FLAG_COLUMNS]
    frame = pd.read_csv(
        io.StringIO(text),
        sep=r"\s+",
        comment="#",
        header=None,
        names=names,
        dtype={"date": str, "clock": str, **dict.fromkeys(WAVE_COLUMNS, "float64")},
        engine="c",
    )
    time = pd.to_datetime(frame["date"] + " " + frame["clock"], format="%Y/%m/%d %H:%M:%S")
    out = pd.DataFrame({"time": time.to_numpy(NS)})
    for column, name in WAVE_COLUMNS.items():
        values = frame[column].to_numpy("float64")
        # The null value is printed to four decimals, like every value.
        values[np.isclose(values, NULL_VALUE, rtol=0, atol=5e-5)] = np.nan
        out[name] = values.astype("float32")
    for column, name in FLAG_COLUMNS.items():
        out[name] = frame[column].to_numpy("uint8")
    out = out[frame["FL1"].to_numpy() != ALL_MISSING].reset_index(drop=True)
    return parse_header(header), out


class Source:
    """The text files of a release: a zip, or a directory of the unzipped files."""

    def __init__(self, path: pathlib.Path):
        """A release at ``path``."""
        self.path = pathlib.Path(path)

    def names(self) -> List[str]:
        """The series files, by name, sorted."""
        if self.path.is_dir():
            return sorted(
                p.name for p in self.path.iterdir() if p.is_file() and not p.name.startswith(".")
            )
        with zipfile.ZipFile(self.path) as archive:
            return sorted(
                pathlib.PurePosixPath(i.filename).name
                for i in archive.infolist()
                if not i.is_dir() and not pathlib.PurePosixPath(i.filename).name.startswith(".")
            )

    def read(self, name: str) -> bytes:
        """The bytes of series file ``name``."""
        if self.path.is_dir():
            return (self.path / name).read_bytes()
        with zipfile.ZipFile(self.path) as archive:
            member = next(
                i for i in archive.infolist() if pathlib.PurePosixPath(i.filename).name == name
            )
            return archive.read(member)


#: A parser from a file's bytes to its header fields and rows, like :func:`read_series`.
Reader = Callable[[bytes], Tuple[Dict[str, object], pd.DataFrame]]


def _cache_series(
    source: str, name: str, index: int, out_dir: str, read: Reader = read_series
) -> Dict[str, object]:
    """Parse one series with ``read`` into ``out_dir/<index>.parquet``, a row group per year.

    Returns the series' row of the series table.
    """
    header, rows = read(Source(pathlib.Path(source)).read(name))
    rows.insert(1, "series_index", np.full(len(rows), index, dtype="int16"))
    years = rows["time"].dt.year.to_numpy()
    table = pa.Table.from_pandas(rows, preserve_index=False)
    path = pathlib.Path(out_dir) / f"{index:05d}.parquet"
    with pq.ParquetWriter(path.with_suffix(".tmp"), table.schema, compression="zstd") as writer:
        for year in np.unique(years):
            writer.write_table(table.filter(pa.array(years == year)))
    path.with_suffix(".tmp").rename(path)
    first = rows["time"].min() if len(rows) else pd.NaT
    last = rows["time"].max() if len(rows) else pd.NaT
    return {"series_id": name, **header, "first_time": first, "last_time": last}


@contextlib.contextmanager
def _locked(path: pathlib.Path) -> Iterator[None]:
    """An exclusive lock on ``path`` for the duration of the block."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def build_cache(
    source: pathlib.Path,
    cache_dir: pathlib.Path,
    workers: int = CACHE_WORKERS,
    read: Reader = read_series,
    columns: Sequence[str] = SERIES_COLUMNS,
    label: str = "globes",
) -> None:
    """Parse every series of ``source`` into ``cache_dir`` unless that was done already.

    ``cache_dir`` ends up with ``rows/<index>.parquet`` per series and ``series.parquet``
    (the series table, row ``i`` for ``series_index`` ``i``). ``series.parquet`` is
    written last, so its presence means the cache is complete.

    Args:
        source: The release: a zip, or a directory of its files.
        cache_dir: Where the cache goes.
        workers: Processes parsing series.
        read: A module-level :data:`Reader`; defaults to :func:`read_series`.
        columns: The series table's columns; defaults to :data:`SERIES_COLUMNS`.
        label: Name for the log.
    """
    done = cache_dir / "series.parquet"
    with _locked(cache_dir.with_suffix(".lock")):
        if done.exists():
            return
        rows_dir = cache_dir / "rows"
        rows_dir.mkdir(parents=True, exist_ok=True)
        names = Source(source).names()
        logger.info(f"{label}: parsing {len(names)} series from {source} into {cache_dir}")
        with ProcessPoolExecutor(workers) as pool:
            futures = [
                pool.submit(_cache_series, str(source), name, i, str(rows_dir), read)
                for i, name in enumerate(names)
            ]
            series = [f.result() for f in futures]
        table = pd.DataFrame(series, columns=list(columns))
        table.to_parquet(done.with_suffix(".tmp"), index=False)
        done.with_suffix(".tmp").rename(done)
        logger.info(f"{label}: cached {len(names)} series")


def _md5(path: pathlib.Path) -> str:
    # Zenodo publishes md5 checksums; this checks integrity, not authenticity.
    digest = hashlib.md5(usedforsecurity=False)
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(2**24), b""):
            digest.update(block)
    return digest.hexdigest()


def year_table(cache_dir: pathlib.Path, year: int) -> pd.DataFrame:
    """Every cached row of ``year``, ordered by time, then series."""
    dataset = pads.dataset(cache_dir / "rows", format="parquet")
    lo = pa.scalar(np.datetime64(f"{year}-01-01", "ns"), pa.timestamp("ns"))
    hi = pa.scalar(np.datetime64(f"{year + 1}-01-01", "ns"), pa.timestamp("ns"))
    rows = dataset.to_table(filter=(pads.field("time") >= lo) & (pads.field("time") < hi))
    frame = rows.to_pandas()
    return frame.sort_values(["time", "series_index"], kind="stable").reset_index(drop=True)


def year_inputs(series: pd.DataFrame, cache_dir: pathlib.Path, year: int) -> List[str]:
    """``[cache_dir]`` if any series covers ``year``, else ``[EMPTY_SOURCE]``."""
    first = pd.to_datetime(series["first_time"]).dt.year
    last = pd.to_datetime(series["last_time"]).dt.year
    if not ((first <= year) & (last >= year)).any():
        return [EMPTY_SOURCE]
    return [str(cache_dir)]


def year_rows(input_files: List[str], year: int) -> xr.Dataset:
    """The year's rows from :func:`year_inputs`' result, on ``row`` (none for an empty source)."""
    if input_files == [EMPTY_SOURCE]:
        rows = pd.DataFrame(columns=["time"])
    else:
        rows = year_table(pathlib.Path(input_files[0]), year)
    return xr.Dataset({name: ("row", rows[name].to_numpy()) for name in rows.columns})


def series_dataset(
    series: pd.DataFrame,
    columns: Sequence[str] = SERIES_COLUMNS,
    numeric_fields: Iterable[str] = NUMERIC_FIELDS,
) -> xr.Dataset:
    """The series table's ``columns`` as variables on ``series``.

    ``numeric_fields`` are float64, ``first_time`` and ``last_time`` datetimes, the rest
    strings.
    """
    numeric_fields = set(numeric_fields)
    data = {}
    for column in columns:
        values = series[column]
        if column in numeric_fields:
            data[column] = ("series", values.to_numpy("float64"))
        elif column in ("first_time", "last_time"):
            data[column] = ("series", pd.to_datetime(values).to_numpy(NS))
        else:
            data[column] = ("series", values.fillna("").astype(str).to_numpy(dtype=str))
    return xr.Dataset(data)


def to_dataset(rows: pd.DataFrame, start: int, series: pd.DataFrame | None) -> xr.Dataset:
    """A year's rows in the store's layout.

    Args:
        rows: From :func:`year_table`.
        start: The store's length on ``observation``, where the rows will begin.
        series: The series table, for the store's first write; None after.

    Returns:
        Variables on ``observation``, on ``day`` (one row per day with rows) and, with
        ``series``, on ``series``.
    """
    ds = observation_dataset(rows, start, WAVE_COLUMNS.values(), FLAG_COLUMNS.values())
    if series is not None:
        ds = ds.merge(series_dataset(series))
        ds.attrs.update(STORE_ATTRS)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def observation_dataset(
    rows: pd.DataFrame,
    start: int,
    values: Iterable[str],
    flags: Iterable[str],
    values_dtype: str = "float32",
) -> xr.Dataset:
    """A year's rows on ``observation``, with their ``day`` index.

    Args:
        rows: From :func:`year_table`.
        start: The store's length on ``observation``, where the rows will begin.
        values: Columns of ``rows`` stored as ``values_dtype``.
        flags: Columns of ``rows`` stored as uint8.
        values_dtype: The dtype of ``values``.

    Returns:
        ``time``, ``series_index``, ``values`` and ``flags`` on ``observation``, and
        ``day_date``, ``day_start`` and ``day_count`` on ``day``.
    """
    obs = "observation"
    days = rows["time"].dt.floor("D").to_numpy(NS)
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    return xr.Dataset(
        {
            "time": (obs, rows["time"].to_numpy(NS)),
            "series_index": (obs, rows["series_index"].to_numpy("int16")),
            **{name: (obs, rows[name].to_numpy(values_dtype)) for name in values},
            **{name: (obs, rows[name].to_numpy("uint8")) for name in flags},
            "day_date": ("day", day_dates),
            "day_start": ("day", (start + day_first).astype("int64")),
            "day_count": ("day", day_counts.astype("int64")),
        }
    )


def _stored(repo: icechunk.Repository) -> Tuple[bool, int]:
    """Whether the store has its series table, and its length on ``observation``."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return False, 0
    if "series_id" not in group:
        return False, 0
    return True, int(group["time"].shape[0])


class GlobesProvider(BaseProvider):
    """One calendar year of every GLOBES series into ``bkr/obs/globes.icechunk``.

    Args:
        config: The configuration; defaults to the process-wide one.
        source: A GLOBES zip, or a directory of its unzipped files, to read instead of
            downloading :data:`ARCHIVE` from Zenodo.
    """

    name = "globes"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(self, config=None, source: str | os.PathLike | None = None):
        """A provider reading ``source``, or the Zenodo release."""
        super().__init__(config=config)
        self.source = pathlib.Path(source) if source is not None else None

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where the parsed release is kept."""
        tag = (
            VERSION
            if self.source is None
            else hashlib.sha1(  # noqa: S324 - a cache key
                str(self.source.resolve()).encode()
            ).hexdigest()[:12]
        )
        return self.config.data_dir / "globes" / f"cache-{tag}"

    def archive(self) -> pathlib.Path:
        """The release: :attr:`source`, or :data:`ARCHIVE`, downloaded and checked once."""
        if self.source is not None:
            return self.source
        path = self.config.data_dir / "globes" / VERSION / ARCHIVE
        with _locked(path.with_suffix(".lock")):
            if not path.exists():
                logger.info(f"globes: downloading {ARCHIVE_URL}")
                partial = path.with_name(path.name + ".unverified")
                if (
                    download_one(ARCHIVE_URL, partial, retries=5, backoff=10.0, overwrite=True)
                    is None
                ):
                    raise RuntimeError(f"globes: could not download {ARCHIVE_URL}")
                digest = _md5(partial)
                if digest != ARCHIVE_MD5:
                    partial.unlink()
                    raise RuntimeError(f"globes: {ARCHIVE} has md5 {digest}, not {ARCHIVE_MD5}")
                partial.rename(path)
        return path

    def series(self) -> pd.DataFrame:
        """The series table, parsing the release first if needed."""
        build_cache(self.archive(), self.cache_dir)
        return pd.read_parquet(self.cache_dir / "series.parquet")

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The parsed release, or :data:`EMPTY_SOURCE` for a year no series covers."""
        return year_inputs(self.series(), self.cache_dir, naive_utc(it).year)

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The year's rows, ordered by time, then series, on ``row``."""
        year = naive_utc(it).year
        ds = year_rows(input_files, year)
        ds.attrs["globes_year"] = f"{year}"
        logger.info(f"{self.name}: {ds.sizes.get('row', 0)} observation(s) in {year}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the year's rows and day index (and the series table on the first write).

        Returns:
            True if rows were written; False for a year without any.
        """
        year = processed.attrs["globes_year"]
        if processed.sizes.get("row", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, year, label=self.name)
                logger.info(f"{self.name}: {year} has no observations; recorded as empty")
            return False
        has_series, start = _stored(repo)
        rows = processed.to_dataframe().reset_index(drop=True)
        series = None if has_series else self.series()
        return multidim.append_partition(
            repo,
            to_dataset(rows, start, series),
            year,
            label=self.name,
            keep_dtypes=WAVE_COLUMNS.values(),
        )


def open_globes(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Observations between two times, with their series' attributes, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only series inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, the wave variables, the flags and the
        series' ``series_id``, ``site_name``, ``latitude``, ``longitude`` and ``usage``,
        ordered by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    names = [*WAVE_COLUMNS.values(), *FLAG_COLUMNS.values()]
    series_names = ["series_id", "site_name", "latitude", "longitude", "usage"]
    return open_ragged(repo, start, end, names, series_names, bbox)


def open_ragged(
    repo: icechunk.Repository,
    start,
    end,
    names: Sequence[str],
    series_names: Sequence[str],
    bbox: tuple[float, float, float, float] | None = None,
) -> xr.Dataset:
    """Rows between two times of a store laid out like this one, with series attributes.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        repo: The store.
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        names: Variables on ``observation`` to return besides ``time``.
        series_names: Variables on ``series`` to attach to each row; ``latitude`` and
            ``longitude`` are read from the store for ``bbox`` either way.
        bbox: Keep only series inside ``(west, south, east, north)``, degrees.

    Returns:
        A dataset on ``observation``, ordered by time.
    """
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
    obs = store[["time", "series_index", *names]]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    series = store[list(series_names)].load()
    index = obs["series_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = store["latitude"].values[index], store["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = series.isel(series=obs["series_index"].values.astype("int64")).rename(
        series="observation"
    )
    out = xr.merge([obs.drop_vars("series_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "ARCHIVE_URL",
    "FIRST_YEAR",
    "GlobesProvider",
    "LAST_YEAR",
    "STORE_PREFIX",
    "build_cache",
    "observation_dataset",
    "open_globes",
    "open_ragged",
    "parse_header",
    "read_series",
    "to_dataset",
    "year_table",
]

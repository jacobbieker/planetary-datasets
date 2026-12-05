"""SOCAT surface-ocean CO2 observations, copied from the annual release into one store.

SOCAT (the Surface Ocean CO2 Atlas, https://socat.info) is a quality-controlled synthesis
of surface-water fCO2 measured from ships, moorings, drifters and autonomous vehicles,
1957 onwards, released once a year. Version 2026 is one tab-separated file of about 40
million rows, :data:`ARCHIVE` (1.41 GB zipped, about 9 GB unzipped). It opens with a
header that lists every data set (cruise) with its metadata, notes on some of them and an
explanation of the columns, then one row per measurement::

    Expocode version Source_DOI QC_Flag yr mon day hh mm ss longitude latitude
    sample_depth sal SST Tequ PPPP Pequ WOA_SSS NCEP_SLP ETOPO2_depth dist_to_land GVCO2
    xCO2water_equ_dry xCO2water_SST_dry pCO2water_equ_wet pCO2water_SST_wet
    fCO2water_equ_wet fCO2water_SST_wet fCO2rec fCO2rec_src fCO2rec_flag

Times are UTC. Missing values are ``NaN``. The release holds the data sets with QC flags
A-D, and only rows whose recomputed fCO2 (``fCO2rec``) has WOCE flag 2 (good); the flag E
data sets are a separate file (``SOCATv2026_FlagE.tsv.zip``) not read here. Rows are
sorted by data set, not by time, so a year cannot be read without reading the whole file:
the release is downloaded once, its size checked (SOCAT publishes no checksum; the zip's
CRC is checked as it is read) and parsed once into a parquet cache with one directory per
year, from which each year is written.

Values are published to at most three decimals (positions to five). Positions are stored
as float64. Every other value is float32 when that reproduces each value of the year to
three decimals, which holds for any value below 16384, and float64 otherwise. A variable
first written as float32 and later widened keeps its earlier rows' float32 values, so
round values to three decimals to get the published text back. Longitude is kept as
published, 0 to 360 degrees east.

Layout. Like :mod:`~planetary_datasets.providers.observations.openaq`, the store is flat,
with three dimensions:

* ``observation``: one row per measurement: ``time``, ``cruise_index`` (row on
  ``cruise``), ``latitude``, ``longitude``, the measured and interpolated variables (NaN
  where missing), ``fco2_recomputed`` with its source algorithm and WOCE flag. Within a
  year, rows are ordered by time, then cruise.
* ``cruise``: one row per data set, written with the first year: ``expocode``, the SOCAT
  version it first appeared in, name, platform, investigators, source DOI and reference,
  bounding box, start and end dates, data-set ``qc_flag`` (A-E), the additional metadata
  documents and any note the release attaches to it.
* ``day``: one row per day written: ``day_date``, ``day_start`` (first row on
  ``observation``) and ``day_count``. :func:`open_socat` reads only the days asked for.

The per-row ``version``, ``Source_DOI`` and ``QC_Flag`` columns repeat the data set's
own and are kept on ``cruise`` only.

Licence: CC BY 4.0. Cite SOCAT (Bakker et al., 2016, doi:10.5194/essd-8-383-2016, and the
release DOI :data:`RELEASE_DOI`) and follow the SOCAT data use statement, which asks users
to credit the data contributors.
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import io
import os
import pathlib
import re
import zipfile
from typing import Dict, Iterator, List, TextIO, Tuple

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

VERSION = "v2026"
ARCHIVE = f"SOCAT{VERSION}.tsv.zip"
ARCHIVE_URL = f"https://socat.info/socat_files/{VERSION}/{ARCHIVE}"
#: Bytes of :data:`ARCHIVE`; SOCAT publishes no checksum.
ARCHIVE_SIZE = 1_411_801_422
RELEASE_DOI = "10.25921/8dba-fr90"
STORE_PREFIX = "bkr/obs/socat.icechunk"
FIRST_YEAR = 1957
LAST_YEAR = 2026
#: :meth:`SocatProvider.fetch`'s input for a year no row falls in.
EMPTY_SOURCE = "empty:"
#: Rows parsed at a time while building the cache.
CHUNK_ROWS = 1_000_000
#: Decimals the release prints values (other than positions) to.
DECIMALS = 3

#: First header line of the data-set table, and of the data.
CRUISE_HEADER = "Expocode\tversion\tDataset Name"
DATA_HEADER = "Expocode\tversion\tSource_DOI"

#: Data columns, as the release names them, and the names they are stored under.
VALUE_COLUMNS = {
    "sample_depth [m]": "sample_depth",
    "sal": "salinity",
    "SST [deg.C]": "sea_surface_temperature",
    "Tequ [deg.C]": "equilibrator_temperature",
    "PPPP [hPa]": "atmospheric_pressure",
    "Pequ [hPa]": "equilibrator_pressure",
    "WOA_SSS": "woa_sea_surface_salinity",
    "NCEP_SLP [hPa]": "ncep_sea_level_pressure",
    "ETOPO2_depth [m]": "etopo2_depth",
    "dist_to_land [km]": "distance_to_land",
    "GVCO2 [umol/mol]": "globalview_xco2_air",
    "xCO2water_equ_dry [umol/mol]": "xco2_water_equ_dry",
    "xCO2water_SST_dry [umol/mol]": "xco2_water_sst_dry",
    "pCO2water_equ_wet [uatm]": "pco2_water_equ_wet",
    "pCO2water_SST_wet [uatm]": "pco2_water_sst_wet",
    "fCO2water_equ_wet [uatm]": "fco2_water_equ_wet",
    "fCO2water_SST_wet [uatm]": "fco2_water_sst_wet",
    "fCO2rec [uatm]": "fco2_recomputed",
}
POSITION_COLUMNS = {"longitude [dec.deg.E]": "longitude", "latitude [dec.deg.N]": "latitude"}
FLAG_COLUMNS = {"fCO2rec_src": "fco2_recomputed_source", "fCO2rec_flag": "fco2_recomputed_flag"}
TIME_COLUMNS = ("yr", "mon", "day", "hh", "mm", "ss")
#: Per-row repeats of the data set's metadata; checked against ``cruise``, not stored.
REPEATED_COLUMNS = ("version", "Source_DOI", "QC_Flag")
DATA_COLUMNS = (
    "Expocode",
    *REPEATED_COLUMNS,
    *TIME_COLUMNS,
    *POSITION_COLUMNS,
    *VALUE_COLUMNS,
    *FLAG_COLUMNS,
)
OBSERVATION_COLUMNS = (
    "time",
    "cruise_index",
    *POSITION_COLUMNS.values(),
    *VALUE_COLUMNS.values(),
    *FLAG_COLUMNS.values(),
)

#: Data-set table columns, and the names they are stored under on ``cruise``.
CRUISE_COLUMNS = {
    "Expocode": "expocode",
    "version": "socat_version",
    "Dataset Name": "dataset_name",
    "Platform Name": "platform_name",
    "PI(s)": "investigators",
    "Data Source DOI": "source_doi",
    "Data Source Reference": "source_reference",
    "Westmost Longitude": "west_longitude",
    "Eastmost Longitude": "east_longitude",
    "Southmost Latitude": "south_latitude",
    "Northmost Latitude": "north_latitude",
    "Start Time": "start_date",
    "End Time": "end_date",
    "QC Flag": "qc_flag",
    "Additional Metadata Document(s)": "metadata_documents",
}
BOUND_FIELDS = ("west_longitude", "east_longitude", "south_latitude", "north_latitude")
DATE_FIELDS = ("start_date", "end_date")
CRUISE_FIELDS = (*CRUISE_COLUMNS.values(), "note")

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "measurement time, UTC"},
    "cruise_index": {"long_name": "row of this measurement's data set on the cruise dimension"},
    "longitude": {"units": "degrees_east", "long_name": "measurement longitude, 0 to 360"},
    "latitude": {"units": "degrees_north", "long_name": "measurement latitude"},
    "sample_depth": {"units": "m", "long_name": "water sampling depth"},
    "salinity": {"units": "1", "long_name": "measured sea surface salinity (PSS)"},
    "sea_surface_temperature": {"units": "degC", "long_name": "measured sea surface temperature"},
    "equilibrator_temperature": {"units": "degC", "long_name": "equilibrator temperature"},
    "atmospheric_pressure": {"units": "hPa", "long_name": "measured atmospheric pressure"},
    "equilibrator_pressure": {"units": "hPa", "long_name": "equilibrator pressure"},
    "woa_sea_surface_salinity": {
        "units": "1",
        "long_name": "sea surface salinity interpolated from the World Ocean Atlas 2005",
    },
    "ncep_sea_level_pressure": {
        "units": "hPa",
        "long_name": "sea level pressure interpolated from the NCEP/NCAR reanalysis",
    },
    "etopo2_depth": {"units": "m", "long_name": "bathymetry interpolated from ETOPO2"},
    "distance_to_land": {
        "units": "km",
        "long_name": "estimated distance to major land mass (up to 1000 km)",
    },
    "globalview_xco2_air": {
        "units": "umol/mol",
        "long_name": "atmospheric xCO2 interpolated from the NOAA GHG marine boundary layer",
    },
    "xco2_water_equ_dry": {
        "units": "umol/mol",
        "long_name": "measured xCO2 (water) at equilibrator temperature, dry air",
    },
    "xco2_water_sst_dry": {
        "units": "umol/mol",
        "long_name": "measured xCO2 (water) at sea surface temperature, dry air",
    },
    "pco2_water_equ_wet": {
        "units": "uatm",
        "long_name": "measured pCO2 (water) at equilibrator temperature, wet air",
    },
    "pco2_water_sst_wet": {
        "units": "uatm",
        "long_name": "measured pCO2 (water) at sea surface temperature, wet air",
    },
    "fco2_water_equ_wet": {
        "units": "uatm",
        "long_name": "measured fCO2 (water) at equilibrator temperature, wet air",
    },
    "fco2_water_sst_wet": {
        "units": "uatm",
        "long_name": "measured fCO2 (water) at sea surface temperature, wet air",
    },
    "fco2_recomputed": {
        "units": "uatm",
        "long_name": "fCO2 recomputed by SOCAT from the raw data (fCO2rec)",
    },
    "fco2_recomputed_source": {
        "long_name": "algorithm that generated fCO2rec (0: not generated; 1-14, see SOCAT)",
    },
    "fco2_recomputed_flag": {
        "long_name": "WOCE flag of fCO2rec",
        "flag_values": "2 3 4 9",
        "flag_meanings": "good questionable bad not_generated",
    },
    "expocode": {"long_name": "SOCAT data set identifier (expocode)"},
    "socat_version": {"long_name": "SOCAT version in which this data set first appeared"},
    "dataset_name": {"long_name": "data set name"},
    "platform_name": {"long_name": "ship, mooring or other platform"},
    "investigators": {"long_name": "principal investigators"},
    "source_doi": {"long_name": "DOI of the original data"},
    "source_reference": {"long_name": "reference of the original data"},
    "west_longitude": {"units": "degrees_east", "long_name": "westmost longitude of the set"},
    "east_longitude": {"units": "degrees_east", "long_name": "eastmost longitude of the set"},
    "south_latitude": {"units": "degrees_north", "long_name": "southmost latitude of the set"},
    "north_latitude": {"units": "degrees_north", "long_name": "northmost latitude of the set"},
    "start_date": {"long_name": "first day of the data set, UTC"},
    "end_date": {"long_name": "last day of the data set, UTC"},
    "qc_flag": {
        "long_name": "SOCAT data-set QC flag (A-D: accuracy classes of fCO2rec, E: lower)",
    },
    "metadata_documents": {"long_name": "additional metadata documents, ';'-separated"},
    "note": {"long_name": "note the release attaches to this data set"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

STORE_ATTRS = {
    "title": f"SOCAT {VERSION}: Surface Ocean CO2 Atlas, individual fCO2 measurements",
    "source": f"{ARCHIVE_URL} (data sets with QC flags A-D, fCO2rec WOCE flag 2)",
    "references": (
        f"https://doi.org/{RELEASE_DOI}; Bakker et al. (2016), "
        "https://doi.org/10.5194/essd-8-383-2016"
    ),
    "license": (
        "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). Cite SOCAT and follow "
        "the SOCAT data use statement, crediting the data contributors."
    ),
}


def _bound(text: str) -> float:
    """``"4.85W"`` as -4.85, ``"47.74N"`` as 47.74; NaN for anything else."""
    match = re.fullmatch(r"\s*([0-9.]+)\s*([NSEW])\s*", text or "")
    if not match:
        return float("nan")
    value = float(match.group(1))
    return -value if match.group(2) in "SW" else value


def parse_cruises(lines: List[str]) -> pd.DataFrame:
    """The data-set table and notes of a release header.

    Args:
        lines: The header lines, before the data's column header.

    Returns:
        One row per data set, columns :data:`CRUISE_FIELDS`: strings, floats for
        :data:`BOUND_FIELDS` (NaN if absent) and datetimes for :data:`DATE_FIELDS`.

    Raises:
        ValueError: The header has no data-set table.
    """
    starts = [i for i, line in enumerate(lines) if line.startswith(CRUISE_HEADER)]
    if not starts:
        raise ValueError("socat: no data-set table in the header")
    table = [lines[starts[0]]]
    for line in lines[starts[0] + 1 :]:
        if not line.strip() or line.startswith("Note for"):
            break
        table.append(line)
    frame = pd.read_csv(
        io.StringIO("\n".join(table)), sep="\t", dtype=str, keep_default_na=False
    ).rename(columns=CRUISE_COLUMNS)
    missing = [c for c in CRUISE_COLUMNS.values() if c not in frame]
    if missing:
        raise ValueError(f"socat: data-set table lacks {missing}")
    frame = frame[list(CRUISE_COLUMNS.values())].copy()
    for name in BOUND_FIELDS:
        frame[name] = [_bound(v) for v in frame[name]]
    for name in DATE_FIELDS:
        frame[name] = pd.to_datetime(frame[name], format="%Y-%m-%d", errors="coerce")
    frame["note"] = ""
    for code, text in parse_notes(lines).items():
        frame.loc[frame["expocode"] == code, "note"] = text
    return frame.reset_index(drop=True)


def parse_notes(lines: List[str]) -> Dict[str, str]:
    """Expocode to note, from the header's ``Note for data set(s):`` paragraphs."""
    notes: Dict[str, str] = {}
    codes: List[str] = []
    text: List[str] = []

    def flush() -> None:
        for code in codes:
            notes[code] = " ".join(text).strip()

    for line in lines:
        if line.startswith("Note for data set(s):"):
            flush()
            body = line[len("Note for data set(s):") :].strip()
            match = re.match(r"(.*?)\s{2,}(.*)$", body)
            listed, rest = match.groups() if match else (body, "")
            codes = [c.strip() for c in listed.split(",") if c.strip()]
            text = [rest.strip()]
        elif codes and line[:1].isspace() and line.strip():
            text.append(line.strip())
        elif codes:
            flush()
            codes, text = [], []
    flush()
    return notes


def read_header(stream: TextIO) -> Tuple[pd.DataFrame, List[str]]:
    """Read a release's header from ``stream``, leaving it at the first data row.

    Returns:
        The data-set table (:func:`parse_cruises`) and the data's column names.

    Raises:
        ValueError: No data header, or one whose columns are not :data:`DATA_COLUMNS`.
    """
    lines: List[str] = []
    for line in iter(stream.readline, ""):
        line = line.rstrip("\r\n")
        if line.startswith(DATA_HEADER):
            columns = line.split("\t")
            if tuple(columns) != DATA_COLUMNS:
                raise ValueError(f"socat: unexpected data columns {columns}")
            return parse_cruises(lines), columns
        lines.append(line)
    raise ValueError("socat: no data header found")


def times(frame: pd.DataFrame) -> np.ndarray:
    """``datetime64[ns]`` from the ``yr mon day hh mm ss`` columns."""
    months = (frame["yr"].to_numpy("int64") - 1970) * 12 + frame["mon"].to_numpy("int64") - 1
    days = months.astype("datetime64[M]").astype("datetime64[D]") + (
        frame["day"].to_numpy("int64") - 1
    ).astype("timedelta64[D]")
    nanos = (
        frame["hh"].to_numpy("int64") * 3_600_000_000_000
        + frame["mm"].to_numpy("int64") * 60_000_000_000
        + np.rint(frame["ss"].to_numpy("float64") * 1e9).astype("int64")
    )
    return days.astype("datetime64[ns]") + nanos.astype("timedelta64[ns]")


def rows_of(chunk: pd.DataFrame, cruise_index: Dict[str, int]) -> pd.DataFrame:
    """A chunk of data rows in the cached layout (``time``, ``cruise_index``, values).

    Raises:
        ValueError: A row's data set is not in the header's table.
    """
    index = chunk["Expocode"].map(cruise_index)
    if index.isna().any():
        unknown = sorted(set(chunk["Expocode"][index.isna()]))[:5]
        raise ValueError(f"socat: rows of data sets missing from the header: {unknown}")
    out = pd.DataFrame(
        {"time": times(chunk), "cruise_index": index.to_numpy("int32")}, index=chunk.index
    )
    for column, name in {**POSITION_COLUMNS, **VALUE_COLUMNS}.items():
        out[name] = chunk[column].to_numpy("float64")
    for column, name in FLAG_COLUMNS.items():
        out[name] = chunk[column].to_numpy("uint8")
    return out.reset_index(drop=True)


@contextlib.contextmanager
def open_release(path: pathlib.Path) -> Iterator[TextIO]:
    """The release's text: the zip's one member, or a ``.tsv`` file as is."""
    path = pathlib.Path(path)
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as archive:
            members = [i for i in archive.infolist() if i.filename.endswith(".tsv")]
            if len(members) != 1:
                raise ValueError(f"socat: expected one .tsv in {path}, found {len(members)}")
            with archive.open(members[0]) as raw:
                yield io.TextIOWrapper(raw, encoding="utf-8", errors="replace")
    else:
        with open(path, encoding="utf-8", errors="replace") as handle:
            yield handle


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


def build_cache(source: pathlib.Path, cache_dir: pathlib.Path) -> None:
    """Parse ``source`` into ``cache_dir`` unless that was done already.

    ``cache_dir`` ends up with ``rows/<year>/<n>.parquet`` (the rows of that year, as
    :func:`rows_of` gives them) and ``cruises.parquet`` (the data-set table, row ``i`` for
    ``cruise_index`` ``i``). ``cruises.parquet`` is written last, so its presence means the
    cache is complete; a partial cache is cleared and rebuilt.
    """
    done = cache_dir / "cruises.parquet"
    with _locked(cache_dir.with_suffix(".lock")):
        if done.exists():
            return
        rows_dir = cache_dir / "rows"
        for stale in sorted(rows_dir.glob("*/*.parquet")):
            stale.unlink()
        logger.info(f"socat: parsing {source} into {cache_dir}")
        dtypes = {c: str for c in ("Expocode", *REPEATED_COLUMNS)}
        dtypes.update({c: "int64" for c in TIME_COLUMNS[:-1]})
        dtypes.update({c: "float64" for c in ("ss", *POSITION_COLUMNS, *VALUE_COLUMNS)})
        dtypes.update({c: "int64" for c in FLAG_COLUMNS})
        written = 0
        with open_release(source) as stream:
            cruises, columns = read_header(stream)
            cruise_index = {code: i for i, code in enumerate(cruises["expocode"])}
            reader = pd.read_csv(
                stream,
                sep="\t",
                header=None,
                names=columns,
                dtype=dtypes,
                na_values=["NaN"],
                keep_default_na=False,
                chunksize=CHUNK_ROWS,
                engine="c",
            )
            for n, chunk in enumerate(reader):
                rows = rows_of(chunk, cruise_index)
                years = rows["time"].dt.year.to_numpy()
                for year in np.unique(years):
                    part = rows_dir / f"{year}" / f"{n:05d}.parquet"
                    part.parent.mkdir(parents=True, exist_ok=True)
                    table = pa.Table.from_pandas(rows[years == year], preserve_index=False)
                    pq.write_table(table, part, compression="zstd")
                written += len(rows)
                logger.info(f"socat: cached {written} rows")
        cruises.to_parquet(done.with_suffix(".tmp"), index=False)
        done.with_suffix(".tmp").rename(done)
        logger.info(f"socat: cached {written} rows of {len(cruises)} data sets")


def cached_years(cache_dir: pathlib.Path) -> List[int]:
    """The years the cache holds rows for."""
    if not (cache_dir / "rows").exists():
        return []
    return sorted(int(p.name) for p in (cache_dir / "rows").iterdir() if p.name.isdigit())


def year_table(cache_dir: pathlib.Path, year: int) -> pd.DataFrame:
    """Every cached row of ``year``, ordered by time, then data set."""
    path = cache_dir / "rows" / f"{year}"
    if not path.exists():
        return pd.DataFrame(columns=list(OBSERVATION_COLUMNS))
    frame = pads.dataset(path, format="parquet").to_table().to_pandas()
    return frame.sort_values(["time", "cruise_index"], kind="stable").reset_index(drop=True)


def float32_if_exact(values: np.ndarray, decimals: int = DECIMALS) -> np.ndarray:
    """``values`` as float32 if that reproduces every one to ``decimals``, else float64.

    The values were parsed from text with at most ``decimals`` decimals, so rounding the
    float32 back to them gives the very float64 the text was parsed into.
    """
    values = np.asarray(values, dtype="float64")
    single = values.astype("float32")
    with np.errstate(invalid="ignore", over="ignore"):
        back = np.round(single.astype("float64"), decimals)
    return single if np.array_equal(back, values, equal_nan=True) else values


def cruise_dataset(cruises: pd.DataFrame) -> xr.Dataset:
    """The data-set table as variables on ``cruise``."""
    data = {}
    for name in CRUISE_FIELDS:
        values = cruises[name]
        if name in BOUND_FIELDS:
            data[name] = ("cruise", values.to_numpy("float64"))
        elif name in DATE_FIELDS:
            data[name] = ("cruise", pd.to_datetime(values).to_numpy("datetime64[ns]"))
        else:
            data[name] = ("cruise", values.fillna("").astype(str).to_numpy(dtype=str))
    return xr.Dataset(data)


def to_dataset(rows: pd.DataFrame, start: int, cruises: pd.DataFrame | None) -> xr.Dataset:
    """A year's rows in the store's layout.

    Args:
        rows: From :func:`year_table`.
        start: The store's length on ``observation``, where the rows will begin.
        cruises: The data-set table, for the store's first write; None after.

    Returns:
        Variables on ``observation``, on ``day`` (one row per day with rows) and, with
        ``cruises``, on ``cruise``.
    """
    obs = "observation"
    days = rows["time"].dt.floor("D").to_numpy("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    ds = xr.Dataset(
        {
            "time": (obs, rows["time"].to_numpy("datetime64[ns]")),
            "cruise_index": (obs, rows["cruise_index"].to_numpy("int32")),
            **{n: (obs, rows[n].to_numpy("float64")) for n in POSITION_COLUMNS.values()},
            **{n: (obs, float32_if_exact(rows[n].to_numpy())) for n in VALUE_COLUMNS.values()},
            **{n: (obs, rows[n].to_numpy("uint8")) for n in FLAG_COLUMNS.values()},
            "day_date": ("day", day_dates),
            "day_start": ("day", (start + day_first).astype("int64")),
            "day_count": ("day", day_counts.astype("int64")),
        }
    )
    if cruises is not None:
        ds = ds.merge(cruise_dataset(cruises))
        ds.attrs.update(STORE_ATTRS)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def _stored(repo: icechunk.Repository) -> Tuple[bool, int]:
    """Whether the store has its data-set table, and its length on ``observation``."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return False, 0
    if "expocode" not in group:
        return False, 0
    return True, int(group["time"].shape[0])


def _size_ok(path: pathlib.Path) -> bool:
    return path.stat().st_size == ARCHIVE_SIZE


class SocatProvider(BaseProvider):
    """One calendar year of the SOCAT release into ``bkr/obs/socat.icechunk``.

    Args:
        config: The configuration; defaults to the process-wide one.
        source: A SOCAT ``.tsv.zip`` or ``.tsv`` to read instead of downloading
            :data:`ARCHIVE`.
    """

    name = "socat"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(self, config=None, source: str | os.PathLike | None = None):
        """A provider reading ``source``, or the release from socat.info."""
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
        return self.config.data_dir / "socat" / f"cache-{tag}"

    def archive(self) -> pathlib.Path:
        """The release: :attr:`source`, or :data:`ARCHIVE`, downloaded and checked once."""
        if self.source is not None:
            return self.source
        path = self.config.data_dir / "socat" / VERSION / ARCHIVE
        with _locked(path.with_suffix(".lock")):
            if not path.exists():
                logger.info(f"socat: downloading {ARCHIVE_URL}")
                partial = path.with_name(path.name + ".unverified")
                if (
                    download_one(ARCHIVE_URL, partial, retries=5, backoff=10.0, overwrite=True)
                    is None
                ):
                    raise RuntimeError(f"socat: could not download {ARCHIVE_URL}")
                if not _size_ok(partial):
                    size = partial.stat().st_size
                    partial.unlink()
                    raise RuntimeError(f"socat: {ARCHIVE} is {size} bytes, not {ARCHIVE_SIZE}")
                partial.rename(path)
        return path

    def cruises(self) -> pd.DataFrame:
        """The data-set table, parsing the release first if needed."""
        build_cache(self.archive(), self.cache_dir)
        return pd.read_parquet(self.cache_dir / "cruises.parquet")

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The parsed release, or :data:`EMPTY_SOURCE` for a year without rows."""
        self.cruises()
        if naive_utc(it).year not in cached_years(self.cache_dir):
            return [EMPTY_SOURCE]
        return [str(self.cache_dir)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The year's rows, ordered by time, then data set, on ``row``."""
        year = naive_utc(it).year
        if input_files == [EMPTY_SOURCE]:
            rows = pd.DataFrame(columns=["time"])
        else:
            rows = year_table(pathlib.Path(input_files[0]), year)
        ds = xr.Dataset({name: ("row", rows[name].to_numpy()) for name in rows.columns})
        ds.attrs["socat_year"] = f"{year}"
        logger.info(f"{self.name}: {len(rows)} measurement(s) in {year}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the year's rows and day index (and the data-set table on the first write).

        Returns:
            True if rows were written; False for a year without any.
        """
        year = processed.attrs["socat_year"]
        if processed.sizes.get("row", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, year, label=self.name)
                logger.info(f"{self.name}: {year} has no measurements; recorded as empty")
            return False
        has_cruises, start = _stored(repo)
        rows = processed.to_dataframe().reset_index(drop=True)
        cruises = None if has_cruises else self.cruises()
        return multidim.append_partition(
            repo, to_dataset(rows, start, cruises), year, label=self.name
        )


def open_socat(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Measurements between two times, with their data sets' attributes, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only measurements inside ``(west, south, east, north)``, degrees, with
            longitudes in -180..180 or 0..360 (a west greater than east crosses 180).
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, position, the measured variables and
        flags, and the data set's ``expocode``, ``platform_name`` and ``qc_flag``, ordered
        by time.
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
    obs = store[list(OBSERVATION_COLUMNS)]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times_ = obs["time"].values
    keep = (times_ >= np.datetime64(start, "ns")) & (times_ < np.datetime64(end, "ns"))
    if bbox is not None:
        keep &= in_bbox(obs["longitude"].values, obs["latitude"].values, bbox)
    obs = obs.isel(observation=np.flatnonzero(keep))
    cruises = store[["expocode", "platform_name", "qc_flag"]].load()
    attrs = cruises.isel(cruise=obs["cruise_index"].values.astype("int64")).rename(
        cruise="observation"
    )
    out = xr.merge([obs.drop_vars("cruise_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


def in_bbox(
    lon: np.ndarray, lat: np.ndarray, bbox: tuple[float, float, float, float]
) -> np.ndarray:
    """Which points are inside ``(west, south, east, north)``, whatever the longitude range.

    Longitudes, of the points and the box, are compared in -180..180; a box whose west is
    greater than its east crosses the antimeridian.
    """
    west, south, east, north = bbox

    def wrap(x):
        x = np.asarray(x, dtype="float64")
        return np.where(x > 180.0, x - 360.0, x)

    lon, west, east = wrap(lon), float(wrap(west)), float(wrap(east))
    across = (lon >= west) | (lon <= east) if west > east else (lon >= west) & (lon <= east)
    return across & (lat >= south) & (lat <= north)


__all__ = [
    "ARCHIVE_URL",
    "FIRST_YEAR",
    "LAST_YEAR",
    "STORE_PREFIX",
    "SocatProvider",
    "build_cache",
    "float32_if_exact",
    "in_bbox",
    "open_socat",
    "parse_cruises",
    "parse_notes",
    "read_header",
    "times",
    "to_dataset",
    "year_table",
]

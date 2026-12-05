"""GLODAPv2.2023 bottle data, copied from the merged master file into one store.

GLODAP (the Global Ocean Data Analysis Project, https://glodap.info) is a synthesis of
interior-ocean bottle measurements from research cruises (1,108 cruises, 1972-2021, in
version 2.2023): temperature, salinity, oxygen, nutrients, DIC (``tco2``), alkalinity
(``talk``), fCO2, pH, CFCs, SF6, carbon/oxygen/hydrogen/helium isotopes, noble gases,
organic carbon and nitrogen and chlorophyll. Salinity, oxygen, nutrients, DIC,
alkalinity, pH, the CFCs, CCl4 and SF6 were adjusted for biases between cruises by
secondary quality control. The merged master file, :data:`ARCHIVE` (110 MB zipped, 895 MB
unzipped), is one CSV with 1.4 million rows, one per bottle sample, and 109 columns, each
named with a ``G2`` prefix. Missing values are ``-9999``.

Columns come in families: a value (``oxygen``), its WOCE flag (``oxygenf``: 0
interpolated or calculated, 2 acceptable, 9 no value), for the adjusted variables a
secondary-QC flag (``oxygenqc``: 1 if the cruise's data passed secondary QC, 0 if not)
and, for some isotopes and gases, a counting error (``c14err``). They are stored under
the name without ``G2``, with the suffixes spelled out: ``oxygen``, ``oxygen_flag``,
``oxygen_qc``, ``c14_error``.

The file is downloaded once, its md5 checked, and parsed once into a parquet cache with one
directory per year, from which each year is written.

Values are written in full precision: the file prints many of them with 13 to 16 decimals
(values recomputed in double precision), so they stay float64 unless a year's values all
fit a narrower float exactly. Flags are int8. ``cast``, ``bottle`` and the secondary-QC
flags have missing values, kept as ``-9999`` and declared as their ``_FillValue``.
Longitude is kept as published: mostly -180 to 180, with a few cruises in 0 to 360.

Layout. Flat rows rather than profiles. Each row keeps its own header (time, position,
bottom depth), because the station headers in the file are not constant within a cast:
within a ``(cruise, station, cast)`` group, time differs in about 11% of groups and
position in about 1%, and 546 samples have no cast number. A profile/level layout would
have to pick one header per profile and lose the others, or make "profile" mean something
other than a cast. Rows within a day are ordered by cruise, station, cast, then pressure, so
a cast's samples are contiguous and group back into a profile by
``(cruise_index, station, cast)``. Like
:mod:`~planetary_datasets.providers.observations.openaq`, the store has three dimensions:

* ``observation``: one row per bottle sample: ``time``, ``time_flag``, ``cruise_index``
  (row on ``cruise``), ``station``, ``cast``, ``bottle``, ``region``, position, depths,
  pressure and every measured or derived variable with its flags.
* ``cruise``: one row per cruise, written with the first year: GLODAP ``cruise_number``,
  ``expocode`` and the ``doi`` of the cruise's original data.
* ``day``: one row per day written: ``day_date``, ``day_start`` (first row on
  ``observation``) and ``day_count``. :func:`open_glodap` reads only the days asked for.

Licence: CC BY 4.0. Cite Lauvset et al. (2024), doi:10.5194/essd-16-2047-2024, and the
data product, doi:10.25921/zyrq-ht66 (NCEI accession 0283442).
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import io
import os
import pathlib
import zipfile
from typing import Dict, Iterator, List, Tuple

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

VERSION = "v2.2023"
ARCHIVE = "GLODAPv2.2023_Merged_Master_File.csv.zip"
ARCHIVE_URL = f"https://glodap.info/glodap_files/{VERSION}/{ARCHIVE}"
ARCHIVE_MD5 = "01e49e89cc37e1d87d59cc1aa81eb08d"
PRODUCT_DOI = "10.25921/zyrq-ht66"
PAPER_DOI = "10.5194/essd-16-2047-2024"
STORE_PREFIX = "bkr/obs/glodap.icechunk"
FIRST_YEAR = 1972
LAST_YEAR = 2021
MISSING = -9999
#: :meth:`GlodapProvider.fetch`'s input for a year without samples.
EMPTY_SOURCE = "empty:"
#: Rows parsed at a time while building the cache.
CHUNK_ROWS = 250_000

#: Columns describing the cruise, kept on ``cruise``.
CRUISE_COLUMNS = {"G2cruise": "cruise_number", "G2expocode": "expocode", "G2doi": "doi"}
TIME_COLUMNS = ("G2year", "G2month", "G2day", "G2hour", "G2minute")
#: Integer identifiers on ``observation``, and their dtypes; ``-9999`` where missing.
ID_COLUMNS = {
    "G2station": ("station", "float64"),
    "G2region": ("region", "uint8"),
    "G2cast": ("cast", "int16"),
    "G2bottle": ("bottle", "int32"),
}
#: Identifiers that can be missing, stored with ``_FillValue`` -9999.
FILLED = ("cast", "bottle")
#: Every column of the file, in order.
COLUMNS = (
    "G2expocode",
    "G2cruise",
    "G2station",
    "G2region",
    "G2cast",
    *TIME_COLUMNS,
    "G2latitude",
    "G2longitude",
    "G2bottomdepth",
    "G2maxsampdepth",
    "G2bottle",
    "G2pressure",
    "G2depth",
    "G2temperature",
    "G2theta",
    "G2salinity",
    "G2salinityf",
    "G2salinityqc",
    "G2sigma0",
    "G2sigma1",
    "G2sigma2",
    "G2sigma3",
    "G2sigma4",
    "G2gamma",
    "G2oxygen",
    "G2oxygenf",
    "G2oxygenqc",
    "G2aou",
    "G2aouf",
    "G2nitrate",
    "G2nitratef",
    "G2nitrateqc",
    "G2nitrite",
    "G2nitritef",
    "G2silicate",
    "G2silicatef",
    "G2silicateqc",
    "G2phosphate",
    "G2phosphatef",
    "G2phosphateqc",
    "G2tco2",
    "G2tco2f",
    "G2tco2qc",
    "G2talk",
    "G2talkf",
    "G2talkqc",
    "G2fco2",
    "G2fco2f",
    "G2fco2temp",
    "G2phts25p0",
    "G2phts25p0f",
    "G2phtsinsitutp",
    "G2phtsinsitutpf",
    "G2phtsqc",
    "G2cfc11",
    "G2pcfc11",
    "G2cfc11f",
    "G2cfc11qc",
    "G2cfc12",
    "G2pcfc12",
    "G2cfc12f",
    "G2cfc12qc",
    "G2cfc113",
    "G2pcfc113",
    "G2cfc113f",
    "G2cfc113qc",
    "G2ccl4",
    "G2pccl4",
    "G2ccl4f",
    "G2ccl4qc",
    "G2sf6",
    "G2psf6",
    "G2sf6f",
    "G2sf6qc",
    "G2c13",
    "G2c13f",
    "G2c13qc",
    "G2c14",
    "G2c14f",
    "G2c14err",
    "G2h3",
    "G2h3f",
    "G2h3err",
    "G2he3",
    "G2he3f",
    "G2he3err",
    "G2he",
    "G2hef",
    "G2heerr",
    "G2neon",
    "G2neonf",
    "G2neonerr",
    "G2o18",
    "G2o18f",
    "G2toc",
    "G2tocf",
    "G2doc",
    "G2docf",
    "G2don",
    "G2donf",
    "G2tdn",
    "G2tdnf",
    "G2chla",
    "G2chlaf",
    "G2doi",
)


def stored_name(column: str) -> str:
    """The name a file column is stored under: ``G2oxygenf`` is ``oxygen_flag``."""
    name = column[2:] if column.startswith("G2") else column
    bases = {c[2:] for c in COLUMNS}
    if name.endswith("qc"):
        return f"{name[:-2]}_qc"
    if name.endswith("err"):
        return f"{name[:-3]}_error"
    if name.endswith("f") and name[:-1] in bases:
        return f"{name[:-1]}_flag"
    return name


_SKIP = {*CRUISE_COLUMNS, *TIME_COLUMNS, *ID_COLUMNS}
#: File columns stored as WOCE flags (int8) and as secondary-QC flags (int8, filled).
FLAG_COLUMNS = {c: stored_name(c) for c in COLUMNS if stored_name(c).endswith("_flag")}
QC_COLUMNS = {c: stored_name(c) for c in COLUMNS if stored_name(c).endswith("_qc")}
#: File columns stored as float64 values, NaN where missing.
VALUE_COLUMNS = {
    c: stored_name(c)
    for c in COLUMNS
    if c not in _SKIP and c not in FLAG_COLUMNS and c not in QC_COLUMNS
}
OBSERVATION_COLUMNS = (
    "time",
    "time_flag",
    "cruise_index",
    *(name for name, _ in ID_COLUMNS.values()),
    *VALUE_COLUMNS.values(),
    *FLAG_COLUMNS.values(),
    *QC_COLUMNS.values(),
)

UNITS = {
    "latitude": "degrees_north",
    "longitude": "degrees_east",
    "bottomdepth": "m",
    "maxsampdepth": "m",
    "pressure": "dbar",
    "depth": "m",
    "temperature": "degC",
    "theta": "degC",
    "salinity": "1",
    "sigma0": "kg m-3",
    "sigma1": "kg m-3",
    "sigma2": "kg m-3",
    "sigma3": "kg m-3",
    "sigma4": "kg m-3",
    "gamma": "kg m-3",
    "oxygen": "umol kg-1",
    "aou": "umol kg-1",
    "nitrate": "umol kg-1",
    "nitrite": "umol kg-1",
    "silicate": "umol kg-1",
    "phosphate": "umol kg-1",
    "tco2": "umol kg-1",
    "talk": "umol kg-1",
    "fco2": "uatm",
    "fco2temp": "degC",
    "phts25p0": "1",
    "phtsinsitutp": "1",
    "cfc11": "pmol kg-1",
    "pcfc11": "ppt",
    "cfc12": "pmol kg-1",
    "pcfc12": "ppt",
    "cfc113": "pmol kg-1",
    "pcfc113": "ppt",
    "ccl4": "pmol kg-1",
    "pccl4": "ppt",
    "sf6": "fmol kg-1",
    "psf6": "ppt",
    "c13": "permil",
    "c14": "permil",
    "c14_error": "permil",
    "h3": "TU",
    "h3_error": "TU",
    "he3": "%",
    "he3_error": "%",
    "he": "nmol kg-1",
    "he_error": "%",
    "neon": "nmol kg-1",
    "neon_error": "nmol kg-1",
    "o18": "permil",
    "toc": "umol L-1",
    "doc": "umol L-1",
    "don": "umol L-1",
    "tdn": "umol L-1",
    "chla": "ug L-1",
}

LONG_NAMES = {
    "time": "sampling time, UTC (see time_flag)",
    "time_flag": "0: hour and minute given; 1: minute missing, time on the hour; "
    "2: hour missing, time at 00:00 of the day",
    "cruise_index": "row of this sample's cruise on the cruise dimension",
    "station": "station number within the cruise",
    "cast": "cast number at the station",
    "bottle": "bottle number in the cast",
    "region": "GLODAP region code (1 Atlantic, 4 Arctic, 8 Pacific, 16 Indian)",
    "latitude": "station latitude",
    "longitude": "station longitude, mostly -180..180 (some cruises 0..360)",
    "bottomdepth": "bottom depth at the station",
    "maxsampdepth": "maximum sampling depth of the station",
    "pressure": "sampling pressure",
    "depth": "sampling depth",
    "temperature": "in-situ temperature (ITS-90)",
    "theta": "potential temperature",
    "salinity": "practical salinity (PSS-78), adjusted",
    "sigma0": "potential density anomaly, referenced to 0 dbar",
    "sigma1": "potential density anomaly, referenced to 1000 dbar",
    "sigma2": "potential density anomaly, referenced to 2000 dbar",
    "sigma3": "potential density anomaly, referenced to 3000 dbar",
    "sigma4": "potential density anomaly, referenced to 4000 dbar",
    "gamma": "neutral density",
    "oxygen": "dissolved oxygen, adjusted",
    "aou": "apparent oxygen utilisation",
    "nitrate": "nitrate, adjusted",
    "nitrite": "nitrite",
    "silicate": "silicate, adjusted",
    "phosphate": "phosphate, adjusted",
    "tco2": "dissolved inorganic carbon (TCO2), adjusted",
    "talk": "total alkalinity, adjusted",
    "fco2": "fCO2 at fco2temp",
    "fco2temp": "temperature of the fco2 measurement",
    "phts25p0": "pH on the total scale at 25 degC and 0 dbar, adjusted",
    "phtsinsitutp": "pH on the total scale at in-situ temperature and pressure, adjusted",
    "cfc11": "CFC-11, adjusted",
    "pcfc11": "CFC-11 partial pressure",
    "cfc12": "CFC-12, adjusted",
    "pcfc12": "CFC-12 partial pressure",
    "cfc113": "CFC-113, adjusted",
    "pcfc113": "CFC-113 partial pressure",
    "ccl4": "CCl4, adjusted",
    "pccl4": "CCl4 partial pressure",
    "sf6": "SF6, adjusted",
    "psf6": "SF6 partial pressure",
    "c13": "delta 13C of DIC",
    "c14": "Delta 14C of DIC",
    "h3": "tritium",
    "he3": "delta 3He",
    "he": "helium",
    "neon": "neon",
    "o18": "delta 18O of water",
    "toc": "total organic carbon",
    "doc": "dissolved organic carbon",
    "don": "dissolved organic nitrogen",
    "tdn": "total dissolved nitrogen",
    "chla": "chlorophyll a",
    "cruise_number": "GLODAP cruise number",
    "expocode": "cruise expocode",
    "doi": "DOI of the cruise's original data",
    "day_date": "UTC day of this day's rows",
    "day_start": "first row of this day on the observation dimension",
    "day_count": "rows of this day on the observation dimension",
}

STORE_ATTRS = {
    "title": f"GLODAP{VERSION}: Global Ocean Data Analysis Project, merged bottle data",
    "source": f"{ARCHIVE_URL} (NCEI accession 0283442)",
    "references": f"https://doi.org/{PAPER_DOI}; https://doi.org/{PRODUCT_DOI}",
    "license": (
        "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). Cite Lauvset et al. "
        f"(2024), doi:{PAPER_DOI}, and the product, doi:{PRODUCT_DOI}."
    ),
}


def describe(name: str) -> Dict[str, object]:
    """The attributes a stored variable is written with."""
    attrs: Dict[str, object] = {}
    if name.endswith("_flag") and name != "time_flag":
        base = name[: -len("_flag")]
        attrs["long_name"] = f"WOCE flag of {base}"
        attrs["flag_values"] = "0 2 9"
        attrs["flag_meanings"] = "interpolated_or_calculated acceptable no_value"
    elif name.endswith("_qc"):
        base = name[: -len("_qc")]
        attrs["long_name"] = f"GLODAP secondary QC flag of {base} for the cruise"
        attrs["flag_values"] = "0 1"
        attrs["flag_meanings"] = "not_passed_or_not_assessed passed"
    elif name.endswith("_error"):
        attrs["long_name"] = f"counting error of {name[: -len('_error')]}"
    if name in LONG_NAMES:
        attrs["long_name"] = LONG_NAMES[name]
    if name in UNITS:
        attrs["units"] = UNITS[name]
    return attrs


def times(frame: pd.DataFrame) -> Tuple[np.ndarray, np.ndarray]:
    """Sampling times and their :data:`LONG_NAMES` ``time_flag``.

    A missing minute puts the time on the hour; a missing hour at the start of the day.
    """
    hour = frame["G2hour"].to_numpy("int64")
    minute = frame["G2minute"].to_numpy("int64")
    no_hour = hour == MISSING
    no_minute = minute == MISSING
    flag = np.where(no_hour, 2, np.where(no_minute, 1, 0)).astype("uint8")
    hour = np.where(no_hour, 0, hour)
    minute = np.where(no_hour | no_minute, 0, minute)
    year = frame["G2year"].to_numpy("int64")
    month = frame["G2month"].to_numpy("int64")
    months = ((year - 1970) * 12 + month - 1).astype("datetime64[M]")
    days = months.astype("datetime64[D]") + (frame["G2day"].to_numpy("int64") - 1).astype(
        "timedelta64[D]"
    )
    nanos = hour * 3_600_000_000_000 + minute * 60_000_000_000
    return days.astype("datetime64[ns]") + nanos.astype("timedelta64[ns]"), flag


def read_chunks(source: pathlib.Path) -> Iterator[pd.DataFrame]:
    """The file's rows, :data:`CHUNK_ROWS` at a time, from the zip or a bare CSV.

    Raises:
        ValueError: The file's columns are not :data:`COLUMNS`.
    """
    dtypes = {c: "float64" for c in COLUMNS}
    dtypes.update({"G2expocode": str, "G2doi": str})
    with contextlib.ExitStack() as stack:
        source = pathlib.Path(source)
        if zipfile.is_zipfile(source):
            archive = stack.enter_context(zipfile.ZipFile(source))
            members = [i for i in archive.infolist() if i.filename.endswith(".csv")]
            if len(members) != 1:
                raise ValueError(f"glodap: expected one .csv in {source}, found {len(members)}")
            handle = stack.enter_context(archive.open(members[0]))
        else:
            handle = stack.enter_context(open(source, "rb"))
        text = stack.enter_context(io.TextIOWrapper(handle, encoding="utf-8"))
        header = text.readline().strip().split(",")
        if tuple(header) != COLUMNS:
            raise ValueError(f"glodap: unexpected columns {header}")
        yield from pd.read_csv(
            text,
            header=None,
            names=list(COLUMNS),
            dtype=dtypes,
            keep_default_na=False,
            chunksize=CHUNK_ROWS,
            engine="c",
        )


def rows_of(chunk: pd.DataFrame) -> pd.DataFrame:
    """A chunk in the cached layout: stored names, ``-9999`` as NaN for values.

    The cruise columns are kept (as ``cruise_number``, ``expocode`` and ``doi``) for the
    cruise table, and dropped from the store's rows by :func:`to_dataset`.

    Raises:
        ValueError: A WOCE flag is missing.
    """
    time, flag = times(chunk)
    out = {"time": time, "time_flag": flag}
    for column, name in CRUISE_COLUMNS.items():
        values = chunk[column]
        out[name] = values.to_numpy("int32") if name == "cruise_number" else values.to_numpy(str)
    for column, (name, dtype) in ID_COLUMNS.items():
        values = chunk[column].to_numpy("float64")
        if name == "station":
            values = np.where(values == MISSING, np.nan, values)
        out[name] = values.astype(dtype)
    for column, name in VALUE_COLUMNS.items():
        values = chunk[column].to_numpy("float64")
        out[name] = np.where(values == MISSING, np.nan, values)
    for column, name in FLAG_COLUMNS.items():
        values = chunk[column].to_numpy("float64")
        if (values == MISSING).any():
            raise ValueError(f"glodap: {column} has missing flags")
        out[name] = values.astype("int8")
    for column, name in QC_COLUMNS.items():
        out[name] = chunk[column].to_numpy("float64").astype("int16")
    return pd.DataFrame(out)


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
    :func:`rows_of` gives them, with ``cruise_index``) and ``cruises.parquet`` (the
    cruise table, row ``i`` for ``cruise_index`` ``i``). ``cruises.parquet`` is written
    last, so its presence means the cache is complete; a partial cache is rebuilt.
    """
    done = cache_dir / "cruises.parquet"
    with _locked(cache_dir.with_suffix(".lock")):
        if done.exists():
            return
        rows_dir = cache_dir / "rows"
        for stale in sorted(rows_dir.glob("*/*.parquet")):
            stale.unlink()
        logger.info(f"glodap: parsing {source} into {cache_dir}")
        parts = []
        for n, chunk in enumerate(read_chunks(source)):
            rows = rows_of(chunk)
            path = rows_dir / "all" / f"{n:05d}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            rows.to_parquet(path, index=False, compression="zstd")
            parts.append(path)
        # The cruise table needs every row first: number it, then split by year.
        cruise_keys = list(CRUISE_COLUMNS.values())
        keys = pd.concat([pd.read_parquet(p, columns=cruise_keys) for p in parts])
        cruises = (
            keys.drop_duplicates().sort_values(cruise_keys, kind="stable").reset_index(drop=True)
        )
        index = pd.MultiIndex.from_frame(cruises)
        written = 0
        for n, path in enumerate(parts):
            rows = pd.read_parquet(path)
            rows.insert(
                2, "cruise_index", index.get_indexer(pd.MultiIndex.from_frame(rows[cruise_keys]))
            )
            rows = rows.drop(columns=cruise_keys)
            rows["cruise_index"] = rows["cruise_index"].astype("int32")
            years = rows["time"].dt.year.to_numpy()
            for year in np.unique(years):
                part = rows_dir / f"{year}" / f"{n:05d}.parquet"
                part.parent.mkdir(parents=True, exist_ok=True)
                table = pa.Table.from_pandas(rows[years == year], preserve_index=False)
                pq.write_table(table, part, compression="zstd")
            path.unlink()
            written += len(rows)
        (rows_dir / "all").rmdir()
        cruises.to_parquet(done.with_suffix(".tmp"), index=False)
        done.with_suffix(".tmp").rename(done)
        logger.info(f"glodap: cached {written} samples of {len(cruises)} cruises")


def cached_years(cache_dir: pathlib.Path) -> List[int]:
    """The years the cache holds rows for."""
    if not (cache_dir / "rows").exists():
        return []
    return sorted(int(p.name) for p in (cache_dir / "rows").iterdir() if p.name.isdigit())


#: Order of a year's rows: by day, then cast, then down the cast.
SORT_KEYS = ("day", "cruise_index", "station", "cast", "pressure", "depth", "bottle", "time")


def year_table(cache_dir: pathlib.Path, year: int) -> pd.DataFrame:
    """Every cached row of ``year``, in :data:`SORT_KEYS` order."""
    path = cache_dir / "rows" / f"{year}"
    if not path.exists():
        return pd.DataFrame(columns=list(OBSERVATION_COLUMNS))
    frame = pads.dataset(path, format="parquet").to_table().to_pandas()
    frame["day"] = frame["time"].dt.floor("D")
    frame = frame.sort_values(list(SORT_KEYS), kind="stable", na_position="last")
    return frame.drop(columns="day").reset_index(drop=True)


def cruise_dataset(cruises: pd.DataFrame) -> xr.Dataset:
    """The cruise table as variables on ``cruise``."""
    return xr.Dataset(
        {
            "cruise_number": ("cruise", cruises["cruise_number"].to_numpy("int32")),
            "expocode": ("cruise", cruises["expocode"].astype(str).to_numpy(dtype=str)),
            "doi": ("cruise", cruises["doi"].astype(str).to_numpy(dtype=str)),
        }
    )


def to_dataset(rows: pd.DataFrame, start: int, cruises: pd.DataFrame | None) -> xr.Dataset:
    """A year's rows in the store's layout.

    Args:
        rows: From :func:`year_table`.
        start: The store's length on ``observation``, where the rows will begin.
        cruises: The cruise table, for the store's first write; None after.

    Returns:
        Variables on ``observation``, on ``day`` (one row per day with rows) and, with
        ``cruises``, on ``cruise``.
    """
    obs = "observation"
    days = rows["time"].dt.floor("D").to_numpy("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    data = {
        "time": (obs, rows["time"].to_numpy("datetime64[ns]")),
        "time_flag": (obs, rows["time_flag"].to_numpy("uint8")),
        "cruise_index": (obs, rows["cruise_index"].to_numpy("int32")),
    }
    for name, dtype in ID_COLUMNS.values():
        data[name] = (obs, rows[name].to_numpy(dtype))
    for name in VALUE_COLUMNS.values():
        data[name] = (obs, rows[name].to_numpy("float64"))
    for name in FLAG_COLUMNS.values():
        data[name] = (obs, rows[name].to_numpy("int8"))
    for name in QC_COLUMNS.values():
        data[name] = (obs, rows[name].to_numpy("int16"))
    data["day_date"] = ("day", day_dates)
    data["day_start"] = ("day", (start + day_first).astype("int64"))
    data["day_count"] = ("day", day_counts.astype("int64"))
    ds = xr.Dataset(data)
    if cruises is not None:
        ds = ds.merge(cruise_dataset(cruises))
        ds.attrs.update(STORE_ATTRS)
    for name in ds.variables:
        ds[name].attrs.update(describe(name))
        if name in FILLED or name in QC_COLUMNS.values():
            ds[name].attrs["_FillValue"] = MISSING
    return ds


def _stored(repo: icechunk.Repository) -> Tuple[bool, int]:
    """Whether the store has its cruise table, and its length on ``observation``."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return False, 0
    if "expocode" not in group:
        return False, 0
    return True, int(group["time"].shape[0])


def _md5(path: pathlib.Path) -> str:
    digest = hashlib.md5(usedforsecurity=False)  # noqa: S324 - the checksum of a known release
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(2**24), b""):
            digest.update(block)
    return digest.hexdigest()


class GlodapProvider(BaseProvider):
    """One calendar year of GLODAP samples into ``bkr/obs/glodap.icechunk``.

    Args:
        config: The configuration; defaults to the process-wide one.
        source: A GLODAP merged master file (``.csv.zip`` or ``.csv``) to read instead of
            downloading :data:`ARCHIVE`.
    """

    name = "glodap"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(self, config=None, source: str | os.PathLike | None = None):
        """A provider reading ``source``, or the release from glodap.info."""
        super().__init__(config=config)
        self.source = pathlib.Path(source) if source is not None else None

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where the parsed file is kept."""
        tag = (
            VERSION
            if self.source is None
            else hashlib.sha1(  # noqa: S324 - a cache key
                str(self.source.resolve()).encode()
            ).hexdigest()[:12]
        )
        return self.config.data_dir / "glodap" / f"cache-{tag}"

    def archive(self) -> pathlib.Path:
        """The file: :attr:`source`, or :data:`ARCHIVE`, downloaded and checked once."""
        if self.source is not None:
            return self.source
        path = self.config.data_dir / "glodap" / VERSION / ARCHIVE
        with _locked(path.with_suffix(".lock")):
            if not path.exists():
                logger.info(f"glodap: downloading {ARCHIVE_URL}")
                partial = path.with_name(path.name + ".unverified")
                if (
                    download_one(ARCHIVE_URL, partial, retries=5, backoff=10.0, overwrite=True)
                    is None
                ):
                    raise RuntimeError(f"glodap: could not download {ARCHIVE_URL}")
                digest = _md5(partial)
                if digest != ARCHIVE_MD5:
                    partial.unlink()
                    raise RuntimeError(f"glodap: {ARCHIVE} has md5 {digest}, not {ARCHIVE_MD5}")
                partial.rename(path)
        return path

    def cruises(self) -> pd.DataFrame:
        """The cruise table, parsing the file first if needed."""
        build_cache(self.archive(), self.cache_dir)
        return pd.read_parquet(self.cache_dir / "cruises.parquet")

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The parsed file, or :data:`EMPTY_SOURCE` for a year without samples."""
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
        """The year's rows, in :data:`SORT_KEYS` order, on ``row``."""
        year = naive_utc(it).year
        if input_files == [EMPTY_SOURCE]:
            rows = pd.DataFrame(columns=["time"])
        else:
            rows = year_table(pathlib.Path(input_files[0]), year)
        ds = xr.Dataset({name: ("row", rows[name].to_numpy()) for name in rows.columns})
        ds.attrs["glodap_year"] = f"{year}"
        logger.info(f"{self.name}: {len(rows)} sample(s) in {year}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the year's rows and day index (and the cruise table on the first write).

        Returns:
            True if rows were written; False for a year without any.
        """
        year = processed.attrs["glodap_year"]
        if processed.sizes.get("row", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, year, label=self.name)
                logger.info(f"{self.name}: {year} has no samples; recorded as empty")
            return False
        has_cruises, start = _stored(repo)
        rows = processed.to_dataframe().reset_index(drop=True)
        cruises = None if has_cruises else self.cruises()
        return multidim.append_partition(
            repo, to_dataset(rows, start, cruises), year, label=self.name
        )


def open_glodap(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    variables: List[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Samples between two times, with their cruise's expocode, as one table.

    Only the days that hold such times are read, through the ``day`` index. Rows keep the
    store's order (by day, then cast, then down the cast), so profiles stay contiguous.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only samples inside ``(west, south, east, north)``, degrees, with
            longitudes in -180..180 or 0..360 (a west greater than east crosses 180).
        variables: Observation variables to read besides time, position and identifiers;
            all of them by default.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation``.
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
    base = ["time", "time_flag", "cruise_index", "station", "cast", "bottle", "region"]
    base += ["latitude", "longitude", "pressure", "depth"]
    names = list(OBSERVATION_COLUMNS) if variables is None else [*base, *variables]
    names = list(dict.fromkeys(names))
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    stamps = obs["time"].values
    keep = (stamps >= np.datetime64(start, "ns")) & (stamps < np.datetime64(end, "ns"))
    if bbox is not None:
        keep &= in_bbox(obs["longitude"].values, obs["latitude"].values, bbox)
    obs = obs.isel(observation=np.flatnonzero(keep))
    cruises = store[["expocode", "cruise_number"]].load()
    attrs = cruises.isel(cruise=obs["cruise_index"].values.astype("int64")).rename(
        cruise="observation"
    )
    return xr.merge([obs, attrs], combine_attrs="override")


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
    "GlodapProvider",
    "LAST_YEAR",
    "STORE_PREFIX",
    "build_cache",
    "in_bbox",
    "open_glodap",
    "read_chunks",
    "rows_of",
    "stored_name",
    "times",
    "to_dataset",
    "year_table",
]

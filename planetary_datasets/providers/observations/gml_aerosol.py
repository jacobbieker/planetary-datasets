"""NOAA GML in-situ aerosol network: hourly scattering, absorption and particle counts.

NOAA's Global Monitoring Laboratory (GML) Aerosols Group runs nephelometers, filter
absorption photometers (PSAP, CLAP) and condensation particle counters at its baseline
and regional stations. The quality-assured (EBAS level 2) hourly averages are published
under https://gml.noaa.gov/aftp/data/aer/ as one EBAS NASA-Ames file per station, year,
instrument and size cut::

    <station>/<YYYY>/<EBAS station>.<YYYY>0101000000.<revision>.<instrument type>.
        <component>.<matrix>.1y.1h.<lab>_<instrument>.<method>.lev2.nas

e.g. ``brw/2024/US0008R.20240101000000.20260111053601.nephelometer..pm10.1y.1h.
US06L_TSI_3563_BRW.US06L_scat_coef.lev2.nas``. Records start in 1975 (Mauna Loa, Samoa,
South Pole), 1976 (Barrow) and later at Bondville, Trinidad Head, Summit and Boulder
(``bos``). A year's files appear once that year has been quality-assured, some months
into the next, one station at a time; GML sometimes regenerates a range of years (the
``<revision>`` stamp changes, nothing else in the name does).

Each file's timestamps are the start of the hour (UTC); values are at STP (0 °C,
1013.25 hPa), already corrected and screened by the station mentor. Every file carries a
``numflag`` column of EBAS flags (``0.999`` = missing, ``0.110``, ...; up to three 3-digit
codes after the decimal point).

Layout. Like :mod:`~planetary_datasets.providers.observations.openaq` and GLOBES, the
store ``bkr/obs/gml_aerosol.icechunk`` is flat, with three growing dimensions:

* ``observation`` -- one row per file line (station, instrument, size cut, hour):
  ``time`` (start of the hour), ``end_time``, ``file_index`` (row on ``file``), one
  variable per measured column (``aerosol_light_scattering_coefficient_550nm``,
  ``..._550nm_percentile_15_87``, ``aerosol_absorption_coefficient_528nm``,
  ``particle_number_concentration``, ``temperature_instrument_internal``, ...; NaN where
  missing or where the instrument does not measure it) and ``flag_1``..``flag_3``, the
  EBAS flag codes of the row (0 for none). Rows with every value missing are dropped
  (the files pad every hour of the year). A size cut (``pm1``, ``pm10``, or ``aerosol``
  for the unswitched early records) is a different file, so a different row: select
  it through the file's ``matrix``.
* ``file`` -- one row per source file: the station directory and file name, the year,
  and the file's EBAS header (station codes and name, measurement position and height,
  matrix, instrument type/name/model/serial, method, inlet, humidity control, revision
  date, data licence, originator, ...).
* ``day`` -- ``day_date``, ``day_start`` and ``day_count``, so :func:`open_gml_aerosol`
  reads only the days asked for. Within one write the rows are ordered by time, then
  file; a station whose year arrives later is appended after, so the store is ordered by
  write, not strictly by time, and one day can have several ``day`` rows.

Wide rather than one row per value: a file's columns share their time and flag, and
keeping them on one row keeps the flag next to every value it qualifies. Variables are
created as they first appear (the MRI nephelometers of the 1970s measured at 850 nm too),
earlier rows reading as NaN.

Values are kept as published: float32 where that reprints every value at the decimals
the file publishes, float64 otherwise; the missing code becomes NaN.

Bookkeeping. A partition is a calendar year. The ``file`` table, committed with the
rows, is what has been written: a year is re-run whenever its listing has a file whose
identity (its name without the revision stamp) the table lacks, and only those files are
read, so a station published late is picked up by running its year again and a re-run
with nothing new is a no-op. A regenerated file (same identity, new revision) is logged
and not written again; take a regeneration by rebuilding the store, which is small
(~1 GB of text in, a few hundred MB out). Each write also adds ``<year>:<digest>`` to
the ledger (:data:`planetary_datasets.common.multidim.LEDGER_ATTR`).

Licence: public domain (US Government work; the newer files state CC0 1.0). Cite
Sheridan, Hageman and NOAA ESRL (2017), doi:10.7289/V55T3HJF, and acknowledge NOAA GML
Aerosols Group.
"""

from __future__ import annotations

import hashlib
import io
import pathlib
import re
import sys
import time
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Sequence

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_many, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = "https://gml.noaa.gov/aftp/data/aer"
STORE_PREFIX = "bkr/obs/gml_aerosol.icechunk"
#: Station directories with yearly level-2 files. ``aao`` (aircraft profiles), ``etc``,
#: ``doc`` and ``synchronize`` hold other things.
STATIONS = ("bnd", "bos", "brw", "mlo", "smo", "spo", "sum", "thd")
#: First year any station has files for.
FIRST_YEAR = 1975
#: Seconds a directory listing is reused for.
LISTING_TTL = 6 * 3600
#: Concurrent downloads from gml.noaa.gov.
WORKERS = 4
#: Flag codes kept per row; EBAS rows rarely carry more than two.
MAX_FLAGS = 3

FILE_RE = re.compile(r"\.nas(\.gz)?$")
HREF_RE = re.compile(r'href="([^"?/][^"]*)"')
#: A revision stamp: the third dot-separated field of a file name.
REVISION_RE = re.compile(r"^\d{14}$")

#: Units as published, in CF spelling.
UNITS = {"1/Mm": "Mm-1", "1/cm3": "cm-3", "K": "K", "hPa": "hPa", "%": "%"}

#: Header fields kept on ``file``, by the name stored. The measurement position falls
#: back to the station's when a file lacks it.
FILE_FIELDS = {
    "Station code": "station_code",
    "Station GAW-ID": "gaw_id",
    "Station WDCA-ID": "wdca_id",
    "Station name": "station_name",
    "Station land use": "land_use",
    "Station setting": "setting",
    "Measurement latitude": "latitude",
    "Measurement longitude": "longitude",
    "Measurement altitude": "altitude",
    "Measurement height": "measurement_height",
    "Matrix": "matrix",
    "Component": "component",
    "Laboratory code": "laboratory_code",
    "Instrument type": "instrument_type",
    "Instrument name": "instrument_name",
    "Instrument manufacturer": "instrument_manufacturer",
    "Instrument model": "instrument_model",
    "Instrument serial number": "instrument_serial_number",
    "Method ref": "method_ref",
    "Standard method": "standard_method",
    "Inlet type": "inlet_type",
    "Inlet description": "inlet_description",
    "Humidity/temperature control": "humidity_temperature_control",
    "Volume std. temperature": "volume_std_temperature",
    "Volume std. pressure": "volume_std_pressure",
    "Data level": "data_level",
    "Resolution code": "resolution_code",
    "Revision date": "revision_date",
    "Data license": "data_license",
    "Contains data from DOI": "doi",
    "Originator": "originator",
    "Comment": "comment",
}
FALLBACK_FIELDS = {
    "station_name": "Station GAW-Name",
    "latitude": "Station latitude",
    "longitude": "Station longitude",
    "altitude": "Station altitude",
}
NUMERIC_FIELDS = ("latitude", "longitude", "altitude", "measurement_height")
FILE_COLUMNS = ("station", "file_name", "year", *FILE_FIELDS.values())
#: The licence of a file that does not state one: GML data are a US Government work.
DEFAULT_LICENSE = "public domain (US Government work, NOAA GML)"

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "start of the averaging period (hour), UTC"},
    "end_time": {"long_name": "end of the averaging period, UTC"},
    "file_index": {"long_name": "row of this observation's source file on the file dimension"},
    "flag_1": {"long_name": "first EBAS flag code of the row (0: none; 999: missing)"},
    "flag_2": {"long_name": "second EBAS flag code of the row (0: none)"},
    "flag_3": {"long_name": "third EBAS flag code of the row (0: none)"},
    "station": {"long_name": "GML station code (directory name), e.g. brw, mlo"},
    "file_name": {"long_name": "source file name"},
    "year": {"long_name": "year the file covers"},
    "latitude": {"units": "degrees_north", "long_name": "measurement latitude"},
    "longitude": {"units": "degrees_east", "long_name": "measurement longitude"},
    "altitude": {"units": "m", "long_name": "measurement altitude above sea level"},
    "measurement_height": {"units": "m", "long_name": "inlet height above ground"},
    "matrix": {"long_name": "EBAS matrix: size cut (pm1, pm10) or aerosol (no cut)"},
    "revision_date": {"long_name": "when GML generated the file (YYYYMMDDhhmmss)"},
    "data_license": {"long_name": "licence the file states, or public domain"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

STORE_ATTRS = {
    "title": "NOAA GML in-situ aerosol network, hourly level-2 (EBAS) data",
    "source": f"{BASE_URL}/ (EBAS NASA-Ames files, level 2, 1 h)",
    "institution": "NOAA Global Monitoring Laboratory, Aerosols Group",
    "license": "Public domain (US Government work); recent files state CC0 1.0",
    "citation": (
        "Sheridan, P., Hageman, D. and NOAA ESRL (2017): Earth System Research Laboratory "
        "Long-Term Surface Aerosol Measurements, Version 1. NOAA NCEI. doi:10.7289/V55T3HJF. "
        "Acknowledge NOAA GML Aerosols Group."
    ),
    "comment": (
        "Values at STP (273.15 K, 1013.25 hPa), as published; missing codes as NaN. "
        "flag_1..flag_3 are the EBAS numflag codes. Open with "
        "planetary_datasets.providers.observations.gml_aerosol.open_gml_aerosol."
    ),
}


# ---------------------------------------------------------------------------- parsing


@dataclass
class EbasFile:
    """One parsed EBAS NASA-Ames file.

    Attributes:
        rows: ``time``, ``end_time``, one column per measured variable and the flags.
        attrs: Per variable: ``long_name`` (the published description) and ``units``.
        header: The ``Key: value`` lines of the header.
    """

    rows: pd.DataFrame
    attrs: Dict[str, Dict[str, str]] = field(default_factory=dict)
    header: Dict[str, str] = field(default_factory=dict)


def _snake(text: str) -> str:
    return "_".join(t for t in re.split(r"[^0-9A-Za-z]+", text.strip().lower()) if t)


def _number(text: str) -> str:
    """``450.0`` as ``450``, ``15.87`` as ``15_87``."""
    return f"{float(text):g}".replace(".", "_")


def variable_name(description: str) -> tuple[str, str | None]:
    """A variable name and its units for one EBAS column description.

    ``aerosol_light_scattering_coefficient, 1/Mm, Wavelength=550.0 nm,
    Statistics=percentile:15.87`` is ``aerosol_light_scattering_coefficient_550nm_
    percentile_15_87`` in ``Mm-1``. The arithmetic mean gets no suffix; a ``Location``
    (``instrument internal``) is appended to the name.
    """
    parts = [p.strip() for p in description.split(",")]
    name = _snake(parts[0])
    units = UNITS.get(parts[1], parts[1]) if len(parts) > 1 and "=" not in parts[1] else None
    pairs = dict(p.split("=", 1) for p in parts[1:] if "=" in p)
    if "Wavelength" in pairs:
        name += f"_{_number(pairs['Wavelength'].split()[0])}nm"
    if "Location" in pairs:
        name += f"_{_snake(pairs['Location'])}"
    statistic = pairs.get("Statistics", "arithmetic mean").strip()
    if statistic.startswith("percentile:"):
        name += f"_percentile_{_number(statistic.split(':', 1)[1])}"
    elif statistic != "arithmetic mean":
        name += f"_{_snake(statistic)}"
    return name, units


def _decimals(text: str) -> int:
    return len(text.split(".", 1)[1]) if "." in text else 0


def _float_column(values: np.ndarray, places: int) -> np.ndarray:
    """float32 when it reprints every value at ``places`` decimals, else float64."""
    narrow = values.astype("float32")
    with np.errstate(invalid="ignore", over="ignore"):
        exact = np.array_equal(
            np.round(narrow.astype("float64"), places), np.round(values, places), equal_nan=True
        )
    return narrow if exact else values


def decode_flags(texts: pd.Series) -> np.ndarray:
    """EBAS ``numflag`` strings as ``(rows, MAX_FLAGS)`` uint16 codes, 0 for none.

    ``0.110999000`` holds the codes 110 and 999. A row with more than :data:`MAX_FLAGS`
    codes keeps the first ones, with a warning.
    """
    codes, uniques = pd.factorize(texts.astype(str).str.strip(), use_na_sentinel=False)
    table = np.zeros((len(uniques), MAX_FLAGS), dtype="uint16")
    for i, text in enumerate(uniques):
        digits = text.split(".", 1)[1] if "." in text else ""
        digits += "0" * (-len(digits) % 3)
        found = [int(digits[j : j + 3]) for j in range(0, len(digits), 3)]
        found = [code for code in found if code]
        if len(found) > MAX_FLAGS:
            logger.warning(f"gml_aerosol: numflag {text} has {len(found)} codes; kept the first")
        table[i, : len(found[:MAX_FLAGS])] = found[:MAX_FLAGS]
    return table[codes] if len(texts) else np.zeros((0, MAX_FLAGS), "uint16")


def _header_number(text: str) -> float:
    match = re.match(r"\s*(-?\d+(?:\.\d*)?)", text or "")
    return float(match.group(1)) if match else float("nan")


def parse_file(text: str) -> EbasFile:
    """One EBAS NASA-Ames 1001 file as typed rows.

    Raises:
        ValueError: The text is not a NASA-Ames 1001 file, or has more than one flag
            column.
    """
    lines = text.splitlines()
    first = lines[0].split()
    nlhead, ffi = int(first[0]), int(first[1])
    if ffi != 1001:
        raise ValueError(f"NASA-Ames format {ffi}, expected 1001")
    year, month, day = (int(v) for v in lines[6].split()[:3])
    reference = np.datetime64(f"{year:04d}-{month:02d}-{day:02d}", "s")
    nv = int(lines[9].strip())
    scales = [float(v) for v in lines[10].split()]
    missing = lines[11].split()
    descriptions = lines[12 : 12 + nv]
    at = 12 + nv
    at += 1 + int(lines[at].strip())  # special comments
    comments = lines[at + 1 : at + 1 + int(lines[at].strip())]
    header = {}
    for line in comments[:-1]:  # the last is the row of column short names
        key, sep, value = line.partition(":")
        if sep and key.strip() and key.strip() not in header:
            header[key.strip()] = value.strip()

    flag_columns = [i for i, d in enumerate(descriptions) if d.strip().startswith("numflag")]
    if len(flag_columns) > 1:
        raise ValueError(f"{len(flag_columns)} flag columns; one expected")
    flag = flag_columns[0] + 1 if flag_columns else None
    body = "\n".join(line for line in lines[nlhead:] if line.strip())
    frame = pd.read_csv(
        io.StringIO(body),
        sep=r"\s+",
        header=None,
        names=range(nv + 1),
        dtype={flag: str} if flag is not None else None,
        float_precision="round_trip",
    )

    def seconds(values: np.ndarray) -> np.ndarray:
        offset = np.round(np.asarray(values, "float64") * 86400.0)
        out = reference + offset.astype("int64").astype("timedelta64[s]")
        return np.where(np.isnan(values), np.datetime64("NaT", "s"), out).astype("datetime64[ns]")

    out: Dict[str, np.ndarray] = {"time": seconds(frame[0].to_numpy("float64"))}
    attrs: Dict[str, Dict[str, str]] = {}
    measured: List[str] = []
    seen: Dict[str, int] = {}
    for i, description in enumerate(descriptions, start=1):
        if i == flag:
            continue
        values = frame[i].to_numpy("float64")
        values = np.where(
            np.isclose(values, float(missing[i - 1]), rtol=1e-12, atol=0), np.nan, values
        )
        if description.lower().startswith("end_time"):
            out["end_time"] = seconds(values)
            continue
        if scales[i - 1] != 1.0:
            values = values * scales[i - 1]
        name, units = variable_name(description)
        if name in seen:
            seen[name] += 1
            name = f"{name}_{seen[name]}"
        else:
            seen[name] = 1
        out[name] = _float_column(values, _decimals(missing[i - 1]))
        attrs[name] = {"long_name": description.strip(), "_FillValue": np.nan}
        if units:
            attrs[name]["units"] = units
        measured.append(name)
    flags = (
        decode_flags(frame[flag])
        if flag is not None
        else np.zeros((len(frame), MAX_FLAGS), "uint16")
    )
    for k in range(MAX_FLAGS):
        out[f"flag_{k + 1}"] = flags[:, k]
    if "end_time" not in out:
        out["end_time"] = np.full(len(frame), np.datetime64("NaT"), "datetime64[ns]")
    rows = pd.DataFrame(out)
    keep = ~rows[measured].isna().all(axis=1).to_numpy() if measured else np.zeros(len(rows), bool)
    keep &= ~pd.isna(rows["time"]).to_numpy()
    return EbasFile(rows=rows[keep].reset_index(drop=True), attrs=attrs, header=header)


def file_record(parsed: EbasFile, station: str, file_name: str, year: int) -> Dict[str, object]:
    """The ``file`` table row of one file."""
    record: Dict[str, object] = {"station": station, "file_name": file_name, "year": year}
    for key, name in FILE_FIELDS.items():
        value = parsed.header.get(key, "")
        if not value and name in FALLBACK_FIELDS:
            value = parsed.header.get(FALLBACK_FIELDS[name], "")
        # Values are CSV-quoted where they hold commas, inner quotes doubled.
        value = value.strip()
        if len(value) > 1 and value[0] == value[-1] == '"':
            value = value[1:-1].replace('""', '"')
        record[name] = value
    for name in NUMERIC_FIELDS:
        record[name] = _header_number(str(record[name]))
    record["data_license"] = record["data_license"] or DEFAULT_LICENSE
    return record


# ---------------------------------------------------------------------------- listing


def file_key(token: str) -> str:
    """A file's identity: ``<station>/<name>`` without the revision stamp."""
    station, _, name = token.partition("/")
    parts = name.split(".")
    if len(parts) > 3 and REVISION_RE.match(parts[2]):
        parts = parts[:2] + parts[3:]
    return f"{station}/{'.'.join(parts)}"


def _listing(url: str) -> List[str]:
    """The entries of a directory page; empty if it does not exist."""
    raw = read_bytes(url, retries=5, backoff=2.0, timeout=120)
    if raw is None:
        return []
    return [h for h in HREF_RE.findall(raw.decode("utf-8", "replace")) if not h.startswith("http")]


class ArchiveIndex:
    """Which files each station has for a year, listed from the server and cached."""

    def __init__(self, base_url: str = BASE_URL, stations: Sequence[str] = STATIONS):
        """An index of ``stations`` under ``base_url``, listed on first use."""
        self.base_url = base_url.rstrip("/")
        self.stations = tuple(stations)
        self._years: tuple[float, Dict[str, set]] | None = None
        self._files: Dict[int, tuple[float, List[str]]] = {}

    def station_years(self) -> Dict[str, set]:
        """The years each station has a directory for."""
        if self._years is None or time.monotonic() - self._years[0] > LISTING_TTL:
            years = {}
            for station in self.stations:
                entries = _listing(f"{self.base_url}/{station}/")
                years[station] = {int(e.strip("/")) for e in entries if re.fullmatch(r"\d{4}/", e)}
            self._years = (time.monotonic(), years)
        return self._years[1]

    def files(self, year: int) -> List[str]:
        """``<station>/<file name>`` of every level-2 file for ``year``."""
        cached = self._files.get(year)
        if cached is None or time.monotonic() - cached[0] > LISTING_TTL:
            tokens = []
            for station, years in self.station_years().items():
                if year in years:
                    entries = _listing(f"{self.base_url}/{station}/{year}/")
                    tokens += [f"{station}/{e}" for e in entries if FILE_RE.search(e)]
            self._files[year] = (time.monotonic(), sorted(tokens))
        return self._files[year][1]

    def url(self, token: str, year: int) -> str:
        """The download URL of ``<station>/<file name>``."""
        station, _, name = token.partition("/")
        return f"{self.base_url}/{station}/{year}/{name}"


# ---------------------------------------------------------------------------- store


def _stored(repo: icechunk.Repository) -> tuple[List[str], int]:
    """``<station>/<file name>`` of every stored file, and the store's ``observation`` length."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return [], 0
    if "file_name" not in group:
        return [], 0
    stations = [str(s) for s in group["station"][:]]
    names = [str(n) for n in group["file_name"][:]]
    return [f"{s}/{n}" for s, n in zip(stations, names)], int(group["time"].shape[0])


def year_table(files: Sequence[tuple[str, str, EbasFile]], year: int) -> xr.Dataset:
    """A year's parsed files as one table: rows on ``row``, files on ``seen``.

    Args:
        files: ``(station, file name, parsed)`` per file.
        year: The year.

    Returns:
        Rows ordered by time, then file, with ``file_order`` (position in ``files``) and
        the files' records as ``seen_<column>``.
    """
    frames, attrs, kinds = [], {}, {}
    for order, (_, _, parsed) in enumerate(files):
        rows = parsed.rows.assign(file_order=np.int32(order))
        frames.append(rows)
        for name, attr in parsed.attrs.items():
            attrs.setdefault(name, attr)
            # float64 wherever one file needs it.
            kinds[name] = np.promote_types(kinds.get(name, rows[name].dtype), rows[name].dtype)
    rows = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if len(rows):
        rows = rows.sort_values(["time", "file_order"], kind="stable").reset_index(drop=True)
    variables = {}
    for name in rows.columns:
        values = rows[name].to_numpy()
        if name in kinds:
            values = rows[name].to_numpy(kinds[name])
        elif name.startswith("flag_"):
            values = rows[name].fillna(0).to_numpy("uint16")
        variables[name] = xr.Variable("row", values, dict(attrs.get(name, {})))
    records = [file_record(p, s, n, year) for s, n, p in files]
    table = pd.DataFrame(records, columns=list(FILE_COLUMNS))
    for column in FILE_COLUMNS:
        if column in NUMERIC_FIELDS:
            values = table[column].to_numpy("float64")
        elif column == "year":
            values = table[column].to_numpy("int16")
        else:
            values = table[column].astype(str).to_numpy(dtype=object)
        variables[f"seen_{column}"] = xr.Variable("seen", values)
    ds = xr.Dataset(variables)
    ds.attrs["gml_year"] = str(year)
    return ds


def to_dataset(table: xr.Dataset, first_file: int, start: int, new_store: bool) -> xr.Dataset:
    """A :func:`year_table` in the store's layout.

    Args:
        table: The year's rows and files.
        first_file: The store's length on ``file``, where these files will begin.
        start: The store's length on ``observation``, where the rows will begin.
        new_store: Whether this is the store's first write (it then gets its attributes).

    Returns:
        Variables on ``observation``, ``file`` and ``day``.
    """
    obs = "observation"
    times = table["time"].values
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    variables = {}
    for name, variable in table.variables.items():
        if name.startswith("seen_"):
            variables[name.removeprefix("seen_")] = xr.Variable("file", variable.values)
        elif name == "file_order":
            index = (variable.values.astype("int64") + first_file).astype("int32")
            variables["file_index"] = xr.Variable(obs, index)
        else:
            variables[name] = xr.Variable(obs, variable.values, dict(variable.attrs))
    clash = {n for n, v in variables.items() if v.dims == (obs,)} & set(FILE_COLUMNS)
    if clash:
        raise ValueError(f"gml_aerosol: measured columns named like file fields: {clash}")
    variables["day_date"] = xr.Variable("day", day_dates)
    variables["day_start"] = xr.Variable("day", (start + day_first).astype("int64"))
    variables["day_count"] = xr.Variable("day", day_counts.astype("int64"))
    ds = xr.Dataset(variables)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    if new_store:
        ds.attrs.update(STORE_ATTRS)
    return ds


class GMLAerosolProvider(BaseProvider):
    """One calendar year of every GML aerosol station into ``bkr/obs/gml_aerosol.icechunk``.

    Args:
        config: The configuration; defaults to the process-wide one.
        index: Lists the server; a fresh :class:`ArchiveIndex` by default.
    """

    name = "gml_aerosol"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(self, config=None, index: ArchiveIndex | None = None):
        """A provider listing the server through ``index``."""
        super().__init__(config=config)
        self.index = index if index is not None else ArchiveIndex()

    def _new_files(self, year: int, stored: Iterable[str]) -> List[str]:
        stored = set(stored)
        keys = {file_key(t) for t in stored}
        new = []
        for token in self.index.files(year):
            if token in stored:
                continue
            if file_key(token) in keys:
                logger.warning(
                    f"{self.name}: {token} regenerates a stored file; not written again "
                    "(rebuild the store to take it)"
                )
                continue
            new.append(token)
        return new

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years whose listing has a file the store lacks."""
        stored, _ = _stored(self.get_icechunk_repo())
        return [it for it in desired if self._new_files(naive_utc(it).year, stored)]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the year's files the store lacks; their local paths, ``<station>/<name>``.

        Returns:
            Paths under ``temp_dir/<station>/``; empty when nothing is new.
        """
        year = naive_utc(it).year
        stored, _ = _stored(self.get_icechunk_repo())
        new = self._new_files(year, stored)
        if not new:
            return []
        temp_dir = pathlib.Path(temp_dir or self.config.scratch_dir / self.name)
        paths: List[str] = []
        for station in sorted({t.split("/", 1)[0] for t in new}):
            urls = [self.index.url(t, year) for t in new if t.startswith(station + "/")]
            got = download_many(urls, temp_dir / station, workers=WORKERS, retries=5, backoff=2.0)
            if len(got) < len(urls):
                logger.warning(
                    f"{self.name}: {len(urls) - len(got)} file(s) of {station} {year} did not "
                    "download; they are picked up by the next run of the year"
                )
            paths += [str(p) for p in got]
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Parse the year's files into a :func:`year_table`.

        Raises:
            RuntimeError: None of the files could be parsed.
        """
        year = naive_utc(it).year
        parsed = []
        for path in sorted(input_files):
            path = pathlib.Path(path)
            try:
                text = path.read_bytes().decode("latin-1")
                parsed.append((path.parent.name, path.name, parse_file(text)))
            except (ValueError, IndexError, pd.errors.ParserError) as exc:
                logger.warning(f"{self.name}: skipped unparseable {path.name}: {exc}")
        if input_files and not parsed:
            raise RuntimeError(f"{self.name}: none of the {len(input_files)} file(s) parsed")
        table = year_table(parsed, year)
        logger.info(
            f"{self.name}: {table.sizes.get('row', 0)} row(s) from {len(parsed)} file(s) for {year}"
        )
        return table

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the year's rows, files and day index, adding ``<year>:<digest>`` to the ledger.

        A file with no valid rows is still recorded on ``file``, so it is not read again.
        """
        year = processed.attrs["gml_year"]
        if processed.sizes.get("seen", 0) == 0:
            return False
        stored, start = _stored(repo)
        names = sorted(
            f"{s}/{n}"
            for s, n in zip(processed["seen_station"].values, processed["seen_file_name"].values)
        )
        digest = hashlib.sha1("\n".join(names).encode()).hexdigest()[:12]  # noqa: S324
        ds = to_dataset(processed, len(stored), start, new_store=not stored)
        return multidim.append_partition(repo, ds, f"{year}:{digest}", label=self.name)


# ---------------------------------------------------------------------------- reading

#: File fields joined onto each row by :func:`open_gml_aerosol`.
READ_FILE_FIELDS = (
    "station",
    "station_name",
    "latitude",
    "longitude",
    "altitude",
    "matrix",
    "instrument_type",
    "instrument_name",
)


def open_gml_aerosol(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    variables: Iterable[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Observations between two times, with their file's station and instrument, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only stations inside ``(west, south, east, north)``, degrees.
        variables: Measured variables to read; every one by default.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, ``end_time``, the measured variables,
        the flags and the file's :data:`READ_FILE_FIELDS`, ordered by time.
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
    on_obs = [n for n, v in store.data_vars.items() if v.dims == ("observation",)]
    fixed = ["time", "end_time", "file_index", *[f"flag_{k + 1}" for k in range(MAX_FLAGS)]]
    measured = [n for n in on_obs if n not in fixed]
    if variables is not None:
        measured = [n for n in measured if n in set(variables)]
    obs = store[[n for n in fixed if n in store] + measured]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    files = store[list(READ_FILE_FIELDS)].load()
    index = obs["file_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = files["latitude"].values[index], files["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = files.isel(file=obs["file_index"].values.astype("int64")).rename(file="observation")
    out = xr.merge([obs, attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


def main(argv: Sequence[str] | None = None) -> int:
    """Write every year from :data:`FIRST_YEAR` to last year that has new files."""
    del argv
    years = pd.date_range(f"{FIRST_YEAR}-01-01", pd.Timestamp.now().normalize(), freq="YS")
    written = GMLAerosolProvider().run_range(years)
    logger.info(f"gml_aerosol: wrote {written} year(s)")
    return 0


__all__ = [
    "ArchiveIndex",
    "FIRST_YEAR",
    "GMLAerosolProvider",
    "STATIONS",
    "STORE_PREFIX",
    "decode_flags",
    "file_key",
    "open_gml_aerosol",
    "parse_file",
    "to_dataset",
    "variable_name",
    "year_table",
]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

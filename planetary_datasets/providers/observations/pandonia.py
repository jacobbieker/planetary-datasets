"""Pandonia Global Network (PGN) Pandora trace-gas columns, from the PGN REST API.

The PGN runs ~300 Pandora spectrometers (~220 instruments at ~210 locations) measuring
total and tropospheric columns of NO2, O3, HCHO, SO2 and H2O by direct-sun, direct-moon
and sky (profile) spectroscopy. The public API (https://api.pandonia-global-network.org/,
no key) serves one native L2 text file per instrument, spectrometer, location, retrieval
setup ("r-code") and day::

    Pandora2s1_GreenbeltMD_20261120_L2_rnvs3c20d20240823p1-8.txt
    (instrument 2, spectrometer 1, location, day, r-code rnvs3, calibration file version 20
    valid from 2024-08-23, BlickP processor version 1.8)

listed by ``/v1/files/{location}/{instrument}/{spectrometer}/L2?start=&end=`` (the range
filters on the file's day) and fetched by ``/v1/download/{filename}``. A file's day is
the site's local (solar) day, not the UTC day: GreenbeltMD's file for 2024-06-15 runs to
00:23 UTC on the 16th. A day's file is generated at ~05 UTC the next day.

Retrieval versions. The official L2 products of processor 1.8 (``p1-8``), as the PGN
readme (https://productinfo.pandonia-global-network.org/) defines them: ``rnvs3`` NO2
total column (direct sun/moon); ``rout2`` O3 total column and effective temperature
(direct sun); ``rsus1`` SO2 total column (direct sun); ``rfus5`` HCHO total column
(direct sun); ``rwvt1`` H2O total column (direct sun); ``rnvh3`` NO2 and H2O tropospheric
columns, surface concentrations and partial-column profile (sky, "profile" mode);
``rfuh5`` HCHO tropospheric column, surface concentration and profile (sky). The direct
products also carry the aerosol optical depth estimated at the fitting window's start,
centre and end wavelengths; the PGN publishes no separate AOD product.

Format. A file is a ``Key: value`` header (location, coordinates, PIs, DOI, product
status, caveats, processor version), a dashed line, one ``Column N: description`` line
per column (with units in brackets and the meaning of any negative code), another dashed
line, and whitespace-separated rows. The columns are fixed for a retrieval version (the
readme: "within the same ProcVers the format does not change").

Layout. One zarr group per retrieval version, named as the files' ``Data file version``
(``/rnvs3p1-8``, ``/rout2p1-8``, ...): their columns differ entirely, and a new processor
version (1.9 is ramping up during 2026) changes columns and values, so it gets groups of
its own rather than mixing with 1.8. In each group, like
:mod:`~planetary_datasets.providers.observations.openaq`:

* ``observation``: one row per measurement: ``time`` (UTC, measurement centre),
  ``instrument_index`` (row on ``instrument``), ``file_index`` (row on ``file``) and every
  other column of the file under a snake-case name derived from its description (kept
  verbatim as ``long_name``, units in ``units``). Every quality flag is kept: the L1, L2Fit
  and per-species L2 data quality flags (0/1/2 assured high/medium/low, 10-12 not
  assured, 20-22 unusable) and the DQ1/DQ2 parameter bit sums. Values are as published:
  negative codes (``-9e99`` retrieval not successful, ``-1``..``-9`` uncertainty not
  given, ...) are kept, not masked; the descriptions say what each means. Rows are ordered
  by instrument, then time, within a day.
* ``instrument``: one row per deployment (instrument, spectrometer and location), from
  the first file seen: ``instrument_key`` (``Pandora2s1_GreenbeltMD``), ``pan_id``,
  ``spectrometer``, ``location``, ``location_name``, ``country``, ``latitude``,
  ``longitude``, ``altitude``, ``local_pi``, ``network_pi`` and ``doi``.
* ``file``: one row per daily file written: its name (calibration version and date
  included), ``instrument_index``, ``file_date``, ``generation_time``, processor build,
  ``product_status`` and ``caveats``.
* ``day``: ``day_date``, ``day_start`` and ``day_count``; :func:`open_pandonia` reads only
  the days asked for.

Floats are stored losslessly: float32 where every published number in the column has at
most six significant digits (a float32 reprints those exactly) and lies within float32's
range, else float64; columns whose description declares the ``-9e99`` code are float64.

Partitions and revisions. A partition is one file day of every deployment, attempted
:data:`SETTLE_DAYS` after the day. The days written are in the root group's ledger
(``p1-8:YYYY-MM-DD``) and each group's ledger (``YYYY-MM-DD``), so a re-run is a no-op and
a day interrupted between groups resumes with the groups not yet written. The PGN
regenerates whole histories when an instrument's calibration changes (e.g. all of
Pandora2s1 at GreenbeltMD was regenerated in 2026-11); the store keeps the version of
each day current when the day was ingested, and records which (file name with
calibration version, generation time, and per row the calibration file version and
validity date), so a later revisit can find the files that have changed since. Data a
site uploads after its day was written (delayed sites) is not picked up.

Terms (https://www.pandonia-global-network.org/home/documents/pgn-data-use-guidelines/):
free to the public; the site PIs "are entitled to be informed of any use"; co-authorship
should be offered to PIs when a few sites' data are a major part of a paper, else
acknowledge them and add "The PGN is a bilateral project supported with funding from NASA
and ESA and contributions from EPA, NIER and EUMETSAT." No explicit licence is given;
each data set has a DOI (``doi``).
"""

from __future__ import annotations

import dataclasses
import io
import json
import pathlib
import re
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Iterable, List, Sequence, Tuple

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

API_URL = "https://api.pandonia-global-network.org/v1"
STORE_PREFIX = "bkr/obs/pandonia.icechunk"
#: First file day of the archive (Pandora106s1 at Innsbruck).
FIRST_DAY = "2015-07-15"
#: Days after its date that a day is read: files are generated ~05 UTC the next day.
SETTLE_DAYS = 3
#: The processor version read. 1.9 is ramping up during 2026; it would be a second lane
#: with its own groups and ledger entries.
PROCESSOR = "p1-8"
#: Concurrent API requests; the PGN asks for no more.
WORKERS = 4
#: Seconds after which the deployment roster is listed again.
ROSTER_TTL = 24 * 3600
#: :meth:`PandoniaProvider.fetch`'s input for a settled day with no files.
EMPTY_SOURCE = "empty:"
#: Separates a group's name from a variable's in :meth:`PandoniaProvider.process` output.
SEP = "::"

ROOT_ATTRS = {
    "title": "Pandonia Global Network (PGN) Pandora L2 trace-gas columns",
    "source": "PGN REST API, https://api.pandonia-global-network.org/ (official L2 files)",
    "references": "https://productinfo.pandonia-global-network.org/",
    "conventions": "CF-1.10",
    "layout": (
        "One group per retrieval version (r-code + processor, e.g. /rnvs3p1-8). In each "
        "group, measurements along `observation` (instrument_index, file_index point into "
        "`instrument` and `file`), and a `day` index (day_date, day_start, day_count). Open "
        'one group with xarray.open_zarr(store, group="rnvs3p1-8", consolidated=False), or '
        "use planetary_datasets.providers.observations.pandonia.open_pandonia."
    ),
    "comment": (
        "Values as published, negative fill codes included (see each long_name); quality "
        "flags kept. Each day is the version current when it was ingested."
    ),
    "license": (
        "PGN data use guidelines "
        "(https://www.pandonia-global-network.org/home/documents/pgn-data-use-guidelines/): "
        "free to the public; site PIs are entitled to be informed of any use; offer "
        "co-authorship to PIs where a few sites' data are a major component, else "
        "acknowledge them. No explicit licence."
    ),
    "acknowledgement": (
        "The PGN is a bilateral project supported with funding from NASA and ESA and "
        "contributions from EPA, NIER and EUMETSAT."
    ),
}

#: Header keys kept, by the name stored.
INSTRUMENT_HEADER = {
    "Short location name": "location",
    "Full location name": "location_name",
    "Country of location": "country",
    "Location latitude [deg]": "latitude",
    "Location longitude [deg]": "longitude",
    "Location altitude [m]": "altitude",
    "Local principal investigator": "local_pi",
    "Network principal investigator": "network_pi",
    "DOI": "doi",
}
INSTRUMENT_COLUMNS = ("instrument_key", "pan_id", "spectrometer", *INSTRUMENT_HEADER.values())
FILE_COLUMNS = (
    "file_name",
    "file_instrument_index",
    "file_date",
    "generation_time",
    "processing_software",
    "product_status",
    "caveats",
)

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "UT date and time for measurement center"},
    "instrument_index": {"long_name": "row of this measurement's deployment on instrument"},
    "file_index": {"long_name": "row of this measurement's daily file on file"},
    "instrument_key": {"long_name": "Pandora<id>s<spectrometer>_<location>"},
    "pan_id": {"long_name": "Pandora instrument number"},
    "spectrometer": {"long_name": "spectrometer number"},
    "location": {"long_name": "short location name"},
    "location_name": {"long_name": "full location name"},
    "country": {"long_name": "country of location"},
    "latitude": {"units": "degrees_north", "long_name": "location latitude"},
    "longitude": {"units": "degrees_east", "long_name": "location longitude"},
    "altitude": {"units": "m", "long_name": "location altitude"},
    "local_pi": {"long_name": "local principal investigator, from the first file seen"},
    "network_pi": {"long_name": "network principal investigator"},
    "doi": {"long_name": "DOI of the data set"},
    "file_name": {"long_name": "PGN file name (with calibration file version and date)"},
    "file_instrument_index": {"long_name": "row of the file's deployment on instrument"},
    "file_date": {"long_name": "day of the file (the site's local day)"},
    "generation_time": {"long_name": "when the PGN generated the file, UTC"},
    "processing_software": {"long_name": "processing software version used"},
    "product_status": {"long_name": "data product status, as the file states it"},
    "caveats": {"long_name": "data caveats, as the file states them"},
    "day_date": {"long_name": "file day of this day's rows (local, not UTC)"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

#: Published units, as CF units.
UNITS = {
    "moles per square meter": "mol m-2",
    "mol/m2": "mol m-2",
    "mol/m3": "mol m-3",
    "mol2/m5": "mol2 m-5",
    "mol2/m6": "mol2 m-6",
    "deg": "degree",
    "°c": "degC",
    "�c": "degC",
    "mbar": "hPa",
}
#: Column descriptions (lower case) whose values are integer codes.
INTEGER = re.compile(
    r"quality flag|^sum over 2\^i|^data processing type index|^calibration file version"
    r"|^calibration file validity starting date|^effective position of filterwheel"
    r"|^number of bright count cycles|concentration index|heterogeneity flag"
)
#: A float column whose description declares this code holds values beyond float32.
HUGE_CODE = "9e99"
FILE_RE = re.compile(
    r"^Pandora(?P<pan>\d+)s(?P<spec>\d)_(?P<loc>.+)_(?P<day>\d{8})_L2_"
    r"(?P<code>r[a-z]{3}\d+)c(?P<cal>\d+)d(?P<cal_date>\d{8})(?P<proc>p\d+-\d+)\.txt$"
)


def settled(day: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether every file of ``day`` should have been generated.

    Args:
        day: The file day.
        now: The current time; defaults to now.

    Returns:
        True once :data:`SETTLE_DAYS` have passed since the day.
    """
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now - naive_utc(day).normalize() >= pd.Timedelta(SETTLE_DAYS, "D")


# ---------------------------------------------------------------------------- names


def column_name(description: str) -> str:
    """A snake-case variable name for a ``Column N:`` description."""
    text = description.strip()
    bits = re.match(
        r"Sum over 2\^i .*?corresponding (\S+) data quality parameter(?: for (.+?))? "
        r"exceeds the (DQ\d) limit",
        text,
    )
    if bits:
        level, species, limit = bits.groups()
        parts = [level, species or "", limit, "exceedance_bits"]
        return "_".join(_snake(p) for p in parts if p)
    head = re.split(r"\s*\[|,\s", text, maxsplit=1)[0]
    return _snake(head)


def _snake(text: str) -> str:
    return re.sub(r"[^0-9a-z]+", "_", text.lower()).strip("_")


def column_units(description: str) -> str | None:
    """The units a description gives in brackets, as CF units; None if it gives none."""
    found = re.search(r"\[([^\]]+)\]", description)
    if not found:
        return None
    units = found.group(1).strip()
    return UNITS.get(units.lower(), units)


# ---------------------------------------------------------------------------- parsing


@dataclasses.dataclass
class L2File:
    """One parsed L2 file.

    Attributes:
        header: ``Key: value`` lines before the column descriptions.
        names: Variable name of each column after the time.
        attrs: ``long_name`` (the description) and ``units`` of each variable.
        rows: ``time`` and one column per variable, as float64 or int64.
        float64: Variables that need float64 to hold their published values.
    """

    header: Dict[str, str]
    names: List[str]
    attrs: Dict[str, Dict[str, str]]
    rows: pd.DataFrame
    float64: set

    @property
    def version(self) -> str:
        """The retrieval version, e.g. ``rnvs3p1-8``: the group the file goes to."""
        return self.header["Data file version"]

    @property
    def instrument_key(self) -> str:
        """``Pandora<id>s<spectrometer>_<location>``."""
        return (
            f"Pandora{self.header['Instrument number']}s{self.header['Spectrometer number']}"
            f"_{self.header['Short location name']}"
        )


def _significant_digits(tokens: pd.Series) -> pd.Series:
    mantissa = tokens.str.replace(r"[eE].*$", "", regex=True).str.replace(r"[-+.]", "", regex=True)
    return mantissa.str.lstrip("0").str.len()


def _fits_float32(values: np.ndarray, tokens: pd.Series) -> bool:
    """Whether float32 reprints every published number of a column exactly."""
    if len(tokens) and int(_significant_digits(tokens).max()) > 6:
        return False
    finite = values[np.isfinite(values) & (values != 0)]
    info = np.finfo("float32")
    return not finite.size or bool(
        (np.abs(finite) <= info.max).all() and (np.abs(finite) >= info.tiny).all()
    )


def parse_times(tokens: pd.Series) -> np.ndarray:
    """``yyyymmddThhmmss[.f]Z`` as datetime64[ns]; NaT where unreadable."""
    text = tokens.str.rstrip("Z")
    text = text.where(text.str.contains(".", regex=False), text + ".0")
    return pd.to_datetime(text, format="%Y%m%dT%H%M%S.%f", errors="coerce").to_numpy(
        "datetime64[ns]"
    )


def parse_l2(raw: bytes) -> L2File:
    """One PGN L2 text file.

    Raises:
        ValueError: The file lacks the header, column descriptions or a time column.
    """
    text = raw.decode("latin-1")
    lines = text.splitlines()
    dashes = [i for i, line in enumerate(lines) if line.startswith("-----")]
    if len(dashes) < 2:
        raise ValueError("no column description block")
    header = {}
    for line in lines[: dashes[0]]:
        key, sep, value = line.partition(": ")
        if sep:
            header[key.strip()] = value.strip()
    for key in ("Data file version", "Instrument number", "Spectrometer number"):
        if key not in header:
            raise ValueError(f"header lacks {key!r}")
    descriptions = []
    for line in lines[dashes[0] + 1 : dashes[1]]:
        match = re.match(r"Column (\d+): (.*)$", line)
        if match:
            descriptions.append(match.group(2).strip())
    if not descriptions or not descriptions[0].startswith("UT date and time"):
        raise ValueError("the first column is not the measurement time")
    names, attrs, seen = [], {}, {}
    for description in descriptions[1:]:
        name = column_name(description)
        if name in seen:
            seen[name] += 1
            name = f"{name}_{seen[name]}"
        else:
            seen[name] = 1
        names.append(name)
        attr = {"long_name": description.replace("�", "°")}
        units = column_units(description)
        if units:
            attr["units"] = units
        attrs[name] = attr
    body = "\n".join(line for line in lines[dashes[1] + 1 :] if line.strip())
    width = len(descriptions)
    if body:
        frame = pd.read_csv(
            io.StringIO(body),
            sep=r"\s+",
            header=None,
            names=range(width),
            usecols=range(width),
            dtype=str,
            keep_default_na=False,
            engine="c",
        )
    else:
        frame = pd.DataFrame({i: pd.Series(dtype=str) for i in range(width)})
    out = {"time": parse_times(frame[0])}
    float64 = set()
    for i, (name, description) in enumerate(zip(names, descriptions[1:]), start=1):
        tokens = frame[i].fillna("")
        values = pd.to_numeric(tokens.replace("", np.nan), errors="coerce").to_numpy("float64")
        integral = (
            INTEGER.search(description.lower())
            and not tokens.str.contains(r"[.eE]", regex=True).any()
        )
        if integral and not np.isnan(values).any():
            wide = values.size and np.abs(values).max() > np.iinfo("int32").max
            out[name] = values.astype("int64" if wide else "int32")
            continue
        out[name] = values
        if HUGE_CODE in description or not _fits_float32(values, tokens):
            float64.add(name)
    rows = pd.DataFrame(out)
    bad = rows["time"].isna()
    if bad.any():
        logger.warning(f"pandonia: dropped {int(bad.sum())} row(s) without a readable time")
        rows = rows[~bad].reset_index(drop=True)
    return L2File(header=header, names=names, attrs=attrs, rows=rows, float64=float64)


def _float(text: str) -> float:
    try:
        return float(text)
    except ValueError:
        return float("nan")


def _header_time(text: str) -> np.datetime64:
    if not text or text.upper() == "NONE":
        return np.datetime64("NaT", "ns")
    return parse_times(pd.Series([text]))[0]


def instrument_row(file: L2File) -> Dict[str, object]:
    """The ``instrument`` row a file describes."""
    row: Dict[str, object] = {
        "instrument_key": file.instrument_key,
        "pan_id": int(file.header["Instrument number"]),
        "spectrometer": int(file.header["Spectrometer number"]),
    }
    for key, name in INSTRUMENT_HEADER.items():
        value = file.header.get(key, "")
        row[name] = _float(value) if name in ("latitude", "longitude", "altitude") else value
    return row


# ---------------------------------------------------------------------------- tables


def group_table(files: Sequence[Tuple[str, L2File]], day: str) -> xr.Dataset:
    """One retrieval version's files of a day as one table.

    Args:
        files: ``(file name, parsed file)`` of one retrieval version.
        day: The day, ``YYYY-MM-DD``.

    Returns:
        Rows on ``row`` (``time``, ``instrument_key``, ``file_name`` and the columns,
        ordered by instrument, then time, a repeated time keeping the first), the
        deployments on ``seen`` (``seen_<column>``) and the files on ``files``.
    """
    frames, attrs, float64, instruments, file_rows = [], {}, set(), {}, []
    for name, file in files:
        if file.rows.empty:
            continue
        frames.append(file.rows.assign(instrument_key=file.instrument_key, file_name=name))
        for column, attr in file.attrs.items():
            attrs.setdefault(column, attr)
        float64 |= file.float64
        instruments.setdefault(file.instrument_key, instrument_row(file))
        file_rows.append(
            {
                "file_name": name,
                "instrument_key": file.instrument_key,
                "file_date": np.datetime64(day, "ns"),
                "generation_time": _header_time(file.header.get("File generation date", "")),
                "processing_software": file.header.get("Processing software version used", ""),
                "product_status": file.header.get("Data product status", ""),
                "caveats": file.header.get("Data caveats", ""),
            }
        )
    if not frames:
        return xr.Dataset(attrs={"pandonia_day": day})
    rows = pd.concat(frames, ignore_index=True)
    for column in attrs:
        if rows[column].dtype == object or (
            rows[column].isna().any() and rows[column].dtype.kind in "iu"
        ):
            rows[column] = pd.to_numeric(rows[column], errors="coerce").astype("float64")
    rows = rows.sort_values(["instrument_key", "time"], kind="stable").drop_duplicates(
        ["instrument_key", "time"], keep="first"
    )
    variables = {
        "time": ("row", rows["time"].to_numpy("datetime64[ns]")),
        "instrument_key": ("row", rows["instrument_key"].to_numpy(object)),
        "file_name": ("row", rows["file_name"].to_numpy(object)),
    }
    for column, attr in attrs.items():
        values = rows[column].to_numpy()
        if values.dtype.kind == "f" and column not in float64:
            values = values.astype("float32")
        variables[column] = xr.Variable(("row",), values, attr)
    seen = pd.DataFrame(list(instruments.values()), columns=list(INSTRUMENT_COLUMNS))
    for column in INSTRUMENT_COLUMNS:
        values = seen[column].to_numpy()
        if column in ("pan_id", "spectrometer"):
            values = values.astype("int32")
        elif column in ("latitude", "longitude", "altitude"):
            values = values.astype("float64")
        else:
            values = values.astype(object)
        variables[f"seen_{column}"] = ("seen", values)
    table = pd.DataFrame(file_rows)
    for column in table.columns:
        values = table[column].to_numpy()
        if column in ("file_date", "generation_time"):
            values = values.astype("datetime64[ns]")
        else:
            values = values.astype(object)
        variables[f"files_{column}"] = ("files", values)
    return xr.Dataset(variables, attrs={"pandonia_day": day})


def to_dataset(table: xr.Dataset, stored: "Stored") -> xr.Dataset:
    """A :func:`group_table` in the store's layout, given what the group holds.

    Returns:
        Variables on ``observation``, ``instrument`` (deployments new to the group only),
        ``file`` and ``day`` (one row).
    """
    day = table.attrs["pandonia_day"]
    known = pd.Index(stored.instrument_keys)
    seen_keys = table["seen_instrument_key"].values
    new = np.flatnonzero(~pd.Index(seen_keys).isin(known))
    index = known.append(pd.Index(seen_keys[new]))
    instrument_index = index.get_indexer(table["instrument_key"].values)
    files = pd.Index(table["files_file_name"].values)
    file_index = stored.files + files.get_indexer(table["file_name"].values)
    if (instrument_index < 0).any() or (file_index < stored.files).any():
        raise ValueError(f"pandonia: rows of an unknown deployment or file ({day})")
    obs = "observation"
    variables = {
        "time": (obs, table["time"].values),
        "instrument_index": (obs, instrument_index.astype("int16")),
        "file_index": (obs, file_index.astype("int32")),
    }
    for name, variable in table.data_vars.items():
        if variable.dims == ("row",) and name not in ("time", "instrument_key", "file_name"):
            variables[name] = xr.Variable((obs,), variable.values, variable.attrs)
    for column in INSTRUMENT_COLUMNS:
        variables[column] = ("instrument", table[f"seen_{column}"].values[new])
    variables["file_name"] = ("file", table["files_file_name"].values)
    variables["file_instrument_index"] = (
        "file",
        index.get_indexer(table["files_instrument_key"].values).astype("int16"),
    )
    for column in FILE_COLUMNS[2:]:
        variables[column] = ("file", table[f"files_{column}"].values)
    variables["day_date"] = ("day", np.array([np.datetime64(day, "ns")]))
    variables["day_start"] = ("day", np.array([stored.observations], dtype="int64"))
    variables["day_count"] = ("day", np.array([table.sizes["row"]], dtype="int64"))
    ds = xr.Dataset(variables)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


@dataclasses.dataclass
class Stored:
    """What a group holds: its deployments, and its lengths on observation and file."""

    instrument_keys: np.ndarray
    observations: int
    files: int


def stored(repo: icechunk.Repository, group: str) -> Stored:
    """The group's :class:`Stored`; empty if the group is not created yet."""
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError, FileNotFoundError):
        return Stored(np.array([], dtype=object), 0, 0)
    if "instrument_key" not in node:
        return Stored(np.array([], dtype=object), 0, 0)
    return Stored(
        np.asarray(node["instrument_key"][:], dtype=object),
        int(node["time"].shape[0]),
        int(node["file_name"].shape[0]),
    )


def ensure_root(repo: icechunk.Repository) -> None:
    """Create the root group with :data:`ROOT_ATTRS` (and an empty ledger), once."""
    for attempt in range(1, multidim.COMMIT_ATTEMPTS + 1):
        try:
            root = zarr.open_group(repo.readonly_session("main").store, mode="r")
            if all(root.attrs.get(k) == v for k, v in ROOT_ATTRS.items()):
                return
        except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError, FileNotFoundError):
            pass
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        root.attrs.update(
            {**ROOT_ATTRS, multidim.LEDGER_ATTR: root.attrs.get(multidim.LEDGER_ATTR, [])}
        )
        try:
            session.commit("pandonia: root group", rebase_with=icechunk.ConflictDetector())
            return
        except (icechunk.ConflictError, icechunk.RebaseFailedError):
            if attempt == multidim.COMMIT_ATTEMPTS:
                raise
            time.sleep(attempt)


# ---------------------------------------------------------------------------- API


def _get_json(url: str):
    """A JSON response, or None for a 404 (nothing there)."""
    raw = read_bytes(url, retries=5, backoff=2.0, timeout=120)
    return None if raw is None else json.loads(raw)


def list_deployments() -> List[Tuple[str, int, int]]:
    """Every ``(location, instrument, spectrometer)`` the API lists files for."""
    locations = [loc["name"] for loc in _get_json(f"{API_URL}/files/locations") or []]

    def one(location: str) -> List[Tuple[str, int, int]]:
        quoted = urllib.parse.quote(location)
        out = []
        for instrument in _get_json(f"{API_URL}/files/{quoted}") or []:
            pan = int(instrument["pan_id"])
            for spec in _get_json(f"{API_URL}/files/{quoted}/{pan}") or []:
                out.append((location, pan, int(spec["spectrometer"])))
        return out

    with ThreadPoolExecutor(WORKERS) as pool:
        return sorted({d for found in pool.map(one, locations) for d in found})


def list_month(deployment: Tuple[str, int, int], month: pd.Timestamp) -> List[dict]:
    """The deployment's L2 files of ``month``'s days (the API filters on the file day)."""
    location, pan, spec = deployment
    first = month.replace(day=1)
    last = first + pd.offsets.MonthEnd(0)
    query = urllib.parse.urlencode({"start": f"{first:%Y-%m-%d}", "end": f"{last:%Y-%m-%d}"})
    url = f"{API_URL}/files/{urllib.parse.quote(location)}/{pan}/{spec}/L2?{query}"
    return _get_json(url) or []


def download_url(filename: str) -> str:
    """The API URL of one file."""
    return f"{API_URL}/download/{urllib.parse.quote(filename)}"


class FileIndex:
    """Which L2 files exist for which day, listed a month at a time and cached.

    A month's listing is reused for a day only if it was taken after that day settled, so
    a backfill lists each month once and a live lane lists the current month each day.
    """

    def __init__(self):
        """An empty index; the API is listed on first use."""
        self._deployments: Tuple[pd.Timestamp, List[Tuple[str, int, int]]] | None = None
        #: {month: (listed at, {day "YYYYMMDD": [file metadata]})}; one month is kept.
        self._months: Dict[str, Tuple[pd.Timestamp, Dict[str, List[dict]]]] = {}

    def deployments(self) -> List[Tuple[str, int, int]]:
        """Every deployment, listed again after :data:`ROSTER_TTL`."""
        now = naive_utc(pd.Timestamp.now(tz="UTC"))
        if self._deployments is None or (now - self._deployments[0]).total_seconds() > ROSTER_TTL:
            started = time.monotonic()
            found = list_deployments()
            logger.info(
                f"pandonia: listed {len(found)} deployment(s) in {time.monotonic() - started:.0f} s"
            )
            self._deployments = (now, found)
        return self._deployments[1]

    def files_for(self, day: pd.Timestamp) -> List[dict]:
        """Every L2 file of ``day``, as the API lists them."""
        day = naive_utc(day).normalize()
        key = f"{day:%Y-%m}"
        cached = self._months.get(key)
        if cached is None or not settled(day, now=cached[0]):
            now = naive_utc(pd.Timestamp.now(tz="UTC"))
            deployments = self.deployments()
            started = time.monotonic()
            with ThreadPoolExecutor(WORKERS) as pool:
                listings = list(pool.map(lambda d: list_month(d, day), deployments))
            by_day: Dict[str, List[dict]] = {}
            for files in listings:
                for meta in files:
                    by_day.setdefault(str(meta.get("metadata_date")), []).append(meta)
            logger.info(
                f"pandonia: listed {sum(map(len, listings))} file(s) of {len(deployments)} "
                f"deployment(s) for {key} in {time.monotonic() - started:.0f} s"
            )
            self._months = {key: (now, by_day)}
            cached = self._months[key]
        return cached[1].get(f"{day:%Y%m%d}", [])


# ---------------------------------------------------------------------------- provider


class PandoniaProvider(BaseProvider):
    """One file day of every PGN deployment's official L2 files into ``pandonia.icechunk``.

    Args:
        config: The configuration; defaults to the process-wide one.
        index: Lists the files; defaults to a fresh :class:`FileIndex`.
        processor: The processor version read, e.g. ``p1-8``.
    """

    name = "pandonia"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(self, config=None, index: FileIndex | None = None, processor: str = PROCESSOR):
        """A provider listing the API through ``index``."""
        super().__init__(config=config)
        self.index = index if index is not None else FileIndex()
        self.processor = processor

    def ledger_entry(self, it) -> str:
        """The root ledger's entry for a day: ``<processor>:YYYY-MM-DD``."""
        return f"{self.processor}:{naive_utc(it):%Y-%m-%d}"

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Days not in the root ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if self.ledger_entry(it) not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The day's files of :attr:`processor`, once settled; :data:`EMPTY_SOURCE` if none."""
        day = naive_utc(it).normalize()
        if not settled(day):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        names = sorted(
            {
                meta["filename"]
                for meta in self.index.files_for(day)
                if meta.get("metadata_blickp_version", self.processor) == self.processor
                and FILE_RE.match(meta.get("filename", ""))
            }
        )
        return [download_url(n) for n in names] or [EMPTY_SOURCE]

    def _read(self, url: str) -> Tuple[str, L2File] | None:
        """One file, or None if it is gone (404) or unparseable."""
        raw = read_bytes(url, retries=5, backoff=2.0, timeout=300)
        name = urllib.parse.unquote(url.rsplit("/", 1)[-1])
        if raw is None:
            logger.warning(f"{self.name}: {name} listed but not served; skipped")
            return None
        try:
            return name, parse_l2(raw)
        except (ValueError, KeyError, pd.errors.ParserError) as exc:
            logger.warning(f"{self.name}: skipped unparseable {name}: {exc}")
            return None

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Every file of the day, one :func:`group_table` per retrieval version.

        Returns:
            The tables side by side, each variable and dimension named
            ``<version>::<name>``; :meth:`write_to_icechunk` splits them again.
        """
        day = f"{naive_utc(it):%Y-%m-%d}"
        urls = [u for u in input_files if u != EMPTY_SOURCE]
        started = time.monotonic()
        with ThreadPoolExecutor(WORKERS) as pool:
            files = [f for f in pool.map(self._read, urls) if f is not None]
        if urls and not files:
            raise RuntimeError(f"{self.name}: none of the {len(urls)} file(s) for {day} read")
        groups: Dict[str, List[Tuple[str, L2File]]] = {}
        for name, file in files:
            groups.setdefault(file.version, []).append((name, file))
        parts = []
        for version, members in sorted(groups.items()):
            table = group_table(members, day)
            if not table.sizes.get("row"):
                continue
            renamed = {n: f"{version}{SEP}{n}" for n in table.variables}
            renamed.update({d: f"{version}{SEP}{d}" for d in table.dims})
            parts.append(table.rename(renamed))
        out = xr.merge(parts, combine_attrs="drop") if parts else xr.Dataset()
        out.attrs["pandonia_day"] = day
        logger.info(
            f"{self.name}: {sum(p.sizes[d] for p in parts for d in p.dims if d.endswith('row'))} "
            f"row(s) from {len(files)} file(s) in {len(parts)} group(s) for {day} "
            f"in {time.monotonic() - started:.0f} s"
        )
        return out

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append each group's day, then add the day to the root ledger.

        Returns:
            True if any rows were written.
        """
        day = processed.attrs["pandonia_day"]
        ensure_root(repo)
        versions = sorted({str(n).split(SEP)[0] for n in processed.variables})
        wrote = False
        for version in versions:
            prefix = f"{version}{SEP}"
            table = processed[[n for n in processed.variables if str(n).startswith(prefix)]]
            table = table.rename(
                {
                    **{n: str(n)[len(prefix) :] for n in table.variables},
                    **{d: str(d)[len(prefix) :] for d in table.dims},
                }
            )
            table.attrs["pandonia_day"] = day
            ds = to_dataset(table, stored(repo, version))
            ds.attrs.update(ROOT_ATTRS, retrieval_version=version)
            wrote |= multidim.append_partition(
                repo, ds, day, label=f"pandonia {version}", group=version
            )
        multidim.mark_written(repo, self.ledger_entry(day), label=self.name)
        if not versions:
            logger.info(f"{self.name}: {day} has no rows; recorded as empty")
        return wrote


# ---------------------------------------------------------------------------- reading


def open_pandonia(
    start,
    end,
    product: str = "rnvs3p1-8",
    variables: Iterable[str] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """One retrieval version's measurements between two times, with their deployments.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        product: The group, a retrieval version such as ``rnvs3p1-8`` or ``rout2p1-8``.
        variables: Observation variables to read; every one when None.
        bbox: Keep only deployments inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, the variables and the deployment's
        ``instrument_key``, ``location``, ``latitude``, ``longitude``, ``altitude`` and
        the measurement's ``file_name``, ordered by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, path=product, mode="r")
    store = xr.open_zarr(session.store, group=product, consolidated=False)
    days = store["day_date"].values
    # A file's day is the site's local day: day D spans UTC from about D - 14 h to D + 36 h,
    # so it can hold times in [start, end) only if D lies in (start - 36 h, end + 14 h).
    lowest = (start - pd.Timedelta(36, "h")).floor("D")
    wanted = (days >= np.datetime64(lowest, "ns")) & (
        days < np.datetime64(end + pd.Timedelta(14, "h"), "ns")
    )
    first = np.asarray(group["day_start"][:])[wanted]
    count = np.asarray(group["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    observed = [n for n, v in store.data_vars.items() if v.dims == ("observation",)]
    names = observed if variables is None else list(dict.fromkeys(variables))
    names = ["time", "instrument_index", "file_index"] + [
        n for n in names if n not in ("time", "instrument_index", "file_index")
    ]
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    sites = store[["instrument_key", "location", "latitude", "longitude", "altitude"]].load()
    index = obs["instrument_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = sites["latitude"].values[index], sites["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = sites.isel(instrument=obs["instrument_index"].values.astype("int64")).rename(
        instrument="observation"
    )
    file_names = store["file_name"].load().isel(file=obs["file_index"].values.astype("int64"))
    out = xr.merge(
        [
            obs.drop_vars(["instrument_index", "file_index"]),
            attrs,
            file_names.rename(file="observation").to_dataset(),
        ],
        combine_attrs="override",
    )
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "FIRST_DAY",
    "FileIndex",
    "PROCESSOR",
    "PandoniaProvider",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "column_name",
    "group_table",
    "open_pandonia",
    "parse_l2",
    "settled",
    "to_dataset",
]

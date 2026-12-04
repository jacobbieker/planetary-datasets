"""EBAS in-situ aerosol observations (GAW-WDCA, ACTRIS, EMEP and others), from NILU's THREDDS.

EBAS (https://ebas.nilu.no) is NILU's database of in-situ atmospheric composition
measurements: aerosol, trace gases, precipitation chemistry and more from ~1,000
stations, the 1960s to now. Every dataset is published as one CF NetCDF file in the flat
THREDDS catalogue :data:`CATALOG_URL`, named::

    <station>.<start>.<revision>.<instrument>.<component>.<matrix>.<period>.<resolution>.
        <lab_instrument>.<method>.<level>.nc

A file holds one instrument's series at one station over ``period`` from ``start`` (a
year for most current files, up to decades for old ones); a new revision replaces the
file under a new name. The catalogue held 14,129 files (~40 GB) in December 2026.

Scope. The aerosol files: those whose matrix is an aerosol one (``aerosol``, ``pm10``,
``pm25``, ``pm1``, ``pm10_pm25``, ``*_humidified``, ``*_non_refractory``, ...), plus the
multi-matrix files (matrix left empty in the name) of aerosol instruments; ~5,600 files,
~29 GB, first data 1961. Within a file, a variable is kept if its matrix is an aerosol one
or ``instrument`` (the instrument's own temperature, pressure and humidity, needed to
interpret e.g. nephelometer data). Gases (matrix ``air``), gas+particle sums
(``air+aerosol``), precipitation, deposition, moss and meteorology are not copied; nor are
the near-real-time and raw levels (``lev0``, ``lev1``, ``lev1.5``), which the final
``lev2`` data later replace. Derived ``lev3`` and duplicate ``lev2_dupN`` series are kept.

Layout. One store, :data:`STORE_PREFIX`, with a group per component family:

* ``optical``: light scattering, backscattering and absorption coefficients, equivalent
  black carbon, aerosol optical depth.
* ``number``: particle number concentration and size distributions, CCN, hygroscopic
  growth.
* ``composition``: particulate mass (PM10, PM2.5, PM1), ions, carbon, metals, organics.

A file goes wholly to one group, the family of most of its variables (an instrument's
auxiliary temperature and pressure go with it). The families differ by orders of
magnitude in rows -- a size distribution is a series per diameter bin -- so a reader of
scattering never touches size distributions. Each group is flat, like
:mod:`~planetary_datasets.providers.observations.openaq`, with three dimensions:

* ``observation``: one row per value: ``time`` and ``time_end`` (the sample's start and
  end, UTC), ``series_index`` (row on ``series``), ``value`` (as published, float64 where
  float32 would not hold it exactly) and the EBAS flags ``flag_1`` ... ``flag_4`` (three
  digit codes, 0 where unset). Values the file reports missing are not stored.
* ``series``: one row per file, variable and characteristic (wavelength, size bin or
  inlet location): the file name, variable, component, statistic, matrix, unit,
  wavelength, diameter, station, position, instrument, laboratory, method, data level,
  frameworks, ``license``, ``doi`` and ``citation``. Licences differ by series: most
  current data are CC BY 4.0; older data carry the framework's fair-use text.
* ``day``: ``day_date``, ``day_start`` and ``day_count`` per UTC day with rows, so that
  :func:`open_ebas` reads only the days asked for.

Partitioning. A calendar year of sample start times, from :data:`FIRST_YEAR`. Level-2
data for a year are due by 31 July of the next, so a year is attempted only once it has
:func:`settled` (1 October of the next year). Each group records the years it holds in
its own ledger and the root group records the years finished in every group, so a year
interrupted between groups is completed on a re-run without writing anything twice.
Files submitted after their year was written, and later revisions of files already
read, are not picked up.

Files are cached under ``<data_dir>/ebas/files`` by their revision-stamped name; files
whose period ended before the year being fetched, and files no longer in the catalogue,
are removed from the cache first, so a backfill walking forward keeps only the files
overlapping the current year.
"""

from __future__ import annotations

import json
import pathlib
import re
import time
import xml.etree.ElementTree as ET
from collections import Counter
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
from planetary_datasets.common.download import download_many, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

THREDDS = "https://thredds.nilu.no/thredds"
CATALOG_URL = f"{THREDDS}/catalog/ebas/catalog.xml"
FILE_URL = f"{THREDDS}/fileServer/"
STORE_PREFIX = "bkr/obs/ebas.icechunk"
#: First year with aerosol data in the catalogue (filter-pack sulphate).
FIRST_YEAR = 1961
#: :meth:`EBASProvider.fetch`'s input for a year no aerosol file covers.
EMPTY_SOURCE = "empty:"
#: Concurrent downloads from thredds.nilu.no.
DOWNLOAD_WORKERS = 4
#: Seconds a catalogue listing is reused before it is fetched again.
CATALOG_TTL = 24 * 3600
#: Flag columns per observation; EBAS allows any number, files use up to three.
MAX_FLAGS = 4

FAMILIES = ("optical", "number", "composition")
#: Data levels not copied: raw and near-real-time, replaced by the final level 2.
EXCLUDED_LEVELS = frozenset({"lev0", "lev1", "lev1.5"})
#: Instruments of multi-matrix files that measure no aerosol.
NON_AEROSOL_INSTRUMENTS = frozenset(
    {
        "",
        "NA",
        "abs_solution",
        "bulk_sampler",
        "chemiluminescence_molybdenum",
        "chemiluminescence_photolytic",
        "glass_flask",
        "Hg_mon",
        "online_crds",
        "online_gc",
        "steel_canister",
        "uv_abs",
        "uv_fluoresc",
        "wet_only_sampler",
    }
)
#: Components that are an instrument's operating conditions, not a measurement.
AUXILIARY = frozenset(
    {"temperature", "pressure", "relative_humidity", "flow_rate", "sample_count", "dew_point"}
)
_OPTICAL_WORDS = ("scattering", "absorption", "black_carbon", "optical_depth", "extinction",
                  "albedo", "angstrom")  # fmt: skip
_NUMBER_WORDS = ("number", "condensation_nuclei", "hygroscopic", "diameter")
#: The family of a file with only auxiliary variables, by instrument.
INSTRUMENT_FAMILY = {
    "nephelometer": "optical",
    "filter_absorption_photometer": "optical",
    "sun_tracking_filter_radiometer": "optical",
    **{
        name: "number"
        for name in (
            "cpc",
            "smps",
            "dmps",
            "v-smps",
            "tsmps",
            "aps",
            "CCNC",
            "DMPS-CCNC",
            "HTDMA",
            "optical_particle_counter",
            "optical_particle_size_spectrometer",
        )
    },  # fmt: skip
}

NAME_RE = re.compile(r"^(?P<station>[A-Z]{2}\d{4}[A-Z])\.(?P<start>\d{14})\.(?P<revision>\d{14})\.")
LEVEL_RE = re.compile(r"\.(lev\d(?:\.5)?[a-z]?(?:_dup\d+)?)\.nc$")
PERIOD_RE = re.compile(r"^(\d+)(y|mo|w|d|h|mn)$")
_PERIOD_UNITS = {"y": "years", "mo": "months", "w": "weeks", "d": "days", "h": "hours",
                 "mn": "minutes"}  # fmt: skip
_DAYS_1900 = np.datetime64("1900-01-01T00:00:00", "ns")

#: Series metadata kept, by stored name and the EBAS metadata key it comes from.
SERIES_FIELDS = {
    "component": "ebas_component",
    "statistics": "ebas_statistics",
    "matrix": "ebas_matrix",
    "unit": "ebas_unit",
    "station_code": "ebas_station_code",
    "station_name": "ebas_station_name",
    "gaw_id": "ebas_station_gaw_id",
    "land_use": "ebas_station_land_use",
    "setting": "ebas_station_setting",
    "instrument_type": "ebas_instrument_type",
    "instrument_name": "ebas_instrument_name",
    "laboratory": "ebas_laboratory_code",
    "method_ref": "ebas_method_ref",
    "data_level": "ebas_data_level",
    "resolution": "ebas_resolution_code",
    "sample_duration": "ebas_sample_duration",
    "frameworks": "ebas_framework_acronym",
    "revision_date": "ebas_revision_date",
}
#: Other spellings of metadata keys in older files.
KEY_ALIASES = {"ebas_frameworks": "ebas_framework_acronym", "ebas_period": "ebas_period_code",
               "ebas_resolution": "ebas_resolution_code"}  # fmt: skip
SERIES_COLUMNS = (
    "series_id",
    "file_name",
    "variable",
    *SERIES_FIELDS,
    "characteristic",
    "wavelength",
    "diameter",
    "location",
    "latitude",
    "longitude",
    "altitude",
    "measurement_height",
    "license",
    "doi",
    "citation",
)
NUMERIC_SERIES = ("wavelength", "diameter", "latitude", "longitude", "altitude",
                  "measurement_height")  # fmt: skip
FLAG_COLUMNS = tuple(f"flag_{i}" for i in range(1, MAX_FLAGS + 1))
OBS_COLUMNS = ("time", "time_end", "series_index", "value", *FLAG_COLUMNS)

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "start of the sample, UTC"},
    "time_end": {"long_name": "end of the sample, UTC"},
    "series_index": {"long_name": "row of this value's series on the series dimension"},
    "value": {"long_name": "measured value, in the series' unit (see unit)"},
    **{
        name: {
            "long_name": f"EBAS flag {i} of the value (three-digit code; 0 where unset)",
            "references": "https://ebas-submit.nilu.no/templates/comments/fl_flag",
        }
        for i, name in enumerate(FLAG_COLUMNS, 1)
    },
    "series_id": {"long_name": "file name, variable and characteristic of the series"},
    "file_name": {"long_name": "EBAS file the series was read from"},
    "variable": {"long_name": "variable name in the file, e.g. <component>_amean"},
    "component": {"long_name": "EBAS component"},
    "statistics": {"long_name": "statistic of the values, e.g. arithmetic mean, percentile"},
    "matrix": {"long_name": "EBAS matrix (aerosol, pm10, pm25, ..., or instrument)"},
    "unit": {"long_name": "unit of value"},
    "characteristic": {"long_name": "extra dimensions of the variable, e.g. Wavelength=550"},
    "wavelength": {"units": "nm", "long_name": "wavelength, for optical series"},
    "diameter": {"units": "nm", "long_name": "particle diameter, for size-distribution bins"},
    "location": {"long_name": "where in the instrument an auxiliary value was measured"},
    "latitude": {"units": "degrees_north", "long_name": "measurement (else station) latitude"},
    "longitude": {"units": "degrees_east", "long_name": "measurement (else station) longitude"},
    "altitude": {"units": "m", "long_name": "measurement (else station) altitude"},
    "measurement_height": {"units": "m", "long_name": "inlet height above ground"},
    "license": {"long_name": "licence or data policy of the series; check before sharing"},
    "doi": {"long_name": "DOI of the dataset, where one was minted"},
    "citation": {"long_name": "citation EBAS gives for the dataset"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

STORE_ATTRS = {
    "title": "EBAS in-situ aerosol observations (GAW-WDCA, ACTRIS, EMEP and others)",
    "source": f"{CATALOG_URL} (NILU - Norwegian Institute for Air Research)",
    "references": "https://ebas.nilu.no",
    "license": (
        "Per series, in the license variable: mostly CC BY 4.0, older data under their "
        "framework's fair-use data policy. Acknowledge EBAS/NILU and the data originators."
    ),
}


@dataclass(frozen=True)
class CatalogFile:
    """One file of the THREDDS catalogue, with what its name says.

    Attributes:
        name: File name.
        url_path: Path under the THREDDS file server.
        size: Bytes, as the catalogue gives it.
        start: First sample time.
        end: End of the file's period; None if the name does not say.
        instrument: Instrument type.
        component: Component; empty for files of several.
        matrix: Matrix; empty for files of several.
        level: Data level, e.g. ``lev2``; empty for old names without one.
    """

    name: str
    url_path: str
    size: float
    start: pd.Timestamp
    end: pd.Timestamp | None
    instrument: str
    component: str
    matrix: str
    level: str


def is_aerosol_matrix(matrix: str) -> bool:
    """Whether an EBAS matrix is particulate: ``aerosol``, ``pm10``, ``pm1_humidified``..."""
    return matrix.startswith("pm") or matrix.startswith("aerosol")


def parse_name(name: str, url_path: str = "", size: float = 0.0) -> CatalogFile | None:
    """A :class:`CatalogFile` from an EBAS file name; None if it is not one.

    Args:
        name: File name, e.g. ``ES0022R.20150101000000.20160707000000.nephelometer..pm10.
            1y.1h.ES05L_Ecotech_Aurora_3000_MSA.ES05L_neph_control_lev2.lev2.nc``.
        url_path: Path under the THREDDS file server.
        size: Bytes.
    """
    match = NAME_RE.match(name)
    if match is None or not name.endswith(".nc"):
        return None
    parts = name[:-3].split(".")
    if len(parts) < 8:
        return None
    start = pd.Timestamp(pd.to_datetime(match.group("start"), format="%Y%m%d%H%M%S"))
    period = PERIOD_RE.match(parts[6])
    end = (
        start + pd.DateOffset(**{_PERIOD_UNITS[period.group(2)]: int(period.group(1))})
        if period
        else None
    )
    level = LEVEL_RE.search(name)
    return CatalogFile(
        name=name,
        url_path=url_path or f"ebas/{name}",
        size=size,
        start=start,
        end=end,
        instrument=parts[3],
        component=parts[4],
        matrix=parts[5],
        level=level.group(1) if level else "",
    )


def is_candidate(entry: CatalogFile) -> bool:
    """Whether a file may hold aerosol data at a copied level."""
    if entry.level in EXCLUDED_LEVELS:
        return False
    if entry.matrix:
        return is_aerosol_matrix(entry.matrix)
    return entry.instrument not in NON_AEROSOL_INSTRUMENTS


def overlaps(entry: CatalogFile, start: pd.Timestamp, end: pd.Timestamp) -> bool:
    """Whether the file's period meets ``[start, end)``; a period not given always does."""
    return entry.start < end and (entry.end is None or entry.end > start)


_SIZE_UNITS = {"bytes": 1, "kbytes": 1e3, "mbytes": 1e6, "gbytes": 1e9}


def parse_catalog(xml: bytes) -> List[CatalogFile]:
    """Every EBAS file of a THREDDS catalogue document."""
    root = ET.fromstring(xml)
    files = []
    for node in root.iter():
        if not node.tag.endswith("}dataset") or "urlPath" not in node.attrib:
            continue
        size = 0.0
        for child in node:
            if child.tag.endswith("}dataSize"):
                unit = _SIZE_UNITS.get(child.attrib.get("units", "bytes").lower(), 1)
                size = float(child.text or 0) * unit
        entry = parse_name(node.attrib["name"], node.attrib["urlPath"], size)
        if entry is not None:
            files.append(entry)
    return files


class Catalog:
    """The THREDDS catalogue, fetched on first use and again after :data:`CATALOG_TTL`."""

    def __init__(self, url: str = CATALOG_URL):
        """A catalogue read from ``url``."""
        self.url = url
        self._files: List[CatalogFile] | None = None
        self._fetched = 0.0

    def files(self) -> List[CatalogFile]:
        """Every file of the catalogue."""
        if self._files is None or time.monotonic() - self._fetched > CATALOG_TTL:
            raw = read_bytes(self.url, retries=5, backoff=10.0, timeout=300.0)
            if raw is None:
                raise RuntimeError(f"ebas: could not read the catalogue {self.url}")
            self._files = parse_catalog(raw)
            self._fetched = time.monotonic()
            logger.info(f"ebas: {len(self._files)} file(s) in the catalogue")
        return self._files

    def files_for(self, year: int) -> List[CatalogFile]:
        """The aerosol files whose period meets ``year``."""
        start, end = pd.Timestamp(f"{year}-01-01"), pd.Timestamp(f"{year + 1}-01-01")
        return [f for f in self.files() if is_candidate(f) and overlaps(f, start, end)]


def settled(year: int, now: pd.Timestamp | None = None) -> bool:
    """Whether a year's level-2 data are in: from 1 October of the next year.

    Args:
        year: The data year.
        now: The current time; defaults to now.
    """
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now >= pd.Timestamp(f"{year + 1}-10-01")


def component_family(component: str) -> str | None:
    """The group of a component; None for an instrument's auxiliary variables."""
    if component in AUXILIARY:
        return None
    if any(word in component for word in _OPTICAL_WORDS):
        return "optical"
    if any(word in component for word in _NUMBER_WORDS):
        return "number"
    return "composition"


def _normalise(metadata: Dict) -> Dict[str, str]:
    """EBAS metadata keyed the way variable attributes are: ``ebas_station_code``.

    The per-interval JSON of older files spells keys ``Station code``; newer files use the
    attribute spelling in both places.
    """
    out = {}
    for key, value in metadata.items():
        name = key if key.startswith("ebas_") else "ebas_" + key.strip().lower().replace(" ", "_")
        out[KEY_ALIASES.get(name, name)] = "" if value is None else str(value)
    return out


def _json(text) -> Dict:
    try:
        parsed = json.loads(str(text))
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _number(text: str) -> float:
    """The leading number of ``"700.0 m"``; NaN if there is none."""
    match = re.match(r"\s*([-+]?\d+(?:\.\d*)?(?:[eE][-+]?\d+)?)", text or "")
    return float(match.group(1)) if match else np.nan


def _sample_bounds(ds: xr.Dataset) -> Tuple[np.ndarray, np.ndarray]:
    """Start and end of every sample, datetime64[ns]."""
    if "time_bnds" in ds:
        bounds = ds["time_bnds"].values
        if bounds.dtype.kind != "M":
            # Undecoded: EBAS writes days since 1900-01-01.
            bounds = _DAYS_1900 + np.round(bounds * 86400e9).astype("int64").astype("m8[ns]")
        return bounds[:, 0].astype("datetime64[ns]"), bounds[:, 1].astype("datetime64[ns]")
    times = ds["time"].values.astype("datetime64[ns]")
    return times, times


def _data_variables(ds: xr.Dataset) -> List[str]:
    return [
        name
        for name, var in ds.data_vars.items()
        if "time" in var.dims
        and name not in ("time_bnds",)
        and not name.endswith(("_qc", "_ebasmetadata"))
    ]


def _flags(ds: xr.Dataset, name: str, extra: Tuple[str, ...], rows: np.ndarray) -> np.ndarray:
    """The flags of variable ``name`` as ``(*extra, flag, time)`` int16, 0 where unset."""
    qc = ds.get(f"{name}_qc")
    shape = tuple(ds.sizes[d] for d in extra)
    if qc is None:
        return np.zeros((*shape, 0, rows.size), dtype="int16")
    flag_dims = [d for d in qc.dims if d not in extra and d != "time"]
    values = qc.isel(time=rows).transpose(*extra, *flag_dims, "time").values
    values = values.reshape(*shape, -1, rows.size)
    values = np.where(np.isfinite(values), values, 0)
    return values.astype("int16")


def _characteristic(ds: xr.Dataset, extra: Tuple[str, ...], combo: Tuple[int, ...]) -> Dict:
    labels, out = [], {"wavelength": np.nan, "diameter": np.nan, "location": ""}
    for dim, i in zip(extra, combo):
        value = ds[dim].values[i] if dim in ds.coords else i
        text = value.decode() if isinstance(value, bytes) else str(value)
        labels.append(f"{dim}={text}")
        if dim.lower() == "wavelength":
            out["wavelength"] = float(value)
        elif dim == "D":
            out["diameter"] = float(value)
        elif dim.lower() == "location":
            out["location"] = text
    out["characteristic"] = ";".join(labels)
    return out


def read_file(
    path: str | pathlib.Path, start: pd.Timestamp, end: pd.Timestamp
) -> Tuple[str | None, pd.DataFrame, pd.DataFrame]:
    """The samples of one EBAS file that start in ``[start, end)``.

    Args:
        path: The NetCDF file.
        start: First sample start, inclusive.
        end: Last sample start, exclusive.

    Returns:
        The file's family (one of :data:`FAMILIES`; None if it holds no aerosol variable),
        its rows (``time``, ``time_end``, ``series_id``, ``value`` and the flags, missing
        values dropped) and its series (one row per series with rows, columns
        :data:`SERIES_COLUMNS`).
    """
    path = pathlib.Path(path)
    entry = parse_name(path.name)
    empty = pd.DataFrame(columns=["time", "time_end", "series_id", "value", *FLAG_COLUMNS])
    with xr.open_dataset(path, decode_timedelta=False) as ds:
        file_meta = _normalise(_json(ds.attrs.get("ebas_metadata", "{}")))
        file_meta.update({k: str(v) for k, v in ds.attrs.items() if k.startswith("ebas_")})
        starts, ends = _sample_bounds(ds)
        rows = np.flatnonzero(
            (starts >= np.datetime64(start, "ns")) & (starts < np.datetime64(end, "ns"))
        )
        frames, series, families = [], [], Counter()
        for name in _data_variables(ds):
            var = ds[name]
            extra = tuple(d for d in var.dims if d != "time")
            interval = ds.get(f"{name}_ebasmetadata")
            values = var.isel(time=rows).transpose(*extra, "time").values if rows.size else None
            flags = _flags(ds, name, extra, rows) if rows.size else None
            for combo in np.ndindex(*(ds.sizes[d] for d in extra)):
                meta = dict(file_meta)
                if interval is not None:
                    texts = interval.transpose(*extra, ...).values[combo].ravel()
                    if texts.size:
                        meta.update(_normalise(_json(texts[-1])))
                meta.update({k: str(v) for k, v in var.attrs.items() if k.startswith("ebas_")})
                matrix = meta.get("ebas_matrix", entry.matrix if entry else "")
                if not (is_aerosol_matrix(matrix) or matrix == "instrument"):
                    continue
                component = meta.get("ebas_component", name)
                family = component_family(component)
                if family is not None:
                    families[family] += 1
                if values is None:
                    continue
                value = values[combo]
                keep = np.isfinite(value)
                if not keep.any():
                    continue
                char = _characteristic(ds, extra, combo)
                series_id = f"{path.name}#{name}#{char['characteristic']}"
                frame = pd.DataFrame(
                    {
                        "time": starts[rows][keep],
                        "time_end": ends[rows][keep],
                        "series_id": series_id,
                        "value": value[keep].astype("float64"),
                    }
                )
                set_flags = flags[combo][:, keep]
                if set_flags.shape[0] > MAX_FLAGS and set_flags[MAX_FLAGS:].any():
                    logger.warning(
                        f"ebas: {path.name} {name} has more than {MAX_FLAGS} flags on some "
                        f"values; only the first {MAX_FLAGS} are kept"
                    )
                for i, column in enumerate(FLAG_COLUMNS):
                    frame[column] = (
                        set_flags[i] if i < set_flags.shape[0] else np.zeros(keep.sum(), "int16")
                    )
                frames.append(frame)
                lat = meta.get("ebas_measurement_latitude") or meta.get("ebas_station_latitude")
                lon = meta.get("ebas_measurement_longitude") or meta.get("ebas_station_longitude")
                alt = meta.get("ebas_measurement_altitude") or meta.get("ebas_station_altitude")
                series.append(
                    {
                        "series_id": series_id,
                        "file_name": path.name,
                        "variable": name,
                        **{key: meta.get(src, "") for key, src in SERIES_FIELDS.items()},
                        "matrix": matrix,
                        "component": component,
                        **char,
                        "latitude": _number(lat or ""),
                        "longitude": _number(lon or ""),
                        "altitude": _number(alt or ""),
                        "measurement_height": _number(meta.get("ebas_measurement_height", "")),
                        "license": meta.get("ebas_data_license")
                        or str(ds.attrs.get("license", "")),
                        "doi": str(ds.attrs.get("doi", "")),
                        "citation": str(ds.attrs.get("citation", "")),
                    }
                )
    if families:
        family = families.most_common(1)[0][0]
    elif frames:
        family = INSTRUMENT_FAMILY.get(entry.instrument if entry else "", "composition")
    else:
        family = None
    rows_out = pd.concat(frames, ignore_index=True) if frames else empty
    return family, rows_out, pd.DataFrame(series, columns=list(SERIES_COLUMNS))


def year_tables(
    paths: Iterable[str | pathlib.Path], year: int
) -> Dict[str, Tuple[pd.DataFrame, pd.DataFrame]]:
    """Every file's rows of ``year``, grouped by family.

    Returns:
        ``{family: (rows, series)}`` for the families with rows; rows ordered by time,
        then series id.
    """
    start, end = pd.Timestamp(f"{year}-01-01"), pd.Timestamp(f"{year + 1}-01-01")
    rows: Dict[str, List[pd.DataFrame]] = {}
    series: Dict[str, List[pd.DataFrame]] = {}
    for path in paths:
        try:
            family, file_rows, file_series = read_file(path, start, end)
        except (OSError, ValueError, KeyError) as exc:
            # A file the catalogue serves but that cannot be read stays unreadable: failing
            # the year for it would stop the lane there for good.
            logger.warning(f"ebas: skipped unreadable {pathlib.Path(path).name}: {exc}")
            continue
        if family is None or file_rows.empty:
            continue
        rows.setdefault(family, []).append(file_rows)
        series.setdefault(family, []).append(file_series)
    out = {}
    for family in FAMILIES:
        if family not in rows:
            continue
        table = pd.concat(rows[family], ignore_index=True)
        # Sorted on integer codes: sorting tens of millions of long id strings is slow.
        codes, _ = pd.factorize(table["series_id"], sort=True)
        order = np.lexsort((codes, table["time"].to_numpy("datetime64[ns]")))
        table = table.iloc[order].reset_index(drop=True)
        out[family] = (table, pd.concat(series[family], ignore_index=True))
    return out


def _series_variable(values: pd.Series, column: str) -> np.ndarray:
    if column in NUMERIC_SERIES:
        return values.to_numpy("float64")
    return values.fillna("").astype(str).to_numpy(object)


def to_dataset(
    rows: pd.DataFrame, series: pd.DataFrame, stored_ids: np.ndarray, start: int
) -> xr.Dataset:
    """One family's year in the store's layout, given the series the group already has.

    Args:
        rows: The year's rows, from :func:`year_tables`.
        series: The year's series.
        stored_ids: ``series_id`` as stored in the group, in order.
        start: The group's length on ``observation``.

    Returns:
        Variables on ``observation``, on ``series`` (series new to the group only) and on
        ``day``.
    """
    known = pd.Index(stored_ids)
    series = series.drop_duplicates("series_id", keep="first")
    new = series[~series["series_id"].isin(known)]
    index = known.append(pd.Index(new["series_id"]))
    series_index = index.get_indexer(rows["series_id"])
    if (series_index < 0).any():
        raise ValueError("ebas: rows of a series not in the series table")
    times = rows["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    obs = "observation"
    ds = xr.Dataset(
        {
            "time": (obs, times),
            "time_end": (obs, rows["time_end"].to_numpy("datetime64[ns]")),
            "series_index": (obs, series_index.astype("int32")),
            "value": (obs, rows["value"].to_numpy("float64")),
            **{c: (obs, rows[c].to_numpy("int16")) for c in FLAG_COLUMNS},
            **{c: ("series", _series_variable(new[c], c)) for c in SERIES_COLUMNS},
            "day_date": ("day", day_dates),
            "day_start": ("day", (start + day_first).astype("int64")),
            "day_count": ("day", day_counts.astype("int64")),
        }
    )
    ds.attrs.update(STORE_ATTRS)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def _stored(repo: icechunk.Repository, group: str) -> Tuple[np.ndarray, int]:
    """A group's ``series_id`` and its length on ``observation``; empty if not created."""
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return np.array([], dtype=object), 0
    if "series_id" not in node:
        return np.array([], dtype=object), 0
    return np.asarray(node["series_id"][:], dtype=object), int(node["time"].shape[0])


def _prefixed(family: str, table: pd.DataFrame, kind: str) -> Dict[str, Tuple[str, np.ndarray]]:
    dim = f"{family}_{kind}"
    out = {}
    for column in table.columns:
        values = table[column]
        if values.dtype.kind in "OU":
            array = values.fillna("").astype(str).to_numpy(object)
        else:
            array = values.to_numpy()
        out[f"{family}__{kind}__{column}"] = (dim, array)
    return out


def _unprefixed(processed: xr.Dataset, family: str, kind: str) -> pd.DataFrame:
    prefix = f"{family}__{kind}__"
    return pd.DataFrame(
        {
            name[len(prefix) :]: processed[name].values
            for name in processed
            if name.startswith(prefix)
        }
    )


class EBASProvider(BaseProvider):
    """One calendar year of EBAS aerosol data into ``bkr/obs/ebas.icechunk``.

    Args:
        config: The configuration; defaults to the process-wide one.
        catalog: The THREDDS catalogue; a fresh :class:`Catalog` by default.
    """

    name = "ebas"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(self, config=None, catalog: Catalog | None = None):
        """A provider listing files through ``catalog``."""
        super().__init__(config=config)
        self.catalog = catalog if catalog is not None else Catalog()

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where downloaded files are kept."""
        return self.config.data_dir / "ebas" / "files"

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years not in the root ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y}" not in done]

    def _prune_cache(self, entries: List[CatalogFile], year_start: pd.Timestamp) -> None:
        """Drop cached files that ended before ``year_start`` or left the catalogue."""
        if not self.cache_dir.exists():
            return
        current = {e.name: e for e in entries}
        for path in self.cache_dir.glob("*.nc"):
            entry = current.get(path.name)
            if entry is None or (entry.end is not None and entry.end <= year_start):
                path.unlink(missing_ok=True)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The year's files, downloaded into the cache, once the year has settled."""
        year = naive_utc(it).year
        if not settled(year):
            logger.debug(f"{self.name}: {year} has not settled yet")
            return []
        self._prune_cache(self.catalog.files(), pd.Timestamp(f"{year}-01-01"))
        entries = self.catalog.files_for(year)
        if not entries:
            return [EMPTY_SOURCE]
        urls = [FILE_URL + e.url_path for e in entries]
        started = time.monotonic()
        paths = download_many(
            urls, self.cache_dir, workers=DOWNLOAD_WORKERS, retries=5, backoff=5.0, timeout=600
        )
        if len(paths) != len(urls):
            raise RuntimeError(
                f"{self.name}: downloaded {len(paths)} of {len(urls)} file(s) for {year}"
            )
        logger.info(
            f"{self.name}: {len(paths)} file(s) ({sum(e.size for e in entries) / 1e9:.1f} GB) "
            f"for {year} in {time.monotonic() - started:.0f} s"
        )
        return [str(p) for p in paths]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The year's rows and series of every family, as ``<family>__{row,series}__<col>``.

        The series indices depend on what each group already holds, so the tables are
        finished by :meth:`write_to_icechunk`.
        """
        year = naive_utc(it).year
        paths = [p for p in input_files if p != EMPTY_SOURCE]
        started = time.monotonic()
        tables = year_tables(paths, year)
        data = {}
        for family, (rows, series) in tables.items():
            data.update(_prefixed(family, rows, "row"))
            data.update(_prefixed(family, series, "series"))
        ds = xr.Dataset(data)
        ds.attrs["ebas_year"] = f"{year}"
        counts = {f: len(t[0]) for f, t in tables.items()}
        logger.info(
            f"{self.name}: {counts or 'no'} row(s) from {len(paths)} file(s) for {year} in "
            f"{time.monotonic() - started:.0f} s"
        )
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append each family's rows to its group, then record the year at the root.

        Returns:
            True if any rows were written.
        """
        year = processed.attrs["ebas_year"]
        written = False
        for family in FAMILIES:
            rows = _unprefixed(processed, family, "row")
            if rows.empty:
                continue
            series = _unprefixed(processed, family, "series")
            stored_ids, start = _stored(repo, family)
            written |= multidim.append_partition(
                repo,
                to_dataset(rows, series, stored_ids, start),
                year,
                label=f"{self.name}/{family}",
                group=family,
            )
        multidim.mark_written(repo, year, label=self.name)
        if not written:
            logger.info(f"{self.name}: {year} has no new aerosol rows; recorded")
        return written


def open_ebas(
    start,
    end,
    group: str = "optical",
    component: str | Iterable[str] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """One group's values with sample starts between two times, with their series' attributes.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First sample start, UTC, inclusive.
        end: Last sample start, UTC, exclusive.
        group: ``optical``, ``number`` or ``composition``.
        component: Keep only these EBAS components, e.g.
            ``"aerosol_light_scattering_coefficient"``.
        bbox: Keep only series inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, ``time_end``, ``value``, the flags and
        the series' attributes, ordered by time.
    """
    if group not in FAMILIES:
        raise ValueError(f"ebas: group must be one of {FAMILIES}, not {group!r}")
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    node = zarr.open_group(session.store, path=group, mode="r")
    store = xr.open_zarr(session.store, group=group, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(node["day_start"][:])[wanted]
    count = np.asarray(node["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    obs = store[list(OBS_COLUMNS)]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    series = store[list(SERIES_COLUMNS)].load()
    index = obs["series_index"].values.astype("int64")
    if component is not None:
        wanted_components = {component} if isinstance(component, str) else set(component)
        keep &= np.isin(series["component"].values[index], list(wanted_components))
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
    "CATALOG_URL",
    "Catalog",
    "CatalogFile",
    "EBASProvider",
    "FAMILIES",
    "FIRST_YEAR",
    "STORE_PREFIX",
    "component_family",
    "is_candidate",
    "open_ebas",
    "parse_catalog",
    "parse_name",
    "read_file",
    "settled",
    "to_dataset",
    "year_tables",
]

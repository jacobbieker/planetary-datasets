"""FLUXNET (2025 release, ONEFlux v1.3) eddy-covariance fluxes and meteorology.

The FLUXNET Shuttle (https://data.fluxnet.org, https://github.com/fluxnet/shuttle) gathers
the FLUXNET products the regional networks (AmeriFlux, ICOS, the European Fluxes
Database, ChinaFlux, JapanFlux, KoFlux, OzFlux/TERN, SAEON, ...) make with ONEFlux
(Pastorello et al. 2020, https://doi.org/10.1038/s41597-020-0534-3). Each site is one
zip, ``<NET>_<SITE>_FLUXNET_<Y0>-<Y1>_v1.3_r<R>.zip``, holding:

* ``FLUXMET_{HH,HR,DD,WW,MM,YY}``: the flux and meteorological record, half-hourly (HH)
  or hourly (HR, a few sites) and aggregated to day, week, month and year. Columns are
  the FP-standard names (``NEE_VUT_REF``, ``LE_F_MDS``, ``TA_F``, ``SWC_F_MDS_1`` ...),
  each with its ``_QC`` flag where ONEFlux makes one; -9999 is missing.
* ``ERA5_*``: ERA5 downscaled to the site, 1981-2025. That is model data and is not
  stored here (the ``*_ERA`` columns ONEFlux uses for gap-filling inside FLUXMET are).
* ``BIF`` and ``BIFVARINFO_*``: site metadata (position, IGBP class, climate, canopy
  height, team, references ...) and per-variable units, definitions and heights.

Times in the files are local standard time (no daylight saving). They are stored in UTC,
using the site's ``UTC_OFFSET`` from the BIF, and ``time`` is the start of the averaging
period: 30 min (HH) or 60 min (HR) for ``hh``, the site's local-standard-time day for
``dd`` (so a ``dd`` row starts at local midnight, in UTC).

Every FLUXMET column is kept (lossless): the union over sites is a few hundred columns
per resolution, most of them variants of a handful of quantities (``_VUT``/``_CUT``
u*-threshold families, ``_REF``/``_MEAN``/percentiles, ``_NT``/``_DT`` partitioning,
soil layers ``_1`` ... ``_n``). A curated subset would have to pick among methods users
deliberately compare, and the ragged layout costs little for a column a site lacks (NaN
compresses to almost nothing). A column is stored as float32 when every published value
of it, in every site, has at most six significant digits (float32 then reproduces the
published text when printed to six digits, or through :func:`restore_decimal`);
otherwise float64, as for the few columns some sites publish with full float64 digits.
QC flags are kept as published (float: daily flags are fractions of good-quality
half-hours). A few files write a literal ``nan``; it is read as missing like -9999.

Layout. One store, two groups, ``hh`` (HH and HR sites together) and ``dd``, each flat
like :mod:`~planetary_datasets.providers.observations.openaq`:

* ``observation``: ``time`` (UTC, period start), ``site_index`` (row on ``site``) and the
  FLUXMET columns under their FLUXNET names. Within a month rows are ordered by time,
  then site; months are written in time order.
* ``site``: one row per site: id, name, network, position, elevation, IGBP class,
  climate, UTC offset, time resolution, product name and ONEFlux version, the
  per-variable measurement heights and the BIF metadata as JSON (contact e-mail and
  postal addresses left out).
* ``day``: ``day_date``, ``day_start``, ``day_count`` per UTC day written, so
  :func:`open_fluxnet` reads only the days asked for.

Source and partitions. The zips are read from a directory (``data_dir/fluxnet`` by
default, or ``source=``), never unpacked: each site's FLUXMET files are parsed once into a
parquet cache (one file per site and UTC year, a row group per month; about 7.5 MB per
site-year, ~50 GB for the 6,400 site-years of the release), then each calendar year is
written a month at a time for both groups. A year is one partition
(all 24 group-months in the ledgers); the monthly commits bound the memory a year needs
and let an interrupted year resume. Years must be written in time order.

Refreshing. There are no credentials involved: the Shuttle downloads anonymously
(AmeriFlux logs an optional name, e-mail and intended use). To refresh, run
``fluxnet-shuttle listall`` then ``fluxnet-shuttle download -f <snapshot>.csv -o
<data_dir>/fluxnet --quiet``, and rebuild the store: a release revises earlier years too,
and the site table and ledger are fixed when the store is created, so a source whose
sites differ from the store's is refused rather than appended.

Licence: CC-BY-4.0, with per-site citation and per-network acknowledgement required
(see :data:`STORE_ATTRS` and each zip's ``DATA_POLICY_LICENSE_AND_INSTRUCTIONS.txt``).
"""

from __future__ import annotations

import contextlib
import csv
import fcntl
import hashlib
import io
import json
import os
import pathlib
import re
import zipfile
from concurrent.futures import ProcessPoolExecutor
from typing import Dict, Iterable, Iterator, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.memory import memory_guard
from planetary_datasets.providers.observations._points import naive_utc

STORE_PREFIX = "bkr/obs/fluxnet.icechunk"
RELEASE = "FLUXNET 2025 release (ONEFlux v1.3)"
#: First and last UTC years any site of the release covers (local-to-UTC shifts included).
FIRST_YEAR = 1990
LAST_YEAR = 2026
NULL_VALUE = -9999.0
#: Text read as missing: the -9999 code, and the literal "nan" a few sites carry.
MISSING_TEXT = ["-9999", "-9999.0", "-9999.00", "nan", "NaN", "NAN", ""]
NS = "datetime64[ns]"
#: Processes parsing site zips into the cache.
CACHE_WORKERS = 4
#: UTC offsets (hours) of sites whose BIF has no ``UTC_OFFSET``. ID-PaD (JapanFlux,
#: Palangkaraya, Central Kalimantan) keeps Western Indonesian Time, UTC+7.
UTC_OFFSET_FALLBACK = {"ID-PaD": 7.0}
#: The two resolutions stored, as groups of the store.
GROUPS = ("hh", "dd")
#: Store groups to the FLUXMET file resolutions they hold.
GROUP_RESOLUTIONS = {"hh": ("HH", "HR"), "dd": ("DD",)}
#: Significant digits float32 reproduces exactly (FLT_DIG).
FLOAT32_DIGITS = 6

ZIP_PATTERN = re.compile(
    r"^(?P<network>[A-Z0-9]+)_(?P<site>[A-Z]{2}-[A-Za-z0-9]{3})_FLUXNET_"
    r"(?P<first>\d{4})-(?P<last>\d{4})_v(?P<version>[0-9.]+)_r(?P<release>\d+)\.zip$"
)

#: BIF variables left out of the ``bif_json`` kept per site: personal contact details.
PRIVATE_BIF = {
    "TEAM_MEMBER_EMAIL",
    "TEAM_MEMBER_ADDRESS",
    "TEAM_CONTACT_EMAIL",
    "SHIPPING_ADDRESS",
}

#: BIF variables kept as their own site variables, by the name stored.
SITE_FIELDS = {
    "SITE_NAME": "site_name",
    "COUNTRY": "country",
    "NETWORK": "network_name",
    "PRODUCT_SOURCE_NETWORK": "source_network",
    "LOCATION_LAT": "latitude",
    "LOCATION_LONG": "longitude",
    "LOCATION_ELEV": "elevation",
    "IGBP": "igbp",
    "CLIMATE_KOEPPEN": "climate_koeppen",
    "MAT": "mean_annual_temperature",
    "MAP": "mean_annual_precipitation",
    "HEIGHTC": "canopy_height",
    "UTC_OFFSET": "utc_offset_hours",
    "PRODUCT_TIME_RESOLUTION": "time_resolution",
    "PRODUCT_FIRST_YEAR": "first_year",
    "PRODUCT_LAST_YEAR": "last_year",
    "PRODUCT_NAME": "product_name",
    "PRODUCT_ONEFLUX_VERSION": "oneflux_version",
    "PRODUCT_PROCESSING_CENTER": "processing_center",
    "PRODUCT_PROCESSING_DATE": "processing_date",
    "URL_AMERIFLUX": "url_ameriflux",
}
NUMERIC_FIELDS = (
    "latitude",
    "longitude",
    "elevation",
    "mean_annual_temperature",
    "mean_annual_precipitation",
    "canopy_height",
    "utc_offset_hours",
    "first_year",
    "last_year",
)
SITE_COLUMNS = (
    "site_id",
    "network",
    *SITE_FIELDS.values(),
    "measurement_heights",
    "bif_json",
    "first_time",
    "last_time",
)

SITE_DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "site_id": {"long_name": "FLUXNET site code (CC-XXX)"},
    "network": {"long_name": "source-network code of the zip (AMF, ICOS, EUF, TERN, ...)"},
    "site_name": {"long_name": "site name"},
    "country": {"long_name": "country"},
    "network_name": {"long_name": "regional network(s) the site belongs to"},
    "source_network": {"long_name": "network that prepared the data for ONEFlux"},
    "latitude": {"units": "degrees_north", "long_name": "tower latitude (latest LOCATION)"},
    "longitude": {"units": "degrees_east", "long_name": "tower longitude (latest LOCATION)"},
    "elevation": {"units": "m", "long_name": "site elevation above sea level"},
    "igbp": {"long_name": "IGBP land-cover class (latest)"},
    "climate_koeppen": {"long_name": "Koeppen climate class"},
    "mean_annual_temperature": {"units": "degC", "long_name": "mean annual temperature"},
    "mean_annual_precipitation": {"units": "mm", "long_name": "mean annual precipitation"},
    "canopy_height": {"units": "m", "long_name": "canopy height (latest HEIGHTC)"},
    "utc_offset_hours": {
        "units": "hours",
        "long_name": "offset of the source's local standard time from UTC; times here are UTC",
    },
    "time_resolution": {"long_name": "HH (half-hourly) or HR (hourly) sub-daily record"},
    "first_year": {"long_name": "first year of the product, local time"},
    "last_year": {"long_name": "last year of the product, local time"},
    "product_name": {"long_name": "FLUXNET zip the site was read from"},
    "oneflux_version": {"long_name": "ONEFlux version that made the product"},
    "processing_center": {"long_name": "ONEFlux processing centre"},
    "processing_date": {"long_name": "processing date, YYYYMMDD"},
    "url_ameriflux": {"long_name": "AmeriFlux site page"},
    "measurement_heights": {
        "long_name": "JSON of sub-daily variable name to measurement height (m), latest record",
    },
    "bif_json": {
        "long_name": "the site's BIF metadata as JSON: a list of {group, values} records; "
        "contact e-mail and postal addresses left out",
    },
    "first_time": {"long_name": "first row of the site in this group, UTC"},
    "last_time": {"long_name": "last row of the site in this group, UTC"},
}
OBS_DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "start of the averaging period, UTC"},
    "site_index": {"long_name": "row of this observation's site on the site dimension"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

LICENSE = (
    "CC-BY-4.0 (https://creativecommons.org/licenses/by/4.0/). Attribution is required "
    "with every use: cite each site's FLUXNET product (with its PID/DOI, from the Shuttle "
    "metadata, the AmeriFlux site pages, the ICOS Carbon Portal or the OzFlux portal) and "
    "acknowledge: 'FLUXNET data products were produced and harmonized by eddy covariance "
    "regional networks and data processing centers, including AmeriFlux, ChinaFlux, "
    "European Fluxes Database, ICOS, JapanFlux, KoFlux, OzFlux, SAEON, and TERN. These "
    "products also include a modified version of ERA5 hourly data provided by the "
    "Copernicus Climate Change Service.' Network-specific additions apply for AMF, CNF, "
    "JPF, OZF and TERN sites; see DATA_POLICY_LICENSE_AND_INSTRUCTIONS.txt in any zip."
)
STORE_ATTRS = {
    "title": "FLUXNET eddy-covariance fluxes and meteorology (FLUXMET), 2025 release",
    "source": "FLUXNET Shuttle, https://data.fluxnet.org (site zips, ONEFlux v1.3)",
    "references": "Pastorello et al. (2020), https://doi.org/10.1038/s41597-020-0534-3",
    "license": LICENSE,
    "comment": (
        "Times are UTC period starts, converted from local standard time with each site's "
        "UTC_OFFSET. -9999 is stored as NaN. The ERA5 downscaled files are not included."
    ),
}


class SourceChangedError(RuntimeError):
    """The zips no longer match the site table the store was created with."""


# --------------------------------------------------------------------------- parsing


def find_zips(source: pathlib.Path) -> Dict[str, pathlib.Path]:
    """One zip per site in ``source``: site id to path.

    Browser re-downloads (``name (1).zip``) and files not named like a FLUXNET product are
    ignored. A site with several zips keeps the newest (version, release, last year).
    """
    best: Dict[str, Tuple[tuple, pathlib.Path]] = {}
    for path in sorted(pathlib.Path(source).glob("*_FLUXNET_*.zip")):
        match = ZIP_PATTERN.match(path.name)
        if match is None:
            logger.debug(f"fluxnet: ignoring {path.name}")
            continue
        key = (
            tuple(int(p) for p in match["version"].split(".")),
            int(match["release"]),
            int(match["last"]),
            -int(match["first"]),
        )
        site = match["site"]
        if site in best and best[site][0] >= key:
            logger.warning(f"fluxnet: {site}: keeping {best[site][1].name}, not {path.name}")
            continue
        if site in best:
            logger.warning(f"fluxnet: {site}: keeping {path.name}, not {best[site][1].name}")
        best[site] = (key, path)
    return {site: best[site][1] for site in sorted(best)}


def _member(archive: zipfile.ZipFile, kind: str) -> str | None:
    """The member whose name has ``_FLUXNET_<kind>_``, if any."""
    names = [n for n in archive.namelist() if f"_FLUXNET_{kind}_" in pathlib.PurePosixPath(n).name]
    return names[0] if names else None


def read_bif(raw: bytes) -> pd.DataFrame:
    """A BIF (or BIFVARINFO) file as a frame of GROUP_ID, VARIABLE_GROUP, VARIABLE, DATAVALUE.

    Columns are found by header name: some sites order them differently.
    """
    text = raw.decode("utf-8", errors="replace")
    rows = list(csv.reader(io.StringIO(text)))
    if not rows:
        return pd.DataFrame(columns=["GROUP_ID", "VARIABLE_GROUP", "VARIABLE", "DATAVALUE"])
    header = [h.strip().upper() for h in rows[0]]
    frame = pd.DataFrame([r for r in rows[1:] if len(r) == len(header)], columns=header)
    return frame[["GROUP_ID", "VARIABLE_GROUP", "VARIABLE", "DATAVALUE"]]


def _latest(bif: pd.DataFrame, variable: str) -> str:
    """The value of ``variable`` in its last group (BIF groups are listed oldest first)."""
    values = bif.loc[bif["VARIABLE"] == variable, "DATAVALUE"]
    return str(values.iloc[-1]).strip() if len(values) else ""


def site_metadata(bif: pd.DataFrame) -> Dict[str, object]:
    """The :data:`SITE_FIELDS` and ``bif_json`` of a site from its BIF."""
    fields: Dict[str, object] = {name: _latest(bif, var) for var, name in SITE_FIELDS.items()}
    for name in NUMERIC_FIELDS:
        value = pd.to_numeric(fields[name], errors="coerce")
        fields[name] = float(value) if pd.notna(value) else float("nan")
    groups = []
    public = bif[~bif["VARIABLE"].isin(PRIVATE_BIF)]
    for (_, group), rows in public.groupby(["GROUP_ID", "VARIABLE_GROUP"], sort=False):
        values: Dict[str, str] = {}
        for variable, value in zip(rows["VARIABLE"], rows["DATAVALUE"]):
            values[variable] = value
        groups.append({"group": group, "values": values})
    fields["bif_json"] = json.dumps(groups, ensure_ascii=False)
    return fields


def variable_info(raw: bytes) -> Tuple[Dict[str, Dict[str, str]], Dict[str, str]]:
    """Units and definitions, and measurement heights, from a BIFVARINFO file.

    Returns:
        Column name to ``{"units", "long_name"}`` (the first record of each), and column
        name to its latest ``VAR_INFO_HEIGHT``.
    """
    info: Dict[str, Dict[str, str]] = {}
    heights: Dict[str, str] = {}
    bif = read_bif(raw)
    for _, rows in bif.groupby("GROUP_ID", sort=False):
        values = dict(zip(rows["VARIABLE"], rows["DATAVALUE"]))
        name = values.get("VAR_INFO_VARNAME")
        if not name:
            continue
        entry = info.setdefault(name, {})
        if values.get("VAR_INFO_UNIT") and "units" not in entry:
            entry["units"] = values["VAR_INFO_UNIT"]
        if values.get("VAR_INFO_DEFINITION") and "long_name" not in entry:
            entry["long_name"] = values["VAR_INFO_DEFINITION"]
        if values.get("VAR_INFO_HEIGHT"):
            heights[name] = values["VAR_INFO_HEIGHT"]
    return info, heights


def _scale(x: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
    """``x`` scaled to :data:`FLOAT32_DIGITS` digits before the point, and the power used."""
    with np.errstate(divide="ignore", invalid="ignore"):
        exponent = np.floor(np.log10(np.abs(x)))
    k = np.where(np.isfinite(exponent), (FLOAT32_DIGITS - 1) - exponent, 0)
    # Multiply by an exact power of ten, or divide by one, never by an inexact 10**-n.
    scaled = np.where(k >= 0, x * 10.0 ** np.maximum(k, 0), x / 10.0 ** np.maximum(-k, 0))
    return scaled, k


def float32_exact(values: np.ndarray) -> bool:
    """True when every finite value has at most :data:`FLOAT32_DIGITS` significant digits.

    Such a value, parsed from its decimal text, survives float32: printed to that many
    digits (or passed through :func:`restore_decimal`) it is the published text again.
    """
    x = np.asarray(values, dtype="float64")
    x = x[np.isfinite(x) & (x != 0)]
    if x.size == 0:
        return True
    scaled, _ = _scale(x)
    return bool(np.all(np.abs(scaled - np.rint(scaled)) <= 1e-6))


def restore_decimal(values: np.ndarray) -> np.ndarray:
    """float32 values of :func:`float32_exact` data as the float64 their text parses to."""
    x = np.asarray(values, dtype="float64")
    scaled, k = _scale(x)
    whole = np.rint(scaled)
    out = np.where(k >= 0, whole / 10.0 ** np.maximum(k, 0), whole * 10.0 ** np.maximum(-k, 0))
    return np.where(np.isfinite(x) & (x != 0), out, x)


def read_fluxmet(raw: bytes, utc_offset_hours: float, daily: bool) -> pd.DataFrame:
    """A FLUXMET CSV as ``time`` (UTC period start) and float64 columns (NaN for -9999).

    Args:
        raw: The CSV's bytes.
        utc_offset_hours: The site's offset of local standard time from UTC.
        daily: Whether the file is daily (``TIMESTAMP`` YYYYMMDD) rather than sub-daily
            (``TIMESTAMP_START``/``TIMESTAMP_END`` YYYYMMDDHHMM).

    Returns:
        Rows in file order, those with every value missing dropped.
    """
    frame = pd.read_csv(
        io.BytesIO(raw),
        na_values=MISSING_TEXT,
        keep_default_na=False,
        engine="c",
        low_memory=False,
    )
    frame.columns = [c.strip() for c in frame.columns]
    stamp, fmt, drop = (
        ("TIMESTAMP", "%Y%m%d", ["TIMESTAMP"])
        if daily
        else ("TIMESTAMP_START", "%Y%m%d%H%M", ["TIMESTAMP_START", "TIMESTAMP_END"])
    )
    local = pd.to_datetime(frame[stamp].astype("int64").astype(str), format=fmt)
    offset = pd.to_timedelta(round(utc_offset_hours * 60), unit="min")
    values = frame.drop(columns=[c for c in drop if c in frame.columns])
    bad = [c for c in values.columns if values[c].dtype.kind not in "fiu"]
    if bad:
        values[bad] = values[bad].apply(pd.to_numeric, errors="raise")
    values = values.astype("float64")
    keep = values.notna().any(axis=1).to_numpy()
    out = pd.concat([pd.DataFrame({"time": (local - offset).to_numpy(NS)}), values], axis=1)[keep]
    return out.reset_index(drop=True)


def _write_years(
    rows: pd.DataFrame, exact: Dict[str, bool], out_dir: pathlib.Path, index: int
) -> None:
    """``rows`` to ``out_dir/<year>/<index>.parquet``, a row group per month.

    Columns that are :func:`float32_exact` are cached as float32, which with
    byte-stream-split encoding makes the cache less than half the size.
    """
    years = rows["time"].dt.year.to_numpy()
    months = rows["time"].dt.month.to_numpy()
    arrays = {
        name: pa.array(rows[name].to_numpy("float32") if exact.get(name) else rows[name].to_numpy())
        for name in rows.columns
    }
    table = pa.table(arrays)
    floats = [f.name for f in table.schema if pa.types.is_floating(f.type)]
    for year in np.unique(years):
        path = out_dir / f"{year}" / f"{index:05d}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        with pq.ParquetWriter(
            tmp,
            table.schema,
            compression="zstd",
            use_dictionary=["site_index"],
            use_byte_stream_split=floats,
        ) as writer:
            for month in np.unique(months[years == year]):
                writer.write_table(table.filter(pa.array((years == year) & (months == month))))
        tmp.rename(path)


def _cache_site(zip_path: str, site_id: str, index: int, out_dir: str) -> Dict[str, object]:
    """Parse one site's zip into the cache; returns its site row and column information."""
    out = pathlib.Path(out_dir)
    match = ZIP_PATTERN.match(pathlib.Path(zip_path).name)
    with zipfile.ZipFile(zip_path) as archive:
        bif_name = _member(archive, "BIF")
        if bif_name is None:
            raise ValueError(f"fluxnet: {zip_path} has no BIF file")
        site = {"site_id": site_id, "network": match["network"] if match else ""}
        site.update(site_metadata(read_bif(archive.read(bif_name))))
        offset = site["utc_offset_hours"]
        if not np.isfinite(offset) and site_id in UTC_OFFSET_FALLBACK:
            offset = site["utc_offset_hours"] = UTC_OFFSET_FALLBACK[site_id]
        if not np.isfinite(offset):
            raise ValueError(f"fluxnet: {site_id} has no UTC_OFFSET in its BIF")
        columns: Dict[str, Dict[str, bool]] = {}
        infos: Dict[str, Dict[str, Dict[str, str]]] = {}
        for group, resolutions in GROUP_RESOLUTIONS.items():
            member = next((m for r in resolutions if (m := _member(archive, f"FLUXMET_{r}"))), None)
            if member is None:
                logger.warning(f"fluxnet: {site_id} has no {'/'.join(resolutions)} file")
                continue
            resolution = member.split("_FLUXMET_")[1].split("_")[0]
            rows = read_fluxmet(archive.read(member), offset, daily=group == "dd")
            if group == "hh":
                site["time_resolution"] = resolution
            rows.insert(1, "site_index", np.full(len(rows), index, dtype="int32"))
            data = [c for c in rows.columns if c not in ("time", "site_index")]
            columns[group] = {c: float32_exact(rows[c].to_numpy()) for c in data}
            _write_years(rows, columns[group], out / group, index)
            varinfo = _member(archive, f"BIFVARINFO_{resolution}")
            info, heights = variable_info(archive.read(varinfo)) if varinfo else ({}, {})
            infos[group] = {c: info[c] for c in data if c in info}
            if group == "hh":
                site["measurement_heights"] = json.dumps(heights, sort_keys=True)
            site[f"{group}_first_time"] = rows["time"].min() if len(rows) else pd.NaT
            site[f"{group}_last_time"] = rows["time"].max() if len(rows) else pd.NaT
    site.setdefault("measurement_heights", "{}")
    return {"site": site, "columns": columns, "info": infos}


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
    zips: Dict[str, pathlib.Path], cache_dir: pathlib.Path, workers: int = CACHE_WORKERS
) -> None:
    """Parse every site of ``zips`` into ``cache_dir`` unless that was done already.

    ``cache_dir`` ends up with ``<group>/<year>/<site_index>.parquet``, ``schema.json``
    (per group: columns in order, their dtype and attributes) and ``sites.parquet`` (row
    ``i`` for ``site_index`` ``i``), written last so its presence means the cache is
    complete.
    """
    done = cache_dir / "sites.parquet"
    with _locked(cache_dir.with_suffix(".lock")):
        if done.exists():
            return
        cache_dir.mkdir(parents=True, exist_ok=True)
        logger.info(f"fluxnet: parsing {len(zips)} site zip(s) into {cache_dir}")
        jobs = [(str(path), site, i, str(cache_dir)) for i, (site, path) in enumerate(zips.items())]
        if workers <= 1:
            results = [_cache_site(*job) for job in jobs]
        else:
            with ProcessPoolExecutor(workers) as pool:
                futures = [pool.submit(_cache_site, *job) for job in jobs]
                results = [f.result() for f in futures]
        schema: Dict[str, Dict[str, Dict[str, object]]] = {}
        for group in GROUPS:
            entries: Dict[str, Dict[str, object]] = {}
            for result in results:
                for column, exact in result["columns"].get(group, {}).items():
                    entry = entries.setdefault(column, {"dtype": "float32", "attrs": {}})
                    if not exact:
                        entry["dtype"] = "float64"
                    for key, value in result["info"].get(group, {}).get(column, {}).items():
                        entry["attrs"].setdefault(key, value)
            schema[group] = entries
        (cache_dir / "schema.json").write_text(json.dumps(schema))
        sites = pd.DataFrame([r["site"] for r in results])
        sites.to_parquet(done.with_suffix(".tmp"), index=False)
        done.with_suffix(".tmp").rename(done)
        logger.info(
            f"fluxnet: cached {len(sites)} sites; "
            + ", ".join(f"{g}: {len(schema[g])} columns" for g in GROUPS)
        )


def _month_tables(path: pathlib.Path, begin: np.datetime64, end: np.datetime64) -> List[pa.Table]:
    """The row groups of one cached site-year that fall in ``[begin, end)``."""
    parquet = pq.ParquetFile(path)
    time_column = parquet.schema_arrow.get_field_index("time")
    tables = []
    for i in range(parquet.num_row_groups):
        stats = parquet.metadata.row_group(i).column(time_column).statistics
        if stats is not None and stats.has_min_max:
            first = np.datetime64(stats.min, "ns")
            last = np.datetime64(stats.max, "ns")
            if last < begin or first >= end:
                continue
        table = parquet.read_row_group(i)
        times = table.column("time").to_numpy().astype(NS)
        keep = (times >= begin) & (times < end)
        if keep.any():
            tables.append(table.filter(pa.array(keep)))
    return tables


def month_rows(
    cache_dir: pathlib.Path, group: str, year: int, month: int, dtypes: Dict[str, str]
) -> Dict[str, np.ndarray]:
    """Every cached row of ``group`` in one UTC month, ordered by time, then site.

    Args:
        cache_dir: The cache of :func:`build_cache`.
        group: ``"hh"`` or ``"dd"``.
        year: UTC year.
        month: UTC month.
        dtypes: Column to the dtype it is stored in (float32 or float64).

    Returns:
        ``time``, ``site_index`` and each column of ``dtypes`` in its dtype (NaN where a
        site lacks the column), all the same length. A column cached as float32 at one
        site but stored as float64 is restored to its published decimal value.
    """
    folder = cache_dir / group / f"{year}"
    files = sorted(folder.glob("*.parquet")) if folder.is_dir() else []
    first = np.datetime64(f"{year:04d}-{month:02d}", "M")
    begin, end = first.astype(NS), (first + np.timedelta64(1, "M")).astype(NS)
    tables = [t for path in files for t in _month_tables(path, begin, end)]
    if not tables:
        return {"time": np.array([], NS)}
    times = np.concatenate([t.column("time").to_numpy().astype(NS) for t in tables])
    sites = np.concatenate([t.column("site_index").to_numpy().astype("int32") for t in tables])
    order = np.lexsort((sites, times))
    out: Dict[str, np.ndarray] = {"time": times[order], "site_index": sites[order]}
    for name, dtype in dtypes.items():
        parts = []
        for table in tables:
            if name not in table.column_names:
                parts.append(np.full(table.num_rows, np.nan, dtype=dtype))
                continue
            column = table.column(name)
            values = pc.fill_null(column, np.nan).to_numpy()
            if values.dtype != np.dtype(dtype):
                values = restore_decimal(values) if dtype == "float64" else values.astype(dtype)
            parts.append(values)
        out[name] = np.concatenate(parts)[order]
    return out


# --------------------------------------------------------------------------- store


def site_dataset(sites: pd.DataFrame, group: str) -> xr.Dataset:
    """The site table as variables on ``site``, with this group's first/last times."""
    data = {}
    frame = sites.copy()
    frame["first_time"] = frame.get(f"{group}_first_time", pd.NaT)
    frame["last_time"] = frame.get(f"{group}_last_time", pd.NaT)
    for column in SITE_COLUMNS:
        values = frame[column] if column in frame else pd.Series([""] * len(frame))
        if column in NUMERIC_FIELDS:
            data[column] = ("site", pd.to_numeric(values, errors="coerce").to_numpy("float64"))
        elif column in ("first_time", "last_time"):
            data[column] = ("site", pd.to_datetime(values).to_numpy(NS))
        else:
            data[column] = ("site", values.fillna("").astype(str).to_numpy(dtype=str))
    ds = xr.Dataset(data)
    for name, attrs in SITE_DESCRIPTIONS.items():
        ds[name].attrs.update(attrs)
    return ds


def observation_dataset(
    rows: Dict[str, np.ndarray], start: int, schema: Dict[str, Dict[str, object]]
) -> xr.Dataset:
    """Rows of :func:`month_rows` (or none) in the store's layout.

    Args:
        rows: The month's rows; ``{"time": []}`` for the empty schema.
        start: The store's length on ``observation``, where the rows will begin.
        schema: The group's columns from the cache's ``schema.json``.
    """
    obs = "observation"
    n = len(rows["time"])
    days = rows["time"].astype("datetime64[D]").astype(NS)
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    data = {
        "time": (obs, rows["time"].astype(NS)),
        "site_index": (obs, rows.get("site_index", np.zeros(n, "int32")).astype("int32")),
    }
    for column, entry in schema.items():
        values = rows.get(column)
        if values is None:
            values = np.full(n, np.nan)
        data[column] = (obs, values.astype(entry["dtype"]))
    data["day_date"] = ("day", day_dates.astype(NS))
    data["day_start"] = ("day", (start + day_first).astype("int64"))
    data["day_count"] = ("day", day_counts.astype("int64"))
    ds = xr.Dataset(data)
    for column, entry in schema.items():
        ds[column].attrs.update(entry.get("attrs", {}))
    for name, attrs in OBS_DESCRIPTIONS.items():
        ds[name].attrs.update(attrs)
    return ds


def _stored_sites(repo: icechunk.Repository, group: str) -> Tuple[List[str] | None, int]:
    """The group's site ids (None if not created yet) and its length on ``observation``."""
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return None, 0
    if "site_id" not in node:
        return None, 0
    return [str(s) for s in node["site_id"][:]], int(node["time"].shape[0])


def _month_label(year: int, month: int) -> str:
    return f"{year:04d}-{month:02d}"


class FluxnetProvider(BaseProvider):
    """One UTC calendar year of every FLUXNET site into ``bkr/obs/fluxnet.icechunk``.

    Args:
        config: The configuration; defaults to the process-wide one.
        source: Directory of the site zips; defaults to ``<data_dir>/fluxnet``.
        workers: Processes parsing zips when the cache is built.
    """

    name = "fluxnet"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition` under FLUXNET's own column names.
    names_in_writer = True

    def __init__(
        self,
        config=None,
        source: str | os.PathLike | None = None,
        workers: int = CACHE_WORKERS,
    ):
        """A provider reading the zips in ``source``."""
        super().__init__(config=config)
        self.source = pathlib.Path(source) if source is not None else None
        self.workers = workers

    @property
    def source_dir(self) -> pathlib.Path:
        """Where the site zips are."""
        return self.source if self.source is not None else self.config.data_dir / "fluxnet"

    def zips(self) -> Dict[str, pathlib.Path]:
        """The site zips to read, one per site."""
        zips = find_zips(self.source_dir)
        if not zips:
            raise FileNotFoundError(f"fluxnet: no *_FLUXNET_*.zip in {self.source_dir}")
        return zips

    def cache_dir(self, zips: Dict[str, pathlib.Path] | None = None) -> pathlib.Path:
        """Where the parsed zips are kept, keyed by the source and the zips in it."""
        zips = self.zips() if zips is None else zips
        key = "\n".join(
            [str(self.source_dir.resolve())]
            + [f"{p.name}:{p.stat().st_size}" for p in zips.values()]
        )
        tag = hashlib.sha1(key.encode()).hexdigest()[:12]  # noqa: S324 - a cache key
        return self.config.data_dir / "fluxnet" / f"cache-{tag}"

    def prepared_cache(self) -> pathlib.Path:
        """The cache directory, parsing the zips first if needed."""
        zips = self.zips()
        cache = self.cache_dir(zips)
        build_cache(zips, cache, self.workers)
        return cache

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years whose months are not all in both groups' ledgers."""
        repo = self.get_icechunk_repo()
        done = {group: multidim.ledger(repo, group) for group in GROUPS}
        out = []
        for it in desired:
            year = naive_utc(it).year
            labels = {_month_label(year, m) for m in range(1, 13)}
            if not all(labels <= done[group] for group in GROUPS):
                out.append(it)
        return out

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The parsed zips (the cache directory), building it on first use."""
        return [str(self.prepared_cache())]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """A marker for the year; the rows are read a month at a time when written.

        A year of half-hourly rows from every site with every column is tens of GB, so it
        is never held at once: :meth:`write_to_icechunk` reads and commits each month.
        """
        ds = xr.Dataset()
        ds.attrs.update(fluxnet_year=naive_utc(it).year, fluxnet_cache=input_files[0])
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Write the year's months, for ``hh`` then ``dd``, each in one commit.

        Returns:
            True if any rows were written.
        """
        year = int(processed.attrs["fluxnet_year"])
        cache = pathlib.Path(processed.attrs["fluxnet_cache"])
        sites = pd.read_parquet(cache / "sites.parquet")
        schema = json.loads((cache / "schema.json").read_text())
        wrote = False
        for group in GROUPS:
            wrote |= self._write_group(repo, cache, group, year, sites, schema[group])
        return wrote

    def _write_group(
        self,
        repo: icechunk.Repository,
        cache: pathlib.Path,
        group: str,
        year: int,
        sites: pd.DataFrame,
        schema: Dict[str, Dict[str, object]],
    ) -> bool:
        dtypes = {column: str(entry["dtype"]) for column, entry in schema.items()}
        # Never narrowed by append_partition: the cache decided each column's dtype from
        # the whole release, not from one month.
        keep = [*dtypes, *NUMERIC_FIELDS]
        stored, length = _stored_sites(repo, group)
        if stored is None:
            # The site table and every column, empty, so the dtypes are the cache's and
            # never narrowed from (then widened back for) one month's values.
            init = observation_dataset({"time": np.array([], NS)}, 0, schema)
            init = init.merge(site_dataset(sites, group))
            init.attrs.update(STORE_ATTRS)
            init.attrs["fluxnet_group"] = group
            multidim.append_partition(
                repo, init, None, label=f"{self.name}/{group}", group=group, keep_dtypes=keep
            )
            stored = list(sites["site_id"])
        if stored != list(sites["site_id"]):
            raise SourceChangedError(
                f"fluxnet/{group}: the store was created from {len(stored)} sites and the "
                f"source has {len(sites)} (or in another order); rebuild the store"
            )
        written = multidim.ledger(repo, group)
        later = sorted(label for label in written if label > _month_label(year, 12))
        if later:
            raise ValueError(f"fluxnet/{group}: {later[-1]} already written; years go in order")
        wrote = False
        for month in range(1, 13):
            label = _month_label(year, month)
            if label in written:
                continue
            with memory_guard(what=f"{self.name} {group} {label}"):
                rows = month_rows(cache, group, year, month, dtypes)
                if len(rows["time"]):
                    _, length = _stored_sites(repo, group)
                    ds = observation_dataset(rows, length, schema)
            if not len(rows["time"]):
                multidim.mark_written(repo, label, label=f"{self.name}/{group}", group=group)
                continue
            logger.info(f"{self.name}/{group}: {len(rows['time'])} rows in {label}")
            wrote |= multidim.append_partition(
                repo, ds, label, label=f"{self.name}/{group}", group=group, keep_dtypes=keep
            )
        return wrote


#: Tier Two sites whose data are for science and education only (not CC-BY); left out of
#: reads unless ``include_tier2=True``.
TIER2_SITES = ("RU-Sam", "RU-SkP", "RU-Tks", "RU-Vrk", "SE-St1", "ZA-Kru")
TIER1_LICENCE = "CC-BY-4.0"
TIER2_LICENCE = "science and education use only (FLUXNET Tier Two)"


def open_fluxnet(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    resolution: str = "hh",
    variables: Iterable[str] | None = None,
    sites: Iterable[str] | None = None,
    repo: icechunk.Repository | None = None,
    include_tier2: bool = False,
) -> xr.Dataset:
    """FLUXNET rows between two times, with their sites' attributes, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only sites inside ``(west, south, east, north)``, degrees.
        resolution: ``"hh"`` (half-hourly and hourly) or ``"dd"`` (daily).
        variables: FLUXMET columns to read (``["NEE_VUT_REF", "NEE_VUT_REF_QC"]``, say);
            all of them by default.
        sites: Keep only these site ids.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.
        include_tier2: Also return the :data:`TIER2_SITES`, which are science/education-only
            data; dropped by default.

    Returns:
        A dataset on ``observation`` with ``time``, the columns, and the site's
        ``site_id``, ``latitude``, ``longitude``, ``elevation``, ``igbp``,
        ``time_resolution`` and ``utc_offset_hours`` plus ``data_tier`` (1 or 2) and
        ``data_licence``, ordered by time, then site.
    """
    if resolution not in GROUPS:
        raise ValueError(f"resolution must be one of {GROUPS}, not {resolution!r}")
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    node = zarr.open_group(session.store, path=resolution, mode="r")
    store = xr.open_zarr(session.store, group=resolution, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(node["day_start"][:])[wanted]
    count = np.asarray(node["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    site_vars = [
        "site_id",
        "latitude",
        "longitude",
        "elevation",
        "igbp",
        "time_resolution",
        "utc_offset_hours",
    ]
    table = store[site_vars].load()
    obs_names = [n for n, v in store.data_vars.items() if v.dims == ("observation",)]
    columns = [n for n in obs_names if n not in ("time", "site_index")]
    if variables is not None:
        variables = list(variables)
        unknown = sorted(set(variables) - set(columns))
        if unknown:
            raise KeyError(f"not in fluxnet/{resolution}: {unknown}")
        columns = variables
    index_vars = store[["time", "site_index"]]
    picked = (
        index_vars.isel(observation=rows).load()
        if rows.size
        else index_vars.isel(observation=slice(0, 0))
    )
    times = picked["time"].values
    index = picked["site_index"].values.astype("int64")
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = table["latitude"].values[index], table["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    if sites is not None:
        keep &= np.isin(table["site_id"].values[index], list(sites))
    if not include_tier2:
        keep &= ~np.isin(table["site_id"].values[index], TIER2_SITES)
    rows = rows[keep]
    obs = store[["time", "site_index", *columns]]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    attrs = table.isel(site=obs["site_index"].values.astype("int64")).rename(site="observation")
    out = xr.merge([obs.drop_vars("site_index"), attrs], combine_attrs="override")
    tier2 = np.isin(out["site_id"].values, TIER2_SITES)
    out["data_tier"] = ("observation", np.where(tier2, 2, 1).astype("int8"))
    out["data_licence"] = ("observation", np.where(tier2, TIER2_LICENCE, TIER1_LICENCE))
    return out


__all__ = [
    "FIRST_YEAR",
    "FluxnetProvider",
    "LAST_YEAR",
    "STORE_PREFIX",
    "SourceChangedError",
    "TIER2_SITES",
    "build_cache",
    "find_zips",
    "float32_exact",
    "month_rows",
    "open_fluxnet",
    "read_bif",
    "read_fluxmet",
    "site_metadata",
    "variable_info",
]

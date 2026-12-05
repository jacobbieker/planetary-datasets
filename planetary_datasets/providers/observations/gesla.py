"""GESLA-4.1 tide-gauge sea levels, copied from the release zip into one store.

GESLA (Global Extreme Sea Level Analysis; https://gesla.org; Haigh et al. 2023,
https://doi.org/10.1002/gdj3.174, and the GESLA-4 description,
https://doi.org/10.5194/essd-2026-809) gathers higher-frequency (1 min to 1 h) sea-level
records of tide gauges from 45 contributors into one text format. Version 4.1 has 6,682
records, 1800-2026. Each record is one file: a ``#`` header with the station's metadata,
then one row per time::

    yyyy/mm/dd hh:mm:ss  sea_level_m  qc_flag  use_flag

GLOBES (:mod:`.globes`) took this format for its buoys, so the reading, caching and store
layout are GLOBES' (its helpers are reused here).

Times are UTC. GESLA converted every record to UTC while assembling it (USGS and CDWR
from local daylight-saving time, which GESLA notes may leave errors around the switches);
the header's ``TIME ZONE HOURS`` is kept as metadata only. It is 0 in every 4.1 file but
``wewak-56070-png-bom``, which says 1 (Papua New Guinea is UTC+10, so not a local zone
either); its times are taken as UTC like the rest.

Sea levels are metres above each record's own datum (``datum_information``), printed to
at most four decimals, and stored as float64. Float32 would hold every plausible level to
those four decimals, but 4.1 also carries about 42,000 corrupt values of 1,000 m or more
(e.g. -1.8e11 m, nearly all flagged doubtful or wrong), and 12,406 of them would not
survive it, so the store keeps them exactly instead. Missing values are ``-99.9999``
(also printed ``-99.999``/``-99.9990``) or ``NaN``, whatever the header's ``NULL VALUE``
says (the WSV records give nonsense there, such as ``344.0001``); rows whose level is
missing are dropped. Other provider codes are kept as published, e.g. about 11,000
``-99.99`` with ``qc_flag`` 0 at ``haringvlietmond-har-nld-rws``. Both GESLA flags are
kept: ``qc_flag`` (0 no QC, 1 correct, 2 interpolated, 3 doubtful, 4 spike or wrong,
5 missing) and ``use_flag`` (1 to use in analysis, 0 not). Some records repeat a
timestamp (7.8 million rows in 334 records); the rows are kept as published.

The release cannot be downloaded by script (it is sent on request from gesla.org). Copy
:data:`ARCHIVE` and the station table :data:`METADATA` to ``<data_dir>/gesla/``, or pass
their paths. It is read once into a parquet cache, one file per record with a row group
per year, so a year is read without parsing the text again.

Layout. Like :mod:`.globes`, the store is flat, with three dimensions:

* ``observation``: one row per time of a record: ``time``, ``series_index`` (row on
  ``series``), ``sea_level``, ``qc_flag`` and ``use_flag``. Within a year, rows are
  ordered by time, then series.
* ``series``: one row per GESLA file, written with the first year: its ``series_id`` (the
  file name), the header's fields (contacts left out), the station table's contributor
  abbreviation and download link, the data's first and last time, and ``usage``.
* ``day``: one row per day written: ``day_date``, ``day_start`` (first row on
  ``observation``) and ``day_count``. :func:`open_gesla` reads only the days asked for.

Terms. GESLA is free for research. Commercial use ("consultancy") is allowed for most
contributors, but CMEMS, the University of Zagreb and the City of Venice ask to be
contacted first, and some contributors' own licences are non-commercial or attribution
only. ``usage`` gives each record's entry in the GESLA licence table
(https://gesla787883612.wordpress.com/license/), by contributor; check it before sharing
data from the store.
"""

from __future__ import annotations

import hashlib
import io
import os
import pathlib
from typing import Dict, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import globes
from planetary_datasets.providers.observations._points import naive_utc

VERSION = "4.1"
ARCHIVE = "GESLA4.1_ALL.zip"
METADATA = "GESLA4-1_ALL.csv"
STORE_PREFIX = "bkr/obs/gesla.icechunk"
FIRST_YEAR = 1800
LAST_YEAR = 2026
#: Missing levels, whatever a header's ``NULL VALUE`` says; also printed to three decimals.
NULL_VALUE = -99.9999
NULL_TOLERANCE = 1e-3
#: :meth:`GeslaProvider.fetch`'s input for a year no record covers.
EMPTY_SOURCE = globes.EMPTY_SOURCE
NS = globes.NS

VALUE = "sea_level"
FLAG_COLUMNS = ("qc_flag", "use_flag")

#: Header fields kept on ``series``, by the name stored. The release spells the
#: originator's key ``ORGINATOR``; contacts are read only so that they are not taken for
#: the contributor or originator, and are not stored.
HEADER_FIELDS = {
    "SITE NAME": "site_name",
    "SITE CODE": "site_code",
    "COUNTRY": "country",
    "CONTRIBUTOR": "contributor",
    "CONTRIBUTOR WEBSITE": "contributor_website",
    "CONTRIBUTOR CONTACT": "_contributor_contact",
    "ORGINATOR": "originator",
    "ORIGINATOR": "originator",
    "ORIGINATOR WEBSITE": "originator_website",
    "ORIGINATOR CONTACT": "_originator_contact",
    "LATITUDE": "latitude",
    "LONGITUDE": "longitude",
    "COORDINATE SYSTEM": "coordinate_system",
    "TIME ZONE HOURS": "time_zone_hours",
    "DATUM INFORMATION": "datum_information",
    "INSTRUMENT": "instrument",
    "PRECISION": "precision",
    "NULL VALUE": "null_value",
    "GAUGE TYPE": "gauge_type",
    "OVERALL RECORD QUALITY": "overall_record_quality",
}
NUMERIC_FIELDS = ("latitude", "longitude", "time_zone_hours")
HEADER_COLUMNS = tuple(dict.fromkeys(v for v in HEADER_FIELDS.values() if not v.startswith("_")))
#: The cache's series table.
CACHE_COLUMNS = ("series_id", *HEADER_COLUMNS, "first_time", "last_time")
#: Station-table columns not in the headers, by the name stored.
METADATA_FIELDS = {
    "CONTRIBUTOR (ABBREVIATED)": "contributor_abbreviation",
    "DOWNLOAD LINK": "download_link",
}
SERIES_COLUMNS = (*CACHE_COLUMNS, *METADATA_FIELDS.values(), "usage")

#: The GESLA licence table, by contributor abbreviation.
RESEARCH_AND_CONSULTANCY = (
    "UHSLC NOAA MEDS USGS BOM RWS JODC_JMA SMHI REFMAR BODC CDWR JODC_JCG NHS JODC_GIAJ "
    "WSV JODC_PAHB SFWMD ISPRA IEO DA UNAM FMI DMI BFG MI_C CCO NOC NWFWMD ESEAS ICG "
    "NCDEM MI_R GLOSS"
).split()
RESEARCH_ONLY = ("CMEMS", "UZ", "CV")

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "observation time, UTC"},
    "series_index": {"long_name": "row of this observation's record on the series dimension"},
    "sea_level": {
        "units": "m",
        "long_name": "observed sea level above the record's datum (datum_information)",
    },
    "qc_flag": {
        "long_name": "GESLA quality-control flag",
        "flag_values": "0 1 2 3 4 5",
        "flag_meanings": (
            "no_quality_control correct_value interpolated_value doubtful_value "
            "isolated_spike_or_wrong_value missing_value"
        ),
    },
    "use_flag": {"long_name": "GESLA use-in-analysis flag: 1 to use the value, 0 not"},
    "series_id": {"long_name": "GESLA file name of the record"},
    "site_name": {"long_name": "station name"},
    "site_code": {"long_name": "station code at the contributor"},
    "country": {"long_name": "ISO 3166 alpha-3 country code"},
    "contributor": {"long_name": "organisation that supplied the data to GESLA"},
    "contributor_abbreviation": {"long_name": "GESLA abbreviation of the contributor"},
    "contributor_website": {"long_name": "contributor's website"},
    "originator": {"long_name": "organisation that made the observations"},
    "originator_website": {"long_name": "originator's website"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "coordinate_system": {"long_name": "datum of latitude/longitude, as the header states it"},
    "time_zone_hours": {
        "units": "hours",
        "long_name": "the header's TIME ZONE HOURS; GESLA times are UTC",
    },
    "datum_information": {"long_name": "vertical datum of sea_level, as the header states it"},
    "instrument": {"long_name": "tide gauge type, as the header states it"},
    "precision": {"long_name": "reporting precision, as the header states it"},
    "null_value": {"long_name": "the header's NULL VALUE (not always the one used)"},
    "gauge_type": {"long_name": "Coastal, River or Lake"},
    "overall_record_quality": {"long_name": "GESLA's assessment of the whole record"},
    "download_link": {"long_name": "the record's file on the GESLA download server"},
    "usage": {
        "long_name": "the record's terms in the GESLA licence table; check before sharing",
    },
    "first_time": {"long_name": "first stored observation time of the record, UTC"},
    "last_time": {"long_name": "last stored observation time of the record, UTC"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

STORE_ATTRS = {
    "title": "GESLA-4.1: Global Extreme Sea Level Analysis tide-gauge records",
    "source": f"https://gesla.org ({ARCHIVE}, version {VERSION}, sent on request)",
    "references": "https://doi.org/10.1002/gdj3.174; https://doi.org/10.5194/essd-2026-809",
    "license": (
        "Free for research. Commercial use per contributor, in the usage variable "
        "(https://gesla787883612.wordpress.com/license/); some contributors' licences are "
        "non-commercial or attribution only. Cite GESLA and the contributors."
    ),
}


def read_record(raw: bytes) -> Tuple[Dict[str, object], pd.DataFrame]:
    """One GESLA file as its header fields and its rows.

    Args:
        raw: The file's bytes.

    Returns:
        The header (:func:`globes.parse_header` with :data:`HEADER_FIELDS`, contacts
        dropped) and a frame of ``time``, ``sea_level`` (float64) and the flags (uint8),
        without the rows whose level is missing.
    """
    text = raw.decode("utf-8", errors="replace")
    header_lines = [line for line in text.splitlines()[:200] if line.startswith("#")]
    header = globes.parse_header(header_lines, HEADER_FIELDS, NUMERIC_FIELDS)
    header = {k: v for k, v in header.items() if not k.startswith("_")}
    frame = pd.read_csv(
        io.StringIO(text),
        sep=r"\s+",
        comment="#",
        header=None,
        names=["date", "clock", "value", *FLAG_COLUMNS],
        dtype={"date": str, "clock": str, "value": "float64"},
        engine="c",
    )
    values = frame["value"].to_numpy("float64")
    keep = ~(np.isnan(values) | (np.abs(values - NULL_VALUE) < NULL_TOLERANCE))
    frame = frame[keep]
    time = pd.to_datetime(frame["date"] + " " + frame["clock"], format="%Y/%m/%d %H:%M:%S")
    out = pd.DataFrame({"time": time.to_numpy(NS)})
    out[VALUE] = frame["value"].to_numpy("float64")
    for name in FLAG_COLUMNS:
        out[name] = frame[name].to_numpy("uint8")
    return header, out


def read_metadata(path: pathlib.Path) -> pd.DataFrame:
    """The station table's :data:`METADATA_FIELDS`, by ``series_id``.

    The 4.1 table ends its lines with bare carriage returns and runs the last two column
    names together (``OVERALL RECORD QUALITYDOWNLOAD LINK``); both are handled.
    """
    text = pathlib.Path(path).read_text(encoding="utf-8")
    first, _, rest = text.replace("\r\n", "\n").replace("\r", "\n").partition("\n")
    first = first.replace("QUALITYDOWNLOAD LINK", "QUALITY,DOWNLOAD LINK")
    table = pd.read_csv(
        io.StringIO(first + "\n" + rest), dtype=str, keep_default_na=False, index_col=False
    )
    table.columns = [c.strip() for c in table.columns]
    columns = {"FILE NAME": "series_id", **METADATA_FIELDS}
    table = table[list(columns)].rename(columns=columns)
    return table.apply(lambda c: c.str.strip()).drop_duplicates("series_id")


def usage(abbreviation: str) -> str:
    """The GESLA licence-table entry for a contributor abbreviation such as ``UHSLC_RQ``."""
    key = abbreviation.strip().upper()
    while key:
        if key in RESEARCH_ONLY:
            return (
                f"Research; for consultancy (commercial) use ask the data owners first "
                f"(GESLA licence table, {key})"
            )
        if key in RESEARCH_AND_CONSULTANCY:
            return f"Research and consultancy (GESLA licence table, {key})"
        key = key.rpartition("_")[0]
    return (
        f"Not in the GESLA licence table ({abbreviation or 'no contributor'}); research use "
        "under GESLA's terms, ask the contributor before other use"
    )


class GeslaProvider(BaseProvider):
    """One calendar year of every GESLA-4.1 record into ``bkr/obs/gesla.icechunk``.

    Args:
        config: The configuration; defaults to the process-wide one.
        source: The release zip (or a directory of its files); defaults to
            ``<data_dir>/gesla/`` :data:`ARCHIVE`.
        metadata: The station table; defaults to :data:`METADATA` beside ``source``.
            Needed only for the store's first write.
    """

    name = "gesla"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(
        self,
        config=None,
        source: str | os.PathLike | None = None,
        metadata: str | os.PathLike | None = None,
    ):
        """A provider reading ``source`` and ``metadata``."""
        super().__init__(config=config)
        self.source = (
            pathlib.Path(source) if source is not None else self.config.data_dir / "gesla" / ARCHIVE
        )
        self.metadata = (
            pathlib.Path(metadata) if metadata is not None else self.source.parent / METADATA
        )

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where the parsed release is kept, keyed by the release's path."""
        key = hashlib.sha1(str(self.source.resolve()).encode()).hexdigest()[:12]  # noqa: S324
        return self.config.data_dir / "gesla" / f"cache-{VERSION}-{key}"

    def build_cache(self) -> pathlib.Path:
        """Parse the release into :attr:`cache_dir` unless that was done already."""
        if not self.source.exists():
            raise FileNotFoundError(
                f"gesla: no release at {self.source}. GESLA is sent on request from "
                f"https://gesla.org; copy {ARCHIVE} and {METADATA} to "
                f"{self.config.data_dir / 'gesla'} or pass source=/metadata=."
            )
        globes.build_cache(
            self.source,
            self.cache_dir,
            read=read_record,
            columns=CACHE_COLUMNS,
            label=self.name,
        )
        return self.cache_dir

    def series(self) -> pd.DataFrame:
        """The series table, with the station table's columns and ``usage``."""
        table = pd.read_parquet(self.build_cache() / "series.parquet")
        extra = read_metadata(self.metadata)
        missing = sorted(set(table["series_id"]) - set(extra["series_id"]))
        if missing:
            logger.warning(f"gesla: {len(missing)} record(s) not in {self.metadata}: {missing[:5]}")
        table = table.merge(extra, on="series_id", how="left", validate="one_to_one")
        table["usage"] = table["contributor_abbreviation"].fillna("").map(usage)
        return table[list(SERIES_COLUMNS)]

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The parsed release, or :data:`EMPTY_SOURCE` for a year no record covers."""
        year = naive_utc(it).year
        series = pd.read_parquet(
            self.build_cache() / "series.parquet", columns=["first_time", "last_time"]
        )
        first = pd.to_datetime(series["first_time"]).dt.year
        last = pd.to_datetime(series["last_time"]).dt.year
        if not ((first <= year) & (last >= year)).any():
            return [EMPTY_SOURCE]
        return [str(self.cache_dir)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The year's rows, ordered by time, then series, on ``row``."""
        year = naive_utc(it).year
        if input_files == [EMPTY_SOURCE]:
            rows = pd.DataFrame(columns=["time"])
        else:
            rows = globes.year_table(pathlib.Path(input_files[0]), year)
        ds = xr.Dataset({name: ("row", rows[name].to_numpy()) for name in rows.columns})
        ds.attrs["gesla_year"] = f"{year}"
        logger.info(f"{self.name}: {len(rows)} observation(s) in {year}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the year's rows and day index (and the series table on the first write).

        Returns:
            True if rows were written; False for a year without any.
        """
        year = processed.attrs["gesla_year"]
        if processed.sizes.get("row", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, year, label=self.name)
                logger.info(f"{self.name}: {year} has no observations; recorded as empty")
            return False
        has_series, start = globes._stored(repo)
        rows = processed.to_dataframe().reset_index(drop=True)
        return multidim.append_partition(
            repo,
            to_dataset(rows, start, None if has_series else self.series()),
            year,
            label=self.name,
            keep_dtypes=[VALUE],
        )


def to_dataset(rows: pd.DataFrame, start: int, series: pd.DataFrame | None) -> xr.Dataset:
    """A year's rows in the store's layout.

    Args:
        rows: From :func:`globes.year_table`.
        start: The store's length on ``observation``, where the rows will begin.
        series: The series table, for the store's first write; None after.

    Returns:
        Variables on ``observation``, on ``day`` and, with ``series``, on ``series``.
    """
    ds = globes.observation_dataset(rows, start, [VALUE], FLAG_COLUMNS, "float64")
    if series is not None:
        ds = ds.merge(globes.series_dataset(series, SERIES_COLUMNS, NUMERIC_FIELDS))
        ds.attrs.update(STORE_ATTRS)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def open_gesla(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Sea levels between two times, with their records' attributes, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only records inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, ``sea_level``, the flags and the
        record's ``series_id``, ``site_name``, ``latitude``, ``longitude``,
        ``datum_information``, ``gauge_type`` and ``usage``, ordered by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    series_names = [
        "series_id",
        "site_name",
        "latitude",
        "longitude",
        "datum_information",
        "gauge_type",
        "usage",
    ]
    return globes.open_ragged(repo, start, end, [VALUE, *FLAG_COLUMNS], series_names, bbox)


__all__ = [
    "ARCHIVE",
    "FIRST_YEAR",
    "GeslaProvider",
    "LAST_YEAR",
    "METADATA",
    "STORE_PREFIX",
    "open_gesla",
    "read_metadata",
    "read_record",
    "to_dataset",
    "usage",
]

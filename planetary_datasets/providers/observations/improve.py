"""IMPROVE aerosol samples (PM2.5 speciation), copied from FED's pre-generated files.

The IMPROVE network (Interagency Monitoring of Protected Visual Environments) has taken
24-hour filter samples, midnight to midnight local standard time, every third day since
March 1988 at ~160 mostly rural US sites (236 over its life, a few abroad); from late
2026 some sites run one day in six. Each sample is analysed for PM2.5 and PM10 mass,
elements (XRF), ions (sulfate, nitrate, chloride), and organic and elemental carbon
(thermal/optical), and FED adds derived species (ammonium sulfate and nitrate, soil, sea
salt, reconstructed mass) and the optical (HIPS/multi-wavelength) and flow parameters.

FED (the Federal Land Manager Environmental Database, CIRA) publishes the raw data with
no login as one pipe-delimited file per year (:data:`FILE_URL`) and one for 1988-1999,
listed with their export dates on :data:`LISTING_URL`::

    SiteCode|POC|FactDate|ParamCode|MethodID|Units|FactValue|Status|ProviderStatus|F2|F3|Unc|MDL
    ACAD1|1|2025-01-01|SO4f|919|ug/m^3|0.2424|V0|NM|RT|B|0.0081|0.0037

``-999`` marks a missing value, uncertainty or MDL; ``Status`` says why (``M1``, ``M2``,
...). A sample is unique by site, POC, date, parameter and sampler module (``F3``): the
flow rate and sample duration are reported once per module.

Sites. The data files carry only the site code. Site names and positions come from the
public site table on the FED dataset page (:data:`SITES_URL`, positions to 0.01°), and
are made exact, with the site's standard-time UTC offset, from EPA's AQS site table
(:data:`AQS_SITES_URL`) through the site's EPA code. A site with no AQS match keeps
FED's position and takes the nominal offset of its longitude (``utc_offset_source``
says which).

Layout. The store is flat, like :mod:`~planetary_datasets.providers.observations.openaq`:

* ``observation``: one row per sample and parameter: ``time`` (UTC start of the 24 h
  sample: local midnight minus the site's offset), ``series_index``, ``value``,
  ``uncertainty`` and ``mdl`` (float64, as published; NaN for -999), and the flags
  ``status`` (FED), ``provider_status`` (UC Davis) and ``objective`` (``RT`` routine or
  ``CL`` collocated; empty if unset). Within a year, rows are ordered by sample date,
  then series.
* ``series``: one row per site, POC, parameter, module, method and units, with the site's
  metadata, written when first seen and never changed.
* ``day``: one row per sample date written (local date): ``day_date``, ``day_start``,
  ``day_count``. :func:`open_improve` reads only the days asked for.

Partitions are calendar years, recorded in the store's ledger. A year is written once FED
lists its file with an export date on or after :data:`SETTLE_MONTH` of the next year,
when the year is complete; FED re-exports years when UC Davis revises them, and such
later revisions are not read again once a year is in the ledger.

IMPROVE data are produced by US federal agencies and are in the public domain; IMPROVE
asks users to cite Malm et al. (1994) and to check the data advisories.
"""

from __future__ import annotations

import html
import io
import pathlib
import re
import time
import zipfile
from typing import Dict, Iterable, List

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

STORE_PREFIX = "bkr/obs/improve.icechunk"
EXPORT_BASE = "https://vibe.cira.colostate.edu/data/export/IMPAER"
FILE_URL = EXPORT_BASE + "/{name}"
LISTING_URL = "https://views.cira.colostate.edu/fed/DataFiles/"
SITES_URL = "https://views.cira.colostate.edu/fed/Pub/DatasetDetail.aspx?dssl=1&dsidse=10001"
AQS_SITES_URL = "https://aqs.epa.gov/aqsweb/airdata/aqs_sites.zip"
ADVISORIES_URL = "https://vista.cira.colostate.edu/Improve/data-advisories/"
FIRST_YEAR = 1988
#: The years published together in one file.
EARLY_FILE = "IMPAER_1988_1999.txt.zip"
EARLY_YEARS = range(1988, 2000)
#: A year's file is used once exported on or after this month of the next year.
SETTLE_MONTH = 7
MISSING = -999.0

#: FED's data-file columns.
COLUMNS = ("SiteCode", "POC", "FactDate", "ParamCode", "MethodID", "Units", "FactValue",
           "Status", "ProviderStatus", "F2", "F3", "Unc", "MDL")  # fmt: skip
#: Columns naming a series, as stored.
SERIES_KEY = ("site_code", "poc", "parameter", "module", "method_id", "units")
SITE_COLUMNS = ("site_name", "country", "state", "epa_code", "latitude", "longitude",
                "elevation", "utc_offset_hours", "utc_offset_source")  # fmt: skip
SERIES_COLUMNS = (*SERIES_KEY, *SITE_COLUMNS)
OBS_COLUMNS = ("time", "series_index", "value", "uncertainty", "mdl", "status",
               "provider_status", "objective")  # fmt: skip

#: FED's ``Status`` codes (from the IMPAER export schema).
STATUS_MEANINGS = {
    "I1": "Invalid value - known reason",
    "M1": "Missing value because no value is available",
    "M2": "Missing value because invalidated by data originator",
    "M3": "Missing value due to clogged filter",
    "NA": "Not available from source data",
    "V0": "Valid value",
    "V1": "Valid value but comprised wholly or partially of below detection limit data",
    "V2": "Valid estimated value",
    "V4": "Valid value despite failing to meet some QC or statistical criteria",
    "V5": "Valid value but qualified because of possible contamination",
    "V6": "Valid value but qualified due to non-standard sampling conditions",
}

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "start of the 24 h sample (local standard midnight), UTC"},
    "series_index": {"long_name": "row of this sample's series on the series dimension"},
    "value": {"long_name": "measured or derived value, in the series' units; NaN if missing"},
    "uncertainty": {"long_name": "analytical uncertainty, in the series' units; NaN if none"},
    "mdl": {"long_name": "minimum detection limit, in the series' units; NaN if none"},
    "status": {
        "long_name": "FED status code",
        "flag_meanings": "; ".join(f"{k}: {v}" for k, v in STATUS_MEANINGS.items()),
    },
    "provider_status": {"long_name": "status code from the UC Davis Air Quality Group"},
    "objective": {
        "long_name": "sampling objective (F2): RT routine, CL collocated; empty if unset"
    },
    "site_code": {"long_name": "IMPROVE site code"},
    "poc": {"long_name": "parameter occurrence code (sampler at the site)"},
    "parameter": {"long_name": "IMPROVE parameter code, e.g. SO4f, OCf, MF"},
    "module": {"long_name": "IMPROVE sampler module (F3): A, B, C or D; empty for derived"},
    "method_id": {"long_name": "FED method id"},
    "units": {"long_name": "units of value, uncertainty and mdl, as FED gives them"},
    "site_name": {"long_name": "site name"},
    "country": {"long_name": "country code"},
    "state": {"long_name": "state or province code"},
    "epa_code": {"long_name": "EPA AQS site code (state, county, site), empty if none"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "elevation": {"units": "m", "long_name": "site elevation"},
    "utc_offset_hours": {"units": "hours", "long_name": "site's standard-time UTC offset"},
    "utc_offset_source": {
        "long_name": "where utc_offset_hours and the position come from: aqs (EPA AQS site "
        "table) or longitude (nominal offset of the longitude; FED position)"
    },
    "day_date": {"long_name": "local sample date of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

STORE_ATTRS = {
    "title": "IMPROVE aerosol network: 24 h PM2.5/PM10 speciation samples (raw data, IMPAER)",
    "source": f"{LISTING_URL} (IMPAER yearly files); sites from {SITES_URL} and {AQS_SITES_URL}",
    "institution": "IMPROVE; data from FED at CIRA, Colorado State University",
    "license": "Public domain (US federal government data).",
    "references": (
        "Malm, W. C., J. F. Sisler, D. Huffman, R. A. Eldred, and T. A. Cahill (1994), "
        "Spatial and seasonal trends in particle concentration and optical extinction in "
        "the United States, J. Geophys. Res., 99, 1347-1370."
    ),
    "acknowledgement": (
        "IMPROVE is a collaborative association of state, tribal, and federal agencies, and "
        "international partners. US Environmental Protection Agency is the primary funding "
        "source, with contracting and research support from the National Park Service. The "
        "Air Quality Group at the University of California, Davis is the central analytical "
        "laboratory, with ion analysis provided by Research Triangle Institute, and carbon "
        "analysis provided by Desert Research Institute."
    ),
    "comment": f"Check the IMPROVE data advisories before use: {ADVISORIES_URL}",
}

_LISTED_RE = re.compile(
    r'href="[^"]*/(IMPAER_(\d{4})(?:_(\d{4}))?\.txt\.zip)"[^<]*</a></td>'
    r"\s*<td>[^<]*</td>\s*<td>[^<]*</td>\s*<td>(\d{1,2}/\d{1,2}/\d{4})</td>"
)
_ROW_RE = re.compile(r"<tr>(.*?)</tr>", re.S)
_CELL_RE = re.compile(r"<td[^>]*>(.*?)</td>", re.S)


def file_name(year: int) -> str:
    """The FED file holding ``year``."""
    return EARLY_FILE if year in EARLY_YEARS else f"IMPAER_{year}.txt.zip"


def parse_listing(text: str) -> Dict[str, pd.Timestamp]:
    """``{file name: export date}`` of the IMPAER files on FED's data-files page.

    Only the single-year files and the 1988-1999 file are kept; the other multi-year
    files repeat years that have files of their own.
    """
    listed = {}
    for name, first, last, updated in _LISTED_RE.findall(text):
        if last and name != EARLY_FILE:
            continue
        listed[name] = pd.Timestamp(pd.to_datetime(updated, format="%m/%d/%Y"))
    return listed


def year_settled(year: int, listing: Dict[str, pd.Timestamp]) -> bool:
    """Whether ``year``'s file is listed and was exported once the year was complete."""
    updated = listing.get(file_name(year))
    if updated is None:
        return False
    return year in EARLY_YEARS or updated >= pd.Timestamp(year + 1, SETTLE_MONTH, 1)


def _text(cell: str) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", cell)).strip()


def parse_fed_sites(text: str) -> pd.DataFrame:
    """The site table (``xplSite``) of FED's IMPROVE dataset page.

    Returns:
        One row per site: ``site_code``, ``site_name``, ``country``, ``state``,
        ``epa_code`` (empty if none), ``latitude``, ``longitude`` and ``elevation``.
    """
    start = text.find('id="xplSite"')
    if start < 0:
        raise ValueError("improve: no site table (xplSite) on the FED dataset page")
    end = text.find("</table>", start)
    rows = []
    for row in _ROW_RE.findall(text[start:end]):
        cells = [_text(c) for c in _CELL_RE.findall(row)]
        if len(cells) < 11:
            continue
        _, code, name, country, state, epa, lat, lon, elev = cells[:9]
        rows.append(
            {
                "site_code": code,
                "site_name": name,
                "country": country,
                "state": state,
                "epa_code": epa,
                "latitude": pd.to_numeric(lat, errors="coerce"),
                "longitude": pd.to_numeric(lon, errors="coerce"),
                "elevation": pd.to_numeric(elev, errors="coerce"),
            }
        )
    if not rows:
        raise ValueError("improve: the FED site table has no rows")
    return pd.DataFrame(rows).drop_duplicates("site_code", keep="first")


def read_aqs_sites(raw: bytes) -> pd.DataFrame:
    """EPA's AQS site table (zipped CSV) as ``epa_code``, position, elevation and offset."""
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        name = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
        frame = pd.read_csv(archive.open(name), dtype=str, keep_default_na=False)
    code = frame["State Code"].str.zfill(2) + frame["County Code"].str.zfill(3)
    code = code + frame["Site Number"].str.zfill(4)
    return pd.DataFrame(
        {
            "epa_code": code,
            "aqs_latitude": pd.to_numeric(frame["Latitude"], errors="coerce"),
            "aqs_longitude": pd.to_numeric(frame["Longitude"], errors="coerce"),
            "aqs_elevation": pd.to_numeric(frame["Elevation"], errors="coerce"),
            "aqs_offset": pd.to_numeric(frame["GMT Offset"], errors="coerce"),
        }
    ).drop_duplicates("epa_code", keep="first")


def site_roster(fed: pd.DataFrame, aqs: pd.DataFrame) -> pd.DataFrame:
    """FED's sites, positioned and given a UTC offset from AQS where the EPA code matches.

    A site without a usable AQS row keeps FED's position and takes ``round(lon / 15)``.
    """
    out = fed.merge(aqs, on="epa_code", how="left")
    matched = (out["epa_code"] != "") & out["aqs_offset"].notna() & out["aqs_latitude"].notna()
    out["latitude"] = out["aqs_latitude"].where(matched, out["latitude"])
    out["longitude"] = out["aqs_longitude"].where(matched, out["longitude"])
    has_elevation = matched & out["aqs_elevation"].notna()
    out["elevation"] = out["aqs_elevation"].where(has_elevation, out["elevation"])
    nominal = np.round(out["longitude"].to_numpy("float64") / 15.0)
    out["utc_offset_hours"] = np.where(matched, out["aqs_offset"], nominal)
    out["utc_offset_source"] = np.where(matched, "aqs", "longitude")
    return out[["site_code", *SITE_COLUMNS]].reset_index(drop=True)


def exact_floats(texts: pd.Series) -> np.ndarray:
    """Decimal strings as float64, exactly; NaN for empty, unreadable or -999."""
    codes, uniques = pd.factorize(texts, use_na_sentinel=False)

    def one(text: str) -> float:
        try:
            value = float(text)
        except ValueError:
            return np.nan
        return np.nan if value == MISSING else value

    return np.array([one(t) for t in uniques], dtype="float64")[codes]


def read_year(raw: bytes, year: int) -> pd.DataFrame:
    """The rows of ``year`` in one zipped IMPAER file, every column a string."""
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        name = next(n for n in archive.namelist() if n.lower().endswith(".txt"))
        frame = pd.read_csv(
            archive.open(name), sep="|", dtype=str, keep_default_na=False, engine="c"
        )
    frame.columns = [c.strip() for c in frame.columns]
    missing = [c for c in COLUMNS if c not in frame.columns]
    if missing:
        raise ValueError(f"improve: {name} lacks columns {missing}")
    return frame[frame["FactDate"].str.startswith(f"{year}-")].reset_index(drop=True)


def _blank(texts: pd.Series) -> np.ndarray:
    """Strings with FED's ``---`` placeholder as empty."""
    return texts.str.strip().replace("---", "").to_numpy(dtype=object)


def year_table(rows: pd.DataFrame, roster: pd.DataFrame, year: int) -> pd.DataFrame:
    """A year's rows typed, with each row's series key and site, ordered by date, series.

    A repeat of a sample (site, POC, date, parameter, module) keeps the first.
    """
    out = pd.DataFrame(
        {
            "site_code": rows["SiteCode"].str.strip().to_numpy(dtype=object),
            "poc": pd.to_numeric(rows["POC"]).to_numpy("int64"),
            "parameter": rows["ParamCode"].str.strip().to_numpy(dtype=object),
            "module": _blank(rows["F3"]),
            "method_id": pd.to_numeric(rows["MethodID"]).to_numpy("int64"),
            "units": rows["Units"].str.strip().to_numpy(dtype=object),
            "sample_date": pd.to_datetime(rows["FactDate"], format="%Y-%m-%d").to_numpy(
                "datetime64[ns]"
            ),
            "value": exact_floats(rows["FactValue"]),
            "uncertainty": exact_floats(rows["Unc"]),
            "mdl": exact_floats(rows["MDL"]),
            "status": rows["Status"].str.strip().to_numpy(dtype=object),
            "provider_status": rows["ProviderStatus"].str.strip().to_numpy(dtype=object),
            "objective": _blank(rows["F2"]),
        }
    )
    out = out.sort_values(["sample_date", *SERIES_KEY], kind="stable")
    before = len(out)
    out = out.drop_duplicates(["site_code", "poc", "sample_date", "parameter", "module"])
    if len(out) < before:
        logger.warning(f"improve: dropped {before - len(out)} repeated sample(s) in {year}")
    sites = roster.set_index("site_code")
    unknown = sorted(set(out["site_code"]) - set(sites.index))
    if unknown:
        logger.warning(f"improve: sites not in the FED site table, offset 0: {unknown}")
    offset = sites["utc_offset_hours"].reindex(out["site_code"]).fillna(0.0).to_numpy()
    out["time"] = out["sample_date"].to_numpy("datetime64[ns]") - (offset * 3600e9).astype(
        "timedelta64[ns]"
    )
    return out.reset_index(drop=True)


def series_table(table: pd.DataFrame, roster: pd.DataFrame) -> pd.DataFrame:
    """The distinct series of a :func:`year_table`, with their sites' metadata."""
    series = table[list(SERIES_KEY)].drop_duplicates().reset_index(drop=True)
    series = series.merge(roster, on="site_code", how="left")
    for column in ("site_name", "country", "state", "epa_code"):
        series[column] = series[column].fillna("")
    series["utc_offset_hours"] = series["utc_offset_hours"].fillna(0.0)
    series["utc_offset_source"] = series["utc_offset_source"].fillna("unknown")
    return series[list(SERIES_COLUMNS)]


def _keys(frame: pd.DataFrame) -> pd.Index:
    return pd.MultiIndex.from_frame(frame[list(SERIES_KEY)].astype(object))


def to_dataset(
    table: pd.DataFrame, roster: pd.DataFrame, stored: pd.DataFrame, start: int
) -> xr.Dataset:
    """A :func:`year_table` in the store's layout.

    Args:
        table: The year's rows.
        roster: From :func:`site_roster`.
        stored: The store's series key columns, in order (empty before the first write).
        start: The store's length on ``observation``.

    Returns:
        Variables on ``observation``, ``series`` (series new to the store only) and ``day``.
    """
    seen = series_table(table, roster)
    known = _keys(stored) if len(stored) else pd.MultiIndex.from_tuples([], names=SERIES_KEY)
    new = seen[~_keys(seen).isin(known)].reset_index(drop=True)
    index = known.append(_keys(new)) if len(new) else known
    series_index = index.get_indexer(_keys(table))
    if (series_index < 0).any():
        raise ValueError("improve: a row's series is not in the series table")
    dates = table["sample_date"].to_numpy("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(dates, return_index=True, return_counts=True)
    obs, ser = "observation", "series"
    data = {
        "time": (obs, table["time"].to_numpy("datetime64[ns]")),
        "series_index": (obs, series_index.astype("int32")),
        **{c: (obs, table[c].to_numpy("float64")) for c in ("value", "uncertainty", "mdl")},
        **{
            c: (obs, table[c].to_numpy(dtype=object))
            for c in ("status", "provider_status", "objective")
        },
        "day_date": ("day", day_dates),
        "day_start": ("day", (start + day_first).astype("int64")),
        "day_count": ("day", day_counts.astype("int64")),
    }
    if len(new):
        for column in SERIES_COLUMNS:
            values = new[column]
            if column in ("poc", "method_id"):
                data[column] = (ser, values.to_numpy("int64"))
            elif column in ("latitude", "longitude", "elevation", "utc_offset_hours"):
                data[column] = (ser, values.to_numpy("float64"))
            else:
                data[column] = (ser, values.astype(str).to_numpy(dtype=object))
    ds = xr.Dataset(data)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    if start == 0:
        ds.attrs.update(STORE_ATTRS)
    return ds


def _stored(repo: icechunk.Repository) -> tuple[pd.DataFrame, int]:
    """The store's series key columns and its length on ``observation``."""
    empty = pd.DataFrame({c: pd.Series(dtype=object) for c in SERIES_KEY})
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return empty, 0
    if "site_code" not in group:
        return empty, 0
    keys = pd.DataFrame({c: np.asarray(group[c][:]) for c in SERIES_KEY})
    for column in ("poc", "method_id"):
        keys[column] = keys[column].astype("int64")
    return keys, int(group["time"].shape[0])


class ImproveProvider(BaseProvider):
    """One calendar year of IMPROVE samples into ``bkr/obs/improve.icechunk``."""

    name = "improve"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(self, config=None):
        """A provider; the listing and site tables are read on first use."""
        super().__init__(config=config)
        self._listing: tuple[float, Dict[str, pd.Timestamp]] | None = None
        self._roster: tuple[float, pd.DataFrame] | None = None

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where downloaded files are kept."""
        return self.config.data_dir / "improve"

    def _get(self, url: str) -> bytes:
        raw = read_bytes(url, retries=5, backoff=5.0, timeout=300.0)
        if raw is None:
            raise RuntimeError(f"{self.name}: could not read {url}")
        return raw

    def listing(self) -> Dict[str, pd.Timestamp]:
        """FED's IMPAER files and export dates, read at most hourly."""
        if self._listing is None or time.monotonic() - self._listing[0] > 3600:
            listed = parse_listing(self._get(LISTING_URL).decode("utf-8", errors="replace"))
            if not listed:
                raise RuntimeError(f"{self.name}: no IMPAER files listed on {LISTING_URL}")
            self._listing = (time.monotonic(), listed)
        return self._listing[1]

    def roster(self) -> pd.DataFrame:
        """The site table (:func:`site_roster`), read at most daily."""
        if self._roster is None or time.monotonic() - self._roster[0] > 86400:
            fed = parse_fed_sites(self._get(SITES_URL).decode("utf-8", errors="replace"))
            aqs = read_aqs_sites(self._get(AQS_SITES_URL))
            self._roster = (time.monotonic(), site_roster(fed, aqs))
        return self._roster[1]

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The year's file, downloaded once per export; [] until FED lists it settled."""
        year = naive_utc(it).year
        listing = self.listing()
        if not year_settled(year, listing):
            logger.info(f"{self.name}: no settled file for {year} yet")
            return []
        name = file_name(year)
        stem = name.removesuffix(".txt.zip")
        path = self.cache_dir / f"{stem}.{listing[name]:%Y%m%d}.txt.zip"
        if not path.exists():
            url = FILE_URL.format(name=name)
            logger.info(f"{self.name}: downloading {url}")
            if download_one(url, path, retries=5, backoff=10.0, timeout=600.0) is None:
                raise RuntimeError(f"{self.name}: could not download {url}")
            for old in self.cache_dir.glob(f"{stem}.*.txt.zip"):
                if old != path:
                    old.unlink(missing_ok=True)
        return [str(path)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The year's rows (:func:`year_table`) on ``row``, with the site table."""
        year = naive_utc(it).year
        started = time.monotonic()
        rows = read_year(pathlib.Path(input_files[0]).read_bytes(), year)
        roster = self.roster()
        table = year_table(rows, roster, year)
        ds = xr.Dataset(
            {c: ("row", table[c].to_numpy()) for c in table.columns}
            | {f"site_{c}": ("site", roster[c].to_numpy()) for c in roster.columns}
        )
        ds.attrs["improve_year"] = f"{year}"
        logger.info(
            f"{self.name}: {len(table)} row(s) for {year} in {time.monotonic() - started:.0f} s"
        )
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the year's rows, its new series and its days, with the ledger.

        Returns:
            True if rows were written; False for a year without any.
        """
        year = processed.attrs["improve_year"]
        if processed.sizes.get("row", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, year, label=self.name)
                logger.info(f"{self.name}: {year} has no samples; recorded as empty")
            return False
        by_dim = {k: processed[k] for k in processed.data_vars}
        table = pd.DataFrame({k: v.values for k, v in by_dim.items() if v.dims == ("row",)})
        roster = pd.DataFrame(
            {k.removeprefix("site_"): v.values for k, v in by_dim.items() if v.dims == ("site",)}
        )
        stored, start = _stored(repo)
        return multidim.append_partition(
            repo, to_dataset(table, roster, stored, start), year, label=self.name
        )


def open_improve(
    start,
    end,
    parameter: str | Iterable[str] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Samples starting between two times, with their series' attributes, as one table.

    Only the sample dates that can hold such times are read, through the ``day`` index.

    Args:
        start: First sample start, UTC, inclusive.
        end: Last sample start, UTC, exclusive.
        parameter: Keep only these parameter codes (``"SO4f"``, ``["OCf", "ECf"]``).
        bbox: Keep only sites inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with the sample variables and the series' key and
        site columns, ordered by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    days = store["day_date"].values
    # A sample starts at local midnight, UTC-12 to UTC+14 of its date.
    lowest = (start - pd.Timedelta(14, "h")).floor("D")
    wanted = (days >= np.datetime64(lowest, "ns")) & (
        days < np.datetime64(end + pd.Timedelta(14, "h"), "ns")
    )
    first = np.asarray(group["day_start"][:])[wanted]
    count = np.asarray(group["day_count"][:])[wanted]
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
    if parameter is not None:
        wanted_params = [parameter] if isinstance(parameter, str) else list(parameter)
        keep &= np.isin(series["parameter"].values[index], wanted_params)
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
    "FIRST_YEAR",
    "ImproveProvider",
    "STORE_PREFIX",
    "file_name",
    "open_improve",
    "parse_fed_sites",
    "parse_listing",
    "read_aqs_sites",
    "read_year",
    "site_roster",
    "to_dataset",
    "year_settled",
    "year_table",
]

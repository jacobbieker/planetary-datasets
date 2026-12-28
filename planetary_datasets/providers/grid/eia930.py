"""EIA-930 Hourly Electric Grid Monitor, per balancing authority.

Hourly demand, day-ahead demand forecast, net generation, total interchange and net
generation by fuel for every balancing authority (BA) in the contiguous United States,
Alaska and Hawaii, from 2015-07 (fuel mix from 2018-07). EIA publishes it as half-yearly
"Balance" CSV files, a bulk download that needs no API key.

Store layout: ``time`` (hour *start*, UTC) x ``respondent`` (BA code). EIA labels each row
with the UTC time at the *end* of the hour; one hour is subtracted so ``time`` is the
start of the hour a value covers. A partition is one calendar month. Files are cut by
*local* data date, so a UTC month straddles two files at its edges; the neighbouring files
are fetched and the rows clipped to the month. Hours a BA did not report are NaN.

EIA revises past values; the store is append-only and keeps what was published when the
month was ingested.

Reuse: U.S. government publications are in the public domain; EIA asks for credit.
https://www.eia.gov/about/copyrights_reuse.php

Environment: none.
"""

from __future__ import annotations

import functools
import pathlib
import time as _time

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider

BASE_URL = "https://www.eia.gov/electricity/gridmonitor/sixMonthFiles/"
FILE_URL = BASE_URL + "EIA930_BALANCE_{year}_{half}.csv"
SOURCE_URL = "https://www.eia.gov/electricity/gridmonitor/"
LICENSE_URL = "https://www.eia.gov/about/copyrights_reuse.php"
LICENSE_TEXT = (
    "U.S. government publications are in the public domain and are not subject to copyright "
    "protection. You may use and/or distribute any of our data, files, databases, reports, "
    "graphs, charts, and other information products that are on our website or that you "
    "receive through our email distribution service. However, if you use or reproduce any "
    "of our information products, you should use an acknowledgment, which includes the "
    'publication date, such as: "Source: U.S. Energy Information Administration (Oct 2008)."'
)
ATTRIBUTION = (
    "Source: U.S. Energy Information Administration, Hourly Electric Grid Monitor (EIA-930)"
)

#: Akamai in front of eia.gov refuses clients whose User-Agent is empty or a bare library
#: default, and answers a missing file with an HTML page and status 200.
USER_AGENT = "Mozilla/5.0 (compatible; planetary-datasets grid-eia930)"
FIRST_MONTH = "2015-07-01"
FIRST_FILE = (2015, "Jul_Dec")

#: Fixed so every month appends onto the same axis. A BA that appears later is dropped
#: with a warning; widen this and start a new store when that happens.
RESPONDENTS = (
    "AEC", "AECI", "AVA", "AVRN", "AZPS", "BANC", "BHBA", "BPAT", "CHPD", "CISO",
    "CPLE", "CPLW", "DEAA", "DOPD", "DUK", "EEI", "EPE", "ERCO", "FMPP", "FPC",
    "FPL", "GCPD", "GLHB", "GRID", "GRIF", "GRMA", "GVL", "GWA", "HGMA", "HST",
    "IID", "IPCO", "ISNE", "JEA", "LDWP", "LGEE", "MISO", "NEVP", "NSB", "NWMT",
    "NYIS", "OVEC", "PACE", "PACW", "PGE", "PJM", "PNM", "PSCO", "PSEI", "SC",
    "SCEG", "SCL", "SEC", "SEPA", "SIKE", "SOCO", "SPA", "SRP", "SWPP", "SWPW",
    "TAL", "TEC", "TEPC", "TIDC", "TPWR", "TVA", "WACM", "WALC", "WAUE", "WAUW",
    "WWA", "YAD",
)  # fmt: skip

#: Source column -> stored variable. The "(Imputed)" columns are the intermediate step
#: between reported and adjusted values and are not kept.
FUELS = {
    "Coal": "coal",
    "Natural Gas": "natural_gas",
    "Nuclear": "nuclear",
    "All Petroleum Products": "petroleum",
    "Hydropower and Pumped Storage": "hydro",
    "Solar": "solar",
    "Wind": "wind",
    "Other Fuel Sources": "other",
    "Unknown Fuel Sources": "unknown",
}
COLUMNS: dict[str, str] = {
    "Demand Forecast (MW)": "demand_forecast",
    "Demand (MW)": "demand",
    "Net Generation (MW)": "net_generation",
    "Total Interchange (MW)": "total_interchange",
    "Sum(Valid DIBAs) (MW)": "sum_valid_dibas",
    "Demand (MW) (Adjusted)": "demand_adjusted",
    "Net Generation (MW) (Adjusted)": "net_generation_adjusted",
    "Total Interchange (MW) (Adjusted)": "total_interchange_adjusted",
}
for _src, _name in FUELS.items():
    COLUMNS[f"Net Generation (MW) from {_src}"] = f"net_generation_{_name}"
    COLUMNS[f"Net Generation (MW) from {_src} (Adjusted)"] = f"net_generation_{_name}_adjusted"

VARIABLES = tuple(COLUMNS.values())
UNITS = {v: "MW" for v in VARIABLES}
TIME_FORMAT = "%m/%d/%Y %I:%M:%S %p"


class IncompleteMonthError(RuntimeError):
    """The published files do not yet cover the whole month."""


def half_year_files(start: pd.Timestamp, end: pd.Timestamp) -> list[tuple[int, str]]:
    """The (year, half) file labels covering local dates around ``[start, end)`` UTC."""
    days = pd.date_range((start - pd.Timedelta(1, "D")).normalize(), end + pd.Timedelta(1, "D"))
    return sorted({(d.year, "Jan_Jun" if d.month <= 6 else "Jul_Dec") for d in days})


def is_csv(path: pathlib.Path) -> bool:
    """True for a real balance CSV, False for the HTML page EIA returns for a missing file."""
    with open(path, "rb") as handle:
        return handle.read(24).lstrip(b"\xef\xbb\xbf").startswith(b'"Balancing Authority"')


def download(
    url: str,
    dest: pathlib.Path,
    retries: int = 3,
    timeout: float = 600.0,
    missing: tuple[int, ...] = (404,),
):
    """Download ``url`` to ``dest``; None when EIA has no such file, raises on server errors.

    ``missing`` lists the statuses meaning "no file": EIA answers a file that does not exist
    with 403 from some clients, which for a month's own file is indistinguishable from a block.
    """
    import requests

    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_suffix(dest.suffix + ".part")
    last: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, timeout=timeout, headers={"User-Agent": USER_AGENT})
            if response.status_code in missing:
                return None
            response.raise_for_status()
            part.write_bytes(response.content)
            if not is_csv(part):
                part.unlink()
                return None
            part.replace(dest)
            return dest
        except requests.RequestException as exc:
            last = exc
            part.unlink(missing_ok=True)
            if attempt < retries:
                _time.sleep(5 * attempt)
    raise RuntimeError(f"{retries} attempts failed for {url}: {last}")


def read_balance(path: pathlib.Path) -> pd.DataFrame:
    """:func:`_read_balance`, remembering the last few files: a backfill reads each three times."""
    path = pathlib.Path(path)
    return _read_balance(path, path.stat().st_mtime_ns).copy()


@functools.lru_cache(maxsize=4)
def _read_balance(path: pathlib.Path, mtime_ns: int) -> pd.DataFrame:
    """One balance CSV as rows of ``respondent``, ``region``, ``time`` and the variables.

    ``time`` is the start of the UTC hour. Columns a file lacks (the fuel mix before
    2018-07) are absent from the result.
    """
    header = pd.read_csv(path, nrows=0).columns
    wanted = ["Balancing Authority", "UTC Time at End of Hour", "Region"]
    wanted += [c for c in COLUMNS if c in header]
    df = pd.read_csv(path, usecols=wanted, dtype=str)
    out = pd.DataFrame(
        {
            "respondent": df["Balancing Authority"].str.strip(),
            "region": df["Region"].fillna("").str.strip(),
            "time": pd.to_datetime(df["UTC Time at End of Hour"], format=TIME_FORMAT)
            - pd.Timedelta(1, "h"),
        }
    )
    for column, name in COLUMNS.items():
        if column in df:
            out[name] = pd.to_numeric(df[column].str.replace(",", ""), errors="coerce").astype(
                "float32"
            )
    return out


def to_dataset(rows: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp) -> xr.Dataset:
    """Pivot rows to a ``time`` x ``respondent`` dataset on the hourly axis ``[start, end)``."""
    times = pd.date_range(start, end, freq="h", inclusive="left")
    index = {code: i for i, code in enumerate(RESPONDENTS)}
    unknown = sorted(set(rows["respondent"]) - set(index))
    if unknown:
        logger.warning(f"eia930: dropping respondent(s) outside the fixed axis: {unknown}")
    rows = rows[rows["respondent"].isin(index)]
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    rows = rows.drop_duplicates(["respondent", "time"], keep="last")
    ti = ((rows["time"] - start) // pd.Timedelta(1, "h")).to_numpy()
    ri = rows["respondent"].map(index).to_numpy()

    data = {}
    for name in VARIABLES:
        array = np.full((len(times), len(RESPONDENTS)), np.nan, dtype="float32")
        if name in rows:
            array[ti, ri] = rows[name].to_numpy(dtype="float32")
        data[name] = (("time", "respondent"), array, {"units": UNITS[name]})

    # Per hour, not per respondent: a coordinate built from one month would lock in "" for
    # any respondent absent from the first month written.
    region = np.full((len(times), len(RESPONDENTS)), "", dtype="<U8")
    region[ti, ri] = rows["region"].to_numpy(dtype="<U8")
    data["region"] = (
        ("time", "respondent"),
        region,
        {"long_name": "EIA region of the respondent"},
    )
    return xr.Dataset(
        data,
        coords={
            "time": times.to_numpy(dtype="datetime64[ns]"),
            "respondent": np.array(RESPONDENTS, dtype="<U8"),
        },
        attrs={
            "title": "EIA-930 Hourly Electric Grid Monitor (balancing authority balance data)",
            "source": "U.S. Energy Information Administration, Form EIA-930",
            "source_url": SOURCE_URL,
            "license": LICENSE_TEXT,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION,
            "citation": ATTRIBUTION,
            "time_convention": "start of the UTC hour (EIA labels the end of the hour)",
            "revisions": "EIA revises past values; this store keeps the values as first ingested",
        },
    )


class EIA930Provider(BaseProvider):
    """EIA-930 hourly balancing-authority data, one partition per calendar month."""

    name = "grid-eia930"
    store_prefix = "bkr/obs/grid/eia930.icechunk"
    append_dim = "time"
    alignment_coords = ("respondent",)
    partition_freq = "MS"

    #: Files younger than this are re-downloaded; older ones are reused from the cache.
    cache_hours = 12.0

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where the half-yearly files are kept between partitions."""
        return self.config.data_dir / "eia930"

    @staticmethod
    def window(it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The month ``it`` falls in, as ``[start, end)``."""
        start = pd.Timestamp(it).tz_localize(None) if pd.Timestamp(it).tzinfo else pd.Timestamp(it)
        start = start.normalize().replace(day=1)
        return start, start + pd.offsets.MonthBegin(1)

    def _cached(self, year: int, half: str, own: bool = True) -> pathlib.Path | None:
        dest = self.cache_dir / f"EIA930_BALANCE_{year}_{half}.csv"
        if dest.is_file() and _time.time() - dest.stat().st_mtime < self.cache_hours * 3600:
            return dest
        missing = (404,) if own else (403, 404)
        return download(FILE_URL.format(year=year, half=half), dest, missing=missing)

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download (or reuse) the half-yearly files around the month ``it``."""
        start, end = self.window(it)
        paths = {}
        own = (start.year, "Jan_Jun" if start.month <= 6 else "Jul_Dec")
        for year, half in half_year_files(start, end):
            if (year, half) < FIRST_FILE:
                continue
            path = self._cached(year, half, own=(year, half) == own)
            if path is not None:
                paths[(year, half)] = path
        if own not in paths:
            logger.info(f"{self.name}: no file published for {start:%Y-%m}")
            return []
        return [str(p) for p in paths.values()]

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        """Pivot the month to ``time`` x ``respondent``; raise if the files stop short."""
        start, end = self.window(it)
        rows = pd.concat([read_balance(pathlib.Path(p)) for p in input_files], ignore_index=True)
        if rows["time"].max() < end - pd.Timedelta(1, "h") - pd.Timedelta(12, "h"):
            raise IncompleteMonthError(
                f"{self.name}: files end {rows['time'].max()}, month {start:%Y-%m} not complete"
            )
        ds = to_dataset(rows, start, end)
        if not np.isfinite(ds["demand"].values).any():
            raise IncompleteMonthError(f"{self.name}: no demand reported in {start:%Y-%m}")
        return ds

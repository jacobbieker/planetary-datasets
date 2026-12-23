"""NESO Historic Demand Data: GB national demand, embedded wind/solar and interconnector flows.

Half-hourly (settlement period) outturn for Great Britain from 2001, published by the
National Energy System Operator as one CSV per year on its CKAN data portal. No key is
needed. Store layout: ``time`` (start of the half hour, UTC). A settlement day starts at
local midnight, so a day has 46, 48 or 50 periods; ``time`` is derived from the local date
and period, which keeps the clock-change days exact. A partition is one calendar month.

The yearly file is also where the portal publishes forecast rows for the days ahead
(``FORECAST_ACTUAL_INDICATOR`` = ``F``); only actual (``A``) rows are stored. NESO publishes
about 21 days in arrears and later revises solar and demand; the store is append-only and
keeps what was published when the month was ingested. Columns a year does not have (the
interconnectors that did not yet exist) are NaN.

Licence: National Energy SO Open Data Licence v1.0 (OGL v3.0 based); attribution
"Supported by National Energy SO Open Data".

Environment: none.
"""

from __future__ import annotations

import pathlib
import re
import time as _time

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider

PACKAGE_URL = "https://api.neso.energy/api/3/action/package_show?id=historic-demand-data"
SOURCE_URL = "https://www.neso.energy/data-portal/historic-demand-data"
LICENSE_URL = "https://www.neso.energy/data-portal/ngeso-open-licence"
LICENSE_TEXT = (
    "National Energy SO Open Data Licence v1.0. These licence terms and conditions apply to "
    "the National Energy System Operator (NESO) datasets as specified within the NESO data "
    "portal service and are based on version 3.0 of the Open Government Licence with specific "
    "amendments for NESO. The Licensor grants you a worldwide, royalty-free, perpetual, "
    "non-exclusive licence to use the Information subject to the conditions below. You are "
    "free to: copy, publish, distribute and transmit the Information; adapt the Information; "
    "exploit the Information commercially and non-commercially for example, by combining it "
    "with other Information, or by including it in your own product or application. You must "
    "(where you do any of the above): Acknowledge NESO as the source of the Information by "
    "including the following attribution statement 'Supported by National Energy SO Open Data'. "
    "Ensure our other intellectual property rights, including all logos, design rights, "
    "patents and trademarks, are protected."
)
ATTRIBUTION = "Supported by National Energy SO Open Data"
USER_AGENT = "planetary-datasets (neso-demand)"
FIRST_MONTH = "2001-01-01"
SETTLEMENT_TZ = "Europe/London"

#: Source columns, all MW except the capacities (MW installed). Fixed so every month
#: appends onto the same set; a column NESO adds later is dropped with a warning.
VARIABLES = (
    "ND", "TSD", "ENGLAND_WALES_DEMAND", "EMBEDDED_WIND_GENERATION", "EMBEDDED_WIND_CAPACITY",
    "EMBEDDED_SOLAR_GENERATION", "EMBEDDED_SOLAR_CAPACITY", "NON_BM_STOR",
    "PUMP_STORAGE_PUMPING", "SCOTTISH_TRANSFER", "IFA_FLOW", "IFA2_FLOW", "BRITNED_FLOW",
    "MOYLE_FLOW", "EAST_WEST_FLOW", "NEMO_FLOW", "NSL_FLOW", "ELECLINK_FLOW", "VIKING_FLOW",
    "GREENLINK_FLOW",
)  # fmt: skip
DESCRIPTIONS = {
    "ND": "National Demand (transmission system demand excluding pumping and interconnector export)",
    "TSD": "Transmission System Demand (ND plus pump storage pumping and interconnector exports)",
    "ENGLAND_WALES_DEMAND": "England and Wales transmission demand",
    "EMBEDDED_WIND_GENERATION": "Estimated embedded wind generation",
    "EMBEDDED_WIND_CAPACITY": "Estimated embedded wind capacity",
    "EMBEDDED_SOLAR_GENERATION": "Estimated embedded solar generation",
    "EMBEDDED_SOLAR_CAPACITY": "Estimated embedded solar capacity",
    "NON_BM_STOR": "Non-BM Short Term Operating Reserve",
    "PUMP_STORAGE_PUMPING": "Electricity used to pump storage",
    "SCOTTISH_TRANSFER": "Transfer from Scotland to England",
}
DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%d-%b-%Y", "%d-%b-%y")


class IncompleteMonthError(RuntimeError):
    """The published yearly file does not yet hold the whole month as actuals."""


def resource_urls(timeout: float = 60.0) -> dict[int, str]:
    """Year -> CSV URL from the CKAN package; the current year's file has its own name."""
    import requests

    response = requests.get(PACKAGE_URL, timeout=timeout, headers={"User-Agent": USER_AGENT})
    response.raise_for_status()
    urls = {}
    for res in response.json()["result"]["resources"]:
        match = re.search(r"Historic Demand Data (\d{4})", res.get("name", ""))
        if match and str(res.get("format", "")).upper() == "CSV":
            urls[int(match.group(1))] = res["url"]
    return urls


def download(url: str, dest: pathlib.Path, retries: int = 3, timeout: float = 300.0):
    """Download ``url`` to ``dest`` atomically; raise after ``retries`` failures."""
    import requests

    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_suffix(dest.suffix + ".part")
    last: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, timeout=timeout, headers={"User-Agent": USER_AGENT})
            response.raise_for_status()
            part.write_bytes(response.content)
            part.replace(dest)
            return dest
        except requests.RequestException as exc:
            last = exc
            part.unlink(missing_ok=True)
            if attempt < retries:
                _time.sleep(5 * attempt)
    raise RuntimeError(f"{retries} attempts failed for {url}: {last}")


def parse_dates(values: pd.Series) -> pd.Series:
    """Settlement dates in whichever of the formats the year's file uses."""
    values = values.astype(str).str.strip()
    for fmt in DATE_FORMATS:
        parsed = pd.to_datetime(values, format=fmt, errors="coerce")
        if parsed.notna().all():
            return parsed
    raise ValueError(f"unrecognised settlement date format: {values.iloc[0]!r}")


def read_demand(path: pathlib.Path) -> pd.DataFrame:
    """One yearly CSV as rows of ``time`` (UTC half-hour start), ``forecast`` and the variables."""
    df = pd.read_csv(path, dtype=str)
    df.columns = [c.strip().upper() for c in df.columns]
    local = parse_dates(df["SETTLEMENT_DATE"]).dt.tz_localize(SETTLEMENT_TZ)
    period = pd.to_numeric(df["SETTLEMENT_PERIOD"]).astype(int)
    time = (local.dt.tz_convert("UTC").dt.tz_localize(None)) + pd.to_timedelta(
        (period - 1) * 30, unit="min"
    )
    out = pd.DataFrame({"time": time})
    flag = df.get("FORECAST_ACTUAL_INDICATOR")
    out["forecast"] = (flag.str.strip().str.upper() == "F") if flag is not None else False
    known = set(VARIABLES)
    extra = sorted(set(df.columns) - known - {"SETTLEMENT_DATE", "SETTLEMENT_PERIOD"})
    extra = [c for c in extra if c != "FORECAST_ACTUAL_INDICATOR"]
    if extra:
        logger.warning(f"neso-demand: ignoring unknown column(s) {extra}; widen VARIABLES")
    for name in VARIABLES:
        if name in df:
            out[name] = pd.to_numeric(df[name], errors="coerce").astype("float32")
    return out


def to_dataset(rows: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp) -> xr.Dataset:
    """Actual rows as a ``time`` dataset on the half-hourly axis ``[start, end)`` UTC."""
    times = pd.date_range(start, end, freq="30min", inclusive="left")
    rows = rows[~rows["forecast"]]
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    rows = rows.drop_duplicates("time", keep="last")
    ti = ((rows["time"] - start) // pd.Timedelta(30, "min")).to_numpy()
    data = {}
    for name in VARIABLES:
        array = np.full(len(times), np.nan, dtype="float32")
        if name in rows:
            array[ti] = rows[name].to_numpy(dtype="float32")
        attrs = {"units": "MW", "long_name": DESCRIPTIONS.get(name, name.replace("_", " ").title())}
        data[name.lower()] = (("time",), array, attrs)
    present = np.zeros(len(times), dtype="int8")
    present[ti] = 1
    data["published"] = (("time",), present, {"long_name": "1 where NESO published an actual row"})
    return xr.Dataset(
        data,
        coords={"time": times.to_numpy(dtype="datetime64[ns]")},
        attrs={
            "title": "NESO Historic Demand Data (GB, half-hourly)",
            "source": "National Energy System Operator (NESO) data portal, Historic Demand Data",
            "source_url": SOURCE_URL,
            "license": LICENSE_TEXT,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION,
            "citation": ATTRIBUTION,
            "time_convention": "start of the half hour, UTC (settlement day starts at local midnight)",
            "revisions": "NESO revises past demand and solar; this store keeps the values as first ingested",
        },
    )


class NesoDemandProvider(BaseProvider):
    """NESO half-hourly GB demand, one partition per calendar month."""

    name = "grid-neso-demand"
    store_prefix = "bkr/obs/grid/neso_demand.icechunk"
    append_dim = "time"
    alignment_coords = ()
    partition_freq = "MS"

    #: Yearly files younger than this are reused; the portal updates the current year daily.
    cache_hours = 6.0

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where the yearly files are kept between partitions."""
        return self.config.data_dir / "neso_demand"

    @staticmethod
    def window(it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The month ``it`` falls in, as ``[start, end)``."""
        t = pd.Timestamp(it)
        start = (t.tz_localize(None) if t.tzinfo else t).normalize().replace(day=1)
        return start, start + pd.offsets.MonthBegin(1)

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download (or reuse) the yearly files the month ``it`` touches."""
        start, end = self.window(it)
        years = sorted({start.year, (start - pd.Timedelta(1, "D")).year, end.year})
        urls = resource_urls()
        paths = []
        for year in years:
            if year not in urls:
                continue
            dest = self.cache_dir / f"demanddata_{year}.csv"
            fresh = dest.is_file() and _time.time() - dest.stat().st_mtime < self.cache_hours * 3600
            paths.append(str(dest if fresh else download(urls[year], dest)))
        if start.year not in urls:
            logger.info(f"{self.name}: no file published for {start:%Y-%m}")
            return []
        return paths

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        """Concatenate the yearly files and cut the month; raise if actuals stop short."""
        start, end = self.window(it)
        rows = pd.concat([read_demand(pathlib.Path(p)) for p in input_files], ignore_index=True)
        ds = to_dataset(rows, start, end)
        have, want = int(ds["published"].sum()), len(ds["time"])
        if have < want:
            raise IncompleteMonthError(
                f"{self.name}: {have} of {want} half hours of {start:%Y-%m} published as actuals"
            )
        return ds

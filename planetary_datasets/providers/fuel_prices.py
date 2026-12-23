"""Fuel prices: GB System Average Price (SAP) of gas, daily, from the ONS dataset.

Source: ONS "System Average Price (SAP) of gas" (daily SAP traded on the On-the-Day Commodity
Market, plus a 7-day rolling mean; source National Gas Transmission), one workbook that holds
the whole history from 2018-01-01 and is republished with a lag of about 10 days. Keyless.
Stored in group ``gb_sap`` of ``bkr/obs/energy/fuel_prices.icechunk``, one row per gas day
(``time`` is the gas day's calendar date at 00:00, no timezone shift).

Licence (ONS page footer, quoted 2026-12-23): "All content is available under the Open
Government Licence v3.0, except where otherwise stated". The dataset page names no exception.

Group ``henry_hub`` holds the EIA Henry Hub daily spot price, research-only opt-in (EIA marks the
series "copyright: Thomson-Reuters"); see :class:`HenryHubProvider`.

Not stored: the ONS monthly series (a mean of the daily one). Not ingested: carbon prices (EEX and
ICE licences bar onward dissemination, no Ember carbon price file exists); see the PR.

Partition: one gas day. :meth:`FuelPricesProvider.run_available` writes every new day at once.
"""

from __future__ import annotations

import pathlib
import re
import time
import xml.etree.ElementTree as ET
import zipfile
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.store import existing_times

DATASET_URL = (
    "https://www.ons.gov.uk/economy/economicoutputandproductivity/output/datasets/"
    "systemaveragepricesapofgas"
)
FILE_BASE = "https://www.ons.gov.uk"
USER_AGENT = "planetary-datasets (fuel-prices)"
SHEET = "1.Daily SAP Gas"
FIRST_DAY = "2018-01-01"
LICENSE = "Open Government Licence v3.0"
LICENSE_URL = "http://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
LICENSE_QUOTE = (
    "All content is available under the Open Government Licence v3.0, except where otherwise stated"
)
ATTRIBUTION = (
    "Contains public sector information licensed under the Open Government Licence v3.0. "
    "Source: Office for National Statistics, System Average Price (SAP) of gas; "
    "underlying data National Gas Transmission."
)
_NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
_RNS = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"
_SLEEP_S = 1.0
_EPOCH = pd.Timestamp("1899-12-30")
_FILE_RE = re.compile(r'href="(/file\?uri=[^"]*systemaveragepriceofgasdataset[^"]*\.xlsx)"')


def _get(url: str, session=None) -> requests.Response:
    """GET with retries on 429/5xx and a polite pause."""
    getter = session or requests
    last: Exception | None = None
    for attempt in range(4):
        try:
            resp = getter.get(url, headers={"User-Agent": USER_AGENT}, timeout=120)
            if resp.status_code == 429 or resp.status_code >= 500:
                time.sleep(10 * (attempt + 1))
                continue
            resp.raise_for_status()
            time.sleep(_SLEEP_S)
            return resp
        except requests.RequestException as exc:
            last = exc
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"ONS request failed: {url}: {last}")


def latest_file_url(html: str) -> str:
    """URL of the newest workbook linked from the dataset page (the first edition listed)."""
    found = _FILE_RE.findall(html)
    if not found:
        raise RuntimeError("no SAP workbook link on the ONS dataset page")
    return FILE_BASE + found[0].replace("&amp;", "&")


def _col(ref: str) -> str:
    return re.match(r"[A-Z]+", ref).group(0)


def read_daily_sheet(path) -> pd.DataFrame:
    """Daily SAP table of the workbook at ``path`` as a ``date``-indexed frame.

    Columns ``sap`` (SAP, actual day) and ``sap_7d_mean`` (7-day rolling mean incl. the day), both
    p/kWh; the source's ``[x]`` marker (unavailable) and blanks are NaN.
    """
    with zipfile.ZipFile(path) as z:
        wb = ET.fromstring(z.read("xl/workbook.xml"))
        rels = ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))
        targets = {r.get("Id"): r.get("Target") for r in rels}
        rid = next(s.get(_RNS) for s in wb.find("m:sheets", _NS) if s.get("name") == SHEET)
        target = targets[rid].lstrip("/")
        sheet = ET.fromstring(z.read(target if target.startswith("xl/") else f"xl/{target}"))
    rows = []
    for row in sheet.iterfind(".//m:sheetData/m:row", _NS):
        cells = {}
        for c in row.iterfind("m:c", _NS):
            v = c.find("m:v", _NS)
            if v is None or c.get("t") in ("s", "str", "inlineStr", "e"):
                continue
            cells[_col(c.get("r"))] = float(v.text)
        if "A" in cells and cells["A"] > 30000:  # a date serial; skips title and header rows
            rows.append((cells["A"], cells.get("B", np.nan), cells.get("C", np.nan)))
    if not rows:
        raise RuntimeError("no daily rows found in the SAP workbook")
    arr = np.array(rows, dtype="float64")
    idx = pd.DatetimeIndex(_EPOCH + pd.to_timedelta(arr[:, 0], unit="D")).normalize()
    df = pd.DataFrame({"sap": arr[:, 1], "sap_7d_mean": arr[:, 2]}, index=idx)
    df.index.name = "time"
    return df[~df.index.duplicated(keep="last")].sort_index()


def build_dataset(df: pd.DataFrame) -> xr.Dataset:
    """Dataset of the rows in ``df`` with the licence attributes."""
    ds = xr.Dataset(
        {
            "sap": ("time", df["sap"].to_numpy("float64")),
            "sap_7d_mean": ("time", df["sap_7d_mean"].to_numpy("float64")),
        },
        coords={"time": df.index.to_numpy("datetime64[ns]")},
    )
    ds["sap"].attrs.update(
        units="p/kWh",
        long_name="GB System Average Price of gas, actual day (On-the-Day Commodity Market)",
    )
    ds["sap_7d_mean"].attrs.update(
        units="p/kWh",
        long_name="SAP 7-day rolling mean over the 7 days up to and including the day (ONS)",
    )
    ds.attrs.update(
        title="GB System Average Price (SAP) of gas, daily",
        source="Office for National Statistics, System Average Price (SAP) of gas; "
        "underlying data National Gas Transmission",
        source_url=DATASET_URL,
        license=LICENSE,
        license_url=LICENSE_URL,
        license_text=LICENSE_QUOTE,
        license_checked="2026-12-23, from the ONS dataset page footer",
        attribution=ATTRIBUTION,
        time_convention="gas day calendar date at 00:00 (the day runs 06:00-06:00 UK time)",
        revisions="official statistics in development; the source is revised and append-only "
        "here, so a stored value is the one published when ingested",
    )
    return ds


class FuelPricesProvider(BaseProvider):
    """GB SAP of gas, one gas day per partition (group ``gb_sap``)."""

    name = "fuel_prices_gb_sap"
    append_dim = "time"
    store_prefix = "bkr/obs/energy/fuel_prices.icechunk"
    group = "gb_sap"
    guard_memory = False

    read_frame = staticmethod(read_daily_sheet)
    build = staticmethod(build_dataset)

    def missing_timesteps(self, desired):
        """Days in ``desired`` not yet in the group."""
        desired = list(desired)
        stored = existing_times(self.get_icechunk_repo(), append_dim="time", group=self.group)
        if stored.size == 0:
            return desired
        return [t for t in desired if np.datetime64(pd.Timestamp(t), "ns") not in stored]

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the newest workbook into ``temp_dir``."""
        page = _get(DATASET_URL).text
        resp = _get(latest_file_url(page))
        path = pathlib.Path(temp_dir) / "sap.xlsx"
        path.write_bytes(resp.content)
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The partition's day; empty when the source has not published it yet."""
        day = pd.Timestamp(it).normalize()
        df = self.read_frame(input_files[0])
        if day not in df.index:
            return xr.Dataset()
        return self.build(df.loc[[day]])

    def _write(self, ds: xr.Dataset) -> bool:
        repo = self.get_icechunk_repo()
        target = self.store_for(ds, repo)
        return self.write_to_icechunk(target, self.prepare_names(ds, target))

    def run_partition(self, it, check_present: bool = True) -> bool:
        """As the base; a day the source does not have yet is nothing to do (retry later)."""
        if check_present and not self.missing_timesteps(pd.DatetimeIndex([it])):
            return False
        with self.local_tempdir() as temp_dir:
            files = self.fetch(it, temp_dir=temp_dir)
            ds = self.process(files, it, temp_dir=temp_dir)
            if ds.sizes.get("time", 0) == 0:
                return False
            return self._write(ds)

    def run_available(self) -> int:
        """Append every published day not yet stored in one commit; returns the days written."""
        with self.local_tempdir() as temp_dir:
            files = self.fetch(None, temp_dir=temp_dir)
            df = self.read_frame(files[0])
            have = existing_times(self.get_icechunk_repo(), append_dim="time", group=self.group)
            df = df[~df.index.isin(pd.DatetimeIndex(have))]
            if df.empty:
                return 0
            self._write(self.build(df))
            return len(df)


# ---------------------------------------------------------------------------------------------
# Henry Hub (EIA), research-only opt-in
# ---------------------------------------------------------------------------------------------

EIA_BULK_URL = "https://www.eia.gov/opendata/bulk/NG.zip"
EIA_SERIES = "NG.RNGWHHD.D"
EIA_FIRST_DAY = "1997-01-07"
#: www.eia.gov refuses a custom User-Agent (403); the plain curl one is served.
EIA_USER_AGENT = "curl/8.7.1"
EIA_REUSE_URL = "https://www.eia.gov/about/copyrights_reuse.php"
EIA_LICENSE_TEXT = (
    "U.S. government publications are in the public domain and are not subject to copyright "
    "protection. You may use and/or distribute any of our data, files, databases, reports, graphs, "
    "charts, and other information products that are on our website or that you receive through our "
    "email distribution service. However, if you use or reproduce any of our information products, "
    "you should use an acknowledgment, which includes the publication date, such as: "
    '"Source: U.S. Energy Information Administration (Oct 2008)." '
    "You may see on our website documents, illustrations, photographs, or other information "
    "resources contributed or licensed by private individuals, companies, or organizations that may "
    "be protected by U.S. and foreign copyright laws. Transmission or reproduction of protected "
    "items beyond that allowed by fair use as defined in the copyright laws requires the written "
    "permission of the copyright owners."
)
EIA_COPYRIGHT_MARKER = 'EIA bulk metadata of series NG.RNGWHHD.D: "copyright":"Thomson-Reuters","source":"Thomson-Reuters"'


def read_henry_hub(path) -> pd.DataFrame:
    """Henry Hub daily spot price ($/MMBtu) from the EIA ``NG.zip`` bulk file at ``path``."""
    import json

    with zipfile.ZipFile(path) as z:
        name = next(n for n in z.namelist() if n.lower().endswith(".txt"))
        with z.open(name) as f:
            for line in f:
                if EIA_SERIES.encode() in line[:60]:
                    d = json.loads(line)
                    if d.get("series_id") == EIA_SERIES:
                        break
            else:
                raise RuntimeError(f"{EIA_SERIES} not in the EIA bulk file")
    idx = pd.to_datetime([r[0] for r in d["data"]], format="%Y%m%d")
    vals = [np.nan if r[1] is None else float(r[1]) for r in d["data"]]
    df = pd.DataFrame({"henry_hub": vals}, index=idx)
    df.index.name = "time"
    return df[~df.index.duplicated(keep="last")].sort_index()


def build_henry_hub(df: pd.DataFrame) -> xr.Dataset:
    """Dataset of the Henry Hub rows in ``df`` with the licence attributes."""
    ds = xr.Dataset(
        {"henry_hub": ("time", df["henry_hub"].to_numpy("float64"))},
        coords={"time": df.index.to_numpy("datetime64[ns]")},
    )
    ds["henry_hub"].attrs.update(
        units="USD/MMBtu", long_name="Henry Hub natural gas spot price, daily"
    )
    ds.attrs.update(
        title="Henry Hub natural gas spot price, daily (EIA)",
        source="U.S. Energy Information Administration, Henry Hub Natural Gas Spot Price, Daily "
        "(series NG.RNGWHHD.D; source Thomson-Reuters)",
        source_url="https://www.eia.gov/dnav/ng/hist/rngwhhdD.htm",
        license="research-only opt-in: EIA reuse terms with a third-party copyright marker",
        license_class="research-only",
        license_url=EIA_REUSE_URL,
        license_text=EIA_LICENSE_TEXT,
        copyright_marker=EIA_COPYRIGHT_MARKER,
        license_checked="2026-12-23, EIA reuse page and bulk file metadata",
        attribution="Source: U.S. Energy Information Administration (Dec 2026); series source "
        "Thomson-Reuters.",
        time_convention="trading day calendar date at 00:00",
    )
    return ds


class HenryHubProvider(FuelPricesProvider):
    """Henry Hub daily spot price, one day per partition (group ``henry_hub``). Research-only."""

    name = "fuel_prices_henry_hub"
    group = "henry_hub"
    read_frame = staticmethod(read_henry_hub)
    build = staticmethod(build_henry_hub)

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the EIA natural gas bulk file into ``temp_dir``."""
        last: Exception | None = None
        for attempt in range(4):
            try:
                resp = requests.get(
                    EIA_BULK_URL, headers={"User-Agent": EIA_USER_AGENT}, timeout=300
                )
                if resp.status_code == 429 or resp.status_code >= 500:
                    time.sleep(10 * (attempt + 1))
                    continue
                resp.raise_for_status()
                path = pathlib.Path(temp_dir) / "NG.zip"
                path.write_bytes(resp.content)
                return [str(path)]
            except requests.RequestException as exc:
                last = exc
                time.sleep(5 * (attempt + 1))
        raise RuntimeError(f"EIA bulk download failed: {last}")

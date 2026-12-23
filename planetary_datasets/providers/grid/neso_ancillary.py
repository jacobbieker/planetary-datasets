"""NESO ancillary-service auction results and balancing (BSUoS) costs.

Two stores under ``bkr/obs/grid/`` from the NESO CKAN data portal (``api.neso.energy``, no key):

* ``neso_ancillary``: a ragged long table keyed by ``time`` = delivery start (UTC). Rows:
  ``summary`` (cleared volume and price per auction/product/delivery period), ``unit``
  (per unit and delivery period: volume and clearing price, participant, technology, post code)
  and ``bid`` (the 2020-21 Dynamic Containment low-frequency daily service bids, accepted or
  rejected). Products: DCH/DCL, DMH/DML, DRH/DRL (Dynamic Containment, Moderation, Regulation),
  and from 2024-03 the reserve products PBR/NBR, PQR/NQR, PSR/NSR (EAC platform).
  Four resource eras are joined: DC bid master data (2020-10 to 2021-09), DC/DR/DM results
  (2021-09 to 2023-11, delivery times in LOCAL clock time, converted here), EAC results
  (2023-11 on, UTC) and EAC-BR trial balancing reserve (2024-03 to 2025-10).
* ``neso_bm_costs``: half-hourly (UTC settlement period start) daily-balancing costs and volumes by
  component (2017-04 on) and BSUoS price, charge and cost for the II, SF and RF settlement runs.

EFA blocks: an EFA day starts 23:00 local the evening before and has six 4 h blocks (local start
hours 23, 03, 07, 11, 15, 19). On clock-change days the first or last block is 3 h or 5 h in UTC.

Licence: National Energy SO Open Data Licence v1.0; attribution
"Supported by National Energy SO Open Data".

Environment: none.
"""

from __future__ import annotations

import json
import pathlib
import re
import time as _time

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.providers.grid.neso_demand import (
    ATTRIBUTION,
    LICENSE_TEXT,
    LICENSE_URL,
    SETTLEMENT_TZ,
    IncompleteMonthError,
)
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

API = "https://api.neso.energy"
USER_AGENT = "planetary-datasets (neso-ancillary)"
MIN_GAP = 0.45
FIRST_ANCILLARY_MONTH = "2020-10-01"
FIRST_COSTS_MONTH = "2016-04-01"
HALF_HOUR = pd.Timedelta(30, "min")
#: Last-start margin before month end: the last response block starts at 18:00 or 19:00 UTC.
MONTH_END_MARGIN = pd.Timedelta(6, "h")

_last_request = [0.0]


def get(url: str, params: dict | None = None, stream_to: pathlib.Path | None = None, retries=5):
    """GET with a >= 0.45 s gap, retries on 429/5xx; with ``stream_to`` the body goes to a file."""
    import requests

    last: Exception | None = None
    for attempt in range(retries):
        wait = MIN_GAP - (_time.monotonic() - _last_request[0])
        if wait > 0:
            _time.sleep(wait)
        _last_request[0] = _time.monotonic()
        try:
            r = requests.get(
                url, params=params, headers={"User-Agent": USER_AGENT}, timeout=300, stream=True
            )
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"{r.status_code} for {url}")
            r.raise_for_status()
            if stream_to is None:
                return r.json()
            part = stream_to.with_suffix(stream_to.suffix + ".part")
            with open(part, "wb") as fh:
                for chunk in r.iter_content(1 << 20):
                    fh.write(chunk)
            part.replace(stream_to)
            return stream_to
        except (requests.RequestException, ValueError) as exc:
            last = exc
            _time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"{retries} attempts failed for {url}: {last}")


def package_resources(package: str) -> list[dict]:
    """CSV resources (id, name) of a portal dataset."""
    payload = get(f"{API}/api/3/action/package_show", {"id": package})
    return [
        {"id": r["id"], "name": r.get("name", "")}
        for r in payload["result"]["resources"]
        if str(r.get("format", "")).upper() == "CSV"
    ]


def resource_span(resource_id: str, column: str) -> tuple[pd.Timestamp, pd.Timestamp] | None:
    """Min and max of a timestamp column of a datastore resource (None if it is empty)."""
    sql = f'select min("{column}") as lo, max("{column}") as hi from "{resource_id}"'
    rows = get(f"{API}/api/3/action/datastore_search_sql", {"sql": sql})["result"]["records"]
    if not rows or rows[0]["lo"] is None:
        return None
    return pd.Timestamp(rows[0]["lo"]), pd.Timestamp(rows[0]["hi"])


def month_window(it) -> tuple[pd.Timestamp, pd.Timestamp]:
    """The calendar month ``it`` falls in as naive-UTC ``[start, end)``."""
    t = pd.Timestamp(it)
    if t.tzinfo is not None:
        t = t.tz_convert("UTC").tz_localize(None)
    start = t.normalize().replace(day=1)
    return start, start + pd.offsets.MonthBegin(1)


def local_to_utc(values) -> pd.Series:
    """Naive Europe/London clock times as naive UTC (block starts never fall in the repeated hour)."""
    local = pd.to_datetime(pd.Series(values))
    zoned = local.dt.tz_localize(SETTLEMENT_TZ, ambiguous="NaT", nonexistent="NaT")
    return zoned.dt.tz_convert("UTC").dt.tz_localize(None)


def sp_start_utc(dates, periods) -> pd.Series:
    """UTC start of settlement periods; the settlement day starts at local midnight."""
    local = pd.to_datetime(pd.Series(dates)).dt.normalize().dt.tz_localize(SETTLEMENT_TZ)
    utc = local.dt.tz_convert("UTC").dt.tz_localize(None)
    return utc + pd.to_timedelta((pd.to_numeric(pd.Series(periods)).to_numpy() - 1) * 30, "min")


def efa_of(start_utc: pd.Series) -> tuple[pd.Series, pd.Series]:
    """EFA date (local date of the EFA day) and block 1-6 containing a UTC delivery start."""
    local = pd.to_datetime(start_utc).dt.tz_localize("UTC").dt.tz_convert(SETTLEMENT_TZ)
    shifted = local + pd.Timedelta(1, "h")
    date = shifted.dt.tz_localize(None).dt.normalize()
    block = (shifted.dt.hour // 4 + 1).astype("int8")
    return date, block


# ---------------------------------------------------------------------------------------------
# ancillary results
# ---------------------------------------------------------------------------------------------

SOURCE_PRIORITY = ("eac", "eac_br", "dc_2021_2023", "dc_bids_2020")
ROW_KEY = ["time", "row_type", "product", "unit", "auction_id", "unit_result_id"]
CANCELLED_VALUES = {"1", "true", "yes", "y", "cancelled", "t"}

STRING_WIDTHS = {
    "row_type": 8, "service": 24, "product": 12, "unit": 24, "participant": 80,
    "technology": 32, "post_code": 12, "unit_result_id": 40, "source": 16,
}  # fmt: skip
COLUMNS = (
    "time", "row_type", "service", "product", "auction_id", "unit", "participant", "technology",
    "post_code", "unit_result_id", "delivery_end", "volume_mw", "offered_mw", "price",
    "total_cost_gbp", "accepted", "source",
)  # fmt: skip
VAR_ATTRS = {
    "volume_mw": "cleared (summary), executed (unit) or accepted (bid) volume, MW",
    "offered_mw": "offered volume, MW (bid rows only)",
    "price": "clearing price GBP/MW/h (bid rows: availability fee)",
    "total_cost_gbp": "total cost of the bid, GBP (bid rows only)",
    "accepted": "1 accepted, 0 rejected, -1 not applicable",
    "duration_min": "delivery period length in minutes (end minus start, UTC)",
    "efa_block": "EFA block 1-6 containing the delivery start (local start hours 23, 3, 7, 11, 15, 19)",
    "efa_date": "local date of the EFA day containing the delivery start",
}
SERVICE_OF_PRODUCT = {
    "DCH": "Response", "DCL": "Response", "DMH": "Response", "DML": "Response",
    "DRH": "Response", "DRL": "Response",
}  # fmt: skip
MARKET_PRODUCT = {"DC LF": "DCL"}


def _empty() -> pd.DataFrame:
    return pd.DataFrame({c: pd.Series(dtype="object") for c in COLUMNS})


def _frame(n: int, **cols) -> pd.DataFrame:
    out = pd.DataFrame(index=range(n))
    out["row_type"] = cols.get("row_type", "")
    for c in (
        "service",
        "product",
        "unit",
        "participant",
        "technology",
        "post_code",
        "unit_result_id",
    ):
        out[c] = cols.get(c, "")
    out["auction_id"] = cols.get("auction_id", -1)
    out["time"] = cols["time"]
    out["delivery_end"] = cols["delivery_end"]
    for c in ("volume_mw", "offered_mw", "price", "total_cost_gbp"):
        out[c] = cols.get(c, np.nan)
    out["accepted"] = cols.get("accepted", -1)
    out["source"] = cols["source"]
    return out


def _num(s) -> pd.Series:
    return pd.to_numeric(s, errors="coerce")


def _txt(s) -> pd.Series:
    return s.fillna("").astype(str).str.strip()


def read_eac(path, row_type: str, source: str) -> pd.DataFrame:
    """EAC / EAC-BR results CSV (UTC times); ``row_type`` is ``summary`` or ``unit``."""
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    n = len(df)
    product = _txt(df["auctionProduct"])
    base = dict(
        row_type=row_type,
        service=_txt(df["serviceType"]),
        product=product,
        time=pd.to_datetime(df["deliveryStart"]),
        delivery_end=pd.to_datetime(df["deliveryEnd"]),
        price=_num(df["clearingPrice"]),
        source=source,
    )
    if row_type == "summary":
        base["auction_id"] = _num(df["auctionID"]).fillna(-1).astype("int32")
        base["volume_mw"] = _num(df["clearedVolume"])
    else:
        base.update(
            unit=_txt(df["auctionUnit"]),
            participant=_txt(df["registeredAuctionParticipant"]),
            technology=_txt(df["technologyType"]),
            post_code=_txt(df["postCode"]),
            unit_result_id=_txt(df["unitResultID"]),
            volume_mw=_num(df["executedQuantity"]),
        )
        ids = _txt(df["unitResultID"]).str.split("#\\|\\|#").str[0]
        base["auction_id"] = _num(ids).fillna(-1).astype("int32")
    return _frame(n, **base)


def read_dc_results(path, row_type: str) -> pd.DataFrame:
    """2021-23 DC/DR/DM results CSV; delivery times are local clock time."""
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    if "Cancelled" in df:
        gone = _txt(df["Cancelled"]).str.lower().isin(CANCELLED_VALUES).to_numpy()
        if gone.any():
            logger.warning(f"{path}: dropping {int(gone.sum())} cancelled row(s)")
            df = df[~gone].reset_index(drop=True)
    product = _txt(df["Service"])
    base = dict(
        row_type=row_type,
        service=product.map(SERVICE_OF_PRODUCT).fillna("Response"),
        product=product,
        time=local_to_utc(df["Delivery Start"]),
        delivery_end=local_to_utc(df["Delivery End"]),
        volume_mw=_num(df["Cleared Volume"]),
        price=_num(df["Clearing Price"]),
        source="dc_2021_2023",
    )
    if row_type == "unit":
        base.update(
            unit=_txt(df["Unit Name"]),
            participant=_txt(df["Company"]),
            technology=_txt(df["Technology Type"]),
            post_code=_txt(df["Location"]),
        )
    out = _frame(len(df), **base)
    bad = out["time"].isna() | out["delivery_end"].isna()
    if bad.any():  # clock times in the repeated or skipped hour
        logger.warning(f"{path}: dropping {int(bad.sum())} row(s) with unusable local times")
        out = out[~bad].reset_index(drop=True)
    return out


def read_dc_bids(path) -> pd.DataFrame:
    """2020-21 Dynamic Containment bids (daily service, UTC times)."""
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    market = _txt(df["Market Name"])
    status = _txt(df["Accepted or Rejected"]).str.lower()
    return _frame(
        len(df),
        row_type="bid",
        service="Response",
        product=market.map(MARKET_PRODUCT).fillna(market),
        time=pd.to_datetime(df["Delivery Start UTC"]),
        delivery_end=pd.to_datetime(df["Delivery End UTC"]),
        unit=_txt(df["Response Unit"]),
        participant=_txt(df["Agent or Applicant"]),
        technology=_txt(df["Technology Type"]),
        unit_result_id=_txt(df["Unique bid number"]),
        volume_mw=_num(df["Volume Accepted"]),
        offered_mw=_num(df["Volume offered"]),
        price=_num(df["Availability Fee"]),
        total_cost_gbp=_num(df["Total Cost"]),
        accepted=status.map({"accepted": 1, "rejected": 0}).fillna(-1).astype("int8"),
        source="dc_bids_2020",
    )


def build_ancillary_dataset(
    start: pd.Timestamp, end: pd.Timestamp, rows: pd.DataFrame
) -> xr.Dataset:
    """The long table as a ``time`` dataset clipped to ``[start, end)``; no silent string truncation."""
    rank = rows["source"].map({s: i for i, s in enumerate(SOURCE_PRIORITY)})
    rank = rank.fillna(len(SOURCE_PRIORITY))
    shared = rows.groupby(ROW_KEY, sort=False)["source"].transform("nunique") > 1
    worse = rank > rank.groupby([rows[c] for c in ROW_KEY], sort=False).transform("min")
    rows = rows[~(shared & worse)]  # same key from two eras: keep the best source only
    rows = rows.drop_duplicates().sort_values(["time", "row_type", "product", "unit"], kind="stable")
    efa_date, efa_block = efa_of(rows["time"])
    data = {}
    for name in COLUMNS[1:]:
        col = rows[name]
        attrs = {"long_name": VAR_ATTRS[name]} if name in VAR_ATTRS else {}
        if name in STRING_WIDTHS:
            width = STRING_WIDTHS[name]
            longest = int(col.str.len().max()) if len(col) else 0
            if longest > width:
                raise ValueError(f"{name}: value of {longest} characters exceeds width {width}")
            arr = col.to_numpy().astype(f"<U{width}")
        elif name == "delivery_end":
            minutes = ((col - rows["time"]) / pd.Timedelta(1, "min")).fillna(-1)
            if (minutes < 0).any():
                logger.warning(f"{int((minutes < 0).sum())} row(s) without a usable delivery end")
            data["duration_min"] = (
                ("time",),
                minutes.to_numpy(dtype="int16"),
                {"long_name": VAR_ATTRS["duration_min"]},
            )
            continue
        elif name == "auction_id":
            arr = col.to_numpy(dtype="int32")
        elif name == "accepted":
            arr = col.to_numpy(dtype="int8")
        else:
            arr = col.to_numpy(dtype="float32")
        data[name] = (("time",), arr, attrs)
    data["efa_date"] = (
        ("time",),
        efa_date.to_numpy(dtype="datetime64[ns]"),
        {"long_name": VAR_ATTRS["efa_date"]},
    )
    data["efa_block"] = (
        ("time",),
        efa_block.to_numpy(dtype="int8"),
        {"long_name": VAR_ATTRS["efa_block"]},
    )
    ds = xr.Dataset(
        data,
        coords={"time": rows["time"].to_numpy(dtype="datetime64[ns]")},
        attrs={
            "title": "NESO ancillary-service auction results (DC, DM, DR, BR, QR, SR)",
            "source": "National Energy System Operator (NESO) data portal: EAC auction results, EAC-BR auction results, Dynamic Containment/Regulation/Moderation auction results",
            "source_url": "https://www.neso.energy/data-portal/eac-auction-results",
            "license": LICENSE_TEXT,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION,
            "citation": ATTRIBUTION,
            "time_convention": "time = delivery start, UTC; duration_min gives the end. The 2021-09..2023-11 source files carry local clock time and are converted",
            "row_types": "summary = cleared volume/price per auction, product and period; unit = per unit and period; bid = 2020-21 DC low-frequency daily bids",
            "efa_note": "6 blocks per EFA day from 23:00 local; 3 h or 5 h blocks in UTC on clock-change days",
            "revisions": "append-only; values as first ingested",
        },
    )
    return clip_to_window(ds, start, end)


class NesoAncillaryProvider(PointObservationProvider):
    """NESO ancillary auction results, one month of delivery starts per partition."""

    name = "grid-neso-ancillary"
    store_prefix = "bkr/obs/grid/neso_ancillary.icechunk"
    append_dim = "time"
    partition_freq = "MS"
    cache_hours = 6.0

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where the resource dumps are kept between partitions."""
        return self.local_dir("neso_ancillary")

    def sources(self) -> list[tuple[dict, str, str, str]]:
        """(resource, row type or reader tag, source tag, span column) in priority order."""
        out = []
        for res in package_resources("dynamic-containment-data"):
            n = res["name"]
            if n == "Dynamic Containment Masterdata":
                out.append((res, "bid", "dc_bids_2020", "Delivery Start UTC"))
            elif re.search(r"Results Summary Master Data", n):
                out.append((res, "dc_summary", "dc_2021_2023", "Delivery Start"))
            elif re.search(r"Results By Unit Master Data", n):
                out.append((res, "dc_unit", "dc_2021_2023", "Delivery Start"))
        for package, tag in (("eac-br-auction-results", "eac_br"), ("eac-auction-results", "eac")):
            for res in package_resources(package):
                n = res["name"]
                if "Daily" in n or "Orders" in n:
                    continue
                kind = (
                    "summary"
                    if "Results Summary" in n
                    else "unit"
                    if "Results By Unit" in n
                    else None
                )
                if kind:
                    out.append((res, kind, tag, "deliveryStart"))
        return out

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download (or reuse) the dumps of every resource that overlaps the month."""
        start, end = month_window(it)
        if end <= pd.Timestamp(FIRST_ANCILLARY_MONTH):
            return []
        paths = []
        for res, kind, tag, column in self.sources():
            span = resource_span(res["id"], column)
            if span is None:
                continue
            lo, hi = span
            pad = pd.Timedelta(1, "D")  # local-time eras shift by up to an hour
            if hi + pad < start or lo - pad >= end:
                continue
            dest = self.cache_dir / f"{kind}__{tag}__{res['id']}.csv"
            fresh = dest.is_file() and _time.time() - dest.stat().st_mtime < self.cache_hours * 3600
            if not fresh:
                get(f"{API}/datastore/dump/{res['id']}", {"format": "csv"}, stream_to=dest)
            paths.append(str(dest))
        return paths

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        """Parse the dumps, cut the month; raise if the summary stops short of the month end."""
        start, end = month_window(it)
        frames = []
        for p in map(pathlib.Path, input_files):
            kind, tag = p.name.split("__")[:2]
            if kind == "bid":
                df = read_dc_bids(p)
            elif kind in ("dc_summary", "dc_unit"):
                df = read_dc_results(p, kind.split("_")[1])
            else:
                df = read_eac(p, kind, "eac_br" if tag == "eac_br" else "eac")
            frames.append(df[(df["time"] >= start) & (df["time"] < end)])
        rows = pd.concat(frames or [_empty()], ignore_index=True)
        if rows.empty:
            raise IncompleteMonthError(f"{self.name}: no results for {start:%Y-%m}")
        last = rows.loc[rows["row_type"] == "summary", "time"].max()
        if rows["row_type"].eq("summary").any() and last < end - MONTH_END_MARGIN:
            raise IncompleteMonthError(f"{self.name}: summaries of {start:%Y-%m} end at {last}")
        logger.info(f"{self.name}: {len(rows)} rows for {start:%Y-%m}")
        return build_ancillary_dataset(start, end, rows)


# ---------------------------------------------------------------------------------------------
# BM / balancing costs
# ---------------------------------------------------------------------------------------------

COST_COMPONENTS = (
    "energy_imbalance", "frequency_control", "positive_reserve", "constraints",
    "negative_reserve", "other",
)  # fmt: skip
VOLUME_COMPONENTS = (
    "energy_imbalance", "frequency_control_offers", "frequency_control_bids", "positive_reserve",
    "constraint_offers", "constraint_bids", "negative_reserve", "other",
)  # fmt: skip
RUNS = ("ii", "sf", "rf")
RUN_FIELDS = {
    "price": ("GBP/MWh", "BSUoS price/tariff"),
    "charge": ("GBP", "half-hourly BSUoS charge / total recovery"),
    "actual_cost": ("GBP", "actual BSUoS cost of the period (from 2023-04)"),
    "volume": ("MWh", "BSUoS chargeable volume (from 2023-04)"),
}
BM_VARIABLES = (
    [f"cost_{c}" for c in COST_COMPONENTS]
    + [f"volume_{c}" for c in VOLUME_COMPONENTS]
    + [f"bsuos_{f}_{r}" for r in RUNS for f in RUN_FIELDS]
)


def _norm(name: str) -> str:
    """Column name reduced to lower-case words (units and the pre/post-2026-10 spellings merge)."""
    s = re.sub(r"[^a-z0-9]+", " ", name.lower())
    return re.sub(r"\s+", " ", re.sub(r"\b(gbp per mwh|gbp|mwh)\b", "", s)).strip()


def read_bm_costs(path, kind: str) -> pd.DataFrame:
    """One cost, volume or BSUoS CSV as rows of ``time`` (UTC) and renamed variables."""
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    cols = {_norm(c): c for c in df.columns}
    date = cols.get("sett date") or cols.get("settlement day") or cols.get("settlement date")
    period = cols.get("sett period") or cols.get("settlement period")
    out = pd.DataFrame({"time": sp_start_utc(pd.to_datetime(df[date]), df[period])})
    period_n = _num(df[period])
    out = out[period_n.between(1, 50).to_numpy()].reset_index(drop=True)
    df = df[period_n.between(1, 50).to_numpy()].reset_index(drop=True)

    def column(*names):
        for n in names:
            if n in cols:
                return _num(df[cols[n]])
        return None

    if kind == "cost":
        for c in COST_COMPONENTS:
            v = column(c.replace("_", " "))
            if v is not None:
                out[f"cost_{c}"] = v
    elif kind == "volume":
        for c in VOLUME_COMPONENTS:
            v = column(c.replace("_", " "))
            if v is not None:
                out[f"volume_{c}"] = v
    else:
        if "run type" not in cols:
            raise ValueError(f"{path}: no Run Type column in a BSUoS file")
        seen = set(_txt(df[cols["run type"]]).str.lower())
        if not seen <= set(RUNS):
            raise ValueError(f"{path}: unexpected BSUoS run type(s) {sorted(seen - set(RUNS))}")
        if not seen:
            return out
        if len(seen) > 1:
            raise ValueError(f"{path}: several BSUoS run types in one file: {sorted(seen)}")
        run = seen.pop()
        fields = {
            "price": column("bsuos price", "bsuos tariff"),
            "charge": column("half hourly charge", "bsuos total recovery"),
            "actual_cost": column("actual bsuos cost"),
            "volume": column("volume"),
        }  # fmt: skip
        for f, v in fields.items():
            if v is not None:
                out[f"bsuos_{f}_{run}"] = v
    return out


def build_bm_costs_dataset(
    start: pd.Timestamp, end: pd.Timestamp, rows: pd.DataFrame
) -> xr.Dataset:
    """Half-hourly dataset on ``[start, end)`` UTC; periods a source lacks are NaN."""
    times = pd.date_range(start, end, freq="30min", inclusive="left")
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    ti = ((rows["time"] - start) // HALF_HOUR).to_numpy()
    data = {}
    for name in BM_VARIABLES:
        arr = np.full(len(times), np.nan, dtype="float32")
        if name in rows:
            arr[ti] = rows[name].to_numpy(dtype="float32")
        if name.startswith("cost_"):
            unit, desc = "GBP", f"balancing cost: {name[5:].replace('_', ' ')}"
        elif name.startswith("volume_"):
            unit, desc = "MWh", f"balancing volume: {name[7:].replace('_', ' ')}"
        else:
            field, run = name[6:].rsplit("_", 1)
            unit, desc = RUN_FIELDS[field][0], f"{RUN_FIELDS[field][1]}, {run.upper()} run"
        data[name] = (("time",), arr, {"units": unit, "long_name": desc})
    present = np.zeros(len(times), dtype="int8")
    present[ti] = 1
    data["published"] = (
        ("time",),
        present,
        {"long_name": "1 where a balancing cost or BSUoS price row exists"},
    )
    return xr.Dataset(
        data,
        coords={"time": times.to_numpy(dtype="datetime64[ns]")},
        attrs={
            "title": "NESO balancing costs, volumes and BSUoS (GB, half-hourly)",
            "source": "National Energy System Operator (NESO) data portal: Daily Balancing Services Use of System (BSUoS) Cost and Volume Data; Current and Historic BSUoS Data",
            "source_url": "https://www.neso.energy/data-portal/daily-balancing-costs-balancing-services-use-of-system",
            "license": LICENSE_TEXT,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION,
            "citation": ATTRIBUTION,
            "time_convention": "start of the settlement period, UTC (settlement day starts at local midnight; 46/48/50 periods)",
            "run_types": json.dumps(
                {"ii": "Interim Initial", "sf": "Settlement Final", "rf": "Reconciliation Final"}
            ),
            "revisions": "append-only; BSUoS run types not yet published when a month is ingested stay NaN",
        },
    )


class NesoBmCostsProvider(BaseProvider):
    """NESO balancing costs/volumes and BSUoS, one partition per calendar month."""

    name = "grid-neso-bm-costs"
    store_prefix = "bkr/obs/grid/neso_bm_costs.icechunk"
    append_dim = "time"
    alignment_coords = ()
    partition_freq = "MS"
    cache_hours = 6.0
    MIN_COVERAGE = 0.99

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where the resource dumps are kept between partitions."""
        return self.config.data_dir / "neso_bm_costs"

    @staticmethod
    def window(it):
        """The month as ``[start, end)`` UTC."""
        return month_window(it)

    def sources(self, start: pd.Timestamp):
        """(resource, kind) for the files that can hold the month."""
        out = []
        fy = start.year if start.month >= 4 else start.year - 1
        for package, kind, pattern in (
            ("daily-balancing-costs-balancing-services-use-of-system", "cost", r"^Daily Balancing Costs (\d{4})-\d{4}"),
            ("daily-balancing-volume-balancing-services-use-of-system", "volume", r"^Daily Balancing Volume (\d{4})-\d{4}"),
        ):  # fmt: skip
            for res in package_resources(package):
                m = re.match(pattern, res["name"])
                if m and int(m.group(1)) == fy:
                    out.append((res, kind))
        for res in package_resources("current-balancing-services-use-of-system-bsuos-data"):
            if re.match(r"^(Historic|Current) (II|SF|RF) BSUoS Data", res["name"]):
                out.append((res, "bsuos"))
        return out

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download (or reuse) the dumps for the month."""
        start, end = self.window(it)
        if end <= pd.Timestamp(FIRST_COSTS_MONTH):
            return []
        paths = []
        for res, kind in self.sources(start):
            dest = self.cache_dir / f"{kind}__{res['id']}.csv"
            fresh = dest.is_file() and _time.time() - dest.stat().st_mtime < self.cache_hours * 3600
            if not fresh:
                dest.parent.mkdir(parents=True, exist_ok=True)
                get(f"{API}/datastore/dump/{res['id']}", {"format": "csv"}, stream_to=dest)
            paths.append(str(dest))
        return paths

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        """Merge the dumps on UTC time (later files win), cut the month; raise if costs stop short."""
        start, end = self.window(it)
        frames = []
        for p in map(pathlib.Path, input_files):
            df = read_bm_costs(p, p.name.split("__")[0])
            frames.append(df[(df["time"] >= start) & (df["time"] < end)])
        rows = pd.concat(frames, ignore_index=True)
        merged = rows.groupby("time", sort=True).last().reset_index() if len(rows) else rows
        have = int(_primary(merged).notna().any(axis=1).sum()) if len(merged) else 0
        want = len(pd.date_range(start, end, freq="30min", inclusive="left"))
        if have < self.MIN_COVERAGE * want:
            raise IncompleteMonthError(
                f"{self.name}: {have} of {want} periods of {start:%Y-%m} have costs"
            )
        ds = build_bm_costs_dataset(start, end, merged)
        ds["published"].values[:] = merged_flags(merged, start, len(ds["time"]))
        return ds


def _primary(frame: pd.DataFrame) -> pd.DataFrame:
    """Columns whose presence marks a period as published: costs, or BSUoS price before 2017-04."""
    return frame.filter(regex=r"^(cost_|bsuos_price_)")


def merged_flags(merged: pd.DataFrame, start: pd.Timestamp, n: int) -> np.ndarray:
    """1 where a period has any balancing cost value."""
    flag = np.zeros(n, dtype="int8")
    if len(merged):
        ok = _primary(merged).notna().any(axis=1).to_numpy()
        flag[((merged["time"] - start) // HALF_HOUR).to_numpy()[ok]] = 1
    return flag

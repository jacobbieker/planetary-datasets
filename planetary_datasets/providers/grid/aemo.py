"""AEMO National Electricity Market (NEM): dispatch and pre-dispatch prices, demand, flows, units.

Public monthly MMSDM archive on NEMWEB (no key), one partition per calendar month, 2015-01 on
(earlier months are one whole-database archive of tens of GB, not read here). Three stores:

``aemo`` (:class:`AemoDispatchProvider`)
    5-minute dispatch, ``time`` = end of the dispatch interval, UTC. Per region (NSW1, QLD1,
    SA1, TAS1, VIC1): energy and FCAS prices (DISPATCHPRICE), demand and supply
    (DISPATCHREGIONSUM). Per interconnector: flow, losses and limits
    (DISPATCHINTERCONNECTORRES).
``aemo_predispatch`` (:class:`AemoPredispatchProvider`)
    Pre-dispatch forecasts: ``run`` (nominal run time, UTC) by ``step`` (half-hour period
    ``step + 1`` ahead; valid time = ``run + (step + 1) * 30 min``) for price, demand and
    interconnector flow.
``aemo_units`` (:class:`AemoUnitsProvider`)
    Per-unit (DUID) dispatch targets, availability and initial output as a flat table (one row
    per unit per interval), with each unit's region, dispatch type and fuel
    (``CO2E_ENERGY_SOURCE``) from the registration tables of the same monthly archive.

AEMO times are market time (AEST, UTC+10, no daylight saving); all are converted to UTC. Prices
come from the pricing run (``INTERVENTION`` 0); quantities from the physical run (the
intervention run when AEMO intervened, else the normal one). Values are as first published
in the archive; AEMO may restate them, and the store keeps the month as ingested.

Licence: AEMO Copyright Permissions Notice, https://www.aemo.com.au/privacy-and-legal-notices/copyright-permissions
(paraphrase in ``LICENSE_TEXT``; the page is behind a bot challenge and could not be quoted).
Attribution: "AEMO", with the source url.

Environment: none.
"""

from __future__ import annotations

import io
import json
import pathlib
import re
import zipfile
from typing import Iterable
from urllib.parse import quote, unquote

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import download_one
from planetary_datasets.common.store import existing_times, has_committed_data
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

BASE_URL = "https://nemweb.com.au/Data_Archive/Wholesale_Electricity/MMSDM"
SOURCE_URL = "https://nemweb.com.au/"
LICENSE_URL = "https://www.aemo.com.au/privacy-and-legal-notices/copyright-permissions"
LICENSE_TEXT = (
    "AEMO Copyright Permissions Notice (paraphrased): AEMO material may be used, copied and "
    "reproduced, including for commercial purposes, provided AEMO is acknowledged as the "
    "source and the material is not presented as AEMO's endorsement or altered misleadingly. "
    "Read the notice at " + LICENSE_URL
)
ATTRIBUTION = "Source: Australian Energy Market Operator (AEMO), https://nemweb.com.au/"
USER_AGENT = "planetary-datasets (aemo-nemweb)"
FIRST_MONTH = "2015-01-01"
#: AEMO market time is a fixed UTC+10.
MARKET_OFFSET = pd.Timedelta(10, "h")
INTERVAL = pd.Timedelta(5, "min")
HALF_HOUR = pd.Timedelta(30, "min")
#: The market (trading) day, and so each month's pre-dispatch file, starts at 04:00 market time.
TRADING_DAY_START = pd.Timedelta(4, "h")
#: Share of a month's pre-dispatch runs (48 a day) and unit intervals that must be present.
MIN_RUN_COVERAGE = 0.95
#: A month's price table must cover this share of its 5-minute intervals.
MIN_COVERAGE = 0.99
STEPS = 96
STRING_WIDTH = 32

REGIONS = ("NSW1", "QLD1", "SA1", "TAS1", "VIC1")
INTERCONNECTORS = ("N-Q-MNSP1", "NSW1-QLD1", "T-V-MNSP1", "V-S-MNSP1", "V-SA", "VIC1-NSW1")

PRICE_COLUMNS = {
    "rrp": ("RRP", "$/MWh", "regional reference price (energy)"),
    "raise6sec_rrp": ("RAISE6SECRRP", "$/MW", "raise 6 s FCAS price"),
    "raise60sec_rrp": ("RAISE60SECRRP", "$/MW", "raise 60 s FCAS price"),
    "raise5min_rrp": ("RAISE5MINRRP", "$/MW", "raise 5 min FCAS price"),
    "raisereg_rrp": ("RAISEREGRRP", "$/MW", "raise regulation FCAS price"),
    "lower6sec_rrp": ("LOWER6SECRRP", "$/MW", "lower 6 s FCAS price"),
    "lower60sec_rrp": ("LOWER60SECRRP", "$/MW", "lower 60 s FCAS price"),
    "lower5min_rrp": ("LOWER5MINRRP", "$/MW", "lower 5 min FCAS price"),
    "lowerreg_rrp": ("LOWERREGRRP", "$/MW", "lower regulation FCAS price"),
}
REGION_COLUMNS = {
    "total_demand": ("TOTALDEMAND", "MW", "total demand (scheduled and semi-scheduled)"),
    "available_generation": ("AVAILABLEGENERATION", "MW", "available generation"),
    "available_load": ("AVAILABLELOAD", "MW", "available load"),
    "demand_forecast": ("DEMANDFORECAST", "MW", "demand forecast change over the interval"),
    "dispatchable_generation": ("DISPATCHABLEGENERATION", "MW", "dispatched generation"),
    "dispatchable_load": ("DISPATCHABLELOAD", "MW", "dispatched load"),
    "net_interchange": ("NETINTERCHANGE", "MW", "net interchange, export positive"),
    "initial_supply": ("INITIALSUPPLY", "MW", "initial supply"),
    "cleared_supply": ("CLEAREDSUPPLY", "MW", "cleared supply"),
    "excess_generation": ("EXCESSGENERATION", "MW", "excess generation"),
}
IC_COLUMNS = {
    "mw_flow": ("MWFLOW", "MW", "target flow, from the first named region to the second"),
    "metered_mw_flow": ("METEREDMWFLOW", "MW", "metered flow"),
    "mw_losses": ("MWLOSSES", "MW", "losses"),
    "export_limit": ("EXPORTLIMIT", "MW", "export limit"),
    "import_limit": ("IMPORTLIMIT", "MW", "import limit"),
    "marginal_value": ("MARGINALVALUE", "$/MW", "marginal value of the binding constraint"),
}
PD_PRICE = {"rrp": PRICE_COLUMNS["rrp"]}
PD_REGION = {
    k: REGION_COLUMNS[k]
    for k in ("total_demand", "available_generation", "demand_forecast", "net_interchange")
}
PD_IC = {"mw_flow": IC_COLUMNS["mw_flow"]}
UNIT_COLUMNS = {
    "total_cleared": ("TOTALCLEARED", "MW", "dispatch target at the end of the interval"),
    "initial_mw": ("INITIALMW", "MW", "output at the start of the interval"),
    "availability": ("AVAILABILITY", "MW", "availability bid for the interval"),
}


class IncompleteMonthError(RuntimeError):
    """A table covers too little of the month."""


class MonthNotPublished(RuntimeError):
    """The month's archive folder is not on NEMWEB yet."""


def month_window(it) -> tuple[pd.Timestamp, pd.Timestamp]:
    """The calendar month ``it`` falls in as ``[start, end)``, market time."""
    t = pd.Timestamp(it)
    start = (t.tz_localize(None) if t.tzinfo else t).normalize().replace(day=1)
    return start, start + pd.offsets.MonthBegin(1)


def to_utc(stamps) -> pd.DatetimeIndex:
    """Market-time strings or datetimes to naive UTC."""
    t = pd.to_datetime(pd.Series(stamps), format="%Y/%m/%d %H:%M:%S", errors="coerce")
    return pd.DatetimeIndex(t - MARKET_OFFSET)


def interval_axis(start: pd.Timestamp, end: pd.Timestamp) -> pd.DatetimeIndex:
    """Interval-end times, UTC, of the 5-minute dispatch intervals in the market month."""
    return pd.date_range(start + INTERVAL, end, freq="5min") - MARKET_OFFSET


def month_url(start: pd.Timestamp, folder: str = "DATA") -> str:
    """A folder of the month's SQLLoader archive on NEMWEB (``DATA``, ``PREDISP_ALL_DATA``)."""
    y, ym = f"{start:%Y}", f"{start:%Y_%m}"
    return f"{BASE_URL}/{y}/MMSDM_{ym}/MMSDM_Historical_Data_SQLLoader/{folder}/"


def list_month(start: pd.Timestamp, folder: str = "DATA") -> list[str]:
    """File names in a folder of the month's archive; raises :class:`MonthNotPublished` on 404."""
    import requests

    response = requests.get(
        month_url(start, folder), headers={"User-Agent": USER_AGENT}, timeout=120
    )
    if response.status_code == 404:
        raise MonthNotPublished(f"{month_url(start, folder)} not published")
    response.raise_for_status()
    return sorted(
        {unquote(m) for m in re.findall(r'HREF="[^"]*/([^"/]+\.zip)"', response.text, re.I)}
    )


def find_zips(names: Iterable[str], table: str, start: pd.Timestamp) -> list[str]:
    """Names of the month's archive file(s) of ``table``, in either NEMWEB naming."""
    pattern = re.compile(
        rf"^PUBLIC_(?:DVD_|ARCHIVE#){re.escape(table)}(?:_|(?:#ALL)?#FILE\d+#){start:%Y%m}\d+\.zip$"
    )
    return sorted(n for n in names if pattern.match(n))


def download_table(
    names: list[str],
    tables: Iterable[str],
    start: pd.Timestamp,
    dest: pathlib.Path,
    folder: str = "DATA",
) -> list[str]:
    """Download the first of ``tables`` the month has; [] if none is listed."""
    for table in tables:
        found = find_zips(names, table, start)
        if found:
            paths = []
            for name in found:
                url = month_url(start, folder) + quote(name)
                path = download_one(url, dest / name.replace("#", "_"), timeout=600)
                if path is None:
                    raise RuntimeError(f"download failed: {url}")
                paths.append(str(path))
            return paths
    return []


def read_table(paths: Iterable[str], columns: Iterable[str]) -> pd.DataFrame:
    """The ``D`` rows of an AEMO CSV archive as strings, only ``columns`` (absent ones missing).

    The files are several CSV blocks, each a ``I`` header line, ``D`` data lines and a final
    ``C`` line. Blocks with another header (a schema change inside the month) are read
    separately and concatenated.
    """
    wanted = set(columns)
    frames = []
    for path in paths:
        with zipfile.ZipFile(path) as z:
            for member in z.namelist():
                data = z.read(member)
                for block in re.split(rb"(?m)^(?=I,)", data):
                    if not block.startswith(b"I,"):
                        continue
                    df = pd.read_csv(
                        io.BytesIO(block),
                        dtype=str,
                        keep_default_na=False,
                        usecols=lambda c: c in wanted or c == "I",
                        on_bad_lines="skip",
                    )
                    first = df.columns[0]
                    df = df[df[first] == "D"].drop(columns=[first]) if first == "I" else df
                    frames.append(df)
    if not frames:
        return pd.DataFrame(columns=list(wanted))
    return pd.concat(frames, ignore_index=True)


def numeric(df: pd.DataFrame, columns: Iterable[str]) -> pd.DataFrame:
    """``df`` with ``columns`` as float (missing columns NaN, blanks NaN)."""
    for c in columns:
        df[c] = pd.to_numeric(df[c], errors="coerce") if c in df else np.nan
    return df


def pick(df: pd.DataFrame, keys: list[str], intervention: str) -> pd.DataFrame:
    """One row per ``keys``: the pricing run (``price``) or the physical run (``physical``)."""
    if "INTERVENTION" in df:
        flag = pd.to_numeric(df["INTERVENTION"], errors="coerce").fillna(0)
    else:
        flag = pd.Series(0, index=df.index)
    if intervention == "price":
        df = df[flag == 0]
    else:
        df = df.assign(_flag=flag).sort_values("_flag", kind="stable").drop(columns="_flag")
    return df.drop_duplicates(keys, keep="last")


def labels(df: pd.DataFrame, column: str, axis: tuple[str, ...], what: str) -> np.ndarray:
    """Index of each row's label on a fixed ``axis`` (-1 for one outside it, with a warning)."""
    lookup = {name: i for i, name in enumerate(axis)}
    idx = df[column].map(lookup)
    unknown = sorted(set(df[column][idx.isna()]))
    if unknown:
        logger.warning(f"aemo: dropping {what} outside the fixed axis: {unknown}")
    return idx.fillna(-1).to_numpy("int64")


def attrs(title: str) -> dict:
    """Store attributes shared by the three stores."""
    return {
        "title": title,
        "source": "Australian Energy Market Operator (AEMO), NEMWEB MMSDM archive",
        "source_url": SOURCE_URL,
        "license": LICENSE_TEXT,
        "license_url": LICENSE_URL,
        "attribution": ATTRIBUTION,
        "citation": ATTRIBUTION,
        "time_convention": "UTC; AEMO market time (AEST, UTC+10) minus 10 h",
        "revisions": "AEMO may restate values; this store keeps the month as first ingested",
    }


def describe(ds: xr.Dataset, meta: dict[str, dict]) -> None:
    """Set units and long_name on the variables of ``ds`` named in ``meta``."""
    for table in meta.values():
        for name, (_, unit, long_name) in table.items():
            if name in ds:
                ds[name].attrs = {"units": unit, "long_name": long_name}


def dispatch_dataset(
    start: pd.Timestamp,
    end: pd.Timestamp,
    price: pd.DataFrame,
    regionsum: pd.DataFrame,
    interconnector: pd.DataFrame,
) -> xr.Dataset:
    """The month's 5-minute dispatch cube from the raw ``D`` rows of the three tables."""
    times = interval_axis(start, end)
    n = len(times)

    def place(df, key, axis, columns, mode):
        kind = "float64" if columns is PRICE_COLUMNS else "float32"
        out = {name: np.full((n, len(axis)), np.nan, kind) for name in columns}
        if not len(df):
            return out
        df = pick(df, ["SETTLEMENTDATE", key], mode)
        t = (to_utc(df["SETTLEMENTDATE"]) - times[0]) // INTERVAL
        i = np.nan_to_num(np.asarray(t, "float64"), nan=-1).astype("int64")
        j = labels(df, key, axis, key.lower())
        ok = (i >= 0) & (i < n) & (j >= 0)
        df = numeric(df, [c for c, *_ in columns.values()])
        for name, (src, *_) in columns.items():
            out[name][i[ok], j[ok]] = df[src].to_numpy(kind)[ok]
        return out

    data = {}
    for table, key, axis, cols, mode, dim in (
        (price, "REGIONID", REGIONS, PRICE_COLUMNS, "price", "region"),
        (regionsum, "REGIONID", REGIONS, REGION_COLUMNS, "physical", "region"),
        (
            interconnector,
            "INTERCONNECTORID",
            INTERCONNECTORS,
            IC_COLUMNS,
            "physical",
            "interconnector",
        ),
    ):
        for name, array in place(table, key, axis, cols, mode).items():
            data[name] = (("time", dim), array)
    ds = xr.Dataset(
        data,
        coords={
            "time": times.to_numpy("datetime64[ns]"),
            "region": np.array(REGIONS, dtype="<U8"),
            "interconnector": np.array(INTERCONNECTORS, dtype="<U16"),
        },
        attrs=attrs(
            "AEMO NEM 5-minute dispatch: prices, regional demand and supply, interconnectors"
        ),
    )
    describe(ds, {"p": PRICE_COLUMNS, "r": REGION_COLUMNS, "i": IC_COLUMNS})
    ds.attrs["time_convention"] += "; time is the END of the 5-minute dispatch interval"
    return ds


def predispatch_dataset(
    start: pd.Timestamp,
    end: pd.Timestamp,
    price: pd.DataFrame,
    regionsum: pd.DataFrame,
    interconnector: pd.DataFrame,
) -> xr.Dataset:
    """Pre-dispatch runs of the market month as ``run`` x ``step`` x region/interconnector."""

    def frame(df):
        if not len(df):
            return df.assign(_run=pd.NaT, _step=-1)
        df = df.copy()
        period = pd.to_numeric(df["PERIODID"], errors="coerce")
        valid = pd.to_datetime(df["DATETIME"], format="%Y/%m/%d %H:%M:%S", errors="coerce")
        df["_run"] = valid - period * HALF_HOUR
        df["_step"] = (period - 1).fillna(-1).astype("int64")
        runno = df["RUNNO"] if "RUNNO" in df else pd.Series(0, index=df.index)
        df["_runno"] = pd.to_numeric(runno, errors="coerce").fillna(0)
        return df.sort_values("_runno", kind="stable")

    frames = [frame(price), frame(regionsum), frame(interconnector)]
    runs = pd.DatetimeIndex(
        sorted(
            {
                r
                for f in frames
                for r in f["_run"].dropna()
                if start + TRADING_DAY_START <= r < end + TRADING_DAY_START
            },
        )
    )
    n = len(runs)
    data = {}
    for df, key, axis, cols, mode, dim in (
        (frames[0], "REGIONID", REGIONS, PD_PRICE, "price", "region"),
        (frames[1], "REGIONID", REGIONS, PD_REGION, "physical", "region"),
        (frames[2], "INTERCONNECTORID", INTERCONNECTORS, PD_IC, "physical", "interconnector"),
    ):
        shape = (n, STEPS, len(axis))
        kind = "float64" if cols is PD_PRICE else "float32"
        arrays = {name: np.full(shape, np.nan, kind) for name in cols}
        if len(df) and n:
            df = pick(df, ["_run", "_step", key], mode)
            i = np.asarray(runs.get_indexer(pd.DatetimeIndex(df["_run"])))
            j = labels(df, key, axis, key.lower())
            s = df["_step"].to_numpy()
            ok = (i >= 0) & (j >= 0) & (s >= 0) & (s < STEPS)
            df = numeric(df, [c for c, *_ in cols.values()])
            for name, (src, *_) in cols.items():
                arrays[name][i[ok], s[ok], j[ok]] = df[src].to_numpy(kind)[ok]
        for name, array in arrays.items():
            data[name] = (("run", "step", dim), array)
    ds = xr.Dataset(
        data,
        coords={
            "run": (runs - MARKET_OFFSET).to_numpy("datetime64[ns]"),
            "step": np.arange(STEPS, dtype="int16"),
            "region": np.array(REGIONS, dtype="<U8"),
            "interconnector": np.array(INTERCONNECTORS, dtype="<U16"),
        },
        attrs=attrs("AEMO NEM pre-dispatch forecasts: price, demand, interconnector flow"),
    )
    describe(ds, {"p": PD_PRICE, "r": PD_REGION, "i": PD_IC})
    ds.attrs["valid_time"] = "run + (step + 1) * 30 minutes, the END of the half-hour period"
    return ds


class _AemoMonthly:
    """Month windows and downloads shared by the three providers."""

    partition_freq = "MS"
    #: Tables to download: ``{key: (candidate table names, ...)}``.
    tables: dict[str, tuple[str, ...]]
    #: Folder of the month's SQLLoader archive the tables are in.
    folder = "DATA"
    #: Keys of :attr:`tables` the month must have.
    required: tuple[str, ...] = ()

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the month's tables; [] before the archive or until published."""
        start, _ = month_window(it)
        if start < pd.Timestamp(FIRST_MONTH):
            return []
        try:
            names = list_month(start, self.folder)
        except MonthNotPublished:
            logger.info(f"{self.name}: {start:%Y-%m} not published yet")
            return []
        if not names:
            logger.info(
                f"{self.name}: {start:%Y-%m} folder {self.folder} is empty, not published yet"
            )
            return []
        dest = pathlib.Path(temp_dir)
        found: dict[str, list[str]] = {}
        for key, candidates in self.tables.items():
            found[key] = download_table(names, candidates, start, dest, self.folder)
            if not found[key]:
                if key in self.required:
                    raise RuntimeError(
                        f"{self.name}: no {candidates} file in {month_url(start, self.folder)}"
                    )
                logger.warning(
                    f"{self.name}: {start:%Y-%m} has no {candidates}; columns stay empty"
                )
        index = dest / "files.json"
        index.write_text(json.dumps(found))
        return [str(index)]

    @staticmethod
    def load(input_files, key, columns) -> pd.DataFrame:
        """The ``key`` table's rows from the index written by :meth:`fetch`."""
        found = json.loads(pathlib.Path(input_files[0]).read_text())
        return read_table(found.get(key, []), columns)


class AemoDispatchProvider(_AemoMonthly, BaseProvider):
    """NEM 5-minute dispatch prices, demand and interconnector flows, one month a partition."""

    name = "grid-aemo-dispatch"
    store_prefix = "bkr/obs/grid/aemo.icechunk"
    append_dim = "time"
    alignment_coords = ("region", "interconnector")
    tables = {
        "price": ("DISPATCHPRICE",),
        "regionsum": ("DISPATCHREGIONSUM",),
        "interconnector": ("DISPATCHINTERCONNECTORRES",),
    }
    required = ("price", "regionsum", "interconnector")

    def missing_timesteps(self, desired):
        """Months whose first interval is not stored."""
        have = np.asarray(existing_times(self.get_icechunk_repo(), "time"))
        out = []
        for it in desired:
            start, end = month_window(it)
            first = np.datetime64(interval_axis(start, end)[0], "ns")
            if not np.isin(first, have).any():
                out.append(it)
        return out

    def process(self, input_files, it, temp_dir=None, **kwargs):
        """Assemble the month; raise if prices cover under 99% of its intervals."""
        start, end = month_window(it)
        price = self.load(
            input_files,
            "price",
            [
                "SETTLEMENTDATE",
                "REGIONID",
                "INTERVENTION",
                "RUNNO",
                *[c for c, *_ in PRICE_COLUMNS.values()],
            ],
        )
        regionsum = self.load(
            input_files,
            "regionsum",
            [
                "SETTLEMENTDATE",
                "REGIONID",
                "INTERVENTION",
                *[c for c, *_ in REGION_COLUMNS.values()],
            ],
        )
        ic = self.load(
            input_files,
            "interconnector",
            [
                "SETTLEMENTDATE",
                "INTERCONNECTORID",
                "INTERVENTION",
                *[c for c, *_ in IC_COLUMNS.values()],
            ],
        )
        ds = dispatch_dataset(start, end, price, regionsum, ic)
        have = int(np.isfinite(ds["rrp"].values).any(axis=1).sum())
        if have < MIN_COVERAGE * ds.sizes["time"]:
            raise IncompleteMonthError(
                f"{self.name}: prices cover {have} of {ds.sizes['time']} intervals of {start:%Y-%m}"
            )
        return ds


class AemoPredispatchProvider(_AemoMonthly, BaseProvider):
    """NEM pre-dispatch price, demand and flow forecasts, one month of runs a partition."""

    name = "grid-aemo-predispatch"
    store_prefix = "bkr/obs/grid/aemo_predispatch.icechunk"
    append_dim = "run"
    alignment_coords = ("step", "region", "interconnector")
    tables = {
        "price": ("PREDISPATCHPRICE",),
        "regionsum": ("PREDISPATCHREGIONSUM",),
        "interconnector": ("PREDISPATCHINTERCONNECTORRES",),
    }
    #: The full horizon is only in this folder; the ``_D`` tables in ``DATA`` hold period 1 only.
    folder = "PREDISP_ALL_DATA"
    required = ("price", "regionsum", "interconnector")

    def missing_timesteps(self, desired):
        """Months with no stored run."""
        have = np.asarray(existing_times(self.get_icechunk_repo(), "run"), "datetime64[ns]")
        out = []
        for it in desired:
            start, end = month_window(it)
            lo, hi = (
                np.datetime64(start + TRADING_DAY_START - MARKET_OFFSET, "ns"),
                np.datetime64(end + TRADING_DAY_START - MARKET_OFFSET, "ns"),
            )
            if not ((have >= lo) & (have < hi)).any():
                out.append(it)
        return out

    def process(self, input_files, it, temp_dir=None, **kwargs):
        """Assemble the month's runs."""
        start, end = month_window(it)
        base = ["PREDISPATCHSEQNO", "RUNNO", "PERIODID", "INTERVENTION", "DATETIME"]
        price = self.load(
            input_files, "price", [*base, "REGIONID", *[c for c, *_ in PD_PRICE.values()]]
        )
        regionsum = self.load(
            input_files, "regionsum", [*base, "REGIONID", *[c for c, *_ in PD_REGION.values()]]
        )
        ic = self.load(
            input_files,
            "interconnector",
            [*base, "INTERCONNECTORID", *[c for c, *_ in PD_IC.values()]],
        )
        ds = predispatch_dataset(start, end, price, regionsum, ic)
        expected = 48 * (end - start).days
        steps = int(np.isfinite(ds["rrp"].values).any(axis=(0, 2)).sum())
        if ds.sizes["run"] < MIN_RUN_COVERAGE * expected or steps < 2:
            raise IncompleteMonthError(
                f"{self.name}: {ds.sizes['run']} runs of ~{expected} and {steps} steps "
                f"in {start:%Y-%m}"
            )
        return ds


def unit_registry(duid: pd.DataFrame, alloc: pd.DataFrame, gen: pd.DataFrame, end) -> pd.DataFrame:
    """Per unit: region, dispatch type and fuel, from the registration tables as of ``end``."""
    out = pd.DataFrame(index=pd.Index(sorted(set(duid.get("DUID", []))), name="DUID"))
    if len(duid):
        d = duid.assign(
            _s=pd.to_datetime(duid["START_DATE"], format="%Y/%m/%d %H:%M:%S", errors="coerce")
        )
        d = d[d["_s"] <= end].sort_values("_s", kind="stable").drop_duplicates("DUID", keep="last")
        d = d.set_index("DUID")
        out["region"] = d["REGIONID"]
        out["dispatch_type"] = d["DISPATCHTYPE"]
    if len(gen):
        # DUALLOC (unit -> generating set) is only in archives from about 2020; a unit it
        # does not list, or any unit before that, is taken to be its own generating set.
        genset = pd.Series(out.index, index=out.index)
        if len(alloc):
            a = alloc.assign(
                _e=pd.to_datetime(
                    alloc["EFFECTIVEDATE"], format="%Y/%m/%d %H:%M:%S", errors="coerce"
                ),
                _v=pd.to_numeric(alloc["VERSIONNO"], errors="coerce"),
            )
            a = (
                a[a["_e"] <= end]
                .sort_values(["_e", "_v"], kind="stable")
                .drop_duplicates("DUID", keep="last")
            )
            genset = a.set_index("DUID")["GENSETID"].reindex(out.index).fillna(genset.astype(str))
        g = gen.drop_duplicates("GENSETID", keep="last").set_index("GENSETID")
        out["fuel"] = genset.map(g["CO2E_ENERGY_SOURCE"])
        out["genset_type"] = genset.map(g["GENSETTYPE"])
    for c in ("region", "dispatch_type", "fuel", "genset_type"):
        out[c] = out.get(c, pd.Series(dtype=object)).fillna("")
    return out


def units_dataset(load: pd.DataFrame, registry: pd.DataFrame) -> xr.Dataset:
    """Flat per-unit rows (``time`` repeats) from raw DISPATCHLOAD ``D`` rows and the registry."""
    load = pick(load, ["SETTLEMENTDATE", "DUID"], "physical")
    load = numeric(load, [c for c, *_ in UNIT_COLUMNS.values()])
    time = to_utc(load["SETTLEMENTDATE"])
    order = np.argsort(np.asarray(time), kind="stable")
    load, time = load.iloc[order], time[order]
    info = registry.reindex(load["DUID"].to_numpy())
    data = {
        "duid": ("time", load["DUID"].to_numpy(str)),
        "region": ("time", info["region"].fillna("").to_numpy(str)),
        "dispatch_type": ("time", info["dispatch_type"].fillna("").to_numpy(str)),
        "fuel": ("time", info["fuel"].fillna("").to_numpy(str)),
        "genset_type": ("time", info["genset_type"].fillna("").to_numpy(str)),
    }
    for name, (src, unit, long_name) in UNIT_COLUMNS.items():
        data[name] = ("time", load[src].to_numpy("float32"))
    ds = xr.Dataset(data, coords={"time": np.asarray(time, "datetime64[ns]")})
    for name, (_, unit, long_name) in UNIT_COLUMNS.items():
        ds[name].attrs = {"units": unit, "long_name": long_name}
    ds["fuel"].attrs = {
        "long_name": "CO2E_ENERGY_SOURCE of the unit's generating set, '' if unknown"
    }
    ds.attrs = attrs("AEMO NEM per-unit (DUID) dispatch: target, initial output, availability")
    ds.attrs["time_convention"] += "; time is the END of the 5-minute dispatch interval"
    ds.attrs["fuel_link"] = (
        "unit -> generating set from DUALLOC where the archive has it (about 2020 on), else the "
        "unit's own id"
    )
    ds.attrs["layout"] = "flat table: one row per unit per interval, rows ordered by time"
    return ds


class AemoUnitsProvider(_AemoMonthly, PointObservationProvider):
    """NEM per-unit (DUID) 5-minute dispatch as a flat table, one month a partition."""

    name = "grid-aemo-units"
    store_prefix = "bkr/obs/grid/aemo_units.icechunk"
    append_dim = "time"
    tables = {
        "load": ("DISPATCHLOAD",),
        "duid": ("DUDETAILSUMMARY",),
        "alloc": ("DUALLOC",),
        "gen": ("GENUNITS",),
    }
    required = ("load", "duid", "gen")

    def partition_bounds(self, it):
        """The month's interval-end times in UTC, ``[start + 5 min, end + 5 min)``."""
        start, end = month_window(it)
        return start - MARKET_OFFSET + INTERVAL, end - MARKET_OFFSET + INTERVAL

    def write_to_icechunk(self, repo, processed):
        """Create the store, or append with the new rows' chunks aligned to the stored ones.

        Bypasses ``append_point_observations`` (and its variable-set check): the layout is fixed.

        A month's row count is not a multiple of the chunk length, so the append starts
        mid-chunk; ``align_chunks`` lets xarray split the new rows at the stored boundaries.
        """
        if not has_committed_data(repo):
            return super().write_to_icechunk(repo, processed)
        from icechunk import ConflictDetector
        from icechunk.xarray import to_icechunk

        session = repo.writable_session("main")
        to_icechunk(processed, session, append_dim="time", align_chunks=True)
        session.commit(
            f"{self.name}: {processed.sizes['time']} rows from {processed['time'].values[0]}",
            rebase_with=ConflictDetector(),
        )
        return True

    def process(self, input_files, it, temp_dir=None, **kwargs):
        """The month's unit rows; raise if no row falls in it."""
        start, end = month_window(it)
        load = self.load(
            input_files,
            "load",
            ["SETTLEMENTDATE", "DUID", "INTERVENTION", *[c for c, *_ in UNIT_COLUMNS.values()]],
        )
        registry = unit_registry(
            self.load(input_files, "duid", ["DUID", "START_DATE", "REGIONID", "DISPATCHTYPE"]),
            self.load(input_files, "alloc", ["EFFECTIVEDATE", "VERSIONNO", "DUID", "GENSETID"]),
            self.load(input_files, "gen", ["GENSETID", "CO2E_ENERGY_SOURCE", "GENSETTYPE"]),
            end,
        )
        ds = units_dataset(load, registry)
        lo, hi = self.partition_bounds(it)
        clipped = clip_to_window(ds, lo, hi)
        intervals = len(np.unique(clipped["time"].values))
        expected = len(interval_axis(start, end))
        if intervals < MIN_COVERAGE * expected:
            raise IncompleteMonthError(
                f"{self.name}: unit rows cover {intervals} of {expected} intervals of {start:%Y-%m}"
            )
        rows = clipped.sizes["time"]
        return widen_string_vars(clipped, STRING_WIDTH).chunk({"time": min(1_000_000, rows)})


PROVIDERS = (AemoDispatchProvider, AemoPredispatchProvider, AemoUnitsProvider)

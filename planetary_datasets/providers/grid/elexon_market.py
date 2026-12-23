"""Elexon Insights (BMRS) market data: system prices, MID, BOD/BOALF summaries, forecast vintages, REMIT.

Extends the demand/generation store (:mod:`planetary_datasets.providers.grid.elexon`) with three
sibling stores under ``bkr/obs/grid/``, all from the public Insights API (no key), 2016-01 on:

* ``elexon_prices``: per settlement period (UTC half-hour start, so 46- and 50-period clock
  change days are 46 and 50 rows): imbalance prices (DISEBSP: SSP/SBP, NIV, volumes, adjustments),
  NETBSAD, MID (APX and N2EX), and per-period summaries of the BOD stack and BOALF acceptances.
* ``elexon_forecasts``: forecast vintages as a long table keyed by ``publish_time``. Nothing is
  overwritten, so a backtest can ask what was known at a decision time. Series: NDF, TSDF (national
  boundary), NDFD, TSDFD, WINDFOR, DGWS, LOLPDRM, OCNMFD (surplus), OCNMFD2 (margin).
* ``elexon_remit``: REMIT messages (all revisions) keyed by ``publish_time``.

Partition: one calendar month. The prices month is retried until its coverage is complete;
the forecast and REMIT months are fetched only once the month has ended.
Single price era (SIP = SSP = SBP) holds from 2015-11; the store keeps both prices.

Licence: Elexon BMRS open data licence; attribution "Contains BMRS data (c) Elexon Limited
copyright and database right [year]".

Environment: none.
"""

from __future__ import annotations

import json
import pathlib
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.providers.grid.elexon import (
    ATTRIBUTION,
    FIRST_MONTH,
    LICENSE_TEXT,
    LICENSE_URL,
    SOURCE_URL,
    get_json,
    windows,
)
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

HALF_HOUR = pd.Timedelta(30, "min")
SECOND = pd.Timedelta(1, "s")
#: Share of a month's settlement periods the system prices must cover for the month to be written.
MIN_COVERAGE = 0.99
BOD_WORKERS = 3
#: Cumulative MW at which the BOD stack price is read off.
STACK_MW = (1000, 5000, 20000)
#: Bid/offer prices at or beyond +/-this are unit placeholders (+/-99999) and left out of the stack.
PLACEHOLDER_PRICE = 9999
LOLP_WINDOW_HOURS = 12


def month_window(it) -> tuple[pd.Timestamp, pd.Timestamp]:
    """The calendar month ``it`` falls in, naive UTC, as ``[start, end)``."""
    t = pd.Timestamp(it)
    start = (t.tz_convert("UTC").tz_localize(None) if t.tzinfo else t).normalize().replace(day=1)
    return start, start + pd.offsets.MonthBegin(1)


def sp_start_utc(date, period) -> pd.Series:
    """UTC start of settlement period ``period`` (1-based) on GB settlement ``date``.

    The settlement day begins at local midnight, so it has 46 periods in March and 50 in October.
    """
    day = pd.to_datetime(pd.Series(date)).dt.tz_localize("Europe/London", ambiguous="NaT")
    base = day.dt.tz_convert("UTC").dt.tz_localize(None)
    return base + (pd.Series(period).astype(int) - 1) * HALF_HOUR


def _stamp(values) -> pd.Series:
    """ISO strings with a ``Z`` as naive UTC timestamps."""
    return pd.to_datetime(pd.Series(values), utc=True).dt.tz_localize(None)


def _data(payload) -> list[dict]:
    return payload["data"] if isinstance(payload, dict) else payload


# ---------------------------------------------------------------------------------------------
# prices store
# ---------------------------------------------------------------------------------------------

#: DISEBSP field -> (variable, units, description)
SYSTEM_PRICE_FIELDS = {
    "systemSellPrice": ("ssp", "GBP/MWh", "System sell price (SSP); equals the single imbalance price SIP"),
    "systemBuyPrice": ("sbp", "GBP/MWh", "System buy price (SBP); equals SIP in the single price era"),
    "netImbalanceVolume": ("niv", "MWh", "Net imbalance volume (positive: system short)"),
    "reserveScarcityPrice": ("reserve_scarcity_price", "GBP/MWh", "Reserve scarcity price (RSP)"),
    "sellPriceAdjustment": ("sell_price_adjustment", "GBP/MWh", "Sell price adjustment"),
    "buyPriceAdjustment": ("buy_price_adjustment", "GBP/MWh", "Buy price adjustment"),
    "replacementPrice": ("replacement_price", "GBP/MWh", "Replacement price"),
    "replacementPriceReferenceVolume": ("replacement_price_volume", "MWh", "Replacement price reference volume"),
    "totalAcceptedOfferVolume": ("accepted_offer_volume", "MWh", "Total accepted offer volume"),
    "totalAcceptedBidVolume": ("accepted_bid_volume", "MWh", "Total accepted bid volume (negative)"),
    "totalAdjustmentSellVolume": ("adjustment_sell_volume", "MWh", "Total adjustment sell volume"),
    "totalAdjustmentBuyVolume": ("adjustment_buy_volume", "MWh", "Total adjustment buy volume"),
    "totalSystemTaggedAcceptedOfferVolume": ("tagged_offer_volume", "MWh", "System-tagged accepted offer volume"),
    "totalSystemTaggedAcceptedBidVolume": ("tagged_bid_volume", "MWh", "System-tagged accepted bid volume"),
    "totalSystemTaggedAdjustmentSellVolume": ("tagged_adjustment_sell_volume", "MWh", "System-tagged adjustment sell volume"),
    "totalSystemTaggedAdjustmentBuyVolume": ("tagged_adjustment_buy_volume", "MWh", "System-tagged adjustment buy volume"),
}  # fmt: skip
NETBSAD_FIELDS = {
    "netBuyPriceCostAdjustmentEnergy": ("netbsad_buy_cost_energy", "GBP"),
    "netBuyPriceVolumeAdjustmentEnergy": ("netbsad_buy_volume_energy", "MWh"),
    "netBuyPriceVolumeAdjustmentSystem": ("netbsad_buy_volume_system", "MWh"),
    "buyPricePriceAdjustment": ("netbsad_buy_price_adjustment", "GBP/MWh"),
    "netSellPriceCostAdjustmentEnergy": ("netbsad_sell_cost_energy", "GBP"),
    "netSellPriceVolumeAdjustmentEnergy": ("netbsad_sell_volume_energy", "MWh"),
    "netSellPriceVolumeAdjustmentSystem": ("netbsad_sell_volume_system", "MWh"),
    "sellPricePriceAdjustment": ("netbsad_sell_price_adjustment", "GBP/MWh"),
}
MID_PROVIDERS = {"APXMIDP": "apx", "N2EXMIDP": "n2ex"}
BOD_SIDES = ("offer", "bid")
BOD_STATS = (
    ("units", "count", "BM units with volume in the stack"),
    ("mw", "MW", "Total stack volume"),
    ("price_min", "GBP/MWh", "Cheapest price in the stack"),
    ("price_max", "GBP/MWh", "Dearest price in the stack"),
    ("price_mean", "GBP/MWh", "Volume-weighted mean price"),
    *((f"price_at_{mw}mw", "GBP/MWh", f"Price where the cumulative volume reaches {mw} MW") for mw in STACK_MW),
)  # fmt: skip
BOALF_VARS = (
    ("boalf_acceptances", "count", "Acceptances starting in the period"),
    ("boalf_units", "count", "Distinct BM units accepted"),
    ("boalf_so_flagged", "count", "System-operator flagged acceptances"),
    ("boalf_abs_delta_mw", "MW", "Sum of |levelTo - levelFrom| over the acceptances"),
)


def _price_columns() -> list[str]:
    """Every variable of the prices store, so a month missing a source still writes the full schema."""
    cols = [v[0] for v in SYSTEM_PRICE_FIELDS.values()]
    cols += ["settlement_period", "bsad_defaulted", "price_derivation_code"]
    cols += [v[0] for v in NETBSAD_FIELDS.values()]
    cols += [f"mid_{p}_{k}" for p in MID_PROVIDERS.values() for k in ("price", "volume")]
    cols += [f"bod_{s}_{k}" for s in BOD_SIDES for k, *_ in BOD_STATS]
    return cols + [k for k, *_ in BOALF_VARS]


PRICE_COLUMNS = _price_columns()


def system_price_frame(rows: list[dict]) -> pd.DataFrame:
    """DISEBSP rows indexed by UTC period start; the last row of a repeated period wins."""
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df.index = pd.DatetimeIndex(_stamp(df["startTime"]))
    df = df[~df.index.duplicated(keep="last")]
    out = df.reindex(columns=list(SYSTEM_PRICE_FIELDS)).rename(
        columns={k: v[0] for k, v in SYSTEM_PRICE_FIELDS.items()}
    )
    out["settlement_period"] = df["settlementPeriod"].astype("int16")
    out["bsad_defaulted"] = df["bsadDefaulted"].astype("int8")
    out["price_derivation_code"] = df["priceDerivationCode"].fillna("").astype(str)
    return out


def netbsad_frame(rows: list[dict]) -> pd.DataFrame:
    """NETBSAD rows indexed by UTC period start (from settlement date and period)."""
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df.index = pd.DatetimeIndex(sp_start_utc(df["settlementDate"], df["settlementPeriod"]))
    df = df[~df.index.duplicated(keep="last")]
    return df.reindex(columns=list(NETBSAD_FIELDS)).rename(
        columns={k: v[0] for k, v in NETBSAD_FIELDS.items()}
    )


def mid_frame(rows: list[dict]) -> pd.DataFrame:
    """MID rows as ``mid_<provider>_price`` / ``_volume`` columns indexed by UTC period start."""
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df = df[df["dataProvider"].isin(MID_PROVIDERS)]
    df.index = pd.DatetimeIndex(_stamp(df["startTime"]))
    out = {}
    for provider, label in MID_PROVIDERS.items():
        sub = df[df["dataProvider"] == provider]
        sub = sub[~sub.index.duplicated(keep="last")]
        out[f"mid_{label}_price"] = sub["price"]
        out[f"mid_{label}_volume"] = sub["volume"]
    return pd.DataFrame(out)


def stack_stats(price: np.ndarray, volume: np.ndarray, ascending: bool) -> dict[str, float]:
    """Price/volume statistics of one side of a BOD stack.

    Args:
        price: Price of each entry, GBP/MWh.
        volume: Volume of each entry, MW (non-negative).
        ascending: Offers fill cheapest first, bids dearest first.
    """
    keep = (volume > 0) & (np.abs(price) < PLACEHOLDER_PRICE)
    price, volume = price[keep], volume[keep]
    nan = float("nan")
    if not len(price):
        return {"units": 0.0, "mw": 0.0, **{k: nan for k, *_ in BOD_STATS[2:]}}
    order = np.argsort(price if ascending else -price, kind="stable")
    price, volume = price[order], volume[order]
    cum = np.cumsum(volume)
    out = {
        "mw": float(cum[-1]),
        "price_min": float(price.min()),
        "price_max": float(price.max()),
        "price_mean": float((price * volume).sum() / cum[-1]),
    }
    for mw in STACK_MW:
        out[f"price_at_{mw}mw"] = (
            float(price[min(np.searchsorted(cum, mw), len(price) - 1)]) if cum[-1] >= mw else nan
        )
    return out


def bod_summary(rows: list[dict]) -> pd.DataFrame:
    """Per-period offer and bid stack summaries from BOD rows.

    Pair levels are cumulative MW from the unit's FPN, so a pair's volume is the step up in the
    running maximum of ``|level|`` over the unit's pairs (non-monotone levels add nothing); positive pair ids carry the offer price, negative ones the
    bid price. Rows are deduplicated on (unit, pair, from-time) and the level is read at
    ``timeFrom``.
    """
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows).drop_duplicates(["bmUnit", "pairId", "timeFrom"])
    df["time"] = _stamp(df["timeFrom"]).dt.floor("30min").to_numpy()
    df["level"] = df["levelFrom"].astype(float).abs()
    df = df.sort_values(
        ["time", "bmUnit", "pairId"], key=lambda c: c.abs() if c.name == "pairId" else c
    )
    df["side"] = df["pairId"] > 0
    keys = ["time", "bmUnit", "side"]
    reach = df.groupby(keys)["level"].cummax()
    df["volume"] = reach - reach.groupby([df[k] for k in keys]).shift(1).fillna(0.0)
    out: dict[pd.Timestamp, dict[str, float]] = {}
    for time, grp in df.groupby("time"):
        rec: dict[str, float] = {}
        for side, mask in (("offer", grp["pairId"] > 0), ("bid", grp["pairId"] < 0)):
            sub = grp[mask]
            stats = stack_stats(
                sub["offer" if side == "offer" else "bid"].to_numpy(float),
                sub["volume"].to_numpy(float),
                ascending=side == "offer",
            )
            real = (sub["volume"] > 0) & (
                sub["offer" if side == "offer" else "bid"].abs() < PLACEHOLDER_PRICE
            )
            stats["units"] = float(sub.loc[real, "bmUnit"].nunique())
            rec.update({f"bod_{side}_{k}": v for k, v in stats.items()})
        out[time] = rec
    return pd.DataFrame.from_dict(out, orient="index")


def boalf_summary(rows: list[dict]) -> pd.DataFrame:
    """Per-period acceptance counts and ramp sizes from BOALF rows (period of ``timeFrom``)."""
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows).drop_duplicates(["acceptanceNumber", "bmUnit", "timeFrom", "levelFrom"])
    df["time"] = _stamp(df["timeFrom"]).dt.floor("30min").to_numpy()
    df["delta"] = (df["levelTo"] - df["levelFrom"]).abs().astype(float)
    df["key"] = df["acceptanceNumber"].astype(str) + "|" + df["bmUnit"].astype(str)
    grp = df.groupby("time")
    return pd.DataFrame(
        {
            "boalf_acceptances": grp["key"].nunique().astype(float),
            "boalf_units": grp["bmUnit"].nunique().astype(float),
            "boalf_so_flagged": df[df["soFlag"].astype(bool)]
            .groupby("time")["key"]
            .nunique()
            .reindex(grp.size().index, fill_value=0)
            .astype(float),
            "boalf_abs_delta_mw": grp["delta"].sum(),
        }
    )


def fetch_bod_hour(lo: pd.Timestamp) -> pd.DataFrame:
    """BOD summary for the hour starting at ``lo`` (one request, rows reduced at once)."""
    hi = lo + pd.Timedelta(59, "min")
    payload = get_json(
        "/datasets/BOD", {"from": f"{lo:%Y-%m-%dT%H:%MZ}", "to": f"{hi:%Y-%m-%dT%H:%MZ}"}
    )
    return bod_summary(_data(payload))


def build_prices_dataset(
    start: pd.Timestamp, end: pd.Timestamp, frames: dict[str, pd.DataFrame]
) -> xr.Dataset:
    """Assemble the UTC half-hour axis ``[start, end)`` of the prices store from source frames."""
    times = pd.date_range(start, end, freq="30min", inclusive="left")
    joined = (
        pd.concat([f for f in frames.values() if len(f)], axis=1)
        if any(len(f) for f in frames.values())
        else pd.DataFrame()
    )
    joined = joined[~joined.index.duplicated(keep="last")].reindex(
        index=times, columns=PRICE_COLUMNS
    )
    meta = {v[0]: (v[1], v[2]) for v in SYSTEM_PRICE_FIELDS.values()}
    meta.update({v[0]: (v[1], k) for k, v in NETBSAD_FIELDS.items()})
    meta.update(
        {f"bod_{s}_{k}": (u, f"BOD {s} stack: {d}") for s in BOD_SIDES for k, u, d in BOD_STATS}
    )
    meta.update({k: (u, d) for k, u, d in BOALF_VARS})
    data: dict[str, tuple] = {}
    for column in joined.columns:
        series = joined[column]
        if column == "price_derivation_code":
            values = series.fillna("").astype("<U2").to_numpy()
            attrs = {"long_name": "System price derivation code"}
        elif column in ("settlement_period", "bsad_defaulted"):
            dtype = "int16" if column == "settlement_period" else "int8"
            values = series.fillna(-1).to_numpy().astype(dtype)
            attrs = {"long_name": column.replace("_", " "), "missing_value": -1}
        else:
            values = series.to_numpy(dtype="float32")
            unit, long_name = meta.get(column, ("", column))
            attrs = {"units": unit, "long_name": long_name}
        data[column] = (("time",), values, attrs)
    year = pd.Timestamp.now().year
    return xr.Dataset(
        data,
        coords={"time": times.to_numpy(dtype="datetime64[ns]")},
        attrs={
            "title": "Elexon Insights (BMRS): GB imbalance prices, NIV, NETBSAD, MID, BOD/BOALF summaries",
            "source": "Elexon Limited, Balancing Mechanism Reporting Service (Insights Solution API)",
            "source_url": SOURCE_URL,
            "license": LICENSE_TEXT,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION.format(year=year),
            "citation": ATTRIBUTION.format(year=year),
            "time_convention": "start of the settlement period, UTC (46/50 periods on clock-change days)",
            "mid_note": "APX rows are the EPEX short-term index; N2EX rows are zero in the source",
            "bod_note": "stack summaries reduce BOD rows per period (placeholder +/-99999 prices left out); the raw stack is not stored",
            "revisions": "past values may be revised; this store keeps the values as first ingested",
        },
    )


class ElexonPricesProvider(BaseProvider):
    """GB imbalance prices, NIV, NETBSAD, MID and BOD/BOALF summaries, one month per partition."""

    name = "grid-elexon-prices"
    store_prefix = "bkr/obs/grid/elexon_prices.icechunk"
    append_dim = "time"
    partition_freq = "MS"

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download and reduce the month into ``temp_dir``; [] before the API's history."""
        start, end = month_window(it)
        if end <= pd.Timestamp(FIRST_MONTH):
            return []
        lo, hi = start - pd.Timedelta(1, "D"), end + pd.Timedelta(1, "D")
        days = pd.date_range(lo, hi - pd.Timedelta(1, "D"))
        disebsp: list[dict] = []
        for day in days:
            disebsp += _data(get_json(f"/balancing/settlement/system-prices/{day:%Y-%m-%d}", {}))
        netbsad: list[dict] = []
        mid: list[dict] = []
        boalf: list[dict] = []
        for a, b in windows(lo, hi):
            span = {"from": f"{a:%Y-%m-%dT00:00Z}", "to": f"{b:%Y-%m-%dT23:59Z}"}
            netbsad += _data(get_json("/datasets/NETBSAD", span))
            mid += _data(get_json("/datasets/MID", span))
        for day in days:
            span = {"from": f"{day:%Y-%m-%dT00:00Z}", "to": f"{day:%Y-%m-%dT23:59Z}"}
            boalf += _data(get_json("/datasets/BOALF", span))
        hours = pd.date_range(lo, hi, freq="h", inclusive="left")
        with ThreadPoolExecutor(BOD_WORKERS) as pool:
            parts = [f for f in pool.map(fetch_bod_hour, hours) if len(f)]
        bod = pd.concat(parts) if parts else pd.DataFrame()
        frames = {
            "disebsp": system_price_frame(disebsp),
            "netbsad": netbsad_frame(netbsad),
            "mid": mid_frame(mid),
            "bod": bod[~bod.index.duplicated(keep="last")] if len(bod) else bod,
            "boalf": boalf_summary(boalf),
        }
        path = pathlib.Path(temp_dir) / f"elexon_prices_{start:%Y%m}.pkl"
        pd.to_pickle(frames, path)
        return [str(path)]

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        """Assemble the month; raise if the system prices cover under 99% of it."""
        start, end = month_window(it)
        frames = pd.read_pickle(input_files[0])
        ds = build_prices_dataset(start, end, frames)
        finite = np.isfinite(ds["ssp"].values)
        have = int(finite.sum())
        if have < MIN_COVERAGE * ds.sizes["time"] or finite[-48:].mean() < 0.9:
            raise IncompleteMonthError(
                f"{self.name}: system prices cover {have} of {ds.sizes['time']} periods of {start:%Y-%m}"
            )
        return ds


class IncompleteMonthError(RuntimeError):
    """The month is still being published."""


# ---------------------------------------------------------------------------------------------
# forecast vintages store (long table keyed by publish time)
# ---------------------------------------------------------------------------------------------

#: dataset -> (path, request window, extra params)
FORECAST_SOURCES = {
    "NDF": ("/datasets/NDF", pd.Timedelta(1, "D") - SECOND, {}),
    "TSDF": ("/datasets/TSDF", pd.Timedelta(1, "D") - SECOND, {"boundary": "N"}),
    "NDFD": ("/datasets/NDFD", pd.Timedelta(1, "D") - SECOND, {}),
    "TSDFD": ("/datasets/TSDFD", pd.Timedelta(1, "D") - SECOND, {}),
    "WINDFOR": ("/datasets/WINDFOR", pd.Timedelta(1, "D") - SECOND, {}),
    "DGWS": ("/datasets/DGWS", pd.Timedelta(1, "D") - SECOND, {}),
    "OCNMFD": ("/datasets/OCNMFD", pd.Timedelta(1, "D") - SECOND, {}),
    "OCNMFD2": ("/datasets/OCNMFD2", pd.Timedelta(1, "D") - SECOND, {}),
    "LOLPDRM": ("/datasets/LOLPDRM", pd.Timedelta(LOLP_WINDOW_HOURS, "h") - SECOND, {}),
}  # fmt: skip
FORECAST_UNITS = {
    "ndf_demand": "MW", "tsdf_demand": "MW", "ndfd_demand": "MW", "tsdfd_demand": "MW",
    "windfor_generation": "MW", "ocnmfd_surplus": "MW", "ocnmfd2_margin": "MW",
    "lolp": "probability", "derated_margin": "MW",
}  # fmt: skip
FORECAST_COLUMNS = ("series", "target_time", "value", "revision", "settlement_period")


def _psr_slug(psr) -> str:
    return str(psr).lower().replace(" ", "_")


def forecast_rows(dataset: str, rows: list[dict]) -> pd.DataFrame:
    """Normalise one forecast dataset's rows to ``publish_time, series, target_time, value`` rows.

    ``target_time`` is the UTC start of the half hour (NDF, TSDF, WINDFOR, DGWS, LOLPDRM) or the
    UTC midnight of the forecast date (NDFD, TSDFD, OCNMFD, OCNMFD2). ``revision`` is the document
    revision where the source has one (DGWS), else 0.
    """
    if not rows:
        return pd.DataFrame(columns=("publish_time", *FORECAST_COLUMNS))
    df = pd.DataFrame(rows)
    pub = _stamp(df["publishTime"])
    zero = pd.Series(0, index=df.index)
    period = df["settlementPeriod"] if "settlementPeriod" in df else zero
    if dataset == "LOLPDRM":
        target = _stamp(df["startTime"])
        parts = [
            (target, "lolp", df["lossOfLoadProbability"]),
            (target, "derated_margin", df["deratedMargin"]),
        ]
    elif dataset in ("NDFD", "TSDFD", "OCNMFD", "OCNMFD2"):
        target = pd.to_datetime(df["forecastDate"])
        column, series = {
            "NDFD": ("demand", "ndfd_demand"),
            "TSDFD": ("demand", "tsdfd_demand"),
            "OCNMFD": ("surplus", "ocnmfd_surplus"),
            "OCNMFD2": ("margin", "ocnmfd2_margin"),
        }[dataset]
        parts = [(target, series, df[column])]
    else:
        target = _stamp(df["startTime"])
        if dataset == "DGWS":
            slug = "dgws_" + df["psrType"].map(_psr_slug)
            parts = [(target, slug, df["quantity"])]
        else:
            column, series = {
                "NDF": ("demand", "ndf_demand"),
                "TSDF": ("demand", "tsdf_demand"),
                "WINDFOR": ("generation", "windfor_generation"),
            }[dataset]
            parts = [(target, series, df[column])]
    revision = df["documentRevisionNumber"] if "documentRevisionNumber" in df else zero
    frames = [
        pd.DataFrame(
            {
                "publish_time": pub,
                "series": series
                if isinstance(series, pd.Series)
                else pd.Series(series, index=df.index),
                "target_time": tgt,
                "value": pd.to_numeric(val, errors="coerce"),
                "revision": revision,
                "settlement_period": period,
            }
        )
        for tgt, series, val in parts
    ]
    return pd.concat(frames, ignore_index=True)


def build_forecast_dataset(
    start: pd.Timestamp, end: pd.Timestamp, table: pd.DataFrame
) -> xr.Dataset:
    """The long table as a dataset on ``time`` (= publish time), clipped to ``[start, end)``."""
    table = table.drop_duplicates(
        ["publish_time", "series", "target_time", "revision"], keep="last"
    )
    table = table[table["value"].notna()].sort_values(
        ["publish_time", "series", "target_time"], kind="stable"
    )
    year = pd.Timestamp.now().year
    ds = xr.Dataset(
        {
            "series": (("time",), table["series"].astype(str).to_numpy()),
            "target_time": (("time",), table["target_time"].to_numpy(dtype="datetime64[ns]")),
            "value": (
                ("time",),
                table["value"].to_numpy(dtype="float32"),
                {"units": "see series_units"},
            ),
            "revision": (("time",), table["revision"].to_numpy(dtype="int16")),
            "settlement_period": (
                ("time",),
                table["settlement_period"].fillna(0).to_numpy(dtype="int16"),
            ),
        },
        coords={"time": table["publish_time"].to_numpy(dtype="datetime64[ns]")},
        attrs={
            "title": "Elexon Insights (BMRS) forecast vintages keyed by publish time",
            "source": "Elexon Limited, Balancing Mechanism Reporting Service (Insights Solution API)",
            "source_url": SOURCE_URL,
            "license": LICENSE_TEXT,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION.format(year=year),
            "citation": ATTRIBUTION.format(year=year),
            "time_convention": "time = publishTime (UTC); target_time = UTC start of the half hour, or midnight UTC of the forecast date for the 2-14 day series",
            "series_units": json.dumps(FORECAST_UNITS),
            "vintage_note": "one row per forecast issue and target; filter publish time <= decision time for leakage-free features",
            "tsdf_note": "TSDF holds the national boundary only",
        },
    )
    return clip_to_window(widen_string_vars(ds, 24), start, end)


class ElexonForecastsProvider(PointObservationProvider):
    """Elexon forecasts as publish-time vintages, one month of publish times per partition."""

    name = "grid-elexon-forecasts"
    store_prefix = "bkr/obs/grid/elexon_forecasts.icechunk"
    append_dim = "time"
    partition_freq = "MS"

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download every forecast dataset's vintages published in the month."""
        start, end = self.partition_bounds(it)
        if end <= pd.Timestamp(FIRST_MONTH) or end > pd.Timestamp.now("UTC").tz_localize(None):
            return []
        frames = []
        for dataset, (path, span, extra) in FORECAST_SOURCES.items():
            lo = start
            while lo < end:
                hi = min(lo + span, end - SECOND)
                payload = get_json(
                    path,
                    {
                        "publishDateTimeFrom": f"{lo:%Y-%m-%dT%H:%M:%SZ}",
                        "publishDateTimeTo": f"{hi:%Y-%m-%dT%H:%M:%SZ}",
                        **extra,
                    },
                )
                frames.append(forecast_rows(dataset, _data(payload)))
                lo = hi + SECOND
        table = pd.concat(frames, ignore_index=True)
        if table.empty:
            return []
        path = pathlib.Path(temp_dir) / f"elexon_forecasts_{start:%Y%m}.pkl"
        table.to_pickle(path)
        return [str(path)]

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        start, end = self.partition_bounds(it)
        return build_forecast_dataset(start, end, pd.read_pickle(input_files[0]))


# ---------------------------------------------------------------------------------------------
# REMIT
# ---------------------------------------------------------------------------------------------

REMIT_STRINGS = {
    "mrid": "mrid",
    "messageType": "message_type",
    "eventType": "event_type",
    "unavailabilityType": "unavailability_type",
    "participantId": "participant_id",
    "assetId": "asset_id",
    "assetType": "asset_type",
    "affectedUnit": "affected_unit",
    "biddingZone": "bidding_zone",
    "fuelType": "fuel_type",
    "eventStatus": "event_status",
    "cause": "cause",
}
REMIT_NUMBERS = {
    "normalCapacity": "normal_capacity_mw",
    "availableCapacity": "available_capacity_mw",
    "unavailableCapacity": "unavailable_capacity_mw",
}
REMIT_TIMES = {
    "eventStartTime": "event_start",
    "eventEndTime": "event_end",
    "createdTime": "created_time",
}


def build_remit_dataset(start: pd.Timestamp, end: pd.Timestamp, rows: list[dict]) -> xr.Dataset:
    """REMIT messages (every revision) on ``time`` = publish time, clipped to ``[start, end)``."""
    df = pd.DataFrame(rows).drop_duplicates(["mrid", "revisionNumber"], keep="last")
    df["time"] = _stamp(df["publishTime"]).to_numpy()
    df = df.sort_values(["time", "mrid", "revisionNumber"], kind="stable")
    data: dict[str, tuple] = {
        "revision": (("time",), df["revisionNumber"].fillna(0).to_numpy(dtype="int16"))
    }
    for src, name in REMIT_STRINGS.items():
        data[name] = (
            ("time",),
            df.get(src, pd.Series("", index=df.index)).fillna("").astype(str).to_numpy(),
        )
    for src, name in REMIT_NUMBERS.items():
        data[name] = (
            ("time",),
            pd.to_numeric(df.get(src, pd.Series(np.nan, index=df.index)), errors="coerce").to_numpy(
                dtype="float32"
            ),
            {"units": "MW"},
        )
    for src, name in REMIT_TIMES.items():
        stamps = pd.to_datetime(
            df.get(src, pd.Series(pd.NaT, index=df.index)), utc=True, errors="coerce"
        ).dt.tz_localize(None)
        data[name] = (("time",), stamps.to_numpy(dtype="datetime64[ns]"))
    year = pd.Timestamp.now().year
    ds = xr.Dataset(
        data,
        coords={"time": df["time"].to_numpy(dtype="datetime64[ns]")},
        attrs={
            "title": "Elexon Insights (BMRS) REMIT messages, every revision, keyed by publish time",
            "source": "Elexon Limited, Balancing Mechanism Reporting Service (Insights Solution API)",
            "source_url": SOURCE_URL,
            "license": LICENSE_TEXT,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION.format(year=year),
            "citation": ATTRIBUTION.format(year=year),
            "time_convention": "time = publishTime (UTC)",
            "scope_note": "free-text relatedInformation and the outage profile are not stored; (mrid, revision) identifies a message",
        },
    )
    return clip_to_window(widen_string_vars(ds), start, end)


class ElexonRemitProvider(PointObservationProvider):
    """Elexon REMIT messages, one month of publish times per partition."""

    name = "grid-elexon-remit"
    store_prefix = "bkr/obs/grid/elexon_remit.icechunk"
    append_dim = "time"
    partition_freq = "MS"

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the month's REMIT messages one day at a time."""
        start, end = self.partition_bounds(it)
        if end <= pd.Timestamp(FIRST_MONTH) or end > pd.Timestamp.now("UTC").tz_localize(None):
            return []
        rows: list[dict] = []
        for day in pd.date_range(start, end - pd.Timedelta(1, "D")):
            rows += _data(
                get_json(
                    "/datasets/REMIT",
                    {
                        "publishDateTimeFrom": f"{day:%Y-%m-%dT00:00:00Z}",
                        "publishDateTimeTo": f"{day:%Y-%m-%dT23:59:59Z}",
                    },
                )
            )
        if not rows:
            return []
        path = pathlib.Path(temp_dir) / f"elexon_remit_{start:%Y%m}.json"
        path.write_text(json.dumps(rows))
        return [str(path)]

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        start, end = self.partition_bounds(it)
        rows = json.loads(pathlib.Path(input_files[0]).read_text())
        logger.info(f"{self.name}: {len(rows)} REMIT messages for {start:%Y-%m}")
        return build_remit_dataset(start, end, rows)

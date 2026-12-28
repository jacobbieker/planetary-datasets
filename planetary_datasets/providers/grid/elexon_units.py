"""Elexon Insights (BMRS) per-BM-unit balancing acceptances: BOAV volumes and BOALF levels.

The stores ``elexon`` / ``elexon_prices`` hold GB-wide totals. These two keep every accepted
bid-offer at BM-unit level, as ragged point tables under ``bkr/obs/grid/``:

* ``elexon_boav``: Bid-Offer Acceptance Volumes, one row per (settlement period, BM unit,
  acceptance). ``time`` is the UTC start of the settlement period. ``offer_volume_mwh`` is the
  accepted offer energy (positive: unit raised output / cut demand) and ``bid_volume_mwh`` the
  accepted bid energy (negative: unit cut output). Rows with both volumes zero are not stored.
* ``elexon_boalf``: Bid-Offer Acceptance Level Flagged, one row per acceptance leg (acceptance
  number, BM unit, ``levelFrom`` to ``levelTo`` MW over ``timeFrom`` to ``timeTo``). ``time`` is
  ``timeFrom`` (UTC).

Each row carries the BM unit's GSP group, fuel type and lead party from the current Elexon
reference data (``/reference/bmunits/all``). The API has no mapping from BM unit to the NESO
transmission constraint boundaries; the GSP group is the only regional key it offers.

Partition: one calendar month, fetched once the month has ended and BOAV has been published
for its last settlement day. The stores are append-only and keep the values as first ingested
(BOAV is re-run by later settlement runs).

Licence: Elexon BMRS open data licence; attribution "Contains BMRS data (c) Elexon Limited
copyright and database right [year]".

Environment: none.
"""

from __future__ import annotations

import json
import pathlib

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.providers.grid.elexon import (
    ATTRIBUTION,
    FIRST_MONTH,
    IncompleteMonthError,
    LICENSE_TEXT,
    LICENSE_URL,
    SOURCE_URL,
    get_json,
)
from planetary_datasets.providers.grid.elexon_market import month_window
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

#: A month is fetched only when its last settlement day is this old (BOAV publishes about a day late).
PUBLISH_LAG = pd.Timedelta(3, "D")
#: Share of a month's half hours BOAV must have at least one row in for the month to be written.
MIN_COVERAGE = 0.99
#: Half hours of the month's last UTC day that must have a row (a BST month missing its last hour has 46).
MIN_LAST_DAY_HALF_HOURS = 47
ID_WIDTH = 32
NAME_WIDTH = 64
SETTLEMENT_ZONE = "Europe/London"


def _data(payload) -> list[dict]:
    return payload["data"] if isinstance(payload, dict) else payload


def _stamp(values) -> pd.Series:
    """ISO strings with a ``Z`` as naive UTC timestamps."""
    return pd.to_datetime(pd.Series(values), utc=True).dt.tz_localize(None)


def reference_table(rows: list[dict]) -> pd.DataFrame:
    """BM unit reference rows as ``bm_unit`` -> ``gsp_group``, ``fuel_type``, ``lead_party``."""
    df = pd.DataFrame(rows)
    if df.empty:
        return pd.DataFrame(columns=["gsp_group", "fuel_type", "lead_party"])
    df = df.drop_duplicates("elexonBmUnit", keep="last").set_index("elexonBmUnit")
    out = pd.DataFrame(index=df.index)
    out["gsp_group"] = df.get("gspGroupId")
    out["fuel_type"] = df.get("fuelType")
    out["lead_party"] = df.get("leadPartyName")
    return out


def _strings(df: pd.DataFrame, column: str) -> np.ndarray:
    if column not in df:
        return np.full(len(df), "", dtype=object)
    return df[column].fillna("").astype(str).to_numpy()


def _attach_reference(df: pd.DataFrame, reference: pd.DataFrame, unit_column: str) -> pd.DataFrame:
    joined = reference.reindex(df[unit_column].to_numpy())
    for column in ("gsp_group", "fuel_type"):
        df[column] = joined[column].to_numpy()
    if "lead_party" not in df:
        df["lead_party"] = joined["lead_party"].to_numpy()
    return df


def _attrs(title: str, extra: dict) -> dict:
    year = pd.Timestamp.now().year
    return {
        "title": title,
        "source": "Elexon Limited, Balancing Mechanism Reporting Service (Insights Solution API)",
        "source_url": SOURCE_URL,
        "license": LICENSE_TEXT,
        "license_url": LICENSE_URL,
        "attribution": ATTRIBUTION.format(year=year),
        "citation": ATTRIBUTION.format(year=year),
        "reference_note": (
            "gsp_group, fuel_type and (BOALF) lead_party come from the BM unit reference list "
            "current when the month was ingested; empty where the unit is not listed"
        ),
        "boundary_note": "the source has no BM unit to transmission constraint boundary mapping; gsp_group is the regional key",
        "revisions": "past values may be revised by later settlement runs; this store keeps the values as first ingested",
        **extra,
    }


def build_boav_dataset(
    start: pd.Timestamp,
    end: pd.Timestamp,
    bid: list[dict],
    offer: list[dict],
    reference: pd.DataFrame,
) -> xr.Dataset:
    """BOAV rows with offer and bid volumes side by side on ``time`` = period start, in ``[start, end)``."""
    keys = ["settlementDate", "settlementPeriod", "bmUnit", "acceptanceId"]
    sides = {}
    for rows, column in ((offer, "offer_volume_mwh"), (bid, "bid_volume_mwh")):
        df = pd.DataFrame(rows, columns=None if rows else keys + ["totalVolumeAccepted"])
        df = df.drop_duplicates(keys, keep="last")
        df[column] = pd.to_numeric(df["totalVolumeAccepted"], errors="coerce")
        sides[column] = df
    meta = pd.concat([d for d in sides.values() if len(d)]).drop_duplicates(keys).set_index(keys)
    meta = meta.drop(
        columns=["totalVolumeAccepted", "offer_volume_mwh", "bid_volume_mwh"], errors="ignore"
    )
    for column, df in sides.items():
        meta = meta.join(df.set_index(keys)[column], how="left")
    table = meta.reset_index()
    table[["offer_volume_mwh", "bid_volume_mwh"]] = table[
        ["offer_volume_mwh", "bid_volume_mwh"]
    ].fillna(0.0)
    table = table[(table["offer_volume_mwh"] != 0) | (table["bid_volume_mwh"] != 0)]
    if table.empty:
        raise ValueError("no BOAV rows")
    table["time"] = _stamp(table["startTime"]).to_numpy()
    table = table.sort_values(["time", "bmUnit", "acceptanceId"], kind="stable")
    table = _attach_reference(table, reference, "bmUnit")
    table["lead_party"] = table["leadPartyName"].where(
        table["leadPartyName"].notna(), table["lead_party"]
    )
    ds = xr.Dataset(
        {
            "settlement_period": (("time",), table["settlementPeriod"].to_numpy(dtype="int8")),
            "acceptance_id": (("time",), table["acceptanceId"].fillna(-1).to_numpy(dtype="int64")),
            "offer_volume_mwh": (
                ("time",),
                table["offer_volume_mwh"].to_numpy(dtype="float32"),
                {
                    "units": "MWh",
                    "description": "Accepted offer energy (>= 0: output raised or demand cut)",
                },
            ),
            "bid_volume_mwh": (
                ("time",),
                table["bid_volume_mwh"].to_numpy(dtype="float32"),
                {
                    "units": "MWh",
                    "description": "Accepted bid energy (<= 0: output cut or demand raised)",
                },
            ),
            "bm_unit": (("time",), _strings(table, "bmUnit")),
            "national_grid_bm_unit": (("time",), _strings(table, "nationalGridBmUnit")),
            "bm_unit_type": (("time",), _strings(table, "bmUnitType")),
            "acceptance_duration": (("time",), _strings(table, "acceptanceDuration")),
            "gsp_group": (("time",), _strings(table, "gsp_group")),
            "fuel_type": (("time",), _strings(table, "fuel_type")),
            "lead_party": (("time",), _strings(table, "lead_party")),
        },
        coords={"time": table["time"].to_numpy(dtype="datetime64[ns]")},
        attrs=_attrs(
            "Elexon Insights (BMRS) BOAV: accepted bid and offer volumes per BM unit and settlement period",
            {
                "time_convention": "time = start of the settlement period, UTC",
                "scope_note": "rows with zero offer and zero bid volume are not stored; pair volumes are not stored",
            },
        ),
    )
    return clip_to_window(widen_string_vars(ds, NAME_WIDTH), start, end)


def build_boalf_dataset(
    start: pd.Timestamp, end: pd.Timestamp, rows: list[dict], reference: pd.DataFrame
) -> xr.Dataset:
    """BOALF acceptance legs on ``time`` = ``timeFrom``, in ``[start, end)``."""
    df = pd.DataFrame(rows)
    if df.empty:
        raise ValueError("no BOALF rows")
    df = df.drop_duplicates(["acceptanceNumber", "bmUnit", "timeFrom", "levelFrom"], keep="last")
    df["time"] = _stamp(df["timeFrom"]).to_numpy()
    df = df.sort_values(["time", "bmUnit", "acceptanceNumber"], kind="stable")
    df = _attach_reference(df, reference, "bmUnit")
    flags = {
        "soFlag": "so_flag",
        "deemedBoFlag": "deemed_bo_flag",
        "storFlag": "stor_flag",
        "rrFlag": "rr_flag",
    }
    data: dict[str, tuple] = {
        "time_to": (("time",), _stamp(df["timeTo"]).to_numpy(dtype="datetime64[ns]")),
        "acceptance_time": (
            ("time",),
            _stamp(df["acceptanceTime"]).to_numpy(dtype="datetime64[ns]"),
        ),
        "acceptance_number": (("time",), df["acceptanceNumber"].to_numpy(dtype="int64")),
        "settlement_period_from": (("time",), df["settlementPeriodFrom"].to_numpy(dtype="int8")),
        "settlement_period_to": (("time",), df["settlementPeriodTo"].to_numpy(dtype="int8")),
        "level_from_mw": (
            ("time",),
            pd.to_numeric(df["levelFrom"], errors="coerce").to_numpy(dtype="float32"),
            {"units": "MW", "description": "Output level at timeFrom"},
        ),
        "level_to_mw": (
            ("time",),
            pd.to_numeric(df["levelTo"], errors="coerce").to_numpy(dtype="float32"),
            {"units": "MW", "description": "Output level at timeTo"},
        ),
        "bm_unit": (("time",), _strings(df, "bmUnit")),
        "national_grid_bm_unit": (("time",), _strings(df, "nationalGridBmUnit")),
        "amendment_flag": (("time",), _strings(df, "amendmentFlag")),
        "gsp_group": (("time",), _strings(df, "gsp_group")),
        "fuel_type": (("time",), _strings(df, "fuel_type")),
        "lead_party": (("time",), _strings(df, "lead_party")),
    }
    for src, name in flags.items():
        data[name] = (
            ("time",),
            df[src].fillna(False).to_numpy(dtype="int8"),
            {"description": f"{src} (1 = true)"},
        )
    ds = xr.Dataset(
        data,
        coords={"time": df["time"].to_numpy(dtype="datetime64[ns]")},
        attrs=_attrs(
            "Elexon Insights (BMRS) BOALF: bid-offer acceptance levels per BM unit",
            {"time_convention": "time = timeFrom (UTC); time_to, acceptance_time are UTC"},
        ),
    )
    return clip_to_window(widen_string_vars(ds, NAME_WIDTH), start, end)


def check_boav_coverage(name: str, start: pd.Timestamp, end: pd.Timestamp, ds: xr.Dataset) -> None:
    """Raise :class:`IncompleteMonthError` unless BOAV has rows across the month and in its last day."""
    stamps = pd.Series(pd.to_datetime(ds["time"].values)).drop_duplicates()
    want = int((end - start) / pd.Timedelta(30, "min"))
    last_day = int((stamps >= end - pd.Timedelta(1, "D")).sum())
    if len(stamps) < MIN_COVERAGE * want or last_day < MIN_LAST_DAY_HALF_HOURS:
        raise IncompleteMonthError(
            f"{name}: {len(stamps)} of {want} half hours of {start:%Y-%m} have BOAV rows, "
            f"{last_day} in the last day"
        )


class _MonthlyUnitProvider(PointObservationProvider):
    """Shared month window, publication guard and BM unit reference fetch."""

    append_dim = "time"
    partition_freq = "MS"
    suffix = ""

    def _ready(self, it) -> tuple[pd.Timestamp, pd.Timestamp] | None:
        start, end = month_window(it)
        now = pd.Timestamp.now("UTC").tz_localize(None)
        if end <= pd.Timestamp(FIRST_MONTH) or end + PUBLISH_LAG > now:
            return None
        return start, end

    def _reference(self) -> list[dict]:
        return _data(get_json("/reference/bmunits/all", {}))

    def _days(self, start: pd.Timestamp, end: pd.Timestamp) -> pd.DatetimeIndex:
        return pd.date_range(start - pd.Timedelta(1, "D"), end)


class ElexonBoavProvider(_MonthlyUnitProvider):
    """Per-BM-unit accepted bid and offer volumes, one month per partition."""

    name = "grid-elexon-boav"
    store_prefix = "bkr/obs/grid/elexon_boav.icechunk"

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the month's BOAV (bid and offer, one request per settlement day)."""
        bounds = self._ready(it)
        if bounds is None:
            return []
        start, end = bounds
        bid: list[dict] = []
        offer: list[dict] = []
        for day in self._days(start, end):
            bid += _data(
                get_json(f"/balancing/settlement/acceptance/volumes/all/bid/{day:%Y-%m-%d}", {})
            )
            offer += _data(
                get_json(f"/balancing/settlement/acceptance/volumes/all/offer/{day:%Y-%m-%d}", {})
            )
        if not bid and not offer:
            return []
        path = pathlib.Path(temp_dir) / f"elexon_boav_{start:%Y%m}.json"
        path.write_text(json.dumps({"bid": bid, "offer": offer, "reference": self._reference()}))
        return [str(path)]

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        start, end = month_window(it)
        payload = json.loads(pathlib.Path(input_files[0]).read_text())
        logger.info(
            f"{self.name}: {len(payload['bid'])} bid / {len(payload['offer'])} offer rows for {start:%Y-%m}"
        )
        ds = build_boav_dataset(
            start, end, payload["bid"], payload["offer"], reference_table(payload["reference"])
        )
        check_boav_coverage(self.name, start, end, ds)
        return ds


class ElexonBoalfProvider(_MonthlyUnitProvider):
    """Per-BM-unit acceptance levels, one month per partition."""

    name = "grid-elexon-boalf"
    store_prefix = "bkr/obs/grid/elexon_boalf.icechunk"

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the month's BOALF one UTC day at a time."""
        bounds = self._ready(it)
        if bounds is None:
            return []
        start, end = bounds
        rows: list[dict] = []
        for day in pd.date_range(start, end - pd.Timedelta(1, "D")):
            span = {"from": f"{day:%Y-%m-%dT00:00Z}", "to": f"{day:%Y-%m-%dT23:59Z}"}
            rows += _data(get_json("/datasets/BOALF", span))
        if not rows:
            return []
        path = pathlib.Path(temp_dir) / f"elexon_boalf_{start:%Y%m}.json"
        path.write_text(json.dumps({"rows": rows, "reference": self._reference()}))
        return [str(path)]

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        start, end = month_window(it)
        payload = json.loads(pathlib.Path(input_files[0]).read_text())
        logger.info(f"{self.name}: {len(payload['rows'])} BOALF rows for {start:%Y-%m}")
        return build_boalf_dataset(
            start, end, payload["rows"], reference_table(payload["reference"])
        )

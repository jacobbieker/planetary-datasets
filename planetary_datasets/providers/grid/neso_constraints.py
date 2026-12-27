"""NESO transmission constraint boundaries: day-ahead limits and flows, thermal constraint costs, congestion outlook.

Three ragged stores under ``bkr/obs/grid/`` from the NESO data portal (``api.neso.energy``, no key).
Every row names the constraint group / boundary (``ESTEX``, ``SCOTEX``, ``FLOWSTH``, ``B6``...) as the
portal does; the portal publishes no geometry or mapping from these names to the ETYS boundaries.

* ``neso_constraint_limits`` (``day-ahead-constraint-flows-and-limits``): half-hourly day-ahead
  snapshot of the limit (MW) and the flow (MW) across each constraint group, 2023-01 on. ``time`` is
  the half-hour start in UTC (the source is local GMT/BST clock time). The portal keeps only the
  past three years plus the current one, so earlier months disappear from the source each January.
* ``neso_constraint_costs`` (``thermal-constraint-costs``): daily thermal constraint cost (GBP) per
  constraint group, 2021-04 on. ``time`` is the UTC start of the settlement day (local midnight).
* ``neso_constraint_congestion`` (``operational-transparency-forum-network-congestion-data``):
  forecast and actual boundary limit (MW) for B4/B5, B6, B6a, B7, GM SNOW, LE1, B9, DRESHEX, EC5, B15
  and SC, keyed by ``time`` = publication date; ``data_date`` is the day the values refer to.

Partition: one calendar month, written once the month has ended and the source covers it.
The stores are append-only and keep the values as first ingested.

Licence: National Energy SO Open Data Licence v1.0; attribution "Supported by National Energy SO Open Data".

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

from planetary_datasets.providers.grid.neso_ancillary import (
    API,
    get,
    month_window,
    package_resources,
)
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
    widen_string_vars,
)

FIRST_LIMITS_MONTH = "2023-01-01"
FIRST_COSTS_MONTH = "2021-04-01"
FIRST_CONGESTION_MONTH = "2025-12-01"
LIMITS_PACKAGE = "day-ahead-constraint-flows-and-limits"
COSTS_PACKAGE = "thermal-constraint-costs"
CONGESTION_PACKAGE = "operational-transparency-forum-network-congestion-data"
CACHE_HOURS = 6.0
NAME_WIDTH = 32
#: Share of the half hours of the month's last day the limits must reach for the month to be written.
LAST_DAY_COVERAGE = 0.9
#: The boundaries of the congestion dataset, in column order, as source column prefix -> boundary name.
CONGESTION_BOUNDARIES = {
    "Min of B4 B5": "B4_B5",
    "B6": "B6",
    "B6a": "B6a",
    "B7": "B7",
    "GM SNOW": "GM_SNOW",
    "LE1": "LE1",
    "B9": "B9",
    "DRESHEX": "DRESHEX",
    "EC5": "EC5",
    "B15": "B15",
    "SC": "SC",
}


def local_clock_to_utc(groups: pd.Series, local: pd.Series) -> pd.Series:
    """Naive Europe/London clock times as naive UTC; the repeated autumn hour is told apart by row order.

    Within a group the first copy of a repeated clock time is BST and the second GMT. Clock times that
    exist once inside the repeated hour cannot be placed and become NaT; spring-forward gaps are NaT.
    """
    local = pd.to_datetime(local)
    order = pd.Series(np.arange(len(local)), index=local.index)
    seen = pd.DataFrame(
        {"g": groups.to_numpy(), "t": local.to_numpy(), "o": order.to_numpy()}, index=local.index
    )
    rank = seen.sort_values("o").groupby(["g", "t"]).cumcount().reindex(local.index)
    zone = pd.DatetimeIndex(local).tz_localize(SETTLEMENT_TZ, ambiguous="NaT", nonexistent="NaT")
    first = pd.DatetimeIndex(local).tz_localize(
        SETTLEMENT_TZ, ambiguous=np.ones(len(local), dtype=bool), nonexistent="NaT"
    )
    second = pd.DatetimeIndex(local).tz_localize(
        SETTLEMENT_TZ, ambiguous=np.zeros(len(local), dtype=bool), nonexistent="NaT"
    )
    ambiguous = pd.isna(zone) & ~pd.isna(first)
    count = seen.groupby(["g", "t"])["o"].transform("size").to_numpy()
    use_first = ambiguous & (rank.to_numpy() == 0) & (count == 2)
    use_second = ambiguous & (rank.to_numpy() == 1) & (count == 2)
    stamp = pd.Series(zone, index=local.index)
    stamp[use_first] = pd.Series(first, index=local.index)[use_first]
    stamp[use_second] = pd.Series(second, index=local.index)[use_second]
    return stamp.dt.tz_convert("UTC").dt.tz_localize(None)


def day_to_utc(dates: pd.Series) -> pd.Series:
    """Settlement dates as the naive-UTC start of the local day."""
    local = (
        pd.to_datetime(dates)
        .dt.normalize()
        .dt.tz_localize(SETTLEMENT_TZ, ambiguous="NaT", nonexistent="NaT")
    )
    return local.dt.tz_convert("UTC").dt.tz_localize(None)


def _attrs(title: str, source_url: str, extra: dict) -> dict:
    return {
        "title": title,
        "source": "National Energy System Operator (NESO) data portal",
        "source_url": source_url,
        "license": LICENSE_TEXT,
        "license_url": LICENSE_URL,
        "attribution": ATTRIBUTION,
        "citation": ATTRIBUTION,
        "boundary_note": "constraint group / boundary names are the portal's; no geometry or ETYS mapping is published with them",
        "revisions": "past values may be revised; this store keeps the values as first ingested",
        **extra,
    }


def read_limits(path: pathlib.Path) -> pd.DataFrame:
    """The day-ahead limits dump as ``time`` (UTC), ``constraint_group``, ``limit_mw``, ``flow_mw`` rows."""
    raw = pd.read_csv(path)
    raw = raw.rename(columns={c: c.strip() for c in raw.columns})
    time_column = next(c for c in raw.columns if c.lower().startswith("date"))
    out = pd.DataFrame(
        {
            "time": local_clock_to_utc(raw["Constraint Group"], raw[time_column]).to_numpy(),
            "constraint_group": raw["Constraint Group"].astype(str).to_numpy(),
            "limit_mw": pd.to_numeric(raw["Limit_MW"], errors="coerce").to_numpy(),
            "flow_mw": pd.to_numeric(raw["Flow_MW"], errors="coerce").to_numpy(),
        }
    )
    return out.dropna(subset=["time"]).drop_duplicates(["time", "constraint_group"], keep="last")


def build_limits_dataset(start: pd.Timestamp, end: pd.Timestamp, rows: pd.DataFrame) -> xr.Dataset:
    """Limits rows on ``time`` clipped to ``[start, end)``."""
    df = rows.sort_values(["time", "constraint_group"], kind="stable")
    ds = xr.Dataset(
        {
            "constraint_group": (("time",), df["constraint_group"].to_numpy()),
            "limit_mw": (("time",), df["limit_mw"].to_numpy(dtype="float32"), {"units": "MW"}),
            "flow_mw": (("time",), df["flow_mw"].to_numpy(dtype="float32"), {"units": "MW"}),
        },
        coords={"time": df["time"].to_numpy(dtype="datetime64[ns]")},
        attrs=_attrs(
            "NESO day-ahead constraint limits and flows per constraint group (half-hourly)",
            f"https://www.neso.energy/data-portal/{LIMITS_PACKAGE}",
            {
                "time_convention": "start of the half hour, UTC (source is GMT/BST clock time)",
                "scope_note": "a snapshot at day-ahead stage; flows do not reflect later changes",
                "retention_note": "the portal keeps only the past three years plus the current year",
            },
        ),
    )
    return clip_to_window(widen_string_vars(ds, NAME_WIDTH), start, end)


def read_costs(path: pathlib.Path) -> pd.DataFrame:
    """A thermal constraint costs dump as ``time`` (UTC day start), ``constraint_group``, ``cost_gbp``."""
    raw = pd.read_csv(path)
    return pd.DataFrame(
        {
            "time": day_to_utc(raw["Settlement Date"]).to_numpy(),
            "constraint_group": raw["Constraint Group"].astype(str).to_numpy(),
            "cost_gbp": pd.to_numeric(raw["Daily Cost GBP"], errors="coerce").to_numpy(),
        }
    ).dropna(subset=["time"])


def build_costs_dataset(start: pd.Timestamp, end: pd.Timestamp, rows: pd.DataFrame) -> xr.Dataset:
    """Daily thermal constraint costs on ``time`` clipped to ``[start, end)``."""
    df = rows.drop_duplicates(["time", "constraint_group"], keep="last").sort_values(
        ["time", "constraint_group"], kind="stable"
    )
    ds = xr.Dataset(
        {
            "constraint_group": (("time",), df["constraint_group"].to_numpy()),
            "cost_gbp": (("time",), df["cost_gbp"].to_numpy(dtype="float64"), {"units": "GBP"}),
        },
        coords={"time": df["time"].to_numpy(dtype="datetime64[ns]")},
        attrs=_attrs(
            "NESO daily thermal constraint costs per constraint group",
            f"https://www.neso.energy/data-portal/{COSTS_PACKAGE}",
            {"time_convention": "UTC start of the settlement day (local midnight)"},
        ),
    )
    return clip_to_window(widen_string_vars(ds, NAME_WIDTH), start, end)


def read_congestion(path: pathlib.Path) -> pd.DataFrame:
    """The congestion dump as long rows: ``time`` = publication date, ``data_date``, boundary, MW."""
    raw = pd.read_csv(path)
    parts = []
    for prefix, boundary in CONGESTION_BOUNDARIES.items():
        parts.append(
            pd.DataFrame(
                {
                    "time": pd.to_datetime(raw["Publication Date"]).to_numpy(),
                    "data_date": pd.to_datetime(raw["Data Date"]).to_numpy(),
                    "boundary": boundary,
                    "actual_mw": pd.to_numeric(
                        raw.get(f"{prefix}_Actual"), errors="coerce"
                    ).to_numpy(),
                    "forecast_mw": pd.to_numeric(
                        raw.get(f"{prefix}_Forecast"), errors="coerce"
                    ).to_numpy(),
                }
            )
        )
    return pd.concat(parts, ignore_index=True)


def build_congestion_dataset(
    start: pd.Timestamp, end: pd.Timestamp, rows: pd.DataFrame
) -> xr.Dataset:
    """Congestion rows on ``time`` = publication date, clipped to ``[start, end)``."""
    df = rows.drop_duplicates(["time", "data_date", "boundary"], keep="last").sort_values(
        ["time", "data_date", "boundary"], kind="stable"
    )
    ds = xr.Dataset(
        {
            "data_date": (("time",), df["data_date"].to_numpy(dtype="datetime64[ns]")),
            "boundary": (("time",), df["boundary"].to_numpy()),
            "actual_mw": (("time",), df["actual_mw"].to_numpy(dtype="float32"), {"units": "MW"}),
            "forecast_mw": (
                ("time",),
                df["forecast_mw"].to_numpy(dtype="float32"),
                {"units": "MW"},
            ),
        },
        coords={"time": df["time"].to_numpy(dtype="datetime64[ns]")},
        attrs=_attrs(
            "NESO Operational Transparency Forum network congestion: boundary limits, actual and forecast",
            f"https://www.neso.energy/data-portal/{CONGESTION_PACKAGE}",
            {
                "time_convention": "time = publication date (UTC midnight); data_date is the day the values refer to",
                "scope_note": "data_date can lie after the publication date (forecast); every publication is kept",
            },
        ),
    )
    return clip_to_window(widen_string_vars(ds, NAME_WIDTH), start, end)


class _NesoMonthly(PointObservationProvider):
    """Monthly partition with cached portal CSV dumps."""

    append_dim = "time"
    partition_freq = "MS"
    cache_name = ""

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where the resource dumps are kept between partitions."""
        return self.config.data_dir / self.cache_name

    def _dump(self, resource_id: str) -> str:
        dest = self.cache_dir / f"{resource_id}.csv"
        fresh = dest.is_file() and _time.time() - dest.stat().st_mtime < CACHE_HOURS * 3600
        if not fresh:
            dest.parent.mkdir(parents=True, exist_ok=True)
            get(f"{API}/datastore/dump/{resource_id}", {"format": "csv"}, stream_to=dest)
        return str(dest)

    def _ended(self, it, first: str) -> tuple[pd.Timestamp, pd.Timestamp] | None:
        start, end = month_window(it)
        if end <= pd.Timestamp(first) or end > pd.Timestamp.now("UTC").tz_localize(None):
            return None
        return start, end


class NesoConstraintLimitsProvider(_NesoMonthly):
    """Day-ahead constraint limits and flows per constraint group, one month per partition."""

    name = "grid-neso-constraint-limits"
    store_prefix = "bkr/obs/grid/neso_constraint_limits.icechunk"
    cache_name = "neso_constraint_limits"
    #: months written although the source lacks some days (month -> the missing days)
    accepted_partial_months = {"2023-11": ["2023-11-30"]}

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download (or reuse) the limits dump."""
        if self._ended(it, FIRST_LIMITS_MONTH) is None:
            return []
        resources = [
            r
            for r in package_resources(LIMITS_PACKAGE)
            if re.match(r"^Day Ahead Constraint Flows", r["name"])
        ]
        return [self._dump(r["id"]) for r in resources]

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        """The month's rows; raise if the source stops short of the month end."""
        start, end = month_window(it)
        rows = pd.concat([read_limits(pathlib.Path(p)) for p in input_files], ignore_index=True)
        rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
        last_day = rows[rows["time"] >= end - pd.Timedelta(1, "D")]
        accepted = self.accepted_partial_months.get(f"{start:%Y-%m}")
        if accepted:
            logger.warning(f"{self.name}: {start:%Y-%m} written without {accepted} (absent at source)")
        elif rows.empty or last_day["time"].nunique() < LAST_DAY_COVERAGE * 48:
            raise IncompleteMonthError(
                f"{self.name}: source does not yet cover the end of {start:%Y-%m}"
            )
        logger.info(
            f"{self.name}: {len(rows)} rows, {rows['constraint_group'].nunique()} groups for {start:%Y-%m}"
        )
        return build_limits_dataset(start, end, rows)


class NesoConstraintCostsProvider(_NesoMonthly):
    """Daily thermal constraint costs per constraint group, one month per partition."""

    name = "grid-neso-constraint-costs"
    store_prefix = "bkr/obs/grid/neso_constraint_costs.icechunk"
    cache_name = "neso_constraint_costs"

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download (or reuse) the financial-year dump that holds the month."""
        bounds = self._ended(it, FIRST_COSTS_MONTH)
        if bounds is None:
            return []
        start, _ = bounds
        fy = start.year if start.month >= 4 else start.year - 1
        tag = f"{fy % 100:02d}-{(fy + 1) % 100:02d}"
        resources = [
            r for r in package_resources(COSTS_PACKAGE) if r["name"].endswith(f"Data {tag}")
        ]
        return [self._dump(r["id"]) for r in resources]

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        """The month's rows; raise if the source stops short of the month end."""
        start, end = month_window(it)
        rows = pd.concat([read_costs(pathlib.Path(p)) for p in input_files], ignore_index=True)
        rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
        days = rows["time"].nunique()
        want = int((end - start) / pd.Timedelta(1, "D"))
        if days < want - 1:
            raise IncompleteMonthError(f"{self.name}: {days} of about {want} days of {start:%Y-%m}")
        logger.info(f"{self.name}: {len(rows)} rows for {start:%Y-%m}")
        return build_costs_dataset(start, end, rows)


class NesoConstraintCongestionProvider(_NesoMonthly):
    """Boundary congestion forecast and actual limits, one month of publication dates per partition."""

    name = "grid-neso-constraint-congestion"
    store_prefix = "bkr/obs/grid/neso_constraint_congestion.icechunk"
    cache_name = "neso_constraint_congestion"

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download (or reuse) the congestion dump."""
        if self._ended(it, FIRST_CONGESTION_MONTH) is None:
            return []
        return [self._dump(r["id"]) for r in package_resources(CONGESTION_PACKAGE)]

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        """The publications of the month."""
        start, end = month_window(it)
        rows = pd.concat([read_congestion(pathlib.Path(p)) for p in input_files], ignore_index=True)
        rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
        logger.info(f"{self.name}: {len(rows)} rows for {start:%Y-%m}")
        return build_congestion_dataset(start, end, rows)

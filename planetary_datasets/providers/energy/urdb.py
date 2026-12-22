"""OpenEI Utility Rate Database (URDB): US retail tariffs incl. time-of-use, dated snapshots.

One row per approved rate per snapshot along a ragged ``time`` dimension (the snapshot
month, first of month) in ``bkr/obs/energy/urdb.icechunk``. The bulk file holds ~59k approved
rates (the archive file also holds unapproved ones; those are dropped). Fields:

* scalars: ``label`` (stable URDB rate id), ``eia_id``, ``utility``, ``rate_name``, ``sector``,
  ``service_type``, ``effective_date``, ``end_date``, ``latest_update`` (last revision),
  fixed/minimum charges and their units, applicability limits (demand, service, energy min/max);
* time-of-use: ``energy_weekday_schedule`` / ``energy_weekend_schedule`` and the demand
  equivalents, ``(time, month=12, hour=24)`` int8 period indices into the rate structure
  (-1 where the rate has none);
* tier tables as JSON strings: ``energy_rate_structure`` (list of periods, each a list of
  tiers with ``rate``, ``adj``, ``max``, ``unit``, ``sell``), ``demand_rate_structure``,
  ``flat_demand_structure`` and ``coincident_rate_structure``.

URDB is a living register: only the current file is downloadable, so a snapshot can only be
taken for the current month (past months return nothing). Each snapshot is kept so tariff
history accumulates from the first snapshot onward.

Source: https://openei.org/apps/USURDB/download/usurdb.json.gz (no key), dataset page
https://data.openei.org/submissions/5. Licence: see :data:`LICENSE`.
"""

from __future__ import annotations

import gzip
import json
import pathlib
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

URL = "https://openei.org/apps/USURDB/download/usurdb.json.gz"
PAGE = "https://data.openei.org/submissions/5"
USER_AGENT = "planetary-datasets (urdb)"
FIRST_MONTH = "2026-12-01"
LICENSE = (
    "Open Energy Data Initiative (OEDI) page for the URDB: 'Content is available under "
    "Creative Commons Attribution 4.0 unless otherwise noted.' (the dataset's own License "
    "field is blank; openei.org's footer says Creative Commons Zero). Treated as CC BY 4.0: "
    "attribute NREL / National Laboratory of the Rockies and OpenEI."
)
CITATION = (
    "Utility Rate Database (URDB), National Laboratory of the Rockies (formerly NREL) / "
    "OpenEI, https://data.openei.org/submissions/5"
)
STR_WIDTH = 160

STRINGS = {
    "label": "URDB rate id",
    "utility": "utility name",
    "rate_name": "rate name",
    "sector": "customer sector",
    "service_type": "service type",
    "source": "source reference URL",
    "source_parent": "source parent URL",
    "voltage_category": "voltage category",
    "phase_wiring": "phase wiring",
    "fixed_charge_units": "fixed charge units",
    "min_charge_units": "minimum charge units",
    "demand_units": "demand units",
    "flat_demand_units": "flat demand units",
    "demand_rate_units": "demand rate units",
    "supersedes": "id of the rate this supersedes",
}
_JSON_SRC = {
    "energy_rate_structure": "energyRateStrux",
    "demand_rate_structure": "demandRateStrux",
    "flat_demand_structure": "flatDemandStrux",
    "coincident_rate_structure": "coincidentRateStrux",
    "energy_comments": "energyComments",
    "demand_comments": "demandComments",
    "basic_comments": "basicComments",
    "description": "description",
    "dg_rules": "dgRules",
}
_STR_SRC = {
    "utility": "utilityName", "rate_name": "rateName", "service_type": "serviceType",
    "source": "sourceReference", "source_parent": "sourceParent",
    "voltage_category": "voltageCategory", "phase_wiring": "phaseWiring",
    "fixed_charge_units": "fixedChargeUnits", "min_charge_units": "minChargeUnits",
    "demand_units": "demandUnits", "flat_demand_units": "flatDemandUnits",
    "demand_rate_units": "demandRateUnits", "sector": "sector", "supersedes": "supercedes",
}  # fmt: skip
_NUM_SRC = {
    "fixed_charge_first_meter": "fixedChargeFirstMeter",
    "fixed_charge_ea_addl": "fixedChargeEaAddl",
    "min_charge": "minCharge",
    "demand_min": "demandMin",
    "demand_max": "demandMax",
    "service_min": "serviceMin",
    "service_max": "serviceMax",
    "energy_min": "energyMin",
    "energy_max": "energyMax",
    "demand_ratchet_percentage": "demandRatchetPercentage",
}
_DATES = {"effective_date": "effectiveDate", "end_date": "endDate"}
_SCHEDULES = {
    "energy_weekday_schedule": "energyWeekdaySched",
    "energy_weekend_schedule": "energyWeekendSched",
    "demand_weekday_schedule": "demandWeekdaySched",
    "demand_weekend_schedule": "demandWeekendSched",
}


def _date(value) -> np.datetime64:
    """A URDB ``{"$date": ...}`` (or plain string) as datetime64, NaT if absent."""
    if isinstance(value, dict):
        value = value.get("$date")
    try:
        if isinstance(value, dict):
            value = pd.Timestamp(int(value["$numberLong"]), unit="ms", tz="UTC")
        if not value:
            return np.datetime64("NaT", "ns")
        stamp = pd.Timestamp(value)
        if stamp.tzinfo is not None:
            stamp = stamp.tz_convert("UTC").tz_localize(None)
        return stamp.to_datetime64().astype("datetime64[ns]")
    except (ValueError, OverflowError, TypeError):
        return np.datetime64("NaT", "ns")


def _number(value) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return float("nan")


def _schedule(value) -> np.ndarray:
    """A 12 x 24 period-index grid as int8, -1 where missing or malformed."""
    out = np.full((12, 24), -1, dtype="int8")
    try:
        grid = np.asarray(value, dtype="int16")
    except (TypeError, ValueError):
        return out
    if grid.shape == (12, 24):
        out[:] = grid
    return out


def to_dataset(records: list[dict], snapshot: pd.Timestamp, last_modified: str = "") -> xr.Dataset:
    """Approved URDB records -> snapshot dataset on ``time`` (the snapshot month, repeated)."""
    rows = [r for r in records if r.get("approved")]
    rows.sort(key=lambda r: r["_id"]["$oid"] if isinstance(r["_id"], dict) else str(r["_id"]))
    n = len(rows)
    data: dict = {}
    data["label"] = (
        "time",
        np.array(
            [r["_id"]["$oid"] if isinstance(r["_id"], dict) else str(r["_id"]) for r in rows],
            dtype=object,
        ),
    )
    data["eia_id"] = ("time", np.array([int(r.get("eiaId") or -1) for r in rows], dtype="int32"))
    for out, src in _STR_SRC.items():
        data[out] = ("time", np.array([str(r.get(src) or "") for r in rows], dtype=object))
    for out, src in _JSON_SRC.items():
        values = [r.get(src) for r in rows]
        data[out] = (
            "time",
            np.array(
                ["" if v in (None, "") else json.dumps(v, separators=(",", ":")) for v in values],
                dtype=object,
            ),
        )
    for out, src in _NUM_SRC.items():
        data[out] = ("time", np.array([_number(r.get(src)) for r in rows], dtype="float64"))
    for out, src in _DATES.items():
        data[out] = ("time", np.array([_date(r.get(src)) for r in rows], dtype="datetime64[ns]"))
    data["latest_update"] = (
        "time",
        np.array(
            [
                max((_date(v.get("date")) for v in r.get("revisions") or []), default=_date(None))
                for r in rows
            ],
            dtype="datetime64[ns]",
        ),
    )
    data["is_default"] = (
        "time",
        np.array([int(bool(r.get("is_default"))) for r in rows], dtype="int8"),
    )
    for out, src in _SCHEDULES.items():
        grid = (
            np.stack([_schedule(r.get(src)) for r in rows]) if n else np.zeros((0, 12, 24), "int8")
        )
        data[out] = (("time", "month", "hour"), grid)
    months = np.full((n, 12), -1, dtype="int8")
    for i, r in enumerate(rows):
        value = r.get("flatDemandMonths")
        if isinstance(value, list) and len(value) == 12:
            months[i] = [int(x) if x is not None else -1 for x in value]
    data["flat_demand_months"] = (("time", "month"), months)
    coords = {
        "time": np.full(n, snapshot.to_datetime64(), dtype="datetime64[ns]"),
        "month": np.arange(1, 13, dtype="int8"),
        "hour": np.arange(24, dtype="int8"),
    }
    ds = xr.Dataset(data, coords=coords)
    for name, long_name in STRINGS.items():
        if name in ds:
            ds[name].attrs = {"long_name": long_name}
    for name in _SCHEDULES:
        ds[name].attrs = {"long_name": name.replace("_", " "), "no_schedule_value": -1,
                          "note": "index into the matching rate structure's periods"}  # fmt: skip
    ds["time"].attrs = {"long_name": "snapshot month"}
    ds.attrs = {
        "title": "OpenEI Utility Rate Database (URDB) approved US rates",
        "source": "OpenEI / NREL (National Laboratory of the Rockies) Utility Rate Database",
        "source_url": URL,
        "dataset_page": PAGE,
        "license": LICENSE,
        "citation": CITATION,
        "attribution": "National Laboratory of the Rockies (NREL) and OpenEI, Utility Rate Database",
        "snapshot_date": pd.Timestamp.now("UTC").strftime("%Y-%m-%d"),
        "source_last_modified": last_modified,
        "note": "time is the snapshot month, repeated per rate; one snapshot per month at most",
    }
    return ds


class URDBProvider(PointObservationProvider):
    """One partition per snapshot month; only the current month can be fetched."""

    name = "urdb"
    append_dim = "time"
    store_prefix = "bkr/obs/energy/urdb.icechunk"
    partition_freq = "MS"
    # Variable-length JSON strings: the fixed-width cast used elsewhere would truncate them.

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the bulk JSON; ``[]`` unless ``it`` is the current month."""
        start, _ = self.partition_bounds(it)
        if start != pd.Timestamp.now("UTC").tz_localize(None).normalize().replace(day=1):
            logger.info(f"URDB only serves its current state; {start:%Y-%m} is not current")
            return []
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("urdb")
        dest = dest_dir / "usurdb.json.gz"
        with requests.get(
            URL, headers={"User-Agent": USER_AGENT}, stream=True, timeout=(30, 600)
        ) as r:
            r.raise_for_status()
            (dest_dir / "last_modified.txt").write_text(r.headers.get("Last-Modified", ""))
            with open(dest, "wb") as fh:
                for block in r.iter_content(1 << 20):
                    fh.write(block)
        return [str(dest)]

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Read the bulk JSON into the snapshot dataset."""
        start, end = self.partition_bounds(it)
        path = pathlib.Path(input_files[0])
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            records = json.load(fh)
        lm = path.with_name("last_modified.txt")
        ds = to_dataset(records, start, lm.read_text() if lm.exists() else "")
        return clip_to_window(ds, start, end)

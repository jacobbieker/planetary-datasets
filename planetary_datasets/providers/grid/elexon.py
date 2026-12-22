"""Elexon Insights Solution (BMRS): GB demand outturn, generation by fuel, wind curtailment.

Half-hourly Great Britain series from the public Insights API (no key), from 2016-01:

* ``indo`` / ``itsdo``: initial national / transmission system demand outturn (MW),
* ``fuelhh_<fuel>``: half-hourly generation by fuel type (MW), where the ``INT*`` fuels are
  the interconnector flows (positive = import into GB),
* ``wind_curtailment_mwh``: energy of accepted *bids* (turn-down instructions) on BM units
  Elexon's reference data tags ``WIND`` (BOAV), i.e. wind curtailed for balancing, positive.

Store layout: ``time`` (start of the half hour, UTC), taken from the API ``startTime``. A
partition is one calendar month. The API limits a settlement-date window to 7 days, so a month
is fetched in 7-day windows, one BOAV request per day, a request every ``REQUEST_GAP`` seconds.
The wind BM-unit set is the *current* reference list, so units retired earlier are missed.
The store is append-only and keeps what was published when the month was ingested.

Licence: Elexon BMRS open data licence; attribution "Contains BMRS data (c) Elexon Limited
copyright and database right [year]".

Environment: none.
"""

from __future__ import annotations

import pathlib
import time as _time

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider

BASE_URL = "https://data.elexon.co.uk/bmrs/api/v1"
SOURCE_URL = "https://bmrs.elexon.co.uk/"
LICENSE_URL = "https://www.elexon.co.uk/bsc/data/balancing-mechanism-reporting-agent/copyright-licence-bmrs-data/"
LICENSE_TEXT = (
    "Elexon Limited hereby grants You a worldwide, royalty-free, perpetual, non-exclusive "
    "licence to Use the BMRS Data subject to the conditions below. Attributions: When You Use "
    "BMRS Data, You must always use the following attribution statement to acknowledge the "
    "source of the information: Contains BMRS data (c) Elexon Limited copyright and database "
    "right [year]. Where possible You must also contain a link to this licence. You are free "
    "to: copy, publish, distribute and transmit the BMRS Data; adapt the BMRS Data; exploit the "
    "BMRS Data, including commercially, or by including it in your own product or application. "
    "You must, where you do any of the above: acknowledge the source of the BMRS Data by "
    "including any attribution statement stated above and, where possible, provide a link to "
    "this licence; ensure that You do not use the BMRS Data in a way that suggests any "
    "official status or that Elexon endorses you or your use of the BMRS Data; ensure that You "
    "do not mislead others or misrepresent the BMRS Data or its source."
)
ATTRIBUTION = "Contains BMRS data © Elexon Limited copyright and database right {year}."
USER_AGENT = "planetary-datasets (elexon-bmrs)"
FIRST_MONTH = "2016-01-01"
REQUEST_GAP = 0.4
WINDOW_DAYS = 7
#: Share of a month's half hours FUELHH must cover (and 90% of its last day) to be written.
MIN_COVERAGE = 0.99

#: Fixed fuel axis; one that appears later is dropped with a warning (widen and restart).
FUELS = (
    "BIOMASS", "CCGT", "COAL", "INTELEC", "INTEW", "INTFR", "INTGRNL", "INTIFA2", "INTIRL",
    "INTNED", "INTNEM", "INTNSL", "INTVKL", "NPSHYD", "NUCLEAR", "OCGT", "OIL", "OTHER",
    "PS", "WIND",
)  # fmt: skip


class IncompleteMonthError(RuntimeError):
    """FUELHH covers too little of the month (still being published)."""


def get_json(path: str, params: dict, retries: int = 4, timeout: float = 120.0):
    """GET ``BASE_URL + path`` as JSON, politely: retry 429/5xx with back-off."""
    import requests

    last: Exception | None = None
    for attempt in range(1, retries + 1):
        _time.sleep(REQUEST_GAP)
        try:
            response = requests.get(
                BASE_URL + path,
                params={**params, "format": "json"},
                timeout=timeout,
                headers={"User-Agent": USER_AGENT},
            )
            if response.status_code in (429, 500, 502, 503, 504):
                _time.sleep(10 * attempt)
                last = RuntimeError(f"HTTP {response.status_code}")
                continue
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            last = exc
            _time.sleep(5 * attempt)
    raise RuntimeError(f"{retries} attempts failed for {path} {params}: {last}")


def windows(start: pd.Timestamp, end: pd.Timestamp, days: int = WINDOW_DAYS):
    """Inclusive ``(from, to)`` date windows of at most ``days`` days covering ``[start, end)``."""
    day = start.normalize()
    while day < end:
        last = min(day + pd.Timedelta(days - 1, "D"), end.normalize() - pd.Timedelta(1, "D"))
        yield day, last
        day = last + pd.Timedelta(1, "D")


def fetch_range(path: str, start: pd.Timestamp, end: pd.Timestamp) -> list[dict]:
    """All rows of a settlement-date endpoint over ``[start, end)`` in 7-day windows."""
    rows: list[dict] = []
    for lo, hi in windows(start, end):
        payload = get_json(
            path,
            {"settlementDateFrom": f"{lo:%Y-%m-%d}", "settlementDateTo": f"{hi:%Y-%m-%d}"},
        )
        rows += payload["data"] if isinstance(payload, dict) else payload
    return rows


def wind_units(rows: list[dict]) -> frozenset[str]:
    """Elexon BM unit ids the reference data tags as wind."""
    return frozenset(r["elexonBmUnit"] for r in rows if r.get("fuelType") == "WIND")


def wind_curtailment(rows: list[dict], units: frozenset[str]) -> pd.Series:
    """Accepted bid energy of wind units per half hour (UTC start), MWh, positive."""
    kept = [r for r in rows if r["bmUnit"] in units and r.get("totalVolumeAccepted") is not None]
    if not kept:
        return pd.Series(dtype="float64")
    df = pd.DataFrame(kept)
    df["time"] = pd.to_datetime(df["startTime"], utc=True).dt.tz_localize(None)
    return -df.groupby("time")["totalVolumeAccepted"].sum()


def to_dataset(
    start: pd.Timestamp,
    end: pd.Timestamp,
    demand: list[dict],
    fuelhh: list[dict],
    curtailment: pd.Series,
) -> xr.Dataset:
    """Assemble the half-hourly axis ``[start, end)`` UTC from the three raw sources."""
    times = pd.date_range(start, end, freq="30min", inclusive="left")

    def index_of(stamps) -> np.ndarray:
        t = pd.DatetimeIndex(pd.to_datetime(stamps, utc=True)).tz_localize(None)
        return np.asarray((t - start) // pd.Timedelta(30, "min"))

    def put(array, idx, values):
        ok = (idx >= 0) & (idx < len(times))
        array[idx[ok]] = np.asarray(values, dtype="float32")[ok]

    data = {}
    dem = pd.DataFrame(demand)
    for name, column in (
        ("indo", "initialDemandOutturn"),
        ("itsdo", "initialTransmissionSystemDemandOutturn"),
    ):
        array = np.full(len(times), np.nan, dtype="float32")
        if len(dem) and column in dem:
            put(array, index_of(dem["startTime"]), dem[column].astype(float))
        label = "national" if name == "indo" else "transmission system"
        data[name] = (
            ("time",),
            array,
            {"units": "MW", "long_name": f"Initial {label} demand outturn"},
        )

    fuel = np.full((len(times), len(FUELS)), np.nan, dtype="float32")
    fdf = pd.DataFrame(fuelhh)
    if len(fdf):
        unknown = sorted(set(fdf["fuelType"]) - set(FUELS))
        if unknown:
            logger.warning(f"elexon: dropping fuel type(s) outside the fixed axis: {unknown}")
        fdf = fdf[fdf["fuelType"].isin(FUELS)].drop_duplicates(
            ["startTime", "fuelType"], keep="last"
        )
        ti = index_of(fdf["startTime"])
        fi = fdf["fuelType"].map({f: i for i, f in enumerate(FUELS)}).to_numpy()
        ok = (ti >= 0) & (ti < len(times))
        fuel[ti[ok], fi[ok]] = fdf["generation"].to_numpy(dtype="float32")[ok]
    data["fuelhh"] = (
        ("time", "fuel"),
        fuel,
        {
            "units": "MW",
            "long_name": "Half-hourly generation by fuel type (INT*: interconnector flow, import positive)",
        },
    )

    curt = np.full(len(times), np.nan, dtype="float32")
    if len(curtailment):
        put(curt, index_of(curtailment.index), curtailment.to_numpy())
    data["wind_curtailment_mwh"] = (
        ("time",),
        curt,
        {
            "units": "MWh",
            "long_name": "Accepted bid energy on WIND-tagged BM units (BOAV), positive",
        },
    )
    return xr.Dataset(
        data,
        coords={
            "time": times.to_numpy(dtype="datetime64[ns]"),
            "fuel": np.array(FUELS, dtype="<U8"),
        },
        attrs={
            "title": "Elexon Insights Solution (BMRS): GB demand outturn, generation by fuel, wind curtailment",
            "source": "Elexon Limited, Balancing Mechanism Reporting Service (Insights Solution API)",
            "source_url": SOURCE_URL,
            "license": LICENSE_TEXT,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION.format(year=pd.Timestamp.now().year),
            "citation": ATTRIBUTION.format(year=pd.Timestamp.now().year),
            "time_convention": "start of the half hour, UTC",
            "curtailment_caveat": "wind BM units come from the current Elexon BM unit reference list",
            "revisions": "past values may be revised; this store keeps the values as first ingested",
        },
    )


class ElexonProvider(BaseProvider):
    """Elexon BMRS half-hourly GB series, one partition per calendar month."""

    name = "grid-elexon"
    store_prefix = "bkr/obs/grid/elexon.icechunk"
    append_dim = "time"
    alignment_coords = ("fuel",)
    partition_freq = "MS"

    @staticmethod
    def window(it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The month ``it`` falls in, as ``[start, end)``."""
        t = pd.Timestamp(it)
        start = (t.tz_localize(None) if t.tzinfo else t).normalize().replace(day=1)
        return start, start + pd.offsets.MonthBegin(1)

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the month's raw JSON into ``temp_dir``; [] before the API's history."""
        import json

        start, end = self.window(it)
        if end <= pd.Timestamp(FIRST_MONTH):
            return []
        lo, hi = start - pd.Timedelta(1, "D"), end + pd.Timedelta(1, "D")
        parts = {
            "demand": fetch_range("/demand/outturn", lo, hi),
            "fuelhh": fetch_range("/datasets/FUELHH", lo, hi),
        }
        units = wind_units(get_json("/reference/bmunits/all", {}))
        boav: list[dict] = []
        days: list[str] = []
        for day in pd.date_range(lo, hi - pd.Timedelta(1, "D")):
            payload = get_json(
                f"/balancing/settlement/acceptance/volumes/all/bid/{day:%Y-%m-%d}", {}
            )
            if payload["data"]:
                days.append(f"{day:%Y-%m-%d}")
            boav += [r for r in payload["data"] if r["bmUnit"] in units]
        parts["boav"] = boav
        parts["boav_days"] = days
        path = pathlib.Path(temp_dir) / f"elexon_{start:%Y%m}.json"
        path.write_text(json.dumps(parts))
        return [str(path)]

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        """Assemble the month; raise if FUELHH covers under 99% of it or stops short of its end."""
        import json

        start, end = self.window(it)
        parts = json.loads(pathlib.Path(input_files[0]).read_text())
        units = frozenset(r["bmUnit"] for r in parts["boav"])
        ds = to_dataset(
            start, end, parts["demand"], parts["fuelhh"], wind_curtailment(parts["boav"], units)
        )
        # A day BOAV published acceptances for but none on wind units had no curtailment: 0, not NaN.
        local = pd.DatetimeIndex(ds["time"].values).tz_localize("UTC").tz_convert("Europe/London")
        published = np.isin(local.strftime("%Y-%m-%d"), parts.get("boav_days", []))
        curtail = ds["wind_curtailment_mwh"].values
        curtail[published & np.isnan(curtail)] = 0.0
        ds["wind_curtailment_mwh"].values[:] = curtail
        present = np.isfinite(ds["fuelhh"].values).any(axis=1)
        have = int(present.sum())
        # The API has a few missing half hours in many months; those stay NaN. A month still
        # being published fails the coverage or tail check instead.
        if have < MIN_COVERAGE * len(present) or present[-48:].mean() < 0.9:
            raise IncompleteMonthError(
                f"{self.name}: FUELHH covers {have} of {len(ds['time'])} half hours of {start:%Y-%m}"
            )
        return ds

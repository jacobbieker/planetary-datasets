"""EPA CAMPD hourly continuous emissions monitoring (CEMS), per unit.

One row per generating unit per operating hour along a ragged ``time`` dimension, in
``bkr/obs/emissions/campd_hourly.icechunk``: gross load, steam load, operating time, SO2, CO2
and NOx mass (and rates) and heat input, with ``facility_id`` (the ORIS plant code, equal to
the EIA plant id, so it joins to the ``eia860`` store for coordinates) and ``unit_id``.
One partition is one month.

Source: the Clean Air Markets Division API ``streaming-services/emissions/apportioned/hourly``
(``https://api.epa.gov/easey``), requested one state and month at a time as CSV. It needs a
free api.data.gov key in ``CAMPD_API_KEY`` (``credentials.campd_api_key``), sent as the
``x-api-key`` header. The endpoint, parameters and CSV column names follow the CAMD API
documentation; they could not be checked against the live service without a key, so the
column matching in :func:`normalise_columns` is deliberately tolerant. Times are the
reported date and hour in the unit's local standard time (hour 0-23), stored as written,
not UTC.

Licence: U.S. Government data (EPA), not covered by copyright; no licence line is shown on
the portal. https://www.epa.gov/web-policies-and-procedures/epa-disclaimers#copyright
"""

from __future__ import annotations

import io
import pathlib
import re
from typing import Callable, List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

BASE_URL = "https://api.epa.gov/easey/streaming-services/emissions/apportioned/hourly"
USER_AGENT = "planetary-datasets (campd)"
FIRST_MONTH = "1995-01-01"
STATES = (
    "AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV "
    "NH NJ NM NY NC ND OH OK OR PA PR RI SC SD TN TX UT VT VA WA WV WI WY"
).split()
LICENSE = (
    "U.S. Environmental Protection Agency, Clean Air Markets Division data. U.S. Government "
    "work, not subject to copyright (https://www.epa.gov/web-policies-and-procedures/"
    "epa-disclaimers#copyright); no licence line is published on https://campd.epa.gov."
)
ATTRIBUTION = "U.S. EPA Clean Air Markets Division, Clean Air Markets Program Data (CAMPD)"

#: Normalised upstream header -> (store name, units, long name). Numeric columns.
NUMERIC = {
    "op_time": ("op_time", "1", "fraction of the hour the unit operated"),
    "gross_load": ("gross_load_mw", "MW", "gross load"),
    "steam_load": ("steam_load_klb_hr", "1000 lb/hr", "steam load"),
    "so2_mass": ("so2_mass_lbs", "lb", "SO2 mass"),
    "so2_rate": ("so2_rate_lbs_mmbtu", "lb/mmBtu", "SO2 emission rate"),
    "co2_mass": ("co2_mass_short_tons", "short ton", "CO2 mass"),
    "co2_rate": ("co2_rate_tons_mmbtu", "short ton/mmBtu", "CO2 emission rate"),
    "nox_mass": ("nox_mass_lbs", "lb", "NOx mass"),
    "nox_rate": ("nox_rate_lbs_mmbtu", "lb/mmBtu", "NOx emission rate"),
    "heat_input": ("heat_input_mmbtu", "mmBtu", "heat input"),
}
TEXT = {
    "state": "state",
    "facility_name": "facility_name",
    "facility_id": "facility_id",
    "unit_id": "unit_id",
    "primary_fuel_info": "primary_fuel",
    "unit_type_info": "unit_type",
}


def normalise_columns(columns) -> dict[str, str]:
    """Map raw CSV headers to snake_case names without unit suffixes.

    ``"Gross Load (MW)"`` and ``"grossLoad"`` both become ``gross_load``; ``"SO2 Mass
    (lbs)"`` becomes ``so2_mass``. Returns raw header -> normalised name.
    """
    out = {}
    for raw in columns:
        text = re.sub(r"\(.*?\)", "", str(raw))
        text = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", text.strip())
        out[raw] = re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")
    return out


def parse_hourly(csv_text: str) -> pd.DataFrame:
    """One state-month CSV -> tidy table with a ``time`` column (date + hour, local standard)."""
    raw = pd.read_csv(io.StringIO(csv_text), dtype=str)
    raw = raw.rename(columns=normalise_columns(raw.columns))
    raw = raw.rename(columns={"operating_time": "op_time"})
    if not {"date", "hour"} <= set(raw.columns):
        raise ValueError(f"CAMPD hourly CSV lacks date/hour columns: {list(raw.columns)}")
    out = pd.DataFrame(
        {
            "time": pd.to_datetime(raw["date"], errors="coerce")
            + pd.to_timedelta(pd.to_numeric(raw["hour"], errors="coerce"), unit="h")
        }
    )
    for key, name in TEXT.items():
        out[name] = raw[key].fillna("") if key in raw else ""
    for key, (name, _, _) in NUMERIC.items():
        out[name] = pd.to_numeric(raw[key], errors="coerce") if key in raw else np.nan
    return out[out["time"].notna()].reset_index(drop=True)


def to_dataset(table: pd.DataFrame) -> xr.Dataset:
    """Hourly table -> dataset on ``time``, oldest first."""
    table = table.sort_values(["time", "facility_id", "unit_id"], kind="stable")
    data = {name: ("time", table[name].astype(str).to_numpy(object)) for name in TEXT.values()}
    for name, _, _ in NUMERIC.values():
        data[name] = ("time", table[name].to_numpy("float32"))
    ds = xr.Dataset(data, coords={"time": table["time"].to_numpy("datetime64[ns]")})
    for name, units, long_name in NUMERIC.values():
        ds[name].attrs = {"units": units, "long_name": long_name}
    ds["facility_id"].attrs = {"long_name": "ORIS facility code (EIA plant id)"}
    ds["time"].attrs = {"long_name": "operating hour start, local standard time, not UTC"}
    ds.attrs = {
        "title": "EPA CAMPD hourly unit emissions and load (CEMS)",
        "source": "U.S. EPA Clean Air Markets Division API, apportioned hourly emissions",
        "source_url": "https://campd.epa.gov",
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "citation": "U.S. EPA, Clean Air Markets Program Data (CAMPD), https://campd.epa.gov",
        "time_note": "local standard time of the unit, as reported",
    }
    return widen_string_vars(ds, 64)


class CAMPDHourlyProvider(PointObservationProvider):
    """CAMPD hourly emissions, one partition per calendar month."""

    name = "campd_hourly"
    append_dim = "time"
    store_prefix = "bkr/obs/emissions/campd_hourly.icechunk"
    partition_freq = "MS"

    #: Replaced in tests; ``get(url, params=, headers=, timeout=)`` -> response.
    http_get: Callable = staticmethod(requests.get)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the month, one CSV per state; ``[]`` when none has rows.

        Raises:
            MissingCredential: ``CAMPD_API_KEY`` is not set.
        """
        (key,) = self.config.credentials.require("campd_api_key")
        start, end = self.partition_bounds(it)
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("campd")
        files = []
        for state in STATES:
            response = self.http_get(
                BASE_URL,
                params={
                    "beginDate": f"{start:%Y-%m-%d}",
                    "endDate": f"{end - pd.Timedelta(days=1):%Y-%m-%d}",
                    "stateCode": state,
                },
                headers={"x-api-key": key, "Accept": "text/csv", "User-Agent": USER_AGENT},
                timeout=600,
            )
            if response.status_code in (204, 404) or not response.text.strip():
                continue
            response.raise_for_status()
            path = dest_dir / f"campd_{start:%Y%m}_{state}.csv"
            path.write_text(response.text)
            files.append(str(path))
        if not files:
            logger.info(f"CAMPD returned no hourly rows for {start:%Y-%m}")
        return files

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Parse the state CSVs and keep the rows inside the month."""
        start, end = self.partition_bounds(it)
        table = pd.concat(
            [parse_hourly(pathlib.Path(f).read_text()) for f in input_files], ignore_index=True
        )
        return clip_to_window(to_dataset(table), start, end)

"""Offline tests for the CAMPD hourly provider (no key, no network)."""

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.config import MissingCredential
from planetary_datasets.providers.energy import campd

CSV = (
    "State,Facility Name,Facility ID,Unit ID,Associated Stacks,Date,Hour,Operating Time,"
    "Gross Load (MW),Steam Load (1000 lb/hr),SO2 Mass (lbs),SO2 Rate (lbs/mmBtu),"
    "CO2 Mass (short tons),CO2 Rate (short tons/mmBtu),NOx Mass (lbs),NOx Rate (lbs/mmBtu),"
    "Heat Input (mmBtu),Primary Fuel Info,Unit Type Info\n"
    "TX,Big Plant,3,1,CS001,2024-03-01,0,1,500.5,,10.2,0.05,300.1,0.06,20.5,0.1,4000,Coal,Coal-fired\n"
    "TX,Big Plant,3,1,CS001,2024-03-01,1,0.5,250,,5.1,0.05,150,0.06,10,0.1,2000,Coal,Coal-fired\n"
    "TX,Gas Plant,9,2,CS002,2024-03-01,0,0,,,,,,,,,,Natural Gas,Combined cycle\n"
)


def test_normalise_columns_handles_both_styles():
    out = campd.normalise_columns(["Gross Load (MW)", "grossLoad", "SO2 Mass (lbs)", "so2Mass"])
    assert list(out.values()) == ["gross_load", "gross_load", "so2_mass", "so2_mass"]


def test_parse_and_dataset():
    ds = campd.to_dataset(campd.parse_hourly(CSV))
    assert ds.sizes["time"] == 3
    assert ds["time"].values[2] == np.datetime64("2024-03-01T01:00")
    assert (
        ds["gross_load_mw"].values.tolist()[:1] == [500.5] or ds["gross_load_mw"].values[0] == 500.5
    )
    assert ds["facility_id"].values.tolist().count("3") == 2
    assert np.isnan(ds["so2_mass_lbs"].values).sum() == 1
    assert "not subject to copyright" in ds.attrs["license"]


def test_parse_requires_date_and_hour():
    with pytest.raises(ValueError):
        campd.parse_hourly("a,b\n1,2\n")


def test_fetch_needs_key(local_config, tmp_path):
    provider = campd.CAMPDHourlyProvider()
    object.__setattr__(provider.config.credentials, "campd_api_key", None)
    with pytest.raises(MissingCredential):
        provider.fetch(pd.Timestamp("2024-03-01"), temp_dir=tmp_path)


def test_fetch_and_roundtrip_with_fake_http(local_config, tmp_path, monkeypatch):
    provider = campd.CAMPDHourlyProvider()
    object.__setattr__(provider.config.credentials, "campd_api_key", "KEY")
    calls = []

    class Resp:
        def __init__(self, text, status=200):
            self.text, self.status_code = text, status

        def raise_for_status(self):
            pass

    def fake_get(url, params, headers, timeout):
        calls.append(
            (params["stateCode"], params["beginDate"], params["endDate"], headers["x-api-key"])
        )
        return Resp(CSV if params["stateCode"] == "TX" else "", 200)

    monkeypatch.setattr(provider, "http_get", fake_get)
    files = provider.fetch(pd.Timestamp("2024-03-01"), temp_dir=tmp_path)
    assert len(files) == 1 and ("TX", "2024-03-01", "2024-03-31", "KEY") in calls
    assert provider.run_partition(pd.Timestamp("2024-03-01"), check_present=False)
    assert provider.missing_timesteps([pd.Timestamp("2024-03-01"), pd.Timestamp("2024-04-01")]) == [
        pd.Timestamp("2024-04-01")
    ]

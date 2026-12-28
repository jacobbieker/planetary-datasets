"""Offline tests for the EAGLE-I county outage provider. Nothing here touches the network."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from helpers import read_store
from planetary_datasets.providers import grid_eagle_i as ei

MCC = "﻿County_FIPS,Customers\n1001,24619\n1003,195253\n37001,50000\n12345678901,5\n"
CSV = (
    "fips_code,county,state,customers_out,run_start_time\n"
    "01001,Autauga,Alabama,12,2015-01-01 00:00:00\n"
    "01003,Baldwin,Alabama,,2015-01-01 00:15:00\n"
    "01001,Autauga,Alabama,3,2015-01-01 01:00:00\n"
    "37001,Alamance,North Carolina,7,2014-12-31 23:45:00\n"
)


@pytest.fixture
def files(tmp_path):
    (tmp_path / "MCC.csv").write_text(MCC, encoding="utf-8")
    (tmp_path / "eaglei_outages_2015.csv").write_text(CSV)
    return tmp_path


def test_county_axis_drops_malformed_and_pads(files):
    mcc = ei.read_mcc(files / "MCC.csv")
    assert list(mcc.index) == ["01001", "01003", "37001"]
    assert ei.county_axis(mcc.index, extra=("02999",)) == ["01001", "01003", "02999", "37001"]


def test_dense_year_semantics(files):
    counties = ["01001", "01003", "37001"]
    data, total, stats = ei.dense_year(files / "eaglei_outages_2015.csv", 2015, counties)
    assert data.shape == (35040, 3)
    assert data[0, 0] == 12 and data[0, 1] == 0 and data[0, 2] == 0
    assert np.isnan(data[1, 1])  # empty count in the source stays unknown
    assert data[1, 0] == 0
    assert np.isnan(data[2]).all()  # nothing scraped at 00:30
    assert data[4, 0] == 3
    assert stats["outside_year"] == 1


def test_unknown_fips_refused(files):
    with pytest.raises(ValueError):
        ei.dense_year(files / "eaglei_outages_2015.csv", 2015, ["01001"])


def test_provider_writes_year(files, local_config, monkeypatch):
    prov = ei.EagleIOutagesProvider()
    monkeypatch.setattr(
        prov,
        "fetch",
        lambda it, temp_dir=None, **k: [
            str(files / "eaglei_outages_2015.csv"),
            str(files / "MCC.csv"),
        ],
    )
    assert prov.run_partition(pd.Timestamp("2015-01-01"))
    ds = read_store(prov)
    assert ds.sizes["time"] == 35040
    assert ds.sizes["county"] == len(ei.county_axis(["01001", "01003", "37001"]))
    assert set(ei.EXTRA_FIPS) <= set(ds.county.values)
    assert float(ds.customers_out.isel(time=0).sel(county="01001")) == 12
    assert float(ds.county_customers.sel(county="01003")) == 195253
    assert "CC BY 4.0" in ds.attrs["license"]
    assert not prov.run_partition(pd.Timestamp("2015-01-01"))


def test_2023_sum_column_and_2024_totals(tmp_path):
    (tmp_path / "a.csv").write_text(
        "fips_code,county,state,sum,run_start_time\n01001,A,Alabama,5,2023-01-01 00:00:00\n"
    )
    (tmp_path / "b.csv").write_text(
        "fips_code,county,state,customers_out,run_start_time,total_customers\n"
        "01001,A,Alabama,2,2024-01-01 00:15:00,29666\n"
    )
    data, total, _ = ei.dense_year(tmp_path / "a.csv", 2023, ["01001"])
    assert data[0, 0] == 5 and np.isnan(total).all()
    data, total, _ = ei.dense_year(tmp_path / "b.csv", 2024, ["01001"])
    assert data[1, 0] == 2 and total[1, 0] == 29666 and data[0, 0] != data[0, 0]

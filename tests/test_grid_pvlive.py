"""PV_Live: end-of-interval labelling, region axis, year window and opt-in attrs, offline."""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.grid.pvlive import (
    REGIONS,
    IncompleteYearError,
    PVLiveProvider,
    region_path,
    rows_to_frame,
)

META = ["gsp_id", "datetime_gmt", "generation_mw", "installedcapacity_mwp", "capacity_mwp"]


def payload(start, end, value=1.0):
    """Rows labelled with the END of each half hour between start and end (UTC)."""
    stamps = pd.date_range(pd.Timestamp(start) + pd.Timedelta(30, "min"), end, freq="30min")
    data = [[0, f"{t:%Y-%m-%dT%H:%M:%SZ}", value, 100.0, 90.0] for t in stamps]
    return {"meta": META, "data": data[::-1]}


def test_region_axis_and_paths():
    assert REGIONS[0] == "national" and len(set(REGIONS)) == len(REGIONS) == 349
    assert region_path("national") == "gsp/0"
    assert region_path("pes_10") == "pes/10" and region_path("gsp_351") == "gsp/351"


def test_end_of_interval_converted_to_start_and_missing_fields_nan():
    frame = rows_to_frame(payload("2020-01-01", "2020-01-01 01:00"))
    assert list(frame["time"]) == [
        pd.Timestamp("2020-01-01 00:00"),
        pd.Timestamp("2020-01-01 00:30"),
    ] or sorted(frame["time"]) == [
        pd.Timestamp("2020-01-01 00:00"),
        pd.Timestamp("2020-01-01 00:30"),
    ]
    assert frame["lcl_mw"].isna().all() and (frame["installed_capacity_mwp"] == 100).all()


def test_window_year_and_manual_span():
    provider = PVLiveProvider()
    assert provider.window(pd.Timestamp("2020-05-05")) == (
        pd.Timestamp("2020-01-01"),
        pd.Timestamp("2021-01-01"),
    )
    provider.span_months = 1
    assert provider.window(pd.Timestamp("2026-12-01")) == (
        pd.Timestamp("2026-12-01"),
        pd.Timestamp("2027-01-01"),
    )


def write_inputs(tmp_path, start, end, names_ok=True):
    paths = []
    for region, value in (("national", 5.0), ("gsp_1", 2.0)):
        p = tmp_path / f"{region}.json"
        p.write_text(json.dumps(payload(start, end, value)))
        paths.append(str(p))
    for kind, data in (
        ("gsp_list", [[0, "NATIONAL", 0], [1, "ABHA1", 22]]),
        ("pes_list", [[10, "_A", "UKPN (East)"]]),
    ):
        p = tmp_path / f"{kind}.json"
        p.write_text(json.dumps({"meta": [], "data": data}))
        paths.append(str(p))
    return paths


def test_process_year_places_regions_and_carries_opt_in_attrs(tmp_path):
    provider = PVLiveProvider()
    ds = provider.process(
        write_inputs(tmp_path, "2021-01-01", "2022-01-01"), pd.Timestamp("2021-01-01")
    )
    assert ds.sizes["time"] == 365 * 48 and ds.sizes["region"] == len(REGIONS)
    assert (ds["generation_mw"].sel(region="national") == 5).all()
    assert (ds["generation_mw"].sel(region="gsp_1") == 2).all()
    assert ds["generation_mw"].sel(region="gsp_2").isnull().all()
    assert ds["region_name"].sel(region="gsp_1") == "ABHA1"
    assert ds["region_name"].sel(region="pes_10") == "UKPN (East)"
    assert ds.attrs["research_opt_in"] == "true" and "CC BY 4.0" in ds.attrs["license"]


def test_series_starting_mid_year_is_fine_but_gaps_raise(tmp_path):
    provider = PVLiveProvider()
    paths = write_inputs(tmp_path, "2013-06-01", "2014-01-01")
    assert np.isfinite(
        provider.process(paths, pd.Timestamp("2013-01-01"))["generation_mw"].values
    ).any()
    with pytest.raises(IncompleteYearError):
        provider.process(
            write_inputs(tmp_path, "2021-01-01", "2021-12-01"), pd.Timestamp("2021-01-01")
        )


def test_open_year_not_fetched(tmp_path):
    provider = PVLiveProvider()
    assert (
        provider.fetch(pd.Timestamp.now().normalize().replace(month=1, day=1), temp_dir=tmp_path)
        == []
    )

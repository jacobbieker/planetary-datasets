"""PV_Live capacity releases: index parsing, header normalisation, group layout, offline."""

from __future__ import annotations

import gzip
import json

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.grid import pvlive_capacity as cap


def gz(text: str) -> bytes:
    return gzip.compress(text.encode())


GSP = gz("GSPs,dc_capacity_MWp,system_count,sm_count\nAAA,10.5,100,1\nB|C,2.0,10,0\n")
GSP_MONTH = gz(
    "GSPs,install_month,dc_capacity_mwp,system_count,sm_count,cumul_capacity_mwp\n"
    "AAA,2020-01-01,1.0,5,0,1.0\nAAA,2020-02-01,2.0,6,1,3.0\nB|C,2020-02-01,0.5,1,0,0.5\n"
)
GSP_SIZE = gz(
    "GSPs,system_size,install_month,dc_capacity_mwp,system_count,cumul_capacity_mwp\n"
    "AAA,0 to ≤ 4 kWp,2020-01-01,1.0,5,1.0\nAAA,unknown,2020-02-01,2.0,6,3.0\n"
)
LLSOA = gz("lsoa11cd,dc_capacity_MWp,system_count\nE01,0.5,3\nE02,0.1,1\n")
LLSOA_MONTH = gz(
    "llsoa,install_month,dc_capacity_mwp,system_count,sm_count,cumul_capacity_mwp\n"
    "E01,2020-01-01,0.5,3,0,0.5\nE03,2020-03-01,0.2,1,0,0.2\n"
)


def test_size_table_with_swapped_header_is_repaired():
    swapped = gz(
        "GSPs,install_month,system_size,dc_capacity_MWp,system_count,cumul_capacity_MWp\n"
        "AAA,0 to ≤ 4 kWp,2020-01-01,1.0,5.0,1.0\n"
    )
    df = cap.read_csv(swapped)
    assert (
        df["install_month"].iloc[0] == "2020-01-01" and df["system_size"].iloc[0] == "0 to ≤ 4 kWp"
    )
    assert df["dc_capacity_mwp"].iloc[0] == 1.0


def test_index_must_be_json_with_release_keys():
    with pytest.raises(ValueError):
        cap.parse_index("<html>not json</html>")
    with pytest.raises(ValueError):
        cap.parse_index(json.dumps({"other": {}}))


def test_duplicate_rows_refused():
    dup = gz(
        "GSPs,install_month,dc_capacity_mwp,system_count,sm_count,cumul_capacity_mwp\n"
        "AAA,2020-01-01,1.0,5,0,1.0\nAAA,2020-01-01,2.0,6,0,3.0\n"
    )
    tables = {"gsp": cap.read_csv(GSP), "gsp_month": cap.read_csv(dup)}
    with pytest.raises(ValueError, match="duplicate"):
        cap.build_gsp(tables, pd.Timestamp("2026-11-06"), None)


def test_llsoa_store_round_trip(local_config, monkeypatch):
    names = {
        "a_capacity_by_llsoa.csv.gz": LLSOA,
        "a_capacity_by_llsoa_and_month.csv.gz": LLSOA_MONTH,
    }
    index = json.dumps({"20261106": {n: f"mem://{n}" for n in names}}).encode()
    monkeypatch.setattr(
        cap,
        "get_bytes",
        lambda url, timeout=0: index if url == cap.INDEX_URL else names[url.removeprefix("mem://")],
    )
    provider = cap.PVLiveCapacityProvider(level="llsoa")
    assert provider.run_partition(pd.Timestamp("2026-11-06")) is True
    assert provider.run_partition(pd.Timestamp("2026-11-06")) is False
    session = provider.get_icechunk_repo().readonly_session("main")
    ds = xr.open_zarr(session.store, group="release_20261106/llsoa", consolidated=False)
    assert list(ds["llsoa"].values) == ["E01", "E02", "E03"]
    assert float(ds["dc_capacity_mwp_month"].sel(llsoa="E03").values[0, -1]) == pytest.approx(0.2)
    assert float(ds["dc_capacity_mwp_total"].sel(llsoa="E01").values[0]) == pytest.approx(0.5)


def test_blank_size_class_is_unknown():
    blank = gz(
        "GSPs,system_size,install_month,dc_capacity_mwp,system_count,cumul_capacity_mwp\n"
        "AAA,,2020-01-01,1.0,,nan\nAAA,0 to ≤ 4 kWp,2020-01-01,1.0,2,1.0\n"
    )
    df = cap.read_csv(blank)
    assert sorted(df["system_size"]) == ["0 to ≤ 4 kWp", "unknown"]


def test_rows_without_a_key_are_dropped():
    df = cap.read_csv(gz("lsoa11cd,dc_capacity_MWp,system_count\nE01,0.5,3\n,0.1,1\n"))
    assert list(df["llsoa"]) == ["E01"]


def test_index_parsed_from_page_and_sitelist_ignored():
    files = {
        "20260209T1_capacity_by_20260209_GSP.csv.gz": "u1",
        "20251204_old_capacity_by_20251204_GSP.csv.gz": "u0",
        "x_capacity_by_llsoa.csv.gz": "u2",
        "x_neso_partially_aggregated_sitelist_by_20260209_GSP_25MWp_threshold.csv.gz": "u3",
    }
    page = json.dumps({"20261106": files, "other": {}})
    index = cap.parse_index(page)
    assert list(index) == ["20261106"]
    tables = cap.classify(index["20261106"])
    assert set(tables) == {"gsp", "llsoa"}
    assert tables["gsp"]["geometry"] == "20260209" and tables["gsp"]["url"] == "u1"


def test_gsp_group_dense_arrays_and_header_normalisation():
    tables = {
        "gsp": cap.read_csv(GSP),
        "gsp_month": cap.read_csv(GSP_MONTH),
        "gsp_month_size": cap.read_csv(GSP_SIZE),
    }
    ds = cap.build_gsp(tables, pd.Timestamp("2026-11-06"), "20260209")
    assert list(ds["gsp"].values) == ["AAA", "B|C"]
    assert list(ds["month"].values.astype("datetime64[M]").astype(str)) == ["2020-01", "2020-02"]
    assert ds["dc_capacity_mwp_total"].values.tolist() == [[10.5, 2.0]]
    assert ds["dc_capacity_mwp_month"].sel(gsp="B|C").values[0].tolist()[1] == 0.5
    assert np.isnan(ds["dc_capacity_mwp_month"].sel(gsp="B|C").values[0, 0])
    assert ds["system_count_month_size"].sizes == {
        "release": 1,
        "gsp": 2,
        "month": 2,
        "system_size": 2,
    }
    assert (
        ds["cumul_capacity_mwp_month_size"].sel(gsp="AAA", system_size="unknown").values[0, 1]
        == 3.0
    )
    assert ds.attrs["research_opt_in"] == "true" and "CC BY 4.0" in ds.attrs["license"]
    assert ds.attrs["gsp_geometry"] == "2026-02-09"


def test_llsoa_group_union_axis_and_old_release_without_months():
    tables = {"llsoa": cap.read_csv(LLSOA), "llsoa_month": cap.read_csv(LLSOA_MONTH)}
    ds = cap.build_llsoa(tables, pd.Timestamp("2026-11-06"))
    assert list(ds["llsoa"].values) == ["E01", "E02", "E03"]
    assert np.isnan(ds["dc_capacity_mwp_total"].values[0, 2])
    assert ds["dc_capacity_mwp_month"].sel(llsoa="E03").values[0, -1] == pytest.approx(0.2)
    old = cap.build_llsoa({"llsoa": cap.read_csv(LLSOA)}, pd.Timestamp("2022-07-13"))
    assert "month" not in old.coords and "sm_count_total" not in old


def test_group_name_and_store_roundtrip_per_release(local_config, monkeypatch):
    names = {
        "a_capacity_by_20260209_GSP.csv.gz": ("gsp", GSP),
        "a_capacity_by_20260209_GSP_and_month.csv.gz": ("gsp_month", GSP_MONTH),
        "a_capacity_by_20260209_GSP_and_month_and_system_size.csv.gz": ("gsp_month_size", GSP_SIZE),
    }
    payload = {name: f"mem://{name}" for name in names}
    monkeypatch.setattr(
        cap,
        "get_bytes",
        lambda url, timeout=0: (
            json.dumps({"20260506": payload, "20261106": payload}).encode()
            if url == cap.INDEX_URL
            else names[url.removeprefix("mem://")][1]
        ),
    )
    provider = cap.PVLiveCapacityProvider(level="gsp")
    for day in ("2026-05-06", "2026-11-06"):
        assert provider.run_partition(pd.Timestamp(day)) is True
    assert provider.run_partition(pd.Timestamp("2026-11-06")) is False
    assert provider.run_partition(pd.Timestamp("2026-08-03")) is False
    repo = provider.get_icechunk_repo()
    session = repo.readonly_session("main")
    for release in ("20260506", "20261106"):
        ds = xr.open_zarr(session.store, group=f"release_{release}/gsp", consolidated=False)
        assert ds["dc_capacity_mwp_total"].sizes == {"release": 1, "gsp": 2}
        assert ds["release"].values[0] == np.datetime64(
            f"{release[:4]}-{release[4:6]}-{release[6:]}"
        )
        assert float(ds["dc_capacity_mwp_total"].sel(gsp="AAA").values[0]) == 10.5


def test_bad_level_rejected():
    with pytest.raises(ValueError):
        cap.PVLiveCapacityProvider(level="gsp_month")

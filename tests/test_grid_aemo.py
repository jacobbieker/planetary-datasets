"""AEMO NEMWEB: archive file naming, CSV block parsing, and the dispatch, pre-dispatch and unit
datasets assembled from synthetic archives, offline."""

from __future__ import annotations

import json
import zipfile

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.grid import aemo
from planetary_datasets.providers.grid.aemo import (
    AemoDispatchProvider,
    AemoPredispatchProvider,
    AemoUnitsProvider,
    IncompleteMonthError,
)

START = pd.Timestamp("2024-02-01")
END = pd.Timestamp("2024-03-01")


def csv(table, header, rows):
    """An AEMO-style CSV: C line, I header, D rows, trailing C line."""
    lines = ["C,SETP.WORLD,DVD_X,AEMO,PUBLIC,2024/03/01,00:00:00,1,,1"]
    lines.append("I," + ",".join(["DISPATCH", table, "1", *header]))
    lines += ["D," + ",".join(["DISPATCH", table, "1", *map(str, r)]) for r in rows]
    lines.append("C,END OF REPORT,9")
    return "\n".join(lines) + "\n"


def make_zip(path, text):
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("data.CSV", text)
    return str(path)


def stamps():
    # interval-end market times of February 2024 (leap year)
    return pd.date_range(START + aemo.INTERVAL, END, freq="5min")


def fmt(t):
    return f"{t:%Y/%m/%d %H:%M:%S}"


def test_find_zips_both_layouts_and_not_prefix_matches():
    names = [
        "PUBLIC_DVD_DISPATCHPRICE_202402010000.zip",
        "PUBLIC_ARCHIVE#DISPATCHPRICE#FILE01#202402010000.zip",
        "PUBLIC_ARCHIVE#DISPATCHPRICE#FILE02#202402010000.zip",
        "PUBLIC_ARCHIVE#PREDISPATCHPRICE#ALL#FILE01#202402010000.zip",
        "PUBLIC_ARCHIVE#GENUNITS_UNIT#FILE01#202402010000.zip",
        "PUBLIC_DVD_DISPATCHPRICE_202401010000.zip",
    ]
    assert len(aemo.find_zips(names, "DISPATCHPRICE", START)) == 3
    assert aemo.find_zips(names, "PREDISPATCHPRICE", START) == [names[3]]
    assert aemo.find_zips(names, "GENUNITS", START) == []


def test_read_table_blocks_and_columns(tmp_path):
    text = csv(
        "PRICE", ["SETTLEMENTDATE", "REGIONID", "RRP"], [("2024/02/01 00:05:00", "NSW1", 1.5)]
    )
    text += "I,DISPATCH,PRICE,2,SETTLEMENTDATE,REGIONID,RRP,EEP\nD,DISPATCH,PRICE,2,2024/02/01 00:10:00,NSW1,2.5,0\n"
    df = aemo.read_table(
        [make_zip(tmp_path / "a.zip", text)], ["SETTLEMENTDATE", "REGIONID", "RRP"]
    )
    assert list(df["RRP"]) == ["1.5", "2.5"] and set(df.columns) == {
        "SETTLEMENTDATE",
        "REGIONID",
        "RRP",
    }


def raw_month(skip_price_every=0):
    price, region, ic = [], [], []
    for k, t in enumerate(stamps()):
        for r in aemo.REGIONS:
            if skip_price_every and k % skip_price_every == 0:
                continue
            price.append(
                {"SETTLEMENTDATE": fmt(t), "REGIONID": r, "INTERVENTION": "0", "RRP": "100"}
            )
            region.append(
                {
                    "SETTLEMENTDATE": fmt(t),
                    "REGIONID": r,
                    "INTERVENTION": "0",
                    "TOTALDEMAND": "5000",
                }
            )
        ic.append(
            {
                "SETTLEMENTDATE": fmt(t),
                "INTERCONNECTORID": "V-SA",
                "INTERVENTION": "0",
                "MWFLOW": "-12",
            }
        )
    return tuple(pd.DataFrame(x) for x in (price, region, ic))


def test_dispatch_dataset_axis_values_and_intervention():
    price, region, ic = raw_month()
    t0 = stamps()[0]
    extra = {"SETTLEMENTDATE": fmt(t0), "REGIONID": "NSW1", "INTERVENTION": "1"}
    region = pd.concat(
        [region, pd.DataFrame([{**extra, "TOTALDEMAND": "7777"}])], ignore_index=True
    )
    price = pd.concat([price, pd.DataFrame([{**extra, "RRP": "999"}])], ignore_index=True)
    ds = aemo.dispatch_dataset(START, END, price, region, ic)
    assert ds.sizes["time"] == 29 * 288
    # first interval ends 00:05 market time = 14:05 UTC the day before
    assert pd.Timestamp(ds["time"].values[0]) == pd.Timestamp("2024-01-31 14:05")
    assert pd.Timestamp(ds["time"].values[-1]) == pd.Timestamp("2024-02-29 14:00")
    assert ds["rrp"].sel(region="NSW1").values[0] == 100  # pricing run, not the intervention row
    assert ds["total_demand"].sel(region="NSW1").values[0] == 7777  # physical run
    assert ds["mw_flow"].sel(interconnector="V-SA").notnull().all()
    assert ds["mw_flow"].sel(interconnector="NSW1-QLD1").isnull().all()
    assert np.isnan(ds["available_load"].values).all()
    assert "AEMO" in ds.attrs["attribution"] and ds["rrp"].attrs["units"] == "$/MWh"


def test_unknown_region_dropped_with_warning():
    price, region, ic = raw_month()
    price = pd.concat(
        [price, pd.DataFrame([{**price.iloc[0].to_dict(), "REGIONID": "MOON1"}])], ignore_index=True
    )
    ds = aemo.dispatch_dataset(START, END, price, region, ic)
    assert "MOON1" not in set(ds["region"].values)


def write_index(tmp_path, tables):
    found = {}
    for key, (table, df) in tables.items():
        cols = [c for c in df.columns]
        text = csv(table, cols, df.to_numpy())
        found[key] = [make_zip(tmp_path / f"{key}.zip", text)]
    path = tmp_path / "files.json"
    path.write_text(json.dumps(found))
    return [str(path)]


def test_dispatch_process_rejects_short_month(tmp_path):
    price, region, ic = raw_month(skip_price_every=2)
    files = write_index(
        tmp_path,
        {
            "price": ("PRICE", price),
            "regionsum": ("REGIONSUM", region),
            "interconnector": ("INTERCONNECTORRES", ic),
        },
    )
    with pytest.raises(IncompleteMonthError):
        AemoDispatchProvider().process(files, START)


def test_dispatch_process_complete_month(tmp_path):
    price, region, ic = raw_month()
    files = write_index(
        tmp_path,
        {
            "price": ("PRICE", price),
            "regionsum": ("REGIONSUM", region),
            "interconnector": ("INTERCONNECTORRES", ic),
        },
    )
    ds = AemoDispatchProvider().process(files, START)
    assert bool(ds["rrp"].sel(region=list(aemo.REGIONS)).notnull().all())


def test_predispatch_runs_steps_and_utc():
    first = pd.Timestamp("2024-02-01 04:30")  # DATETIME of period 1 of the run at 04:00
    rows = []
    for period in (1, 2, 3):
        t = first + (period - 1) * aemo.HALF_HOUR
        rows.append(
            {
                "PREDISPATCHSEQNO": "2024020101",
                "RUNNO": "1",
                "REGIONID": "VIC1",
                "PERIODID": f"{period:02d}",
                "INTERVENTION": "0",
                "RRP": str(10 * period),
                "DATETIME": fmt(t),
            }
        )
    price = pd.DataFrame(rows)
    ic = pd.DataFrame([{**r, "INTERCONNECTORID": "V-SA", "MWFLOW": "3"} for r in rows]).drop(
        columns=["REGIONID", "RRP"]
    )
    empty = pd.DataFrame(columns=["PERIODID", "DATETIME"])
    ds = aemo.predispatch_dataset(START, END, price, empty, ic)
    assert ds.sizes["run"] == 1 and pd.Timestamp(ds["run"].values[0]) == pd.Timestamp(
        "2024-01-31 18:00"
    )
    assert list(ds["rrp"].sel(region="VIC1").values[0][:3]) == [10, 20, 30]
    assert np.isnan(ds["rrp"].values[0, 3:]).all()
    assert ds["mw_flow"].sel(interconnector="V-SA").values[0, 2] == 3
    outside = price.assign(
        PREDISPATCHSEQNO="2024030101", DATETIME=fmt(pd.Timestamp("2024-03-01 04:30")), PERIODID="01"
    )
    assert aemo.predispatch_dataset(START, END, outside, empty, ic.iloc[:0]).sizes["run"] == 0


def test_unit_registry_and_dataset():
    duid = pd.DataFrame(
        {
            "DUID": ["A1", "A1", "B1"],
            "START_DATE": ["2020/01/01 00:00:00", "2023/01/01 00:00:00", "2020/01/01 00:00:00"],
            "REGIONID": ["NSW1", "QLD1", "SA1"],
            "DISPATCHTYPE": ["GENERATOR", "GENERATOR", "LOAD"],
        }
    )
    alloc = pd.DataFrame(
        {
            "EFFECTIVEDATE": ["2000/01/01 00:00:00"] * 2,
            "VERSIONNO": ["1", "1"],
            "DUID": ["A1", "B1"],
            "GENSETID": ["G1", "G2"],
        }
    )
    gen = pd.DataFrame(
        {"GENSETID": ["G1"], "CO2E_ENERGY_SOURCE": ["Black coal"], "GENSETTYPE": ["STEAM"]}
    )
    reg = aemo.unit_registry(duid, alloc, gen, pd.Timestamp("2024-03-01"))
    assert reg.loc["A1", "region"] == "QLD1" and reg.loc["A1", "fuel"] == "Black coal"
    no_alloc = aemo.unit_registry(
        duid, alloc.iloc[:0], gen.assign(GENSETID="A1"), pd.Timestamp("2024-03-01")
    )
    assert no_alloc.loc["A1", "fuel"] == "Black coal"  # no DUALLOC: the unit is its own set
    assert reg.loc["B1", "fuel"] == "" and reg.loc["B1", "dispatch_type"] == "LOAD"
    load = pd.DataFrame(
        {
            "SETTLEMENTDATE": ["2024/02/01 00:10:00", "2024/02/01 00:05:00", "2024/02/01 00:05:00"],
            "DUID": ["A1", "A1", "ZZ9"],
            "INTERVENTION": ["0", "0", "0"],
            "TOTALCLEARED": ["10", "5", "1"],
            "INITIALMW": ["4", "3", "1"],
            "AVAILABILITY": ["20", "20", "2"],
        }
    )
    ds = aemo.units_dataset(load, reg)
    assert list(ds["time"].values) == sorted(ds["time"].values)
    assert list(ds["duid"].values[:2]) in (["A1", "ZZ9"], ["ZZ9", "A1"])
    row = int(np.flatnonzero(ds["duid"].values == "A1")[0])
    assert ds["fuel"].values[row] == "Black coal" and ds["total_cleared"].values[row] == 5
    assert ds["fuel"].values[int(np.flatnonzero(ds["duid"].values == "ZZ9")[0])] == ""


def test_units_partition_bounds_and_before_history():
    lo, hi = AemoUnitsProvider().partition_bounds(START)
    assert lo == pd.Timestamp("2024-01-31 14:05") and hi == pd.Timestamp("2024-02-29 14:05")
    for cls in (AemoDispatchProvider, AemoPredispatchProvider, AemoUnitsProvider):
        assert cls().fetch(pd.Timestamp("2010-01-01")) == []


def test_missing_timesteps_against_local_store(local_config, tmp_path):
    price, region, ic = raw_month()
    ds = aemo.dispatch_dataset(START, END, price, region, ic)
    p = AemoDispatchProvider(local_config)
    assert p.missing_timesteps([START]) == [START]
    assert p.write_to_icechunk(p.get_icechunk_repo(), ds)
    assert p.missing_timesteps([START, END]) == [END]


def test_units_append_unaligned_months(local_config):
    """Two months whose row counts are not multiples of the chunk length append cleanly."""
    reg = pd.DataFrame(
        {
            "region": ["NSW1"],
            "dispatch_type": ["GENERATOR"],
            "fuel": ["Wind"],
            "genset_type": ["WIND"],
        },
        index=pd.Index(["A1"], name="DUID"),
    )

    def month_rows(first, n):
        stamps = pd.date_range(first, periods=n, freq="5min")
        return pd.DataFrame(
            {
                "SETTLEMENTDATE": [fmt(t) for t in stamps],
                "DUID": "A1",
                "INTERVENTION": "0",
                "TOTALCLEARED": "1",
                "INITIALMW": "1",
                "AVAILABILITY": "2",
            }
        )

    p = AemoUnitsProvider(local_config)
    for first, n in (("2024-02-01 00:05", 70), ("2024-03-01 00:05", 55)):
        ds = aemo.units_dataset(month_rows(first, n), reg)
        ds = aemo.widen_string_vars(ds, aemo.STRING_WIDTH).chunk({"time": 32})
        assert p.write_to_icechunk(p.get_icechunk_repo(), ds)
    stored = pd.DatetimeIndex(aemo.existing_times(p.get_icechunk_repo(), "time"))
    assert len(stored) == 125 and stored.is_monotonic_increasing


def pd_rows(run_aest, periods=3, region="VIC1"):
    """Pre-dispatch price rows of the run at ``run_aest`` (market time)."""
    return [
        {
            "PREDISPATCHSEQNO": f"{run_aest:%Y%m%d}01",
            "RUNNO": "1",
            "REGIONID": region,
            "PERIODID": f"{p:02d}",
            "INTERVENTION": "0",
            "RRP": "5",
            "DATETIME": fmt(run_aest + p * aemo.HALF_HOUR),
        }
        for p in range(1, periods + 1)
    ]


def test_predispatch_month_follows_the_trading_day():
    empty = pd.DataFrame(columns=["PERIODID", "DATETIME"])
    rows = (
        pd_rows(pd.Timestamp("2024-02-01 03:30"))  # last runs of the January file
        + pd_rows(pd.Timestamp("2024-02-01 04:00"))
        + pd_rows(pd.Timestamp("2024-03-01 03:30"))
    )
    ds = aemo.predispatch_dataset(START, END, pd.DataFrame(rows), empty, empty)
    assert [str(t)[:16] for t in ds["run"].values] == ["2024-01-31T18:00", "2024-02-29T17:30"]


def test_predispatch_process_needs_several_steps(tmp_path):
    runs = pd.date_range("2024-02-01 04:00", "2024-03-01 03:30", freq="30min")
    one_step = pd.DataFrame([r for t in runs for r in pd_rows(t, periods=1)])
    empty = pd.DataFrame(columns=one_step.columns)
    files = write_index(
        tmp_path,
        {"price": ("PRICE", one_step), "regionsum": ("X", empty), "interconnector": ("Y", empty)},
    )
    with pytest.raises(IncompleteMonthError):
        AemoPredispatchProvider().process(files, START)
    many = pd.DataFrame([r for t in runs for r in pd_rows(t, periods=4)])
    files = write_index(
        tmp_path,
        {"price": ("PRICE", many), "regionsum": ("X", empty), "interconnector": ("Y", empty)},
    )
    ds = AemoPredispatchProvider().process(files, START)
    assert (
        ds.sizes["run"] == len(runs)
        and np.isfinite(ds["rrp"].sel(region="VIC1").values[:, :4]).all()
    )


def test_fetch_downloads_listed_tables(tmp_path, monkeypatch):
    names = [
        "PUBLIC_ARCHIVE#DISPATCHPRICE#FILE01#202402010000.zip",
        "PUBLIC_DVD_DISPATCHREGIONSUM_202402010000.zip",
        "PUBLIC_DVD_DISPATCHINTERCONNECTORRES_202402010000.zip",
    ]
    seen = []
    monkeypatch.setattr(aemo, "list_month", lambda start, folder="DATA": names)

    def fake_download(url, dest, **kw):
        seen.append(url)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text("x")
        return dest

    monkeypatch.setattr(aemo, "download_one", fake_download)
    files = AemoDispatchProvider().fetch(START, temp_dir=tmp_path)
    found = json.loads(open(files[0]).read())
    assert set(found) == {"price", "regionsum", "interconnector"} and len(seen) == 3
    assert any("%23DISPATCHPRICE%23FILE01%23" in u for u in seen)
    monkeypatch.setattr(aemo, "list_month", lambda start, folder="DATA": names[:1])
    with pytest.raises(RuntimeError):
        AemoDispatchProvider().fetch(START, temp_dir=tmp_path)


def test_unpublished_month_fetches_nothing(monkeypatch):
    def gone(start, folder="DATA"):
        raise aemo.MonthNotPublished("404")

    monkeypatch.setattr(aemo, "list_month", gone)
    assert AemoUnitsProvider().fetch(START) == []


def test_predispatch_missing_timesteps_against_local_store(local_config):
    runs = pd.date_range("2024-02-01 04:00", periods=3, freq="30min")
    rows = [r for t in runs for r in pd_rows(t)]
    empty = pd.DataFrame(columns=["PERIODID", "DATETIME"])
    ds = aemo.predispatch_dataset(START, END, pd.DataFrame(rows), empty, empty)
    p = AemoPredispatchProvider(local_config)
    assert p.missing_timesteps([START]) == [START]
    assert p.write_to_icechunk(p.get_icechunk_repo(), ds)
    assert p.missing_timesteps([START, END]) == [END]


def test_empty_month_folder_is_not_published(monkeypatch):
    monkeypatch.setattr(aemo, "list_month", lambda start, folder="DATA": [])
    assert AemoPredispatchProvider().fetch(START) == []

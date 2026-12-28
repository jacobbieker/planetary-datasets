"""Offline tests for the SPC and IEM storm report providers. No network."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
from helpers import read_store

from planetary_datasets.providers.observations import storm_reports as sr

TORN = """om,yr,mo,dy,date,time,tz,st,stf,stn,mag,inj,fat,loss,closs,slat,slon,elat,elon,len,wid,ns,sn,sg,f1,f2,f3,f4,fc
1,1950,1,3,1950-01-03,11:00:00,3,MO,29,1,3,3,0,6.0,0.0,38.77,-90.22,38.83,-90.03,9.5,150.0,2,0,1,0,0,0,0,0
2,1950,12,31,1950-12-31,22:30:00,3,TX,48,1,-9,0,0,0,0,30.0,-97.0,30.1,-97.1,1.0,50,1,1,1,53,0,0,0,1
9,1951,1,1,1951-01-01,01:00:00,9,KS,20,1,1,0,0,0,0,38.0,-98.0,38.1,-98.0,2.0,30,1,1,1,9,0,0,0,0
"""
# Old hail files have neither a header nor the trailing columns.
HAIL_OLD = (
    "1,1990,1,3,1990-01-03,17:25:00,3,OK,40,1,0.75,0,0,0,0,36.87,-98.03,0,0,0,0,0,0,0,53,0,0,0\n"
    "2,1991,1,3,1991-01-03,17:40:00,3,OK,40,2,1,0,0,0,0,36.7,-97.95,0,0,0,0,0,0,0,53,0,0,0\n"
)
WIND = """om,yr,mo,dy,date,time,tz,st,stf,stn,mag,inj,fat,loss,closs,slat,slon,elat,elon,len,wid,ns,sn,sg,f1,f2,f3,f4,mt,edat,etime
5,2024,1,6,2024-01-06,02:25:00,3,FL,12,0,50.0000,0,0,3000,0,29.88,-84.59,29.88,-84.59,0,0,0,0,0,37,0,0,0,EG,2024-01-06,02:25:00
"""
LSR = """VALID,VALID2,LAT,LON,MAG,WFO,TYPECODE,TYPETEXT,CITY,COUNTY,STATE,SOURCE,REMARK,UGC,UGCNAME,QUALIFIER
202406010012,2024/06/01 00:12,34.00,-103.48,1.75,ABQ,H,HAIL,9 WNW Dora,Roosevelt,NM,Fire Dept/Rescue,"Golf ball, size hail.",NMC041,Roosevelt,M
202406010015,2024/06/01 00:15,41.49,-97.60,None,OAX,E,FLOOD,1 N Monroe,Platte,NE,Public,Bridge closed.,NEC141,Platte,
202405312359,2024/05/31 23:59,40.00,-97.00,None,OAX,E,FLOOD,X,Y,NE,Public,outside,NEC001,Y,
"""


def write(tmp_path, name, text):
    path = tmp_path / name
    path.write_text(text)
    return str(path)


def test_spc_file_names(monkeypatch):
    monkeypatch.setattr(sr, "spc_tornado_file", lambda: "1950-2025_torn.csv")
    assert sr.spc_file("torn", 1962) == "1950-2025_torn.csv"
    assert sr.spc_file("hail", 2024) == "2024_hail.csv"
    assert sr.spc_file("hail", 2007) == "2005-2007_hail.csv"
    assert sr.spc_file("wind", 2003) == "2000-2004_wind.csv"
    assert sr.spc_file("wind", 1994) == "90-99_wind.csv"
    assert sr.spc_file("wind", 1962) == "60-69_wind.csv"
    assert sr.spc_file("hail", 1957) == "55-59_hail.csv"


def test_spc_year_in_utc(local_config, tmp_path):
    provider = sr.SPCReportsProvider()
    files = [write(tmp_path, "torn__a.csv", TORN)]
    ds = provider.process(files, pd.Timestamp("1950-01-01"))
    # The GMT row stamped 1951-01-01 01:00 falls in 1950's window, with the CST ones.
    assert ds.sizes["time"] == 3
    # 11:00 CST is 17:00 UTC; 22:30 CST on 31 Dec is 04:30 UTC on 1 Jan 1951.
    assert ds["time"].values[0] == pd.Timestamp("1950-01-03 17:00").to_datetime64()
    assert ds["time"].values[1] == pd.Timestamp("1951-01-01 01:00").to_datetime64()
    assert ds["time"].values[2] == pd.Timestamp("1951-01-01 04:30").to_datetime64()
    assert ds["report_type"].values.tolist() == [0, 0, 0]
    assert ds["magnitude"].values.tolist() == [3.0, 1.0, -9.0]
    assert ds["length"].attrs["units"] == "mile"
    assert "Public domain" in ds.attrs["license"]
    # Nothing of 1951 is left once the early-January GMT row belongs to 1950.
    with pytest.raises(ValueError, match="no SPC reports"):
        provider.process(files, pd.Timestamp("1951-01-01"))


def test_spc_three_types_and_headerless_file(local_config, tmp_path):
    provider = sr.SPCReportsProvider()
    files = [
        write(tmp_path, "hail__old.csv", HAIL_OLD),
        write(tmp_path, "wind__w.csv", WIND),
    ]
    old = provider.process(files, pd.Timestamp("1990-01-01"))
    assert old["magnitude"].values.tolist() == [0.75]
    assert old["report_type"].values.tolist() == [1]
    assert old["state"].values.tolist() == ["OK"]
    new = provider.process(files, pd.Timestamp("2024-01-01"))
    assert new["report_type"].values.tolist() == [2]
    assert new["magnitude_type"].values.tolist() == ["EG"]
    assert new["property_loss"].values.tolist() == [3000.0]
    provider.write_to_icechunk(provider.get_icechunk_repo(), new)
    assert dict(read_store(provider).sizes) == {"time": 1}
    assert provider.missing_timesteps([pd.Timestamp("2024-01-01"), pd.Timestamp("2023-01-01")]) == [
        pd.Timestamp("2023-01-01")
    ]


def test_spc_columns_are_stable(tmp_path):
    """Hail, wind and tornado years all produce one column set."""
    a = sr.spc_to_dataset({"torn": sr.read_spc_csv(write(tmp_path, "t.csv", TORN), "torn")}, 1950)
    b = sr.spc_to_dataset(
        {"hail": sr.read_spc_csv(write(tmp_path, "h.csv", HAIL_OLD), "hail")}, 1990
    )
    assert set(a.data_vars) == set(b.data_vars)
    assert all(a[v].dtype == b[v].dtype for v in a.data_vars)


def test_spc_fetch_refuses_html(local_config, tmp_path, monkeypatch):
    class Page:
        status_code = 200
        content = b"<html>not found</html>"

    monkeypatch.setattr(sr, "_get", lambda *a, **k: Page())
    with pytest.raises(RuntimeError):
        sr.SPCReportsProvider().fetch(pd.Timestamp("2024-01-01"), tmp_path)


def test_lsr_month_round_trip(local_config, tmp_path):
    provider = sr.IEMLocalStormReportProvider()
    path = write(tmp_path, "l.csv", LSR)
    ds = provider.process([path], pd.Timestamp("2024-06-01"))
    assert ds.sizes["time"] == 2  # the 31 May row is outside the partition
    assert ds["typetext"].values.tolist() == ["HAIL", "FLOOD"]
    assert ds["remark"].values[0] == "Golf ball, size hail."
    assert ds["magnitude"].values[0] == pytest.approx(1.75)
    assert pd.isna(ds["magnitude"].values[1])
    assert ds["qualifier"].values.tolist() == ["M", ""]
    assert "may be used freely" in ds.attrs["license"]
    provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    assert dict(read_store(provider).sizes) == {"time": 2}
    assert provider.missing_timesteps([pd.Timestamp("2024-06-01"), pd.Timestamp("2024-07-01")]) == [
        pd.Timestamp("2024-07-01")
    ]


def test_lsr_empty_month(local_config, tmp_path, monkeypatch):
    class Page:
        status_code = 200
        text = "VALID,VALID2,LAT,LON,MAG,WFO,TYPECODE,TYPETEXT,CITY,COUNTY,STATE,SOURCE,REMARK,UGC,UGCNAME,QUALIFIER\n"
        content = text.encode()

    monkeypatch.setattr(sr, "_get", lambda *a, **k: Page())
    provider = sr.IEMLocalStormReportProvider()
    assert provider.fetch(pd.Timestamp("2003-03-01"), tmp_path) == []


def test_spc_year_end_spillover_does_not_mark_next_year_done(local_config, tmp_path):
    """A 31 December CST report is stamped in January UTC, which must not satisfy next year."""
    provider = sr.SPCReportsProvider()
    ds = provider.process([write(tmp_path, "torn__a.csv", TORN)], pd.Timestamp("1950-01-01"))
    assert ds["time"].values[-1] == pd.Timestamp("1951-01-01 04:30").to_datetime64()
    assert (np.diff(ds["time"].values) >= np.timedelta64(0)).all()
    provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    assert provider.missing_timesteps([pd.Timestamp("1950-01-01"), pd.Timestamp("1951-01-01")]) == [
        pd.Timestamp("1951-01-01")
    ]


def test_spc_text_event_ids(local_config, tmp_path):
    text = WIND.replace("\n5,2024", "\n2401081152-01,2024").replace(
        "2401081152-01,2024,1,6", "2401061425-12,2024,1,6"
    )
    ds = sr.spc_to_dataset({"wind": sr.read_spc_csv(write(tmp_path, "w.csv", text), "wind")}, 2024)
    assert ds["om"].values[0] == pytest.approx(2401061425.12)
    om = ds["om"].values[0]
    assert f"{int(om)}-{round(om % 1 * 100):02d}" == "2401061425-12"


def test_spc_tornado_file_is_found(monkeypatch):
    class Head:
        def __init__(self, status):
            self.status_code = status
            self.headers = {"content-type": "text/csv"}

    seen = []

    def head(url, **kwargs):
        seen.append(url.rsplit("/", 1)[1])
        return Head(200 if "2026" in url else 404)

    monkeypatch.setattr(sr.requests, "head", head)
    assert sr.spc_tornado_file(pd.Timestamp("2027-02-01", tz="UTC")) == "1950-2026_torn.csv"
    assert seen == ["1950-2027_torn.csv", "1950-2026_torn.csv"]


def test_lsr_fetch_in_weekly_disjoint_windows(local_config, tmp_path, monkeypatch):
    calls = []
    head = "VALID,VALID2,LAT,LON,MAG,WFO,TYPECODE,TYPETEXT,CITY,COUNTY,STATE,SOURCE,REMARK,UGC,UGCNAME,QUALIFIER"

    class Page:
        status_code = 200

        def __init__(self, n):
            self.text = (
                head
                + "\n"
                + "\n".join(f"20240601000{n},x,1,2,None,A,H,HAIL,c,d,NE,s,r,u,v," for _ in range(1))
            )

    def fake_get(url, params, **kwargs):
        calls.append(params)
        return Page(len(calls))

    monkeypatch.setattr(sr, "_get", fake_get)
    files = sr.IEMLocalStormReportProvider().fetch(pd.Timestamp("2024-06-01"), tmp_path)
    assert len(calls) == 5  # 30 days in 7-day windows
    assert calls[0]["sts"] == "2024-06-01T00:00Z" and calls[0]["ets"] == "2024-06-07T23:59Z"
    assert calls[1]["sts"] == "2024-06-08T00:00Z"
    assert calls[-1]["ets"] == "2024-06-30T23:59Z"
    text = open(files[0]).read()
    assert text.count("VALID,") == 1 and len(text.splitlines()) == 6


def test_time_chunk_is_fixed_and_appends_are_aligned(local_config, tmp_path, monkeypatch):
    """The first small partition does not set the chunk size, and a large append is aligned."""
    import zarr

    monkeypatch.setattr(sr.IEMLocalStormReportProvider, "chunk_rows", 4)
    provider = sr.IEMLocalStormReportProvider()
    head = "VALID,VALID2,LAT,LON,MAG,WFO,TYPECODE,TYPETEXT,CITY,COUNTY,STATE,SOURCE,REMARK,UGC,UGCNAME,QUALIFIER\n"

    def month(ym, n):
        body = "".join(
            f"{ym}{1 + i % 27:02d}1200,x,1,2,None,A,H,HAIL,c,d,NE,s,r,u,v,\n" for i in range(n)
        )
        return write(tmp_path, f"l{ym}.csv", head + body)

    for ts, n in (("2024-06-01", 3), ("2024-07-01", 11)):
        ds = provider.process([month(ts[:7].replace("-", ""), n)], pd.Timestamp(ts))
        assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    group = zarr.open_group(provider.get_icechunk_repo().readonly_session("main").store, mode="r")
    assert group["state"].shape == (14,) and group["state"].chunks == (4,)
    assert dict(read_store(provider).sizes) == {"time": 14}


def test_spc_fetch_takes_neighbour_years_and_skips_unpublished(local_config, tmp_path, monkeypatch):
    asked = []

    class Page:
        def __init__(self, status):
            self.status_code = status
            self.content = b"om,yr\n"

    def get(url, *a, **k):
        asked.append(url.rsplit("/", 1)[-1])
        return Page(404 if "2025" in url else 200)

    monkeypatch.setattr(sr, "_get", get)
    monkeypatch.setattr(sr, "spc_tornado_file", lambda: "1950-2024_torn.csv")
    paths = sr.SPCReportsProvider().fetch(pd.Timestamp("2024-01-01"), tmp_path)
    assert "2024_hail.csv" in asked and "2025_hail.csv" in asked
    assert "2023_hail.csv" not in asked
    assert not any("2025" in p for p in paths) and any("2024_hail" in p for p in paths)


def test_spc_fetch_block_file_must_exist_for_own_year(local_config, tmp_path, monkeypatch):
    class Page:
        status_code = 404
        content = b""

    monkeypatch.setattr(sr, "_get", lambda *a, **k: Page())
    monkeypatch.setattr(sr, "spc_tornado_file", lambda: "1950-2024_torn.csv")
    with pytest.raises(RuntimeError):
        sr.SPCReportsProvider().fetch(pd.Timestamp("2006-01-01"), tmp_path)

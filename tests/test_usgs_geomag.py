"""USGS geomagnetism provider with the web service replaced by synthetic payloads."""

import pandas as pd
import xarray as xr

from planetary_datasets.providers.observations import usgs_geomag as ug


def payload(start, n, x=1.0, null_from=None):
    times = pd.date_range(start, periods=n, freq="1min")
    vals = [None if (null_from is not None and i >= null_from) else x + i for i in range(n)]
    return {
        "times": [t.strftime("%Y-%m-%dT%H:%M:%S.000Z") for t in times],
        "values": [
            {"id": e, "values": list(vals if e != "F" else [None] * n)} for e in ug.ELEMENTS
        ],
    }


def test_parse_timeseries_maps_null_to_nan():
    df = ug.parse_timeseries(payload("2020-01-01", 3, null_from=2))
    assert list(df.columns) == list(ug.ELEMENTS)
    assert df["X"].isna().tolist() == [False, False, True]
    assert df.index.tz is None


def test_merge_types_prefers_better_type_and_fills_gaps():
    best = ug.parse_timeseries(payload("2020-01-01", 4, x=100.0, null_from=2))
    worse = ug.parse_timeseries(payload("2020-01-01", 4, x=5.0))
    merged = ug.merge_types([(3, best), (0, worse)])
    assert merged["data_type"].tolist() == [3.0, 3.0, 0.0, 0.0]
    assert merged["X"].iloc[0] == 100.0 and merged["X"].iloc[2] == 7.0


def test_merge_types_empty():
    merged = ug.merge_types([(3, ug.parse_timeseries(payload("2020-01-01", 2, null_from=0)))])
    assert merged.empty


def test_roster_is_usgs_only():
    ids = [s.id for s in ug.USGSGeomagProvider().all_stations()]
    assert "BOU" in ids and "KAK" not in ids and len(ids) == len(set(ids)) == 14


def test_run_partition(local_config, monkeypatch):
    def fake_request(self, station, start, end, kind):
        if station != "BOU":
            return payload(start, 3, null_from=0)
        n = 60 * 24 * 31
        return payload(start, n) if kind == "definitive" else payload(start, n, null_from=0)

    monkeypatch.setattr(ug.USGSGeomagProvider, "request", fake_request)
    monkeypatch.setattr(
        ug.USGSGeomagProvider, "all_stations", lambda self: [ug.Station("BOU"), ug.Station("BRW")]
    )
    provider = ug.USGSGeomagProvider()
    assert provider.run_partition(pd.Timestamp("2000-01-01"))
    repo = provider.get_icechunk_repo()
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert ds.sizes["time"] == 31 * 1440
    assert ds["x"].sel(station="BOU").notnull().all()
    assert ds["x"].sel(station="BRW").isnull().all()
    assert ds["data_type"].sel(station="BOU").max() == 3
    assert ds.attrs["license"].startswith("U.S. Public Domain")

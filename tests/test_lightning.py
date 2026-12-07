"""Lightning detection networks: parsers, and partitions written to a local store."""

from __future__ import annotations

import io
import json

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.observations import lightning as L


def dmi_page(features, next_url=None):
    links = [{"rel": "self", "href": "x"}]
    if next_url:
        links.append({"rel": "next", "href": next_url})
    return json.dumps(
        {
            "type": "FeatureCollection",
            "features": features,
            "numberReturned": len(features),
            "links": links,
        }
    ).encode()


def dmi_feature(when, lon=10.5, lat=55.5, kind=0, amp=-4.4, sensors="1,2,6"):
    return {
        "type": "Feature",
        "geometry": {"type": "Point", "coordinates": [lon, lat]},
        "properties": {
            "strokes": 2,
            "sensors": sensors,
            "amp": amp,
            "type": kind,
            "observed": when,
            "created": "2025-11-03T12:26:53.317377Z",
        },
    }


SMHI_ROW = {
    "version": 0,
    "year": 2025,
    "month": 8,
    "day": 15,
    "hours": 13,
    "minutes": 2,
    "seconds": 3,
    "nanoseconds": 39450880,
    "lat": 64.8602,
    "lon": 21.7069,
    "peakCurrent": -7,
    "multiplicity": 0,
    "numberOfSensors": 3,
    "degreesOfFreedom": 3,
    "ellipseAngle": 140.31,
    "semiMajorAxis": 0.43,
    "semiMinorAxis": 0.17,
    "chiSquareValue": 0.7,
    "riseTime": 7.9,
    "peakToZeroTime": 4.1,
    "maxRateOfRise": 0.1,
    "cloudIndicator": 1,
    "angleIndicator": 1,
    "signalIndicator": 0,
    "timingIndicator": 1,
}


def fmi_body(points):
    """A WFS multipoint coverage of ``(lat, lon, epoch, multiplicity, current, cloud, ellipse)``."""
    fields = "".join(f'<swe:field name="{n}" xlink:href="x"/>' for n in L.FMI_FIELDS)
    positions = " ".join(f"{p[0]} {p[1]} {p[2]}" for p in points)
    values = " ".join(" ".join(str(v) for v in p[3:]) for p in points)
    return (
        '<?xml version="1.0"?><wfs:FeatureCollection numberMatched="1">'
        f"{fields}<gmlcov:positions>{positions}</gmlcov:positions>"
        f"<gml:doubleOrNilReasonTupleList>{values}</gml:doubleOrNilReasonTupleList>"
        "</wfs:FeatureCollection>"
    ).encode()


NLDN_BODY = b"""# comment
# ZDAY,CENTERLON,CENTERLAT,TOTAL_COUNT
20200701,-87.1,26.1,1
20200702,-76.6,30.3,12
20200801,-76.6,30.3,3
"""


def test_dmi_strokes_carry_their_type_current_and_sensors():
    frame = L.parse_dmi([dmi_page([dmi_feature("2025-07-01T23:59:35.701Z", sensors="3,4,6,20")])])
    row = frame.iloc[0]
    assert row["time"] == pd.Timestamp("2025-07-01T23:59:35.701")
    assert (row["latitude"], row["longitude"]) == (55.5, 10.5)
    assert row["number_of_sensors"] == 4 and row["sensors"] == "3,4,6,20"
    assert frame["peak_current"].dtype == np.float32


def test_smhi_times_keep_their_nanoseconds():
    frame = L.parse_smhi(json.dumps({"values": [SMHI_ROW]}).encode())
    assert frame["time"].iloc[0] == pd.Timestamp("2025-08-15T13:02:03.039450880")
    assert frame["peak_current"].iloc[0] == -7
    assert frame["cloud_indicator"].dtype == np.int8


def test_an_empty_smhi_day_has_every_column():
    frame = L.parse_smhi(b'{"values": []}')
    assert frame.empty and "semi_major_axis" in frame and "time" in frame


def test_fmi_positions_and_values_line_up():
    frame = L.parse_fmi(
        fmi_body(
            [(64.8, 21.8, 1755216003, 1, 8, 1, 9.4), (60.1, 25.0, 1755216010, 2, -12.5, 0, "NaN")]
        )
    )
    assert list(frame["time"]) == [
        pd.Timestamp("2025-08-15T00:00:03"),
        pd.Timestamp("2025-08-15T00:00:10"),
    ]
    assert list(frame["multiplicity"]) == [1, 2]
    assert frame["peak_current"].iloc[1] == pytest.approx(-12.5)
    assert np.isnan(frame["ellipse_major"].iloc[1])


def test_an_fmi_exception_report_is_an_error():
    with pytest.raises(L.LightningSourceError, match="168"):
        L.parse_fmi(
            b"<ExceptionReport><ExceptionText>No more than 168 hours</ExceptionText></ExceptionReport>"
        )


def test_nldn_tiles_skip_comments():
    frame = L.parse_nldn(NLDN_BODY)
    assert len(frame) == 3
    assert frame["total_count"].tolist() == [1, 12, 3]
    assert frame["time"].iloc[1] == pd.Timestamp("2020-07-02")


@pytest.fixture
def fake_get(monkeypatch):
    """Answer :func:`L._get` from a dict of URL substrings; unmatched URLs are absent."""
    answers: dict[str, list[bytes]] = {}
    seen: list[str] = []

    def get(url, **kwargs):
        seen.append(url)
        for key, bodies in answers.items():
            if key in url:
                return bodies.pop(0) if len(bodies) > 1 else bodies[0]
        return None

    monkeypatch.setattr(L, "_get", get)
    monkeypatch.setattr(L.time, "sleep", lambda s: None)
    return answers, seen


def _open(provider) -> xr.Dataset:
    store = provider.get_icechunk_repo().readonly_session("main").store
    return xr.open_zarr(store, consolidated=False)


def test_dmi_days_follow_pages_and_drop_rows_of_other_days(local_config, fake_get):
    answers, seen = fake_get
    answers["offset=2"] = [dmi_page([])]
    answers["offset=1"] = [dmi_page([dmi_feature("2025-07-01T10:00:00Z")], "u?offset=2")]
    answers["datetime=2025-07-01"] = [
        dmi_page(
            [dmi_feature("2025-07-01T23:59:00Z"), dmi_feature("2025-07-02T00:00:00Z")], "u?offset=1"
        )
    ]
    provider = L.DmiLightningProvider()
    assert provider.run_range(pd.DatetimeIndex(["2025-07-01"])) == 1
    ds = _open(provider)
    assert ds.sizes["stroke"] == 2
    assert list(ds.time.values) == [
        np.datetime64("2025-07-01T10:00"),
        np.datetime64("2025-07-01T23:59"),
    ]
    assert ds.stroke_type.attrs["flag_meanings"].startswith("cloud_to_ground_negative")
    assert ds.attrs["title"].startswith("DMI") and "lightning_partition" not in ds.attrs
    assert provider.run_range(pd.DatetimeIndex(["2025-07-01"])) == 0


def test_an_empty_day_is_ledgered_once_the_store_exists(local_config, fake_get):
    answers, _ = fake_get
    answers["day/15"] = [json.dumps({"values": [SMHI_ROW]}).encode()]
    answers["day/16"] = [b'{"values": []}']
    provider = L.SmhiLightningProvider()
    # Before the store exists an empty day cannot be recorded, and is read again later.
    provider.run_range(pd.DatetimeIndex(["2025-08-16"]))
    assert provider.missing_timesteps(pd.DatetimeIndex(["2025-08-16"]))
    provider.run_range(pd.DatetimeIndex(["2025-08-15", "2025-08-16"]))
    assert not provider.missing_timesteps(pd.DatetimeIndex(["2025-08-15", "2025-08-16"]))
    assert _open(provider).sizes["stroke"] == 1


def test_fmi_asks_again_before_believing_an_empty_day(local_config, fake_get):
    answers, seen = fake_get
    stroke = (64.8, 21.8, 1755216003, 1, 8, 1, 9.4)
    answers["starttime=2025-08-15"] = [fmi_body([]), fmi_body([stroke])]
    provider = L.FmiLightningProvider()
    assert provider.run_range(pd.DatetimeIndex(["2025-08-15"])) == 1
    assert len(seen) == 2
    assert _open(provider).sizes["stroke"] == 1


def test_nldn_months_before_2021_come_from_the_year_file(local_config, fake_get):
    answers, seen = fake_get
    answers["nldn-tiles-2020.csv"] = [NLDN_BODY]
    provider = L.NldnTilesProvider()
    assert provider.run_range(pd.DatetimeIndex(["2020-07-01", "2020-08-01"])) == 2
    assert seen.count("s3://noaa-swdi-pds/nldn-tiles-2020.csv") == 1
    ds = _open(provider)
    assert ds.sizes["tile"] == 3
    assert set(provider.missing_timesteps(pd.DatetimeIndex(["2020-07-01", "2020-09-01"]))) == {
        pd.Timestamp("2020-09-01")
    }


def test_nldn_months_from_2021_have_their_own_file(local_config, fake_get):
    answers, seen = fake_get
    answers["nldn-tiles-202103.csv"] = [b"20210302,-90.0,30.0,4\n"]
    provider = L.NldnTilesProvider()
    provider.run_range(pd.DatetimeIndex(["2021-03-01"]))
    assert seen == ["s3://noaa-swdi-pds/nldn-tiles-202103.csv"]


def test_a_partition_waits_until_it_has_settled(local_config):
    now = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    assert L.SmhiLightningProvider().fetch(now) == []
    assert L.NldnTilesProvider().fetch(now.replace(day=1)) == []
    assert L.DmiLightningProvider().fetch(pd.Timestamp("2001-01-01")) == []


def _tiff(path_or_buf, value=0.5):
    import rioxarray  # noqa: F401 - registers .rio

    grid = xr.DataArray(
        np.full((1, 3, 4), value, "float32"),
        dims=("band", "y", "x"),
        coords={"band": [1], "y": [73.7, 73.67, 73.65], "x": [-156.1, -156.0, -155.9, -155.8]},
    ).rio.write_crs("EPSG:4326")
    grid.rio.to_raster(path_or_buf)


def test_an_eccc_grid_is_read_at_the_time_in_its_name(tmp_path):
    path = tmp_path / "20261205T1700Z_MSC_Lightning_2.5km.tif"
    _tiff(path)
    ds = L.read_eccc(path.read_bytes(), path.name)
    assert ds.flash_density.dims == ("time", "latitude", "longitude")
    assert ds.time.values[0] == np.datetime64("2026-12-05T17:00")
    assert ds.latitude.values[0] == pytest.approx(73.7)
    assert float(ds.flash_density.max()) == pytest.approx(0.5)


def test_eccc_hours_are_fetched_only_while_the_server_keeps_them():
    provider = L.EcccLightningProvider()
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    recent = (now - pd.Timedelta(hours=3)).floor("h")
    urls = provider.fetch(recent)
    assert len(urls) == 6 and urls[0].endswith(f"{recent:%Y%m%dT%H%M}Z_MSC_Lightning_2.5km.tif")
    assert provider.fetch(now - pd.Timedelta(days=40)) == []
    assert provider.fetch(now.floor("h")) == []

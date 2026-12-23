"""Offline tests for the ISD cloud-layer provider."""

import gzip

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.observations import isd_cloud as ic
from planetary_datasets.providers.observations.base import Station

_REAL = (
    "0167725300948462023010300496+41960-087932FM-16+0205KORD "
    "V0300705N00415000615MN0028165N5+00405+00205999999"
)


def _line(day=3, hh=18, mm=51, ceiling="00061", cq="5", vis="002816", vq="5", cavok="N", add=""):
    head = _REAL[:15] + f"202301{day:02d}{hh:02d}{mm:02d}" + _REAL[27:70]
    head += ceiling + cq + "M" + cavok + vis + vq + "N5" + _REAL[87:]
    assert len(head) == 105
    return head + "ADD" + add + "REMMET09201/02/23 METAR KORD"


def _row(line):
    stamp, vals = ic.parse_line(line)
    return stamp, dict(zip(ic.VARIABLES, vals))


def test_parse_layers_and_mandatory():
    add = "GA1085+000615999GA2084+003055999GF1081806999999999999+999999999999"
    stamp, r = _row(_line(add=add))
    assert stamp == "202301031851"
    assert (r["sky_cover_1"], r["sky_base_1"]) == (8.0, 61.0)
    assert (r["sky_cover_2"], r["sky_base_2"]) == (8.0, 305.0)
    assert np.isnan(r["sky_cover_3"])
    assert r["ceiling"] == 61.0 and r["visibility"] == 2816.0 and r["cavok"] == 0.0
    assert r["total_cover"] == 8.0 and r["opaque_cover"] == 18.0


def test_missing_and_bad_quality_masked():
    add = "GA1993+999999999GA2083+001225999"
    _, r = _row(_line(ceiling="99999", vis="999999", add=add))
    assert np.isnan(r["ceiling"]) and np.isnan(r["visibility"])
    assert np.isnan(r["sky_cover_1"]) and np.isnan(r["sky_base_1"])
    assert np.isnan(r["sky_cover_2"])  # coverage quality 3 = erroneous
    assert r["sky_base_2"] == 122.0
    _, r = _row(_line(cq="3"))
    assert np.isnan(r["ceiling"])


def test_cavok_and_short_line():
    _, r = _row(_line(cavok="Y"))
    assert r["cavok"] == 1.0
    assert ic.parse_line("too short") is None


def test_remarks_do_not_leak_into_layers():
    line = _line(add="GA1021+003055999") + " GA3085+000615999"
    _, r = _row(line)
    assert np.isnan(r["sky_cover_3"])


def test_hourly_last_whole_row():
    a = _line(mm=5, add="GA1081+000615999GA2084+003055999")
    b = _line(mm=53, add="GA1021+009145999")
    df = ic.parse_cloud_text("\n".join([b, a, "junk"]))
    assert len(df) == 1 and df.index[0] == pd.Timestamp("2023-01-03 18:00")
    assert df.iloc[0]["sky_base_1"] == 914.0
    assert np.isnan(df.iloc[0]["sky_cover_2"])  # layer 2 of the earlier report not mixed in


def test_roster_filter():
    hist = pd.DataFrame(
        {
            "USAF": ["1", "2", "3", "4"],
            "WBAN": ["9"] * 4,
            "STATION NAME": list("abcd"),
            "ICAO": ["KAAA", None, "EGLL", "YSSY"],
            "LAT": ["40", "40", "51.5", "-33.9"],
            "LON": ["-100", "-100", "-0.4", "151"],
            "ELEV(M)": ["10", "10", "9999.0", "5"],
            "END": ["20260101", "20260101", "20260101", "20260101"],
        }
    )
    got = ic.roster_from_history(hist, ic.REGIONS["conus_europe"])
    assert [s.id for s in got] == ["1-9", "3-9"] and got[1].elevation is None
    assert len(ic.roster_from_history(hist, None)) == 3
    hist.loc[0, "END"] = "20050101"
    assert [s.id for s in ic.roster_from_history(hist, None)] == ["3-9", "4-9"]


@pytest.mark.usefixtures("local_config")
def test_provider_end_to_end(monkeypatch, local_config):
    stations = [Station(id="725300-94846", latitude=41.9, longitude=-87.9), Station(id="000000-1")]
    prov = ic.ISDCloudProvider(config=local_config, stations=stations)
    key = prov.year_key(stations[0], 2023)
    monkeypatch.setattr(prov, "year_keys", lambda year: {key})
    text = _line(add="GA1081+000615999") + "\n"

    class _FS:
        def open(self, k, mode):
            import io

            return io.BytesIO(gzip.compress(text.encode()))

    monkeypatch.setattr(ic, "_s3", lambda: _FS())
    it = pd.Timestamp("2023-01-01")
    assert prov.run_partition(it)
    ds = prov.get_icechunk_repo()
    import xarray as xr

    out = xr.open_zarr(ds.readonly_session("main").store, consolidated=False)
    assert out.attrs["license"].startswith("NOAA data")
    v = out["sky_base_1"].sel(time="2023-01-03T18:00")
    assert float(v.sel(station="725300-94846")) == 61.0
    assert np.isnan(float(v.sel(station="000000-1")))
    assert out.sizes["time"] == 31 * 24

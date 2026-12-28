"""Offline tests for the GHCNh append to the isd_cloud store."""

import gzip

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.observations import isd_cloud as ic
from planetary_datasets.providers.observations import isd_cloud_ghcnh as gh
from planetary_datasets.providers.observations.base import Station

HEAD = [
    "DATE",
    "visibility",
    "visibility_Quality_Code",
    "ceiling_height",
    "ceiling_height_Measurement_Code",
    "ceiling_height_Quality_Code",
    "sky_condition",
    "sky_condition_Quality_Code",
    "REM",
    "sky_cover_layer_1",
    "sky_cover_layer_baseht_1",
    "sky_cover_layer_1_Quality_Code",
    "sky_cover_layer_2",
    "sky_cover_layer_baseht_2",
    "sky_cover_layer_2_Quality_Code",
    "sky_cover_summation_1",
    "sky_cover_summation_baseht_1",
    "sky_cover_summation_1_Quality_Code",
]


def psv(rows):
    lines = ["|".join(HEAD)]
    for row in rows:
        lines.append("|".join(str(row.get(c, "")) for c in HEAD))
    return "\n".join(lines) + "\n"


def parse(rows):
    return gh.parse_ghcnh_text(psv(rows))


def test_layers_units_and_hour_binning():
    out = parse(
        [
            dict(DATE="2026-01-03T18:20:00", visibility="1.0", visibility_Quality_Code="1"),
            dict(
                DATE="2026-01-03T18:51:00",
                visibility="2.816",
                visibility_Quality_Code="5",
                ceiling_height="61",
                ceiling_height_Measurement_Code="M;N",
                ceiling_height_Quality_Code="1",
                sky_condition="08;18;08",
                sky_condition_Quality_Code="1;1",
                sky_cover_layer_1="OVC:08",
                sky_cover_layer_baseht_1="61",
                sky_cover_layer_1_Quality_Code="1",
                sky_cover_layer_2="BKN:07",
                sky_cover_layer_baseht_2="305",
                sky_cover_layer_2_Quality_Code="1",
            ),
        ]
    )
    assert list(out.index) == [pd.Timestamp("2026-01-03 18:00")]
    r = out.iloc[0]
    assert (r.sky_cover_1, r.sky_base_1, r.sky_cover_2, r.sky_base_2) == (8, 61, 7, 305)
    assert r.visibility == 2816 and r.ceiling == 61 and r.cavok == 0
    assert (r.total_cover, r.opaque_cover) == (8, 18)
    assert np.isnan(r.sky_cover_5) and np.isnan(r.sky_base_6) and r.source == 1


def test_summation_layers_used_when_no_discrete_layers():
    out = parse(
        [
            dict(
                DATE="2026-01-03T07:51:00",
                sky_cover_summation_1="BKN:07;",
                sky_cover_summation_baseht_1="1829",
                sky_cover_summation_1_Quality_Code="1",
            ),
            dict(
                DATE="2026-01-03T08:51:00",
                sky_cover_summation_1="CLR:00;",
                sky_cover_summation_1_Quality_Code="1",
            ),
        ]
    )
    assert out.sky_cover_1.tolist() == [7.0, 0.0]
    assert out.sky_base_1.iloc[0] == 1829 and np.isnan(out.sky_base_1.iloc[1])


def test_bad_quality_masked_and_cavok_from_report_text():
    out = parse(
        [
            dict(
                DATE="2026-01-03T01:00:00",
                visibility="9.999",
                visibility_Quality_Code="3",
                ceiling_height="500",
                ceiling_height_Quality_Code="7",
                sky_cover_layer_1="FEW:02",
                sky_cover_layer_baseht_1="500",
                sky_cover_layer_1_Quality_Code="2",
            ),
            dict(DATE="2026-01-03T02:00:00", REM="MET012METAR LFPG 030200Z 24005KT CAVOK 05/02"),
            dict(DATE="2026-01-03T03:00:00", ceiling_height_Measurement_Code=";Y"),
        ]
    )
    first = out.iloc[0]
    assert np.isnan(first.visibility) and np.isnan(first.ceiling) and np.isnan(first.sky_cover_1)
    assert out.cavok.tolist() == [0.0, 1.0, 1.0]


def test_map_stations_by_icao_and_latest_record():
    history = pd.DataFrame(
        {
            "USAF": ["725033", "725053", "037720", "111111"],
            "WBAN": ["94728", "94728", "99999", "99999"],
            "ICAO": ["KNYC", "KNYC", "EGLL", "ZZZZ"],
            "LAT": ["40.779", "40.779", "51.478", "10.0"],
            "LON": ["-73.969", "-73.969", "-0.461", "10.0"],
            "END": ["19971231", "20250827", "20250824", "20250801"],
        }
    )
    listing = pd.DataFrame(
        {
            "GHCN_ID": ["USW00094728", "UKI0000EGLL", "XX0000ZZZZ"],
            "LATITUDE": [40.7789, 51.4775, 50.0],
            "LONGITUDE": [-73.9692, -0.4614, 50.0],
            "ICAO": ["KNYC", "EGLL", "ZZZZ"],
        }
    )
    ids = ["725033-94728", "725053-94728", "037720-99999", "111111-99999"]
    got = gh.map_stations(history, listing, ids)
    assert got == {"725053-94728": "USW00094728", "037720-99999": "UKI0000EGLL"}


def _isd_line(hh):
    real = (
        "0167725300948462023010300496+41960-087932FM-16+0205KORD "
        "V0300705N00415000615MN0028165N5+00405+00205999999"
    )
    head = real[:15] + f"2023013{1}{hh:02d}5100"[:12] + real[27:70] + "00061" + "5" + "M" + "N"
    head += "002816" + "5" + "N5" + real[87:]
    return head + "ADDGA1081+000615999REMMET0"


@pytest.mark.usefixtures("local_config")
def test_append_to_isd_store(monkeypatch, local_config):
    import xarray as xr

    stations = [Station(id="725300-94846", latitude=41.9, longitude=-87.9), Station(id="000000-1")]
    base = ic.ISDCloudProvider(config=local_config, stations=stations)
    key = base.year_key(stations[0], 2023)
    monkeypatch.setattr(base, "year_keys", lambda year: {key})

    class _FS:
        def open(self, k, mode):
            import io

            return io.BytesIO(gzip.compress((_isd_line(5) + "\n").encode()))

    monkeypatch.setattr(ic, "_s3", lambda: _FS())
    assert base.run_partition(pd.Timestamp("2023-01-01"))

    prov = gh.ISDCloudGHCNhProvider(config=local_config, stations=stations, end="2023-02-10T23:00")
    prov._ghcn_ids = {"725300-94846": "USW00094846"}
    text = psv(
        [
            dict(
                DATE="2023-02-03T04:51:00",
                visibility="4.0",
                visibility_Quality_Code="1",
                sky_cover_layer_1="SCT:04",
                sky_cover_layer_baseht_1="900",
                sky_cover_layer_1_Quality_Code="1",
            )
        ]
    )
    import io

    buf = io.BytesIO()
    pd.read_csv(io.StringIO(text), sep="|", dtype=str).to_parquet(buf)
    monkeypatch.setattr(prov, "_get", lambda url: buf.getvalue())
    assert prov.run_partition(pd.Timestamp("2023-02-01"))
    prov.annotate("2023-02-01T00", "2023-02-10T23")

    out = xr.open_zarr(prov.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    assert out.sizes["time"] == 31 * 24 + 10 * 24
    cell = out.sel(station="725300-94846", time="2023-02-03T04:00")
    assert float(cell["sky_base_1"]) == 900 and float(cell["visibility"]) == 4000
    assert int(cell["source"]) == 1
    assert int(out["source"].sel(station="725300-94846", time="2023-01-03T05:00")) == 0
    assert int(out["source"].sel(station="000000-1", time="2023-02-03T04:00")) == 0
    assert "ghcnh_range" in out.attrs


def test_empty_station_year_is_skipped_not_fatal(local_config):
    df = parse([])
    assert df.empty and isinstance(df.index, pd.DatetimeIndex)
    prov = gh.ISDCloudGHCNhProvider(config=local_config, stations=[Station(id="1-1")])
    path = local_config.data_dir / "empty.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path)
    assert prov.read_station(path, Station(id="1-1"), pd.Timestamp("2026-01-01")) is None

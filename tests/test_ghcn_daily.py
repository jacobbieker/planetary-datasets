"""Offline tests for the GHCN-Daily provider: synthetic element tables and station list."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from helpers import read_store as stored
from planetary_datasets.providers.observations import ghcn_daily as gd


def _line(sid, lat, lon, elev, state, name, gsn="", wmo=""):
    return f"{sid:<11} {lat:8.4f} {lon:9.4f} {elev:6.1f} {state:<2} {name:<30} {gsn:<3} {'':<3} {wmo:<5}\n"


STATIONS = (
    _line("USW00023183", 33.4278, -112.0036, 331.0, "AZ", "PHOENIX AP", "GSN", wmo="72278")
    + _line("GM000010147", 53.5333, 9.9833, 11.0, "", "HAMBURG FUHLSBUETTEL", "GSN", wmo="10147")
    + _line("XX000000001", 10.0, 20.0, -999.9, "", "NO ELEVATION")
)


def table(rows):
    """Rows of (id, date, value, m_flag, q_flag) as a GHCN-D element table."""
    return pd.DataFrame(rows, columns=["ID", "DATE", "DATA_VALUE", "M_FLAG", "Q_FLAG"])


@pytest.fixture
def stations(tmp_path):
    path = tmp_path / "ghcnd-stations.txt"
    path.write_text(STATIONS)
    return gd.read_stations(path)


def test_station_list_parses_non_us_and_missing_elevation(stations):
    assert stations.loc["GM000010147", "latitude"] == pytest.approx(53.5333)
    assert stations.loc["GM000010147", "station_name"] == "HAMBURG FUHLSBUETTEL"
    assert stations.loc["USW00023183", "wmo_id"] == "72278"
    assert np.isnan(stations.loc["XX000000001", "elevation"])


def test_month_rows_units_flags_and_trace(stations):
    tables = {
        "PRCP": table(
            [
                ("USW00023183", "20200201", 125, None, None),
                ("USW00023183", "20200202", 0, "T", None),
                ("GM000010147", "20200201", 40, None, "G"),  # failed QC: dropped
                ("GM000010147", "20200202", 22, None, None),
            ]
        ),
        "TMAX": table([("GM000010147", "20200202", -15, None, None)]),
    }
    ds = gd.month_rows(tables, stations)
    assert ds.sizes["time"] == 3
    rows = {
        (str(t)[:10], s): i for i, (t, s) in enumerate(zip(ds.time.values, ds.station_id.values))
    }
    us1 = rows[("2020-02-01", "USW00023183")]
    assert float(ds.prcp[us1]) == pytest.approx(12.5)
    assert bool(ds.prcp_trace[rows[("2020-02-02", "USW00023183")]])
    de2 = rows[("2020-02-02", "GM000010147")]
    assert float(ds.tmax[de2]) == pytest.approx(-1.5)
    assert float(ds.prcp[de2]) == pytest.approx(2.2)
    assert ("2020-02-01", "GM000010147") not in rows
    assert float(ds.latitude[de2]) == pytest.approx(53.5333, abs=1e-3)
    assert "CC0" in ds.attrs["license"]
    assert np.all(np.diff(ds.time.values) >= np.timedelta64(0, "ns"))


def test_no_observations_raises(stations):
    with pytest.raises(ValueError):
        gd.month_rows({"PRCP": table([])}, stations)


def test_run_partition_round_trip(tmp_path, local_config, monkeypatch):
    stations_path = tmp_path / "in" / "ghcnd-stations.txt"
    stations_path.parent.mkdir()
    stations_path.write_text(STATIONS)
    prcp = tmp_path / "in" / "PRCP_202002.parquet"
    table(
        [
            ("USW00023183", "20200201", 125, None, None),
            ("GM000010147", "20200215", 22, None, None),
            ("GM000010147", "20200301", 99, None, None),  # outside the month
        ]
    ).to_parquet(prcp)
    provider = gd.GHCNDailyProvider()
    monkeypatch.setattr(
        provider, "fetch", lambda it, temp_dir=None, **k: [str(stations_path), str(prcp)]
    )
    when = pd.Timestamp("2020-02-01")
    assert provider.run_partition(when)
    assert not provider.run_partition(when)
    ds = stored(provider)
    assert ds.sizes["time"] == 2
    assert set(ds.station_id.values) == {"USW00023183", "GM000010147"}
    assert provider.store_prefix == "bkr/obs/ghcn_daily.icechunk"


def test_months_that_are_not_whole_chunks_still_append(tmp_path, local_config, monkeypatch):
    monkeypatch.setattr(gd.GHCNDailyProvider, "chunk_rows", 2)
    monkeypatch.setattr(gd, "CHUNK_ROWS", 2)
    stations_path = tmp_path / "in" / "ghcnd-stations.txt"
    stations_path.parent.mkdir()
    stations_path.write_text(STATIONS)
    months = {
        "2020-02-01": [("USW00023183", f"202002{d:02d}", 10 * d, None, None) for d in (1, 2, 3)],
        "2020-03-01": [
            ("GM000010147", f"202003{d:02d}", 5 * d, None, None) for d in (1, 2, 3, 4, 5)
        ],
    }
    provider = gd.GHCNDailyProvider()
    for month, rows in months.items():
        path = tmp_path / "in" / f"PRCP_{month}.parquet"
        table(rows).to_parquet(path)
        monkeypatch.setattr(
            provider, "fetch", lambda it, temp_dir=None, p=path, **k: [str(stations_path), str(p)]
        )
        assert provider.run_partition(pd.Timestamp(month))
    ds = stored(provider)
    assert ds.sizes["time"] == 8
    assert float(ds.prcp[7]) == pytest.approx(2.5)


def test_every_element_variable_is_emitted_and_appends_keep_later_variables(
    tmp_path, local_config, stations, monkeypatch
):
    only_prcp = gd.month_rows({"PRCP": table([("USW00023183", "20200201", 10, None, None)])}, stations)
    for name, _, _ in gd.ELEMENTS.values():
        assert name in only_prcp
    assert np.isnan(only_prcp["tmax"].values).all()

    stations_path = tmp_path / "in" / "ghcnd-stations.txt"
    stations_path.parent.mkdir()
    stations_path.write_text(STATIONS)
    months = {
        "2020-02-01": {"PRCP": [("USW00023183", "20200201", 10, None, None)]},
        "2020-03-01": {
            "PRCP": [("GM000010147", "20200301", 20, None, None)],
            "TMAX": [("GM000010147", "20200301", 50, None, None)],
        },
    }
    provider = gd.GHCNDailyProvider()
    for month, elements in months.items():
        paths = []
        for element, rows in elements.items():
            path = tmp_path / "in" / f"{element}_{month}.parquet"
            table(rows).to_parquet(path)
            paths.append(str(path))
        monkeypatch.setattr(
            provider, "fetch", lambda it, temp_dir=None, p=paths, **k: [str(stations_path), *p]
        )
        assert provider.run_partition(pd.Timestamp(month))
    ds = stored(provider)
    assert ds.sizes["time"] == 2
    assert np.isnan(ds.tmax.values[0])
    assert float(ds.tmax.values[1]) == pytest.approx(5.0)

"""Offline tests for the GHCNh station archive provider."""

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.observations import ghcnh_archive as archive


def _raw() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "DATE": [
                "2024-01-01T00:20:00",
                "2024-01-01T00:51:00",
                "2024-01-01T01:51:00",
                "bad",
            ],
            "temperature": [5.0, 6.1, 99.0, 1.0],
            "temperature_Quality_Code": ["5", "5", "3", "5"],
            "wind_speed": [1.0, np.nan, 2.0, 3.0],
            "wind_speed_Quality_Code": ["5", None, "1", "5"],
            "wind_direction": ["250", "250", "999", "0"],
            "visibility": ["16.093", "16.093", None, None],
            "sky_condition": ["04;;", "04;;", "00;;", None],
            "sky_condition_Quality_Code": ["4;", "4;", "1;", None],
            "sky_cover_layer_1": [None, None, None, None],
            "sky_cover_summation_1": ["OVC:08;", "BKN:07;07", "CLR:00;", None],
            "sky_cover_summation_baseht_1": ["1463", "1500", None, None],
            "sky_cover_summation_1_Quality_Code": ["5", "5", "5", None],
        }
    )


def test_parse_puts_reports_on_the_hour_with_last_valid_value():
    frame = archive.parse_ghcnh(_raw())
    assert list(frame.index) == [pd.Timestamp("2024-01-01 00:00"), pd.Timestamp("2024-01-01 01:00")]
    first = frame.iloc[0]
    assert first["temperature"] == pytest.approx(6.1)
    # The last report in the hour has no wind speed, so the earlier valid one stands.
    assert first["wind_speed"] == pytest.approx(1.0)
    assert first["sky_cover_1"] == 7
    assert first["sky_base_1"] == 1500
    assert first["total_cover"] == 4
    assert first["visibility"] == pytest.approx(16.093)


def test_parse_masks_suspect_and_erroneous_values():
    frame = archive.parse_ghcnh(_raw())
    assert np.isnan(frame.iloc[1]["temperature"])
    assert frame.iloc[1]["wind_speed"] == 2.0
    assert frame.iloc[1]["wind_direction"] == 999


def test_parse_prefers_discrete_layers_over_summation():
    raw = (
        _raw()
        .iloc[:1]
        .assign(
            sky_cover_layer_1="FEW:02",
            sky_cover_layer_baseht_1="300",
            sky_cover_layer_1_Quality_Code="5",
        )
    )
    frame = archive.parse_ghcnh(raw)
    assert frame.iloc[0]["sky_cover_1"] == 2
    assert frame.iloc[0]["sky_base_1"] == 300


def test_parse_of_nothing_is_empty():
    frame = archive.parse_ghcnh(pd.DataFrame({"DATE": ["bad"]}))
    assert frame.empty
    assert list(frame.columns) == list(archive.VARIABLES)


def test_read_roster_sorts_and_drops_duplicates():
    text = (
        "GHCN_ID,LATITUDE,LONGITUDE,ELEVATION,STATE,NAME,GSN,(US)HCN_(US)CRN,WMO_ID,ICAO,ISO_CODE\n"
        "B1,1.5,2.5,3.0,,Beta,,,,,XX\n"
        "A1,10,20,30,,Alpha,,,12345,KAAA,XX\n"
        "B1,1.5,2.5,3.0,,Beta,,,,,XX\n"
    )
    roster = archive.read_roster(text)
    assert roster["GHCN_ID"].tolist() == ["A1", "B1"]
    assert roster["LATITUDE"].tolist() == [10.0, 1.5]


def _provider(local_config, monkeypatch, files):
    roster = archive.read_roster(
        "GHCN_ID,LATITUDE,LONGITUDE,ELEVATION,STATE,NAME,GSN,(US)HCN_(US)CRN,WMO_ID,ICAO,ISO_CODE\n"
        + "".join(f"S{i:04d},{i},{i},0,,N{i},,,,,XX\n" for i in range(5))
    )
    monkeypatch.setattr(archive, "STATION_BLOCK", 2)
    monkeypatch.setattr(archive, "read_roster", lambda text=None: roster)
    monkeypatch.setattr(archive, "list_year", lambda year: set(files))

    def read(station_id, year):
        hours = pd.date_range(f"{year}-03-01", periods=3, freq="h")
        frame = pd.DataFrame(np.nan, index=hours, columns=list(archive.VARIABLES), dtype="float32")
        frame["temperature"] = float(station_id[1:])
        return frame

    monkeypatch.setattr(archive, "read_station_year", read)
    return archive.GHCNHourlyArchiveProvider(config=local_config, first_year=2023, last_year=2024)


def test_blocks_are_written_out_of_order_and_resumed(local_config, monkeypatch):
    import xarray as xr

    provider = _provider(local_config, monkeypatch, {"S0000", "S0003", "S0004"})
    assert provider.run_partition(pd.Timestamp("2024-06-01")) is True
    assert provider.run_partition(pd.Timestamp("2023-06-01")) is True
    # Everything is already committed, so nothing is rewritten.
    assert provider.run_partition(pd.Timestamp("2024-06-01")) is False

    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert ds.sizes["station"] == 5
    assert ds["block_done"].values.tolist() == [[1, 1, 1], [1, 1, 1]]
    march = ds["temperature"].sel(time="2024-03-01 00:00").values
    assert march[0] == 0 and march[3] == 3 and march[4] == 4
    assert np.isnan(march[1]) and np.isnan(march[2])
    assert ds["temperature"].sel(time="2023-03-01 02:00").values[4] == 4

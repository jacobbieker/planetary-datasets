"""Energinet provider, offline: synthetic API rows."""

from planetary_datasets.providers import energinet as m


def test_area_dataset_pivot():
    rows = [
        {"HourUTC": "2026-01-01T00:00:00", "HourDK": "x", "PriceArea": "DK1", "TotalLoad": "5"},
        {"HourUTC": "2026-01-01T01:00:00", "HourDK": "x", "PriceArea": "DK2", "TotalLoad": None},
    ]
    ds = m.to_dataset(rows, m.DATASETS["balance"])
    assert ds.sizes == {"time": 2, "area": 2}
    assert float(ds["TotalLoad"].sel(area="DK1").isel(time=0)) == 5.0
    assert ds["TotalLoad"].isnull().sum() == 3


def test_forecast_long_to_wide():
    rows = [
        {
            "HourUTC": "2026-01-01T00:00:00",
            "PriceArea": "DK1",
            "ForecastType": "Onshore Wind",
            "ForecastCurrent": 7.0,
            "TimestampUTC": "t",
        },
        {
            "HourUTC": "2026-01-01T00:00:00",
            "PriceArea": "DK1",
            "ForecastType": "Solar",
            "ForecastCurrent": 2.0,
            "TimestampUTC": "t",
        },
    ]
    ds = m.to_dataset(rows, m.DATASETS["forecasts"])
    assert float(ds["ForecastCurrent_onshore_wind"].sel(area="DK1").isel(time=0)) == 7.0
    assert float(ds["ForecastCurrent_solar"].sel(area="DK1").isel(time=0)) == 2.0


def test_system_now_no_area():
    rows = [{"Minutes1UTC": "2026-01-01T00:02:00", "Minutes1DK": "x", "SolarPower": 3}]
    ds = m.to_dataset(rows, m.DATASETS["system_now"])
    assert ds.sizes == {"time": 1} and float(ds["SolarPower"].sel(time="2026-01-01T00:02")) == 3.0


def test_partitions_wait_for_lag():
    p = m.EnerginetProvider.__new__(m.EnerginetProvider)
    p.spec = m.DATASETS["balance"]
    assert len(p.partitions("2026-10-01", "2026-12-02")) == 1

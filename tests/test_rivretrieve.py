"""Offline tests for the RivRetrieve river-gauge store: the agency rows are synthetic."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import rivretrieve
from planetary_datasets.providers.observations.rivretrieve import (
    GROUPS,
    TERMS,
    RivRetrieveProvider,
    open_rivretrieve,
    period_bounds,
    period_label,
    terms_for,
)


def make_rows(provider: str, days: list[str]) -> pd.DataFrame:
    rows = []
    for station, lat in (("A1", 10.0), ("B2", 20.0)):
        for quantity, unit in (("discharge", "m3/s"), ("stage", "m")):
            for i, day in enumerate(days):
                rows.append(
                    {
                        "time": pd.Timestamp(day),
                        "station_id": station,
                        "series_id": f"{station}-{quantity}",
                        "product_id": f"{quantity}_raw",
                        "variant": "",
                        "frequency": "PT1H",
                        "statistic": None,
                        "quantity": quantity,
                        "source_unit": unit,
                        "unit": unit,
                        "time_zone": "+00:00",
                        "time_basis": "utc",
                        "value": float(i + (0 if quantity == "stage" else 100)),
                        "quality": "flag=ok" if i else "",
                        "station_name": f"Station {station}",
                        "water_body_name": None,
                        "latitude": lat,
                        "longitude": 5.0,
                        "crs": "EPSG:4326",
                        "drainage_area_km2": 123.0 if station == "A1" else None,
                        "elevation_m": None,
                        "elevation_datum": None,
                    }
                )
    frame = pd.DataFrame(rows)
    frame["provider_id"] = provider
    frame["licence"] = TERMS[provider].licence
    frame["series_key"] = provider + "|" + frame["station_id"] + "|" + frame["series_id"]
    return frame


@pytest.fixture
def agency(monkeypatch, local_config):
    calls = []

    def fake(provider, start, end):
        calls.append((provider, start, end))
        days = [d for d in pd.date_range(start, end) if d.day <= 3]
        return make_rows(provider, [f"{d:%Y-%m-%d}T00:00" for d in days])

    monkeypatch.setattr(rivretrieve, "provider_rows", fake)
    return calls


def test_a_provider_without_redistribution_rights_is_refused():
    assert not TERMS["cl_dga"].mirror
    with pytest.raises(ValueError, match="not mirrored"):
        RivRetrieveProvider("cl_dga")
    with pytest.raises(ValueError, match="no terms recorded"):
        terms_for("nowhere")


def test_every_refused_provider_says_why():
    for name, terms in TERMS.items():
        assert terms.window in ("M", "Y"), name
        if not terms.mirror:
            assert terms.note, name


def test_periods():
    assert period_label(pd.Timestamp("2024-03-15"), "Y") == "2024"
    assert period_label(pd.Timestamp("2024-03-15"), "M") == "2024-03"
    assert period_bounds("2024-02", "M") == (pd.Timestamp("2024-02-01"), pd.Timestamp("2024-02-29"))
    assert period_bounds("2023", "Y") == (pd.Timestamp("2023-01-01"), pd.Timestamp("2023-12-31"))


def test_a_period_is_written_once_and_read_back(agency):
    provider = RivRetrieveProvider("is_imo")
    month = pd.Timestamp("2024-03-01")
    assert provider.run_partition(month)
    assert not provider.run_partition(month)
    assert len(agency) == 1
    repo = provider.get_icechunk_repo()
    for group in GROUPS:
        assert "is_imo/2024-03" in multidim.ledger(repo, group)

    discharge = open_rivretrieve("2024-03-01", "2024-04-01", "discharge", repo=repo)
    assert discharge.sizes["observation"] == 6
    assert set(discharge["station_id"].values) == {"A1", "B2"}
    assert set(discharge["provider_id"].values) == {"is_imo"}
    assert sorted(set(discharge["value"].values)) == [100.0, 101.0, 102.0]
    assert sorted(set(discharge["quality"].values)) == ["", "flag=ok"]
    a1 = discharge.isel(observation=np.flatnonzero(discharge["station_id"].values == "A1"))
    assert float(a1["drainage_area_km2"].values[0]) == 123.0
    assert np.isnan(discharge["elevation_m"].values).all()
    assert stage_count(repo) == 6
    south = open_rivretrieve("2024-03-01", "2024-04-01", "stage", bbox=(0, 15, 10, 25), repo=repo)
    assert set(south["station_id"].values) == {"B2"}


def stage_count(repo) -> int:
    return open_rivretrieve("2024-03-01", "2024-04-01", "stage", repo=repo).sizes["observation"]


def test_a_second_period_adds_rows_and_no_duplicate_series(agency):
    provider = RivRetrieveProvider("is_imo")
    provider.run_partition(pd.Timestamp("2024-03-01"))
    provider.run_partition(pd.Timestamp("2024-04-01"))
    repo = provider.get_icechunk_repo()
    out = open_rivretrieve("2024-03-01", "2024-05-01", "discharge", repo=repo)
    assert out.sizes["observation"] == 12
    import zarr

    series = zarr.open_group(repo.readonly_session("main").store, path="discharge", mode="r")
    assert series["series_key"].shape == (2,)


def test_missing_periods_are_listed_once_per_period(agency):
    provider = RivRetrieveProvider("is_imo")
    desired = pd.date_range("2024-03-01", "2024-04-30", freq="D")
    assert len(provider.missing_timesteps(desired)) == 2
    provider.run_range(desired)
    assert provider.missing_timesteps(desired) == []


def test_a_period_that_has_not_settled_is_not_read(agency):
    provider = RivRetrieveProvider("is_imo")
    assert provider.fetch(pd.Timestamp.now("UTC").tz_localize(None)) == []
    assert agency == []


def test_a_period_without_values_is_recorded_empty(monkeypatch, local_config):
    monkeypatch.setattr(rivretrieve, "provider_rows", lambda *a: pd.DataFrame())
    provider = RivRetrieveProvider("is_imo")
    assert not provider.run_partition(pd.Timestamp("2024-03-01"))
    assert "is_imo/2024-03" in multidim.ledger(provider.get_icechunk_repo(), "discharge")

"""SkyLines flights and tracks: decoding and privacy, offline."""

from __future__ import annotations

import numpy as np
import pandas as pd

from planetary_datasets.providers.observations import skylines

SALT = b"test-salt"


def _encode(values: list[int]) -> str:
    out = ""
    for v in values:
        v = ~(v << 1) if v < 0 else v << 1
        while v >= 32:
            out += chr((32 | (v & 31)) + 63)
            v >>= 5
        out += chr(v + 63)
    return out


def _flight(i=1, takeoff="2020-06-15T10:00:00+00:00"):
    return {
        "id": i,
        "pilot": {"id": 77, "name": "Some Pilot"},
        "copilot": None,
        "club": {"id": 3, "name": "Some Club"},
        "model": {"id": 1, "name": "LS 6", "index": 111, "type": "glider"},
        "registration": "D-1234",
        "competitionId": "AB",
        "scoreDate": "2020-06-15",
        "takeoffTime": takeoff,
        "landingTime": "2020-06-15T15:00:00+00:00",
        "takeoffAirport": {"id": 1, "name": "Field", "countryCode": "DE"},
        "landingAirport": None,
        "distance": 300000,
        "score": 250.5,
        "igcFile": {"filename": "2020-06-15_some_pilot.igc", "owner": {"name": "Some Pilot"}},
    }


def test_decode_track_round_trip():
    """Positions, times and altitudes decode from the delta encoding."""
    lat, lon = [4765538, 4765540, 4765600], [1123121, 1123100, 1123150]
    pts = [x for pair in zip(_delta(lat), _delta(lon)) for x in pair]
    trace = {
        "points": _encode(pts),
        "barogram_t": _encode(_delta([36000, 36010, 36025])),
        "barogram_h": _encode(_delta([650, 700, 720])),
    }
    df = skylines.decode_track(trace, pd.Timestamp("2020-06-15"))
    assert len(df) == 3
    assert np.allclose(df["latitude"], np.array(lat) / 1e5)
    assert df["time"].iloc[0] == np.datetime64("2020-06-15T10:00:00")
    assert df["altitude"].tolist() == [650, 700, 720]


def _delta(x):
    """Delta-encode a series."""
    return [x[0]] + [b - a for a, b in zip(x, x[1:])]


def test_flights_hash_ids_and_drop_names():
    """Names, club, registration and file names never reach the store."""
    ds = skylines.flights_to_dataset([_flight(1), _flight(2)], SALT)
    text = str(ds) + str(ds.attrs) + "".join(str(ds[v].values.tolist()) for v in ds.variables)
    for secret in ("Some Pilot", "Some Club", "D-1234", "some_pilot", "igc"):
        assert secret not in text
    assert "pilot" not in " ".join(ds.data_vars) or "pilot_hash" in ds
    assert ds["pilot_hash"].values[0] == ds["pilot_hash"].values[1] != ""
    assert ds.attrs["license"].startswith("ODC-BY")
    assert ds["landing_airport"].values[0] == ""


def test_row_time_falls_back_to_score_date():
    """A take-off on another day than the score date uses the score date."""
    off_day = _flight(takeoff="2020-06-14T23:50:00+00:00")
    assert skylines.flight_row_time(off_day) == pd.Timestamp("2020-06-15")
    assert skylines.flight_row_time(_flight()) == pd.Timestamp("2020-06-15T10:00")


def test_provider_round_trip(local_config, monkeypatch):
    """A month of flights writes to a local store."""
    monkeypatch.setattr(skylines, "skylines_salt", lambda config=None: b"x")
    monkeypatch.setattr(
        skylines,
        "_get",
        lambda path, params=None, **k: (
            {"flights": [_flight(1), _flight(2)]} if "date/2020-06-15" in path else {"flights": []}
        ),
    )
    monkeypatch.setattr(skylines, "REQUEST_GAP", 0)
    provider = skylines.SkylinesFlightProvider(config=local_config)
    assert provider.run_partition(pd.Timestamp("2020-06-01"))

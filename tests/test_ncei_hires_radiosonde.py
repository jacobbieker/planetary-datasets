"""Offline tests for the NCEI high-resolution radiosonde provider.

BUFR messages are replaced by dictionaries of key arrays, the shape ``eccodes``
returns them in, so no BUFR file or network is needed.
"""

from __future__ import annotations

import sys
import types

import numpy as np
import pandas as pd
import pytest
from helpers import read_store

from planetary_datasets.providers.observations import ncei_hires_radiosonde as hires

MISSING_INT = 2147483647
MISSING_FLOAT = -1e100


def make_message(
    levels: int = 400,
    launch=(2026, 11, 1, 11, 15, 0),
    block: int = 3,
    number: int = 808,
    surface_extra: bool = True,
) -> dict:
    """Key arrays of one native report: ``levels`` timed levels plus a termination block."""
    n = levels
    extra = 1 if surface_extra else 0
    offset = np.arange(n, dtype="float64")
    pressure = np.linspace(100000.0, 5000.0, n)
    lat_disp = np.linspace(0.0, 0.5, n)
    lon_disp = np.linspace(0.0, -0.7, n)
    message = {
        "timePeriod": np.concatenate([offset, [3000.0] * extra]),
        "extendedVerticalSoundingSignificance": np.concatenate([np.zeros(n), [18432.0] * extra]),
        "pressure": np.concatenate([pressure, [4000.0] * extra]),
        "nonCoordinateGeopotentialHeight": np.linspace(100.0, 20000.0, n),
        "latitudeDisplacement": np.concatenate([lat_disp, [0.51] * extra]),
        "longitudeDisplacement": np.concatenate([lon_disp, [-0.72] * extra]),
        "airTemperature": np.linspace(285.0, 215.0, n),
        "dewpointTemperature": np.linspace(280.0, 200.0, n),
        "windDirection": np.full(n, 90.0),
        "windSpeed": np.full(n, 10.0),
        "extendedDelayedDescriptorReplicationFactor": np.array([n]),
        "year": np.array([launch[0]]),
        "month": np.array([launch[1]]),
        "day": np.array([launch[2]]),
        "hour": np.array([launch[3]]),
        "minute": np.array([launch[4]]),
        "second": np.array([launch[5]]),
        "latitude": np.array([50.5, 50.4]),
        "longitude": np.array([-4.5, -4.4]),
        "blockNumber": np.array([block]),
        "stationNumber": np.array([number]),
        "heightOfStationGroundAboveMeanSeaLevel": np.array([103.0]),
        "radiosondeType": np.array([124]),
        "softwareVersionNumber": np.array(["MW41 2.21.0"]),
    }
    return message


def accessor(message: dict):
    def get(key: str):
        if key not in message:
            raise KeyError(key)
        return message[key]

    return get


def test_decode_report_levels_and_metadata():
    report = hires.decode_report(accessor(make_message()))
    assert report["station_id"] == "03808"
    assert report["launch_time"] == pd.Timestamp("2026-11-01T11:15:00")
    assert report["launch_latitude"] == 50.5
    assert report["main_levels"] == 400
    pressure = report["levels"]["pressure"]
    assert len(pressure) == 401
    # The termination block only carries time, flags, pressure and displacements.
    assert np.isnan(report["levels"]["airTemperature"][-1])
    assert report["radiosonde_type"] == 124


def test_decode_report_rejects_low_resolution():
    assert hires.decode_report(accessor(make_message(levels=150))) is None
    message = make_message()
    message["timePeriod"] = np.full(401, MISSING_INT)
    assert hires.decode_report(accessor(message)) is None
    assert hires.decode_report(accessor({})) is None


def test_decode_report_falls_back_to_station_position():
    message = make_message()
    message["latitude"] = np.array([MISSING_FLOAT, 51.0])
    message["longitude"] = np.array([MISSING_FLOAT, -3.0])
    report = hires.decode_report(accessor(message))
    assert (report["launch_latitude"], report["launch_longitude"]) == (51.0, -3.0)


def test_keep_longest_drops_the_partial_resend():
    full = hires.decode_report(accessor(make_message(levels=500)))
    partial = hires.decode_report(accessor(make_message(levels=350)))
    other = hires.decode_report(accessor(make_message(number=999)))
    kept = hires.keep_longest([partial, full, other])
    assert sorted(len(r["levels"]["pressure"]) for r in kept) == [401, 501]


def test_dataset_layout_and_derivations():
    reports = [
        hires.decode_report(accessor(make_message(launch=(2026, 11, 1, 12, 0, 0)))),
        hires.decode_report(accessor(make_message(launch=(2026, 11, 1, 11, 0, 0), number=1))),
    ]
    ds = hires.reports_to_dataset(reports)
    assert ds.sizes["time"] == 802
    stamps = ds["time"].values
    assert (np.diff(stamps.astype("int64")) >= 0).all()
    first = ds.isel(time=0)
    assert first["station_id"].item() == "03001"
    assert first["time_offset"].item() == 0
    assert first["pressure"].item() == pytest.approx(100000.0)
    # Wind from 090 deg at 10 m/s blows towards the west.
    mid = ds.isel(time=5)
    assert mid["u_wind"].item() == pytest.approx(-10.0, abs=1e-4)
    assert mid["v_wind"].item() == pytest.approx(0.0, abs=1e-4)
    assert ds["is_extra_level"].sum().item() == 2
    assert ds["latitude"].isel(time=0).item() == pytest.approx(50.5)
    assert ds["pressure"].attrs["units"] == "Pa"
    assert "license" in ds.attrs


def test_dataset_drops_empty_rows():
    message = make_message()
    for key in ("pressure", "airTemperature", "windSpeed", "nonCoordinateGeopotentialHeight"):
        message[key] = message[key].astype("float64")
    message["pressure"][10] = MISSING_FLOAT
    message["airTemperature"][10] = MISSING_FLOAT
    message["windSpeed"][10] = MISSING_FLOAT
    message["nonCoordinateGeopotentialHeight"][10] = MISSING_FLOAT
    ds = hires.reports_to_dataset([hires.decode_report(accessor(message))])
    assert ds.sizes["time"] == 400


class FakeEccodes(types.ModuleType):
    """Stands in for ``eccodes`` with a list of pre-decoded messages."""

    def __init__(self, messages):
        super().__init__("eccodes")
        self.messages = list(messages)
        self.released = 0

    def codes_bufr_new_from_file(self, handle):
        return self.messages.pop(0) if self.messages else None

    def codes_set(self, message, key, value):
        pass

    def codes_get(self, message, key):
        return 1

    def codes_get_array(self, message, key):
        return accessor(message)(key)

    def codes_release(self, message):
        self.released += 1


def test_read_reports_skips_low_resolution_and_bad_messages(tmp_path, monkeypatch):
    good = make_message()
    short = make_message(levels=100)
    broken = {"pressure": None}
    fake = FakeEccodes([short, good, broken])
    monkeypatch.setitem(sys.modules, "eccodes", fake)
    path = tmp_path / "BTEF00012026110100.DC1.DAT"
    path.write_bytes(b"BUFR")
    reports, count = hires.read_reports(path)
    assert count == 3
    assert len(reports) == 1
    assert fake.released == 3


def test_provider_end_to_end_on_local_store(local_config, tmp_path, monkeypatch):
    monkeypatch.setattr(hires, "CHUNK_ROWS", 500)
    provider = hires.NCEIHiresRadiosondeProvider()
    month = provider.month_dir(pd.Timestamp("2026-11-01"))
    month.mkdir(parents=True)
    (month / ".complete").touch()
    for name in (
        "BTEF00012026110100.DC1.DAT",
        "BTEF00012026110106.DC1.DAT",
        "BTEF00012026110200.DC1.DAT",
    ):
        (month / name).write_bytes(b"BUFR")
    messages = {
        "BTEF00012026110100.DC1.DAT": [make_message(), make_message(levels=350)],
        "BTEF00012026110106.DC1.DAT": [make_message(number=5, launch=(2026, 11, 1, 5, 30, 0))],
        "BTEF00012026110200.DC1.DAT": [make_message(launch=(2026, 11, 2, 11, 0, 0))],
    }

    def fake_read(path):
        found = [hires.decode_report(accessor(m)) for m in messages[path.rsplit("/", 1)[-1]]]
        found = [r for r in found if r is not None]
        for report in found:
            report["source_day"] = hires.source_day(path)
        return found, len(found)

    monkeypatch.setattr(hires, "read_reports", fake_read)
    day = pd.Timestamp("2026-11-01")
    assert len(provider.fetch(day)) == 2
    assert provider.missing_timesteps([day]) == [day]
    assert provider.run_partition(day)
    assert provider.missing_timesteps([day]) == []
    assert provider.missing_timesteps([pd.Timestamp("2026-10-31")]) == [pd.Timestamp("2026-10-31")]
    assert not provider.run_partition(day)
    assert provider.run_partition(pd.Timestamp("2026-11-02"))
    ds = read_store(provider)
    assert ds.sizes["observation"] == 3 * 401
    assert str(ds["source_day"].dtype).startswith("datetime64")
    assert set(ds["station_id"].values.tolist()) == {"03808", "03005"}
    assert provider.fetch(pd.Timestamp("2026-11-03")) == []

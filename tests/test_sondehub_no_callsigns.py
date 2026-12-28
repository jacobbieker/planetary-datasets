"""The v2 SondeHub flight store carries no amateur-radio callsigns. Offline."""

from __future__ import annotations

import numpy as np
import zarr

import sondehub_icechunk
import sondehub_t

CALLS = ["AB1CDE", "XY9ZZ-3"]


def _frames(serial: str, n: int = 12) -> list[dict]:
    return [
        {
            "datetime": f"2026-11-20T11:{m:02d}:00Z",
            "serial": serial,
            "lat": 50.1,
            "lon": 4.8,
            "alt": 500 + 10 * m,
            "type": "RS41",
            "uploader_callsign": CALLS[m % 2],
            "uploader_position": "1,2",
        }
        for m in range(n)
    ]


def test_callsign_like_serials():
    assert sondehub_t.callsign_like("G4ABC")
    assert sondehub_t.callsign_like("KB1XYZ-11")
    assert not sondehub_t.callsign_like("V1234567")
    assert not sondehub_t.callsign_like("123-4-56789")
    assert sondehub_t.callsign_like("X-AB1CDE-7", ["AB1CDE"])


def test_dataset_has_no_receiver_callsigns():
    ds = sondehub_t.to_dataset("V1234567", _frames("V1234567"), {}, False)
    assert ds is not None and ds.attrs["n_receivers"] == 2
    assert "receivers" not in ds.attrs
    assert not any(c in str(v) for v in ds.attrs.values() for c in CALLS)


def test_callsign_serial_flight_is_dropped():
    assert sondehub_t.to_dataset("G4ABC", _frames("G4ABC"), {}, False) is None


def test_store_has_no_callsigns_and_carries_licence(tmp_path):
    ds = sondehub_t.to_dataset("V1234567", _frames("V1234567"), {}, False)
    store = str(tmp_path / "v2.icechunk")
    writer = sondehub_icechunk.FlightWriter(store, index_every=1)
    assert writer.add(ds)
    writer.commit("test", force_index=True)
    repo = sondehub_icechunk.open_repo(store, create=False)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert "receivers" not in group
    assert group.attrs["license"] == "CC BY-SA 4.0"
    assert "SondeHub" in group.attrs["attribution"]
    for name in sondehub_icechunk.FLIGHT_STRS:
        if name in group:
            assert not any(c in str(v) for v in np.asarray(group[name][:]) for c in CALLS)

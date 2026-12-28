"""Offline tests for the SMAP L2 half-orbit index and in-place reader."""

import io

import h5py
import numpy as np
import pandas as pd

from planetary_datasets.providers.polar import smap_l2


def _entry(name, start, end, polygon):
    return {
        "producer_granule_id": name,
        "time_start": start,
        "time_end": end,
        "granule_size": "1.3",
        "polygons": [[polygon]],
        "links": [
            {"href": "https://x/doc.pdf", "rel": "http://esipfed.org/ns/fedsearch/1.1/metadata#"},
            {
                "href": f"https://n.example/{name}.h5",
                "rel": "http://esipfed.org/ns/fedsearch/1.1/data#",
            },
        ],
    }


NAMES = [
    "SMAP_L2_SM_P_NRT_12345_D_20261227T040000_R19240_001.h5",
    "SMAP_L2_SM_P_NRT_12344_A_20261227T010000_R19240_001.h5",
]


def test_index_day_sorted_and_antimeridian():
    entries = [
        _entry(
            NAMES[0], "2026-12-27T04:00:00.700Z", "2026-12-27T05:00:00Z", "10 170 20 -170 15 175"
        ),
        _entry(NAMES[1], "2026-12-27T01:00:00Z", "2026-12-27T02:00:00Z", "-5 10 5 20"),
    ]
    ds = smap_l2.index_day(pd.Timestamp("2026-12-27"), entries=entries)
    assert list(ds["granule"].values) == [NAMES[1], NAMES[0]]
    assert ds["orbit"].values.tolist() == [12344, 12345]
    assert ds["direction"].values.tolist() == ["A", "D"]
    assert ds["time"].values[1] == np.datetime64("2026-12-27T04:00:00")
    assert float(ds["east"][1]) == 190.0 and float(ds["west"][1]) == 170.0
    assert ds["href"].values[0].endswith(NAMES[1] + ".h5")


class _Store:
    def __init__(self, payload):
        self.payload = payload

    def get(self, path):
        return [self.payload]


def test_open_granule_roundtrip():
    buffer = io.BytesIO()
    with h5py.File(buffer, "w") as f:
        group = f.create_group(smap_l2.GROUP)
        group["soil_moisture"] = np.array([0.1, -9999.0, 0.3], dtype="f4")
        group["tb_time_utc"] = np.array([b"2026-12-27T01:00:01.500Z"] * 3)
        f.create_group("Metadata/Extent")
        f["Metadata/Extent"].attrs["rangeBeginningDateTime"] = b"2026-12-27T01:00:00"
        f["Metadata/Extent"].attrs["rangeEndingDateTime"] = b"2026-12-27T02:00:00"
    ds = smap_l2.open_granule("https://n.example/a/b.h5", store=_Store(buffer.getvalue()))
    assert ds["soil_moisture"].values.tolist() == [np.float32(0.1), -9999.0, np.float32(0.3)]
    assert ds["time"].values[0] == np.datetime64("2026-12-27T01:00:01.500")
    assert ds.attrs["granule"] == "b.h5"

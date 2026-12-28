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


def test_polar_and_aware_inputs():
    south = smap_l2._box([["-80 -180 -80 0 -80 180 -85 180"]])
    assert south[0] == -180.0 and south[2] == 180.0 and south[1] == -90.0
    assert smap_l2._naive("2026-12-27T01:00:00Z") == smap_l2._naive("2026-12-27T01:00:00")


def test_partial_day_is_completed(tmp_path, monkeypatch):
    from planetary_datasets.common.period_index import read_ledger
    from planetary_datasets.config import get_config

    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    repo = get_config().icechunk_repo("bkr/polar/test_smap_l2_index.icechunk")
    a = _entry(NAMES[1], "2026-12-27T01:00:00Z", "2026-12-27T02:00:00Z", "-5 10 5 20")
    b = _entry(NAMES[0], "2026-12-27T04:00:00Z", "2026-12-27T05:00:00Z", "10 170 20 175")
    day = pd.Timestamp("2026-12-27")
    live = pd.Timestamp("2026-12-27 12:00")
    assert smap_l2.append_day(repo, day, entries=[a], now=live) == 1
    assert smap_l2.append_day(repo, day, entries=[a, b], now=live) == 1
    assert smap_l2.append_day(repo, day, entries=[a, b], now=pd.Timestamp("2026-12-31")) == 0
    assert read_ledger(repo)["2026-12-27"] == {"rows": 2, "complete": True, "late": 0}


def test_a_day_without_granules_adds_nothing(tmp_path, monkeypatch):
    from planetary_datasets.config import get_config

    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    repo = get_config().icechunk_repo("bkr/polar/test_smap_l2_empty.icechunk")
    assert smap_l2.append_day(repo, pd.Timestamp("2025-06-26"), entries=[]) == 0


def test_each_collection_has_its_own_prefix_and_attributes():
    assert smap_l2.STORE_PREFIXES["nrt"] != smap_l2.STORE_PREFIXES["science"]
    nrt, science = smap_l2.attrs_for("nrt"), smap_l2.attrs_for("science")
    assert "SPL2SMP_NRT v107" in nrt["source"] and "SPL2SMP v009" in science["source"]
    assert "Near Real-time" in nrt["attribution"] and "Version 9" in science["attribution"]
    entry = _entry(NAMES[1], "2026-12-27T01:00:00Z", "2026-12-27T02:00:00Z", "-5 10 5 20")
    day = pd.Timestamp("2026-12-27")
    for collection in ("nrt", "science"):
        ds = smap_l2.index_day(day, collection, entries=[entry])
        assert ds.attrs["source"] == smap_l2.attrs_for(collection)["source"]
        assert ds["west"].dtype == "float64"


def test_main_writes_to_the_store_of_the_collection(monkeypatch):
    opened = []

    class Config:
        def icechunk_repo(self, prefix):
            opened.append(prefix)

    monkeypatch.setattr("planetary_datasets.config.get_config", lambda: Config())
    monkeypatch.setattr(smap_l2, "append_day", lambda *a, **k: 0)
    smap_l2.main(["--collection", "science", "--start", "2015-03-31", "--end", "2015-03-31"])
    smap_l2.main(["--collection", "nrt", "--start", "2026-12-27", "--end", "2026-12-27"])
    assert opened == [smap_l2.STORE_PREFIXES["science"], smap_l2.STORE_PREFIXES["nrt"]]


def test_an_earlier_unledgered_day_is_not_appended_behind_later_rows(tmp_path, monkeypatch):
    from planetary_datasets.common.period_index import read_ledger
    from planetary_datasets.config import get_config

    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    repo = get_config().icechunk_repo("bkr/polar/test_smap_l2_order.icechunk")
    later = _entry(NAMES[0], "2026-12-27T04:00:00Z", "2026-12-27T05:00:00Z", "10 170 20 175")
    earlier = _entry(NAMES[1], "2026-12-26T01:00:00Z", "2026-12-26T02:00:00Z", "-5 10 5 20")
    settled = pd.Timestamp("2027-01-10")
    assert smap_l2.append_day(repo, pd.Timestamp("2026-12-27"), entries=[later], now=settled) == 1
    assert smap_l2.append_day(repo, pd.Timestamp("2026-12-26"), entries=[earlier], now=settled) == 0
    ledger = read_ledger(repo)
    assert ledger["2026-12-26"]["late"] == 1 and ledger["2026-12-26"]["rows"] == 0


def test_appends_keep_the_dtype_of_an_existing_store_and_its_revisions(tmp_path, monkeypatch):
    import zarr

    from planetary_datasets.config import get_config

    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    repo = get_config().icechunk_repo("bkr/polar/test_smap_l2_dtype.icechunk")
    one = _entry(NAMES[1], "2026-12-26T01:00:00Z", "2026-12-26T02:00:00Z", "-5 10 5 20")
    two = _entry(NAMES[0], "2026-12-27T04:00:00Z", "2026-12-27T05:00:00Z", "10 170 20 175")
    settled = pd.Timestamp("2027-01-10")
    smap_l2.append_day(repo, pd.Timestamp("2026-12-26"), entries=[one], now=settled)
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+").attrs["revisions"] = ["fixed the source attribute"]
    session.commit("revision note")
    smap_l2.append_day(repo, pd.Timestamp("2026-12-27"), entries=[two], now=settled)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert group.attrs["revisions"] == ["fixed the source attribute"]
    assert group["west"].dtype == "float64" and group["time"].shape == (2,)

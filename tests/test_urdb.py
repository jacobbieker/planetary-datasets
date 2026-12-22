"""Offline tests for the URDB snapshot provider."""

import gzip
import json

import numpy as np
import pandas as pd

from planetary_datasets.providers.energy import urdb

SNAP = pd.Timestamp("2026-12-01")


def _records():
    sched = [[0] * 24 for _ in range(12)]
    sched[6][16:20] = [1, 1, 1, 1]
    return [
        {"_id": {"$oid": "aaa"}, "approved": True, "eiaId": 5588, "rateName": "TOU", "utilityName": "U",
         "sector": "Residential", "energyRateStrux": [{"energyRateTiers": [{"rate": 0.1}]}, {"energyRateTiers": [{"rate": 0.3}]}],
         "energyWeekdaySched": sched, "energyWeekendSched": sched, "fixedChargeFirstMeter": 10.0,
         "effectiveDate": {"$date": "2012-05-01T00:00:00Z"},
         "revisions": [{"date": {"$date": "2013-01-01T00:00:00Z"}}, {"date": {"$date": "2014-02-03T04:05:06Z"}}]},
        {"_id": {"$oid": "bbb"}, "approved": False, "eiaId": 1},
        {"_id": {"$oid": "ccc"}, "approved": True, "eiaId": 7},
    ]  # fmt: skip


def test_to_dataset():
    ds = urdb.to_dataset(_records(), SNAP, "lm")
    assert ds.sizes["time"] == 2 and ds["label"].values.tolist() == ["aaa", "ccc"]
    assert ds["energy_weekday_schedule"].values[0, 6, 17] == 1
    assert (ds["energy_weekday_schedule"].values[1] == -1).all()
    assert json.loads(ds["energy_rate_structure"].values[0])[1]["energyRateTiers"][0]["rate"] == 0.3
    assert ds["latest_update"].values[0] == np.datetime64("2014-02-03T04:05:06")
    assert np.isnat(ds["end_date"].values[0]) and ds["fixed_charge_first_meter"].values[0] == 10.0
    assert "Creative Commons Attribution 4.0" in ds.attrs["license"]


def test_roundtrip_and_append_second_snapshot(local_config, tmp_path, monkeypatch):
    path = tmp_path / "usurdb.json.gz"
    with gzip.open(path, "wt") as fh:
        json.dump(_records(), fh)
    p = urdb.URDBProvider()
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: [str(path)])
    assert p.run_partition(SNAP)
    assert not p.run_partition(SNAP)
    assert p.run_partition(pd.Timestamp("2027-01-01"))
    assert p.missing_timesteps([SNAP, pd.Timestamp("2027-02-01")]) == [pd.Timestamp("2027-02-01")]


def test_fetch_refuses_past_month(tmp_path):
    assert urdb.URDBProvider().fetch(pd.Timestamp("2020-01-01"), temp_dir=tmp_path) == []

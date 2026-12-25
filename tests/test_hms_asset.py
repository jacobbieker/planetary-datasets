"""The HMS Dagster asset is defined and writes one day through the provider."""

import datetime as dt

import dagster as dg

from dags.assets import hms as asset_module
from planetary_datasets.providers.fire import hms


def test_the_asset_writes_the_partition_day(monkeypatch):
    seen = {}

    def fake_run(start, end, products=("fire", "smoke")):
        seen["days"] = (start, end)
        return {"fire": 3, "smoke": 2}

    monkeypatch.setattr(hms, "run", fake_run)
    result = dg.materialize([asset_module.hms_fire_smoke], partition_key="2026-12-01")
    assert result.success
    assert seen["days"] == (dt.date(2026, 12, 1), dt.date(2026, 12, 1))


def test_the_partitions_start_with_the_first_fire_day():
    assert asset_module.DAILY.start.date() == hms.FIRE_START

"""Month helpers shared by the grid providers."""

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.store import (
    RefreshRecentMixin,
    last_source_step,
    month_steps,
    month_window,
)


def test_month_window_handles_month_lengths_and_year_end():
    assert month_window("2026-02-01") == (pd.Timestamp("2026-02-01"), pd.Timestamp("2026-03-01"))
    assert month_window(pd.Timestamp("2026-12-01"))[1] == pd.Timestamp("2027-01-01")


def test_month_steps_counts_steps_of_the_month():
    assert month_steps("2026-02-01", "15min")[2] == 28 * 96
    assert month_steps("2024-02-01", "1h")[2] == 29 * 24
    assert month_steps("2026-01-01", "1D")[2] == 31
    assert month_steps("2026-03-01", "1h")[2] == 31 * 24


class _Provider(RefreshRecentMixin):
    def __init__(self):
        self.calls = []

    def partitions(self, start=None, end=None):
        return pd.date_range("2026-01-01", pd.Timestamp(end), freq="MS")

    def run_partition(self, month, refresh=False):
        self.calls.append((month, refresh))
        return month.month != 11


def test_refresh_recent_uses_revision_months_and_counts_writes():
    provider = _Provider()
    assert provider.refresh_recent(now="2026-12-01") == 2
    assert [month.month for month, _ in provider.calls] == [10, 11, 12]
    assert all(refresh for _, refresh in provider.calls)


def test_refresh_recent_months_argument_and_class_attribute():
    provider = _Provider()
    provider.refresh_recent(now="2026-12-01", months=1)
    assert [month.month for month, _ in provider.calls] == [12]

    class Longer(_Provider):
        revision_months = 5

    longer = Longer()
    longer.refresh_recent(now="2026-12-01")
    assert len(longer.calls) == 5


def _store(values_until: int, ingested_until: int = 100) -> xr.Dataset:
    time = pd.date_range("2026-01-01", periods=120, freq="1h")
    data = np.full((120, 2), np.nan)
    data[:values_until] = 1.0
    flags = np.zeros(120, dtype="int8")
    flags[:ingested_until] = 1
    return xr.Dataset(
        {"load": (("time", "area"), data), "ingested": (("time",), flags)}, coords={"time": time}
    )


def test_last_source_step_scans_the_tail_in_blocks():
    ds = _store(values_until=11)
    assert last_source_step(ds, block=7) == pd.Timestamp("2026-01-01 10:00")
    assert last_source_step(_store(values_until=0)) is None


def test_last_source_step_stops_at_the_known_step():
    known = pd.Timestamp("2026-01-02 16:00")
    ds = _store(values_until=41)
    # Nothing is newer than ``known`` and it still has a value: it is returned without
    # looking below it.
    assert last_source_step(ds, block=7, known=known) == known
    longer = _store(values_until=80)
    assert last_source_step(longer, block=7, known=known) == pd.Timestamp("2026-01-04 07:00")


def test_last_source_step_falls_back_when_the_known_step_was_revised_to_nan():
    ds = _store(values_until=11)
    known = pd.Timestamp("2026-01-03 00:00")
    ds["load"].loc[{"time": known}] = np.nan
    assert last_source_step(ds, block=7, known=known) == pd.Timestamp("2026-01-01 10:00")
    ds["load"].loc[{"time": known}] = 2.0
    assert last_source_step(ds, block=7, known=known) == known

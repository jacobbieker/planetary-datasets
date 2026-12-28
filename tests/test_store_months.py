"""Month helpers shared by the grid providers."""

import pandas as pd

from planetary_datasets.common.store import RefreshRecentMixin, month_steps, month_window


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

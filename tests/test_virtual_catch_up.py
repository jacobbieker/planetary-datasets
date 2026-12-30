"""Stepped live appends (GOES RadF, GK-2A) and the Himawari daily follow mode."""

import datetime

import numpy as np
import pytest

from planetary_datasets.providers.virtualized import ingest_himawari_isatss as hima
from planetary_datasets.providers.virtualized.virtual_repo import stepped_append

NOW = datetime.datetime(2026, 12, 30, 12, 0)


def _recorder(appended_per_window: int = 2):
    calls: list[tuple[datetime.datetime, float]] = []

    def window(end: datetime.datetime, lookback: float) -> dict:
        calls.append((end, lookback))
        return {"appended": appended_per_window, "last": end.isoformat()}

    return window, calls


def test_no_step_is_one_ordinary_call():
    window, calls = _recorder()
    out = stepped_append(
        window,
        last_time=NOW - datetime.timedelta(days=30),
        now=NOW,
        lookback_minutes=180,
        step_hours=None,
    )
    assert calls == [(NOW, 180)]
    assert out == {"appended": 2, "last": NOW.isoformat()}


def test_windows_walk_forward_from_the_last_time_and_keep_the_floor():
    window, calls = _recorder()
    last = NOW - datetime.timedelta(hours=60)
    lookback = 30 * 24 * 60
    out = stepped_append(window, last_time=last, now=NOW, lookback_minutes=lookback, step_hours=24)
    ends = [end for end, _ in calls]
    assert ends == [last + datetime.timedelta(hours=24), last + datetime.timedelta(hours=48), NOW]
    floor = NOW - datetime.timedelta(minutes=lookback)
    # Every window looks back to the same floor, never further than one call would.
    for end, minutes in calls:
        assert end - datetime.timedelta(minutes=minutes) == floor
    assert out["appended"] == 6
    assert out["windows"] == 3
    assert out["last"] == NOW.isoformat()


def test_a_store_older_than_the_lookback_starts_at_the_floor():
    window, calls = _recorder()
    stepped_append(
        window,
        last_time=NOW - datetime.timedelta(days=90),
        now=NOW,
        lookback_minutes=48 * 60,
        step_hours=24,
    )
    assert [end for end, _ in calls] == [NOW - datetime.timedelta(hours=24), NOW]


def test_an_empty_store_starts_at_the_floor():
    window, calls = _recorder()
    stepped_append(window, last_time=None, now=NOW, lookback_minutes=60, step_hours=24)
    assert calls == [(NOW, 60)]


def test_a_current_store_is_one_window():
    window, calls = _recorder(0)
    out = stepped_append(
        window,
        last_time=NOW - datetime.timedelta(minutes=10),
        now=NOW,
        lookback_minutes=4320,
        step_hours=24,
    )
    assert calls == [(NOW, 4320)]
    assert out == {"appended": 0, "last": NOW.isoformat()}


def test_empty_windows_still_advance():
    """An outage upstream (no scans for a day) must not stall the catch-up."""
    window, calls = _recorder(0)
    out = stepped_append(
        window,
        last_time=NOW - datetime.timedelta(days=3),
        now=NOW,
        lookback_minutes=10 * 24 * 60,
        step_hours=24,
    )
    assert len(calls) == 3
    assert out["appended"] == 0


def test_a_failing_window_stops_the_run():
    def window(end, lookback):
        raise RuntimeError("commit failed")

    with pytest.raises(RuntimeError):
        stepped_append(
            window,
            last_time=NOW - datetime.timedelta(days=3),
            now=NOW,
            lookback_minutes=10 * 24 * 60,
            step_hours=24,
        )


@pytest.mark.parametrize("step", [0, -1])
def test_step_must_be_positive(step):
    window, _ = _recorder()
    with pytest.raises(ValueError):
        stepped_append(window, last_time=None, now=NOW, lookback_minutes=60, step_hours=step)


def test_last_complete_day_waits_for_the_settle_time():
    assert hima.last_complete_day(datetime.datetime(2026, 12, 30, 2, 0), 3) == datetime.date(
        2026, 12, 28
    )
    assert hima.last_complete_day(datetime.datetime(2026, 12, 30, 4, 0), 3) == datetime.date(
        2026, 12, 29
    )


def test_days_to_append_follow_the_newest_stored_day():
    stored = np.array(["2026-10-21T05:00", "2026-10-20T23:50"], dtype="datetime64[ns]")
    days = hima.days_to_append(stored, datetime.date(2026, 10, 24))
    assert days == [
        datetime.date(2026, 10, 22),
        datetime.date(2026, 10, 23),
        datetime.date(2026, 10, 24),
    ]


def test_days_to_append_is_empty_when_current():
    stored = np.array(["2026-10-24T23:50"], dtype="datetime64[ns]")
    assert hima.days_to_append(stored, datetime.date(2026, 10, 24)) == []


def test_days_to_append_needs_a_start_for_an_empty_store():
    empty = np.array([], dtype="datetime64[ns]")
    with pytest.raises(ValueError):
        hima.days_to_append(empty, datetime.date(2026, 10, 24))
    assert hima.days_to_append(empty, datetime.date(2026, 10, 24), datetime.date(2026, 10, 24)) == [
        datetime.date(2026, 10, 24)
    ]


def test_cli_accepts_the_follow_options():
    args = hima.parse_args(["--append-days", "--band", "C13", "--settle-hours", "6"])
    assert args.append_days and args.settle_hours == 6

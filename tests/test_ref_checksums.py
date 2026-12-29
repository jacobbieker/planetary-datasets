"""Tests for the shared last-modified checksum helpers."""

from __future__ import annotations

import datetime as dt

from planetary_datasets.common.ref_checksums import checksum_time, listing_time

UTC = dt.timezone.utc


def test_an_exact_second_is_unchanged():
    """A whole-second time is returned as is."""
    t = dt.datetime(2026, 1, 1, 0, 0, 5, tzinfo=UTC)
    assert checksum_time(t) == t


def test_a_fractional_second_rounds_up():
    """Any fraction rounds up to the next second."""
    t = dt.datetime(2026, 1, 1, 0, 0, 5, 1, tzinfo=UTC)
    assert checksum_time(t) == dt.datetime(2026, 1, 1, 0, 0, 6, tzinfo=UTC)
    assert checksum_time(t.replace(microsecond=999999)).second == 6


def test_a_naive_time_is_taken_as_utc():
    """Naive input is read as UTC."""
    naive = dt.datetime(2026, 1, 1, 0, 0, 5, 500)
    assert checksum_time(naive) == dt.datetime(2026, 1, 1, 0, 0, 6, tzinfo=UTC)
    assert checksum_time(naive).tzinfo is not None


def test_another_zone_is_converted_to_utc():
    """Aware input in another zone is converted to UTC."""
    plus_two = dt.timezone(dt.timedelta(hours=2))
    t = dt.datetime(2026, 1, 1, 2, 0, 5, tzinfo=plus_two)
    assert checksum_time(t) == dt.datetime(2026, 1, 1, 0, 0, 5, tzinfo=UTC)


def test_listing_time_is_at_least_now_and_whole_seconds():
    """With no objects, the stamp is now rounded up."""
    before = dt.datetime.now(UTC)
    stamp = listing_time()
    assert stamp >= before and stamp.microsecond == 0


def test_listing_time_is_at_least_the_newest_object_mtime():
    """The stamp is never below a listed mtime."""
    later = dt.datetime.now(UTC) + dt.timedelta(seconds=30, microseconds=5)
    earlier = dt.datetime.now(UTC) - dt.timedelta(days=1)
    stamp = listing_time([earlier, later])
    assert stamp >= later and stamp == checksum_time(later)
    assert listing_time([earlier]) >= earlier

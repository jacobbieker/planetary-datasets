"""Two-pass completeness check of STAC listings."""

import datetime as dt
from types import SimpleNamespace

import pandas as pd
import pytest

from planetary_datasets.providers.imagery import _stac

MONTH = (pd.Timestamp("2026-12-01"), pd.Timestamp("2027-01-01"))


def item(name, when):
    return SimpleNamespace(id=name, datetime=when)


def at(day, hour=0, minute=0, second=0, micro=0):
    return dt.datetime(
        2026, day_month(day), day_of(day), hour, minute, second, micro, tzinfo=dt.UTC
    )


def day_month(day):
    return 12 if day <= 31 else 1


def day_of(day):
    return day if day <= 31 else day - 31


class Service:
    """Filters by the closed interval; ``count`` is what ``matched()`` returns (None: none)."""

    def __init__(self, items, count="none", drop_in_daily=(), repeat=(), page_log=None):
        self.items, self.count, self.drop, self.repeat = items, count, set(drop_in_daily), repeat
        self.calls = []

    def search(self, collections, datetime, limit):
        self.calls.append((datetime, limit))
        start, end = (pd.Timestamp(t).tz_convert(None) for t in datetime.split("/"))
        hit = [i for i in self.items if start <= pd.Timestamp(i.datetime).tz_convert(None) <= end]
        daily = (end - start) < pd.Timedelta(days=2)
        if daily:
            hit = [i for i in hit if i.id not in self.drop]
        hit = hit + [i for i in hit if i.id in self.repeat]
        count = len(hit) if self.count == "all" else None
        return SimpleNamespace(items=lambda: iter(hit), matched=lambda: count)


def test_a_scene_on_a_day_seam_is_listed_exactly_once_and_passes_agree():
    items = [
        item("seam", at(10, 0, 0, 0)),
        item("last", at(9, 23, 59, 59, 999999)),
        item("first", at(1)),
        item("end", at(31, 23, 59, 59)),
        item("next_month", at(32)),
    ]
    listing = _stac.confirmed_items(Service(items), "c", *MONTH)
    assert sorted(i.id for i in listing.items) == ["end", "first", "last", "seam"]
    assert listing.matched is None and listing.count_check == "two-pass"
    assert listing.pass_counts == [4, 4]


def test_every_page_of_a_large_month_is_read():
    items = [item(f"s{n}", at(1 + n % 28, n % 24)) for n in range(500)]
    service = Service(items)
    listing = _stac.confirmed_items(service, "c", *MONTH, page=50)
    assert len(listing.items) == 500 and listing.pass_counts == [500, 500]
    assert len(service.calls) == 32 and {limit for _, limit in service.calls} == {50}


def test_a_pass_mismatch_raises():
    items = [item("a", at(5)), item("b", at(6))]
    with pytest.raises(RuntimeError, match="lists 2 items and the per-day passes 1"):
        _stac.confirmed_items(Service(items, drop_in_daily=["b"]), "c", *MONTH)


def test_a_repeated_id_in_a_pass_raises():
    with pytest.raises(RuntimeError, match="duplicate ids"):
        _stac.confirmed_items(Service([item("a", at(5))], repeat=["a"]), "c", *MONTH)


def test_an_empty_month_needs_both_passes_empty():
    listing = _stac.confirmed_items(Service([]), "c", *MONTH)
    assert listing.items == [] and listing.pass_counts == [0, 0]

    # the whole-month pass is empty but a day is not: refused
    class Hidden(Service):
        def search(self, collections, datetime, limit):
            if (
                pd.Timestamp(datetime.split("/")[1]) - pd.Timestamp(datetime.split("/")[0])
            ).days > 5:
                return SimpleNamespace(items=lambda: iter([]), matched=lambda: None)
            return super().search(collections, datetime, limit)

    with pytest.raises(RuntimeError, match="differ"):
        _stac.confirmed_items(Hidden([item("a", at(5))]), "c", *MONTH)


def test_a_service_count_is_kept_and_checked():
    items = [item("a", at(5)), item("b", at(6))]
    listing = _stac.confirmed_items(Service(items, count="all"), "c", *MONTH)
    assert listing.matched == 2 and listing.count_check == "service" and listing.pass_counts == []

    class Lying(Service):
        def search(self, collections, datetime, limit):
            found = super().search(collections, datetime, limit)
            found.matched = lambda: 5
            return found

    with pytest.raises(RuntimeError, match="service counts 5"):
        _stac.confirmed_items(Lying(items), "c", *MONTH)

    class LyingEmpty(Service):
        calls_made = 0

        def search(self, collections, datetime, limit):
            found = super().search(collections, datetime, limit)
            LyingEmpty.calls_made += 1
            found.matched = lambda: 0 if LyingEmpty.calls_made == 1 else 3
            return found

    with pytest.raises(RuntimeError, match="second count says 3"):
        _stac.confirmed_items(LyingEmpty([]), "c", *MONTH)

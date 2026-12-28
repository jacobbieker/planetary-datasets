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
        hit = [i for i in self.items if start <= _stac.item_time(i) <= end]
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


def test_an_item_without_datetime_is_placed_by_start_datetime_or_named_when_it_has_neither():
    ranged = SimpleNamespace(
        id="ranged",
        datetime=None,
        properties={
            "start_datetime": "2026-12-05T10:00:00Z",
            "end_datetime": "2026-12-05T10:01:00Z",
        },
    )
    listing = _stac.confirmed_items(Service([ranged]), "c", *MONTH)
    assert [i.id for i in listing.items] == ["ranged"] and listing.pass_counts == [1, 1]
    bare = SimpleNamespace(id="bare", datetime=None, properties={})
    with pytest.raises(ValueError, match="item bare has neither"):
        _stac.confirmed_items(Service([bare]), "c", *MONTH)


def test_a_naive_datetime_is_taken_as_utc():
    naive = item("naive", dt.datetime(2026, 12, 5, 10))

    class NaiveService(Service):
        def search(self, collections, datetime, limit):
            start, end = (pd.Timestamp(t).tz_convert(None) for t in datetime.split("/"))
            hit = [i for i in self.items if start <= pd.Timestamp(i.datetime) <= end]
            return SimpleNamespace(items=lambda: iter(hit), matched=lambda: None)

    assert [i.id for i in _stac.confirmed_items(NaiveService([naive]), "c", *MONTH).items] == [
        "naive"
    ]


def test_a_count_bearing_empty_listing_is_accepted_after_a_second_count_of_zero():
    service = Service([], count="all")
    listing = _stac.confirmed_items(service, "c", *MONTH)
    assert listing.items == [] and listing.matched == 0 and listing.count_check == "service"
    assert len(service.calls) == 2


def test_a_final_day_that_ends_mid_day_loses_and_repeats_nothing():
    start, end = pd.Timestamp("2026-12-01"), pd.Timestamp("2026-12-03 12:00")
    items = [
        item("in", at(3, 11, 59, 59)),
        item("edge", at(3, 12)),
        item("later", at(3, 18)),
        item("seam", at(2)),
    ]
    listing = _stac.confirmed_items(Service(items), "c", start, end)
    assert sorted(i.id for i in listing.items) == ["in", "seam"]
    assert listing.pass_counts == [2, 2]


class Flaky(Service):
    """Fails ``fail`` times with ``error`` while paging, only for intervals ``only`` accepts."""

    def __init__(self, *args, fail=1, error=None, only=lambda interval: True, **kwargs):
        super().__init__(*args, **kwargs)
        self.fail, self.error, self.only = fail, error, only

    def search(self, collections, datetime, limit):
        found = super().search(collections, datetime, limit)
        real = found.items

        def broken():
            if self.fail and self.only(datetime):
                self.fail -= 1
                yield from list(real())[:1]
                raise self.error
            yield from real()

        found.items = broken
        return found


def _whole(interval):
    return pd.Timestamp(interval.split("/")[1]) - pd.Timestamp(
        interval.split("/")[0]
    ) > pd.Timedelta(days=2)


def test_a_dropped_listing_restarts_whole_in_either_pass_and_a_persistent_failure_raises(
    monkeypatch,
):
    from pystac_client.exceptions import APIError

    sleeps = []
    monkeypatch.setattr(_stac.time, "sleep", sleeps.append)
    items = [item("a", at(5)), item("b", at(6))]
    drop = APIError("Connection broken: IncompleteRead")
    for only in (_whole, lambda interval: not _whole(interval)):  # whole pass, then per-day pass
        listing = _stac.confirmed_items(Flaky(items, error=drop, only=only), "c", *MONTH)
        assert sorted(i.id for i in listing.items) == ["a", "b"]
        assert listing.pass_counts == [2, 2]
    sleeps.clear()
    with pytest.raises(RuntimeError, match="failed 4 times") as caught:
        _stac.confirmed_items(Flaky(items, fail=99, error=drop), "c", *MONTH)
    assert isinstance(caught.value.__cause__, APIError)
    assert len(sleeps) == 3 and sleeps[0] < sleeps[2]  # backoff grows, none after the last try


def test_only_transient_errors_are_retried(monkeypatch):
    from pystac_client.exceptions import APIError

    monkeypatch.setattr(_stac.time, "sleep", lambda seconds: None)
    items = [item("a", at(5))]

    def status(code):
        error = APIError("x")
        error.status_code = code
        return error

    for code in (400, 401, 403, 404):
        service = Flaky(items, fail=1, error=status(code))
        with pytest.raises(APIError):
            _stac.confirmed_items(service, "c", *MONTH)
        assert len(service.calls) == 1
    for code in (429, 500, 503):
        assert _stac.confirmed_items(Flaky(items, error=status(code)), "c", *MONTH).items
    assert _stac.confirmed_items(Flaky(items, error=TimeoutError()), "c", *MONTH).items
    assert _stac.confirmed_items(Flaky(items, error=ConnectionError()), "c", *MONTH).items
    with pytest.raises(PermissionError):  # an OSError that is not a connection problem
        _stac.confirmed_items(Flaky(items, error=PermissionError()), "c", *MONTH)


def test_a_bug_and_a_pass_mismatch_are_not_retried(monkeypatch):
    monkeypatch.setattr(_stac.time, "sleep", lambda seconds: None)
    bug = Flaky([item("a", at(5))], error=ValueError("a bug"))
    with pytest.raises(ValueError):
        _stac.confirmed_items(bug, "c", *MONTH)
    assert len(bug.calls) == 1
    mismatch = Service([item("a", at(5)), item("b", at(6))], drop_in_daily=["b"])
    with pytest.raises(RuntimeError, match="per-day passes"):
        _stac.confirmed_items(mismatch, "c", *MONTH)
    assert len(mismatch.calls) == 1 + 31  # each pass ran exactly once


def test_clients_carry_a_timeout_and_a_read_timeout_is_retried(monkeypatch):
    import pystac_client
    from requests.exceptions import ReadTimeout

    seen = {}
    monkeypatch.setattr(
        pystac_client.Client,
        "open",
        classmethod(lambda cls, url, **kwargs: seen.update(kwargs) or "client"),
    )
    assert _stac.open_client("https://example.test") == "client"
    assert seen["timeout"] == _stac.STAC_TIMEOUT and _stac.STAC_TIMEOUT[1] > 0
    monkeypatch.setattr(_stac.time, "sleep", lambda seconds: None)
    items = [item("a", at(5))]
    assert _stac.confirmed_items(Flaky(items, error=ReadTimeout()), "c", *MONTH).items


def test_every_default_client_path_goes_through_open_client(monkeypatch):
    calls = []

    def fake(url, headers=None):
        calls.append((url, headers))
        raise RuntimeError("stop")

    from planetary_datasets.providers.geo import sentinel2_stac
    from planetary_datasets.providers.imagery import landsat_c2l2, sentinel2_l2a

    for module in (landsat_c2l2, sentinel2_l2a):
        monkeypatch.setattr(module, "open_client", fake)
    with pytest.raises(RuntimeError, match="stop"):
        landsat_c2l2.index_month(2026, 12)
    with pytest.raises(RuntimeError, match="stop"):
        landsat_c2l2.search((0, 0, 1, 1), "2026-12-01", "2026-12-02")
    with pytest.raises(RuntimeError, match="stop"):
        sentinel2_l2a.index_month(2026, 12)
    from planetary_datasets.common import stac_client

    seen = {}
    monkeypatch.setattr(
        "pystac_client.Client.open",
        classmethod(lambda cls, url, **kwargs: seen.update(kwargs) or "client"),
    )
    assert sentinel2_stac._open_catalog("https://x.test") == "client"
    assert seen["timeout"] == stac_client.STAC_TIMEOUT
    assert seen["headers"] == {"User-Agent": sentinel2_stac.USER_AGENT}


def test_a_persistent_read_timeout_ends_in_the_bounded_error(monkeypatch):
    from requests.exceptions import ReadTimeout

    sleeps = []
    monkeypatch.setattr(_stac.time, "sleep", sleeps.append)
    service = Flaky([item("a", at(5))], fail=999, error=ReadTimeout())
    with pytest.raises(RuntimeError, match="failed 4 times") as caught:
        _stac.confirmed_items(service, "c", *MONTH)
    assert isinstance(caught.value.__cause__, ReadTimeout)
    assert len(service.calls) == 4 and len(sleeps) == 3

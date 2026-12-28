"""Completeness checks for STAC scene listings, shared by the index builders.

An index month is written only when its listing is confirmed complete. Where the service
reports ``numberMatched`` (Earth Search) the listing must equal it. Where it does not (Planetary
Computer reports no count for any collection) :func:`confirmed_items` lists the month twice in
two ways that cannot share a failure: once as one paged query for the whole month, once as the
union of one fully paged query per UTC day. The two must agree exactly.
"""

from __future__ import annotations

import random
import time
import warnings
from dataclasses import dataclass

import pandas as pd
from loguru import logger


@dataclass(frozen=True)
class Listing:
    """A confirmed month: the items and how they were confirmed.

    ``matched`` is the service's count or None; ``count_check`` is ``"service"`` or
    ``"two-pass"``; ``pass_counts`` is ``[whole month, per-day union]`` for a two-pass check.
    """

    items: list
    matched: int | None
    count_check: str
    pass_counts: list[int]


def _interval(start: pd.Timestamp, end: pd.Timestamp) -> str:
    """The closed STAC interval for the half-open ``[start, end)`` (to the microsecond)."""
    last = end - pd.Timedelta(microseconds=1)
    return f"{start:%Y-%m-%dT%H:%M:%S.%fZ}/{last:%Y-%m-%dT%H:%M:%S.%fZ}"


def item_time(item) -> pd.Timestamp:
    """The item's time: ``datetime``, else ``start_datetime``; naive values are taken as UTC.

    Raises:
        ValueError: The item has neither (named by id), so it cannot be placed in a window.
    """
    value = item.datetime or (getattr(item, "properties", None) or {}).get("start_datetime")
    if value is None:
        raise ValueError(f"item {item.id} has neither datetime nor start_datetime")
    stamp = pd.Timestamp(value)
    return stamp.tz_convert(None) if stamp.tzinfo is not None else stamp


def _utc(item) -> pd.Timestamp:
    """The item's time as naive UTC (see :func:`item_time`)."""
    return item_time(item)


def open_client(url: str):
    """A ``pystac_client.Client`` for ``url`` with :data:`STAC_TIMEOUT` on every request."""
    from pystac_client import Client

    return Client.open(url, timeout=STAC_TIMEOUT)


def collection_ids(collection: str) -> list[str]:
    """The ``collections`` argument of a search."""
    return [collection]


#: (connect, read) seconds for every STAC request: a socket that goes quiet raises (and is
#: retried) instead of hanging the run, which has happened.
STAC_TIMEOUT = (10.0, 120.0)
RETRY_ATTEMPTS = 4
RETRY_BASE_SECONDS = 5.0


def _retryable(exc: Exception) -> bool:
    """Whether a listing failure is transient: no status (a dropped connection), 429 or 5xx.

    A 400, 401, 403 or 404 is the caller's problem and is not retried.
    """
    from pystac_client.exceptions import APIError
    from requests import RequestException

    if isinstance(exc, APIError):
        status = getattr(exc, "status_code", None)
        return status is None or status == 429 or status >= 500
    return isinstance(exc, (RequestException, ConnectionError, TimeoutError))


def _page(client, collection: str, start, end, page: int):
    """The items of ``[start, end)`` (fully paged) and the service's count if it gives one.

    A transient failure (see :func:`_retryable`) while paging restarts the whole listing (a
    partial one is never used), up to ``RETRY_ATTEMPTS`` times with exponential backoff and
    jitter and no sleep after the last attempt; the last error is raised from. Anything else
    (a 4xx, a bug, an item with no time) raises at once.
    """
    from pystac_client.exceptions import APIError
    from requests import RequestException

    last: Exception | None = None
    for attempt in range(RETRY_ATTEMPTS):
        try:
            found = client.search(
                collections=collection_ids(collection),
                datetime=_interval(start, end),
                limit=page,
            )
            items = [i for i in found.items() if start <= _utc(i) < end]
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                matched = found.matched()
            return items, matched
        except (APIError, RequestException, ConnectionError, TimeoutError) as exc:
            if not _retryable(exc):
                raise
            last = exc
            logger.warning(
                f"stac listing: attempt {attempt + 1}/{RETRY_ATTEMPTS} failed "
                f"({type(exc).__name__})"
            )
            if attempt + 1 < RETRY_ATTEMPTS:
                time.sleep(RETRY_BASE_SECONDS * 2**attempt * (0.5 + random.random()))
    raise RuntimeError(
        f"{collection} {start:%Y-%m-%d}..{end:%Y-%m-%d}: listing failed {RETRY_ATTEMPTS} times"
    ) from last


def _ids(items: list, what: str) -> list[str]:
    """The ids of ``items``; a repeated id raises."""
    ids = [i.id for i in items]
    if len(set(ids)) != len(ids):
        raise RuntimeError(f"{what}: duplicate ids in one listing ({len(ids) - len(set(ids))})")
    return ids


def confirmed_items(
    client, collection: str, start: pd.Timestamp, end: pd.Timestamp, page: int = 1000
) -> Listing:
    """Every item of ``collection`` in ``[start, end)`` (naive UTC), confirmed complete.

    With a service count the listing must equal it, and an empty listing must be confirmed by
    a second count of 0. Without one, a whole-interval pass and the union of per-day passes
    (UTC, half-open, so a scene on a day boundary falls in exactly one day) must give equal id
    sets and equal counts, and no listing may repeat an id. The items returned are the
    whole-interval pass.

    Raises:
        RuntimeError: A count or pass disagrees, or an id repeats.
    """
    what = f"{collection} {start:%Y-%m-%d}..{end:%Y-%m-%d}"
    items, matched = _page(client, collection, start, end, page)
    if matched is not None:
        if len(items) != matched:
            raise RuntimeError(f"{what}: listed {len(items)} items, service counts {matched}")
        if not items:
            again = _page(client, collection, start, end, page)[1]
            if again != 0:
                raise RuntimeError(f"{what}: empty, but a second count says {again}")
        _ids(items, what)
        return Listing(items, int(matched), "service", [])
    whole = _ids(items, what)
    days, daily = pd.date_range(start, end, freq="D", inclusive="left"), []
    for day in days:
        daily += _page(client, collection, day, min(day + pd.Timedelta(days=1), end), page)[0]
    union = _ids(daily, f"{what} (per day)")
    if len(whole) != len(union) or set(whole) != set(union):
        raise RuntimeError(
            f"{what}: the whole-interval pass lists {len(whole)} items and the per-day passes "
            f"{len(union)} ({len(set(whole) ^ set(union))} ids differ)"
        )
    return Listing(items, None, "two-pass", [len(whole), len(union)])

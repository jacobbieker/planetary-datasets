"""QFED rolling-directory copy: whole-file retry after a broken connection, isolated failures."""

import hashlib
import json
import threading

import pytest
import requests

from planetary_datasets.providers.virtualized import qfed_rolling_copy as copy

NAMES = [f"qfed2.emis_co.061.202612{day:02d}.nc4" for day in (10, 11, 12)]
PAYLOAD = b"x" * 3000


class Reply:
    """A streaming response whose body can break after some bytes."""

    def __init__(self, body: bytes, break_after: int | None = None, length: int | None = None):
        """A reply with ``body``, breaking after ``break_after`` bytes if given."""
        self.body, self.break_after = body, break_after
        self.headers = {"Content-Length": str(len(body) if length is None else length)}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def raise_for_status(self):
        """Never raises."""

    def iter_content(self, size):
        """The body, or part of it and then a broken connection."""
        if self.break_after is not None:
            yield self.body[: self.break_after]
            raise requests.exceptions.ChunkedEncodingError("IncompleteRead")
        yield self.body


def fetch_with(replies: dict[str, list[Reply]]):
    """A ``get`` serving the queued replies per file name, recording every request."""
    calls: list[str] = []

    def fetch(url, **kwargs):
        calls.append(url.rsplit("/", 1)[-1])
        return replies[url.rsplit("/", 1)[-1]].pop(0)

    fetch.calls = calls
    return fetch


def test_a_connection_broken_mid_file_is_fetched_again_whole(tmp_path):
    """IncompleteRead mid-stream: the whole file is retried and the manifest is right."""
    fetch = fetch_with({NAMES[0]: [Reply(PAYLOAD, break_after=1000), Reply(PAYLOAD)]})
    naps = []
    failed = copy.copy_all(
        [NAMES[0]],
        lambda name: copy.fetch_once(name, tmp_path, {}, threading.Lock(), fetch),
        connections=1,
        sleep=naps.append,
    )
    assert failed == [] and fetch.calls == [NAMES[0]] * 2 and len(naps) == 1
    assert (tmp_path / NAMES[0]).read_bytes() == PAYLOAD
    assert not (tmp_path / NAMES[0]).with_suffix(".part").exists()
    row = json.loads((tmp_path / "manifest.jsonl").read_text())
    assert row["bytes"] == len(PAYLOAD) and row["sha256"] == hashlib.sha256(PAYLOAD).hexdigest()


def test_one_failing_file_does_not_stop_the_others(tmp_path):
    """A file that fails every try is reported; the rest are copied."""
    fetch = fetch_with(
        {
            NAMES[0]: [Reply(PAYLOAD)],
            NAMES[1]: [Reply(PAYLOAD, break_after=10) for _ in range(copy.TRIES)],
            NAMES[2]: [Reply(PAYLOAD)],
        }
    )
    failed = copy.copy_all(
        NAMES,
        lambda name: copy.fetch_once(name, tmp_path, {}, threading.Lock(), fetch),
        connections=1,
        sleep=lambda pause: None,
    )
    assert failed == [NAMES[1]]
    assert (tmp_path / NAMES[0]).exists() and (tmp_path / NAMES[2]).exists()
    assert not (tmp_path / NAMES[1]).exists()
    assert fetch.calls.count(NAMES[1]) == copy.TRIES


def test_a_short_body_is_an_error_and_a_known_file_is_skipped(tmp_path):
    """A body shorter than Content-Length is retried; a manifest-listed file is not fetched."""
    fetch = fetch_with({NAMES[0]: [Reply(PAYLOAD, length=len(PAYLOAD) + 5), Reply(PAYLOAD)]})
    once = lambda name: copy.fetch_once(name, tmp_path, {}, threading.Lock(), fetch)  # noqa: E731
    assert copy.copy_all([NAMES[0]], once, 1, sleep=lambda pause: None) == []
    assert fetch.calls == [NAMES[0]] * 2
    known = {NAMES[0]: {"bytes": len(PAYLOAD)}}
    quiet = fetch_with({})
    copy.fetch_once(NAMES[0], tmp_path, known, threading.Lock(), quiet)
    assert quiet.calls == []


def test_the_listing_covers_two_months_and_refuses_an_empty_one():
    """The current and previous month are listed; nothing listed is an error."""
    import datetime as dt

    class Page:
        def __init__(self, status, text=""):
            """A listing page with a status and text."""
            self.status_code, self.text = status, text

        def raise_for_status(self):
            pass

    pages = iter([Page(200, " ".join(NAMES[:2])), Page(404)])
    assert copy.listed_names(dt.date(2026, 12, 29), lambda url, **kw: next(pages)) == set(NAMES[:2])
    empty = iter([Page(404), Page(404)])
    with pytest.raises(SystemExit):
        copy.listed_names(dt.date(2026, 12, 29), lambda url, **kw: next(empty))

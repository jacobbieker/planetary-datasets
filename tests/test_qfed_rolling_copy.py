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


def test_previous_month_is_right_on_month_edges():
    """1 March, 1 December and 31 January list the correct two months."""
    import datetime as dt

    class Page:
        status_code, text = 404, ""

    for today, wanted in [
        (dt.date(2026, 3, 1), ["Y2026/M03/", "Y2026/M02/"]),
        (dt.date(2026, 12, 1), ["Y2026/M12/", "Y2026/M11/"]),
        (dt.date(2026, 1, 31), ["Y2026/M01/", "Y2025/M12/"]),
    ]:
        urls = []

        def fetch(url, **kw):
            urls.append(url)
            page = Page()
            page.text, page.status_code = (NAMES[0], 200) if len(urls) == 1 else ("", 404)
            page.raise_for_status = lambda: None
            return page

        copy.listed_names(today, fetch)
        assert [u.split("0.1_deg/")[1] for u in urls] == wanted


def test_missing_content_length_is_an_error_and_leaves_no_part_file(tmp_path):
    """No Content-Length: OSError (retried), no .part left, no manifest row."""
    reply = Reply(PAYLOAD)
    del reply.headers["Content-Length"]
    fetch = fetch_with({NAMES[0]: [reply]})
    with pytest.raises(OSError):
        copy.fetch_once(NAMES[0], tmp_path, {}, threading.Lock(), fetch)
    assert list(tmp_path.glob("*.part")) == []
    assert not (tmp_path / "manifest.jsonl").exists()


def test_failed_fetch_writes_no_manifest_row_and_removes_part(tmp_path):
    """A broken body leaves neither a .part file nor a manifest row."""
    fetch = fetch_with({NAMES[0]: [Reply(PAYLOAD, break_after=100)]})
    with pytest.raises(requests.RequestException):
        copy.fetch_once(NAMES[0], tmp_path, {}, threading.Lock(), fetch)
    assert list(tmp_path.glob("*.part")) == []
    assert not (tmp_path / "manifest.jsonl").exists()


def test_a_404_is_not_retried():
    """4xx other than 429 fails at once."""
    calls = []

    def once(name):
        calls.append(name)
        error = requests.HTTPError("nope")
        error.response = type("R", (), {"status_code": 404})()
        raise error

    assert copy.copy_all([NAMES[0]], once, 1, sleep=lambda s: None) == [NAMES[0]]
    assert calls == [NAMES[0]]


def _patch_main(monkeypatch, fetch_replies):
    import datetime as dt

    monkeypatch.setattr(copy, "listed_names", lambda today, fetch=None: set(NAMES[:1]))
    monkeypatch.setattr(copy, "pause", lambda *a, **k: None)
    monkeypatch.setattr(copy, "get", lambda url, **kw: fetch_replies.pop(0))
    return dt


def test_main_exits_1_when_a_file_fails_and_clears_stale_parts(tmp_path, monkeypatch):
    """Exit status 1 on a failure; stale .part files and a torn manifest line are handled."""
    _patch_main(monkeypatch, [Reply(PAYLOAD, break_after=5) for _ in range(copy.TRIES)])
    (tmp_path / "old.1.2.part").write_bytes(b"junk")
    (tmp_path / "manifest.jsonl").write_text('{"name": "gone", "bytes": 1}\n{"name": "to')
    with pytest.raises(SystemExit) as stop:
        copy.main([str(tmp_path)])
    assert stop.value.code == 1
    assert list(tmp_path.glob("*.part")) == []
    assert copy.read_manifest(tmp_path / "manifest.jsonl").keys() == {"gone"}


def test_main_succeeds_and_a_second_run_cannot_take_the_lock(tmp_path, monkeypatch, capsys):
    """A good run copies; a run started while the lock is held exits cleanly doing nothing."""
    import fcntl

    _patch_main(monkeypatch, [Reply(PAYLOAD)])
    copy.main([str(tmp_path)])
    assert (tmp_path / NAMES[0]).read_bytes() == PAYLOAD
    with open(tmp_path / ".lock", "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        copy.main([str(tmp_path)])
    assert "holds the lock" in capsys.readouterr().out


def test_usage_and_connection_validation(tmp_path, monkeypatch):
    """No argument and an out-of-range QFED_COPY_CONN are usage errors."""
    with pytest.raises(SystemExit):
        copy.main([])
    monkeypatch.setenv("QFED_COPY_CONN", "40")
    with pytest.raises(SystemExit):
        copy.main([str(tmp_path)])

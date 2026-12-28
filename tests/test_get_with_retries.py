"""get_with_retries and missing_windows, offline."""

import numpy as np
import pandas as pd
import pytest
import requests

from planetary_datasets.common import download
from planetary_datasets.common.store import missing_windows


class _Resp:
    def __init__(self, status, text=""):
        self.status_code, self.text = status, text

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))


class _Session:
    def __init__(self, statuses):
        self.statuses, self.calls = list(statuses), 0

    def get(self, url, **kwargs):
        self.calls += 1
        return _Resp(self.statuses.pop(0))


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(download.time, "sleep", lambda s: None)


def test_retries_throttled_then_succeeds():
    session = _Session([429, 503, 200])
    resp = download.get_with_retries("u", session=session, retry_statuses=(429, 503))
    assert resp.status_code == 200 and session.calls == 3


def test_404_none_or_raises():
    assert download.get_with_retries("u", session=_Session([404]), none_on_404=True) is None
    with pytest.raises(RuntimeError):
        download.get_with_retries("u", session=_Session([404]), attempts=1)


def test_gives_up_after_attempts():
    with pytest.raises(RuntimeError):
        download.get_with_retries("u", session=_Session([429] * 3), attempts=3)


def test_wait_hint_is_used(monkeypatch):
    waits = []
    monkeypatch.setattr(download.time, "sleep", waits.append)
    session = _Session([429, 200])
    download.get_with_retries("u", session=session, wait_hint=lambda r: 7.0)
    assert waits[0] == 7.0


def test_missing_windows_counts_steps():
    stored = np.array(pd.date_range("2026-01-01", periods=10, freq="1h"), dtype="datetime64[ns]")
    days = {
        "a": (pd.Timestamp("2026-01-01"), pd.Timestamp("2026-01-01 10:00"), 10),
        "b": (pd.Timestamp("2026-01-01"), pd.Timestamp("2026-01-02"), 24),
        "c": (pd.Timestamp("2026-02-01"), pd.Timestamp("2026-02-02"), 1),
    }
    assert missing_windows(stored, ["a", "b", "c"], days.__getitem__) == ["b", "c"]
    assert missing_windows(np.array([]), ["a"], days.__getitem__) == ["a"]


def test_missing_statuses_raise_file_not_found_without_retry():
    session = _Session([403, 200])
    with pytest.raises(FileNotFoundError):
        download.get_with_retries("u", session=session, missing_statuses=(401, 403, 404, 410))
    assert session.calls == 1

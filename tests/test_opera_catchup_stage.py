"""``OperaCatchUp.stage``: a hung staging container is abandoned and removed."""

from __future__ import annotations

import pathlib
import subprocess
import sys

import pandas as pd

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "one_offs"))

import silam_harmonie_catchup as catchup  # noqa: E402


class Provider:
    product = "rainfall"
    name = "opera_rainfall"
    allow_partial = True
    archive_root = pathlib.Path("/tmp")

    def has_staged(self, it):
        return False


def test_a_hung_container_is_removed_and_the_hour_left_for_next_pass(monkeypatch, tmp_path):
    calls = []

    def run(command, **kwargs):
        calls.append(command)
        if command[:2] == ["docker", "run"]:
            raise subprocess.TimeoutExpired(command, kwargs.get("timeout"))
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(catchup.subprocess, "run", run)
    stager = catchup.OperaCatchUp(Provider(), days=0, freq="1h")
    assert stager.stage(pd.Timestamp("2024-07-01T11:00"), tmp_path) is False
    name = calls[0][calls[0].index("--name") + 1]
    assert calls[1] == ["docker", "rm", "-f", name]


def test_an_hour_the_archive_lacks_is_ledgered_and_skipped(monkeypatch, tmp_path):
    def run(command, **kwargs):
        return subprocess.CompletedProcess(command, catchup.OPERA_EXIT_UNAVAILABLE, "", "")

    monkeypatch.setattr(catchup.subprocess, "run", run)
    stager = catchup.OperaCatchUp(Provider(), days=0, freq="1h")
    gone = pd.Timestamp("2025-05-13T07:00")
    assert stager.stage(gone, tmp_path) is False
    assert stager.unavailable(tmp_path) == {gone}
    assert stager.ledger(tmp_path) == tmp_path / "rainfall" / "unavailable.txt"


def test_a_recent_hour_the_archive_lacks_is_retried_not_ledgered(monkeypatch, tmp_path):
    """An hour OPERA has not published yet may only be late, so it is asked for again."""

    def run(command, **kwargs):
        return subprocess.CompletedProcess(command, catchup.OPERA_EXIT_UNAVAILABLE, "", "")

    monkeypatch.setattr(catchup.subprocess, "run", run)
    stager = catchup.OperaCatchUp(Provider(), days=0, freq="1h")
    late = pd.Timestamp.now("UTC").tz_localize(None).floor("h") - pd.Timedelta(hours=3)
    assert stager.stage(late, tmp_path) is False
    assert stager.unavailable(tmp_path) == set()


def test_each_written_hour_hands_its_freed_heap_back(monkeypatch, tmp_path):
    """The staged loop runs partitions itself, so it must release as run_range does."""
    hours = [pd.Timestamp("2025-05-13T07:00") + pd.Timedelta(h, "h") for h in range(3)]
    events = []

    class Writer(Provider):
        archive_root = tmp_path

        def missing_timesteps(self, times):
            return list(times)

        def run_partition(self, it, check_present=True):
            events.append(("write", it))
            if it == hours[1]:
                raise RuntimeError("a bad hour")
            return True

        def discard_staged(self, it, settled):
            pass

    monkeypatch.setattr(catchup, "release_freed_memory", lambda **_: events.append("release"))
    stager = catchup.OperaCatchUp(Writer(), days=0, freq="1h", workers=2)
    monkeypatch.setattr(catchup.OperaCatchUp, "stage", lambda self, it, root: True)
    assert stager.run(pd.DatetimeIndex(hours)) == 2
    # A release after every hour, the failed one included.
    assert events == [e for h in hours for e in (("write", h), "release")]

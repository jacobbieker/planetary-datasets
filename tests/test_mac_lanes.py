"""Tests for the Mac lane runner's lane table, commands and restart policy."""

import sys
import threading
import time

import _backfill_lanes
import _mac_lanes as mac


def test_every_box_lane_exists_in_backfill_lanes():
    """Each box lane names a lane that _backfill_lanes.py knows."""
    for name, lane in mac.LANES.items():
        if lane.args[0] == "_backfill_lanes.py":
            assert lane.args[1] in _backfill_lanes.LANES, name


def test_global_metoffice_lanes_take_turns_and_uk_runs_alone():
    """The two global lanes share a group; the UK lane is not held up behind them."""
    groups = {n: lane.group for n, lane in mac.LANES.items() if n.startswith("metoffice_global")}
    assert len(groups) == 2 and set(groups.values()) == {"metoffice_global"}
    assert mac.LANES["metoffice_uk_deterministic_2km"].group is None


def test_group_members_run_one_pass():
    """Group members get --once; solo box lanes and obs lanes do not."""
    lane = mac.LANES["metoffice_global_deterministic_10km"]
    assert mac.command(lane, once=True)[-1] == "--once"
    assert "--once" not in mac.command(mac.LANES["amps_d2"])
    assert mac.command(mac.LANES["coops"], once=True)[:3] == [sys.executable, "-u", "_run_obs.py"]


def test_wait_after():
    """The wait before a rerun follows the lane's exit status."""
    assert mac.wait_after(0, once=True) == mac.AFTER_PASS
    assert mac.wait_after(mac.EXIT_FAILURE_STREAK, once=False) == mac.AFTER_FAILURE_STREAK
    assert mac.wait_after(mac.EXIT_UNAVAILABLE, once=False) == mac.AFTER_UNAVAILABLE
    assert mac.wait_after(-9, once=False) == mac.AFTER_CRASH


def test_runner_restarts_and_stops(tmp_path, monkeypatch):
    """A solo lane is run again after it exits, and terminate stops it."""
    monkeypatch.setattr(mac, "LOG_DIR", tmp_path)
    monkeypatch.setattr(mac, "AFTER_CRASH", 0)
    monkeypatch.setitem(mac.LANES, "fake", mac.Lane(["-c", "import sys; sys.exit(1)"]))
    runner = mac.Runner(["fake"])
    thread = threading.Thread(target=runner.solo, args=("fake",))
    thread.start()
    log = tmp_path / "fake.log"
    deadline = time.monotonic() + 60
    while not (log.exists() and log.read_text().count("exit 1") >= 2):
        assert time.monotonic() < deadline, "the lane was not run a second time"
        time.sleep(0.1)
    runner.terminate()
    thread.join(timeout=10)
    assert not thread.is_alive()

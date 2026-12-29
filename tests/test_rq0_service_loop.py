"""The rq0 service loop schedules its first pass after the first settled day and logs its lines."""

import importlib.util
import json
import pathlib

import numpy as np
import pandas as pd

from planetary_datasets.providers.odim import pvol, rq0

SCRIPTS = pathlib.Path(__file__).resolve().parents[1] / "scripts"


def _load():
    path = SCRIPTS / "rq0_forward_loop.py"
    spec = importlib.util.spec_from_file_location("rq0_forward_loop", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _repo(keys):
    import icechunk
    import zarr

    repo = icechunk.Repository.create(icechunk.in_memory_storage())
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, mode="a").create_group("volumes")
    group.create_array("key", data=np.array(keys, dtype=str))
    session.commit("x")
    return repo


def test_the_first_pass_is_after_the_first_settled_day():
    """Nothing runs before 02:30 UTC two days after FORWARD_START (the zip lands next evening)."""
    loop = _load()
    start = pd.Timestamp(rq0.FORWARD_START, tz="UTC")
    assert loop.FIRST_PASS == start + pd.Timedelta(days=2, hours=2, minutes=30)
    assert loop.WORKERS <= rq0.MAX_WORKERS


def test_a_pass_forwards_active_radars_and_reads_a_sample_back(tmp_path, monkeypatch):
    """One failed radar is reported; the others are forwarded and read back; idle ones skipped."""
    loop = _load()
    loop.LOGS = tmp_path
    monkeypatch.setattr(rq0, "Source", lambda: object())
    monkeypatch.setattr(loop, "active_sites", lambda source, days: ["2", "3"])
    monkeypatch.setattr(rq0, "list_sites", lambda source: ["2", "3", "4", "5"])
    monkeypatch.setattr(rq0, "store_exists", lambda site: site == "4")

    def forward(site, source=None, workers=16):
        if site == "3":
            raise RuntimeError("boom")
        return {"volumes": 288, "referenced": 287, "sweeps": 100, "refs": 5, "late": 1}

    rows = pd.DataFrame({"key": ["a"], "time": [pd.Timestamp("2027-01-01T00:05")]})
    monkeypatch.setattr(rq0, "forward", forward)
    monkeypatch.setattr(rq0, "list_site_days", lambda site, days, store=None: rows)
    monkeypatch.setattr(rq0, "open_site_repo", lambda site, create=True: _repo(["a"]))
    ok = {"volumes": 1, "quantities": 6, "mismatches": []}
    monkeypatch.setattr(
        pvol, "readback", lambda repo, row, store, fetch, per_volume=None, number_sweeps=False: ok
    )
    stats = loop.one_pass()
    assert list(stats["failed_radars"]) == ["3"]
    assert stats["radars"] == 3
    assert stats["volumes"] == 576 and stats["problems"] == 2
    check = json.loads((tmp_path / "readback.jsonl").read_text())
    assert check["volumes"] == 2 and check["quantities"] == 12 and check["mismatches"] == []
    assert len((tmp_path / "stats.jsonl").read_text().splitlines()) == 1


def test_active_sites_are_those_with_a_recent_zip():
    """Only radars with a zip on one of the days are active."""
    loop = _load()
    day = pd.Timestamp("2027-01-05").date()

    class Source(rq0.Source):
        def request(self, url, byte_range=None, method="GET"):
            if url.endswith("rq0/catalog.xml"):
                return b'<c><catalogRef ID="rq0/2"/><catalogRef ID="rq0/3"/></c>', {}
            site = url.split("/rq0/")[1].split("/")[0]
            name = f"{site}_20270105.pvol.zip" if site == "2" else f"{site}_20260101.pvol.zip"
            return (
                f'<catalog><dataset name="{name}"><date type="modified">2027-01-06T19:00:00Z'
                "</date></dataset></catalog>"
            ).encode(), {}

    assert loop.active_sites(Source(), [day]) == ["2"]


def test_the_readback_day_is_two_days_before_the_newest_settled_one():
    """The day read back follows the settle time, not the calendar day of the pass."""
    loop = _load()
    now = pd.Timestamp("2027-01-10T02:30", tz="UTC").to_pydatetime()
    assert loop.readback_day(now) == pd.Timestamp("2027-01-07").date()
    late = pd.Timestamp("2027-01-10T07:00", tz="UTC").to_pydatetime()
    assert loop.readback_day(late) == pd.Timestamp("2027-01-08").date()


def test_failures_back_off_exponentially_up_to_a_day():
    """2 h, 4 h, 8 h, 16 h, then 24 h; the next pass is the sooner of the day and a retry."""
    loop = _load()
    hours = [loop.backoff(n) / pd.Timedelta(hours=1) for n in range(1, 8)]
    assert hours == [2, 4, 8, 16, 24, 24, 24]
    now = pd.Timestamp("2027-01-10T03:00", tz="UTC")
    state = {"5": {"failures": 2, "retry_at": (now + loop.backoff(2)).isoformat()}}
    assert loop.due(state, "6", now) and not loop.due(state, "5", now)
    assert loop.next_pass_at(state, now) == now + pd.Timedelta(hours=4)
    assert loop.next_pass_at({}, now) == pd.Timestamp("2027-01-11T02:30", tz="UTC")
    assert loop.due(state, "5", now + pd.Timedelta(hours=4))


def test_a_pass_backs_off_a_failed_radar_and_clears_it_on_success(tmp_path, monkeypatch):
    """A failed radar is skipped until its retry is due, then forwarded and forgotten."""
    loop = _load()
    loop.LOGS = tmp_path
    monkeypatch.setattr(rq0, "Source", lambda: object())
    monkeypatch.setattr(loop, "active_sites", lambda source, days: ["2"])
    monkeypatch.setattr(rq0, "list_sites", lambda source: ["2"])
    monkeypatch.setattr(rq0, "store_exists", lambda site: False)
    monkeypatch.setattr(loop, "read_back", lambda day: True)
    calls = []
    broken = [True]

    def forward(site, source=None, workers=16):
        calls.append(site)
        if broken[0]:
            raise RuntimeError("down")
        return {"volumes": 1, "referenced": 1}

    monkeypatch.setattr(rq0, "forward", forward)
    assert list(loop.one_pass()["failed_radars"]) == ["2"]
    second = loop.one_pass()
    assert calls == ["2"] and second["backoff_radars"] == ["2"]
    state = loop.load_state()
    state["2"]["retry_at"] = "2000-01-01T00:00:00+00:00"
    loop.save_state(state)
    broken[0] = False
    assert loop.one_pass()["failed_radars"] == {} and calls == ["2", "2"]
    assert loop.load_state() == {}


def test_a_stale_claim_is_reported_with_its_holder_and_not_released(tmp_path, monkeypatch):
    """A killed run's claim is named in stats.jsonl; only a manual release clears it."""
    import icechunk
    import zarr

    loop = _load()
    loop.LOGS = tmp_path
    repo = icechunk.Repository.create(icechunk.in_memory_storage())
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="a").attrs["writer"] = "rq0@dead:1:abc"
    session.commit("stale")
    monkeypatch.setattr(rq0, "Source", lambda: object())
    monkeypatch.setattr(loop, "active_sites", lambda source, days: ["2"])
    monkeypatch.setattr(rq0, "list_sites", lambda source: ["2"])
    monkeypatch.setattr(rq0, "store_exists", lambda site: True)
    monkeypatch.setattr(rq0, "open_site_repo", lambda site, config=None, create=True: repo)
    monkeypatch.setattr(loop, "read_back", lambda day: True)

    def forward(site, source=None, workers=16):
        with rq0.writer_claim(repo):
            raise AssertionError("the claim must not be taken")

    monkeypatch.setattr(rq0, "forward", forward)
    stats = loop.one_pass()
    assert "rq0@dead:1:abc" in stats["stale_claims"]["2"]
    line = json.loads((tmp_path / "stats.jsonl").read_text())
    assert "rq0@dead:1:abc" in line["stale_claims"]["2"]
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["writer"] == "rq0@dead:1:abc"
    loop.release("2", "rq0@dead:1:abc")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert not root.attrs["writer"]


def test_a_real_claim_is_released_when_the_block_fails():
    """rq0.writer_claim (no stub) frees the store when the write raises."""
    import icechunk
    import zarr

    repo = icechunk.Repository.create(icechunk.in_memory_storage())
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="a")
    session.commit("root")
    try:
        with rq0.writer_claim(repo):
            held = zarr.open_group(repo.readonly_session("main").store, mode="r")
            assert held.attrs["writer"].startswith("rq0@")
            raise RuntimeError("write failed")
    except RuntimeError:
        pass
    assert not zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["writer"]


def test_a_vacuous_or_failed_readback_is_not_accepted(tmp_path, monkeypatch):
    """Zero quantities writes no line; a line with errors or no quantities leaves the day open."""
    loop = _load()
    loop.LOGS = tmp_path
    day = pd.Timestamp("2027-01-07").date()
    assert not loop.read_back(day)
    path = tmp_path / "readback.jsonl"
    path.write_text(json.dumps({"day": str(day), "quantities": 0, "errors": {}}) + "\n")
    assert not loop.read_back(day)
    path.write_text(json.dumps({"day": str(day), "quantities": 6, "errors": {"2": "x"}}) + "\n")
    assert not loop.read_back(day)
    path.write_text(json.dumps({"day": str(day), "quantities": 6, "errors": {}}) + "\n")
    assert loop.read_back(day)

    rows = pd.DataFrame({"key": ["a"], "time": [pd.Timestamp("2027-01-07T00:05")]})
    monkeypatch.setattr(rq0, "list_site_days", lambda site, days, store=None: rows)
    monkeypatch.setattr(rq0, "open_site_repo", lambda site, create=True: _repo(["a"]))
    zero = {"volumes": 1, "quantities": 0, "mismatches": []}
    monkeypatch.setattr(
        pvol, "readback", lambda repo, row, store, fetch, per_volume=None, number_sweeps=False: zero
    )
    out = loop.readback(["2"], day, object())
    assert out["quantities"] == 0 and out["volumes"] == 0 and "2" in out["errors"]


def test_no_store_is_created_for_a_radar_without_settled_volumes(tmp_path, monkeypatch):
    """forward() on a missing store with an unsettled or empty listing creates nothing."""
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path))
    from planetary_datasets.config import get_config

    get_config.cache_clear() if hasattr(get_config, "cache_clear") else None
    now = pd.Timestamp("2027-01-10T12:00", tz="UTC").to_pydatetime()
    empty = pd.DataFrame(
        {"key": [], "time": pd.to_datetime([]), "last_modified": pd.to_datetime([])}
    )
    monkeypatch.setattr(rq0, "_year_catalog", lambda source, site, year: {})
    out = rq0.forward("2", now=now, source=object(), lister=lambda *a: empty)
    assert out["volumes"] == 0
    assert not rq0.store_exists("2")
    assert list(tmp_path.iterdir()) == []


def test_a_dropped_radars_stale_retry_does_not_pull_the_next_pass_into_the_past(
    tmp_path, monkeypatch
):
    """State of a radar no longer in the pass is pruned, and past retries are ignored."""
    loop = _load()
    loop.LOGS = tmp_path
    now = pd.Timestamp("2027-01-10T03:00", tz="UTC")
    old = {"9": {"failures": 3, "retry_at": "2027-01-01T00:00:00+00:00"}}
    assert loop.next_pass_at(old, now) == pd.Timestamp("2027-01-11T02:30", tz="UTC")
    loop.save_state(old)
    monkeypatch.setattr(rq0, "Source", lambda: object())
    monkeypatch.setattr(loop, "active_sites", lambda source, days: ["2"])
    monkeypatch.setattr(rq0, "list_sites", lambda source: ["2", "9"])
    monkeypatch.setattr(rq0, "store_exists", lambda site: False)
    monkeypatch.setattr(loop, "read_back", lambda day: True)
    monkeypatch.setattr(rq0, "forward", lambda site, source=None, workers=16: {})
    loop.one_pass()
    assert loop.load_state() == {}

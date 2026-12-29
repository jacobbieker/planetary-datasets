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
    monkeypatch.setattr(loop, "active_sites", lambda source, days: ["2", "3", "4"])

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

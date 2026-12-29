"""The FMI service loop schedules its first pass after the forward start and logs its lines."""

import importlib.util
import json
import pathlib

import numpy as np
import pandas as pd

from planetary_datasets.providers.odim import fmi, pvol

SCRIPTS = pathlib.Path(__file__).resolve().parents[1] / "scripts"


def _load():
    path = SCRIPTS / "fmi_forward_loop.py"
    spec = importlib.util.spec_from_file_location("fmi_forward_loop", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_first_pass_is_after_the_first_settled_day():
    """Nothing runs before 01:10 UTC the day after FORWARD_START."""
    loop = _load()
    start = pd.Timestamp(fmi.FORWARD_START, tz="UTC")
    assert loop.FIRST_PASS == start + pd.Timedelta(days=1, hours=1, minutes=10)


def _repo(keys):
    import icechunk
    import zarr

    repo = icechunk.Repository.create(icechunk.in_memory_storage())
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, mode="a").create_group("volumes")
    group.create_array("key", data=np.array(keys, dtype=str))
    session.commit("x")
    return repo


def test_a_pass_forwards_every_radar_and_reads_a_sample_back(tmp_path, monkeypatch):
    """One failed radar is reported and the others are forwarded and read back."""
    loop = _load()
    loop.LOGS = tmp_path
    monkeypatch.setattr(fmi, "source_store", lambda: object())
    monkeypatch.setattr(fmi, "listed_sites", lambda day, store=None: ["fianj", "fikor", "fiuta"])

    def forward(site, store=None, workers=4):
        if site == "fikor":
            raise RuntimeError("boom")
        return {"volumes": 288, "referenced": 287, "sweeps": 100, "refs": 5, "late": 1}

    rows = pd.DataFrame({"key": ["a"], "time": [pd.Timestamp("2027-01-01T00:05")]})
    monkeypatch.setattr(fmi, "forward", forward)
    monkeypatch.setattr(fmi, "list_site_days", lambda site, days, store=None: rows)
    monkeypatch.setattr(fmi, "open_site_repo", lambda site, create=True: _repo(["a"]))
    ok = {"volumes": 1, "quantities": 9, "mismatches": []}
    monkeypatch.setattr(pvol, "readback", lambda repo, row, store, fetch: ok)
    stats = loop.one_pass()
    assert list(stats["failed_radars"]) == ["fikor"]
    assert stats["volumes"] == 576 and stats["problems"] == 2
    check = json.loads((tmp_path / "readback.jsonl").read_text())
    assert check["volumes"] == 2 and check["quantities"] == 18 and check["mismatches"] == []
    assert len((tmp_path / "stats.jsonl").read_text().splitlines()) == 1


def test_readback_skips_volumes_not_in_the_store(monkeypatch):
    """A listed volume that is not in /volumes is not a mismatch; it is left out."""
    loop = _load()
    repo = _repo(["held"])
    rows = pd.DataFrame({"key": ["held", "problem"], "time": [pd.Timestamp("2027-01-01")] * 2})
    seen = []
    monkeypatch.setattr(fmi, "list_site_days", lambda site, days, store=None: rows)
    monkeypatch.setattr(fmi, "open_site_repo", lambda site, create=True: repo)
    ok = {"volumes": 1, "quantities": 1, "mismatches": []}

    def fake(repo, row, store, fetch):
        seen.extend(row["key"])
        return ok

    monkeypatch.setattr(pvol, "readback", fake)
    loop.readback(["fianj"], pd.Timestamp("2027-01-01").date(), object())
    assert seen == ["held"]

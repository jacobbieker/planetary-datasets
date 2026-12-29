"""The ORD service loop waits for the backfill's writer claim and logs its lines."""

import importlib.util
import json
import pathlib

import pandas as pd
import pytest

from planetary_datasets.providers.odim import ord_comp, pvol

SCRIPTS = pathlib.Path(__file__).resolve().parents[1] / "scripts"


def _load():
    path = SCRIPTS / "ord_forward_loop.py"
    spec = importlib.util.spec_from_file_location("ord_forward_loop", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def loop(tmp_path, monkeypatch):
    module = _load()
    module.LOGS = tmp_path
    monkeypatch.setattr(ord_comp, "source_store", lambda: object())
    monkeypatch.setattr(ord_comp, "open_repo", lambda *a, **k: object())
    return module


def test_a_pass_while_the_backfill_holds_the_store_writes_nothing(loop, tmp_path, monkeypatch):
    """WriterError means wait: no stats line, no readback line."""

    def forward(**kwargs):
        raise pvol.WriterError("the store's writer is 'backfill', not 'forward'")

    monkeypatch.setattr(ord_comp, "forward", forward)
    assert loop.one_pass() is None
    assert not (tmp_path / "stats.jsonl").exists()


def test_a_pass_that_referenced_files_reads_a_sample_back(loop, tmp_path, monkeypatch):
    """The stats line counts the problems and the readback line is written."""
    monkeypatch.setattr(
        ord_comp,
        "forward",
        lambda **kw: {"volumes": 576, "referenced": 575, "sweeps": 1, "refs": 3, "late": 0},
    )
    ok = {"day": "2027-01-01", "files": 8, "layers": 16, "mismatches": [], "errors": ""}
    monkeypatch.setattr(loop, "readback", lambda repo, day, store: ok)
    stats = loop.one_pass()
    assert stats["problems"] == 1 and stats["error"] == ""
    assert json.loads((tmp_path / "readback.jsonl").read_text())["files"] == 8


def test_a_failed_forward_is_reported_not_raised(loop, tmp_path, monkeypatch):
    """Any other error is in the stats line and no readback is attempted."""

    def forward(**kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(ord_comp, "forward", forward)
    stats = loop.one_pass()
    assert stats["error"].startswith("RuntimeError") and stats["referenced"] == 0
    assert not (tmp_path / "readback.jsonl").exists()
    assert pd.Timestamp(stats["pass_start"]).tz is not None

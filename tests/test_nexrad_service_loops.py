"""The NEXRAD service loops schedule their first pass after the forward start."""

import importlib.util
import pathlib

import pandas as pd

from planetary_datasets.providers.nexrad import sweeps

SCRIPTS = pathlib.Path(__file__).resolve().parents[1] / "scripts"


def _load(name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_first_forward_pass_is_after_the_first_settled_day():
    """Nothing runs before 02:10 UTC the day after FORWARD_START."""
    loop = _load("nexrad_forward_loop")
    start = pd.Timestamp(sweeps.FORWARD_START, tz="UTC")
    assert loop.FIRST_PASS == start + pd.Timedelta(days=1, hours=2, minutes=10)


def test_the_first_readback_is_the_morning_after():
    """The sampled readback starts at 09:00 UTC the day after FORWARD_START."""
    loop = _load("nexrad_readback_loop")
    start = pd.Timestamp(sweeps.FORWARD_START, tz="UTC")
    assert loop.first_readback() == start + pd.Timedelta(days=1, hours=9)


def test_the_stores_are_sized_once_a_week(tmp_path):
    """A pass sizes the stores only if the last sized pass is a week old."""
    import json

    loop = _load("nexrad_forward_loop")
    stats = tmp_path / "stats.jsonl"
    now = pd.Timestamp("2027-01-10T02:10:00Z")
    assert loop.size_due(now, stats)
    lines = [
        {"pass_start": "2027-01-04T02:10:00+00:00", "store_bytes": 10},
        {"pass_start": "2027-01-05T02:10:00+00:00", "store_bytes": None},
        {"pass_start": "2027-01-06T02:10:00+00:00", "store_bytes": -1},
    ]
    stats.write_text("".join(json.dumps(line) + "\n" for line in lines))
    assert not loop.size_due(now, stats)
    assert loop.size_due(now + pd.Timedelta(days=1), stats)

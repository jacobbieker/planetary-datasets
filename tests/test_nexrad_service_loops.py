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

"""Tests of the eccodes_grib codec package."""

from __future__ import annotations

import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import eccodes
import numpy as np
import pytest

import eccodes_grib_codec as codec


def message(seed: int = 0, shape=(4, 5)) -> bytes:
    """A small regular lat/lon GRIB2 message with random values."""
    handle = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
    try:
        eccodes.codes_set(handle, "Ni", shape[1])
        eccodes.codes_set(handle, "Nj", shape[0])
        eccodes.codes_set(handle, "packingType", "grid_simple")
        values = np.random.default_rng(seed).random(shape[0] * shape[1])
        eccodes.codes_set_values(handle, values)
        return eccodes.codes_get_message(handle)
    finally:
        eccodes.codes_release(handle)


def test_entry_point_registers_the_codec_in_a_fresh_interpreter():
    """A reader that never imports the package still finds the codec by name."""
    code = (
        "import sys\n"
        "from importlib.metadata import entry_points\n"
        "eps = entry_points(group='zarr.codecs')\n"
        "assert any(e.name == 'eccodes_grib' for e in eps), 'no entry point'\n"
        "from zarr.registry import get_codec_class\n"
        "cls = get_codec_class('eccodes_grib')\n"
        "assert cls.__name__ == 'EccodesGribCodec'\n"
        "assert 'planetary_datasets' not in sys.modules\n"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


def test_round_trip_matches_eccodes():
    """Decoding gives ecCodes' own values, and north_up flips the rows."""
    blob = message()
    handle = eccodes.codes_new_from_message(blob)
    want = eccodes.codes_get_values(handle).reshape(4, 5)
    eccodes.codes_release(handle)
    np.testing.assert_array_equal(codec.decode_message(blob, (4, 5)), want)
    np.testing.assert_array_equal(codec.decode_message(blob, (4, 5), north_up=True), want[::-1])
    with pytest.raises(ValueError):
        codec.decode_message(blob, (3, 3))


def test_metadata_round_trip_and_unknown_key():
    """to_dict and from_dict agree, and an unknown key is an error."""
    assert codec.EccodesGribCodec().to_dict() == {"name": "eccodes_grib"}
    flipped = {"name": "eccodes_grib", "configuration": {"north_up": True}}
    assert codec.EccodesGribCodec.from_dict(flipped).to_dict() == flipped
    with pytest.raises(ValueError, match="unknown configuration"):
        codec.EccodesGribCodec.from_dict({"name": "eccodes_grib", "configuration": {"x": 1}})


def test_parallel_decode_matches_serial_and_holds_the_lock():
    """Many threads decode to the serial results, with the decode lock a real lock."""
    assert isinstance(codec.ECCODES_LOCK, type(threading.Lock()))
    messages = [message(seed) for seed in range(4)]
    serial = [codec.decode_message(m, (4, 5)) for m in messages]
    with ThreadPoolExecutor(8) as pool:
        parallel = list(pool.map(lambda m: codec.decode_message(m, (4, 5)), messages * 8))
    for i, got in enumerate(parallel):
        np.testing.assert_array_equal(got, serial[i % len(messages)])

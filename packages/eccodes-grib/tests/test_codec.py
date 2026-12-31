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


def test_store_opens_with_plain_xarray_without_importing_grib_refs(tmp_path):
    """A zarr v3 store whose chunk is a GRIB message reads in a fresh interpreter."""
    blob = message(3)
    handle = eccodes.codes_new_from_message(blob)
    want = eccodes.codes_get_values(handle).reshape(4, 5)
    eccodes.codes_release(handle)
    got = read_store(tmp_path, blob, "float64")
    np.testing.assert_array_equal(got, want)


def read_store(tmp_path, blob: bytes, dtype: str) -> np.ndarray:
    """Write a one-chunk store of ``blob`` and read it back with plain xarray in a subprocess."""
    import json

    root = tmp_path / "store.zarr"
    (root / "field" / "c" / "0" / "0").mkdir(parents=True)
    (root / "zarr.json").write_text(
        json.dumps({"zarr_format": 3, "node_type": "group", "attributes": {}})
    )
    (root / "field" / "zarr.json").write_text(
        json.dumps(
            {
                "zarr_format": 3,
                "node_type": "array",
                "shape": [4, 5],
                "data_type": dtype,
                "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [4, 5]}},
                "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
                "fill_value": "NaN",
                "codecs": [{"name": "eccodes_grib"}],
                "dimension_names": ["y", "x"],
                "attributes": {},
            }
        )
    )
    (root / "field" / "c" / "0" / "0").rmdir()
    (root / "field" / "c" / "0").mkdir(exist_ok=True)
    (root / "field" / "c" / "0" / "0").write_bytes(blob)
    out = tmp_path / "got.npy"
    code = (
        "import sys, numpy as np, xarray as xr\n"
        f"ds = xr.open_zarr({str(root)!r}, consolidated=False)\n"
        f"np.save({str(out)!r}, ds['field'].values)\n"
        "assert not any('grib_refs' in m for m in sys.modules), 'grib_refs imported'\n"
        "assert 'planetary_datasets' not in sys.modules\n"
    )
    done = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    return np.load(out)


def test_async_decode_path_casts_dtype_and_keeps_shape(tmp_path):
    """The store read casts the float64 decode to the array dtype, in the chunk's shape."""
    blob = message(5)
    handle = eccodes.codes_new_from_message(blob)
    want = eccodes.codes_get_values(handle).reshape(4, 5)
    eccodes.codes_release(handle)
    got = read_store(tmp_path, blob, "float32")
    assert got.dtype == np.float32 and got.shape == (4, 5)
    np.testing.assert_array_equal(got, want.astype(np.float32))


def test_bitmap_missing_point_decodes_to_nan():
    """A point masked by the bitmap is NaN, the rest are the packed values."""
    handle = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
    try:
        eccodes.codes_set(handle, "Ni", 5)
        eccodes.codes_set(handle, "Nj", 4)
        eccodes.codes_set(handle, "packingType", "grid_simple")
        eccodes.codes_set(handle, "bitmapPresent", 1)
        eccodes.codes_set(handle, "missingValue", 9999.0)
        values = np.arange(20, dtype=float)
        values[7] = 9999.0
        eccodes.codes_set_values(handle, values)
        blob = eccodes.codes_get_message(handle)
    finally:
        eccodes.codes_release(handle)
    got = codec.decode_message(blob, (4, 5))
    assert np.isnan(got.ravel()[7]) and np.isnan(got).sum() == 1
    np.testing.assert_allclose(np.delete(got.ravel(), 7), np.delete(np.arange(20.0), 7), atol=1e-3)

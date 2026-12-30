"""Offline tests for the ``mrms_grib2`` codec: GRIB2 decode and a read through zarr."""

from __future__ import annotations

import gzip

import numpy as np
import pytest
import zarr
from grib2_fixtures import grib2
from mrms_grib2_codec import CODEC_NAME, MrmsGrib2Codec, decode_grib2, decode_grib2_gz

NY, NX = 6, 8


def _field(seed: int = 0) -> np.ndarray:
    rng = np.random.default_rng(seed)
    return np.round(rng.uniform(-30, 60, (NY, NX)), 1).astype("f4")


@pytest.mark.parametrize(("template", "bitmap"), [(41, False), (0, False), (41, True), (0, True)])
def test_decode_roundtrip(template, bitmap):
    """PNG and simple packing, with and without a bitmap, decode exactly."""
    values = _field()
    if bitmap:
        values[1, 2] = values[4, 5] = -999
    out = decode_grib2(grib2(values, template=template, bitmap=bitmap))
    np.testing.assert_array_equal(out, values)
    assert out.dtype == np.dtype("<f4")


def test_decode_rejects_other_scan_mode():
    """Only scan mode 0 (west to east, north to south) is accepted."""
    raw = bytearray(grib2(np.zeros((NY, NX), "f4")))
    raw[16 + 21 + 71] = 64
    with pytest.raises(ValueError, match="scanning mode"):
        decode_grib2(bytes(raw))


def test_gz_decode():
    """The gzip layer is undone before the GRIB2 decode."""
    values = np.arange(NY * NX, dtype="f4").reshape(NY, NX)
    np.testing.assert_array_equal(decode_grib2_gz(gzip.compress(grib2(values))), values)


def test_metadata_roundtrip():
    """The codec writes and parses its own metadata JSON."""
    codec = MrmsGrib2Codec()
    assert codec.to_dict() == {"name": CODEC_NAME, "configuration": {}}
    assert MrmsGrib2Codec.from_dict({"name": CODEC_NAME}) == codec


def test_read_through_zarr(tmp_path):
    """Each chunk is a whole ``.grib2.gz`` file, as in the virtual store."""
    fields = [_field(0), _field(1)]
    fields[1][0, 0] = -999
    arr = zarr.create_array(
        tmp_path / "store.zarr",
        shape=(2, NY, NX),
        chunks=(1, NY, NX),
        dtype="float32",
        fill_value=-999.0,
        compressors=[{"name": CODEC_NAME, "configuration": {}}],
    )
    for i, field in enumerate(fields):
        (tmp_path / "store.zarr" / "c" / str(i) / "0").mkdir(parents=True)
        (tmp_path / "store.zarr" / "c" / str(i) / "0" / "0").write_bytes(
            gzip.compress(grib2(field, bitmap=True))
        )
    reopened = zarr.open_array(tmp_path / "store.zarr", mode="r")
    np.testing.assert_array_equal(reopened[:], np.stack(fields))
    assert arr.metadata.to_dict()["codecs"][-1]["name"] == CODEC_NAME


def test_grid_mismatch_raises(tmp_path):
    """A file whose grid differs from the chunk shape is an error, not a reshape."""
    zarr.create_array(
        tmp_path / "s.zarr",
        shape=(1, NY + 1, NX),
        chunks=(1, NY + 1, NX),
        dtype="float32",
        fill_value=-999.0,
        compressors=[MrmsGrib2Codec()],
    )
    (tmp_path / "s.zarr" / "c" / "0" / "0").mkdir(parents=True)
    (tmp_path / "s.zarr" / "c" / "0" / "0" / "0").write_bytes(gzip.compress(grib2(_field())))
    with pytest.raises(ValueError, match="does not match chunk"):
        zarr.open_array(tmp_path / "s.zarr", mode="r")[:]


def test_encode_is_unsupported(tmp_path):
    """Writing through the codec fails loudly."""
    arr = zarr.create_array(
        tmp_path / "w.zarr",
        shape=(NY, NX),
        chunks=(NY, NX),
        dtype="float32",
        compressors=[MrmsGrib2Codec()],
    )
    with pytest.raises(NotImplementedError):
        arr[:] = 1.0

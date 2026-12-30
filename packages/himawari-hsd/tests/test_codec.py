"""Offline tests for the ``himawari_hsd`` codec: HSD decode, calibration, reads via zarr."""

from __future__ import annotations

import bz2

import numpy as np
import pytest
import zarr
from himawari_hsd_codec import (
    CODEC_NAME,
    HimawariHsdCodec,
    calibrate,
    decode_hsd,
    output_dtype,
    parse_header,
)
from hsd_fixtures import ERROR_COUNT, INFRARED, OUTSIDE_COUNT, VISIBLE, hsd

LINES, COLUMNS = 6, 8


def _counts(seed: int = 0, top: int = 2047) -> np.ndarray:
    counts = np.random.default_rng(seed).integers(1, top, (LINES, COLUMNS)).astype("u2")
    counts[0, 0] = ERROR_COUNT
    counts[0, 1] = OUTSIDE_COUNT
    return counts


@pytest.mark.parametrize("big_endian", [False, True])
def test_header_fields_and_counts_roundtrip(big_endian):
    counts = _counts()
    raw = hsd(counts, INFRARED, segment=3, first_line=1101, big_endian=big_endian)
    header = parse_header(raw)
    assert (header["band"], header["lines"], header["columns"]) == (13, LINES, COLUMNS)
    assert (header["segment"], header["total_segments"], header["first_line"]) == (3, 10, 1101)
    assert header["gain"] == INFRARED["gain"] and header["c1"] == INFRARED["c1"]
    assert header["endian"] == (">" if big_endian else "<")
    np.testing.assert_array_equal(decode_hsd(raw, "counts"), counts)


def test_bz2_and_plain_files_decode_the_same():
    counts = _counts()
    raw = hsd(counts, VISIBLE)
    np.testing.assert_array_equal(decode_hsd(bz2.compress(raw)), decode_hsd(raw))


def test_visible_radiance_uses_the_updated_coefficients_by_default():
    counts = _counts()
    header = parse_header(hsd(counts, VISIBLE))
    updated = calibrate(counts, header, "radiance")
    nominal = calibrate(counts, header, "radiance", calibration="nominal")
    valid = (counts != ERROR_COUNT) & (counts != OUTSIDE_COUNT)
    np.testing.assert_allclose(
        updated[valid],
        counts[valid] * np.float32(VISIBLE["updated_gain"]) + np.float32(VISIBLE["updated_offset"]),
        rtol=1e-6,
    )
    np.testing.assert_allclose(
        nominal[valid],
        counts[valid] * np.float32(VISIBLE["gain"]) + np.float32(VISIBLE["offset"]),
        rtol=1e-6,
    )
    assert np.isnan(updated[~valid]).all()


def test_reflectance_is_percent_and_clipped_at_zero():
    counts = _counts()
    counts[1, 1] = 1  # below the zero-radiance count, so negative radiance
    header = parse_header(hsd(counts, VISIBLE))
    radiance = calibrate(counts, header, "radiance")
    refl = calibrate(counts, header, "calibrated")
    valid = np.isfinite(radiance)
    expected = np.clip(radiance * np.float32(VISIBLE["rad2albedo"] * 100), 0, None)
    np.testing.assert_allclose(refl[valid], expected[valid], rtol=1e-6)
    assert refl[1, 1] == 0
    assert refl.dtype == np.float32


def test_brightness_temperature_inverts_planck():
    counts = _counts(top=4000)
    header = parse_header(hsd(counts, INFRARED))
    tb = calibrate(counts, header, "brightness_temperature")
    radiance = calibrate(counts, header, "radiance").astype("f8")
    c, h, k = INFRARED["speed_of_light"], INFRARED["planck"], INFRARED["boltzmann"]
    lam = INFRARED["wavelength_um"] * 1e-6
    te = (h * c / (k * lam)) / np.log(2 * h * c**2 / (radiance * 1e6 * lam**5) + 1)
    expected = INFRARED["c0"] + INFRARED["c1"] * te + INFRARED["c2"] * te**2
    valid = radiance > 0
    np.testing.assert_allclose(tb[valid], expected[valid], rtol=1e-5)
    assert np.isnan(tb[~valid]).all()
    assert 150 < np.nanmin(tb) and np.nanmax(tb) < 350


def test_band_type_mismatch_is_an_error():
    with pytest.raises(ValueError, match="no reflectance"):
        decode_hsd(hsd(_counts(), INFRARED), "reflectance")
    with pytest.raises(ValueError, match="no brightness temperature"):
        decode_hsd(hsd(_counts(), VISIBLE), "brightness_temperature")
    with pytest.raises(ValueError, match="output must be"):
        output_dtype("albedo")


def test_truncated_and_foreign_files_are_rejected():
    raw = hsd(_counts(), INFRARED)
    with pytest.raises(ValueError, match="truncated"):
        decode_hsd(raw[:-10])
    with pytest.raises(ValueError, match="not a Himawari"):
        decode_hsd(b"\x89HDF\r\n\x1a\n" + bytes(400))


def test_metadata_roundtrip():
    codec = HimawariHsdCodec(output="calibrated", calibration="nominal")
    assert codec.to_dict() == {
        "name": CODEC_NAME,
        "configuration": {"output": "calibrated", "calibration": "nominal"},
    }
    assert HimawariHsdCodec.from_dict(codec.to_dict()) == codec
    assert HimawariHsdCodec.from_dict({"name": CODEC_NAME}) == HimawariHsdCodec()
    with pytest.raises(ValueError):
        HimawariHsdCodec(output="nope")


@pytest.mark.parametrize("output", ["counts", "calibrated"])
def test_read_through_zarr(tmp_path, output):
    """Each chunk is a whole ``.DAT.bz2`` segment; two segments stack along y."""
    segments = [_counts(0, 4000), _counts(1, 4000)]
    path = tmp_path / "store.zarr"
    zarr.create_array(
        path,
        shape=(1, 2 * LINES, COLUMNS),
        chunks=(1, LINES, COLUMNS),
        dtype=output_dtype(output),
        fill_value=65535 if output == "counts" else np.nan,
        compressors=[HimawariHsdCodec(output=output)],
    )
    for i, counts in enumerate(segments):
        (path / "c" / "0" / str(i)).mkdir(parents=True)
        blob = bz2.compress(hsd(counts, INFRARED, segment=i + 1, first_line=1 + i * LINES))
        (path / "c" / "0" / str(i) / "0").write_bytes(blob)
    values = zarr.open_array(path, mode="r")[:]
    expected = np.concatenate([decode_hsd(hsd(c, INFRARED), output) for c in segments], axis=0)[
        None
    ]
    np.testing.assert_array_equal(values, expected)


def test_segment_shape_mismatch_raises(tmp_path):
    path = tmp_path / "s.zarr"
    zarr.create_array(
        path,
        shape=(1, LINES + 1, COLUMNS),
        chunks=(1, LINES + 1, COLUMNS),
        dtype="uint16",
        compressors=[HimawariHsdCodec()],
    )
    (path / "c" / "0" / "0").mkdir(parents=True)
    (path / "c" / "0" / "0" / "0").write_bytes(hsd(_counts(), INFRARED))
    with pytest.raises(ValueError, match="does not match chunk"):
        zarr.open_array(path, mode="r")[:]


def test_dtype_mismatch_raises(tmp_path):
    path = tmp_path / "d.zarr"
    zarr.create_array(
        path,
        shape=(1, LINES, COLUMNS),
        chunks=(1, LINES, COLUMNS),
        dtype="uint16",
        compressors=[HimawariHsdCodec(output="calibrated")],
    )
    (path / "c" / "0" / "0").mkdir(parents=True)
    (path / "c" / "0" / "0" / "0").write_bytes(hsd(_counts(), INFRARED))
    with pytest.raises(ValueError, match="decodes to"):
        zarr.open_array(path, mode="r")[:]


def test_encode_is_unsupported(tmp_path):
    arr = zarr.create_array(
        tmp_path / "w.zarr",
        shape=(LINES, COLUMNS),
        chunks=(LINES, COLUMNS),
        dtype="uint16",
        compressors=[HimawariHsdCodec()],
    )
    with pytest.raises(NotImplementedError):
        arr[:] = 1

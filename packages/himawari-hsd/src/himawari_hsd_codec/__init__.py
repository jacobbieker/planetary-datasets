"""Zarr v3 codec that reads one Himawari AHI HSD segment file as an array chunk.

JMA distributes Himawari-8/9 AHI full-disk L1b as Himawari Standard Data (HSD): one binary
file per band and per tenth of the disk, ``HS_H09_<date>_<time>_B<bb>_FLDK_R<rr>_S<ss>10.DAT``.
NOAA's open-data buckets (``noaa-himawari8``, ``noaa-himawari9``, ``AHI-L1b-FLDK/``) hold
these files bz2-compressed as a whole, so no byte range of an object holds array values and
no VirtualiZarr parser can reference into them. A virtual chunk can still point at the
*whole* object, though, if the chunk's decode chain knows how to undo bz2 and read HSD.

This codec is that chain. Registered as ``himawari_hsd``, it turns the stored bytes into the
raw little-endian values the array's ``bytes`` codec expects, so the chunk is one segment:
``(lines, columns)`` of counts, or of calibrated values worked out from that file's own
calibration block (block 5). Calibration therefore always follows the file, however often
JMA updates the coefficients.

Configuration:

``output``
    ``"counts"`` (``uint16``, as stored), ``"radiance"`` (``float32``, W m-2 sr-1 um-1),
    ``"reflectance"`` (``float32``, percent, bands 1-6), ``"brightness_temperature"``
    (``float32``, K, bands 7-16) or ``"calibrated"``, which is reflectance for bands 1-6 and
    brightness temperature for 7-16. Error and off-disk pixels are NaN in every float output.
``calibration``
    ``"update"`` (default) uses the updated visible/near-IR count-to-radiance coefficients in
    block 5 when the file has them, as satpy does by default; ``"nominal"`` always uses the
    original ones. Infrared bands only have the nominal ones.

Installing this package is enough: zarr finds the codec through the ``zarr.codecs`` entry
point, so ``xr.open_zarr`` reads arrays that name it with no import. Importing the module
registers it as well.
"""

from __future__ import annotations

import bz2
import struct
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import numpy as np
from zarr.abc.codec import BytesBytesCodec
from zarr.core.buffer import Buffer
from zarr.core.common import parse_named_configuration
from zarr.registry import register_codec

if TYPE_CHECKING:
    from typing import Self

    from zarr.core.array_spec import ArraySpec

__version__ = "0.1.0"
__all__ = [
    "CODEC_NAME",
    "OUTPUTS",
    "HimawariHsdCodec",
    "calibrate",
    "decode_hsd",
    "output_dtype",
    "parse_header",
]

CODEC_NAME = "himawari_hsd"

#: Every value ``output`` may take.
OUTPUTS = ("counts", "radiance", "reflectance", "brightness_temperature", "calibrated")
CALIBRATION_MODES = ("update", "nominal")

#: AHI bands 1-6 are visible/near-infrared (reflectance); 7-16 are infrared.
_LAST_VISIBLE_BAND = 6

_BZ2_MAGIC = b"BZh"
_BLOCK1_LENGTH = 282


def output_dtype(output: str) -> np.dtype:
    """The array dtype an ``output`` decodes to."""
    _check_output(output)
    return np.dtype("<u2") if output == "counts" else np.dtype("<f4")


def _check_output(output: str) -> None:
    if output not in OUTPUTS:
        raise ValueError(f"output must be one of {OUTPUTS}, got {output!r}")


def _blocks(raw: bytes, endian: str) -> dict[int, tuple[int, int]]:
    """``{block number: (start, length)}`` for every header block, walking their lengths.

    Block 10 (error information) is the one block whose length field is four bytes; every
    other block's is two.
    """
    blocks: dict[int, tuple[int, int]] = {}
    pos = 0
    total_blocks = struct.unpack_from(endian + "H", raw, 3)[0]
    header_length = struct.unpack_from(endian + "I", raw, 70)[0]
    for _ in range(total_blocks):
        number = raw[pos]
        if number == 10:
            length = struct.unpack_from(endian + "I", raw, pos + 1)[0]
        else:
            length = struct.unpack_from(endian + "H", raw, pos + 1)[0]
        if length <= 0 or pos + length > header_length:
            raise ValueError(f"HSD header block {number} at {pos} has a bad length {length}")
        blocks[number] = (pos, length)
        pos += length
    return blocks


def parse_header(raw: bytes) -> dict[str, Any]:
    """The HSD header fields the decode and calibration need.

    Args:
        raw: An uncompressed HSD file, or at least its header.

    Returns:
        A flat dict: ``band``, ``wavelength_um``, ``columns``, ``lines``,
        ``bits_per_pixel``, ``valid_bits``, ``error_count``, ``outside_count``, ``gain``,
        ``offset``, ``header_length``, ``data_length``, ``endian`` (``"<"``/``">"``),
        ``observation_start_mjd``, ``observation_end_mjd``, ``satellite``, ``area``,
        ``timeline``, ``file_format_version``, ``segment``, ``total_segments``,
        ``first_line``, ``sub_lon``, ``cfac``, ``lfac``, ``coff``, ``loff``, ``compression``,
        and per band type either ``rad2albedo``, ``updated_gain``, ``updated_offset``,
        ``calibration_update_mjd`` (bands 1-6) or ``c0``, ``c1``, ``c2``, ``speed_of_light``,
        ``planck``, ``boltzmann`` (bands 7-16).
    """
    if len(raw) < _BLOCK1_LENGTH or raw[0] != 1:
        raise ValueError("not a Himawari Standard Data file (no basic information block)")
    endian = ">" if raw[5] == 1 else "<"
    if struct.unpack_from(endian + "H", raw, 1)[0] != _BLOCK1_LENGTH:
        raise ValueError("not a Himawari Standard Data file (basic information block length)")

    def text(start: int, size: int) -> str:
        return raw[start : start + size].split(b"\x00", 1)[0].decode("ascii", "replace").strip()

    h: dict[str, Any] = {
        "endian": endian,
        "satellite": text(6, 16),
        "area": text(38, 4),
        "timeline": struct.unpack_from(endian + "H", raw, 44)[0],
        "observation_start_mjd": struct.unpack_from(endian + "d", raw, 46)[0],
        "observation_end_mjd": struct.unpack_from(endian + "d", raw, 54)[0],
        "header_length": struct.unpack_from(endian + "I", raw, 70)[0],
        "data_length": struct.unpack_from(endian + "I", raw, 74)[0],
        "file_format_version": text(82, 32),
    }
    blocks = _blocks(raw, endian)
    for needed in (2, 3, 5, 7):
        if needed not in blocks:
            raise ValueError(f"HSD header has no block {needed}")

    b2 = blocks[2][0]
    h["bits_per_pixel"], h["columns"], h["lines"] = struct.unpack_from(endian + "HHH", raw, b2 + 3)
    h["compression"] = raw[b2 + 9]

    b3 = blocks[3][0]
    h["sub_lon"] = struct.unpack_from(endian + "d", raw, b3 + 3)[0]
    h["cfac"], h["lfac"] = struct.unpack_from(endian + "II", raw, b3 + 11)
    h["coff"], h["loff"] = struct.unpack_from(endian + "ff", raw, b3 + 19)

    b5 = blocks[5][0]
    h["band"] = struct.unpack_from(endian + "H", raw, b5 + 3)[0]
    h["wavelength_um"] = struct.unpack_from(endian + "d", raw, b5 + 5)[0]
    h["valid_bits"], h["error_count"], h["outside_count"] = struct.unpack_from(
        endian + "HHH", raw, b5 + 13
    )
    h["gain"], h["offset"] = struct.unpack_from(endian + "dd", raw, b5 + 19)
    if h["band"] <= _LAST_VISIBLE_BAND:
        (
            h["rad2albedo"],
            h["calibration_update_mjd"],
            h["updated_gain"],
            h["updated_offset"],
        ) = struct.unpack_from(endian + "dddd", raw, b5 + 35)
    else:
        h["c0"], h["c1"], h["c2"] = struct.unpack_from(endian + "ddd", raw, b5 + 35)
        h["speed_of_light"], h["planck"], h["boltzmann"] = struct.unpack_from(
            endian + "ddd", raw, b5 + 83
        )

    b7 = blocks[7][0]
    h["total_segments"], h["segment"] = raw[b7 + 3], raw[b7 + 4]
    h["first_line"] = struct.unpack_from(endian + "H", raw, b7 + 5)[0]
    return h


def _counts(raw: bytes, header: dict[str, Any]) -> np.ndarray:
    if header["bits_per_pixel"] != 16:
        raise ValueError(f"only 16-bit HSD data is supported, got {header['bits_per_pixel']}")
    if header["compression"] != 0:
        raise ValueError(f"HSD data compression flag {header['compression']} is not supported")
    n = header["columns"] * header["lines"]
    start = header["header_length"]
    if len(raw) < start + 2 * n:
        raise ValueError(f"HSD file is truncated: {len(raw)} bytes, needs {start + 2 * n}")
    counts = np.frombuffer(raw, dtype=header["endian"] + "u2", count=n, offset=start)
    return counts.reshape(header["lines"], header["columns"])


def calibrate(
    counts: np.ndarray, header: dict[str, Any], output: str, calibration: str = "update"
) -> np.ndarray:
    """Convert counts to ``output`` with the file's own block-5 coefficients.

    Follows satpy's ``ahi_hsd`` reader: radiance is ``count * gain + offset``; reflectance
    is ``radiance * c' * 100`` (percent), clipped at zero; brightness temperature inverts
    Planck at the central wavelength and applies the ``c0 + c1 T + c2 T^2`` correction. Error
    and off-disk counts become NaN, and so does the brightness temperature of a non-positive
    radiance (satpy gives 0 K there). Unlike satpy, pixels that hold a valid count but lie
    off the Earth's disk are not masked: that needs the navigation, not the counts.
    """
    _check_output(output)
    if calibration not in CALIBRATION_MODES:
        raise ValueError(f"calibration must be one of {CALIBRATION_MODES}, got {calibration!r}")
    if output == "counts":
        return counts.astype("<u2", copy=False)
    visible = header["band"] <= _LAST_VISIBLE_BAND
    if output == "calibrated":
        output = "reflectance" if visible else "brightness_temperature"
    if output == "reflectance" and not visible:
        raise ValueError(f"band {header['band']} is infrared: it has no reflectance")
    if output == "brightness_temperature" and visible:
        raise ValueError(f"band {header['band']} is visible: it has no brightness temperature")

    gain, offset = header["gain"], header["offset"]
    if visible and calibration == "update":
        if header["updated_gain"] != 0 or header["updated_offset"] != 0:
            gain, offset = header["updated_gain"], header["updated_offset"]
    invalid = (counts == header["error_count"]) | (counts == header["outside_count"])
    radiance = counts.astype(np.float32) * np.float32(gain) + np.float32(offset)
    radiance[invalid] = np.nan
    if output == "radiance":
        return radiance
    if output == "reflectance":
        return np.clip(radiance * np.float32(header["rad2albedo"] * 100.0), 0, None)

    wavelength = header["wavelength_um"] * 1e-6
    c, h, k = header["speed_of_light"], header["planck"], header["boltzmann"]
    a = (h * c) / (k * wavelength)
    with np.errstate(divide="ignore", invalid="ignore"):
        b = (2.0 * h * c**2) / (radiance.astype(np.float64) * 1.0e6 * wavelength**5) + 1.0
        effective = a / np.log(b)
        tb = header["c0"] + header["c1"] * effective + header["c2"] * effective**2
    tb[~(radiance > 0)] = np.nan
    return tb.astype(np.float32)


def decode_hsd(blob: bytes, output: str = "counts", calibration: str = "update") -> np.ndarray:
    """Decode one HSD segment file, bz2-compressed or not, to a ``(lines, columns)`` array."""
    raw = bz2.decompress(blob) if blob[:3] == _BZ2_MAGIC else blob
    header = parse_header(raw)
    return calibrate(_counts(raw, header), header, output, calibration)


@dataclass(frozen=True)
class HimawariHsdCodec(BytesBytesCodec):
    """bz2 + HSD decode (+ calibration); read-only (``encode`` is not supported)."""

    is_fixed_size = False

    output: str = "counts"
    calibration: str = "update"

    def __post_init__(self) -> None:
        _check_output(self.output)
        if self.calibration not in CALIBRATION_MODES:
            raise ValueError(
                f"calibration must be one of {CALIBRATION_MODES}, got {self.calibration!r}"
            )

    @classmethod
    def from_dict(cls, data: dict) -> Self:
        """Build from the metadata JSON."""
        _, config = parse_named_configuration(data, CODEC_NAME, require_configuration=False)
        return cls(**(config or {}))

    def to_dict(self) -> dict:
        """Metadata JSON."""
        return {
            "name": CODEC_NAME,
            "configuration": {"output": self.output, "calibration": self.calibration},
        }

    def _decode_sync(self, chunk_bytes: Buffer, chunk_spec: ArraySpec) -> Buffer:
        expected_dtype = output_dtype(self.output)
        actual_dtype = np.dtype(chunk_spec.dtype.to_native_dtype())
        if actual_dtype.itemsize != expected_dtype.itemsize or actual_dtype.kind != (
            expected_dtype.kind
        ):
            raise ValueError(
                f"output {self.output!r} decodes to {expected_dtype}, but the array is "
                f"{actual_dtype}"
            )
        field = decode_hsd(chunk_bytes.to_bytes(), self.output, self.calibration)
        expected = tuple(chunk_spec.shape[-2:])
        if field.shape != expected:
            raise ValueError(f"HSD segment {field.shape} does not match chunk {expected}")
        out = field.astype(expected_dtype.newbyteorder("<"), copy=False)
        return chunk_spec.prototype.buffer.from_bytes(out.reshape(chunk_spec.shape).tobytes())

    async def _decode_single(self, chunk_bytes: Buffer, chunk_spec: ArraySpec) -> Buffer:
        import asyncio

        # bz2 and numpy release the GIL, so chunks decode in parallel threads.
        return await asyncio.to_thread(self._decode_sync, chunk_bytes, chunk_spec)

    async def _encode_single(self, chunk_bytes: Buffer, chunk_spec: ArraySpec) -> Buffer | None:
        raise NotImplementedError("the Himawari HSD codec only decodes")

    def compute_encoded_size(self, input_byte_length: int, chunk_spec: ArraySpec) -> int:
        """Not fixed-size, so unknown."""
        raise NotImplementedError


register_codec(CODEC_NAME, HimawariHsdCodec)

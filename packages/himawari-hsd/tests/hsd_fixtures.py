"""Builds small synthetic Himawari Standard Data segment files for the tests.

Only the fields the codec reads are filled in; the rest of each block is zero. Block
lengths match the HSD 1.3 specification for blocks 1-7, and blocks 8-11 are short
placeholders, which is enough to exercise the block walk (including block 10's four-byte
length field).
"""

from __future__ import annotations

import struct

import numpy as np

ERROR_COUNT = 65535
OUTSIDE_COUNT = 65534

# Coefficients copied from real Himawari-9 files (2026-12-28 00:00 full disk).
VISIBLE = {
    "band": 3,
    "wavelength_um": 0.63972,
    "valid_bits": 11,
    "gain": 0.3051037058823529,
    "offset": -6.102074117647058,
    "rad2albedo": 0.00192798475658132,
    "updated_gain": 0.31089897,
    "updated_offset": -6.21797943,
}
INFRARED = {
    "band": 13,
    "wavelength_um": 10.4074,
    "valid_bits": 12,
    "gain": -0.0037525074318633814,
    "offset": 15.197657722429469,
    "c0": -0.118260812197365,
    "c1": 1.00101143081895,
    "c2": -1.80800453227613e-06,
    "speed_of_light": 2.99792458e8,
    "planck": 6.62606957e-34,
    "boltzmann": 1.3806488e-23,
}


def _block(number: int, length: int, body: bytes, endian: str, wide: bool = False) -> bytes:
    head = struct.pack(endian + "B" + ("I" if wide else "H"), number, length)
    out = head + body
    if len(out) > length:
        raise ValueError(f"block {number} body too long")
    return out + bytes(length - len(out))


def hsd(
    counts: np.ndarray,
    coefficients: dict,
    *,
    segment: int = 1,
    total_segments: int = 10,
    first_line: int = 1,
    big_endian: bool = False,
) -> bytes:
    """An uncompressed HSD file holding ``counts`` (``uint16``, ``(lines, columns)``)."""
    e = ">" if big_endian else "<"
    lines, columns = counts.shape
    band = coefficients["band"]

    b2 = _block(2, 50, struct.pack(e + "HHHB", 16, columns, lines, 0), e)
    b3 = _block(3, 127, struct.pack(e + "dIIff", 140.7, 20466275, 20466275, 2750.5, 2750.5), e)
    b4 = _block(4, 139, b"", e)
    b5_body = struct.pack(
        e + "HdHHHdd",
        band,
        coefficients["wavelength_um"],
        coefficients["valid_bits"],
        ERROR_COUNT,
        OUTSIDE_COUNT,
        coefficients["gain"],
        coefficients["offset"],
    )
    if band <= 6:
        b5_body += struct.pack(
            e + "dddd",
            coefficients["rad2albedo"],
            0.0,
            coefficients["updated_gain"],
            coefficients["updated_offset"],
        )
    else:
        b5_body += struct.pack(
            e + "ddd" + "ddd" + "ddd",
            coefficients["c0"],
            coefficients["c1"],
            coefficients["c2"],
            0.0,
            0.0,
            0.0,
            coefficients["speed_of_light"],
            coefficients["planck"],
            coefficients["boltzmann"],
        )
    b5 = _block(5, 147, b5_body, e)
    b6 = _block(6, 259, b"", e)
    b7 = _block(7, 47, struct.pack(e + "BBH", total_segments, segment, first_line), e)
    b8 = _block(8, 12, b"", e)
    b9 = _block(9, 12, b"", e)
    b10 = _block(10, 14, b"", e, wide=True)
    b11 = _block(11, 12, b"", e)
    rest = b2 + b3 + b4 + b5 + b6 + b7 + b8 + b9 + b10 + b11
    header_length = 282 + len(rest)
    data = counts.astype(e + "u2").tobytes()
    b1_body = (
        struct.pack(e + "H", 11)
        + bytes([1 if big_endian else 0])
        + b"Himawari-9".ljust(16, b"\x00")
        + b"MSC".ljust(16, b"\x00")
        + b"FLDK"
        + b"\x00\x00"
        + struct.pack(e + "H", 0)
        + struct.pack(e + "ddd", 61402.0, 61402.006, 61402.007)
        + struct.pack(e + "II", header_length, len(data))
        + bytes(4)
        + b"1.3".ljust(32, b"\x00")
    )
    b1 = _block(1, 282, b1_body, e)
    return b1 + rest + data

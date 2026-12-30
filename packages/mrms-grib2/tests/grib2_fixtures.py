"""Builds small single-message GRIB2 files shaped like MRMS's for the tests."""

from __future__ import annotations

import io
import struct

import numpy as np


def grib2(values: np.ndarray, *, template: int = 41, bitmap: bool = False) -> bytes:
    """Encode ``values`` (``-999`` masked when ``bitmap``) with one decimal digit.

    Args:
        values: ``(nj, ni)`` field, row 0 the northernmost.
        template: Data representation template, 41 (PNG) or 0 (simple packing).
        bitmap: Mask ``-999`` points with a section 6 bitmap.

    Returns:
        The uncompressed GRIB2 message.
    """
    nj, ni = values.shape
    flat = values.ravel()
    keep = flat != -999 if bitmap else np.ones(flat.size, bool)
    scaled = np.round(flat[keep] * 10).astype(np.int64)
    ref = float(scaled.min())
    packed = (scaled - int(ref)).astype(">u2")
    if template == 41:
        from PIL import Image

        buf = io.BytesIO()
        Image.fromarray(packed.astype("<u2").reshape(1, -1).astype(np.uint16)).save(buf, "PNG")
        data = buf.getvalue()
    else:
        data = packed.tobytes()
    s1 = struct.pack(">IB", 21, 1) + bytes(16)
    s3 = bytearray(72)
    struct.pack_into(">IB", s3, 0, 72, 3)
    struct.pack_into(">H", s3, 12, 0)
    struct.pack_into(">II", s3, 30, ni, nj)
    s5 = struct.pack(">IBIHfHHBB", 21, 5, int(keep.sum()), template, ref, 0, 1, 16, 0)
    s6 = (
        struct.pack(">IBB", 6 + (flat.size + 7) // 8, 6, 0) + np.packbits(keep).tobytes()
        if bitmap
        else struct.pack(">IBB", 6, 6, 255)
    )
    s7 = struct.pack(">IB", 5 + len(data), 7) + data
    body = s1 + bytes(s3) + s5 + s6 + s7 + b"7777"
    return b"GRIB" + bytes(2) + bytes([0, 2]) + struct.pack(">Q", 16 + len(body)) + body

"""Zarr v3 codec that reads one gzipped MRMS GRIB2 file as a ``float32`` field.

MRMS products are published as one ``.grib2.gz`` file per field and time. The GRIB2
message inside is PNG-packed (data representation template 5.41) behind a gzip layer, so
no byte range of the object holds array values: kerchunk/VirtualiZarr GRIB readers cannot
reference it. A virtual chunk can still point at the *whole* object, though, if the
chunk's decode chain knows how to undo gzip and the GRIB2 packing. This codec is that
chain: registered under the name ``mrms_grib2`` it turns the stored bytes into the raw
little-endian ``float32`` the array's ``bytes`` codec expects, so the chunk is one
``(ny, nx)`` field with the file's own values (``-999`` missing, ``-99`` no coverage).

Installing this package is enough: zarr finds the codec through the ``zarr.codecs`` entry
point, so ``xr.open_zarr`` reads arrays that name it with no import. Importing the module
registers it as well.
"""

from __future__ import annotations

import io
import struct
import zlib
from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np
from zarr.abc.codec import BytesBytesCodec
from zarr.core.buffer import Buffer
from zarr.core.common import parse_named_configuration
from zarr.registry import register_codec

if TYPE_CHECKING:
    from typing import Self

    from zarr.core.array_spec import ArraySpec

__version__ = "0.1.0"
__all__ = ["CODEC_NAME", "MrmsGrib2Codec", "decode_grib2", "decode_grib2_gz"]

CODEC_NAME = "mrms_grib2"


def decode_grib2(raw: bytes) -> np.ndarray:
    """Decode a single-message GRIB2 file to a ``(nj, ni)`` float32 array.

    Supports a regular lat/lon grid scanned west to east and north to south (scan mode 0,
    as every MRMS CONUS product), simple packing (template 5.0) and PNG packing (5.41),
    with or without a bitmap. Masked points come back as ``-999``, MRMS's missing value.

    Args:
        raw: Uncompressed GRIB2 bytes.

    Returns:
        Array of shape ``(nj, ni)``, row 0 the northernmost.
    """
    if raw[:4] != b"GRIB" or raw[7] != 2:
        raise ValueError("not a GRIB edition 2 message")
    pos = 16
    ni = nj = npoints = 0
    template = bits = 0
    ref = 0.0
    e = d = 0
    bitmap: np.ndarray | None = None
    payload = b""
    while raw[pos : pos + 4] != b"7777":
        length, number = struct.unpack(">IB", raw[pos : pos + 5])
        body = raw[pos : pos + length]
        if number == 3:
            if struct.unpack(">H", body[12:14])[0] != 0:
                raise ValueError("only regular lat/lon grids (template 3.0) are supported")
            ni, nj = struct.unpack(">II", body[30:38])
            if body[71] != 0:
                raise ValueError(f"unsupported scanning mode {body[71]}")
        elif number == 5:
            npoints = struct.unpack(">I", body[5:9])[0]
            template = struct.unpack(">H", body[9:11])[0]
            ref = struct.unpack(">f", body[11:15])[0]
            e = _signed(struct.unpack(">H", body[15:17])[0])
            d = _signed(struct.unpack(">H", body[17:19])[0])
            bits = body[19]
        elif number == 6 and body[5] == 0:
            bitmap = np.unpackbits(np.frombuffer(body[6:], dtype=np.uint8))
        elif number == 7:
            payload = body[5:]
        pos += length
    if template == 41:
        from PIL import Image

        packed = np.asarray(Image.open(io.BytesIO(payload))).ravel()
    elif template == 0:
        packed = _unpack_bits(payload, bits, npoints if bitmap is None else int(bitmap.sum()))
    else:
        raise ValueError(f"unsupported data representation template 5.{template}")
    values = _scale(packed, ref, e, d)
    if bitmap is not None:
        full = np.full(ni * nj, -999.0, dtype="<f4")
        full[bitmap[: ni * nj].astype(bool)] = values
        values = full
    return values.reshape(nj, ni)


def _scale(packed: np.ndarray, ref: float, e: int, d: int) -> np.ndarray:
    """``(ref + packed * 2**e) / 10**d`` in float64, in blocks, as float32."""
    out = np.empty(packed.size, dtype="<f4")
    step = 1 << 22
    for i in range(0, packed.size, step):
        out[i : i + step] = (ref + packed[i : i + step].astype(np.float64) * 2.0**e) / 10.0**d
    return out


def _signed(value: int) -> int:
    """GRIB2 sign-and-magnitude 16-bit integer."""
    return -(value & 0x7FFF) if value & 0x8000 else value


def _unpack_bits(payload: bytes, bits: int, count: int) -> np.ndarray:
    if bits == 0:
        return np.zeros(count, dtype=np.uint32)
    if bits in (8, 16, 32):
        return np.frombuffer(payload, dtype=f">u{bits // 8}", count=count)
    flat = np.unpackbits(np.frombuffer(payload, dtype=np.uint8))[: count * bits]
    weights = 1 << np.arange(bits - 1, -1, -1, dtype=np.uint64)
    return (flat.reshape(count, bits).astype(np.uint64) * weights).sum(axis=1)


def decode_grib2_gz(blob: bytes) -> np.ndarray:
    """Gunzip then :func:`decode_grib2`."""
    return decode_grib2(zlib.decompress(blob, 31))


@dataclass(frozen=True)
class MrmsGrib2Codec(BytesBytesCodec):
    """gzip + GRIB2 decode; read-only (``encode`` is not supported)."""

    is_fixed_size = False

    @classmethod
    def from_dict(cls, data: dict) -> Self:
        """Build from the metadata JSON."""
        parse_named_configuration(data, CODEC_NAME, require_configuration=False)
        return cls()

    def to_dict(self) -> dict:
        """Metadata JSON."""
        return {"name": CODEC_NAME, "configuration": {}}

    def _decode_sync(self, chunk_bytes: Buffer, chunk_spec: ArraySpec) -> Buffer:
        field = decode_grib2_gz(chunk_bytes.to_bytes())
        expected = chunk_spec.shape[-2:]
        if field.shape != tuple(expected):
            raise ValueError(f"GRIB grid {field.shape} does not match chunk {tuple(expected)}")
        return chunk_spec.prototype.buffer.from_bytes(field.reshape(chunk_spec.shape).tobytes())

    async def _decode_single(self, chunk_bytes: Buffer, chunk_spec: ArraySpec) -> Buffer:
        import asyncio

        return await asyncio.to_thread(self._decode_sync, chunk_bytes, chunk_spec)

    async def _encode_single(self, chunk_bytes: Buffer, chunk_spec: ArraySpec) -> Buffer | None:
        raise NotImplementedError("the MRMS GRIB2 codec only decodes")

    def compute_encoded_size(self, input_byte_length: int, chunk_spec: ArraySpec) -> int:
        """Not fixed-size, so unknown."""
        raise NotImplementedError


register_codec(CODEC_NAME, MrmsGrib2Codec)

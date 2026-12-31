"""Zarr v3 codec that decodes one whole GRIB2 message with ecCodes, read-only.

Virtual stores of GRIB archives (CORe, ICON-DREAM) point each chunk at one message. Packings
that kerchunk/gribberish cannot read, such as CCSDS/AEC, are decoded by ecCodes, so the
chunk's decode chain names this codec as ``eccodes_grib``.

Installing this package is enough: zarr finds the codec through the ``zarr.codecs`` entry
point, so ``xr.open_zarr`` reads arrays that name it with no import. Importing the module
registers it as well.

Dependencies: the ``eccodes`` Python bindings and the ecCodes C library (Apache-2.0), built
with libaec for CCSDS/AEC packing. Both ship with the conda-forge ``eccodes`` package.
"""

from __future__ import annotations

import asyncio
import threading
from dataclasses import dataclass
from typing import Tuple

import numpy as np
from zarr.abc.codec import ArrayBytesCodec
from zarr.core.array_spec import ArraySpec
from zarr.core.buffer import Buffer, NDBuffer
from zarr.core.common import parse_named_configuration
from zarr.registry import register_codec

__version__ = "0.1.0"
__all__ = ["CODEC_NAME", "ECCODES_LOCK", "EccodesGribCodec", "decode_message"]

#: Name the eccodes decoder is registered under in zarr's codec registry.
CODEC_NAME = "eccodes_grib"
#: ecCodes decodes under this lock: its handles are independent but the library's global
#: state (definition caches, the grib_api context) is not guaranteed thread-safe in every
#: build, and the reads of a store arrive from many threads. The decode is the only part held.
ECCODES_LOCK = threading.Lock()


@dataclass(frozen=True)
class EccodesGribCodec(ArrayBytesCodec):
    """Decode one whole GRIB2 message with ecCodes into the chunk's array, read-only.

    The chunk is the message's bytes; the result has the chunk's shape (``(nj, ni)`` of a grid
    that ecCodes returns in scan order). Missing points become NaN. ``north_up`` flips the rows
    for a file scanned south to north.
    """

    north_up: bool = False

    def __init__(self, north_up: bool = False) -> None:
        """Set whether the decoded rows are flipped to north first."""
        object.__setattr__(self, "north_up", bool(north_up))

    @classmethod
    def from_dict(cls, data: dict):
        """Build from the metadata JSON."""
        _, configuration = parse_named_configuration(
            data, CODEC_NAME, require_configuration=False
        )
        unknown = set(configuration or {}) - {"north_up"}
        if unknown:
            raise ValueError(
                f"{CODEC_NAME} codec: unknown configuration {sorted(unknown)}; "
                "the only key is 'north_up'"
            )
        return cls(**(configuration or {}))

    def to_dict(self) -> dict:
        """Metadata JSON."""
        if self.north_up:
            return {"name": CODEC_NAME, "configuration": {"north_up": True}}
        return {"name": CODEC_NAME}

    def compute_encoded_size(self, input_byte_length: int, chunk_spec: ArraySpec) -> int:
        """Not fixed-size, so unknown."""
        raise NotImplementedError

    async def _decode_single(self, chunk_data: Buffer, chunk_spec: ArraySpec) -> NDBuffer:
        data = await asyncio.to_thread(self._decode, chunk_data.to_bytes(), chunk_spec.shape)
        data = data.astype(chunk_spec.dtype.to_native_dtype(), copy=False)
        return chunk_spec.prototype.nd_buffer.from_ndarray_like(data)

    def _decode(self, message: bytes, shape: Tuple[int, ...]) -> np.ndarray:
        return decode_message(message, shape, self.north_up)

    async def _encode_single(self, chunk_data: NDBuffer, chunk_spec: ArraySpec) -> Buffer | None:
        raise NotImplementedError("the eccodes GRIB codec only decodes")


def decode_message(message: bytes, shape: Tuple[int, ...], north_up: bool = False) -> np.ndarray:
    """Decode one GRIB2 message with ecCodes to float64 of ``shape``, missing as NaN.

    Raises:
        ValueError: The message holds a number of values other than ``prod(shape)``.
    """
    import eccodes

    with ECCODES_LOCK:
        handle = eccodes.codes_new_from_message(message)
        try:
            eccodes.codes_set(handle, "missingValue", float("nan"))
            values = eccodes.codes_get_values(handle)
        finally:
            eccodes.codes_release(handle)
    if values.size != int(np.prod(shape)):
        raise ValueError(f"GRIB message holds {values.size} values, chunk shape is {shape}")
    values = values.reshape(shape)
    return values[::-1] if north_up and len(shape) >= 2 else values


register_codec(CODEC_NAME, EccodesGribCodec)

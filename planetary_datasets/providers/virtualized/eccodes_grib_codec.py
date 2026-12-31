"""Zarr v3 array-bytes codec that decodes one GRIB message with ecCodes.

A virtual store whose chunks are whole GRIB messages (one message per chunk) needs a codec at
read time. This one calls ecCodes, so it reads every packing ecCodes does, among them CCSDS
(GRIB2 template 5.42, "AEC") and grids that are not latitude-longitude (for example the
unstructured ICON triangle grid, template 3.101), which gribberish cannot describe.

Requirements of a reader: the ``eccodes`` Python package with the ecCodes library built with AEC
support (conda-forge ``eccodes`` is; so are the PyPI wheels of ``eccodes`` from 2.38 on) and
this module imported, or :func:`register` called, before the store's arrays are opened. The
codec's name in ``zarr.json`` is ``eccodes_grib``; it has no configuration.

The decoded values are the message's data points in message order, as float32 (the dtype of the
chunk), with the points a bitmap marks missing as NaN.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Self

import numpy as np
from zarr.abc.codec import ArrayBytesCodec
from zarr.core.array_spec import ArraySpec
from zarr.core.buffer import Buffer, NDBuffer
from zarr.core.common import JSON, parse_named_configuration
from zarr.registry import register_codec

NAME = "eccodes_grib"
# ecCodes handles are not guaranteed thread safe in every build; decoding a message takes
# milliseconds, so one lock costs little against the request that fetched it.
_LOCK = threading.Lock()


def decode_message(message: bytes) -> np.ndarray:
    """Data values of one GRIB message as float64, bitmap-missing points as NaN.

    Raises:
        ValueError: when ``message`` is not a GRIB message ecCodes can decode.
    """
    import eccodes

    with _LOCK:
        handle = None
        try:
            handle = eccodes.codes_new_from_message(bytes(message))
            values = np.asarray(eccodes.codes_get_values(handle), dtype="f8")
            if eccodes.codes_get(handle, "bitmapPresent"):
                missing = eccodes.codes_get(handle, "missingValue")
                values = np.where(values == missing, np.nan, values)
        except Exception as exc:  # noqa: BLE001 - re-raised with the cause named
            raise ValueError(f"not a decodable GRIB message: {exc}") from exc
        finally:
            if handle is not None:
                eccodes.codes_release(handle)
    return values


@dataclass(frozen=True)
class EccodesGribCodec(ArrayBytesCodec):
    """Decode a chunk that is exactly one GRIB message into a float array (read only)."""

    is_fixed_size = False

    @classmethod
    def from_dict(cls, data: dict[str, JSON]) -> Self:
        """Build from ``{"name": "eccodes_grib"}``."""
        parse_named_configuration(data, NAME, require_configuration=False)
        return cls()

    def to_dict(self) -> dict[str, JSON]:
        """The ``zarr.json`` form."""
        return {"name": NAME}

    def compute_encoded_size(self, input_byte_length: int, chunk_spec: ArraySpec) -> int:
        """Not defined: the encoded size depends on the packing."""
        raise NotImplementedError

    async def _decode_single(self, chunk_data: Buffer, chunk_spec: ArraySpec) -> NDBuffer:
        values = decode_message(chunk_data.to_bytes())
        shape = chunk_spec.shape
        if values.size != int(np.prod(shape)):
            raise ValueError(
                f"GRIB message holds {values.size} values, but the chunk shape {shape} holds "
                f"{int(np.prod(shape))}"
            )
        data = values.astype(chunk_spec.dtype.to_native_dtype()).reshape(shape)
        return chunk_spec.prototype.nd_buffer.from_ndarray_like(data)

    async def _encode_single(self, chunk_data: NDBuffer, chunk_spec: ArraySpec) -> Buffer | None:
        raise NotImplementedError("the eccodes_grib codec is read only")


def register() -> None:
    """Register the codec with zarr (idempotent; also done when this module is imported)."""
    register_codec(NAME, EccodesGribCodec)


register()

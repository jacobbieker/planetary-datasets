"""Store each float variable in the narrowest dtype that holds it exactly.

Observation products often ship values in wider types than they need: positions and
times as float64 that were float32 at source, flags as float, small counts as int32. The
compressor in :func:`planetary_datasets.common.store.build_encoding` is lossless, so the
dtype is the only place precision could be lost; this module narrows a dtype only when
every value survives the round trip bit for bit (NaN for NaN).

The narrowing is decided once, when a store is created, from the first partition written
(:func:`narrowest_dtypes`). A later partition can hold a value the narrowed type cannot,
so every write checks its values against the store's dtypes first
(:func:`cast_exactly`) and raises :class:`LossyCastError` rather than letting zarr round
them silently.
"""

from __future__ import annotations

from typing import Iterable, Mapping

import numpy as np
import xarray as xr

#: Narrower float types to try, narrowest first.
FLOAT_LADDER = (np.dtype("float16"), np.dtype("float32"))


class LossyCastError(ValueError):
    """Writing a variable in the store's dtype would change some of its values."""


#: Elements of a numeric array round-tripped at a time, so the narrowed and widened copies
#: stay a few tens of MB however large the array (whole copies were about four times it).
ROUND_TRIP_BLOCK = 2**22


def _holds_every_value(source: np.dtype, target: np.dtype) -> bool:
    """Whether ``target`` represents every value ``source`` can hold, bit for bit.

    Not :func:`numpy.can_cast`: under numpy 2 it calls int64 to float64 "safe", which
    rounds integers above 2**53.
    """
    if source.kind == "b":
        return target.kind in "biuf"
    if source.kind in "iu" and target.kind in "iu":
        return bool(np.can_cast(source, target, "safe"))
    if source.kind in "iu" and target.kind == "f":
        return source.itemsize * 8 <= np.finfo(target).nmant + 1
    if source.kind == "f" and target.kind == "f":
        return target.itemsize >= source.itemsize
    return False


def _round_trips_whole(values: np.ndarray, dtype: np.dtype) -> bool:
    with np.errstate(over="ignore", invalid="ignore"):
        narrowed = values.astype(dtype)
    back = narrowed.astype(values.dtype)
    if values.dtype.kind == "f":
        return bool(np.array_equal(back, values, equal_nan=True))
    return bool(np.array_equal(back, values))


def _round_trips(values: np.ndarray, dtype: np.dtype) -> bool:
    if values.dtype.kind in "iu" and dtype.kind in "iu" and values.size:
        # Integer casts wrap: int8 -1 goes to uint8 255 and back to -1, so a round trip
        # alone would pass it. The range has to hold.
        info = np.iinfo(dtype)
        return bool(values.min() >= info.min and values.max() <= info.max)
    if _holds_every_value(values.dtype, dtype):
        # The same dtype, or a wider one holding every value of this one: nothing to check.
        return True
    numeric = values.dtype.kind in "biuf" and dtype.kind in "biuf"
    if not numeric or values.ndim == 0 or values.size <= ROUND_TRIP_BLOCK:
        # Anything else in one go: a cast that raises on one element must raise, not be
        # passed over by an earlier block that failed.
        return _round_trips_whole(values, dtype)
    # Element-wise, so equal over the whole array exactly when equal over every block.
    rows = max(1, ROUND_TRIP_BLOCK // max(1, values.size // values.shape[0]))
    return all(
        _round_trips_whole(values[start : start + rows], dtype)
        for start in range(0, values.shape[0], rows)
    )


def narrowest_dtype(values: np.ndarray, fill_value=None) -> np.dtype:
    """The narrowest float dtype that represents every value, and the fill, exactly.

    Floats step down to float32 or float16. Integers keep their dtype: their range in one
    partition says little about the next (a fill value or a count may be absent from the
    first), and under bitshuffle the unused high bytes compress to almost nothing anyway.
    Anything else, and an empty array, keeps its dtype.
    """
    values = np.asarray(values)
    if values.size == 0 or values.dtype.kind != "f":
        return values.dtype
    # The fill is checked on its own rather than appended to a copy of the values.
    fill = None if fill_value is None else np.asarray(fill_value, dtype=values.dtype)
    for candidate in FLOAT_LADDER:
        if (
            candidate.itemsize < values.dtype.itemsize
            and _round_trips(values, candidate)
            and (fill is None or _round_trips(fill, candidate))
        ):
            return candidate
    return values.dtype


def narrowest_dtypes(ds: xr.Dataset, skip: Iterable[str] = ()) -> dict[str, np.dtype]:
    """:func:`narrowest_dtype` for every float variable of ``ds`` not in ``skip``.

    A variable's ``_FillValue`` attribute (present when a file is read without CF
    decoding) must survive the narrowing too.
    """
    skip = set(skip)
    return {
        name: narrowest_dtype(ds[name].values, ds[name].attrs.get("_FillValue"))
        for name in ds.variables
        if name not in skip and ds[name].dtype.kind == "f"
    }


def fits(values: np.ndarray, dtype: np.dtype) -> bool:
    """True when every value survives a round trip through ``dtype``."""
    return _round_trips(np.asarray(values), np.dtype(dtype))


def cast_exactly(ds: xr.Dataset, dtypes: Mapping[str, np.dtype]) -> xr.Dataset:
    """``ds`` with each variable in ``dtypes`` cast to it, or :class:`LossyCastError`.

    Encoded fill values and dtypes are dropped with the cast, so the stored dtype is the
    one chosen here rather than whatever the source file declared.
    """
    out = ds.copy()
    for name, dtype in dtypes.items():
        if name not in out.variables or out[name].dtype == dtype:
            continue
        out[name] = cast_variable_exactly(name, out[name].variable, dtype)
    return out


def cast_variable_exactly(name: str, variable: xr.Variable, dtype: np.dtype) -> xr.Variable:
    """:func:`cast_exactly` for one variable: ``variable`` in ``dtype``, or the error.

    Returned unchanged when already in ``dtype``; otherwise a cast copy without encoding.

    Raises:
        LossyCastError: Some value of ``variable`` does not survive the cast.
    """
    if variable.dtype == dtype:
        return variable
    values = variable.values
    if not _round_trips(values, np.dtype(dtype)):
        raise LossyCastError(
            f"{name}: {values.dtype} values do not all fit {np.dtype(dtype)} exactly"
        )
    variable = variable.astype(dtype)
    variable.encoding = {}
    return variable


__all__ = [
    "FLOAT_LADDER",
    "LossyCastError",
    "cast_exactly",
    "cast_variable_exactly",
    "fits",
    "narrowest_dtype",
    "narrowest_dtypes",
]

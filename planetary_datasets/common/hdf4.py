"""Byte-range references into HDF4 files (MOD04_L2, MCD19A2, CALIPSO, ...).

VirtualiZarr's ``HDF4Parser`` locates every compressed chunk of an HDF4 scientific dataset
without copying it, but as released (2.8) it fails on or mis-reads real files in two ways:

* it names only two dimensions per array, so any array of three or more (MCD19A2's
  ``(orbits, 1200, 1200)`` optical depths) fails metadata validation;
* it gives floating-point arrays little-endian dtypes although HDF4 stores them big-endian
  (integers are right), so every float32/float64 value is garbage.

:class:`Hdf4Parser` fixes both while the parser is still being fixed upstream. Values were
checked equal to ``pyhdf`` on a MOD04_L2 granule (72 arrays, 28.0 M values) and an MCD19A2 tile
(13 arrays, 47.2 M values). The parser also hard-codes a zarr ``fill_value`` of 0 (HDF4's own
fill lives in the ``_FillValue`` attribute, which is kept as an attribute), so a chunk missing
from a file would read as 0 rather than the source fill; every chunk of the products above is
present.
"""

from __future__ import annotations

import numpy as np
from virtualizarr.parsers import hdf4 as _hdf4
from virtualizarr.parsers.hdf4 import HDF4Parser


def _names_and_byte_order(zarray: dict, attributes: dict):
    """Per-axis dimension names and big-endian multi-byte dtypes for the kerchunk metadata."""
    fixed = dict(zarray)
    fixed["dimension_names"] = [f"d{i}" for i in range(len(fixed["shape"]))]
    dtype = np.dtype(fixed["dtype"])
    if dtype.kind in "fiu" and dtype.itemsize > 1:
        fixed["dtype"] = dtype.newbyteorder(">").str
    return fixed, attributes


class Hdf4Parser(HDF4Parser):
    """:class:`HDF4Parser` with per-axis dimension names and big-endian floats."""

    def __call__(self, url, registry):
        """Parse ``url``; see :class:`virtualizarr.parsers.hdf4.HDF4Parser`."""
        original = _hdf4.from_kerchunk_refs

        def patched(zarray, attributes):
            return original(*_names_and_byte_order(zarray, attributes))

        _hdf4.from_kerchunk_refs = patched
        try:
            return super().__call__(url, registry)
        finally:
            _hdf4.from_kerchunk_refs = original


__all__ = ["Hdf4Parser"]

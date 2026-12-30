"""Bitwise real information content of float32 fields (Klöwer et al. 2021).

How many mantissa bits of a field carry information, rather than noise, is measured as
the mutual information between each bit of a value and the same bit of its neighbour.
Bits whose mutual information is no larger than chance at the given confidence carry
none. ``keepbits`` is then the number of mantissa bits that preserves a given fraction
(99% by default) of the field's total information; rounding to it with
:func:`planetary_datasets.common.store.bitround` loses only what is noise.

This follows xbitinfo's ``get_bitinformation``/``get_keepbits`` for float32, including
its signed-exponent transform: the biased exponent is rewritten as sign and magnitude, so
values either side of 1 do not differ in every exponent bit.

Fields that have been through lossy packing before (GRIB simple packing, as every CAMS
field from the ADS has) show *artificial* information in the last mantissa bits: values
sit on the packing lattice, so their trailing bits correlate between neighbours although
they say nothing about the field. As in xbitinfo's gradient filter, that tail is dropped:
the information is cut at the first mantissa bit that holds less than ``tail_tolerance``
of the total, before the 99% is counted.

Reference: Klöwer, M., Razinger, M., Dominguez, J. J., Düben, P. D. and Palmer, T. N.
(2021), Compressing atmospheric data into its real information content, Nature
Computational Science 1, 713-724.
"""

from __future__ import annotations

import math

import numpy as np

#: Sign and exponent bits of a float32, ahead of the 23 mantissa bits.
FLOAT32_SIGN_EXPONENT_BITS = 9
FLOAT32_BITS = 32


def _binary_entropy(p: float) -> float:
    if p <= 0.0 or p >= 1.0:
        return 0.0
    return -p * math.log2(p) - (1 - p) * math.log2(1 - p)


def free_entropy(pairs: int, confidence: float = 0.99) -> float:
    """Mutual information two independent random bits reach by chance over ``pairs`` pairs."""
    from statistics import NormalDist

    z = NormalDist().inv_cdf(1 - (1 - confidence) / 2)
    p = 0.5 + z / (2 * math.sqrt(pairs))
    return 1.0 - _binary_entropy(min(p, 1.0))


def signed_exponent(values: np.ndarray) -> np.ndarray:
    """Bits of float32 ``values`` with the exponent as sign and magnitude, as uint32."""
    bits = np.asarray(values, dtype=np.float32).view(np.uint32)
    sign_fraction = bits & np.uint32(0x807FFFFF)
    exponent = ((bits & np.uint32(0x7F800000)) >> np.uint32(23)).astype(np.int32) - 127
    magnitude = (np.abs(exponent).astype(np.uint32) << np.uint32(23)) & np.uint32(0x3F800000)
    sign = np.where(exponent < 0, np.uint32(0x40000000), np.uint32(0))
    return sign_fraction | sign | magnitude


def bitinformation(
    values: np.ndarray, axis: int = -1, confidence: float = 0.99, skip_equal: bool = True
) -> np.ndarray:
    """Real information per bit (sign first) between neighbours along ``axis``.

    Every other axis is pooled, as xbitinfo does for a whole variable.

    Args:
        values: A float32 field; non-finite values and the pairs touching them are left out.
        axis: Axis along which neighbours are taken (longitude for a lat-lon grid).
        confidence: Information at or below what chance gives at this confidence is zeroed.
        skip_equal: Leave out pairs of identical neighbours. They agree in every bit, so a
            field with large uniform areas (an aerosol at its floor value, a flux of zero
            over the oceans) shows information in all 23 mantissa bits; but rounding keeps
            equal values equal, so those pairs say nothing about the bits worth keeping.

    Returns:
        32 values, bit 0 being the sign bit, in bits of mutual information.
    """
    array = np.moveaxis(np.asarray(values, dtype=np.float32), axis, -1)
    first, second = array[..., :-1], array[..., 1:]
    keep = np.isfinite(first) & np.isfinite(second)
    if skip_equal:
        keep &= first != second
    x = signed_exponent(first[keep])
    y = signed_exponent(second[keep])
    pairs = x.size
    info = np.zeros(FLOAT32_BITS)
    if pairs == 0:
        return info
    for bit in range(FLOAT32_BITS):
        shift = np.uint32(FLOAT32_BITS - 1 - bit)
        joint = ((x >> shift) & 1).astype(np.uint8) * 2 + ((y >> shift) & 1).astype(np.uint8)
        p = np.bincount(joint, minlength=4).reshape(2, 2) / pairs
        px, py = p.sum(axis=1), p.sum(axis=0)
        with np.errstate(divide="ignore", invalid="ignore"):
            terms = p * np.log2(p / np.outer(px, py))
        info[bit] = float(np.nansum(terms))
    info[info <= free_entropy(pairs, confidence)] = 0.0
    return info


def drop_artificial_tail(info: np.ndarray, tail_tolerance: float = 1e-3) -> np.ndarray:
    """``info`` with the mantissa bits after the real information zeroed.

    The cut is at the first mantissa bit whose information is below ``tail_tolerance`` of
    the total; that bit and every later one are zeroed. The artificial tail can hold more
    information than the real mantissa bits, so it is the gap before it that marks it.
    """
    info = np.asarray(info, dtype=float).copy()
    total = float(info.sum())
    if total <= 0.0:
        return info
    mantissa = info[FLOAT32_SIGN_EXPONENT_BITS:]
    small = np.flatnonzero(mantissa < tail_tolerance * total)
    if small.size:
        info[FLOAT32_SIGN_EXPONENT_BITS + int(small[0]) :] = 0.0
    return info


def keepbits_from_information(info: np.ndarray, level: float = 0.99) -> int:
    """Mantissa bits that hold ``level`` of the information in ``info`` (sign first).

    A field with no information at all (constant, or all noise) needs no mantissa bits.
    """
    total = float(np.sum(info))
    if total <= 0.0:
        return 0
    cumulative = np.cumsum(info) / total
    last = int(np.argmax(cumulative >= level - 1e-12))
    return int(np.clip(last + 1 - FLOAT32_SIGN_EXPONENT_BITS, 0, FLOAT32_BITS - 9))


def keepbits(
    values: np.ndarray,
    axis: int = -1,
    level: float = 0.99,
    floor: int = 0,
    tail_tolerance: float = 1e-3,
    skip_equal: bool = True,
) -> int:
    """Mantissa bits holding ``level`` of the real information in ``values``.

    Args:
        values: A float32 field.
        axis: Axis along which neighbours are taken.
        level: Share of the information to keep.
        floor: Fewest bits returned, whatever the information says.
        tail_tolerance: Threshold of :func:`drop_artificial_tail`; 0 keeps the tail.
        skip_equal: Passed to :func:`bitinformation`.

    Returns:
        Mantissa bits to keep, between ``floor`` and 23.
    """
    info = bitinformation(values, axis, skip_equal=skip_equal)
    if tail_tolerance > 0:
        info = drop_artificial_tail(info, tail_tolerance)
    return max(floor, keepbits_from_information(info, level))

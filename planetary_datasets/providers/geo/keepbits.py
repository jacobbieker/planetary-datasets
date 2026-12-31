"""Mantissa bits kept per band in the materialised geostationary stores.

Each band of a materialised store is float32 bit-rounded
(:func:`planetary_datasets.common.store.bitround`) to the number of mantissa bits in
:data:`KEEPBITS`. The target is *effectively lossless*: the largest rounding error stays
within half a count step of the band's calibration, so the original counts can be
recovered by rounding, and the stored values carry no false precision beyond that.

The table is the only thing to change once the per-band measurements are in: a band
missing from it gets :data:`PROVISIONAL_KEEPBITS`, a warning is logged, and the variable
records both the bits it was rounded to (``bitround_keepbits``) and whether that number
was provisional (``bitround_provisional``).

Keys are instrument families (:data:`FAMILY_OF` maps a mission to its family), then band
names as the stores name them.
"""

from __future__ import annotations

from loguru import logger

#: Bits kept when a band has no measured entry. Provisional: 16 bits holds a brightness
#: temperature of 330 K to 0.0025 K and a reflectance of 100 % to 0.0008 %, below one count
#: of every imager covered here, at roughly 15-20 % more bytes than the measured values
#: are expected to need.
PROVISIONAL_KEEPBITS = 16

#: Mission name -> instrument family (the key of :data:`KEEPBITS`).
FAMILY_OF: dict[str, str] = {
    **{f"goes{n}": "abi" for n in (16, 17, 18, 19)},
    "himawari8": "ahi",
    "himawari9": "ahi",
    "gk2a": "ami",
}

#: Measured kept bits: family -> band -> bits. Empty until the precision survey lands;
#: every band then uses :data:`PROVISIONAL_KEEPBITS`.
KEEPBITS: dict[str, dict[str, int]] = {
    "abi": {},
    "ahi": {},
    "ami": {},
    "fci": {},
    "seviri": {},
}

_WARNED: set[tuple[str, str]] = set()


def family(mission: str) -> str:
    """The instrument family of a mission, e.g. ``abi`` for ``goes19``."""
    if mission in FAMILY_OF:
        return FAMILY_OF[mission]
    for prefix, fam in (("mtg", "fci"), ("meteosat", "seviri"), ("msg", "seviri")):
        if mission.startswith(prefix):
            return fam
    raise KeyError(f"no instrument family for mission {mission!r}")


def keepbits_for(mission: str, band: str) -> tuple[int, bool]:
    """Bits to keep for ``band`` of ``mission``, and whether the number is provisional.

    Args:
        mission: Mission name, e.g. ``goes19`` or ``himawari9``.
        band: Band name as the store names it, e.g. ``C13``, ``B03``, ``ir105``.

    Returns:
        ``(keepbits, provisional)``.
    """
    fam = family(mission)
    bits = KEEPBITS.get(fam, {}).get(band)
    if bits is not None:
        return int(bits), False
    if (fam, band) not in _WARNED:
        _WARNED.add((fam, band))
        logger.warning(
            f"{fam} {band}: no measured keepbits; using the provisional {PROVISIONAL_KEEPBITS}"
        )
    return PROVISIONAL_KEEPBITS, True

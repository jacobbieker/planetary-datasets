"""VIIRS Dark Target aerosol (AERDT L2, NASA Atmosphere SIPS), referenced in place from LAADS.

Same layout and rules as :mod:`planetary_datasets.providers.virtualized.viirs_aerdb` (6-minute
granules, one store per platform, references only, strictly increasing but not dense time
axis, refused granules recorded), for the Dark Target retrieval over ocean and land: aerosol
optical depth at seven ocean wavelengths, Angstrom exponents, effective radius, fine-mode
fraction, mass concentration, per-model optical depth and the 1 km cloud mask::

    bkr/polar/viirs_aerdt_snpp.icechunk
    bkr/polar/viirs_aerdt_noaa20.icechunk
    bkr/polar/viirs_aerdt_noaa21.icechunk

The files are grouped netCDF4 (``geolocation_data``, ``geophysical_data``); arrays are stored
under their own names with the source group in the ``hdf_group`` attribute. Most arrays are
404 x 400 (6 km); the cloud mask and cloud distance are 3232 x 3200 (750 m). Dimensions are
named by length (``d404``, ``d3232``...).

Licence: NASA EOSDIS open data, free to use with citation; reading needs an Earthdata login.
Citation: NASA Atmosphere SIPS, VIIRS Dark Target Aerosol L2 6-Min Swath, version 2.1,
``AERDT_L2_VIIRS_SNPP``, ``..._NOAA20``, ``..._NOAA21``.

    python -m planetary_datasets.providers.virtualized.viirs_aerdt --platform noaa20 \
        --start 2024-06-01 --end 2024-06-01
"""

from __future__ import annotations

import argparse
from typing import Sequence

import pandas as pd

from planetary_datasets.providers.virtualized.viirs_aerdb import _provider

PLATFORMS = {
    "snpp": ("AERDT_L2_VIIRS_SNPP", "2012-03-01"),
    "noaa20": ("AERDT_L2_VIIRS_NOAA20", "2018-02-17"),
    "noaa21": ("AERDT_L2_VIIRS_NOAA21", "2023-02-10"),
}
PROVIDERS = {p: _provider(p, PLATFORMS, "viirs_aerdt", "Dark Target") for p in PLATFORMS}


def main(argv: Sequence[str] | None = None) -> None:
    """Reference the days ``--start`` to ``--end`` (inclusive) of ``--platform``."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--platform", choices=sorted(PROVIDERS), required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = PROVIDERS[args.platform]()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

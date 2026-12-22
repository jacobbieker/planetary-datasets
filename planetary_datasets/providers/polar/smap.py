"""SMAP enhanced L3 radiometer soil moisture (SPL3SMP_E), referenced in place.

NASA's Soil Moisture Active Passive radiometer (2015-03-31 on) retrieves soil moisture
from L-band brightness temperatures. NSIDC publishes a daily 9 km EASE-Grid 2.0 composite
of the half-orbits, 06:00 (descending, ``am_``) and 18:00 (ascending, ``pm_``) local time,
as a 690 MB HDF5 file a day: ``bkr/polar/smap_l3_sm_p_e.icechunk`` holds references to
the chunks of the variables below in NSIDC's Earthdata Cloud bucket and copies none (see
:mod:`planetary_datasets.providers.virtualized.earthdata_virtual` for how to open it).

Layout: ``time`` (the UTC day), ``y`` (1624 rows, north first) and ``x`` (3856 columns).
``latitude`` (``y``) and ``longitude`` (``x``) are the cell-centre coordinates of the
cylindrical EASE-Grid 2.0, read from the first granule. Variables are the product's own,
prefixed ``am_``/``pm_`` (the PM half names them ``*_pm`` in the file). Fill values are
``-9999`` (floats) and ``65534`` (flags), as published. The polar (north and south
Lambert) grids and the three single-channel retrievals (``*_scah``, ``*_scav``, ``*_dca``)
are not stored.

Licence: NASA EOSDIS open data, "freely, openly, and fully available to use without
restrictions, provided that you cite the data" (https://nsidc.org/about/use_copyright.html).
Reading the referenced bytes needs an Earthdata login.

Citation: O'Neill, P. E., et al. SMAP Enhanced L3 Radiometer Global and Polar Grid Daily
9 km EASE-Grid Soil Moisture, Version 6. NASA NSIDC DAAC. doi:10.5067/M20OXIZHY3RJ

Source: https://nsidc.org/data/spl3smp_e/versions/6

    python -m planetary_datasets.providers.polar.smap --start 2024-06-01 --end 2024-06-02
"""

from __future__ import annotations

import argparse
import pathlib
from typing import Any, Sequence

import h5py
import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.virtualized.earthdata_virtual import (
    EarthdataVirtualProvider,
    virtual_dataset,
)

STORE_PREFIX = "bkr/polar/smap_l3_sm_p_e.icechunk"
HALVES = {"am": "Soil_Moisture_Retrieval_Data_AM", "pm": "Soil_Moisture_Retrieval_Data_PM"}
#: Variables kept, by their name in the AM group.
VARIABLES = (
    "soil_moisture",
    "soil_moisture_error",
    "retrieval_qual_flag",
    "surface_flag",
    "surface_temperature",
    "vegetation_water_content",
    "vegetation_opacity",
    "roughness_coefficient",
    "albedo",
    "tb_h_corrected",
    "tb_v_corrected",
    "tb_time_seconds",
    "freeze_thaw_fraction",
    "static_water_body_fraction",
)
ATTRS = {
    "title": "SMAP Enhanced L3 Radiometer Global Daily 9 km EASE-Grid Soil Moisture V006",
    "source": "NASA SMAP SPL3SMP_E v006, NSIDC DAAC (references; no data copied)",
    "source_url": "https://nsidc.org/data/spl3smp_e/versions/6",
    "doi": "10.5067/M20OXIZHY3RJ",
    "license": (
        "NASA EOSDIS open data: freely, openly, and fully available to use without "
        "restrictions, provided that you cite the data; reading needs an Earthdata login"
    ),
    "attribution": (
        "O'Neill, P. E., et al. SMAP Enhanced L3 Radiometer Global and Polar Grid Daily 9 km "
        "EASE-Grid Soil Moisture, Version 6. NASA NSIDC DAAC. doi:10.5067/M20OXIZHY3RJ"
    ),
}


def file_name(variable: str, half: str) -> str:
    """The variable's name in a half's group (the PM half suffixes ``_pm``)."""
    return variable if half == "am" else f"{variable}_pm"


def grid_axes(path: pathlib.Path) -> tuple[np.ndarray, np.ndarray]:
    """Cell-centre latitude per row and longitude per column of the EASE-Grid 2.0.

    The grid is cylindrical, so latitude is constant along a row and longitude down a
    column: each is the one valid value of the AM group's 2-D arrays.
    """
    with h5py.File(path, "r") as f:
        g = f[HALVES["am"]]
        lat = np.where(g["latitude"][:] == -9999.0, np.nan, g["latitude"][:])
        lon = np.where(g["longitude"][:] == -9999.0, np.nan, g["longitude"][:])
    return np.nanmax(lat, axis=1), np.nanmax(lon, axis=0)


def day_of(path: pathlib.Path) -> np.datetime64:
    """The UTC day a granule covers, from its ``rangeBeginningDateTime``."""
    with h5py.File(path, "r") as f:
        raw = f["Metadata/Extent"].attrs["rangeBeginningDateTime"]
    text = raw.decode() if isinstance(raw, bytes) else str(raw)
    return np.datetime64(text[:10], "ns")


class SmapL3Provider(EarthdataVirtualProvider):
    """SPL3SMP_E, a granule a day, from 2015-03-31."""

    name = "smap_l3_sm_p_e"
    store_prefix = STORE_PREFIX
    short_name = "SPL3SMP_E"
    version = "006"
    start = "2015-03-31"
    attrs = ATTRS
    manifest_time_split = 366

    def open_granule(self, path: pathlib.Path, entry: dict[str, Any]) -> xr.Dataset:
        """Both halves of the day's global grid as one ``time``-leading virtual dataset."""
        parts = {}
        for half, group in HALVES.items():
            keep = [file_name(v, half) for v in VARIABLES]
            ds = virtual_dataset(
                path,
                group=group,
                drop_variables=[n for n in _names(path, group) if n not in keep],
            )
            ds = ds.rename({"phony_dim_0": "y", "phony_dim_1": "x"})
            for variable in VARIABLES:
                parts[f"{half}_{variable}"] = ds[file_name(variable, half)].variable
        lat, lon = grid_axes(path)
        out = xr.Dataset(parts).expand_dims(time=[day_of(path)])
        return out.assign_coords(latitude=("y", lat), longitude=("x", lon))


def _names(path: pathlib.Path, group: str) -> list[str]:
    with h5py.File(path, "r") as f:
        return list(f[group])


def main(argv: Sequence[str] | None = None) -> None:
    """Reference the days ``--start`` to ``--end`` (inclusive), oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = SmapL3Provider()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

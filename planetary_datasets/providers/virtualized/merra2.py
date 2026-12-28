"""MERRA-2 aerosol collections, referenced in place from the GES DISC Earthdata Cloud bucket.

NASA GMAO's MERRA-2 (GEOS-5.12.4 with GOCART aerosols and aerosol optical depth assimilation,
1980 to now, 0.5 x 0.625 degree) publishes one file per day (per month for the monthly
means). Each collection here is an Icechunk store of virtual references to the chunks of
those files in ``s3://gesdisc-cumulus-prod-protected``; no data are copied (see
:mod:`planetary_datasets.providers.virtualized.earthdata_virtual` for how to open one).

Collections (``bkr/geos/merra2_<short name>.icechunk``):

* ``M2I3NVAER``: 3-hourly instantaneous mixing ratios on the 72 model levels (dust 5 bins,
  sea salt 5 bins, hydrophobic and hydrophilic OC and BC, SO4, SO2, DMS, MSA, plus
  ``AIRDENS``, ``DELP``, ``RH``, ``PS``, ``LWI``).
* ``M2T1NXAER``: hourly time-averaged 2-D aerosol diagnostics (AOD, extinction and scattering
  AOD by species, emissions, deposition, column mass, surface mass concentrations).
* ``M2T1NXADG``: hourly time-averaged extended aerosol diagnostics (the speciated AOD
  and fluxes not in ``M2T1NXAER``).
* ``M2IMNXGAS``: monthly mean instantaneous 2-D aerosol optical depth analysis.
* ``M2TMNXAER``: monthly means of ``M2T1NXAER``.

Every variable of the file is kept, with the source fill value (``9.96921e+36``) untouched.
The ``time`` axis is the file's own (minutes since the file's day, decoded to UTC);
``lat`` is -90 to 90 and ``lon`` -180 to 179.375, as published.

Licence: NASA EOSDIS open data, free to use with citation; reading the referenced bytes needs
an Earthdata login.

Citation: Global Modeling and Assimilation Office (GMAO) (2015), MERRA-2 collections
(M2I3NVAER inst3_3d_aer_Nv, M2T1NXAER tavg1_2d_aer_Nx, ...), Goddard Earth Sciences Data and
Information Services Center (GES DISC), doi:10.5067/LTVB4GPCOTK2 (M2I3NVAER),
doi:10.5067/KLICLTZ8EM9D (M2T1NXAER), doi:10.5067/HM00OHQBHKTP (M2T1NXADG),
doi:10.5067/XOGNBQEPLUC5 (M2IMNXGAS), doi:10.5067/FH9A0MLJPC7N (M2TMNXAER).

Source: https://gmao.gsfc.nasa.gov/reanalysis/MERRA-2/

    python -m planetary_datasets.providers.virtualized.merra2 --short-name M2T1NXAER
        --start 2024-06-01 --end 2024-06-02
"""

from __future__ import annotations

import argparse
import pathlib
import re
from typing import Any, Sequence

import h5py
import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.virtualized.earthdata_virtual import (
    EarthdataVirtualProvider,
    virtual_dataset,
)

VERSION = "5.12.4"
START = "1980-01-01"
#: ``short name -> (store name, file stem, title)``.
COLLECTIONS = {
    "M2I3NVAER": (
        "merra2_inst3_3d_aer_nv",
        "inst3_3d_aer_Nv",
        "3-hourly 3-D aerosol mixing ratios",
    ),
    "M2T1NXAER": ("merra2_tavg1_2d_aer_nx", "tavg1_2d_aer_Nx", "hourly 2-D aerosol diagnostics"),
    "M2T1NXADG": (
        "merra2_tavg1_2d_adg_nx",
        "tavg1_2d_adg_Nx",
        "hourly extended aerosol diagnostics",
    ),
    "M2IMNXGAS": (
        "merra2_instM_2d_gas_nx",
        "instM_2d_gas_Nx",
        "monthly aerosol optical depth analysis",
    ),
    "M2TMNXAER": ("merra2_tavgM_2d_aer_nx", "tavgM_2d_aer_Nx", "monthly aerosol diagnostics means"),
}
COORDS = ("lat", "lon", "lev")
_UNITS = re.compile(r"minutes since (\d{4}-\d{2}-\d{2})[ T](\d{2}):(\d{2}):(\d{2})")


def store_prefix(short_name: str) -> str:
    """Store location of a collection."""
    return f"bkr/geos/{COLLECTIONS[short_name][0]}.icechunk"


def attrs(short_name: str) -> dict[str, str]:
    """Global attributes of a collection's store."""
    _, stem, title = COLLECTIONS[short_name]
    return {
        "title": f"MERRA-2 {stem} ({short_name}) {title}, 0.5 x 0.625 degree (references)",
        "source": f"NASA GMAO MERRA-2 {short_name} v{VERSION}, GES DISC (references only)",
        "source_url": f"https://doi.org/10.5067/{DOIS[short_name]}",
        "doi": f"10.5067/{DOIS[short_name]}",
        "license": (
            "NASA EOSDIS open data: freely, openly, and fully available to use without "
            "restrictions, provided that you cite the data; reading needs an Earthdata login"
        ),
        "attribution": (
            f"Global Modeling and Assimilation Office (GMAO) (2015), MERRA-2 {stem}: {title} "
            f"V5.12.4, Goddard Earth Sciences Data and Information Services Center (GES DISC), "
            f"doi:10.5067/{DOIS[short_name]}"
        ),
        "fill_value_note": "variables keep the source fill value 9.96921e+36; nothing is masked",
    }


DOIS = {
    "M2I3NVAER": "LTVB4GPCOTK2",
    "M2T1NXAER": "KLICLTZ8EM9D",
    "M2T1NXADG": "HM00OHQBHKTP",
    "M2IMNXGAS": "XOGNBQEPLUC5",
    "M2TMNXAER": "FH9A0MLJPC7N",
}


def file_times(path: pathlib.Path) -> np.ndarray:
    """The file's time axis as ``datetime64[ns]`` (UTC), from minutes since its base date."""
    with h5py.File(path, "r") as f:
        minutes = f["time"][:].astype("int64")
        units = f["time"].attrs["units"]
    units = units.decode() if isinstance(units, bytes) else str(units)
    match = _UNITS.fullmatch(units.strip())
    if match is None:
        raise ValueError(f"unexpected MERRA-2 time units {units!r}")
    base = np.datetime64(f"{match[1]}T{match[2]}:{match[3]}:{match[4]}", "ns")
    return base + minutes * np.timedelta64(1, "m")


class Merra2Provider(EarthdataVirtualProvider):
    """One MERRA-2 collection, a file (a day, or a month) per granule."""

    version = VERSION
    start = START
    manifest_time_split = 366
    short_name: str

    def __init_subclass__(cls, **kwargs):
        """Derive the store name, prefix and attributes from the collection short name."""
        super().__init_subclass__(**kwargs)
        cls.name = COLLECTIONS[cls.short_name][0]
        cls.store_prefix = store_prefix(cls.short_name)
        cls.attrs = attrs(cls.short_name)

    def open_granule(self, path: pathlib.Path, entry: dict[str, Any]) -> xr.Dataset:
        """The file's variables as virtual arrays with a decoded ``time`` coordinate."""
        ds = virtual_dataset(path, loadable_variables=list(COORDS), drop_variables=["time"])
        return ds.assign_coords(time=("time", file_times(path)))


class M2I3NVAER(Merra2Provider):
    """3-hourly model-level aerosol mixing ratios."""

    short_name = "M2I3NVAER"


class M2T1NXAER(Merra2Provider):
    """Hourly 2-D aerosol diagnostics."""

    short_name = "M2T1NXAER"


class M2T1NXADG(Merra2Provider):
    """Hourly extended aerosol diagnostics."""

    short_name = "M2T1NXADG"


class M2IMNXGAS(Merra2Provider):
    """Monthly mean aerosol optical depth analysis (one file a month, dated the 1st)."""

    short_name = "M2IMNXGAS"


class M2TMNXAER(Merra2Provider):
    """Monthly mean aerosol diagnostics (one file a month, dated the 1st)."""

    short_name = "M2TMNXAER"


MONTHLY = ("M2IMNXGAS", "M2TMNXAER")
PROVIDERS = {cls.short_name: cls for cls in (M2I3NVAER, M2T1NXAER, M2T1NXADG, M2IMNXGAS, M2TMNXAER)}


def main(argv: Sequence[str] | None = None) -> None:
    """Reference a date range of one collection."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--short-name", choices=sorted(PROVIDERS), required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = PROVIDERS[args.short_name]()
    freq = "MS" if args.short_name in MONTHLY else "D"
    for day in pd.date_range(args.start, args.end, freq=freq):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

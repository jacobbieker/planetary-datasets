"""MODIS/Terra+Aqua BRDF/albedo daily 0.05 degree grid (MCD43C3 version 061), from LP DAAC.

Black-sky (directional hemispherical) and white-sky (bihemispherical) albedo of the land
surface on the 0.05 degree climate-modelling grid, from a 16-day window of Terra and Aqua
observations centred on each day (2000-02-16 on)::

    bkr/polar/mcd43c3_albedo.icechunk

Dims: ``time`` (the UTC day), ``latitude`` (3600, 89.975 to -89.975) and ``longitude``
(7200, -179.975 to 179.975). ``Albedo_BSA_*`` and ``Albedo_WSA_*`` for MODIS bands 1-7 and
``vis``, ``nir``, ``shortwave``; ``Albedo_Quality``, ``Percent_Inputs``, ``Percent_Snow``,
``Local_Solar_Noon`` and ``BRDF_Albedo_Uncertainty``. Albedos are stored packed as published
(int16, scale 0.001, fill 32767), with those attributes, so xarray decodes them.

Referenced in place, nothing copied: the HDF4 files keep each 100-row block as one deflate
stream, which ``virtualizarr``'s ``HDF4Parser`` points at in LP DAAC's Earthdata Cloud
bucket (see :mod:`planetary_datasets.providers.virtualized.earthdata_virtual` for how to
open such a store). Reading the referenced bytes needs an Earthdata login and us-west-2.
Building the references downloads each 194 MB file once and deletes it.

Source: https://lpdaac.usgs.gov/products/mcd43c3v061/ (doi:10.5067/MODIS/MCD43C3.061)
"""

from __future__ import annotations

import argparse
import pathlib
from typing import Any, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.earthdata import granules
from planetary_datasets.providers.virtualized.earthdata_virtual import EarthdataVirtualProvider

BANDS = [f"Band{i}" for i in range(1, 8)] + ["vis", "nir", "shortwave"]
ALBEDO = [f"Albedo_{kind}_{band}" for kind in ("BSA", "WSA") for band in BANDS]
OTHER = (
    "Albedo_Quality",
    "Percent_Inputs",
    "Percent_Snow",
    "Local_Solar_Noon",
    "BRDF_Albedo_Uncertainty",
)
ATTRS = {
    "title": "MODIS/Terra+Aqua BRDF/Albedo Daily L3 Global 0.05 Deg CMG V061",
    "source": "NASA MCD43C3 v061, LP DAAC (references; no data copied)",
    "source_url": "https://lpdaac.usgs.gov/products/mcd43c3v061/",
    "doi": "10.5067/MODIS/MCD43C3.061",
    "license": (
        "NASA EOSDIS open data: data use and citation guidance at "
        "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
        "(CMR: FreeAndOpenData); LP DAAC data are free of restrictions, cite the product "
        "DOI; "
        "reading needs an Earthdata login"
    ),
    "attribution": (
        "Schaaf, C., Wang, Z. MODIS/Terra+Aqua BRDF/Albedo Daily L3 Global 0.05Deg CMG V061. "
        "NASA LP DAAC. doi:10.5067/MODIS/MCD43C3.061"
    ),
}


def open_hdf4(path: pathlib.Path) -> xr.Dataset:
    """Chunk references of the HDF4 file ``path`` (``virtualizarr``'s ``HDF4Parser``)."""
    import virtualizarr as vz
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    registry = ObjectStoreRegistry({"file://": LocalStore()})
    return vz.open_virtual_dataset(
        f"file://{path}", registry=registry, parser=vz.parsers.HDF4Parser()
    )


def granule_day(entry: dict[str, Any]) -> np.datetime64:
    """The day a granule is named for (``MCD43C3.A<year><day of year>...``): its window's centre."""
    return np.datetime64(pd.to_datetime(entry["title"].split(".")[1][1:], format="%Y%j"), "ns")


class Mcd43c3Provider(EarthdataVirtualProvider):
    """MCD43C3, a granule a day, from 2000-02-16."""

    name = "mcd43c3_albedo"
    store_prefix = "bkr/polar/mcd43c3_albedo.icechunk"
    short_name = "MCD43C3"
    version = "061"
    start = "2000-02-16"
    attrs = ATTRS
    manifest_time_split = 366

    def list_granules(self, day: pd.Timestamp) -> list[dict[str, Any]]:
        """The granule named for ``day``.

        CMR dates a granule from its window's start, 8 days before its name for the
        reprocessed record but the name day itself for recent ones, so the days either
        side are listed and the named one kept.
        """
        entries = granules(
            self.short_name, self.version, day - pd.Timedelta(8, "D"), day + pd.Timedelta(1, "D")
        )
        return [e for e in entries if granule_day(e) == np.datetime64(day, "ns")]

    def open_granule(self, path: pathlib.Path, entry: dict[str, Any]) -> xr.Dataset:
        """The file as one ``time``-leading virtual dataset on ``latitude`` x ``longitude``."""
        vds = open_hdf4(path)
        data = {}
        for name in ALBEDO + list(OTHER):
            var = vds[name].variable
            var = xr.Variable(("latitude", "longitude"), var.data, attrs=dict(var.attrs))
            if name.startswith("Albedo_") and name != "Albedo_Quality":
                # The file's own attributes win; these are the product's documented values.
                var.attrs.setdefault("scale_factor", 0.001)
                var.attrs.setdefault("_FillValue", 32767)
                var.attrs.setdefault("units", "1")
            data[name] = var
        out = xr.Dataset(data).expand_dims(time=[granule_day(entry)])
        rows, cols = out.sizes["latitude"], out.sizes["longitude"]
        return out.assign_coords(
            latitude=("latitude", 90.0 - 0.025 - 0.05 * np.arange(rows, dtype="float64")),
            longitude=("longitude", -180.0 + 0.025 + 0.05 * np.arange(cols, dtype="float64")),
        )


def main(argv: Sequence[str] | None = None) -> None:
    """Reference the days ``--start`` to ``--end`` (inclusive), oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = Mcd43c3Provider()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

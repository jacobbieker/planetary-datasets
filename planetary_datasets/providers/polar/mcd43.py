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

Copied, not referenced: the files are HDF4. Needs ``pyhdf`` (extra ``calipso``) and an
Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Source: https://lpdaac.usgs.gov/products/mcd43c3v061/ (doi:10.5067/MODIS/MCD43C3.061)
"""

from __future__ import annotations

import argparse
import pathlib
from typing import List, Sequence

import numpy as np
import pandas as pd
import xarray as xr
import zarr

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.earthdata import granules
from planetary_datasets.providers.observations._points import naive_utc
from planetary_datasets.providers.polar.calipso import download_file, hdf4_reader
from planetary_datasets.providers.virtualized.earthdata_virtual import data_link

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
    "source": "NASA MCD43C3 v061, LP DAAC",
    "source_url": "https://lpdaac.usgs.gov/products/mcd43c3v061/",
    "doi": "10.5067/MODIS/MCD43C3.061",
    "license": (
        "NASA EOSDIS open data: data use and citation guidance at "
        "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
        "(CMR: FreeAndOpenData); LP DAAC data are free of restrictions, cite the product DOI"
    ),
}


def read_day(path: pathlib.Path, day: np.datetime64) -> xr.Dataset:
    """A file as one ``time`` step; albedos stay packed int16 with scale and fill attributes."""
    sd = hdf4_reader(path)
    data = {}
    for name in ALBEDO + list(OTHER):
        values = sd.select(name).get()
        var = xr.Variable(("latitude", "longitude"), values)
        if name.startswith("Albedo_") and name != "Albedo_Quality":
            var.attrs.update(scale_factor=0.001, _FillValue=np.int16(32767), units="1")
        data[name] = var
    rows, cols = values.shape
    ds = xr.Dataset(
        data,
        coords={
            "latitude": 90.0 - 0.025 - 0.05 * np.arange(rows, dtype="float32"),
            "longitude": -180.0 + 0.025 + 0.05 * np.arange(cols, dtype="float32"),
        },
    )
    return ds.expand_dims(time=[np.datetime64(day, "ns")])


class Mcd43c3Provider(BaseProvider):
    """A UTC day of MCD43C3 albedo."""

    name = "mcd43c3_albedo"
    append_dim = "time"
    store_prefix = "bkr/polar/mcd43c3_albedo.icechunk"
    short_name = "MCD43C3"
    version = "061"
    start = "2000-02-16"
    alignment_coords = ("latitude", "longitude")
    coord_atol = 1e-4
    #: zstd level 9 is far costlier than 3 on these fields for a few percent.
    encoding_overrides = {
        name: {"compressors": zarr.codecs.BloscCodec(cname="zstd", clevel=3, shuffle="bitshuffle")}
        for name in ALBEDO + list(OTHER)
    }

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the day's file; ``[]`` when LP DAAC lists none."""
        day = naive_utc(it).normalize()
        entries = list(granules(self.short_name, self.version, day, day + pd.Timedelta(1, "D")))
        if not entries:
            return []
        return [str(download_file(data_link(entries[0]), pathlib.Path(temp_dir), self.config))]

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The file as one ``time`` step, in 900 x 1800 chunks."""
        day = naive_utc(it).normalize().to_datetime64()
        ds = read_day(pathlib.Path(input_files[0]), day).assign_attrs(ATTRS)
        return ds.chunk({"time": 1, "latitude": 900, "longitude": 1800})


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest the days ``--start`` to ``--end`` (inclusive)."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = Mcd43c3Provider()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

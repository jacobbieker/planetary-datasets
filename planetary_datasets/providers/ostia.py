"""OSTIA L4 global sea surface temperature and sea ice analysis (UK Met Office, via PO.DAAC).

Daily 0.05 degree foundation SST at 12:00 UTC (``time``, ``lat``, ``lon``): ``analysed_sst``
(K), ``analysis_error`` (K), ``sea_ice_fraction`` and the land/ice/lake ``mask``. Values are
stored packed as published (scaled int16/int8), which xarray decodes on open.

Two stores under the ``bkr/obs`` product::

    bkr/obs/ostia_l4_rep.icechunk   reprocessed record, 1982-01-01 to 2023-12-31
    bkr/obs/ostia_l4_nrt.icechunk   operational analysis, 2006-12-31 to present

The files sit behind an Earthdata login, so a virtual store would not be readable without
one; the arrays are copied. Needs ``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``.

Source: https://podaac.jpl.nasa.gov/dataset/OSTIA-UKMO-L4-GLOB-v2.0 and ...-REP-v2.0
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
from planetary_datasets.providers.virtualized.earthdata_virtual import (
    data_link,
    download_granule,
)

VARIABLES = ("analysed_sst", "analysis_error", "sea_ice_fraction", "mask")
#: The published packing (int with scale/offset, fill at the type's minimum), kept in the store.
PACKING = {
    "analysed_sst": {
        "dtype": "int16",
        "scale_factor": 0.01,
        "add_offset": 273.15,
        "_FillValue": -32768,
    },
    "analysis_error": {
        "dtype": "int16",
        "scale_factor": 0.01,
        "add_offset": 0.0,
        "_FillValue": -32768,
    },
    "sea_ice_fraction": {
        "dtype": "int8",
        "scale_factor": 0.01,
        "add_offset": 0.0,
        "_FillValue": -128,
    },
    "mask": {"dtype": "int8", "_FillValue": -128},
}
CHUNKS = {"time": 1, "lat": 1200, "lon": 2400}
ATTRS = {
    "source": "UK Met Office OSTIA L4 via NASA PO.DAAC (copied)",
    "license": (
        "Copernicus Marine Service SLA (NRT files); free of charge under the CMEMS data "
        "policy (REP files). Redistribution with attribution."
    ),
    "attribution": (
        "These data were provided by the Copernicus Marine Service, GHRSST and the Met Office. "
        "Redistributed unmodified under the Copernicus Marine Service licence 2.2(c): "
        "E.U. Copernicus Marine Service Information"
    ),
    "snapshot_date": "2026-12-22",
}


class OstiaProvider(BaseProvider):
    """One day of OSTIA (NRT by default) per partition: the 12:00 UTC analysis."""

    name = "ostia_l4_nrt"
    append_dim = "time"
    store_prefix = "bkr/obs/ostia_l4_nrt.icechunk"
    short_name = "OSTIA-UKMO-L4-GLOB-v2.0"
    version = "2.0"
    start = "2006-12-31"
    source_url = "https://podaac.jpl.nasa.gov/dataset/OSTIA-UKMO-L4-GLOB-v2.0"
    alignment_coords = ("lat", "lon")
    coord_atol = 1e-4
    encoding_overrides = {
        v: {
            "compressors": zarr.codecs.BloscCodec(cname="zstd", clevel=3, shuffle="shuffle"),
            **enc,
        }
        for v, enc in PACKING.items()
    }

    @staticmethod
    def noon(it) -> pd.Timestamp:
        """12:00 UTC of the day of ``it``, the analysis time."""
        return pd.Timestamp(it).tz_localize(None).normalize() + pd.Timedelta(12, "h")

    def missing_timesteps(self, desired: pd.DatetimeIndex) -> List[pd.Timestamp]:
        """The days in ``desired`` not stored (compared at 12:00 UTC)."""
        return super().missing_timesteps(pd.DatetimeIndex([self.noon(t) for t in desired]))

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the day's file; ``[]`` when PO.DAAC lists none."""
        day = self.noon(it).normalize()
        entries = list(granules(self.short_name, self.version, day, day + pd.Timedelta(1, "D")))
        if not entries:
            return []
        return [str(download_granule(data_link(entries[0]), pathlib.Path(temp_dir), self.config))]

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The file as one ``time`` step, decoded (K, fraction); the store packs it as published."""
        with xr.open_dataset(input_files[0], engine="h5netcdf", mask_and_scale=True) as raw:
            ds = raw[list(VARIABLES)].load()
            title = str(raw.attrs.get("title", ""))
        ds = ds.assign_coords(time=[np.datetime64(self.noon(it), "ns")])
        for v in VARIABLES:
            ds[v].attrs.pop("coordinates", None)
            ds[v].encoding.clear()
        ds.attrs = {**ATTRS, "source_url": self.source_url, "title": title}
        return ds.chunk(CHUNKS)


class OstiaRepProvider(OstiaProvider):
    """The reprocessed 1982-2023 record."""

    name = "ostia_l4_rep"
    store_prefix = "bkr/obs/ostia_l4_rep.icechunk"
    short_name = "OSTIA-UKMO-L4-GLOB-REP-v2.0"
    start = "1982-01-01"
    end = "2023-12-31"
    source_url = "https://podaac.jpl.nasa.gov/dataset/OSTIA-UKMO-L4-GLOB-REP-v2.0"


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest ``--start`` to ``--end`` (inclusive) of ``--product`` (nrt or rep), oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--product", choices=("nrt", "rep"), default="nrt")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = OstiaProvider() if args.product == "nrt" else OstiaRepProvider()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

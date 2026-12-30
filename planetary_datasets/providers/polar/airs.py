"""Aqua AIRS Level 2 standard physical retrieval (AIRS-only, v7.0) from GES DISC.

The Atmospheric Infrared Sounder on Aqua (2002-08 on) retrieves temperature and humidity
profiles from its 2378 infrared channels, one per 3x3 AMSU-A footprint: 45 x 30 footprints in
each 6-minute granule, 240 granules a day. The Level 1B/1C radiances are 27 GB a day in HDF4,
which cannot be read by range, so the retrievals are copied instead::

    bkr/polar/airs_l2_ret.icechunk    AIRS2RET v7.0, footprint table, UTC-day partitions

A flat footprint table: ``time`` (UTC, ascending) with ``latitude``, ``longitude``,
``satellite_zenith_angle``, ``solar_zenith_angle``, ``land_fraction``, ``topography``,
the surface (``tsurf``, ``psurf``, ``tsurf_air``), total columns (``tot_h2o``, ``tot_o3``,
``tot_co``, ``tot_ch4``), ``olr`` and ``clear_olr``, cloud (``cloud_fraction``, ``cloud_top_pressure``
and ``cloud_top_temperature`` of the first cloud layer at the footprint's centre IR spot), and the profiles: air
temperature ``tair`` on 28 standard levels (``tair_level``, hPa), water vapour mixing ratio
``h2o_mmr`` on 14 layers (``h2o_layer``) and ozone ``o3_vmr`` on 28 layers. Each has a
``*_qc`` (0 best, 1 good, 2 do not use) and ``tair`` and ``h2o_mmr`` a ``*_error``. Fill (-9999)
is NaN. Use ``tair`` where ``tair_qc`` is 0 or 1; the product guide
(https://docserver.gesdisc.eosdis.nasa.gov/public/project/AIRS/V7_L2_Product_User_Guide.pdf)
sets the thresholds per field.

Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``) and
reads the HDF4 files with ``pyhdf`` or, failing that, a ``netCDF4`` built with HDF4.

Licence: NASA EOSDIS open data (https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance);
CC BY 4.0 per the AWS Open Data registry entry. Cite: AIRS project, Aqua/AIRS L2 Standard Physical
Retrieval (AIRS-only) V7.0, GES DISC, doi:10.5067/VP1M6OG1X7M1 .

Source: https://airs.jpl.nasa.gov, https://disc.gsfc.nasa.gov/datasets/AIRS2RET_7.0/summary
"""

from __future__ import annotations

import argparse
import pathlib
from concurrent.futures import ThreadPoolExecutor
from typing import Any, List, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.earthdata import granules
from planetary_datasets.common.row_dim import ROW_DIM
from planetary_datasets.providers.observations._points import PointObservationProvider
from planetary_datasets.providers.polar.mls import HOST, download, tai93_to_utc

FILL = -9999.0
LICENSE = (
    "NASA EOSDIS open data: data use and citation guidance at "
    "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
    "(CMR: FreeAndOpenData; CC BY 4.0 in the AWS Open Data registry); cite the AIRS2RET v7.0 DOI"
)
#: Scalar fields kept: name in the file and name here.
SCALARS = {
    "Latitude": "latitude",
    "Longitude": "longitude",
    "satzen": "satellite_zenith_angle",
    "solzen": "solar_zenith_angle",
    "landFrac": "land_fraction",
    "topog": "topography",
    "TSurfStd": "tsurf",
    "TSurfStd_QC": "tsurf_qc",
    "PSurfStd": "psurf",
    "PSurfStd_QC": "psurf_qc",
    "TSurfAir": "tsurf_air",
    "TSurfAir_QC": "tsurf_air_qc",
    "totH2OStd": "tot_h2o",
    "totH2OStd_QC": "tot_h2o_qc",
    "totO3Std": "tot_o3",
    "totO3Std_QC": "tot_o3_qc",
    "CO_total_column": "tot_co",
    "CO_total_column_QC": "tot_co_qc",
    "CH4_total_column": "tot_ch4",
    "CH4_total_column_QC": "tot_ch4_qc",
    "olr": "olr",
    "olr_QC": "olr_qc",
    "clrolr": "clear_olr",
    "clrolr_QC": "clear_olr_qc",
    "CldFrcTot": "cloud_fraction",
    "CldFrcTot_QC": "cloud_fraction_qc",
}
#: Profile fields kept: name in the file; name here, vertical coordinate in the file and its name here.
PROFILES = {
    "TAirStd": ("tair", "StdPressureLev", "tair_level"),
    "TAirStd_QC": ("tair_qc", "StdPressureLev", "tair_level"),
    "TAirStdErr": ("tair_error", "StdPressureLev", "tair_level"),
    "H2OMMRStd": ("h2o_mmr", "H2OPressureLay", "h2o_layer"),
    "H2OMMRStd_QC": ("h2o_mmr_qc", "H2OPressureLay", "h2o_layer"),
    "H2OMMRStdErr": ("h2o_mmr_error", "H2OPressureLay", "h2o_layer"),
    "O3VMRStd": ("o3_vmr", "StdPressureLay", "o3_layer"),
    "O3VMRStd_QC": ("o3_vmr_qc", "StdPressureLay", "o3_layer"),
}
#: Footprint-by-3x3 fields reduced to one value per footprint (the AMSU-A footprint's centre).
CENTRE_OF_3X3 = {
    "PCldTop": "cloud_top_pressure",
    "TCldTop": "cloud_top_temperature",
}


def open_hdf4(path: pathlib.Path):
    """``name -> array`` access to an HDF4 file with ``pyhdf`` or, failing that, ``netCDF4``."""
    try:
        from pyhdf.SD import SD

        sd = SD(str(path))

        def get(name: str) -> np.ndarray:
            return np.asarray(sd.select(name)[:])

        def names() -> set[str]:
            return set(sd.datasets())

        return get, names, sd.end
    except ImportError:
        import netCDF4

        nc = netCDF4.Dataset(str(path))

        def get(name: str) -> np.ndarray:
            return np.ma.filled(nc.variables[name][:], np.nan)

        def names() -> set[str]:
            return set(nc.variables)

        return get, names, nc.close


def data_link(entry: dict[str, Any]) -> str:
    """The granule's GES DISC HTTPS link from its CMR entry."""
    for link in entry.get("links", []):
        href = link.get("href", "")
        if href.startswith(HOST + "/") and href.endswith(".hdf"):
            return href
    raise ValueError(f"{entry.get('title')}: no GES DISC data link")


def clean(values: np.ndarray) -> np.ndarray:
    """Floats with the fill value as NaN; integers as they are."""
    if values.dtype.kind != "f":
        return values.astype(values.dtype.newbyteorder("="))
    values = values.astype("float32", copy=False)
    return np.where(values <= FILL + 1, np.nan, values)


def read_granule(path: pathlib.Path) -> xr.Dataset:
    """One granule's 45 x 30 footprints as a ``time`` table."""
    get, names, close = open_hdf4(path)
    try:
        available = names()
        time = tai93_to_utc(get("Time").ravel())
        data: dict[str, Any] = {}
        for name, new in SCALARS.items():
            if name in available:
                values = get(name).reshape(-1)
                data[new] = ("time", clean(values))
        coords: dict[str, Any] = {}
        for name, (new, level, level_name) in PROFILES.items():
            if name not in available:
                continue
            values = get(name)
            values = values.reshape(-1, values.shape[-1])
            coords[level_name] = vertical_axis(get, available, level, values.shape[-1])
            data[new] = (("time", level_name), clean(values))
        for name, new in CENTRE_OF_3X3.items():
            if name in available:
                values = get(name)
                data[new] = ("time", clean(values.reshape(-1, *values.shape[2:])[:, 1, 1, 0]))
    finally:
        close()
    return xr.Dataset(data, coords={"time": time, **coords})


def vertical_axis(get, available: set[str], key: str, size: int) -> np.ndarray:
    """The pressure axis (hPa) of a profile field from the file's dimension variable."""
    for name in available:
        if name.startswith(f"{key}:") or name == key:
            values = np.asarray(get(name), "float32")
            if values.size == size:
                return values
    raise KeyError(f"{key}: no pressure axis of size {size}")


def read_day(paths: Sequence[pathlib.Path]) -> xr.Dataset:
    """A day's granules concatenated on ``time``, ascending."""
    parts = [read_granule(path) for path in sorted(paths)]
    ds = xr.concat(parts, dim="time", data_vars="minimal", coords="minimal", compat="override")
    return ds.isel(time=np.argsort(ds["time"].values, kind="stable"))


class AirsL2Provider(PointObservationProvider):
    """A UTC day of AIRS2RET footprints."""

    name = "airs_l2_ret"
    store_prefix = "bkr/polar/airs_l2_ret.icechunk"
    append_dim = "time"
    #: New stores put rows on an unindexed ``observation`` dimension (``common.row_dim``).
    row_dim = ROW_DIM
    partition_freq = "D"
    clevel = 3
    start = "2024-01-01"
    short_name = "AIRS2RET"
    version = "7.0"
    doi = "10.5067/VP1M6OG1X7M1"
    #: Granule downloads in flight at once.
    download_threads = 4

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the day's granules; ``[]`` when GES DISC lists none."""
        start, end = self.partition_bounds(it)
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        # A granule is 6 minutes: the previous day's last one runs into this day.
        entries = granules(self.short_name, self.version, start - pd.Timedelta(10, "min"), end)
        links = [data_link(e) for e in entries]
        with ThreadPoolExecutor(self.download_threads) as pool:
            return [str(p) for p in pool.map(lambda u: download(u, directory, self.config), links)]

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The day's footprints, clipped to the day."""
        start, end = self.partition_bounds(it)
        ds = read_day([pathlib.Path(p) for p in input_files])
        t = ds["time"].values
        keep = (t >= np.datetime64(start, "ns")) & (t < np.datetime64(end, "ns"))
        ds = ds if keep.all() else ds.isel(time=np.flatnonzero(keep))
        ds.attrs.update(
            {
                "title": "AIRS/Aqua L2 Standard Physical Retrieval (AIRS-only) V7.0",
                "source": "NASA Aqua AIRS AIRS2RET v7.0, GES DISC",
                "source_url": "https://disc.gsfc.nasa.gov/datasets/AIRS2RET_7.0/summary",
                "doi": self.doi,
                "license": LICENSE,
            }
        )
        return ds.chunk({"time": max(1, ds.sizes["time"])})


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest AIRS2RET days from ``--start`` to ``--end``."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = AirsL2Provider()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

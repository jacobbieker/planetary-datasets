"""CALIPSO CALIOP level 2 Vertical Feature Mask and 5 km cloud layers (V4-51), from ASDC.

CALIOP, the 532/1064 nm lidar of CALIPSO (2006-06-12 to 2023-06-30), classifies every
5 km profile of its track into cloud and aerosol features. ASDC serves one HDF4 file per
half orbit (4208 profiles, about 15 a day). Each UTC day is a partition of a flat profile
store, one per product::

    bkr/polar/calipso_l2_vfm.icechunk       Vertical Feature Mask, 5515 flags a profile
    bkr/polar/calipso_l2_05kmclay.icechunk  cloud layers, up to 10 a profile

Dims: ``time`` (the profile's centre, UTC, ascending). VFM adds ``bin`` (5515):
``Feature_Classification_Flags`` as published (uint16, decode with the product's bit
layout), whose bins run 0-164 (30.1-20.2 km, 55 levels at 1667 m, 3 a profile), 165-1164
(20.2-8.2 km, 200 levels at 1 km, 5 a profile) and 1165-5514 (8.2 to -0.5 km, 290 levels at
333 m, 15 a profile). CLay adds ``layer`` (10, top first as published): layer altitudes,
pressure and temperature, opacity, CAD score, feature flags, optical depth, integrated
backscatter, depolarisation and colour ratios, ice water path, and column cloud optical
depth. Float fills (-9999) are NaN; integer fields keep their published fills.

Copied, not referenced (HDF4 cannot be read by range). Needs ``pyhdf`` (extra
``calipso``) and an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or
``~/.netrc``).

Not stored: the aerosol-layer, profile and 333 m products, and anything behind the
separate registration of the ICARE/AERIS services.

Source: https://asdc.larc.nasa.gov/project/CALIPSO
(doi:10.5067/CALIOP/CALIPSO/CAL_LID_L2_VFM-Standard-V4-51,
doi:10.5067/CALIOP/CALIPSO/CAL_LID_L2_05kmCLay-Standard-V4-51)
"""

from __future__ import annotations

import argparse
import pathlib
from concurrent.futures import ThreadPoolExecutor
from typing import Any, List, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.earthdata import EarthdataHttpStore, granules
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    naive_utc,
)
from planetary_datasets.providers.virtualized.earthdata_virtual import (
    HTTPS_HOSTS,
    data_link,
    https_to_s3,
)

#: A half-orbit file starts up to this long before the day whose profiles it holds.
LOOKBACK = pd.Timedelta(2, "h")
RANGE = 64 << 20
#: Files fetched at once.
DOWNLOADS = 4
VFM_BINS = 5515
VFM_REGIONS = ((55, 3), (200, 5), (290, 15))
#: Cloud-layer fields kept: (``layer``,) arrays, then per-profile ones.
CLAY_LAYERS = (
    "Layer_Top_Altitude",
    "Layer_Base_Altitude",
    "Layer_Top_Pressure",
    "Layer_Base_Pressure",
    "Layer_Top_Temperature",
    "Layer_Base_Temperature",
    "Opacity_Flag",
    "Horizontal_Averaging",
    "Feature_Classification_Flags",
    "CAD_Score",
    "Feature_Optical_Depth_532",
    "Feature_Optical_Depth_Uncertainty_532",
    "Integrated_Attenuated_Backscatter_532",
    "Integrated_Volume_Depolarization_Ratio",
    "Integrated_Attenuated_Total_Color_Ratio",
    "Ice_Water_Path",
)
CLAY_PROFILE = (
    "Number_Layers_Found",
    "Column_Optical_Depth_Cloud_532",
    "Column_Feature_Fraction",
    "Tropopause_Height",
    "IGBP_Surface_Type",
    "Snow_Ice_Surface_Type",
    "Solar_Zenith_Angle",
    "Day_Night_Flag",
)
ATTRS = {
    "source": "NASA CALIPSO CALIOP L2 V4-51, ASDC",
    "source_url": "https://asdc.larc.nasa.gov/project/CALIPSO",
    "attribution": "NASA Langley Research Center Atmospheric Science Data Center (ASDC)",
    "citation": "NASA/LARC/SD/ASDC, CALIPSO Lidar Level 2 Version 4-51 (CALIOP), "
    "doi:10.5067/CALIOP/CALIPSO/CAL_LID_L2_VFM-Standard-V4-51 and "
    "doi:10.5067/CALIOP/CALIPSO/CAL_LID_L2_05kmCLay-Standard-V4-51",
    "license": (
        "NASA EOSDIS open data: data use and citation guidance at "
        "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
        "(CMR: FreeAndOpenData)"
    ),
}


def download_file(url: str, directory: pathlib.Path, config=None) -> pathlib.Path:
    """Fetch one Earthdata Cloud file by byte range over HTTPS with the Earthdata login."""
    bucket, key, _ = https_to_s3(url)
    store = EarthdataHttpStore(f"{HTTPS_HOSTS[bucket]}/{bucket}", config)
    dest = directory / key.rsplit("/", 1)[1]
    size = store.head(key)["size"]
    with open(dest, "wb") as out:
        for start in range(0, size, RANGE):
            out.write(store.get_range(key, start=start, end=min(size, start + RANGE)))
    return dest


def hdf4_reader(path: pathlib.Path):
    """The HDF4 file ``path`` opened with ``pyhdf`` (an optional dependency)."""
    try:
        from pyhdf.SD import SD
    except ImportError as exc:  # pragma: no cover - environment
        raise ImportError("CALIPSO files are HDF4: install the extra, `pip install pyhdf`") from exc
    return SD(str(path))


def utc_times(values: np.ndarray) -> np.ndarray:
    """``yymmdd.ffffffff`` (UTC date and fraction of the day) as ``datetime64[ns]``."""
    values = np.asarray(values, "float64").ravel()
    date = np.floor(values + 1e-9).astype("int64")
    years = (2000 + date // 10000 - 1970).astype("datetime64[Y]").astype("datetime64[M]")
    days = (
        (years + (date // 100 % 100 - 1).astype("timedelta64[M]")).astype("datetime64[D]")
        + (date % 100 - 1).astype("timedelta64[D]")
    ).astype("datetime64[ns]")
    fraction = np.round((values - date) * 86400e9).astype("int64").astype("timedelta64[ns]")
    return days + fraction


def _array(sd, name: str) -> np.ndarray:
    """One SDS as an array, float fills (``-9999``) as NaN."""
    values = sd.select(name).get()
    if values.dtype.kind == "f":
        values = np.where(values == -9999.0, np.nan, values)
    return values


def read_vfm(path: pathlib.Path) -> xr.Dataset:
    """A half orbit of the Vertical Feature Mask."""
    sd = hdf4_reader(path)
    flags = sd.select("Feature_Classification_Flags").get()
    assert flags.shape[1] == VFM_BINS == sum(n * k for n, k in VFM_REGIONS)
    n = flags.shape[0]
    return xr.Dataset(
        {
            "Feature_Classification_Flags": (("time", "bin"), flags),
            "Latitude": ("time", _array(sd, "Latitude").reshape(n)),
            "Longitude": ("time", _array(sd, "Longitude").reshape(n)),
            "Land_Water_Mask": ("time", _array(sd, "Land_Water_Mask").reshape(n)),
            "Day_Night_Flag": ("time", _array(sd, "Day_Night_Flag").reshape(n).astype("int8")),
        },
        coords={"time": utc_times(sd.select("Profile_UTC_Time").get())},
    )


def read_clay(path: pathlib.Path) -> xr.Dataset:
    """A half orbit of the 5 km cloud layers, at each profile's centre."""
    sd = hdf4_reader(path)
    time = utc_times(sd.select("Profile_UTC_Time").get()[:, 1])
    n = time.size
    data = {
        "Latitude": ("time", _array(sd, "Latitude")[:, 1]),
        "Longitude": ("time", _array(sd, "Longitude")[:, 1]),
    }
    for name in CLAY_LAYERS:
        data[name] = (("time", "layer"), _array(sd, name))
    for name in CLAY_PROFILE:
        data[name] = ("time", _array(sd, name).reshape(n))
    return xr.Dataset(data, coords={"time": time})


def combine(parts: Sequence[xr.Dataset]) -> xr.Dataset:
    """Half orbits in time order, a profile two files both hold kept once.

    Concatenated files that are already in strict time order are not copied again.
    """
    ds = xr.concat(list(parts), dim="time")
    times = ds["time"].values
    if times.size < 2 or (times[1:] > times[:-1]).all():
        return ds
    order = np.argsort(times, kind="stable")
    sorted_times = times[order]
    keep = np.r_[True, sorted_times[1:] != sorted_times[:-1]]
    return ds.isel(time=order[keep])


def in_window(ds: xr.Dataset, start, end) -> xr.Dataset:
    """The profiles of ``ds`` in ``[start, end)`` (``ds`` itself when all are)."""
    t = ds["time"].values
    keep = (t >= np.datetime64(start, "ns")) & (t < np.datetime64(end, "ns"))
    return ds if keep.all() else ds.isel(time=np.flatnonzero(keep))


class CalipsoL2Provider(PointObservationProvider):
    """A UTC day of CALIOP Vertical Feature Mask profiles."""

    name = "calipso_l2_vfm"
    append_dim = "time"
    store_prefix = "bkr/polar/calipso_l2_vfm.icechunk"
    partition_freq = "D"
    clevel = 3
    #: Profiles per chunk (5515 flags each, so a VFM chunk is 45 MB).
    chunk_rows = 4096
    short_name = "CAL_LID_L2_VFM-Standard-V4-51"
    version = "V4-51"
    doi = "10.5067/CALIOP/CALIPSO/CAL_LID_L2_VFM-Standard-V4-51"
    start = "2006-06-12"
    reader = staticmethod(read_vfm)

    def list_files(self, day: pd.Timestamp) -> list[dict[str, Any]]:
        """CMR entries of the half orbits that may hold the day's profiles."""
        return list(
            granules(self.short_name, self.version, day - LOOKBACK, day + pd.Timedelta(1, "D"))
        )

    def download(self, url: str, directory: pathlib.Path) -> pathlib.Path:
        """Fetch one file by byte range with the Earthdata login."""
        return download_file(url, directory, self.config)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the half orbits touching the day; ``[]`` when none are listed."""
        day = naive_utc(it).normalize()
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        links = [data_link(e) for e in self.list_files(day)]
        with ThreadPoolExecutor(max(1, min(DOWNLOADS, len(links)))) as pool:
            return [str(p) for p in pool.map(lambda u: self.download(u, directory), links)]

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The day's profiles, clipped to the day."""
        start, end = self.partition_bounds(it)
        parts = (in_window(self.reader(pathlib.Path(p)), start, end) for p in input_files)
        ds = combine(list(parts))
        ds.attrs.update(ATTRS, doi=self.doi, title=self.short_name)
        return ds.chunk({"time": min(self.chunk_rows, max(1, ds.sizes["time"]))})


class CalipsoClayProvider(CalipsoL2Provider):
    """A UTC day of CALIOP 5 km cloud layers."""

    name = "calipso_l2_05kmclay"
    store_prefix = "bkr/polar/calipso_l2_05kmclay.icechunk"
    short_name = "CAL_LID_L2_05kmCLay-Standard-V4-51"
    doi = "10.5067/CALIOP/CALIPSO/CAL_LID_L2_05kmCLay-Standard-V4-51"
    reader = staticmethod(read_clay)
    chunk_rows = 20_000


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest the days ``--start`` to ``--end`` (inclusive) of ``--product`` (vfm or clay)."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--product", choices=("vfm", "clay"), default="vfm")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = CalipsoL2Provider() if args.product == "vfm" else CalipsoClayProvider()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

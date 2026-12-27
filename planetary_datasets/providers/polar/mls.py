"""Aura MLS relative humidity (over ice) and water vapour profiles, from GES DISC.

The Microwave Limb Sounder on Aura (2004-08 on) retrieves vertical profiles of humidity from
118 and 190 GHz limb radiances, 3496 a day, 55 pressure levels from 1000 to 1e-5 hPa
(useful range 316 to 0.02 hPa for relative humidity over ice). Three stores::

    bkr/polar/aura_mls_l2_rhi.icechunk       ML2RHI v006, profiles, UTC-day partitions
    bkr/polar/aura_mls_l2_h2o.icechunk       ML2H2O v006, profiles, UTC-day partitions
    bkr/polar/aura_mls_l3_zm_rhi.icechunk    ML3DZRHI v005, daily zonal means, year partitions

The Level 2 stores are flat profile tables: ``time`` (UTC, one entry per profile, ascending)
with ``latitude``, ``longitude``, ``solar_zenith_angle``, ``local_solar_time``,
``line_of_sight_angle``, ``orbit_geodetic_angle`` and ``chunk_number``; per species
(``rhi`` in %, ``h2o`` as a volume mixing ratio) the retrieved ``<species>`` and
``<species>_precision`` on ``pressure`` (55), and ``<species>_quality``,
``<species>_convergence`` and ``<species>_status`` per profile. The RHI store also holds the
single-level upper-tropospheric ``utrhi`` the same way (its level is in the ``pressure`` attribute).
Fill (-999.99) is NaN. MLS screening applies as the product's quality document says: use
profiles whose ``status`` is even, ``quality`` above the species' threshold and
``convergence`` below it, and levels whose ``precision`` is positive. The a priori swaths are
not stored.

The Level 3 store keeps the four grids of ML3DZRHI (``pressure_zm`` on pressure, ``eql_zm``
on equivalent latitude and ``theta_zm`` on potential temperature, 4 degree bins, and
``vortex`` inside and outside the polar vortices), each with ``value``, ``std_dev``,
``rms_uncertainty``, ``minimum``, ``maximum`` and ``nvalues`` per day.

Copied, not referenced: a Level 2 day is 3 MB and the Level 3 files hold a year in one
irregular chunk, so a reference store would hold nothing smaller or any easier to read.
Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Licence: NASA EOSDIS open data (https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance).
GES DISC asks that MLS data are cited: Lambert, A., et al., MLS/Aura Level 2 Relative Humidity
With Respect To Ice V006 (doi:10.5067/Aura/MLS/DATA/2519), Water Vapor Mixing Ratio V006
(doi:10.5067/Aura/MLS/DATA/2508); Level 3 Daily Binned RHI V005 (doi:10.5067/AURA/MLS/DATA/3578).

Source: https://mls.jpl.nasa.gov, https://disc.gsfc.nasa.gov/datasets?project=MLS
"""

from __future__ import annotations

import argparse
import pathlib
from typing import Any, List, Sequence

import h5py
import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.earthdata import EarthdataHttpStore, download_object, granules
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
)

HOST = "https://data.gesdisc.earthdata.nasa.gov/data"
FILL = -999.99
LICENSE = (
    "NASA EOSDIS open data: data use and citation guidance at "
    "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
    "(CMR: FreeAndOpenData); cite the MLS product DOI; reading needs an Earthdata login to "
    "download from GES DISC, the store itself is open"
)
#: Geolocation fields kept, by their name in the file.
GEOLOCATION = {
    "Latitude": "latitude",
    "Longitude": "longitude",
    "SolarZenithAngle": "solar_zenith_angle",
    "LocalSolarTime": "local_solar_time",
    "LineOfSightAngle": "line_of_sight_angle",
    "OrbitGeodeticAngle": "orbit_geodetic_angle",
    "ChunkNumber": "chunk_number",
}
#: Per-profile diagnostics, by their name in the file.
DIAGNOSTICS = {"Quality": "quality", "Convergence": "convergence", "Status": "status"}
#: Leap seconds since 1993-01-01, as the UTC dates they took effect.
LEAP_DATES = (
    "1993-07-01",
    "1994-07-01",
    "1996-01-01",
    "1997-07-01",
    "1999-01-01",
    "2006-01-01",
    "2009-01-01",
    "2012-07-01",
    "2015-07-01",
    "2017-01-01",
)
TAI93 = np.datetime64("1993-01-01T00:00:00", "ns")


def tai93_to_utc(seconds: np.ndarray) -> np.ndarray:
    """UTC ``datetime64[ns]`` from seconds since 1993-01-01 counted with every leap second."""
    seconds = np.asarray(seconds, dtype="float64")
    leaps = (np.array(LEAP_DATES, "datetime64[s]") - TAI93.astype("datetime64[s]")).astype(
        "int64"
    ) + np.arange(1, len(LEAP_DATES) + 1)
    counted = np.searchsorted(leaps, seconds, side="right")
    return TAI93 + np.round((seconds - counted) * 1e9).astype("int64").astype("timedelta64[ns]")


def clean(values: np.ndarray) -> np.ndarray:
    """Floats with the fill value as NaN; other types as they are."""
    if values.dtype.kind != "f":
        return values
    return np.where(np.isclose(values, FILL, atol=0.01), np.nan, values).astype(values.dtype)


def read_swaths(path: pathlib.Path, swaths: dict[str, str]) -> xr.Dataset:
    """Level 2 profiles of ``swaths`` (file name to variable prefix) as a ``time`` table.

    Args:
        path: An ML2 ``.he5`` file.
        swaths: Swath name in the file and the name its fields take here.
    """
    data: dict[str, Any] = {}
    coords: dict[str, Any] = {}
    levels: dict[str, float] = {}
    with h5py.File(path, "r") as f:
        for number, (swath, prefix) in enumerate(swaths.items()):
            group = f[f"HDFEOS/SWATHS/{swath}"]
            geo, fields = group["Geolocation Fields"], group["Data Fields"]
            if number == 0:
                coords["time"] = tai93_to_utc(geo["Time"][:])
                for name, new in GEOLOCATION.items():
                    data[new] = ("time", clean(geo[name][:]))
            pressure = geo["Pressure"][:]
            value, precision = clean(fields["L2gpValue"][:]), clean(fields["L2gpPrecision"][:])
            if pressure.size > 1:
                coords["pressure"] = pressure
                data[prefix] = (("time", "pressure"), value)
                data[f"{prefix}_precision"] = (("time", "pressure"), precision)
            else:
                levels[prefix] = float(pressure[0])
                data[prefix] = ("time", value[:, 0])
                data[f"{prefix}_precision"] = ("time", precision[:, 0])
            for name, new in DIAGNOSTICS.items():
                data[f"{prefix}_{new}"] = ("time", clean(fields[name][:]))
    ds = xr.Dataset(data, coords=coords)
    for prefix, level in levels.items():
        ds[prefix].attrs["pressure_hpa"] = level
    return ds


def download(url: str, directory: pathlib.Path, config=None) -> pathlib.Path:
    """Fetch one GES DISC file by byte range with the Earthdata login."""
    return download_object(EarthdataHttpStore(HOST, config), url[len(HOST) + 1 :], directory)


def data_link(entry: dict[str, Any]) -> str:
    """The file's GES DISC HTTPS link from its CMR entry."""
    for link in entry.get("links", []):
        href = link.get("href", "")
        if href.startswith(HOST + "/") and href.endswith((".he5", ".nc")):
            return href
    raise ValueError(f"{entry.get('title')}: no GES DISC data link")


class MlsProvider(PointObservationProvider):
    """Shared download of one CMR collection's files for a partition."""

    append_dim = "time"
    clevel = 3
    short_name: str
    version: str
    doi: str
    source: str

    def list_files(self, start: pd.Timestamp, end: pd.Timestamp) -> list[dict[str, Any]]:
        """CMR entries of the files starting in ``[start, end)``.

        GES DISC lists each ML2 day file from exactly 00:00:00.000Z (checked against CMR for
        both ML2 products and ML3DZRHI), so no granule starts just before the window.
        """
        return list(granules(self.short_name, self.version, start, end))

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the partition's file(s); ``[]`` when GES DISC lists none."""
        start, end = self.partition_bounds(it)
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        return [
            str(download(data_link(e), directory, self.config)) for e in self.list_files(start, end)
        ]

    def attrs(self) -> dict[str, str]:
        """Global attributes of the store."""
        return {
            "title": self.short_name,
            "source": self.source,
            "source_url": "https://mls.jpl.nasa.gov",
            "doi": self.doi,
            "license": LICENSE,
        }


class MlsL2Provider(MlsProvider):
    """A UTC day of an MLS Level 2 species."""

    partition_freq = "D"
    start = "2004-08-02"
    version = "006"
    #: Swath names in the file and the prefix their fields take.
    swaths: dict[str, str]

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The day's profiles, clipped to the day."""
        start, end = self.partition_bounds(it)
        ds = read_swaths(pathlib.Path(input_files[0]), self.swaths)
        t = ds["time"].values
        keep = (t >= np.datetime64(start, "ns")) & (t < np.datetime64(end, "ns"))
        ds = ds if keep.all() else ds.isel(time=np.flatnonzero(keep))
        ds = ds.isel(time=np.argsort(ds["time"].values, kind="stable"))
        ds.attrs.update(self.attrs())
        return ds.chunk({"time": max(1, ds.sizes["time"])})


class MlsL2RhiProvider(MlsL2Provider):
    """ML2RHI: relative humidity with respect to ice."""

    name = "aura_mls_l2_rhi"
    store_prefix = "bkr/polar/aura_mls_l2_rhi.icechunk"
    short_name = "ML2RHI"
    doi = "10.5067/Aura/MLS/DATA/2519"
    source = "NASA Aura MLS ML2RHI v006, GES DISC"
    swaths = {"RHI": "rhi", "UTRHI": "utrhi"}


class MlsL2H2oProvider(MlsL2Provider):
    """ML2H2O: water vapour mixing ratio."""

    name = "aura_mls_l2_h2o"
    store_prefix = "bkr/polar/aura_mls_l2_h2o.icechunk"
    short_name = "ML2H2O"
    doi = "10.5067/Aura/MLS/DATA/2508"
    source = "NASA Aura MLS ML2H2O v006, GES DISC"
    swaths = {"H2O": "h2o"}


#: Grids of ML3DZRHI: group in the file, variable prefix, vertical coordinate name.
L3_GRIDS = {
    "RHI PressureZM": ("pressure_zm", "pressure"),
    "RHI EqLZM": ("eql_zm", "eql_level"),
    "RHI ThetaZM": ("theta_zm", "theta_zm_level"),
    "RHI VortexAvg": ("vortex", "theta_vortex_level"),
}
L3_FIELDS = ("value", "std_dev", "rms_uncertainty", "minimum", "maximum", "nvalues")


def read_l3(path: pathlib.Path) -> xr.Dataset:
    """A year of ML3DZRHI as one dataset on ``time``, each grid on its own level and latitude.

    ``nv`` is the two-sided bounds axis; ``vortex_region`` (``vtx`` values) is the
    vortex-averaged grid's third axis.
    """
    parts = []
    for group, (prefix, level) in L3_GRIDS.items():
        ds = xr.open_dataset(path, group=group, engine="h5netcdf", decode_timedelta=False)
        ds = ds.rename({"lev": level, "lat": f"{prefix}_lat"})
        if "aux" in ds.dims:
            ds = ds.rename({"aux": "vortex_region"})
        names = {f: f"{prefix}_{f}" for f in L3_FIELDS}
        names["lat_bnds"] = f"{prefix}_lat_bnds"
        for extra in ("vtx", "vortex_edge"):
            if extra in ds:
                names[extra] = f"{prefix}_{extra}"
        keep = ds[list(names)].rename(names)
        for name in keep.data_vars:
            if "time" in keep[name].dims:
                keep[name] = keep[name].transpose("time", ...)
        parts.append(keep.drop_vars(["time_bnds"], errors="ignore"))
        if group == next(iter(L3_GRIDS)):
            parts.append(ds[["time_bnds"]])
    return xr.merge(parts, compat="override", join="exact").assign_attrs({})


class MlsL3ZmRhiProvider(MlsProvider):
    """A year of ML3DZRHI daily zonal means."""

    name = "aura_mls_l3_zm_rhi"
    store_prefix = "bkr/polar/aura_mls_l3_zm_rhi.icechunk"
    partition_freq = "YS"
    short_name = "ML3DZRHI"
    version = "005"
    doi = "10.5067/AURA/MLS/DATA/3578"
    source = "NASA Aura MLS ML3DZRHI v005, GES DISC"
    start = "2004-01-01"

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The year's days (2004 starts in August)."""
        ds = read_l3(pathlib.Path(input_files[0]))
        ds.attrs = {}
        ds.attrs.update(self.attrs())
        return ds.chunk({"time": max(1, ds.sizes["time"])})


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest ``--product`` (rhi, h2o or l3) from ``--start`` to ``--end`` (days; years for l3)."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--product", choices=("rhi", "h2o", "l3"), default="rhi")
    parser.add_argument("--start", required=True, help="first day (first year for --product l3)")
    parser.add_argument("--end", required=True, help="last day (last year for --product l3)")
    args = parser.parse_args(argv)
    provider = {"rhi": MlsL2RhiProvider, "h2o": MlsL2H2oProvider, "l3": MlsL3ZmRhiProvider}[
        args.product
    ]()
    freq = "YS" if args.product == "l3" else "D"
    start = pd.Timestamp(args.start)
    if args.product == "l3":
        start = start.normalize().replace(month=1, day=1)
    for day in pd.date_range(start, args.end, freq=freq):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

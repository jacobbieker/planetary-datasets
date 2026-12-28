"""OMPS Limb Profiler Level 2 aerosol extinction profiles (Suomi NPP v2.5, NOAA-21 v1.5), GES DISC.

The Limb Profiler on Suomi NPP (2012-02 on) and NOAA-21 (2022-11 on) measures scattered sunlight
at the limb through three slits and retrieves aerosol extinction on 41 altitudes (0.5 to 40.5 km)
at six wavelengths (510 to 997 nm), about 2300 events and 6900 profiles a day. Two stores, one UTC day
per partition::

    bkr/obs/omps_lp_npp.icechunk    OMPS_NPP_LP_L2_AER_DAILY v2.5
    bkr/obs/omps_lp_n21.icechunk    OMPS_N21_LP_L2_AER_DAILY v1.5

Each is a flat profile table: ``time`` (UTC, ascending; the product gives whole seconds) with
``slit`` (0 to 2, the cross-track position), ``event_number``, ``orbit_number``, ``latitude``,
``longitude``, ``solar_zenith_angle``, ``single_scattering_angle``, ``retrieval_flag`` (0 is a
successful retrieval) and ``swath_quality_flags`` (satellite attitude and sun/moon/SAA bits),
the enhanced-aerosol, cloud and polar-stratospheric-cloud heights and the tropopause altitude
(km); on ``altitude`` (km) the ancillary ``pressure`` (hPa) and ``temperature`` (K); and on
``wavelength`` (nm) by ``altitude`` the cloud-cleared, filtered ``extinction`` (1/km) with its
``extinction_error`` and the ``stratospheric_aerosol_column`` per wavelength. Fill (-999) is NaN.
The non-filtered fields, residuals, extinction ratios and the radiance-ratio diagnostics are
not stored.

Copied, not referenced: a day is one 40 to 110 MB HDF5 file whose arrays are one chunk each.
Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Licence: NASA EOSDIS open data (the files point to
https://science.nasa.gov/earth-science/earth-science-data/data-information-policy/). Cite: Taha,
G., Loughman, R., Zhu, T., Thomason, L., Kar, J., Rieger, L., and Bourassa, A.: OMPS LP Version
2.0 multi-wavelength aerosol extinction coefficient retrieval algorithm, Atmos. Meas. Tech., 14,
1015-1036, 2021; NPP v2.5 doi:10.5067/6X1B487WO4W1, NOAA-21 v1.5 doi:10.5067/KW76TNLB4HJ2.

Source: https://disc.gsfc.nasa.gov/datasets/OMPS_NPP_LP_L2_AER_DAILY_2.5/summary
"""

from __future__ import annotations

import argparse
import pathlib
from typing import List, Sequence

import h5py
import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.earthdata import granules
from planetary_datasets.providers.observations._points import PointObservationProvider
from planetary_datasets.providers.polar.mls import HOST, download

FILL = -999.0
LICENSE = (
    "NASA EOSDIS open data: data use and citation guidance at "
    "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
    "and https://science.nasa.gov/earth-science/earth-science-data/data-information-policy/ "
    "(CMR: FreeAndOpenData); cite the product DOI and Taha et al. 2021, AMT 14, 1015-1036"
)
#: (event, slit) fields kept: group/name in the file and name here.
SLIT_FIELDS = {
    "GeolocationFields/Latitude": "latitude",
    "GeolocationFields/Longitude": "longitude",
    "GeolocationFields/SolarZenithAngle": "solar_zenith_angle",
    "GeolocationFields/SingleScatteringAngle": "single_scattering_angle",
    "GeolocationFields/RetrievalFlag": "retrieval_flag",
    "GeolocationFields/EnhancedAerosolHeight": "enhanced_aerosol_height",
    "GeolocationFields/CloudHeight": "cloud_height",
    "GeolocationFields/PSCHeight": "psc_height",
    "AncillaryData/TropopauseAltitude": "tropopause_altitude",
}
#: (event, slit, altitude) fields kept.
LEVEL_FIELDS = {
    "AncillaryData/Pressure": "pressure",
    "AncillaryData/Temperature": "temperature",
}
#: (event, slit, wavelength, altitude) fields kept.
EXTINCTION_FIELDS = {
    "ProfileFields/RetrievedExtCoeff": "extinction",
    "ProfileFields/ExtCoeffError": "extinction_error",
}
#: Per-event fields repeated for each slit.
EVENT_FIELDS = {
    "GeolocationFields/EventNumber": "event_number",
    "GeolocationFields/OrbitNumber": "orbit_number",
    "GeolocationFields/SwathLevelQualityFlags": "swath_quality_flags",
}


def clean(values: np.ndarray) -> np.ndarray:
    """Floats with the fill value as NaN; other types as they are."""
    if values.dtype.kind != "f":
        return values
    return np.where(values == FILL, np.nan, values).astype("float32", copy=False)


def read_day(path: pathlib.Path) -> xr.Dataset:
    """A day file as a ``time`` table of profiles, events by slits, ascending in time."""
    with h5py.File(path, "r") as f:
        events = f["GeolocationFields/SecondsInDay"].shape[0]
        slits = f["DimCrossTrack"].shape[0]
        day = pd.Timestamp(str(int(f["GeolocationFields/Date"][()])))
        seconds = f["GeolocationFields/SecondsInDay"][:].astype("int64")
        time = np.repeat(
            day.to_datetime64().astype("datetime64[ns]") + seconds.astype("timedelta64[s]"), slits
        )
        data = {"slit": ("time", np.tile(np.arange(slits, dtype="int8"), events))}
        for name, new in EVENT_FIELDS.items():
            data[new] = ("time", np.repeat(f[name][:], slits))
        for name, new in SLIT_FIELDS.items():
            data[new] = ("time", clean(f[name][:]).reshape(-1))
        for name, new in LEVEL_FIELDS.items():
            data[new] = (("time", "altitude"), clean(f[name][:]).reshape(events * slits, -1))
        for name, new in EXTINCTION_FIELDS.items():
            values = clean(f[name][:])
            data[new] = (("time", "wavelength", "altitude"), values.reshape(events * slits, *values.shape[2:]))
        column = clean(f["ProfileFields/TotalColumnStratosphericAerosol"][:])
        data["stratospheric_aerosol_column"] = (
            ("time", "wavelength"),
            column.reshape(events * slits, -1),
        )
        coords = {
            "time": time,
            "altitude": f["ProfileFields/Altitude"][:].astype("float32"),
            "wavelength": f["ProfileFields/Wavelength"][:].astype("float32"),
        }
    ds = xr.Dataset(data, coords=coords)
    return ds.isel(time=np.argsort(ds["time"].values, kind="stable"))


class OmpsLpProvider(PointObservationProvider):
    """A UTC day of OMPS-LP L2 aerosol profiles of one satellite."""

    append_dim = "time"
    partition_freq = "D"
    clevel = 3
    short_name: str
    version: str
    doi: str
    title: str

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the day's file; ``[]`` when GES DISC lists none."""
        start, end = self.partition_bounds(it)
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        out = []
        for entry in granules(self.short_name, self.version, start, end):
            link = next(
                (
                    link["href"]
                    for link in entry.get("links", [])
                    if link.get("href", "").startswith(HOST + "/") and link["href"].endswith(".h5")
                ),
                None,
            )
            if link is None:
                raise ValueError(f"{entry.get('title')}: no GES DISC data link")
            out.append(str(download(link, directory, self.config)))
        return out

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The day's profiles, clipped to the day."""
        start, end = self.partition_bounds(it)
        ds = read_day(pathlib.Path(input_files[0]))
        t = ds["time"].values
        keep = (t >= np.datetime64(start, "ns")) & (t < np.datetime64(end, "ns"))
        ds = ds if keep.all() else ds.isel(time=np.flatnonzero(keep))
        ds.attrs.update(
            {
                "title": self.title,
                "source": f"NASA OMPS Limb Profiler {self.short_name} v{self.version}, GES DISC",
                "source_url": f"https://disc.gsfc.nasa.gov/datasets/{self.short_name}_{self.version}/summary",
                "doi": self.doi,
                "license": LICENSE,
            }
        )
        return ds.chunk({"time": max(1, ds.sizes["time"])})


class OmpsLpNppProvider(OmpsLpProvider):
    """Suomi NPP OMPS-LP aerosol extinction, v2.5."""

    name = "omps_lp_npp"
    store_prefix = "bkr/obs/omps_lp_npp.icechunk"
    start = "2012-02-07"
    short_name = "OMPS_NPP_LP_L2_AER_DAILY"
    version = "2.5"
    doi = "10.5067/6X1B487WO4W1"
    title = "Suomi-NPP OMPS Limb Profiler aerosol extinction, L2 daily v2.5"


class OmpsLpN21Provider(OmpsLpProvider):
    """NOAA-21 OMPS-LP aerosol extinction, v1.5."""

    name = "omps_lp_n21"
    store_prefix = "bkr/obs/omps_lp_n21.icechunk"
    start = "2022-11-10"
    short_name = "OMPS_N21_LP_L2_AER_DAILY"
    version = "1.5"
    doi = "10.5067/KW76TNLB4HJ2"
    title = "NOAA-21 OMPS Limb Profiler aerosol extinction, L2 daily v1.5"


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest ``--satellite`` (npp or n21) days from ``--start`` to ``--end``."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--satellite", choices=("npp", "n21"), default="npp")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = {"npp": OmpsLpNppProvider, "n21": OmpsLpN21Provider}[args.satellite]()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

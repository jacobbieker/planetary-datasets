"""CYGNSS Level 2 ocean surface wind and mean square slope (v3.2) from PO.DAAC.

The eight CYGNSS microsatellites (2018-08 on, 38 S to 38 N) measure GPS signals reflected off the
ocean with a Delay Doppler Mapping Instrument. Their winds see through rain, which scatterometers
and radiometers do not. One store, a flat table of specular-point samples at 1 Hz per
receiver channel, about 1.2 million a day, UTC-day partitions::

    bkr/obs/cygnss_l2.icechunk    CYGNSS_L2_V3.2 (10.5067/CYGNS-L2X32)

``time`` is UTC, ascending, with ``latitude`` and ``longitude`` (degrees east, -180 to 180) of the
specular point, ``spacecraft_latitude``, ``spacecraft_longitude`` and ``spacecraft_altitude``,
``spacecraft`` (1-8), ``prn_code`` and ``antenna``; the fully-developed-seas minimum-variance
``wind_speed`` with its ``wind_speed_uncertainty`` and ``wind_speed_bias``, the
``fds_nbrcs_wind_speed`` and ``fds_les_wind_speed`` retrievals it blends, the young-seas
limited-fetch ``yslf_wind_speed`` and its uncertainty, ``mean_square_slope`` and its
uncertainty, ``significant_wave_height``, the geometry (``incidence_angle``, ``azimuth_angle``)
and observables (``nbrcs_mean``, ``les_mean``, ``range_corrected_gain``, ``fresnel_coefficient``),
and the flag words ``sample_flags``, ``fds_sample_flags``, ``yslf_sample_flags`` and
``mss_sample_flags``. Fill is NaN for floats and -9999 for the flag words. The per-DDM arrays and
L1 sample indices are not stored. Screening: ``fds_sample_flags`` bit 1 is the fatal composite
flag of the fully-developed-seas wind (use samples where it is clear); the flag words'
``flag_meanings`` list the other bits (``sample_flags`` is all spare bits).

Copied, not referenced: a day is one 135 MB NetCDF4 file in two chunks.
Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Licence: NASA EOSDIS open data (https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance),
CC BY 4.0 in the AWS Open Data registry. Cite: CYGNSS (2021). CYGNSS Level 2 Science Data Record
Version 3.2. PO.DAAC, doi:10.5067/CYGNS-L2X32.

Source: https://podaac.jpl.nasa.gov/dataset/CYGNSS_L2_V3.2
"""

from __future__ import annotations

import argparse
import pathlib
from typing import List, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.earthdata import EarthdataHttpStore, granules
from planetary_datasets.providers.observations._points import PointObservationProvider

HOST = "https://archive.podaac.earthdata.nasa.gov"
LICENSE = (
    "NASA EOSDIS open data: data use and citation guidance at "
    "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
    "(CMR: FreeAndOpenData; CC BY 4.0 in the AWS Open Data registry); cite CYGNSS L2 v3.2, "
    "doi:10.5067/CYGNS-L2X32"
)
#: Fields kept: name in the file and name here.
FIELDS = {
    "spacecraft_num": "spacecraft",
    "prn_code": "prn_code",
    "antenna": "antenna",
    "lat": "latitude",
    "lon": "longitude",
    "sc_lat": "spacecraft_latitude",
    "sc_lon": "spacecraft_longitude",
    "sc_alt": "spacecraft_altitude",
    "wind_speed": "wind_speed",
    "wind_speed_uncertainty": "wind_speed_uncertainty",
    "wind_speed_bias": "wind_speed_bias",
    "fds_nbrcs_wind_speed": "fds_nbrcs_wind_speed",
    "fds_les_wind_speed": "fds_les_wind_speed",
    "preliminary_yslf_wind_speed": "yslf_wind_speed",
    "preliminary_yslf_wind_speed_uncertainty": "yslf_wind_speed_uncertainty",
    "mean_square_slope": "mean_square_slope",
    "mean_square_slope_uncertainty": "mean_square_slope_uncertainty",
    "swh": "significant_wave_height",
    "incidence_angle": "incidence_angle",
    "azimuth_angle": "azimuth_angle",
    "nbrcs_mean": "nbrcs_mean",
    "les_mean": "les_mean",
    "range_corr_gain": "range_corrected_gain",
    "fresnel_coeff": "fresnel_coefficient",
    "sample_flags": "sample_flags",
    "fds_sample_flags": "fds_sample_flags",
    "yslf_sample_flags": "yslf_sample_flags",
    "mss_sample_flags": "mss_sample_flags",
}
#: Rows per chunk.
CHUNK = 262144


def sample_times(seconds: np.ndarray, units: str) -> np.ndarray:
    """UTC ``datetime64[ns]`` from ``seconds`` since the epoch in a ``seconds since ...`` unit."""
    epoch = np.datetime64(pd.Timestamp(units.split("since", 1)[1].strip().rstrip("Z")).isoformat(), "ns")
    return epoch + np.round(np.asarray(seconds, "float64") * 1e9).astype("int64").astype("timedelta64[ns]")


def read_day(path: pathlib.Path) -> xr.Dataset:
    """A CYGNSS L2 day file as a ``time`` table, ascending."""
    with xr.open_dataset(path, decode_times=False, mask_and_scale=False) as raw:
        time = sample_times(raw["sample_time"].values, raw["sample_time"].attrs["units"])
        data = {}
        for name, new in FIELDS.items():
            if name not in raw:
                continue
            values = raw[name].values
            fill = raw[name].attrs.get("_FillValue")
            if values.dtype.kind == "f" and fill is not None:
                values = np.where(values == fill, np.nan, values).astype(values.dtype)
            if new == "longitude" or new == "spacecraft_longitude":
                values = ((values + 180.0) % 360.0 - 180.0).astype("float32")
            data[new] = ("time", values)
        attrs = {"l2_algorithm_version": str(raw.attrs.get("l2_algorithm_version", ""))}
    ds = xr.Dataset(data, coords={"time": time})
    ds = ds.isel(time=np.argsort(ds["time"].values, kind="stable"))
    ds.attrs.update(attrs)
    return ds


class CygnssL2Provider(PointObservationProvider):
    """A UTC day of CYGNSS L2 science data record samples."""

    name = "cygnss_l2"
    store_prefix = "bkr/obs/cygnss_l2.icechunk"
    append_dim = "time"
    partition_freq = "D"
    clevel = 3
    start = "2018-08-01"
    short_name = "CYGNSS_L2_V3.2"
    version = "3.2"
    doi = "10.5067/CYGNS-L2X32"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the day's file; ``[]`` when PO.DAAC lists none."""
        start, end = self.partition_bounds(it)
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        found = []
        for entry in granules(self.short_name, self.version, start, end):
            link = next(
                (
                    link["href"]
                    for link in entry.get("links", [])
                    if link.get("href", "").startswith(f"{HOST}/")
                    and "-protected/" in link["href"]
                    and link["href"].endswith(".nc")
                ),
                None,
            )
            if link is None:
                raise ValueError(f"{entry.get('title')}: no PO.DAAC data link")
            found.append(link)
        out = []
        store = EarthdataHttpStore(HOST, self.config)
        for link in found:
            key = link[len(HOST) + 1 :]
            dest = directory / key.rsplit("/", 1)[1]
            size = store.head(key)["size"]
            with open(dest, "wb") as handle:
                for offset in range(0, size, 64 << 20):
                    handle.write(
                        store.get_range(key, start=offset, end=min(size, offset + (64 << 20)))
                    )
            out.append(str(dest))
        return out

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The day's samples, clipped to the day."""
        start, end = self.partition_bounds(it)
        ds = xr.concat(
            [read_day(pathlib.Path(p)) for p in input_files], dim="time", data_vars="minimal"
        )
        ds = ds.isel(time=np.argsort(ds["time"].values, kind="stable"))
        t = ds["time"].values
        keep = (t >= np.datetime64(start, "ns")) & (t < np.datetime64(end, "ns"))
        ds = ds if keep.all() else ds.isel(time=np.flatnonzero(keep))
        ds.attrs.update(
            {
                "title": "CYGNSS Level 2 Science Data Record Version 3.2",
                "source": "NASA CYGNSS CYGNSS_L2_V3.2, PO.DAAC",
                "source_url": "https://podaac.jpl.nasa.gov/dataset/CYGNSS_L2_V3.2",
                "doi": self.doi,
                "license": LICENSE,
            }
        )
        return ds.chunk({"time": min(CHUNK, max(1, ds.sizes["time"]))})


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest CYGNSS L2 days from ``--start`` to ``--end``."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = CygnssL2Provider()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()

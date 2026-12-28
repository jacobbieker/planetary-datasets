"""USGS/LBNL/ACP United States Wind Turbine Database (USWTDB), dated snapshots.

One row per turbine along a ragged ``time`` dimension whose value is the release date of
the snapshot the row came from, in ``bkr/obs/energy/uswtdb.icechunk``. Releases are appended,
never rewritten, so installed capacity at any past date can be rebuilt by choosing the
snapshot (or filtering ``p_year``). Hub height (``t_hh``), rotor diameter (``t_rd``) and
rated capacity (``t_cap``) are what a power-curve model needs.

Source: ``https://energy.usgs.gov/uswtdb/assets/data/uswtdbCSV.zip`` (DOI
10.5066/F7TX3DN0). Only the newest release is served there; the release date is read from
the CSV file name (``uswtdb_V9_1_20260928.csv``), so ``fetch`` returns nothing for any
partition day that is not the current release date.

Licence: USGS data release, no fees and no use constraints in the metadata ("None.
Users are advised to read the dataset's metadata thoroughly"); USGS content is public
domain (https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits),
credit requested.
"""

from __future__ import annotations

import pathlib
import re
import zipfile
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

URL = "https://energy.usgs.gov/uswtdb/assets/data/uswtdbCSV.zip"
USER_AGENT = "planetary-datasets (uswtdb)"
FIRST_RELEASE = "2018-04-19"
LICENSE = (
    "U.S. Geological Survey data release (DOI 10.5066/F7TX3DN0): access constraints "
    "'None. Please see Distribution Info for details.'; use constraints 'None. Users are "
    "advised to read the dataset's metadata thoroughly to understand appropriate use and "
    "data limitations.'; fees 'None'. USGS information is in the public domain "
    "(https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits); "
    "credit requested. No warranty is expressed or implied."
)
CITATION = (
    "Hoen, B.D., Diffendorfer, J.E., Rand, J.T., Kramer, L.A., Garrity, C.P., Hunt, H.E., "
    "United States Wind Turbine Database, U.S. Geological Survey, American Clean Power "
    "Association and Lawrence Berkeley National Laboratory data release, "
    "https://doi.org/10.5066/F7TX3DN0"
)

TEXT = ("faa_ors faa_asn t_state t_county p_name t_manu t_model t_img_src t_img_date").split()
FLOAT = {
    "usgs_pr_id": ("1", "USGS project id"),
    "eia_id": ("1", "EIA plant id"),
    "t_fips": ("1", "county FIPS"),
    "p_year": ("year", "project commissioning year"),
    "p_cap": ("MW", "project nameplate capacity"),
    "t_cap": ("kW", "turbine rated capacity"),
    "t_hh": ("m", "hub height"),
    "t_rd": ("m", "rotor diameter"),
    "t_rsa": ("m2", "rotor swept area"),
    "t_ttlh": ("m", "total height, tip at apex"),
    "t_retro_yr": ("year", "year of retrofit"),
}
INT = {
    "case_id": "USWTDB turbine id",
    "p_tnum": "turbines in project",
    "t_retrofit": "retrofit flag",
    "t_offshore": "offshore flag",
    "t_conf_atr": "attribute confidence 1-3",
    "t_conf_loc": "location confidence 1-3",
}
FILE_RE = re.compile(r"uswtdb_V(\d+)_(\d+)_(\d{8})\.csv$")


def release_of(name: str) -> tuple[pd.Timestamp, str]:
    """Release date and version label (``9.1``) from a CSV file name."""
    match = FILE_RE.search(name)
    if match is None:
        raise ValueError(f"unexpected USWTDB file name {name!r}")
    return pd.Timestamp(match.group(3)), f"{match.group(1)}.{match.group(2)}"


def to_dataset(table: pd.DataFrame, release: pd.Timestamp, version: str) -> xr.Dataset:
    """Turbine table -> dataset on ``time`` (= release date, repeated)."""
    n = len(table)
    data = {}
    for name in TEXT:
        data[name] = ("time", table[name].fillna("").astype(str).to_numpy(object))
    for name in FLOAT:
        data[name] = ("time", table[name].to_numpy("float64"))
    for name in INT:
        data[name] = ("time", table[name].to_numpy("int64"))
    for name in ("xlong", "ylat"):
        data[name] = ("time", table[name].to_numpy("float64"))
    ds = xr.Dataset(data, coords={"time": np.full(n, release.to_datetime64(), "datetime64[ns]")})
    for name, (units, long_name) in FLOAT.items():
        ds[name].attrs = {"units": units, "long_name": long_name}
    ds["xlong"].attrs = {"units": "degrees_east", "long_name": "turbine longitude"}
    ds["ylat"].attrs = {"units": "degrees_north", "long_name": "turbine latitude"}
    for name, long_name in INT.items():
        ds[name].attrs = {"long_name": long_name}
    ds["time"].attrs = {"long_name": "snapshot (release) date"}
    ds.attrs = {
        "title": "United States Wind Turbine Database",
        "source": "USGS, LBNL, ACP: USWTDB",
        "source_url": "https://energy.usgs.gov/uswtdb/",
        "license": LICENSE,
        "citation": CITATION,
        "attribution": "U.S. Geological Survey, Lawrence Berkeley National Laboratory, American Clean Power Association",
        "snapshot_date": str(release.date()),
        "snapshot_version": version,
        "note": "time is the snapshot date, repeated per turbine; releases are appended",
    }
    return widen_string_vars(ds, 128)


class USWTDBProvider(PointObservationProvider):
    """One partition per release date; only the current release can be fetched."""

    name = "uswtdb"
    append_dim = "time"
    store_prefix = "bkr/obs/energy/uswtdb.icechunk"
    partition_freq = "D"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the CSV zip; ``[]`` unless its release date is ``it``'s day."""
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("uswtdb")
        response = requests.get(URL, headers={"User-Agent": USER_AGENT}, timeout=300)
        response.raise_for_status()
        archive = dest_dir / "uswtdbCSV.zip"
        archive.write_bytes(response.content)
        with zipfile.ZipFile(archive) as zf:
            names = [n for n in zf.namelist() if FILE_RE.search(n)]
            if len(names) != 1:
                raise ValueError(f"expected one USWTDB CSV in the zip, got {zf.namelist()}")
            release, _ = release_of(names[0])
            start, end = self.partition_bounds(it)
            if not start <= release < end:
                logger.info(f"current USWTDB release is {release.date()}, not {start.date()}")
                return []
            out = dest_dir / pathlib.Path(names[0]).name
            out.write_bytes(zf.read(names[0]))
        return [str(out)]

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Parse the CSV into the snapshot dataset."""
        path = input_files[0]
        release, version = release_of(path)
        table = pd.read_csv(path, dtype={"faa_ors": str, "faa_asn": str, "t_img_date": str})
        start, end = self.partition_bounds(it)
        return clip_to_window(to_dataset(table, release, version), start, end)

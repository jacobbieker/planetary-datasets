"""USGS/LBNL United States Large-Scale Solar Photovoltaic Database (USPVDB), dated snapshots.

One row per facility (>= 1 MW DC, centroid point) along a ragged ``time`` dimension whose
value is the release date of the snapshot, in ``bkr/obs/energy/uspvdb.icechunk``. All four
releases (v1.0 2023-11-08, v2.0 2024-08-07, v3.0 2025-04-30, v4.0 2026-04-14) are
appended, so capacity at a past date follows from the snapshot and ``p_year``. Capacity
AC/DC, mount type (``p_sys_type``), tracking (``p_axis``), azimuth and tilt are what a
PV power model needs. Array polygons are in the Shapefile/GeoJSON downloads and are not
stored; ``p_area`` carries their area.

Source: ScienceBase items 6671c479d34e84915adb7536 (v4, child of
66707f69d34e89718fa3f82f) and 6442d8a2d34ee8d4ade8e6db (v1-v3 zips), DOI 10.5066/P9IA3TUS; file names are resolved through the ScienceBase API.
Older releases lack ``p_sys_type`` and ``p_comm`` (empty strings). Missing azimuth, tilt
(and the -9999 sentinel) are NaN.

Licence: USGS data release, no fees and no use constraints in the metadata ("None. Users
are advised to read the dataset's metadata thoroughly to understand appropriate use and
data limitations."); USGS content is public domain
(https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits).
"""

from __future__ import annotations

import io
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

ITEMS = ("6671c479d34e84915adb7536", "6442d8a2d34ee8d4ade8e6db")
API = "https://www.sciencebase.gov/catalog/item/{id}?format=json&fields=files"
USER_AGENT = "planetary-datasets (uspvdb)"
FIRST_RELEASE = "2023-11-08"
FILE_RE = re.compile(r"^uspvdb_v(\d+)_(\d+)_(\d{8})\.(csv|zip)$")
LICENSE = (
    "U.S. Geological Survey data release (DOI 10.5066/P9IA3TUS): access constraints "
    "'None. Please see Distribution Info for details.'; use constraints 'None. Users are "
    "advised to read the dataset's metadata thoroughly to understand appropriate use and "
    "data limitations.'; fees 'None'. USGS information is in the public domain "
    "(https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits); "
    "credit requested. No warranty is expressed or implied."
)
CITATION = (
    "Fujita, M.S., Kramer, L.A., Garrity, C.P., Hunt, H.E., Hoen, B.D., Rand, J.T., "
    "Diffendorfer, J.E., United States Large-Scale Solar Photovoltaic Database, U.S. "
    "Geological Survey and Lawrence Berkeley National Laboratory data release, "
    "https://doi.org/10.5066/P9IA3TUS"
)

TEXT = (
    "multi_poly p_state p_county p_name p_pwr_reg p_tech_pri p_tech_sec p_sys_type p_axis "
    "p_battery p_type p_agrivolt p_comm"
).split()
FLOAT = {
    "ylat": ("degrees_north", "facility representative-point latitude"),
    "xlong": ("degrees_east", "facility representative-point longitude"),
    "p_area": ("m2", "array area"),
    "p_year": ("year", "year operation began"),
    "p_azimuth": ("degrees", "array azimuth"),
    "p_tilt": ("degrees", "panel tilt from horizontal"),
    "p_cap_ac": ("MW", "capacity AC"),
    "p_cap_dc": ("MW", "capacity DC"),
    "p_zscore": ("1", "z-score of capacity DC / area"),
    "p_img_date": ("yyyymmdd", "aerial image acquisition date"),
}
INT = {
    "case_id": "USPVDB facility id",
    "eia_id": "EIA-860 plant code",
    "p_dig_conf": "location confidence 1-4",
}


def release_of(name: str) -> tuple[pd.Timestamp, str]:
    """Release date and version (``4.0``) from a file name."""
    match = FILE_RE.match(pathlib.Path(name).name)
    if match is None:
        raise ValueError(f"unexpected USPVDB file name {name!r}")
    return pd.Timestamp(match.group(3)), f"{match.group(1)}.{match.group(2)}"


def list_releases(session=requests) -> dict[pd.Timestamp, tuple[str, str]]:
    """Release date -> (file name, URL) from ScienceBase; a CSV beats a zip of the same day."""
    found: dict[pd.Timestamp, tuple[str, str]] = {}
    for item in ITEMS:
        response = session.get(API.format(id=item), headers={"User-Agent": USER_AGENT}, timeout=60)
        response.raise_for_status()
        for entry in response.json().get("files", []):
            if not FILE_RE.match(entry["name"]):
                continue
            day, _ = release_of(entry["name"])
            if day not in found or entry["name"].endswith(".csv"):
                found[day] = (entry["name"], entry["url"])
    return found


def read_table(path: str) -> pd.DataFrame:
    """Read a release CSV, or the CSV inside a release zip."""
    if str(path).endswith(".zip"):
        with zipfile.ZipFile(path) as zf:
            name = next(n for n in zf.namelist() if n.endswith(".csv") and "Dictionary" not in n)
            return pd.read_csv(io.BytesIO(zf.read(name)))
    return pd.read_csv(path)


def to_dataset(table: pd.DataFrame, release: pd.Timestamp, version: str) -> xr.Dataset:
    """Facility table -> dataset on ``time`` (= release date, repeated)."""
    n = len(table)
    data = {}
    for name in TEXT:
        col = table[name] if name in table else pd.Series("", index=table.index)
        data[name] = ("time", col.fillna("").astype(str).to_numpy(object))
    for name in FLOAT:
        col = pd.to_numeric(table[name], errors="coerce")
        if name in ("p_azimuth", "p_tilt"):
            col = col.where(col >= 0)
        data[name] = ("time", col.to_numpy("float64"))
    for name in INT:
        data[name] = ("time", table[name].to_numpy("int64"))
    ds = xr.Dataset(data, coords={"time": np.full(n, release.to_datetime64(), "datetime64[ns]")})
    for name, (units, long_name) in FLOAT.items():
        ds[name].attrs = {"units": units, "long_name": long_name}
    for name, long_name in INT.items():
        ds[name].attrs = {"long_name": long_name}
    ds["time"].attrs = {"long_name": "snapshot (release) date"}
    ds.attrs = {
        "title": "United States Large-Scale Solar Photovoltaic Database",
        "source": "USGS, LBNL: USPVDB",
        "source_url": "https://energy.usgs.gov/uspvdb/",
        "license": LICENSE,
        "citation": CITATION,
        "attribution": "U.S. Geological Survey, Lawrence Berkeley National Laboratory",
        "snapshot_date": str(release.date()),
        "snapshot_version": version,
        "note": "time is the snapshot date, repeated per facility; releases are appended",
    }
    return widen_string_vars(ds, 128)


class USPVDBProvider(PointObservationProvider):
    """One partition per release date; non-release days fetch nothing."""

    name = "uspvdb"
    append_dim = "time"
    store_prefix = "bkr/obs/energy/uspvdb.icechunk"
    partition_freq = "D"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the release dated ``it``'s day; ``[]`` if there is none."""
        start, end = self.partition_bounds(it)
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("uspvdb")
        for day, (name, url) in list_releases().items():
            if start <= day < end:
                response = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=300)
                response.raise_for_status()
                dest = dest_dir / name
                dest.write_bytes(response.content)
                return [str(dest)]
        logger.info(f"no USPVDB release on {start.date()}")
        return []

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Parse the release into the snapshot dataset."""
        release, version = release_of(input_files[0])
        start, end = self.partition_bounds(it)
        return clip_to_window(to_dataset(read_table(input_files[0]), release, version), start, end)

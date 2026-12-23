"""Sea-ice thickness from merged CryoSat-2, Sentinel-3 and SMOS, AWI CS2SMOS v3.0 (level 4).

Optimal-interpolation thickness on the 12.5 km EASE2 grids (Arctic and Antarctic), from the
anonymous AWI FTP server (``ftp.awi.de``, ``sea_ice/product/cryosat2_smos/v300``). Each
file is a 7-day window that slides daily; the Arctic runs Oct-Apr from 2010-10 and the
Antarctic Apr-Oct. One store per hemisphere; the time coordinate is the centre day (start
of window + 3 days, 00:00 UTC) and the window is ``[time - 3 d, time + 4 d)``. Reprocessed
(``r``) files are taken over operational (``o``) ones for the same window. Closed archive
with an operational tail, backfilled by hand.

Licence: the files and the AWI pages state no licence; the product is openly downloadable
and AWI asks for acknowledgement of the ESA project and citation of Ricker et al. (2017).
"""

from __future__ import annotations

import ftplib
import pathlib
import re
import time
from typing import List

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.base import BaseProvider

HOST = "ftp.awi.de"
ROOT = "/sea_ice/product/cryosat2_smos/v300"
URL = f"ftp://{HOST}{ROOT}"
HALF_WINDOW = pd.Timedelta(days=3)
KEEP = (
    "sea_ice_thickness",
    "sea_ice_thickness_uncertainty",
    "sea_ice_concentration",
    "status_flag",
    "quality_flag",
)
FILE_RE = re.compile(r"_(\d{8})_(\d{8})_([ro])_v300_01_l4sit\.nc$")
CITATION = (
    "Ricker, R., Hendricks, S., Kaleschke, L., Tian-Kunze, X., King, J., and Haas, C.: A "
    "weekly Arctic sea-ice thickness data record from merged CryoSat-2 and SMOS satellite "
    "data, The Cryosphere, 11, 1607-1623, https://doi.org/10.5194/tc-11-1607-2017, 2017. "
    "Data: Alfred-Wegener-Institut (AWI) CS2SMOS v3.0 (S. Hendricks, X. Tian-Kunze, "
    "L. Kaleschke, R. Ricker), project 'CS2SMOS PDS: SMOS & CryoSat-2 Sea Ice Data Product "
    "Processing and Dissemination Service' (ESA), https://spaces.awi.de/confluence/x/DwVmEQ."
)
LICENSE = (
    "No licence stated by AWI; openly downloadable from the AWI FTP; use approved by the bkr "
    "maintainer on 2026-12-22. AWI requests acknowledgement of the ESA CS2SMOS PDS project "
    "and citation of Ricker et al. (2017)."
)

TIME_ORDER = "time is not stored in order (windows are backfilled out of order); use ds.sortby('time')"


class AwiCs2SmosProvider(BaseProvider):
    """Daily-sliding weekly CS2SMOS v3.0 sea-ice thickness, one hemisphere."""

    name = "awi-cs2smos-sit-nh"
    append_dim = "time"
    store_prefix = "bkr/obs/awi_cs2smos_sit_nh.icechunk"
    hemisphere = "nh"
    alignment_coords = ("lat", "lon", "xc", "yc")

    def __init__(self, config=None):
        """Build a provider with an empty per-month file-name cache."""
        super().__init__(config)
        self._months: dict[tuple[int, int], dict[str, str]] = {}

    def _connect(self) -> ftplib.FTP:
        ftp = ftplib.FTP(HOST, timeout=120)
        ftp.login()
        return ftp

    def _month_files(self, year: int, month: int) -> dict[str, str]:
        """Map window start ``YYYYMMDD`` to file name for one month directory."""
        key = (year, month)
        if key not in self._months:
            names: dict[str, str] = {}
            for attempt in range(4):
                try:
                    ftp = self._connect()
                    try:
                        listing = ftp.nlst(f"{ROOT}/{self.hemisphere}/{year}/{month:02d}")
                    except ftplib.error_perm:
                        listing = []
                    ftp.quit()
                    break
                except (OSError, ftplib.Error):
                    if attempt == 3:
                        raise
                    time.sleep(5 * (attempt + 1))
            for entry in listing:
                name = entry.rsplit("/", 1)[-1]
                m = FILE_RE.search(name)
                if m and (m.group(1) not in names or m.group(3) == "r"):
                    names[m.group(1)] = name
            self._months[key] = names
        return self._months[key]

    def _find(self, it: pd.Timestamp) -> tuple[str, str] | None:
        """The file of the window centred on ``it``; the directory is the centre's month."""
        it = pd.Timestamp(it)
        start = it - HALF_WINDOW
        for month in (it, start):
            name = self._month_files(month.year, month.month).get(f"{start:%Y%m%d}")
            if name is not None:
                return f"{ROOT}/{self.hemisphere}/{month.year}/{month.month:02d}/{name}", name
        return None

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the window centred on ``it``; empty when the archive has none."""
        found = self._find(it)
        if found is None:
            return []
        remote, name = found
        dest = pathlib.Path(temp_dir) / name
        for attempt in range(4):
            try:
                ftp = self._connect()
                with open(dest, "wb") as fh:
                    ftp.retrbinary(f"RETR {remote}", fh.write)
                ftp.quit()
                return [str(dest)]
            except (OSError, ftplib.Error):
                if attempt == 3:
                    raise
                time.sleep(5 * (attempt + 1))
        return []

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Open the window's file on its EASE2 grid, timed at the centre day."""
        (path,) = input_files
        with xr.open_dataset(path, decode_times=False) as raw:
            ds = raw[[v for v in KEEP if v in raw]].load()
            ds = ds.drop_vars("time", errors="ignore")
            ds = ds.assign_coords(
                lat=raw["lat"].load().astype("float32"),
                lon=raw["lon"].load().astype("float32"),
            )
            crs = dict(raw["Lambert_Azimuthal_Equal_Area"].attrs)
            src_attrs = dict(raw.attrs)
        for v in ("sea_ice_thickness", "sea_ice_thickness_uncertainty", "sea_ice_concentration"):
            ds[v] = ds[v].astype("float32")
        for v in ("status_flag", "quality_flag"):
            ds[v] = ds[v].astype("int8")
        for v in ds.data_vars:
            ds[v].attrs.pop("grid_mapping", None)
        ds = ds.assign_coords(time=[np.datetime64(pd.Timestamp(it).to_datetime64(), "ns")])
        ds = ds.transpose("time", "yc", "xc")
        ds.attrs = {
            "title": (
                f"AWI CS2SMOS v3.0 sea ice thickness, {'Arctic' if self.hemisphere == 'nh' else 'Antarctic'},"
                " 12.5 km EASE2"
            ),
            "source": "AWI CS2SMOS v3.0 (CryoSat-2, Sentinel-3A/B, SMOS) via ftp.awi.de",
            "source_url": f"{URL}/{self.hemisphere}/",
            "license": LICENSE,
            "attribution": CITATION,
            "references": src_attrs.get("references", ""),
            "snapshot_date": f"{pd.Timestamp.utcnow():%Y-%m-%d}",
            "time_convention": (
                "centre day of the 7-day window (00:00 UTC); window is [time-3d, time+4d)"
            ),
            "crs": crs.get("proj4_str", ""),
            "crs_name": crs.get("projected_crs_name", ""),
            "product_version": "300",
            "time_order": TIME_ORDER,
        }
        return ds

    def centres(self, start: str = "2010-10-01", end: str | None = None) -> pd.DatetimeIndex:
        """Candidate centre days (most have no file; fetch returns nothing for them)."""
        end = end or f"{pd.Timestamp.utcnow():%Y-%m-%d}"
        return pd.date_range(pd.Timestamp(start) + HALF_WINDOW, end, freq="D")


class AwiCs2SmosSouthProvider(AwiCs2SmosProvider):
    """Daily-sliding weekly CS2SMOS v3.0 sea-ice thickness, Antarctic."""

    name = "awi-cs2smos-sit-sh"
    store_prefix = "bkr/obs/awi_cs2smos_sit_sh.icechunk"
    hemisphere = "sh"


PROVIDERS = {"nh": AwiCs2SmosProvider, "sh": AwiCs2SmosSouthProvider}

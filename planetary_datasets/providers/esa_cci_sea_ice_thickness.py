"""Monthly sea-ice thickness, ESA Sea Ice CCI level-3C v4.0 (radar altimetry).

CryoSat-2 (2010-2024), Envisat (2002-2012) and ERS-2 (1995-2003, Arctic only) on the
product's EASE2 grids (Arctic 25 km, Antarctic 50 km), from the anonymous CEDA archive.
One store per mission and hemisphere; the time coordinate is the first day of the month.
Closed archive, so assets are backfilled by hand.

Licence: ESA CCI Sea Ice terms, usable "by any user for any purpose" with acknowledgement
of the ESA Climate Change Initiative and the Sea Ice CCI project; the files carry
``license = "ESA CCI Data Policy: free and open access"``.
"""

from __future__ import annotations

import pathlib
import re
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import download_one

ROOT = "https://data.ceda.ac.uk/neodc/esacci/sea_ice/data/sea_ice_thickness/L3C"
USER_AGENT = "planetary-datasets (esa cci sea ice thickness)"
#: (first, last) month of each mission's v4.0 archive per hemisphere.
SPANS = {
    ("cryosat2", "NH"): ("2010-10", "2024-04"),
    ("cryosat2", "SH"): ("2010-11", "2024-04"),
    ("envisat", "NH"): ("2002-10", "2012-03"),
    ("envisat", "SH"): ("2002-10", "2012-03"),
    ("ers2", "NH"): ("1995-10", "2003-04"),
}
CITATION = (
    "ESA Sea Ice Climate Change Initiative (Sea_Ice_cci): sea ice thickness L3C v4.0 "
    "(Hendricks, S., Paul, S., Rinne, E.; AWI), via the Centre for Environmental Data "
    "Analysis (CEDA), https://catalogue.ceda.ac.uk/uuid/887ebbe3aa4345f3bbcbe2dd1834d955. "
    "Acknowledgement: ESA Climate Change Initiative and the Sea Ice CCI project."
)
KEEP = (
    "sea_ice_thickness",
    "sea_ice_thickness_uncertainty",
    "sea_ice_freeboard",
    "radar_freeboard",
    "snow_depth",
    "sea_ice_concentration",
    "quality_flag",
    "status_flag",
)


class EsaCciSeaIceThicknessProvider(BaseProvider):
    """Monthly ESA CCI sea-ice thickness L3C v4.0, one mission and hemisphere."""

    name = "esa-cci-sit-cryosat2-nh"
    append_dim = "time"
    store_prefix = "bkr/obs/esa_cci_sit_cryosat2_nh.icechunk"
    mission = "cryosat2"
    hemisphere = "NH"
    alignment_coords = ("lat", "lon", "xc", "yc")

    def __init__(self, config=None):
        """Build a provider with an empty per-year file-name cache."""
        super().__init__(config)
        self._names: dict[int, dict[str, str]] = {}

    def _year_files(self, year: int) -> dict[str, str]:
        """Map ``YYYYMM`` to file name for one year of the mission's directory."""
        if year not in self._names:
            url = f"{ROOT}/{self.mission}/v4.0/{self.hemisphere}/{year}/?json"
            resp = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=60)
            names = {}
            if resp.status_code != 404:
                resp.raise_for_status()
                for item in resp.json()["items"]:
                    m = re.search(r"-(\d{6})-fv4p0\.nc$", item["name"])
                    if item["type"] == "file" and m:
                        names[m.group(1)] = item["name"]
            self._names[year] = names
        return self._names[year]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the month's file; empty when the mission has none for ``it``."""
        name = self._year_files(it.year).get(f"{it:%Y%m}")
        if name is None:
            return []
        url = f"{ROOT}/{self.mission}/v4.0/{self.hemisphere}/{it.year}/{name}"
        path = download_one(url, pathlib.Path(temp_dir) / name)
        if path is None:
            raise RuntimeError(f"download failed: {url}")
        return [str(path)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Open the month's file on its EASE2 grid, timed at the month's first day."""
        (path,) = input_files
        with xr.open_dataset(path) as raw:
            ds = raw[[v for v in KEEP if v in raw]].load()
            ds = ds.assign_coords(lat=raw["lat"].load(), lon=raw["lon"].load())
        ds = ds.assign_coords(time=[np.datetime64(it.to_datetime64(), "ns")])
        ds["sea_ice_thickness"].attrs.setdefault("units", "m")
        ds.attrs = {
            "title": f"ESA CCI sea ice thickness L3C v4.0, {self.mission}, {self.hemisphere}",
            "source": "ESA Sea Ice CCI via CEDA",
            "source_url": f"{ROOT}/{self.mission}/v4.0/{self.hemisphere}/",
            "license": "ESA CCI Data Policy: free and open access; acknowledge ESA CCI Sea Ice",
            "attribution": CITATION,
            "mission": self.mission,
            "hemisphere": self.hemisphere,
            "time_convention": "first day of the month covered by the monthly grid",
        }
        return ds

    def months(self) -> pd.DatetimeIndex:
        """Every month the mission's v4.0 archive covers in this hemisphere."""
        first, last = SPANS[(self.mission, self.hemisphere)]
        return pd.date_range(first, last, freq="MS")


def _variant(mission: str, hemisphere: str) -> type[EsaCciSeaIceThicknessProvider]:
    """Provider subclass for one mission and hemisphere."""
    slug = f"{mission}-{hemisphere.lower()}"
    return type(
        f"EsaCciSit{mission.title()}{hemisphere}Provider",
        (EsaCciSeaIceThicknessProvider,),
        {
            "__doc__": f"Monthly ESA CCI sea-ice thickness, {mission}, {hemisphere}.",
            "name": f"esa-cci-sit-{slug}",
            "store_prefix": f"bkr/obs/esa_cci_sit_{slug.replace('-', '_')}.icechunk",
            "mission": mission,
            "hemisphere": hemisphere,
        },
    )


PROVIDERS = {key: _variant(*key) for key in SPANS}

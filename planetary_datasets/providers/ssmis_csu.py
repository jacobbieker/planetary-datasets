"""CSU SSMIS intercalibrated brightness temperatures (NOAA Climate Data Record), daily 0.25 deg grids.

Colorado State University's Special Sensor Microwave Imager/Sounder (SSMIS) Fundamental
Climate Data Record, served by NOAA NCEI as one gridded NetCDF file per satellite and day:
ascending and descending brightness temperatures for the 11 SSMIS imaging channels (19-183
GHz), the Earth incidence angle, the observation count and the time offset of each cell.

The reprocessed ``FCDR-GRID`` files cover F16 (2005 onwards), F17, F18 and F19; the interim
``ICDR-GRID`` continuation is used for days the reprocessed record does not yet reach.
Everything goes to one store on ``(time, platform, lat, lon)``, ``time`` being the UTC day.

Licence: the files declare ``No restrictions on access or use``; NOAA CDR, public domain.
Citation: Berg, W., Sapiano, M., Kummerow, C. et al., CSU SSMIS FCDR (gov.noaa.ncdc:C01653).
"""

from __future__ import annotations

import pathlib
import time
from concurrent.futures import ThreadPoolExecutor
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider

ROOT = "https://www.ncei.noaa.gov/data/ssmis-brightness-temperature-csu/access"
USER_AGENT = "planetary-datasets (ssmis)"
PLATFORMS = ("F16", "F17", "F18", "F19")
#: Variables of the source files that are not stored.
DROP = ("time_bounds", "lat_bounds", "lon_bounds", "crs")
LICENSE = "No restrictions on access or use (NOAA CDR, public domain)"


def file_urls(day: pd.Timestamp, platform: str) -> list[str]:
    """Candidate URLs for one satellite-day, reprocessed FCDR first, then the ICDR."""
    d = pd.Timestamp(day)
    stamp = f"{d:%Y%m%d}"
    return [
        f"{ROOT}/{kind}-GRID/{d:%Y}/CSU_SSMIS_{kind}-GRID_V02R00_{platform}_D{stamp}.nc"
        for kind in ("FCDR", "ICDR")
    ]


class SSMISCSUProvider(BaseProvider):
    """One UTC day of SSMIS gridded brightness temperatures for every flying satellite."""

    name = "ssmis-csu"
    append_dim = "time"
    store_prefix = "bkr/polar/ssmis_csu_fcdr.icechunk"
    start_date = pd.Timestamp("2005-10-01")
    keepbits = 14
    keepbits_exact = ("time_offset",)
    alignment_coords = ("lat", "lon", "platform")

    def _get(self, sess: requests.Session, url: str, dest: pathlib.Path, attempts: int = 5) -> bool:
        """Download ``url``; False for a 404 (no such file), raises after repeated failures."""
        for attempt in range(attempts):
            try:
                with sess.get(url, stream=True, timeout=(30, 120)) as r:
                    if r.status_code == 404:
                        return False
                    r.raise_for_status()
                    expected = int(r.headers.get("Content-Length", -1))
                    with open(dest, "wb") as fh:
                        for block in r.iter_content(1 << 22):
                            fh.write(block)
                if expected >= 0 and dest.stat().st_size != expected:
                    raise OSError(f"short read {dest.stat().st_size} of {expected}")
                return True
            except (requests.RequestException, OSError) as exc:
                logger.warning(f"{url}: attempt {attempt + 1}/{attempts} failed: {exc}")
                dest.unlink(missing_ok=True)
                if attempt == attempts - 1:
                    raise
                time.sleep(5 * (attempt + 1))
        return False

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        it = pd.Timestamp(it).normalize()
        if it < self.start_date:
            return []
        if temp_dir is None:
            raise ValueError("fetch needs a temp_dir")

        def get(platform: str) -> str | None:
            sess = requests.Session()
            sess.headers["User-Agent"] = USER_AGENT
            for url in file_urls(it, platform):
                dest = pathlib.Path(temp_dir) / f"{platform}_{url.rsplit('/', 1)[-1]}"
                if self._get(sess, url, dest):
                    return str(dest)
            return None

        with ThreadPoolExecutor(max_workers=len(PLATFORMS)) as pool:
            paths = [p for p in pool.map(get, PLATFORMS) if p is not None]
        logger.info(f"{self.name}: {len(paths)} satellite file(s) for {it:%Y-%m-%d}")
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        it = pd.Timestamp(it).normalize()
        by_platform: dict[str, xr.Dataset] = {}
        for path in input_files:
            platform = pathlib.Path(path).name.split("_")[0]
            ds = xr.open_dataset(path).drop_vars(DROP, errors="ignore").load()
            ds = ds.drop_vars("time", errors="ignore")
            by_platform[platform] = ds
        if not by_platform:
            raise ValueError(f"{self.name}: no files for {it:%Y-%m-%d}")

        template = next(iter(by_platform.values()))
        data = {}
        for var, v in template.data_vars.items():
            fill = 0 if v.dtype.kind in "iu" else np.nan
            stack = np.stack(
                [
                    by_platform[p][var].values
                    if p in by_platform
                    else np.full(v.shape, fill, dtype=v.dtype)
                    for p in PLATFORMS
                ]
            )[None]
            data[var] = (
                ("time", "platform", "lat", "lon"),
                stack,
                {k: a for k, a in v.attrs.items() if k in ("units", "long_name", "standard_name")},
            )
        out = xr.Dataset(
            data,
            coords={
                "time": [it],
                "platform": list(PLATFORMS),
                "lat": template["lat"],
                "lon": template["lon"],
            },
            attrs={
                "title": "CSU SSMIS FCDR/ICDR daily 0.25 degree grid",
                "source": "NOAA NCEI " + ROOT,
                "source_url": ROOT.rsplit("/access", 1)[0] + "/",
                "license": LICENSE,
                "attribution": (
                    "Colorado State University / NOAA NCEI Climate Data Record, "
                    "gov.noaa.ncdc:C01653 (FCDR) and its interim continuation (ICDR)"
                ),
                "missing_platform_days": "NaN (brightness temperature) / 0 (nobs)",
            },
        )
        return out.chunk({"time": 1, "platform": 4, "lat": 360, "lon": 720})


__all__ = ["SSMISCSUProvider", "file_urls"]

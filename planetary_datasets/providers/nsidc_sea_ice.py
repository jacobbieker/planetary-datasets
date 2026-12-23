"""Daily passive-microwave sea-ice concentration, NOAA/NSIDC Climate Data Record.

G02202 v6 (CDR, 25 October 1978 onward, 25 km polar stereographic) with its near-real-time
extension G10016 v4 (AMSR2) for the days the CDR has not reached yet. One store per
hemisphere on the native polar grid, with 2-D ``latitude``/``longitude`` from the product's
ancillary file. Files come from the anonymous NOAA@NSIDC HTTPS archive.

Licence: the files carry ``license = "No constraints on data access or use"``. Citation is
required (see :data:`CITATION`).
"""

from __future__ import annotations

import pathlib
import re
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import download_one

ROOT = "https://noaadata.apps.nsidc.org/NOAA"
CDR = f"{ROOT}/G02202_V6"
NRT = f"{ROOT}/G10016_V4"
USER_AGENT = "planetary-datasets (nsidc sea ice)"
START = pd.Timestamp("1978-10-25")
CITATION = (
    "Meier, W. N., Fetterer, F., Windnagel, A. K., Stewart, J. S. & Stafford, T. NOAA/NSIDC "
    "Climate Data Record of Passive Microwave Sea Ice Concentration, Version 6 (G02202), "
    "https://doi.org/10.7265/b18j-z797; near-real-time extension G10016 v4, "
    "https://doi.org/10.7265/tm2n-1m33. National Snow and Ice Data Center."
)
_NAME = re.compile(r"^sic_ps[ns]25_(\d{8})_\w+?_(?:icdr_)?v\d+r\d+\.nc$")
_HREF = re.compile(r'href="([^"]+\.nc)"')


def _listing(url: str) -> list[str]:
    """File names in one NOAA@NSIDC directory index; empty if the directory is absent."""
    resp = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=60)
    if resp.status_code == 404:
        return []
    resp.raise_for_status()
    return _HREF.findall(resp.text)


class NsidcSeaIceProvider(BaseProvider):
    """Daily NOAA/NSIDC sea-ice concentration CDR (+ NRT extension), one hemisphere."""

    name = "nsidc-sea-ice-conc-nh"
    append_dim = "time"
    store_prefix = "bkr/obs/nsidc_sea_ice_conc_nh.icechunk"
    hemisphere = "north"
    alignment_coords = ("latitude", "longitude", "x", "y")
    keepbits_by_variable = {"sea_ice_concentration_stdev": 8}

    def __init__(self, config=None):
        """Build a provider with empty file-index and ancillary caches."""
        super().__init__(config)
        self._index: dict[tuple[str, int], dict[str, str]] = {}
        self._ancillary: xr.Dataset | None = None

    @property
    def tag(self) -> str:
        """Grid tag used in the product's file names."""
        return "psn25" if self.hemisphere == "north" else "pss25"

    def _day_urls(self, root: str, year: int) -> dict[str, str]:
        """Map ``YYYYMMDD`` to the daily file URL for one product-year (cached)."""
        key = (root, year)
        if key not in self._index:
            base = f"{root}/{self.hemisphere}/daily/{year}/"
            self._index[key] = {
                m.group(1): base + n for n in _listing(base) if (m := _NAME.match(n))
            }
        return self._index[key]

    def url_for(self, it: pd.Timestamp) -> tuple[str, bool] | None:
        """URL of the daily file for ``it`` and whether it is the NRT product."""
        day = f"{it:%Y%m%d}"
        for root, nrt in ((CDR, False), (NRT, True)):
            url = self._day_urls(root, it.year).get(day)
            if url:
                return url, nrt
        return None

    def ancillary(self, temp_dir: pathlib.Path) -> xr.Dataset:
        """2-D latitude/longitude of the 25 km grid, from the CDR's ancillary file."""
        if self._ancillary is None:
            name = f"G02202-ancillary-{self.tag}-v06r00.nc"
            path = download_one(f"{CDR}/ancillary/{name}", pathlib.Path(temp_dir) / name)
            if path is None:
                raise RuntimeError(f"could not download {name}")
            with xr.open_dataset(path) as anc:
                self._ancillary = anc[["latitude", "longitude"]].load()
        return self._ancillary

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the daily file for ``it``; empty when the product has no file that day."""
        if it < START:
            return []
        found = self.url_for(it)
        if found is None:
            return []
        url, nrt = found
        dest = pathlib.Path(temp_dir) / ("nrt_" if nrt else "cdr_") / url.rsplit("/", 1)[1]
        path = download_one(url, dest)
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
        """Open the files (daily or yearly aggregate) as the store's dataset."""
        return self.to_dataset(input_files, self.ancillary(pathlib.Path(temp_dir)))

    def to_dataset(self, files: List[str], anc: xr.Dataset) -> xr.Dataset:
        """Merge CDR/NRT files into one dataset on ``(time, y, x)``."""
        parts = []
        for f in files:
            with xr.open_dataset(f) as raw:
                nrt = "_icdr_" in pathlib.Path(f).name
                ds = xr.Dataset(
                    {
                        "sea_ice_concentration": raw["cdr_seaice_conc"].astype("float32"),
                        "sea_ice_concentration_stdev": raw["cdr_seaice_conc_stdev"].astype(
                            "float32"
                        ),
                        "qa_flag": raw["cdr_seaice_conc_qa_flag"].astype("uint8"),
                    }
                )
                ds["is_nrt"] = ("time", np.full(ds.sizes["time"], nrt, dtype="uint8"))
                parts.append(ds.load())
        ds = xr.concat(parts, dim="time").sortby("time")
        ds = ds.assign_coords(
            latitude=(("y", "x"), anc["latitude"].values),
            longitude=(("y", "x"), anc["longitude"].values),
        )
        ds["sea_ice_concentration"].attrs = {
            "long_name": "sea ice concentration",
            "standard_name": "sea_ice_area_fraction",
            "units": "1",
            "comment": "NaN: land, coast, pole hole, missing",
        }
        ds["qa_flag"].attrs = {
            "long_name": "CDR QA bit flags",
            "flag_masks": "1 2 4 8 16 32 64 128",
            "flag_meanings": "BT_weather_filter NT_weather_filter land_spillover_filter "
            "no_input_data invalid_ice_mask spatial_interpolation temporal_interpolation "
            "melt_start",
        }
        ds["is_nrt"].attrs = {"long_name": "1 where the day is the G10016 near-real-time product"}
        ds.attrs = {
            "title": "NOAA/NSIDC sea ice concentration CDR (G02202 v6) + NRT (G10016 v4)",
            "source": "NOAA@NSIDC",
            "source_url": f"{CDR}/",
            "license": "No constraints on data access or use (NSIDC); cite the data set",
            "attribution": CITATION,
            "hemisphere": self.hemisphere,
            "grid": "NSIDC polar stereographic 25 km, "
            + ("EPSG:3411" if self.tag == "psn25" else "EPSG:3412"),
        }
        return ds

    def backfill_year(self, year: int, temp_dir: pathlib.Path) -> bool:
        """Write a whole year from the product's yearly aggregate file (fast backfill).

        Days already stored are skipped by the writer. The aggregate of the current year
        is the CDR to its latest processing; later days come from :meth:`run_partition`.
        """
        base = f"{CDR}/{self.hemisphere}/aggregate/"
        files = [
            n
            for n in _listing(base)
            if re.match(rf"sic_{self.tag}_{year}0101-{year}\d{{4}}_v06r00\.nc$", n)
            or (year == 1978 and n.startswith(f"sic_{self.tag}_19781025-"))
        ]
        if not files:
            return False
        # An in-progress year has a partial-year and a to-date file; the latest end wins.
        name = sorted(files, key=lambda n: n.split("-")[1])[-1]
        path = download_one(base + name, pathlib.Path(temp_dir) / name)
        if path is None:
            raise RuntimeError(f"download failed: {name}")
        ds = self.to_dataset([str(path)], self.ancillary(pathlib.Path(temp_dir)))
        repo = self.get_icechunk_repo()
        done = self.write_to_icechunk(repo, self.prepare_names(ds, repo))
        logger.info(f"{self.name}: {year} {'written' if done else 'nothing new'}")
        return done


class NsidcSeaIceSouthProvider(NsidcSeaIceProvider):
    """Daily NOAA/NSIDC sea-ice concentration CDR (+ NRT extension), Southern Hemisphere."""

    name = "nsidc-sea-ice-conc-sh"
    store_prefix = "bkr/obs/nsidc_sea_ice_conc_sh.icechunk"
    hemisphere = "south"

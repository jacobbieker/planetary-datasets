"""Canada's National Burned Area Composite (NBAC), in the shared fire layout.

NBAC (Canadian Forest Service) is the annual map of every fire in Canada since 1972: the
best perimeter of each, from Landsat and Sentinel-2 mapping (MAFiMS), the CFS's own
change detection (C2C) and agency perimeters, with hotspot-derived start and end dates.
It goes to ``bkr/obs/fire/perimeters/nbac.icechunk``:

* ``kind`` ``final``. ``time`` is the capture date of the imagery or survey the
  perimeter comes from (``CAPDATE``), else the last hotspot (``HS_EDATE``), else the
  agency's end date (``AG_EDATE``); ``time_start`` the agency's start date
  (``AG_SDATE``), else the first hotspot (``HS_SDATE``). All are dates only, and
  NaT where NBAC gives none (a third of the rows, mostly older years; ``src_year`` says
  which season).
* ``method`` from the mapping source (``FIREMAPS``): satellite and aerial imagery
  ``satellite_imagery``, ground survey ``ground``, anything else (aerial survey,
  undefined) ``unknown``. ``src_map_source`` and ``src_map_method`` keep NBAC's text.
* ``fire_id`` is NBAC's ``GID`` (``<year>_<fire number>``); a fire mapped in several
  pieces has several rows with the one id. NBAC has no fire names. ``area_km2_reported``
  is the adjusted area (``ADJ_HA``, burned area less unburned islands where NBAC
  estimated them), else the polygon area (``POLY_HA``).
* Extras: the five source dates, ``src_year``, ``src_bas_source`` (``BASRC``),
  ``src_admin`` (province or park), ``src_cause``, ``src_prescribed`` and
  ``src_release`` (NBAC's ``VERSION``).

NBAC is published as one file a year, replaced when a year is revised (a first release
after the season, an official one the next spring, severity added that autumn). Each
year's newest file is copied once, its name going in the ledger, adding only the row
versions the store lacks (see :mod:`planetary_datasets.providers.fire.agency`): a
revised fire is added, an unchanged one is not.

Licence: Open Government Licence - Canada. Run::

    python -m planetary_datasets.providers.fire.nbac --follow
"""

from __future__ import annotations

import argparse
import datetime as dt
import pathlib
import re
import sys
import tempfile
import time
from typing import Sequence

import numpy as np
import pandas as pd
import requests
from loguru import logger

from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.config import get_config
from planetary_datasets.fire import schema, store
from planetary_datasets.providers.fire import agency

SOURCE = "nbac"
BASE = "https://cwfis.cfs.nrcan.gc.ca/downloads/nbac/"
#: One year's file: ``NBAC_<year>_<release date>.zip``.
FILE = re.compile(r'href="(NBAC_(\d{4})_(\d{8})\.zip)"')
#: How often ``--follow`` looks for new or revised years.
FOLLOW_EVERY = dt.timedelta(days=1)
ATTRS = {
    "title": "National Burned Area Composite (NBAC)",
    "source_product": BASE,
    "institution": "Natural Resources Canada, Canadian Forest Service",
    "references": "Hall et al. 2020, Int. J. Wildland Fire 29:878-891",
    "license": "Open Government Licence - Canada",
    "time_note": "time = capture date, else last hotspot or agency end; dates only",
}
_IMAGERY = ("landsat", "sentinel", "spot", "modis", "viirs", "satellite", "aerial photo", "imagery")


def map_method(source) -> np.ndarray:
    """``method`` codes from NBAC's mapping source (``FIREMAPS``)."""
    lowered = agency.text(source).str.lower()
    imagery = lowered.apply(lambda s: any(word in s for word in _IMAGERY)).to_numpy(bool)
    ground = lowered.str.contains("ground").to_numpy(bool)
    out = np.full(len(lowered), schema.METHODS["unknown"], dtype="int8")
    out[ground] = schema.METHODS["ground"]
    out[imagery] = schema.METHODS["satellite_imagery"]
    return out


def _dates(values, now: dt.datetime) -> np.ndarray:
    return agency.plausible(pd.Series(values).astype("datetime64[ns]"), now)


def _first(*arrays: np.ndarray) -> np.ndarray:
    out = arrays[0].copy()
    for other in arrays[1:]:
        out = np.where(np.isnat(out), other, out)
    return out


def perimeter_rows(gdf, now: dt.datetime) -> pd.DataFrame:
    """Shared-layout columns of one NBAC year (geometry not included)."""
    dates = {
        name: _dates(gdf[name], now)
        for name in ("CAPDATE", "HS_SDATE", "HS_EDATE", "AG_SDATE", "AG_EDATE")
    }
    adjusted = pd.to_numeric(gdf["ADJ_HA"], errors="coerce").to_numpy("float64")
    polygon = pd.to_numeric(gdf["POLY_HA"], errors="coerce").to_numpy("float64")
    return pd.DataFrame(
        {
            "fire_id": agency.text(gdf["GID"]).to_numpy(),
            "time": _first(dates["CAPDATE"], dates["HS_EDATE"], dates["AG_EDATE"]),
            "time_start": _first(dates["AG_SDATE"], dates["HS_SDATE"]),
            "kind": schema.PERIMETER_KINDS["final"],
            "method": map_method(gdf["FIREMAPS"]),
            "area_km2_reported": np.where(adjusted > 0, adjusted, polygon) * agency.HECTARE_KM2,
            "src_year": pd.to_numeric(gdf["YEAR"], errors="coerce")
            .fillna(-1)
            .astype("int16")
            .to_numpy(),
            "src_capture_date": dates["CAPDATE"],
            "src_hotspot_start": dates["HS_SDATE"],
            "src_hotspot_end": dates["HS_EDATE"],
            "src_agency_start": dates["AG_SDATE"],
            "src_agency_end": dates["AG_EDATE"],
            "src_bas_source": agency.text(gdf["BASRC"]).to_numpy(),
            "src_map_source": agency.text(gdf["FIREMAPS"]).to_numpy(),
            "src_map_method": agency.text(gdf["FIREMAPM"]).to_numpy(),
            "src_admin": agency.text(gdf["ADMIN_NAME"]).to_numpy(),
            "src_cause": agency.text(gdf["FIRECAUS"]).to_numpy(),
            "src_prescribed": agency.text(agency.column(gdf, "PRESCRIBED")).to_numpy(),
            "src_release": agency.text(gdf["VERSION"]).to_numpy(),
            "src_version": agency.versions(
                gdf.assign(_cap=agency.text(pd.Series(dates["CAPDATE"]).astype(str))),
                SOURCE,
                "GID",
                "_cap",
                "POLY_HA",
                "ADJ_HA",
                "FIREMAPS",
            ).to_numpy(),
        }
    )


def releases(session: requests.Session | None = None) -> dict[int, str]:
    """The newest file of each year listed for download, by year."""
    page = (session or requests.Session()).get(BASE, timeout=60)
    page.raise_for_status()
    newest: dict[int, tuple[str, str]] = {}
    for name, year, stamp in FILE.findall(page.text):
        if int(year) not in newest or stamp > newest[int(year)][1]:
            newest[int(year)] = (name, stamp)
    return {year: name for year, (name, _) in sorted(newest.items())}


def copy_file(path: pathlib.Path, repo, now: dt.datetime, have: set[str]) -> int:
    """Copy the row versions of one downloaded year the store lacks; rows written."""
    import pyogrio

    gdf = pyogrio.read_dataframe(f"/vsizip/{path}").to_crs(4326)
    rows = perimeter_rows(gdf, now)
    rows["_row"] = np.arange(len(rows))
    geometry = gdf.geometry.to_numpy()
    agency.require_shapes(geometry, SOURCE)
    return agency.write_new(
        repo, rows, lambda part: geometry[part["_row"].to_numpy()], SOURCE, ATTRS, have
    )


def run(config=None, now: dt.datetime | None = None, temp_dir=None) -> int:
    """Copy every year whose newest file is not in the ledger; rows written."""
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    repo = store.repo("perimeters", SOURCE, config)
    done = store.written(repo)
    todo = [name for name in releases().values() if name not in done]
    if not todo:
        return 0
    have = agency.stored_versions(repo)
    written = 0
    for name in todo:
        with tempfile.TemporaryDirectory(dir=temp_dir) as tmp:
            path = download_one(BASE + name, pathlib.Path(tmp) / name, retries=5, timeout=1800)
            if path is None:
                raise RuntimeError(f"could not download {BASE + name}")
            count = copy_file(pathlib.Path(path), repo, now, have)
        if have:
            multidim.mark_written(repo, name, label=SOURCE)
        logger.info(f"{SOURCE}: {name}: {count:,} new row(s)")
        written += count
    return written


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy new or revised years, once or (``--follow``) daily."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--follow", action="store_true", help="look for new files daily")
    args = parser.parse_args(argv)
    config = get_config()
    while True:
        logger.info(f"{SOURCE}: {run(config):,} row(s) written")
        if not args.follow:
            return 0
        time.sleep(FOLLOW_EVERY.total_seconds())


if __name__ == "__main__":
    sys.exit(main())

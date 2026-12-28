"""MTBS burned-area boundaries, in the shared fire layout.

Monitoring Trends in Burn Severity (USGS EROS and USFS) maps every large US fire since
1984 (from 1,000 acres in the West, 500 in the East) from Landsat and Sentinel-2 scenes
before and after it. Its burned-area boundaries go to
``bkr/obs/fire/perimeters/mtbs.icechunk``, one final perimeter a fire:

* ``kind`` ``final``, ``method`` ``satellite_imagery``.
* ``time`` is the date of the scene the boundary was drawn on (``perim_id``), or of the
  post-fire scene (``post_id``) where there is no separate one: the date the burned
  area is seen as a whole. Scene ids end in their acquisition date, ``YYYYMMDD``.
  ``time_start`` is the ignition date (``ig_date``). Both are dates only, at midnight.
* ``fire_id`` is the IRWIN id where MTBS gives one, else the MTBS ``event_id``, kept as
  ``src_event_id``. ``area_km2_reported`` is ``burnbndac``.
* Extras: ``src_incident_type`` (Wildfire, Prescribed Fire, Wildland Fire Use, Other),
  ``src_assessment_type`` (Initial, Extended, and their single-scene ``(SS)`` forms),
  the three scene ids and ``src_map_id``.

MTBS republishes the whole collection every few months, recent years filling in as they
are mapped, and remaps some fires. Each release is copied whole and only row versions the
store lacks are added (see :mod:`planetary_datasets.providers.fire.agency`), so a remapped
fire keeps its earlier boundary too. The release's ``Last-Modified`` date is the ledger
partition. Severity rasters and the ignition points are not copied.

Licence: public domain (USGS/USFS). Run::

    python -m planetary_datasets.providers.fire.mtbs --follow
"""

from __future__ import annotations

import argparse
import datetime as dt
import email.utils
import pathlib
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

SOURCE = "mtbs"
URL = (
    "https://edcintl.cr.usgs.gov/downloads/sciweb1/shared/MTBS_Fire/data/composite_data/"
    "burned_area_extent_shapefile/mtbs_perimeter_data.zip"
)
MEMBER = "mtbs_perims_DD.shp"
#: How often ``--follow`` looks for a new release.
FOLLOW_EVERY = dt.timedelta(days=1)
ATTRS = {
    "title": "MTBS burned area boundaries",
    "source_product": URL,
    "institution": "USGS EROS and USDA Forest Service (Monitoring Trends in Burn Severity)",
    "references": "Eidenshink et al. 2007, Fire Ecology 3(1):3-21; https://www.mtbs.gov",
    "license": "Public domain",
    "time_note": "time = date of the scene the boundary was drawn on; time_start = ignition",
}


def scene_dates(ids, now: dt.datetime) -> np.ndarray:
    """Acquisition dates from MTBS scene ids (``504203519960708``, ``A15SVS20180330_30m``)."""
    digits = agency.text(ids).str.extract(r"(\d{8})(?:_\w+)?$", expand=False)
    return agency.parse_times(digits, "%Y%m%d", now)


def perimeter_rows(gdf, now: dt.datetime) -> pd.DataFrame:
    """Shared-layout columns of the MTBS boundaries (geometry not included)."""
    perim = scene_dates(gdf["perim_id"], now)
    post = scene_dates(gdf["post_id"], now)
    return pd.DataFrame(
        {
            "fire_id": agency.fire_ids(gdf["irwinid"], gdf["event_id"]).to_numpy(),
            "name": agency.text(gdf["incid_name"]).to_numpy(),
            "time": np.where(np.isnat(perim), post, perim),
            "time_start": agency.parse_times(gdf["ig_date"], "%Y-%m-%d", now),
            "kind": schema.PERIMETER_KINDS["final"],
            "method": schema.METHODS["satellite_imagery"],
            "area_km2_reported": pd.to_numeric(gdf["burnbndac"], errors="coerce").to_numpy(
                "float64"
            )
            * agency.ACRE_KM2,
            "src_event_id": agency.text(gdf["event_id"]).to_numpy(),
            "src_irwin_id": agency.irwin_ids(gdf["irwinid"]).to_numpy(),
            "src_incident_type": agency.text(gdf["incid_type"]).to_numpy(),
            "src_assessment_type": agency.text(gdf["asmnt_type"]).to_numpy(),
            "src_pre_scene": agency.text(gdf["pre_id"]).to_numpy(),
            "src_post_scene": agency.text(gdf["post_id"]).to_numpy(),
            "src_perim_scene": agency.text(gdf["perim_id"]).to_numpy(),
            "src_map_id": pd.to_numeric(gdf["map_id"], errors="coerce")
            .fillna(-1)
            .astype("int64")
            .to_numpy(),
            "src_version": agency.versions(
                gdf, SOURCE, "event_id", "map_id", "perim_id", "post_id", "burnbndac"
            ).to_numpy(),
        }
    )


def release(session: requests.Session | None = None) -> str:
    """The published collection's ``Last-Modified`` date, ``YYYY-MM-DD``."""
    response = (session or requests.Session()).head(URL, timeout=60, allow_redirects=True)
    response.raise_for_status()
    return email.utils.parsedate_to_datetime(response.headers["Last-Modified"]).strftime("%Y-%m-%d")


def copy_file(path: pathlib.Path, repo, now: dt.datetime) -> int:
    """Copy the row versions of a downloaded release the store lacks; rows written."""
    import pyogrio

    gdf = pyogrio.read_dataframe(f"/vsizip/{path}/{MEMBER}").to_crs(4326)
    rows = perimeter_rows(gdf, now)
    rows["_row"] = np.arange(len(rows))
    have = agency.stored_versions(repo)
    logger.info(
        f"{SOURCE}: {len(rows):,} boundaries, {int((~rows.src_version.isin(have)).sum()):,} new"
    )
    geometry = gdf.geometry.to_numpy()
    agency.require_shapes(geometry, SOURCE)
    return agency.write_new(
        repo, rows, lambda part: geometry[part["_row"].to_numpy()], SOURCE, ATTRS, have
    )


def run(config=None, now: dt.datetime | None = None, temp_dir=None) -> int:
    """Copy the current release if it is not in the ledger yet; rows written."""
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    repo = store.repo("perimeters", SOURCE, config)
    label = release()
    if label in store.written(repo):
        return 0
    with tempfile.TemporaryDirectory(dir=temp_dir) as tmp:
        path = download_one(URL, pathlib.Path(tmp) / "mtbs.zip", retries=5, timeout=1800)
        if path is None:
            raise RuntimeError(f"could not download {URL}")
        written = copy_file(pathlib.Path(path), repo, now)
    multidim.mark_written(repo, label, label=SOURCE)
    return written


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy the current release, once or (``--follow``) as each appears."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--follow", action="store_true", help="look for a new release daily")
    args = parser.parse_args(argv)
    config = get_config()
    while True:
        logger.info(f"{SOURCE}: {run(config):,} row(s) written")
        if not args.follow:
            return 0
        time.sleep(FOLLOW_EVERY.total_seconds())


if __name__ == "__main__":
    sys.exit(main())

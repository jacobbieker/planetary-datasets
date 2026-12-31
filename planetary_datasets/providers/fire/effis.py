"""EFFIS burnt areas (MODIS rapid damage assessment), in the shared fire layout.

The European Forest Fire Information System maps fires of about 30 ha and larger in
Europe, the Middle East and North Africa from daily 250 m MODIS imagery, up to twice a
day: a burnt area grows from active-fire points and is refined by eye. The published
layer (from 2016) keeps one polygon a fire, redrawn in place as the fire grows. It goes
to ``bkr/obs/fire/perimeters/effis.icechunk``, copied twice a day so each redrawing is
kept as a row:

* ``fire_id`` is EFFIS's ``id``; EFFIS gives no names, so ``name`` is empty and
  ``src_country``, ``src_province`` and ``src_commune`` say where the fire was.
* ``time`` is EFFIS's last fire date (``FINALDATE``), ``time_start`` its first
  (``FIREDATE``); EFFIS warns they need not be the ignition and extinction. The time
  the polygon was last redrawn is ``src_last_update``. Times are taken as UTC.
* ``kind`` is ``extent`` while EFFIS lists the fire as recent (``CLASS`` ``7DAYS`` or
  ``30DAYS``, ``src_class``) and ``final`` once it is in the season's archive.
* ``method`` ``satellite_burned_area``; ``area_km2_reported`` is ``AREA_HA``.

EFFIS warns that fires burning between two updates can be merged into one polygon, and
that wildfires, prescribed and agricultural burns are not told apart. Only row versions
the store lacks are added (see :mod:`planetary_datasets.providers.fire.agency`).

Licence: (c) European Union, 1995-2026; reuse is authorised provided the source is
acknowledged (Commission Decision 2011/833/EU). Run::

    python -m planetary_datasets.providers.fire.effis --follow
"""

from __future__ import annotations

import argparse
import datetime as dt
import email.utils
import pathlib
import sys
import tempfile
import time
import zipfile
import zlib
from typing import Sequence

import numpy as np
import pandas as pd
import requests
import shapely
from loguru import logger

from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.config import get_config
from planetary_datasets.fire import schema, store
from planetary_datasets.providers.fire import agency

SOURCE = "effis"
URL = "https://data.effis.emergency.copernicus.eu/apps/data.request.form/effis_layer.zip"
MEMBER = "effis_layer/modis.ba.poly.shp"
#: The layer is rebuilt about twice a day.
FOLLOW_EVERY = dt.timedelta(hours=12)
ATTRS = {
    "title": "EFFIS burnt areas (MODIS rapid damage assessment), every version copied",
    "source_product": URL,
    "institution": "European Commission Joint Research Centre, EFFIS",
    "license": "(c) European Union 1995-2026; reuse authorised with acknowledgement",
    "acknowledgement": "Burnt areas from the European Forest Fire Information System (EFFIS)",
    "time_note": "time = EFFIS FINALDATE, time_start = FIREDATE; taken as UTC",
}


def _times(values, now: dt.datetime) -> np.ndarray:
    return agency.plausible(
        pd.to_datetime(agency.text(values), errors="coerce", format="ISO8601"), now
    )


def perimeter_rows(gdf, now: dt.datetime) -> pd.DataFrame:
    """Shared-layout columns of the EFFIS layer (geometry not included)."""
    category = agency.text(gdf["CLASS"])
    recent = category.isin(["7DAYS", "30DAYS"]).to_numpy()
    nodes = shapely.get_num_coordinates(gdf.geometry.to_numpy())
    return pd.DataFrame(
        {
            "fire_id": agency.text(gdf["id"]).to_numpy(),
            "time": _times(gdf["FINALDATE"], now),
            "time_start": _times(gdf["FIREDATE"], now),
            "kind": np.where(
                recent, schema.PERIMETER_KINDS["extent"], schema.PERIMETER_KINDS["final"]
            ),
            "method": schema.METHODS["satellite_burned_area"],
            "area_km2_reported": pd.to_numeric(gdf["AREA_HA"], errors="coerce").to_numpy("float64")
            * agency.HECTARE_KM2,
            "src_country": agency.text(gdf["COUNTRY"]).to_numpy(),
            "src_province": agency.text(gdf["PROVINCE"]).to_numpy(),
            "src_commune": agency.text(gdf["COMMUNE"]).to_numpy(),
            "src_last_update": _times(gdf["LASTUPDATE"], now),
            "src_class": category.to_numpy(),
            "src_version": agency.versions(
                gdf.assign(_nodes=nodes.astype(str)),
                SOURCE,
                "id",
                "FIREDATE",
                "FINALDATE",
                "AREA_HA",
                "CLASS",
                "_nodes",
            ).to_numpy(),
        }
    )


def release(session: requests.Session | None = None) -> str:
    """When the layer was last rebuilt (``Last-Modified``), ``YYYY-MM-DDTHH:MM``."""
    response = (session or requests.Session()).head(URL, timeout=60, allow_redirects=True)
    response.raise_for_status()
    modified = email.utils.parsedate_to_datetime(response.headers["Last-Modified"])
    return modified.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M")


def download(dest: pathlib.Path) -> pathlib.Path:
    """Download the layer zip to ``dest`` as one GET and check its CRCs.

    fsspec reads HTTP files as a series of range requests. While EFFIS rebuilds the layer,
    CloudFront can answer those ranges from different versions of the object, which gives
    a file of the right size that fails its zip CRC checks.

    Raises:
        RuntimeError: When the download fails or the zip is corrupt.
    """
    path = download_one(
        URL, dest, retries=5, timeout=1800, overwrite=True, storage_options={"block_size": 0}
    )
    if path is None:
        raise RuntimeError(f"could not download {URL}")
    try:
        with zipfile.ZipFile(path) as archive:
            bad = archive.testzip()
    except (zipfile.BadZipFile, zlib.error, EOFError) as exc:
        raise RuntimeError(f"{URL}: corrupt zip ({exc})") from exc
    if bad is not None:
        raise RuntimeError(f"{URL}: corrupt member {bad}")
    return pathlib.Path(path)


def copy_file(path: pathlib.Path, repo, now: dt.datetime) -> int:
    """Copy the row versions of a downloaded layer the store lacks; rows written."""
    import pyogrio

    gdf = pyogrio.read_dataframe(f"/vsizip/{path}/{MEMBER}").to_crs(4326)
    rows = perimeter_rows(gdf, now)
    rows["_row"] = np.arange(len(rows))
    have = agency.stored_versions(repo)
    new = int((~rows["src_version"].isin(have)).sum())
    logger.info(f"{SOURCE}: {len(rows):,} burnt areas, {new:,} new")
    geometry = gdf.geometry.to_numpy()
    return agency.write_new(
        repo, rows, lambda part: geometry[part["_row"].to_numpy()], SOURCE, ATTRS, have
    )


def run(config=None, now: dt.datetime | None = None, temp_dir=None) -> int:
    """Copy the current layer if this rebuild is not in the ledger; rows written."""
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    repo = store.repo("perimeters", SOURCE, config)
    label = release()
    if label in store.written(repo):
        return 0
    with tempfile.TemporaryDirectory(dir=temp_dir) as tmp:
        written = copy_file(download(pathlib.Path(tmp) / "effis_layer.zip"), repo, now)
    multidim.mark_written(repo, label, label=SOURCE)
    return written


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy the current layer, once or (``--follow``) twice a day."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--follow", action="store_true", help="copy again every 12 hours")
    args = parser.parse_args(argv)
    config = get_config()
    while True:
        logger.info(f"{SOURCE}: {run(config):,} row(s) written")
        if not args.follow:
            return 0
        time.sleep(FOLLOW_EVERY.total_seconds())


if __name__ == "__main__":
    sys.exit(main())

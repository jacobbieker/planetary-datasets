"""Index of the USGS 3DEP LiDAR point clouds on AWS (Entwine Point Tiles).

Source: ``s3://usgs-lidar-public`` (AWS Open Data, us-west-2, anonymous; hobu/usgs-lidar):
one prefix per project (for example ``NM_SouthEast_B3_2018``) holding an EPT tree
(``ept.json``, ``ept-data/`` LAZ nodes). This module builds the catalogue from each
project's ``ept.json``: footprint, point count, CRS and elevation range. The point clouds
themselves are not copied (tens of terabytes; read them in place with PDAL/untwine,
``ept_url`` is the entry point). The USGS WESM geopackage (3.9 GB, prd-tnm.s3.amazonaws.com)
carries collection dates and quality levels and is not joined here. Not on Source
Cooperative or dynamical.org (full catalogue checked 2026-12-22).

Store ``bkr/obs/terrain/usgs_3dep_lidar_index.icechunk``: one 1-D ``project`` dimension with
``name``, ``state``, ``year`` (parsed from the project name; 0 if none), ``ept_url``,
``has_ept``, ``points``, ``west/south/east/north`` (EPSG:4326 box of ``boundsConforming``),
``zmin``/``zmax`` (m, in the project's vertical datum), ``srs_horizontal`` and
``srs_vertical`` (EPSG codes where stated).

Licence: US Government public domain (AWS registry entry "USGS 3DEP LiDAR Point Clouds",
https://registry.opendata.aws/usgs-lidar/; USGS terms
https://www.usgs.gov/faqs/what-are-terms-uselicensing-map-services-and-data-national-map).
Attribution: U.S. Geological Survey 3D Elevation Program; EPT conversion by Hobu, Inc.

    python -m planetary_datasets.providers.usgs_3dep_index
"""

from __future__ import annotations

import json
import re
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import xarray as xr
from loguru import logger

BUCKET = "usgs-lidar-public"
STORE_PREFIX = "bkr/obs/terrain/usgs_3dep_lidar_index.icechunk"
LICENSE = "US Government public domain (USGS 3DEP)"
ATTRIBUTION = (
    "U.S. Geological Survey 3D Elevation Program; Entwine Point Tile conversion by Hobu, Inc."
)
SOURCE_URL = "https://registry.opendata.aws/usgs-lidar/"


def list_projects(lister) -> list[str]:
    """Project prefixes (without the trailing slash) from ``lister(prefix) -> [names]``."""
    return sorted(n.strip("/") for n in lister("") if n.strip("/"))


def project_row(name: str, ept: dict | None) -> dict:
    """One index row from a project's parsed ``ept.json`` (None when it has none)."""
    year = re.search(r"(?:^|_)((?:19|20)\d{2})(?:_|$)", name)
    row = {
        "name": name,
        "state": name.split("_")[0],
        "year": int(year.group(1)) if year else 0,
        "ept_url": f"s3://{BUCKET}/{name}/ept.json",
        "has_ept": ept is not None,
        "points": 0,
        "west": np.nan, "south": np.nan, "east": np.nan, "north": np.nan,
        "zmin": np.nan, "zmax": np.nan,
        "srs_horizontal": "", "srs_vertical": "",
    }  # fmt: skip
    if ept is None:
        return row
    b = ept.get("boundsConforming") or ept["bounds"]
    srs = ept.get("srs", {})
    row.update(
        points=int(ept.get("points", 0)),
        zmin=float(b[2]), zmax=float(b[5]),
        srs_horizontal=str(srs.get("horizontal", "")),
        srs_vertical=str(srs.get("vertical", "")),
    )  # fmt: skip
    crs = f"EPSG:{srs['horizontal']}" if srs.get("horizontal") else srs.get("wkt")
    if crs:
        from pyproj import Transformer

        tr = Transformer.from_crs(crs, 4326, always_xy=True)
        xs, ys = tr.transform([b[0], b[3], b[0], b[3]], [b[1], b[1], b[4], b[4]])
        row.update(
            west=float(min(xs)), east=float(max(xs)), south=float(min(ys)), north=float(max(ys))
        )
    return row


def build(names, fetch, workers: int = 16) -> xr.Dataset:
    """Index dataset for ``names`` where ``fetch(name) -> dict | None`` returns the ept.json."""
    with ThreadPoolExecutor(workers) as ex:
        rows = list(ex.map(lambda n: project_row(n, fetch(n)), names))
    cols = {k: [r[k] for r in rows] for k in rows[0]}
    ds = xr.Dataset(
        {
            "name": ("project", np.array(cols["name"], dtype=object)),
            "state": ("project", np.array(cols["state"], dtype=object)),
            "ept_url": ("project", np.array(cols["ept_url"], dtype=object)),
            "srs_horizontal": ("project", np.array(cols["srs_horizontal"], dtype=object)),
            "srs_vertical": ("project", np.array(cols["srs_vertical"], dtype=object)),
            "year": ("project", np.array(cols["year"], dtype="int16")),
            "has_ept": ("project", np.array(cols["has_ept"], dtype=bool)),
            "points": ("project", np.array(cols["points"], dtype="int64")),
            **{
                k: ("project", np.array(cols[k], dtype="float64"), {"units": u})
                for k, u in (
                    ("west", "degrees_east"),
                    ("south", "degrees_north"),
                    ("east", "degrees_east"),
                    ("north", "degrees_north"),
                    ("zmin", "m"),
                    ("zmax", "m"),
                )
            },
        },
        attrs={
            "title": "USGS 3DEP LiDAR point cloud project index (Entwine Point Tiles)",
            "source": "s3://usgs-lidar-public ept.json files",
            "source_url": SOURCE_URL,
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "Conventions": "CF-1.8",
        },
    )  # fmt: skip
    return ds


def s3_access():
    """``(lister, fetch)`` reading the public bucket anonymously."""
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    cli = boto3.client(
        "s3",
        region_name="us-west-2",
        config=Config(
            signature_version=UNSIGNED, user_agent_extra="planetary-datasets (3dep-index)"
        ),
    )

    def lister(prefix):
        out, token = [], None
        while True:
            kw = {
                "Bucket": BUCKET,
                "Prefix": prefix,
                "Delimiter": "/",
                **({"ContinuationToken": token} if token else {}),
            }
            r = cli.list_objects_v2(**kw)
            out += [p["Prefix"][len(prefix) :] for p in r.get("CommonPrefixes", [])]
            token = r.get("NextContinuationToken")
            if not token:
                return out

    def fetch(name):
        try:
            return json.loads(cli.get_object(Bucket=BUCKET, Key=f"{name}/ept.json")["Body"].read())
        except cli.exceptions.NoSuchKey:
            return None

    return lister, fetch


def write_store(repo, ds: xr.Dataset) -> None:
    """Create the store from ``ds``; refuses a repository that already holds data."""
    from planetary_datasets.common.store import has_committed_data

    if has_committed_data(repo):
        raise RuntimeError("store already holds data; the index is written once, never over it")
    session = repo.writable_session("main")
    ds.to_zarr(session.store, mode="w", consolidated=False)
    session.commit(f"USGS 3DEP LiDAR index, {ds.sizes['project']} projects")


def main() -> None:
    from planetary_datasets.config import get_config

    lister, fetch = s3_access()
    names = list_projects(lister)
    logger.info(f"{len(names)} projects")
    ds = build(names, fetch)
    logger.info(f"{int(ds.has_ept.sum())} with ept.json, {int(ds.points.sum()):,} points")
    write_store(get_config().icechunk_repo(STORE_PREFIX), ds)


if __name__ == "__main__":
    main()

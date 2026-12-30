"""Production driver for the Edinburgh building morphology stores.

Run from a checkout of main::

    AWS_PROFILE=default python -m planetary_datasets.providers.virtualized.uk_city_morphology_run \
        --scratch /path/to/scratch

Steps: download the OS OpenMap - Local area zip, archive the footprints, append the LiDAR tile
index, compute each building's height in place (newest phase first, per-phase results cached in
the scratch directory), and archive the heights. Every write refuses to overwrite and is read
back; the tile index append holds the writer claim.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.virtualized import uk_city_morphology as ucm

INDEX_STORE = ucm.STORE_PREFIX


def compute_heights(gdf, tiles: pd.DataFrame, scratch: str, percentile: float = 90.0):
    """Heights for every footprint, newest LiDAR phase first.

    A building keeps the result of the newest phase that gave it a valid pixel. Each phase's
    result is cached as ``heights_phase<n>.parquet`` in ``scratch`` and reused on a re-run.

    Returns:
        ``(heights, skipped_tiles)`` where ``heights`` has :data:`ucm.HEIGHT_COLUMNS`.
    """
    result = pd.DataFrame(
        {
            "ID": gdf["ID"].to_numpy(),
            "phase": np.int8(0),
            "height_pctl_m": np.nan,
            "height_median_m": np.nan,
            "height_max_m": np.nan,
            "n_pixels": np.int64(0),
            "n_negative_pixels": np.int64(0),
        }
    )
    skipped: list[str] = []
    for phase in sorted(tiles["phase"].unique(), reverse=True):
        todo = result["n_pixels"].to_numpy() == 0
        if not todo.any():
            break
        cache = os.path.join(scratch, f"heights_phase{int(phase)}.parquet")
        subset = gdf.loc[todo].reset_index(drop=True)
        if os.path.exists(cache):
            part = pd.read_parquet(cache)
            if part["ID"].tolist() != subset["ID"].tolist():
                raise ValueError(f"{cache} does not match the buildings still to do")
            with open(cache + ".skipped.json") as handle:
                skip = json.load(handle)
        else:
            part = ucm.building_heights(
                subset, tiles[tiles["phase"] == phase].reset_index(drop=True), percentile
            )
            skip = list(part.attrs.get("skipped_tiles", []))
            part.to_parquet(cache, index=False)
            with open(cache + ".skipped.json", "w") as handle:
                json.dump(skip, handle)
        skipped += [f"phase{int(phase)}:{t}" for t in skip]
        got = part["n_pixels"].to_numpy() > 0
        index = np.flatnonzero(todo)[got]
        for column in ucm.HEIGHT_COLUMNS[2:]:
            result.loc[index, column] = part.loc[got, column].to_numpy()
        result.loc[index, "phase"] = np.int8(phase)
        logger.info(f"phase {int(phase)}: {int(got.sum())} of {len(subset)} buildings measured")
    for column, dtype in (("n_pixels", "int64"), ("n_negative_pixels", "int64"), ("phase", "int8")):
        result[column] = result[column].astype(dtype)
    return result, skipped


def readback_footprints(gdf, name: str, config=None) -> None:
    """Check the stored footprints have the same IDs, count and geometry bounds as ``gdf``."""
    import geopandas as gpd

    from planetary_datasets.common.vector_archive import read_archive

    table, _ = read_archive(ucm.FOOTPRINT_PREFIX, name, config)
    back = gpd.GeoDataFrame.from_arrow(table)
    assert len(back) == len(gdf), f"{len(back)} footprints stored, expected {len(gdf)}"
    assert back["ID"].tolist() == gdf["ID"].tolist(), "stored footprint IDs differ"
    assert back.crs is not None and back.crs.to_epsg() == 27700, "stored CRS is not EPSG:27700"
    assert np.array_equal(back.bounds.to_numpy(), gdf.bounds.to_numpy()), "geometries differ"


def run(
    scratch: str,
    area: str = "NT",
    footprint_name: str = "buildings_nt.parquet",
    heights_name: str = "building_heights.parquet",
    writer: str = "uk-city-morphology",
    config=None,
    fs=None,
) -> dict:
    """Run the whole production write and return its counts.

    Returns:
        ``buildings``, ``tiles_listed``, ``tiles_added``, ``heights_written``,
        ``buildings_without_height`` and ``skipped_tiles``.
    """
    from planetary_datasets.common.vector_archive import AlreadyArchived
    from planetary_datasets.config import get_config

    config = config or get_config()
    os.makedirs(scratch, exist_ok=True)
    zip_path = ucm.download_area(area, scratch)
    gdf = ucm.footprints(zip_path)
    if gdf["ID"].duplicated().any():
        raise ValueError("duplicate building ID in the footprints")
    try:
        ucm.write_footprints(gdf, footprint_name, config)
    except AlreadyArchived:
        logger.info(f"{footprint_name} already archived; checking it matches")
    readback_footprints(gdf, footprint_name, config)

    tiles = ucm.list_tiles(fs=fs)
    repo = config.icechunk_repo(INDEX_STORE)
    added = ucm.append_tiles(repo, tiles, writer)
    ucm.readback(repo, tiles)

    heights, skipped = compute_heights(gdf, tiles, scratch)
    ucm.write_heights(heights, heights_name, config)
    measured = int((heights["n_pixels"] > 0).sum())
    return {
        "buildings": len(gdf),
        "tiles_listed": len(tiles),
        "tiles_added": added,
        "heights_written": len(heights),
        "buildings_with_height": measured,
        "buildings_without_height": len(heights) - measured,
        "skipped_tiles": skipped,
    }


def main(argv: list[str] | None = None) -> int:
    """Command line entry point."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scratch", required=True, help="directory for the zip and caches")
    parser.add_argument("--area", default="NT", help="OS 100 km area of the footprints")
    args = parser.parse_args(argv)
    counts = run(args.scratch, args.area)
    for key, value in counts.items():
        print(f"{key}: {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

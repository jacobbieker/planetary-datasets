"""GOFER hourly GOES fire perimeters and active fire lines, in the shared fire layout.

GOES-Observed Fire Event Representation (Liu et al. 2024, ESSD 16:1395; version 0.2)
grows an hourly perimeter for 28 large California fires of 2019-2021 from GOES-16 and
GOES-17 ABI active-fire detections (parallax-corrected), and marks the part of it that is
actively burning. Three variants, each copied as its own source, with a perimeters and
a firelines store::

    bkr/obs/fire/{perimeters,firelines}/gofer.icechunk        GOES-East and -West combined
    bkr/obs/fire/{perimeters,firelines}/gofer_east.icechunk   GOES-16 only
    bkr/obs/fire/{perimeters,firelines}/gofer_west.icechunk   GOES-17 only

The combined variant is the one the paper evaluates and the one to compare with.

Rows follow :mod:`planetary_datasets.fire.schema`:

* Perimeters, from ``fireProg``: ``kind`` ``extent`` (all burned by the end of the hour),
  ``method`` ``satellite_active_fire``. ``time`` is GOFER's ``tUTC``, the end of the
  hour, and ``time_start`` the fire's GOES ignition hour (``fireData.csv``).
  ``area_km2_reported`` is GOFER's ``farea``. Extras: ``src_timestep`` (hours after
  ignition), ``src_perimeter_km`` and ``src_area_percent_of_final``.
* Firelines, from ``cfireLine``: the concurrent active fire line at fire-detection
  confidence above 0.05, which the GOFER README recommends as the default fire line.
  Only hours where the line is active (``fstate`` 1) are kept: in a dormant hour GOFER
  repeats the last active line, which is not a front at that time. Lines at higher
  confidences and the retrospective ``rfireLine`` are not copied; the archive keeps them.

``fire_id`` is ``<year>|<fire name>``, and ``name`` the fire's name. GOFER's ignition
points, half-hourly spread rates and summary tables are not copied.

Source: Zenodo record 14642378 (concept DOI 10.5281/zenodo.8327264), ``GOFER.zip``.
Licence: CC BY 4.0. A one-off copy::

    python -m planetary_datasets.providers.fire.gofer
"""

from __future__ import annotations

import argparse
import pathlib
import sys
import tempfile
import zipfile
from typing import Sequence

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.common.download import download_one
from planetary_datasets.config import get_config
from planetary_datasets.fire import schema, store

RECORD = "14642378"
VERSION = "0.2"
URL = f"https://zenodo.org/records/{RECORD}/files/GOFER.zip?download=1"
MD5 = "8d495af1e4a0ed77df35b5a15d5ebb04"
#: Source name, the variant's folder and its file prefix.
VARIANTS = {
    "gofer": ("GOFER_Combined", "GOFERC"),
    "gofer_east": ("GOFER_East", "GOFERE"),
    "gofer_west": ("GOFER_West", "GOFERW"),
}
#: The fire-detection confidence of the default fire line.
FIRELINE_CONFIDENCE = 0.05


def _fire_ids(gdf) -> np.ndarray:
    return (gdf["fyear"].astype(int).astype(str) + "|" + gdf["fname"].astype(str)).to_numpy()


def ignitions(fire_data: pd.DataFrame) -> dict[str, pd.Timestamp]:
    """Each fire's GOES ignition hour (UTC), by ``fire_id``."""
    ids = fire_data["fyear"].astype(int).astype(str) + "|" + fire_data["fname"].astype(str)
    hours = pd.to_datetime(fire_data["GOESIg_UTC"], format="%Y-%m-%d %H")
    return dict(zip(ids, hours))


def _clean(gdf):
    gdf = gdf.to_crs(4326) if gdf.crs is not None else gdf
    return gdf[gdf.geometry.notna() & ~gdf.geometry.is_empty].reset_index(drop=True)


def perimeter_rows(gdf, started: dict[str, pd.Timestamp]) -> tuple[pd.DataFrame, list]:
    """``fireProg`` polygons as shared-layout columns and polygons."""
    gdf = _clean(gdf)
    ids = _fire_ids(gdf)
    frame = pd.DataFrame(
        {
            "fire_id": ids,
            "name": gdf["fname"].astype(str).to_numpy(),
            "time": pd.to_datetime(gdf["tUTC"]).to_numpy("datetime64[ns]"),
            "time_start": pd.to_datetime([started.get(i) for i in ids]).to_numpy("datetime64[ns]"),
            "kind": schema.PERIMETER_KINDS["extent"],
            "method": schema.METHODS["satellite_active_fire"],
            "area_km2_reported": pd.to_numeric(gdf["farea"]).to_numpy("float64"),
            "src_timestep": pd.to_numeric(gdf["timestep"]).to_numpy("float32"),
            "src_perimeter_km": pd.to_numeric(gdf["fperim"]).to_numpy("float32"),
            "src_area_percent_of_final": pd.to_numeric(gdf["fareaPer"]).to_numpy("float32"),
        }
    )
    return frame, list(gdf.geometry)


def fireline_rows(gdf, started: dict[str, pd.Timestamp]) -> tuple[pd.DataFrame, list]:
    """The default ``cfireLine`` lines, active hours only, as shared-layout columns."""
    keep = np.isclose(gdf["fconf"].astype(float), FIRELINE_CONFIDENCE) & (gdf["fstate"] == 1)
    gdf = _clean(gdf[keep])
    ids = _fire_ids(gdf)
    frame = pd.DataFrame(
        {
            "fire_id": ids,
            "name": gdf["fname"].astype(str).to_numpy(),
            "time": pd.to_datetime(gdf["tUTC"]).to_numpy("datetime64[ns]"),
            "time_start": pd.to_datetime([started.get(i) for i in ids]).to_numpy("datetime64[ns]"),
            "method": schema.METHODS["satellite_active_fire"],
            "src_timestep": pd.to_numeric(gdf["timestep"]).to_numpy("float32"),
            "src_fireline_km": pd.to_numeric(gdf["cflinelen"]).to_numpy("float32"),
        }
    )
    return frame, list(gdf.geometry)


def _attrs(ds, variant: str):
    ds.attrs.update(
        title=f"GOFER v{VERSION} hourly GOES fire perimeters ({VARIANTS[variant][0]})",
        source_product=URL,
        references="Liu et al. 2024, ESSD 16:1395, doi:10.5194/essd-16-1395-2024",
        license="CC-BY-4.0",
        time_note="time = tUTC, the end of the hour; time_start = GOES ignition hour",
    )
    return ds


def write_variant(root: pathlib.Path, variant: str, config=None) -> int:
    """One variant's perimeters and firelines from the unpacked archive; rows written."""
    import pyogrio

    folder, prefix = VARIANTS[variant]
    started = ignitions(pd.read_csv(root / "fireData.csv"))
    written = 0
    for layer, shape, rows, build in (
        ("perimeters", "fireProg", perimeter_rows, schema.perimeters_dataset),
        ("firelines", "cfireLine", fireline_rows, schema.firelines_dataset),
    ):
        repo = store.repo(layer, variant, config)
        if VERSION in store.written(repo):
            continue
        frame, geoms = rows(
            pyogrio.read_dataframe(root / folder / f"{prefix}_{shape}.shp"), started
        )
        ds = _attrs(build(frame, geoms, variant), variant)
        if store.write(repo, ds, VERSION, f"{variant} {layer}"):
            logger.info(f"{variant} {layer}: {len(frame):,} row(s)")
            written += len(frame)
    return written


def _md5(path: pathlib.Path) -> str:
    import hashlib

    digest = hashlib.md5(usedforsecurity=False)  # matches the published checksum
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def run(config=None, variants: Sequence[str] = tuple(VARIANTS), temp_dir=None) -> int:
    """Download the archive and copy every variant not yet written; rows written."""
    config = config or get_config()
    todo = [
        v
        for v in variants
        if any(
            VERSION not in store.written(store.repo(layer, v, config))
            for layer in ("perimeters", "firelines")
        )
    ]
    if not todo:
        return 0
    with tempfile.TemporaryDirectory(dir=temp_dir) as tmp:
        path = download_one(URL, pathlib.Path(tmp) / "GOFER.zip", retries=5, timeout=600)
        if path is None:
            raise RuntimeError(f"could not download {URL}")
        if _md5(path) != MD5:
            raise RuntimeError(f"{URL}: checksum differs from Zenodo's")
        with zipfile.ZipFile(path) as zf:
            members = [m for m in zf.namelist() if m.startswith("GOFER/")]
            zf.extractall(tmp, members)
        return sum(write_variant(pathlib.Path(tmp) / "GOFER", v, config) for v in todo)


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy every variant not yet written."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--variant", choices=sorted(VARIANTS), action="append")
    args = parser.parse_args(argv)
    written = run(get_config(), args.variant or tuple(VARIANTS))
    logger.info(f"gofer: done, {written:,} row(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

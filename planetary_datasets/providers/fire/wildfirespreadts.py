"""WildfireSpreadTS, the daily next-day fire-spread benchmark, as one store of per-fire cubes.

WildfireSpreadTS (Gerard, Zhao and Sullivan 2023, NeurIPS Datasets and Benchmarks;
Zenodo 8006177, v1.0) is 607 western-US fires of 2018-2021 (GlobFire events), each a
daily stack of 23 co-registered 375 m layers: VIIRS reflectances and the day's VIIRS
active fire, vegetation indices, GRIDMET weather, terrain, drought index, land cover and
GFS forecasts. It is a model-input benchmark rather than an observation of the fire, so it
is kept whole and as published, not mapped onto the shared fire layers::

    bkr/obs/fire/benchmarks/wildfirespreadts.icechunk

One group per fire, ``<year>/fire_<GlobFire id>`` as in the archive, each an xarray
dataset over ``time`` (the day, 00:00), ``y`` and ``x`` (cell centres, metres, in UTM
zone 10N, EPSG:32610, which the dataset uses for every fire; ``crs`` is its CF grid
mapping) with the 23 layers as float32 variables named after the archive's band names
(lower case, ``_`` for spaces). Each fire is one chunk per variable. The root's
``partitions_written`` attribute lists the fires written.

The 18th band is ``total_precipitation_surface_sum`` in the 2018 files and
``..._last`` from 2019 on; it is stored as ``total_precipitation_surface`` with the
file's own name in its ``src_band_name`` attribute. ``active_fire`` is, as in the
archive, the VIIRS detection time as ``hhmm`` (NaN where no fire was detected); the
benchmark's code takes it to be the day's detections, low-confidence ones dropped.

Licence: CC BY 4.0. A one-off copy; ``--archive`` reads an already downloaded
``WildfireSpreadTS.zip`` (48 GB) instead of downloading it::

    python -m planetary_datasets.providers.fire.wildfirespreadts --archive /path/to/zip
"""

from __future__ import annotations

import argparse
import collections
import pathlib
import re
import sys
import tempfile
import zipfile
from typing import Sequence

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.config import get_config
from planetary_datasets.fire import schema

SOURCE = "wildfirespreadts"
PREFIX = f"{schema.STORE_ROOT}/benchmarks/{SOURCE}.icechunk"
URL = "https://zenodo.org/records/8006177/files/WildfireSpreadTS.zip?download=1"
EPSG = 32610
CELL_M = 375.0
_MEMBER = re.compile(r"(?:^|/)(\d{4}/fire_\d+)/(\d{4}-\d{2}-\d{2})\.tif$")
#: Band names that differ between years, and the variable they are stored as.
RENAMED = {
    "total_precipitation_surface_sum": "total_precipitation_surface",
    "total_precipitation_surface_last": "total_precipitation_surface",
}


def variable_name(band: str) -> str:
    """The variable a band is stored as."""
    name = re.sub(r"[^0-9a-z]+", "_", band.strip().lower()).strip("_")
    return RENAMED.get(name, name)


def fires_in(names: Sequence[str]) -> dict[str, list[tuple[pd.Timestamp, str]]]:
    """The archive's fires (``<year>/fire_<id>``), each with its days and members, in order."""
    fires: dict[str, list] = collections.defaultdict(list)
    for name in names:
        match = _MEMBER.search(name)
        if match:
            fires[match.group(1)].append((pd.Timestamp(match.group(2)), name))
    return {fire: sorted(days) for fire, days in sorted(fires.items())}


def _crs_attrs() -> dict:
    from pyproj import CRS

    crs = CRS.from_epsg(EPSG)
    attrs = crs.to_cf()
    attrs["crs_wkt"] = crs.to_wkt()
    return attrs


def fire_dataset(fire: str, days: Sequence[tuple[pd.Timestamp, bytes]]) -> xr.Dataset:
    """One fire's daily images (GeoTIFF bytes by day) as a dataset; all must share a grid."""
    import rasterio

    grid = None
    stack, names, bands = [], None, None
    for day, data in days:
        with rasterio.MemoryFile(data) as memfile, memfile.open() as src:
            if src.crs is None or src.crs.to_epsg() != EPSG or src.res != (CELL_M, CELL_M):
                raise ValueError(f"{fire} {day:%Y-%m-%d}: not on the {CELL_M:g} m EPSG:{EPSG} grid")
            here = (src.transform, src.shape)
            if grid is None:
                grid = here
                bands = list(src.descriptions)
                names = [variable_name(b) for b in bands]
                if len(set(names)) != len(names) or None in src.descriptions:
                    raise ValueError(f"{fire}: unnamed or repeated bands {bands}")
            elif here != grid or [variable_name(b) for b in src.descriptions] != names:
                raise ValueError(f"{fire} {day:%Y-%m-%d}: grid or bands differ from its first day")
            stack.append(src.read().astype("float32"))
    transform, (ny, nx) = grid
    cube = np.stack(stack)  # time, band, y, x
    x = transform.c + (np.arange(nx) + 0.5) * transform.a
    y = transform.f + (np.arange(ny) + 0.5) * transform.e
    data_vars = {
        name: (
            ("time", "y", "x"),
            cube[:, i],
            {"grid_mapping": "crs", "src_band_name": band, "long_name": band},
        )
        for i, (name, band) in enumerate(zip(names, bands))
    }
    if "active_fire" in data_vars:
        data_vars["active_fire"][2]["comment"] = "VIIRS detection time as hhmm; NaN where none"
    ds = xr.Dataset(
        data_vars,
        coords={
            "time": ("time", [d.to_datetime64() for d, _ in days], {"long_name": "day"}),
            "x": ("x", x, {"units": "m", "standard_name": "projection_x_coordinate"}),
            "y": ("y", y, {"units": "m", "standard_name": "projection_y_coordinate"}),
        },
        attrs={"fire": fire, "source": SOURCE},
    )
    ds["crs"] = xr.Variable((), np.int32(0), attrs=_crs_attrs())
    return ds


def _encoding(ds: xr.Dataset) -> dict:
    encoding = {
        name: {"chunks": ds[name].shape, "fill_value": np.float32(np.nan)}
        for name in ds.data_vars
        if name != "crs"
    }
    encoding["time"] = {"units": "days since 2000-01-01", "dtype": "int32"}
    return encoding


def written(repo: icechunk.Repository) -> set[str]:
    """Fires the store holds."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (FileNotFoundError, zarr.errors.GroupNotFoundError):
        return set()
    return set(group.attrs.get(multidim.LEDGER_ATTR, []))


def write_fire(repo: icechunk.Repository, fire: str, ds: xr.Dataset) -> bool:
    """One fire's group and its ledger entry, in one commit; False if already written."""
    done = written(repo)
    if fire in done:
        return False
    session = repo.writable_session("main")
    ds.to_zarr(
        session.store,
        group=fire,
        mode="w",
        consolidated=False,
        zarr_format=3,
        encoding=_encoding(ds),
    )
    root = zarr.open_group(session.store, mode="a")
    root.attrs.update(
        {
            multidim.LEDGER_ATTR: sorted(done | {fire}),
            "title": "WildfireSpreadTS v1.0, daily 375 m next-day fire-spread benchmark",
            "references": "Gerard, Zhao and Sullivan 2023, NeurIPS Datasets and Benchmarks",
            "source_product": URL,
            "license": "CC-BY-4.0",
            "source": SOURCE,
        }
    )
    session.commit(f"{SOURCE}: {fire} ({ds.sizes['time']} days)")
    return True


def run(archive: pathlib.Path | None = None, config=None, temp_dir=None) -> int:
    """Copy every fire of the archive not written yet; fires written."""
    repo = (config or get_config()).icechunk_repo(PREFIX)
    done = written(repo)
    with tempfile.TemporaryDirectory(dir=temp_dir) as tmp:
        if archive is None:
            archive = download_one(
                URL, pathlib.Path(tmp) / "WildfireSpreadTS.zip", retries=8, timeout=3600
            )
            if archive is None:
                raise RuntimeError(f"could not download {URL}")
        with zipfile.ZipFile(archive) as zf:
            fires = fires_in(zf.namelist())
            count = 0
            for fire, days in fires.items():
                if fire in done:
                    continue
                ds = fire_dataset(fire, [(day, zf.read(member)) for day, member in days])
                count += write_fire(repo, fire, ds)
                logger.info(
                    f"{SOURCE}: {fire}, {len(days)} days ({count + len(done)}/{len(fires)})"
                )
    return count


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy every fire not yet written."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--archive", type=pathlib.Path, help="an already downloaded zip")
    args = parser.parse_args(argv)
    written_now = run(args.archive, get_config())
    logger.info(f"{SOURCE}: done, {written_now} fire(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""MODIS aerosol granule indexes (MOD04_L2, MYD04_L2, MCD19A2), read in place by byte range.

The Dark Target / Deep Blue swath files (MOD04_L2, MYD04_L2; 5-minute granules, 10 km) and the
MAIAC land aerosol tiles (MCD19A2; daily 1 km sinusoidal tiles) are HDF4 files whose arrays
are one zlib chunk each, and whose size varies from granule to granule (an along-track length
of 203 or 204 rows; 1 to 8 orbits per tile and day). Those cannot be stacked as Icechunk
references without padding, so nothing is mirrored and nothing is padded or dropped. Instead:

* :func:`index_day` / :func:`append_day` keep a small granule index, one row per file, in
  ``bkr/polar/mod04_l2_index.icechunk``, ``myd04_l2_index.icechunk`` and
  ``mcd19a2_index.icechunk`` (granule name, start, end, size, footprint box, tile for MCD19A2,
  array shape of the product's reference array, Earthdata link; ascending in ``time``).
* :func:`open_granule` reads one granule in place by byte range through the Earthdata login
  (``~/.netrc`` or ``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD``): VirtualiZarr's HDF4 parser
  locates every chunk and xarray reads the granule through it, every source array as
  published (fills unmasked, nothing scaled).

Shapes: ``shape0``..``shape2`` hold the shape of the collection's reference array
(``Longitude`` for MOD04/MYD04, ``Optical_Depth_055`` for MCD19A2), ``-1`` for axes the array
does not have. Every row is written with its true shape: each granule's metadata is read by byte
range (about a second each, in a thread pool), and :func:`append_day` refuses a day whose shapes
were not read. A granule that cannot be read stops the day (nothing partial is written).

Licence: NASA EOSDIS open data, freely available with citation; reading needs an Earthdata
login. Citations: Levy, R., Hsu, C. MODIS Atmosphere L2 Aerosol Product, NASA MODIS Adaptive
Processing System, doi:10.5067/MODIS/MOD04_L2.061 and MYD04_L2.061; Lyapustin, A., Wang, Y.
MODIS/Terra+Aqua Land Aerosol Optical Depth Daily L2G Global 1 km SIN Grid V061, NASA LP DAAC,
doi:10.5067/MODIS/MCD19A2.061.

    python -m planetary_datasets.providers.polar.modis_aerosol_index --collection mod04 \
        --start 2024-06-01 --end 2024-06-30
"""

from __future__ import annotations

import argparse
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.earthdata import EarthdataHttpStore, granules
from planetary_datasets.common.period_index import append_period
from planetary_datasets.providers.polar.smap_l2 import _box, _naive

#: Collection key -> (CMR short name, version, index store, first day, reference array).
COLLECTIONS = {
    "mod04": ("MOD04_L2", "6.1", "bkr/polar/mod04_l2_index.icechunk", "2000-02-24", "Longitude"),
    "myd04": ("MYD04_L2", "6.1", "bkr/polar/myd04_l2_index.icechunk", "2002-07-04", "Longitude"),
    "mcd19a2": (
        "MCD19A2",
        "061",
        "bkr/polar/mcd19a2_index.icechunk",
        "2000-02-24",
        "Optical_Depth_055",
    ),
}
LICENSE = (
    "NASA EOSDIS open data: freely, openly, and fully available to use without restrictions, "
    "provided that you cite the data; reading needs an Earthdata login"
)
_DOIS = {
    "mod04": "10.5067/MODIS/MOD04_L2.061",
    "myd04": "10.5067/MODIS/MYD04_L2.061",
    "mcd19a2": "10.5067/MODIS/MCD19A2.061",
}
_TILE = re.compile(r"\.h(?P<h>\d{2})v(?P<v>\d{2})\.")
WORKERS = 16


def attrs_for(collection: str) -> dict:
    """Store attributes of one collection's index."""
    short_name, version, _, _, reference = COLLECTIONS[collection]
    doi = _DOIS[collection]
    return {
        "title": f"{short_name} v{version} granule index",
        "source": f"NASA {short_name} v{version} (granule index only; no data copied)",
        "source_url": f"https://doi.org/{doi}",
        "doi": doi,
        "collection": f"{short_name} v{version}",
        "reference_array": reference,
        "license": LICENSE,
        "attribution": f"NASA {short_name} version {version}, doi:{doi}",
        "time_axis": "granule start, ascending; MCD19A2 tiles of one day share a start",
    }


def _link(entry: dict[str, Any]) -> str:
    """The HTTPS data link of a CMR entry (an ``.hdf`` file)."""
    for item in entry["links"]:
        if item["href"].startswith("https://") and item["href"].endswith(".hdf"):
            if "/data#" in item.get("rel", "") or "data" in item.get("rel", ""):
                return item["href"]
    return next(i["href"] for i in entry["links"] if i["href"].endswith(".hdf"))


def split_href(href: str) -> tuple[str, str]:
    """``(root, key)`` of a data link: the host plus bucket, and the object key."""
    scheme, _, rest = href.partition("://")
    host, _, path = rest.partition("/")
    bucket, _, key = path.partition("/")
    return f"{scheme}://{host}/{bucket}", key


def _registry(href: str, store: Any | None = None):
    from obspec_utils.registry import ObjectStoreRegistry

    root, _ = split_href(href)
    return ObjectStoreRegistry({root: store or EarthdataHttpStore(root)})


def reference_shape(href: str, collection: str, store: Any | None = None) -> tuple[int, int, int]:
    """Shape of the collection's reference array in one granule, padded with -1 to three axes."""
    import virtualizarr as vz

    shape = (
        vz.parsers.HDF4Parser()(href, _registry(href, store))
        ._group.arrays[COLLECTIONS[collection][4]]
        .shape
    )
    return tuple([*shape, -1, -1, -1][:3])


def index_day(
    day: pd.Timestamp,
    collection: str,
    entries=None,
    shapes: bool = True,
    store: Any | None = None,
    workers: int = WORKERS,
) -> xr.Dataset:
    """One day's granules as an index dataset sorted by start (whole seconds).

    With ``shapes=False`` the shape columns are all ``-1`` (unread); such a dataset can be
    looked at but :func:`append_day` refuses to store it.
    """
    short_name, version, _, _, _ = COLLECTIONS[collection]
    day = pd.Timestamp(day).normalize()
    entries = (
        list(granules(short_name, version, day, day + pd.Timedelta(days=1)))
        if entries is None
        else entries
    )
    rows = []
    for entry in entries:
        name = entry["producer_granule_id"]
        tile = _TILE.search(name)
        west, south, east, north = _box(entry.get("polygons"))
        rows.append(
            (
                _naive(entry["time_start"]).floor("s"),
                _naive(entry["time_end"]).floor("s"),
                name.removesuffix(".hdf"),
                int(tile["h"]) if tile else -1,
                int(tile["v"]) if tile else -1,
                float(entry.get("granule_size", np.nan)),
                west,
                south,
                east,
                north,
                _link(entry),
            )
        )
    if not rows:
        raise ValueError(f"no {collection} granules on {day:%Y-%m-%d}")
    frame = pd.DataFrame(
        rows,
        columns="time end_time granule h v size_mb west south east north href".split(),
    ).sort_values(["time", "granule"])
    if shapes:
        with ThreadPoolExecutor(workers) as pool:
            found = list(
                pool.map(lambda h: reference_shape(h, collection, store), frame["href"].tolist())
            )
    else:
        found = [(-1, -1, -1)] * len(frame)
    shape = np.array(found, dtype="int32").reshape(len(frame), 3)
    ds = xr.Dataset(
        {
            "end_time": ("time", frame["end_time"].to_numpy("datetime64[ns]")),
            "granule": ("time", frame["granule"].to_numpy().astype("<U80")),
            "tile_h": ("time", frame["h"].to_numpy().astype("int16")),
            "tile_v": ("time", frame["v"].to_numpy().astype("int16")),
            "size_mb": ("time", frame["size_mb"].to_numpy().astype("float32")),
            "west": ("time", frame["west"].to_numpy().astype("float64")),
            "south": ("time", frame["south"].to_numpy().astype("float64")),
            "east": ("time", frame["east"].to_numpy().astype("float64")),
            "north": ("time", frame["north"].to_numpy().astype("float64")),
            "shape0": ("time", shape[:, 0]),
            "shape1": ("time", shape[:, 1]),
            "shape2": ("time", shape[:, 2]),
            "href": ("time", frame["href"].to_numpy().astype("<U240")),
        },
        coords={"time": frame["time"].to_numpy("datetime64[ns]")},
    )
    ds.attrs = attrs_for(collection)
    return ds


def _stored_group(repo):
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        return zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return None


def append_day(
    repo,
    day: pd.Timestamp,
    collection: str,
    entries=None,
    store: Any | None = None,
    now=None,
    workers: int = WORKERS,
) -> int:
    """Append one day of granules through ``period_index.append_period`` (idempotent).

    Returns:
        Granules added.
    """
    day = pd.Timestamp(day).normalize()
    try:
        ds = index_day(day, collection, entries, True, store, workers)
    except ValueError:
        logger.info(f"{collection}: no granules on {day:%Y-%m-%d}")
        return 0
    if (ds["shape0"].values < 0).any():
        raise ValueError(f"{collection} {day:%Y-%m-%d}: granule shapes were not read")
    group = _stored_group(repo)
    if group is not None:
        for name in ds.data_vars:
            if name in group and ds[name].dtype.kind == "f" and group[name].dtype != ds[name].dtype:
                ds[name] = ds[name].astype(group[name].dtype)
        ds.attrs["revisions"] = list(group.attrs.get("revisions", []))
    return append_period(
        repo,
        ds,
        f"{day:%Y-%m-%d}",
        day + pd.Timedelta(days=1),
        "granule",
        f"{collection} index {day:%Y-%m-%d}",
        period_start=day,
        now=now,
    )


def open_granule(href: str, store: Any | None = None) -> xr.Dataset:
    """One granule, every array as published, read by byte range through the Earthdata login.

    Args:
        href: The ``href`` of an index row.
        store: An object store reading the link's host and bucket; defaults to an
            :class:`~planetary_datasets.common.earthdata.EarthdataHttpStore`.

    Returns:
        The dataset; arrays load lazily, a chunk at a time.
    """
    import virtualizarr as vz

    manifest = vz.parsers.HDF4Parser()(href, _registry(href, store))
    ds = xr.open_zarr(
        manifest, consolidated=False, zarr_format=3, mask_and_scale=False, chunks=None
    )
    ds.attrs["granule"] = href.rsplit("/", 1)[-1]
    return ds


def main(argv: Sequence[str] | None = None) -> None:
    """Append the index of every day from ``--start`` to ``--end``, oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--collection", choices=sorted(COLLECTIONS), required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--workers", type=int, default=WORKERS, help="threads reading shapes")
    args = parser.parse_args(argv)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(COLLECTIONS[args.collection][2])
    for day in pd.date_range(args.start, args.end, freq="D"):
        added = append_day(repo, day, args.collection, workers=args.workers)
        logger.info(f"{args.collection} index {day:%Y-%m-%d}: {added}")


if __name__ == "__main__":
    main()

"""MODIS and VIIRS aerosol granule indexes, read in place by byte range.

Collections: MOD04_L2, MYD04_L2 and MCD19A2 (HDF4), and the VIIRS Deep Blue (``aerdb_*``) and
Dark Target (``aerdt_*``) 6-minute swaths of Suomi NPP, NOAA-20 and NOAA-21 (netCDF4/HDF5,
~402 or 404 rows along track, so they cannot be stacked either). The VIIRS indexes are
``bkr/polar/viirs_aerdb_<platform>_index.icechunk`` and ``viirs_aerdt_<platform>_index.icechunk``;
``aerdb_snpp_v2`` and ``aerdb_noaa20_v2`` index Deep Blue version 2, which CMR holds beside 2.1
(each version its own store; AERDB SNPP 2.1 only starts 2026-06-12);
``open_granule(href, group=...)`` reads a granule, AERDT's ``geolocation_data`` and
``geophysical_data`` being groups.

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
were not read. A server error stops the day (nothing partial is written).

A granule the source lists but refuses to serve (HTTP 401, 403, 404 or 410) is tried 3 times,
then recorded in the store attribute ``unreadable_granules`` (granule id, href, status, first
and last seen, attempts) and left out of the day's rows; the day is complete without it. More
than 1% of a day's new granules unreadable stops the day as before. :func:`retry_unreadable`
tries the ledgered granules again on every run; one that becomes readable is appended to the
late store (``<index>_late.icechunk``) with a revisions note, never out of order on the main
axis. :func:`verify_day` leaves ledgered granules out of its missing list, and
:func:`ledgered_granules` lists them.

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
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Sequence

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common import earthdata
from planetary_datasets.common.earthdata import EarthdataHttpStore, granules
from planetary_datasets.common.period_index import (
    append_period,
    read_ledger,
    record_empty,
    stored_ids,
)
from planetary_datasets.providers.polar.smap_l2 import _naive
from planetary_datasets.providers.virtualized import viirs_aerdb, viirs_aerdt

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
#: File format and suffix of the collections that are not HDF4 ``.hdf``.
SUFFIXES: dict[str, str] = {}
for _product, _module, _reference in (
    ("aerdb", viirs_aerdb, "Latitude"),
    ("aerdt", viirs_aerdt, "geolocation_data/latitude"),
):
    for _platform, (_short, _first) in _module.PLATFORMS.items():
        COLLECTIONS[f"{_product}_{_platform}"] = (
            _short,
            viirs_aerdb.VERSION,
            f"bkr/polar/viirs_{_product}_{_platform}_index.icechunk",
            _first,
            _reference,
        )
        SUFFIXES[f"{_product}_{_platform}"] = ".nc"
#: CMR holds AERDB SNPP version 2.1 only from 2026-06-12 (not from the platform's first day).
_FIRST_V21 = {"aerdb_snpp": "2026-06-12"}
for _key, _day in _FIRST_V21.items():
    COLLECTIONS[_key] = (*COLLECTIONS[_key][:3], _day, COLLECTIONS[_key][4])
#: Deep Blue version 2, which CMR holds beside 2.1 (SNPP from 2012-03-04, NOAA-20 from
#: 2018-02-17). A version is its own index store: versions are never mixed on one time axis.
for _platform, _day in (("snpp", "2012-03-04"), ("noaa20", "2018-02-17")):
    COLLECTIONS[f"aerdb_{_platform}_v2"] = (
        viirs_aerdb.PLATFORMS[_platform][0],
        "2",
        f"bkr/polar/viirs_aerdb_{_platform}_v2_index.icechunk",
        _day,
        "Latitude",
    )
    SUFFIXES[f"aerdb_{_platform}_v2"] = ".nc"
LICENSE = (
    "NASA EOSDIS open data: freely, openly, and fully available to use without restrictions, "
    "provided that you cite the data; reading needs an Earthdata login"
)
_DOIS = {
    "mod04": "10.5067/MODIS/MOD04_L2.061",
    "myd04": "10.5067/MODIS/MYD04_L2.061",
    "mcd19a2": "10.5067/MODIS/MCD19A2.061",
    **{
        key: f"10.5067/VIIRS/{COLLECTIONS[key][0]}.{'002' if COLLECTIONS[key][1] == '2' else '021'}"
        for key in SUFFIXES
    },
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
        "time_axis": "granule start, non-decreasing (MCD19A2 tiles of one day share a start); "
        "the key of a row is (time, granule)",
        **(
            {
                "other_version": "AERDB version "
                f"{'2.1' if version == '2' else '2'} of this platform is indexed in its own store "
                f"({COLLECTIONS[_other(collection)][2]}); versions are never mixed on one axis"
            }
            if _other(collection) in COLLECTIONS
            else {}
        ),
        "collection_version": "as published by CMR: "
        + (
            "061"
            if collection == "mcd19a2"
            else version
            if collection in SUFFIXES
            else "6.1 (Collection 6.1)"
        ),
    }


def _other(collection: str) -> str:
    """The key of the same Deep Blue platform's other version (``aerdb_snpp`` <-> ``_v2``)."""
    return collection.removesuffix("_v2") if collection.endswith("_v2") else f"{collection}_v2"


def _link(entry: dict[str, Any], suffix: str = ".hdf") -> str:
    """The HTTPS data link of a CMR entry (a file ending in ``suffix``)."""
    for item in entry["links"]:
        if item["href"].startswith("https://") and item["href"].endswith(suffix):
            if "/data#" in item.get("rel", "") or "data" in item.get("rel", ""):
                return item["href"]
    return next(i["href"] for i in entry["links"] if i["href"].endswith(suffix))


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


def _manifest_group(href: str, store: Any | None = None):
    """The granule as a zarr group read through VirtualiZarr's HDF parser (byte ranges)."""
    import virtualizarr as vz
    import zarr

    parser = vz.parsers.HDFParser() if href.endswith(".nc") else vz.parsers.HDF4Parser()
    manifest = parser(href, _registry(href, store))
    return manifest, zarr.open_group(manifest, mode="r")


def reference_shape(href: str, collection: str, store: Any | None = None) -> tuple[int, int, int]:
    """Shape of the collection's reference array in one granule, padded with -1 to three axes."""
    _, group = _manifest_group(href, store)
    shape = group[COLLECTIONS[collection][4]].shape
    return tuple([*shape, -1, -1, -1][:3])


class NoGranules(Exception):
    """The source lists no granules for the day."""


#: Widths of the fixed-width string columns; a longer value is refused, never cut.
GRANULE_WIDTH = 80
HREF_WIDTH = 240
#: Days after a day's end before it is indexed, so the source has listed all its granules.
SETTLE = pd.Timedelta(days=3)
UNREADABLE_ATTR = "unreadable_granules"
UNREADABLE_STATUSES = (401, 403, 404, 410)
UNREADABLE_ATTEMPTS = 3
#: Largest fraction of a day's new granules that may be unreadable before the day stops.
UNREADABLE_LIMIT = 0.01
CONFLICTS = (icechunk.ConflictError, icechunk.RebaseFailedError)
#: Seconds to wait before asking CMR again about a day it listed nothing for.
RETRY_DELAY = 30.0


def _cmr_hits(collection: str, day: pd.Timestamp) -> int:
    """Granule count CMR reports for the day through a second query form (``CMR-Hits``)."""
    import requests

    short_name, version, *_ = COLLECTIONS[collection]
    reply = requests.get(
        earthdata.CMR_GRANULES,
        params={
            "short_name": short_name,
            "version": version,
            "temporal": f"{day:%Y-%m-%dT00:00:00Z},{day:%Y-%m-%dT23:59:59Z}",
            "page_size": 1,
        },
        timeout=120,
    )
    reply.raise_for_status()
    return int(reply.headers["CMR-Hits"])


def _confirm_empty(day: pd.Timestamp, collection: str) -> bool:
    """True only if a second look, after a pause, and the hits count both say no granules."""
    time.sleep(RETRY_DELAY)
    try:
        index_day(day, collection)
    except NoGranules:
        return _cmr_hits(collection, day) == 0
    return False


def _rings(polygons) -> list[list[tuple[float, float]]]:
    """Exterior rings of CMR polygons as ``(lat, lon)`` pairs (holes are ignored)."""
    rings = []
    for polygon in polygons or []:
        text = polygon[0] if isinstance(polygon, (list, tuple)) else polygon
        values = [float(v) for v in str(text).split()]
        if len(values) >= 6:
            rings.append(list(zip(values[0::2], values[1::2])))
    return rings


def _winding(ring: list[tuple[float, float]]) -> float:
    """Net longitude travelled round a ring, in degrees: about +-360 if it encloses a pole."""
    lon = np.array([p[1] for p in ring])
    step = (np.diff(lon, append=lon[:1]) + 180.0) % 360.0 - 180.0
    return float(step.sum())


def footprint_box(polygons) -> tuple[float, float, float, float]:
    """``(west, south, east, north)`` covering CMR polygons, NaN when there are none.

    CMR rings run counter-clockwise seen from outside the sphere. A ring that encloses a pole
    winds a full turn in longitude, and the sign of the turn says which pole: positive (longitude
    increasing) is the north pole, negative the south. Such a ring gets all longitudes and
    reaches its pole; opposite rings of one footprint keep both poles. A ring across the
    antimeridian gets western longitudes +360, so ``east`` may exceed 180; rings of one
    footprint are brought into the same frame before they are combined.
    """
    rings = _rings(polygons)
    if not rings:
        return (np.nan,) * 4
    west, south, east, north = [], [], [], []
    poles = set()
    shifted = False
    for ring in rings:
        lat = np.array([p[0] for p in ring])
        lon = np.array([p[1] for p in ring])
        south.append(lat.min())
        north.append(lat.max())
        turn = _winding(ring)
        if abs(turn) > 180.0:
            poles.add("north" if turn > 0 else "south")
            continue
        if lon.max() - lon.min() > 180:
            lon = np.where(lon < 0, lon + 360, lon)
            shifted = True
        west.append(lon.min())
        east.append(lon.max())
    if shifted:
        # a ring wholly in the western hemisphere joins the shifted frame
        west = [w + 360 if e < 0 else w for w, e in zip(west, east)]
        east = [e + 360 if e < 0 else e for e in east]
    low = -90.0 if "south" in poles else float(min(south))
    high = 90.0 if "north" in poles else float(max(north))
    if poles:
        return -180.0, low, 180.0, high
    return float(min(west)), low, float(max(east)), high


def _check_width(name: str, value: str, width: int) -> str:
    if len(value) > width:
        raise ValueError(f"{name} {value!r} is longer than the {width} characters stored")
    return value


def index_day(day: pd.Timestamp, collection: str, entries=None) -> xr.Dataset:
    """One day's granules as an index dataset sorted by (start, name); shapes are unread (-1).

    Raises:
        NoGranules: The source lists no granule for the day.
    """
    short_name, version, _, _, _ = COLLECTIONS[collection]
    suffix = SUFFIXES.get(collection, ".hdf")
    day = pd.Timestamp(day).normalize()
    entries = (
        list(granules(short_name, version, day, day + pd.Timedelta(days=1)))
        if entries is None
        else entries
    )
    rows = []
    seen: set[str] = set()
    duplicates = 0
    for entry in entries:
        name = entry["producer_granule_id"]
        if name in seen:
            duplicates += 1
            continue
        seen.add(name)
        tile = _TILE.search(name)
        west, south, east, north = footprint_box(entry.get("polygons"))
        rows.append(
            (
                _naive(entry["time_start"]).floor("s"),
                _naive(entry["time_end"]).floor("s"),
                _check_width("granule", name.removesuffix(suffix), GRANULE_WIDTH),
                int(tile["h"]) if tile else -1,
                int(tile["v"]) if tile else -1,
                float(entry.get("granule_size", np.nan)),
                west,
                south,
                east,
                north,
                _check_width("href", _link(entry, suffix), HREF_WIDTH),
            )
        )
    if duplicates:
        logger.warning(f"{collection} {day:%Y-%m-%d}: CMR listed {duplicates} granule(s) twice")
    if not rows:
        raise NoGranules(f"no {collection} granules on {day:%Y-%m-%d}")
    frame = pd.DataFrame(
        rows,
        columns="time end_time granule h v size_mb west south east north href".split(),
    ).sort_values(["time", "granule"])
    unread = np.full(len(frame), -1, dtype="int32")
    ds = xr.Dataset(
        {
            "end_time": ("time", frame["end_time"].to_numpy("datetime64[ns]")),
            "granule": ("time", frame["granule"].to_numpy().astype(f"<U{GRANULE_WIDTH}")),
            "tile_h": ("time", frame["h"].to_numpy().astype("int16")),
            "tile_v": ("time", frame["v"].to_numpy().astype("int16")),
            "size_mb": ("time", frame["size_mb"].to_numpy().astype("float32")),
            "west": ("time", frame["west"].to_numpy().astype("float64")),
            "south": ("time", frame["south"].to_numpy().astype("float64")),
            "east": ("time", frame["east"].to_numpy().astype("float64")),
            "north": ("time", frame["north"].to_numpy().astype("float64")),
            "shape0": ("time", unread.copy()),
            "shape1": ("time", unread.copy()),
            "shape2": ("time", unread.copy()),
            "href": ("time", frame["href"].to_numpy().astype(f"<U{HREF_WIDTH}")),
        },
        coords={"time": frame["time"].to_numpy("datetime64[ns]")},
    )
    ds.attrs = attrs_for(collection)
    return ds


def _shape_or_status(href: str, collection: str, store: Any | None) -> tuple | int:
    """The reference shape, or the HTTP status when the source refuses the file 3 times.

    Server errors and anything else propagate: only 401/403/404/410 are taken as "unreadable".
    """
    for attempt in range(1, UNREADABLE_ATTEMPTS + 1):
        try:
            return reference_shape(href, collection, store)
        except earthdata.EarthdataHTTPError as exc:
            if exc.status not in UNREADABLE_STATUSES:
                raise
            if attempt == UNREADABLE_ATTEMPTS:
                return exc.status
            time.sleep(min(RETRY_DELAY, 2.0) * 2 ** (attempt - 1))
    raise AssertionError("unreachable")


def fill_shapes(
    ds: xr.Dataset,
    collection: str,
    rows: np.ndarray | None = None,
    store: Any | None = None,
    workers: int = WORKERS,
    unreadable: dict | None = None,
) -> xr.Dataset:
    """``ds`` with the shape columns read from the files of ``rows`` (a boolean mask; all).

    With ``unreadable`` given, a file the source refuses (401/403/404/410 three times in a row)
    is recorded there as ``granule -> {"href", "status", "attempts"}`` and keeps shape ``-1``;
    without it that error propagates.
    """
    rows = np.ones(ds.sizes["time"], dtype=bool) if rows is None else np.asarray(rows)
    index = np.flatnonzero(rows)
    hrefs = ds["href"].values[index].tolist()
    reader = (
        (lambda h: _shape_or_status(h, collection, store))
        if unreadable is not None
        else (lambda h: reference_shape(h, collection, store))
    )
    with ThreadPoolExecutor(workers) as pool:
        found = list(pool.map(reader, hrefs))
    out = ds.copy(deep=True)
    shapes = []
    for position, shape in zip(index, found):
        if isinstance(shape, int):
            granule = str(ds["granule"].values[position])
            unreadable[granule] = {
                "href": str(ds["href"].values[position]),
                "status": shape,
                "attempts": UNREADABLE_ATTEMPTS,
            }
            shape = (-1, -1, -1)
        shapes.append(shape)
    for axis in range(3):
        values = out[f"shape{axis}"].values.copy()
        values[index] = [shape[axis] for shape in shapes]
        out[f"shape{axis}"] = ("time", values.astype("int32"))
    return out


def _merged(known: dict, found: dict, now: pd.Timestamp, day: str) -> dict:
    """``known`` with refused granules added or updated (first seen kept, attempts summed)."""
    out = dict(known)
    stamp = f"{now:%Y-%m-%dT%H:%M:%S}"
    for granule, info in found.items():
        old = out.get(granule, {})
        out[granule] = {
            **old,
            **info,
            "day": day,
            "first_seen": old.get("first_seen", stamp),
            "last_seen": stamp,
            "attempts": int(old.get("attempts", 0)) + int(info["attempts"]),
        }
    return out


def _resolved(known: dict, granules_: Sequence[str], now: pd.Timestamp) -> dict:
    """``known`` with the given granules marked resolved (kept as history)."""
    out = dict(known)
    for granule in granules_:
        if granule in out:
            out[granule] = {**out[granule], "resolved_at": f"{now:%Y-%m-%dT%H:%M:%S}"}
    return out


def _update_unreadable(repo, change, message: str, revision: str | None = None, tries: int = 5):
    """Read-modify-write of the ledger attribute, merging again after a commit conflict.

    ``change(known)`` returns the new mapping from the one just read; on an Icechunk conflict
    the attribute is read again (it holds the other writer's entries) and ``change`` is applied
    to that, up to ``tries`` times.
    """
    import zarr

    from planetary_datasets.common.store import add_revision

    for attempt in range(1, tries + 1):
        session = repo.writable_session("main")
        group = zarr.open_group(session.store, mode="a")
        known = change(dict(group.attrs.get(UNREADABLE_ATTR, {})))
        if revision:
            add_revision(group, revision, session.snapshot_id, attrs={UNREADABLE_ATTR: known})
        else:
            group.attrs[UNREADABLE_ATTR] = known
        try:
            session.commit(message)
            return known
        except CONFLICTS:
            if attempt == tries:
                raise
            logger.warning(f"index ledger: commit conflict, merging again ({attempt}/{tries})")


def ledgered_granules(repo, day: pd.Timestamp | None = None) -> dict:
    """The unreadable-granule ledger (all of it, or one day's), resolved entries excluded."""
    group = _stored_group(repo)
    known = dict(group.attrs.get(UNREADABLE_ATTR, {})) if group is not None else {}
    stamp = None if day is None else f"{pd.Timestamp(day):%Y-%m-%d}"
    return {
        g: v
        for g, v in known.items()
        if not v.get("resolved_at") and (stamp is None or v.get("day") == stamp)
    }


def _stored_group(repo):
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        return zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return None


def _last_time(repo) -> np.datetime64 | None:
    """The store's newest row time, or ``None`` for an empty store."""
    group = _stored_group(repo)
    if group is None or "time" not in group or group["time"].shape[0] == 0:
        return None
    units, _, since = (
        group["time"].attrs.get("units", "seconds since 1970-01-01").partition(" since ")
    )
    step = {"seconds": "s", "milliseconds": "ms", "days": "D", "hours": "h"}[units]
    epoch = np.datetime64(since.strip() or "1970-01-01", "ns")
    return epoch + np.timedelta64(int(group["time"][-1]), step)


def append_day(
    repo,
    day: pd.Timestamp,
    collection: str,
    entries=None,
    store: Any | None = None,
    now: pd.Timestamp | None = None,
    workers: int = WORKERS,
    settle: pd.Timedelta = SETTLE,
) -> int:
    """Append one settled day of granules, each with its real shape; returns granules added.

    A day is indexed once, ``settle`` after it ended, in one commit, so granules are never
    appended out of order. Nothing is written for a day that has not settled. A day already
    complete in the ledger costs nothing; shapes are read only for granules not yet stored.
    Unreadable granules (see the module docstring) are ledgered in the same commit as the day's
    rows; the day stops when strictly more than 1% of all the day's listed granules are
    unreadable. A granule that turns up after its day was written (later than the store's last
    row, or a day that had settled) is not dropped quietly: the run raises.

    Raises:
        RuntimeError: Granules of the day were found too late to append in order.
        Exception: Any error reading a granule's shape (nothing partial is written).
    """
    day = pd.Timestamp(day).normalize()
    period, end = f"{day:%Y-%m-%d}", day + pd.Timedelta(days=1)
    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    if now < end + settle:
        logger.info(f"{collection}: {period} has not settled; not indexed yet")
        return 0
    if read_ledger(repo).get(period, {}).get("complete"):
        return 0
    try:
        ds = index_day(day, collection, entries)
    except NoGranules:
        if not _confirm_empty(day, collection):
            raise RuntimeError(
                f"{collection} {period}: CMR listed nothing at first but granules exist on a "
                "second look; not recording the day as empty (run it again)"
            ) from None
        logger.info(f"{collection}: no granules on {period}")
        record_empty(repo, period, end, now=now, settle=settle)
        return 0
    ledger = read_ledger(repo)
    if any(other > period and v.get("rows", 0) > 0 for other, v in ledger.items()):
        # a later day is in the store: this one would be appended out of order
        raise RuntimeError(
            f"{collection} {period}: later days are already indexed; run days oldest first "
            "(an older day can only be added through a revision)"
        )
    have, _ = stored_ids(repo, "granule", day, end)
    new = ~np.isin(ds["granule"].values, list(have))
    last = _last_time(repo)
    older = new & (ds["time"].values < last) if last is not None else new & False
    if older.any():
        late = ds["granule"].values[older].tolist()
        raise RuntimeError(
            f"{collection} {period}: {len(late)} granule(s) are older than the store's last "
            f"row and cannot be appended in order (nothing written): {late[:5]}"
        )
    refused: dict = {}
    if new.any():
        ds = fill_shapes(ds, collection, new, store, workers, unreadable=refused)
        share = len(refused) / ds.sizes["time"]
        if share > UNREADABLE_LIMIT:
            raise RuntimeError(
                f"{collection} {period}: {len(refused)} of the day's {ds.sizes['time']} granules "
                f"are unreadable ({share:.1%} > {UNREADABLE_LIMIT:.0%}); not recording the day"
            )
        for granule, info in refused.items():
            logger.warning(f"{collection} {granule}: HTTP {info['status']}; ledgered")
        keep = ~np.isin(ds["granule"].values, list(refused))
        ds, new = ds.isel(time=np.flatnonzero(keep)), new[keep]
        if (ds["shape0"].values[new] < 0).any():
            raise ValueError(f"{collection} {period}: granule shapes were not read")
    back = [
        g
        for g in ledgered_granules(repo, day)
        if g not in refused and g in set(ds["granule"].values)
    ]

    def stage_ledger(session) -> None:
        """Put the day's ledger entries in the commit that holds its rows."""
        import zarr

        from planetary_datasets.common.store import add_revision

        root = zarr.open_group(session.store, mode="r+")
        known = _resolved(
            _merged(dict(root.attrs.get(UNREADABLE_ATTR, {})), refused, now, period), back, now
        )
        if back:
            add_revision(
                root,
                f"{len(back)} ledgered granule(s) of {period} readable again; indexed with the day",
                session.snapshot_id,
                attrs={UNREADABLE_ATTR: known},
            )
        else:
            root.attrs[UNREADABLE_ATTR] = known

    group = _stored_group(repo)
    if group is not None:
        for name in ds.data_vars:
            if name in group and ds[name].dtype.kind == "f" and group[name].dtype != ds[name].dtype:
                ds[name] = ds[name].astype(group[name].dtype)
    hook = stage_ledger if (refused or back) else None
    for attempt in range(1, 4):
        group = _stored_group(repo)
        if group is not None:
            ds.attrs["revisions"] = list(group.attrs.get("revisions", []))
        try:
            return append_period(
                repo,
                ds,
                period,
                end,
                "granule",
                f"{collection} index {period}",
                period_start=day,
                settle=settle,
                now=now,
                session_hook=hook,
            )
        except CONFLICTS:
            if attempt == 3:
                raise
            logger.warning(f"{collection} {period}: commit conflict; trying again ({attempt}/3)")
    raise AssertionError("unreachable")


def late_prefix(collection: str) -> str:
    """Store of granules that became readable after their day was indexed."""
    return COLLECTIONS[collection][2].replace(".icechunk", "_late.icechunk")


def retry_unreadable(
    repo,
    collection: str,
    late_repo=None,
    store: Any | None = None,
    entries_for: Any | None = None,
    now: pd.Timestamp | None = None,
) -> int:
    """Try every ledgered granule again; one that is readable now goes to the late store.

    The ledger is read once. A granule readable now has its row appended to ``late_repo``
    (arrival-time axis, with the day's ledger ``revisions`` note), once per day with one CMR
    listing per day, and its ledger entry gets ``resolved_at`` and a root ``revisions`` entry;
    the main store's time axis is never touched. A granule still refused (401/403/404/410) has
    its attempts and ``last_seen`` updated. A transient error (5xx, 429, a timeout) is logged
    as a warning, counts one attempt, and the run carries on.

    Args:
        repo: The index store.
        collection: Collection key.
        late_repo: The late store (defaults to :func:`late_prefix`).
        store: Object store for reading the files (tests).
        entries_for: ``entries_for(day)`` returning CMR entries of the day (tests).
        now: The current time (for tests).

    Returns:
        Granules resolved.
    """
    import requests

    from planetary_datasets.common.period_index import append_late

    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    ledger = ledgered_granules(repo)
    if not ledger:
        return 0
    attempted: dict[str, dict] = {}
    readable: dict[str, tuple] = {}
    for granule, info in ledger.items():
        try:
            found = _shape_or_status(info["href"], collection, store)
        except (
            earthdata.EarthdataHTTPError,
            earthdata.EarthdataTransientError,
            requests.RequestException,
            TimeoutError,
        ) as exc:
            status = getattr(exc, "status", type(exc).__name__)
            logger.warning(f"{collection} {granule}: not retried ({status}); kept in the ledger")
            attempted[granule] = {"href": info["href"], "status": info["status"], "attempts": 1}
            attempted[granule]["last_error"] = str(status)
            continue
        if isinstance(found, int):
            attempted[granule] = {
                "href": info["href"],
                "status": found,
                "attempts": UNREADABLE_ATTEMPTS,
            }
        else:
            readable[granule] = found
    resolved: list[str] = []
    by_day: dict[str, list[str]] = {}
    for granule in readable:
        by_day.setdefault(ledger[granule]["day"], []).append(granule)
    for period, names in by_day.items():
        day = pd.Timestamp(period)
        ds = index_day(day, collection, None if entries_for is None else entries_for(day))
        listed = set(ds["granule"].values.tolist())
        for gone in [g for g in names if g not in listed]:
            logger.warning(f"{collection} {gone}: readable, but CMR no longer lists it")
        names = [g for g in names if g in listed]
        if not names:
            continue
        row = ds.isel(time=np.flatnonzero(np.isin(ds["granule"].values, names)))
        order = row["granule"].values.tolist()
        for axis in range(3):
            shapes = np.array([readable[g][axis] for g in order], dtype="int32")
            row[f"shape{axis}"] = ("time", shapes)
        if late_repo is None:
            from planetary_datasets.config import get_config

            late_repo = get_config().icechunk_repo(late_prefix(collection))
        append_late(
            repo,
            late_repo,
            row,
            period,
            day,
            day + pd.Timedelta(days=1),
            "granule",
            f"{collection} late granules of {period}",
            now=now,
        )
        resolved += order
        logger.info(f"{collection} {period}: {len(order)} granule(s) readable now, late store")

    def change(known: dict) -> dict:
        for granule, info in attempted.items():
            known = _merged(known, {granule: info}, now, ledger[granule]["day"])
        return _resolved(known, resolved, now)

    if attempted or resolved:
        note = f"{len(resolved)} ledgered granule(s) readable again; appended to the late store"
        _update_unreadable(
            repo,
            change,
            f"index: unreadable ledger pass ({len(resolved)} resolved)",
            revision=note if resolved else None,
        )
    return len(resolved)


def open_granule(href: str, store: Any | None = None, group: str | None = None) -> xr.Dataset:
    """One granule, every array and attribute exactly as published, read by byte range.

    Nothing is decoded: times stay numbers, fills stay in the data and ``_FillValue``, scale
    factors stay attributes. The link read is kept in ``ds.encoding["source"]`` (not an
    attribute, so the granule's own attributes are untouched).

    Args:
        href: The ``href`` of an index row.
        store: An object store reading the link's host and bucket; defaults to an
            :class:`~planetary_datasets.common.earthdata.EarthdataHttpStore`.
        group: A group of the granule to open (VIIRS AERDT keeps its arrays in
            ``geolocation_data`` and ``geophysical_data``); the root by default.

    Returns:
        The dataset; arrays load lazily, a chunk at a time.
    """
    manifest, _ = _manifest_group(href, store)
    ds = xr.open_zarr(
        manifest, group=group, consolidated=False, zarr_format=3, decode_cf=False, chunks=None
    )
    ds.encoding["source"] = href
    return ds


def verify_day(
    repo,
    day: pd.Timestamp,
    collection: str,
    entries=None,
    now: pd.Timestamp | None = None,
    settle: pd.Timedelta = SETTLE,
    late_repo=None,
) -> list[str]:
    """Granules the source lists for ``day`` that no store holds (raise-worthy late arrivals).

    Granules in the unreadable ledger are not "missing" (see :func:`ledgered_granules`), and
    neither are those that became readable and live in the late store (``late_repo``; by
    default the collection's late store if it exists, never created here).

    Raises:
        ValueError: The day has not settled, so a missing granule may simply not be listed yet.
    """
    day = pd.Timestamp(day).normalize()
    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    if now < day + pd.Timedelta(days=1) + settle:
        raise ValueError(f"{collection} {day:%Y-%m-%d} has not settled; nothing to verify yet")
    try:
        ds = index_day(day, collection, entries)
    except NoGranules:
        return []
    have, _ = stored_ids(repo, "granule", day, day + pd.Timedelta(days=1))
    have |= _late_granules(collection, f"{day:%Y-%m-%d}", late_repo)
    return sorted(set(ds["granule"].values.tolist()) - have - set(ledgered_granules(repo, day)))


def _late_granules(collection: str, period: str, late_repo=None) -> set[str]:
    """Granule ids of ``period`` in the late store; empty when there is no late store."""
    from planetary_datasets.common.period_index import late_rows

    if late_repo is None:
        from planetary_datasets.config import get_config

        config = get_config()
        if not icechunk.Repository.exists(config.icechunk_storage(late_prefix(collection))):
            return set()
        late_repo = config.icechunk_repo(late_prefix(collection))
    return set(late_rows(late_repo, period, "granule")[0])


def main(argv: Sequence[str] | None = None) -> None:
    """Append the index of every day from ``--start`` to ``--end``, oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--collection", choices=sorted(COLLECTIONS), required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--workers", type=int, default=WORKERS, help="threads reading shapes")
    parser.add_argument(
        "--verify", action="store_true", help="list granules missing from the index"
    )
    args = parser.parse_args(argv)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(COLLECTIONS[args.collection][2])
    stored = _last_time(repo)
    if (
        stored is not None
        and not args.verify
        and pd.Timestamp(args.start) < pd.Timestamp(stored).normalize()
    ):
        # a restart inside stored days is fine (complete days cost nothing); starting before
        # the first unfinished day is what append_day refuses day by day
        logger.info(f"store holds rows to {pd.Timestamp(stored):%Y-%m-%d}; completed days skipped")
    if not args.verify:
        retry_unreadable(repo, args.collection)
    for day in pd.date_range(args.start, args.end, freq="D"):
        if args.verify:
            missing = verify_day(repo, day, args.collection)
            ledgered = ledgered_granules(repo, day)
            logger.info(
                f"{args.collection} {day:%Y-%m-%d}: {len(missing)} missing {missing[:3]}; "
                f"{len(ledgered)} unreadable (ledgered) {sorted(ledgered)[:3]}"
            )
            continue
        added = append_day(repo, day, args.collection, workers=args.workers)
        logger.info(f"{args.collection} index {day:%Y-%m-%d}: {added}")


if __name__ == "__main__":
    main()

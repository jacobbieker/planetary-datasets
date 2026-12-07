r"""MTG Lightning Imager Level 2 products, copied from the EUMETSAT Data Store into Icechunk.

The Lightning Imager on Meteosat-12 (MTG-I1, at 0 degrees) publishes six Level 2
products, each a ten-minute product in its own Data Store collection, from
2024-07-04T14:00. They go into one store, a group per product::

    bkr/geo/mtg_li_l2.icechunk
        /lef    EO:EUM:DAT:0690  Lightning Events Filtered: one row per event
        /lgr    EO:EUM:DAT:0782  Lightning Groups
        /lfl    EO:EUM:DAT:0691  Lightning Flashes
        /af     EO:EUM:DAT:0686  Accumulated Flashes: sparse 2 km grid, 30 s accumulations
        /afa    EO:EUM:DAT:0687  Accumulated Flash Area
        /afr    EO:EUM:DAT:0688  Accumulated Flash Radiance

Open the whole store with ``xr.open_datatree(store, engine="zarr", consolidated=False)``
or one product with ``xr.open_zarr(store, group="lfl", consolidated=False)``.

The layout is the GOES GLM one (:mod:`planetary_datasets.providers.goes_l2_points`),
whose functions do the copying. Every file's rows are appended along one dimension
(``event``, ``group``, ``flash``, ``pixel``, ``accumulation``, ``truncated_flash``), each
row carrying ``<dim>_file_index`` into ``file``, which holds the file name, coverage times
and each file's scalar variables. Values are stored as published (packed integers with
their ``scale_factor``/``add_offset``, fill values declared) and decode as the files do.
Times count from 2000-01-01T00:00 as published, so they decode to datetimes.

Indices published within a file stay as published, counting from that file's own
first row: ``accumulation_offsets`` (the first pixel of each 30 s accumulation) and
``truncated_flashes`` (flashes cut off by the end of the product). Add the stored
position of the file's first pixel (or flash) to use them across files.

The events product splits its events between the four optical channels (``north``,
``south``, ``east``, ``west``), each with its own ``epoch_time`` and ``detector``. They
are appended one after another along ``event``, ``event_camera`` saying whose each event
is, and the per-channel scalars are stored along ``file`` and ``camera``: an event's time
is ``epoch_time[event_file_index, event_camera] + time_offset``.

Only each product's body files are copied. Its trailer (histograms, rejection rates)
and quicklook images are left out.

Each partition (an hour of events, three hours of groups, six of the rest) is one
commit, recorded in its group's ledger; the last week goes first, newest first, then
the backlog oldest first. One lane writes every group:

    python -m planetary_datasets.providers.eumetsat.mtg_li --follow

Credentials are ``EUMETSAT_CONSUMER_KEY`` / ``EUMETSAT_CONSUMER_SECRET`` via
:func:`planetary_datasets.config.get_config`.
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Sequence

import icechunk
import numpy as np
from loguru import logger

from planetary_datasets.common import multidim
from planetary_datasets.config import Config, get_config
from planetary_datasets.providers import goes_l2_points as points
from planetary_datasets.providers.polar._eumdac import DOWNLOAD_STALL_SECONDS, _set_read_timeout
from planetary_datasets.providers.virtualized.goes_l2 import order_days

STORE_PREFIX = "bkr/geo/mtg_li_l2.icechunk"

#: Store group: (Data Store collection, hours per partition). An hour of events is
#: ~6 million rows; flashes and the accumulated grids are a tenth of that or less.
PRODUCTS: dict[str, tuple[str, int]] = {
    "lef": ("EO:EUM:DAT:0690", 1),
    "lgr": ("EO:EUM:DAT:0782", 3),
    "lfl": ("EO:EUM:DAT:0691", 6),
    "af": ("EO:EUM:DAT:0686", 6),
    "afa": ("EO:EUM:DAT:0687", 6),
    "afr": ("EO:EUM:DAT:0688", 6),
}

#: The first product in the Data Store (all six collections).
ARCHIVE_START = dt.datetime(2024, 7, 4, 14)

#: How long after a partition ends before it is copied: products are published within
#: a minute of their end, but a partition copied while one is late would miss it for good.
SETTLE = dt.timedelta(hours=2)

#: A partition with no product at all is ledgered (so never searched again) only when
#: older than this; nearer the present an empty search may be an outage.
EMPTY_IS_FINAL = dt.timedelta(days=7)

CAMERAS = ("north", "south", "east", "west")
CAMERA_DIM = "camera"
EVENT_DIM = "event"
FILE_ATTRS = ("time_coverage_start", "time_coverage_end", "platform")
#: Products downloaded at once by each group's thread. The Data Store throttles a
#: user's concurrent connections, which the other EUMETSAT lanes share.
DOWNLOAD_WORKERS = 2
RECENT_DAYS = 7
ROOT_ATTRS = {
    "title": "MTG Lightning Imager Level 2 products, copied from the EUMETSAT Data Store",
    "source": "EUMETSAT Data Store, collections "
    + ", ".join(f"{cid} ({group})" for group, (cid, _) in PRODUCTS.items()),
    "platform": "Meteosat-12 (MTG-I1), 0 degrees",
    "layout": (
        "One group per product: lef, lgr, lfl, af, afa, afr. Rows of every file are "
        "appended along event, group, flash, pixel or accumulation, each with "
        "<dim>_file_index into the file dimension. Open with xr.open_datatree(store, "
        "engine='zarr', consolidated=False) or xr.open_zarr(store, group=..., "
        "consolidated=False)."
    ),
}


class ProductUnavailable(RuntimeError):
    """A product found by search could not be downloaded."""


# ----------------------------------------------------------------------------- reading


def _plain_values(values: np.ndarray) -> np.ndarray:
    """Values with HDF5's dtype metadata (enums, vlen strings) dropped; text as ``str``."""
    if values.dtype.kind == "S":
        return np.array([v.decode("utf-8", "replace") for v in values.ravel()], object).reshape(
            values.shape
        )
    if values.dtype.kind == "O":
        flat = [v.decode("utf-8", "replace") if isinstance(v, bytes) else v for v in values.ravel()]
        return np.array(flat, object).reshape(values.shape)
    return values.astype(np.dtype(values.dtype.str), copy=False)


def _variables(group, path: tuple[str, ...] = ()):
    """Every variable below ``group`` as ``(path, name, dims, values, attrs)``."""
    for name, var in group.variables.items():
        attrs = {k: points._plain(v) for k, v in var.attrs.items() if k not in points._HDF_ATTRS}
        dims = tuple(points.RAGGED.get(d, d) for d in var.dimensions)
        yield path, name, dims, _plain_values(np.asarray(var[...])), attrs
    for child, sub in group.groups.items():
        yield from _variables(sub, (*path, child))


def _per_file(dims: tuple, values: np.ndarray) -> tuple[tuple, np.ndarray]:
    """A variable not along a list dimension gains a leading ``file`` of one."""
    if dims and dims[0] in points.RAGGED.values():
        return dims, values
    return (points.FILE_DIM, *dims), values[np.newaxis]


def _merge_cameras(cameras: dict[str, dict]) -> dict:
    """The events product's per-channel variables as one list and per-file arrays.

    Events are appended channel after channel with ``event_camera``; the channels'
    scalars become ``(file, camera)``, filled where a channel is absent.
    """
    out: dict[str, tuple] = {}
    present = [c for c in CAMERAS if c in cameras]
    names = list(dict.fromkeys(n for c in present for n in cameras[c]))
    for name in names:
        dims, _, attrs = next(cameras[c][name] for c in present if name in cameras[c])
        if dims and dims[0] == EVENT_DIM:
            parts = [cameras[c][name][1] for c in present if name in cameras[c]]
            out[name] = (dims, np.concatenate(parts), attrs)
            continue
        dtype = next(cameras[c][name][1].dtype for c in present if name in cameras[c])
        fill = multidim.pad_value(attrs, dtype)
        stacked = np.full((1, len(CAMERAS), *_shape_of(cameras, name)), fill, dtype=dtype)
        for i, camera in enumerate(CAMERAS):
            if name in cameras.get(camera, {}):
                stacked[0, i] = cameras[camera][name][1]
        out[name] = ((points.FILE_DIM, CAMERA_DIM, *dims), stacked, attrs)
    counts = [
        next((v.shape[0] for d, v, _ in cameras[c].values() if d and d[0] == EVENT_DIM), 0)
        for c in present
    ]
    out["event_camera"] = (
        (EVENT_DIM,),
        np.repeat(np.array([CAMERAS.index(c) for c in present], "uint8"), counts),
        {
            "long_name": "optical channel of the event",
            "flag_values": list(range(len(CAMERAS))),
            "flag_meanings": " ".join(CAMERAS),
        },
    )
    return out


def _shape_of(cameras: dict[str, dict], name: str) -> tuple:
    return next(cameras[c][name][1].shape for c in CAMERAS if name in cameras.get(c, {}))


def read_body(body: bytes, key: str) -> dict:
    """One body file as ``{name: (dims, values, attrs)}``, as :func:`points.read_file`.

    Raises:
        ValueError: Two of the file's groups hold a variable of the same name.
    """
    import h5netcdf

    with h5netcdf.File(io.BytesIO(body), "r") as f:
        found = list(_variables(f))
        global_attrs = {k: points._plain(v) for k, v in f.attrs.items()}
    out: dict[str, tuple] = {}
    cameras: dict[str, dict] = {}
    for path, name, dims, values, attrs in found:
        if len(path) == 2 and path[0] == "data" and path[1] in CAMERAS:
            cameras.setdefault(path[1], {})[name] = (dims, values, attrs)
            continue
        if name in out:
            raise ValueError(f"{key}: {name} is in more than one group")
        dims, values = _per_file(dims, values)
        out[name] = (dims, values, attrs)
    if cameras:
        for name, value in _merge_cameras(cameras).items():
            if name in out:
                raise ValueError(f"{key}: {name} is in more than one group")
            out[name] = value
    out["file_name"] = ((points.FILE_DIM,), np.array([key], dtype=object), {})
    for attr in FILE_ATTRS:
        value = global_attrs.get(attr, "")
        out[attr] = ((points.FILE_DIM,), np.array([str(value)], dtype=object), {})
    return out


def read_safely(item: tuple[str, bytes]) -> dict | str:
    """:func:`read_body`, or why it failed; the ``read`` given to ``write_partition``."""
    key, body = item
    try:
        return read_body(body, key)
    except Exception as exc:  # noqa: BLE001 - reported by the caller
        return f"{type(exc).__name__}: {exc}"


# ----------------------------------------------------------------------------- partitions


def partition_starts(group: str, day: dt.date) -> list[dt.datetime]:
    """Where ``group``'s partitions of ``day`` start."""
    hours = PRODUCTS[group][1]
    midnight = dt.datetime.combine(day, dt.time())
    return [midnight + dt.timedelta(hours=h) for h in range(0, 24, hours)]


def partition_label(start: dt.datetime) -> str:
    """The ledger name of the partition starting at ``start``."""
    return f"{start:%Y-%m-%dT%H}"


def settled_partitions(
    group: str, start: dt.datetime, end: dt.datetime, now: dt.datetime
) -> list[dt.datetime]:
    """Partitions overlapping ``[start, end)`` that ended :data:`SETTLE` before ``now``.

    The last week's come first, newest first, then the rest oldest first.
    """
    step = dt.timedelta(hours=PRODUCTS[group][1])
    first = max(start, ARCHIVE_START).date()
    days = [first + dt.timedelta(days=i) for i in range((end.date() - first).days + 1)]
    out = []
    for day in order_days(days, now.date(), RECENT_DAYS):
        out += [
            s
            for s in partition_starts(group, day)
            if s + step > max(start, ARCHIVE_START) and s < end and s + step + SETTLE <= now
        ]
    return out


# ----------------------------------------------------------------------------- data store


def datastore(config: Config) -> Any:
    """Data Store client. Raises ``MissingCredential`` when the key is not configured."""
    import eumdac

    key, secret = config.credentials.require("eumetsat_consumer_key", "eumetsat_consumer_secret")
    return eumdac.DataStore(eumdac.AccessToken((key, secret)))


def search(store: Any, group: str, start: dt.datetime, end: dt.datetime) -> list[Any]:
    """The products of ``group`` whose sensing starts in ``[start, end)``.

    A product listed twice is kept once; of two for the same sensing period (a
    reprocessing), the later-made one.
    """
    collection = store.get_collection(PRODUCTS[group][0])
    found = list(collection.search(dtstart=start, dtend=end))
    by_period: dict[tuple, Any] = {}
    for product in sorted(found, key=str):
        sensed = _naive(product.sensing_start)
        if start <= sensed < end:
            by_period[(sensed, _naive(product.sensing_end))] = product
    return [by_period[k] for k in sorted(by_period)]


def _naive(when: dt.datetime) -> dt.datetime:
    return when.astimezone(dt.timezone.utc).replace(tzinfo=None) if when.tzinfo else when


def is_body(entry: str) -> bool:
    """A product member holding data (not the trailer, manifest or quicklooks)."""
    return "CHK-BODY" in entry and entry.endswith(".nc")


def download(product: Any, retries: int = 4) -> list[tuple[str, bytes]]:
    """A product's body files as ``(name, bytes)``.

    The whole zip is fetched: it is about a quarter of the size of the netCDF inside it.

    Raises:
        ProductUnavailable: Every attempt failed. The partition is then left for the
            next pass rather than written with a hole no later pass would fill.
    """
    for attempt in range(1, retries + 1):
        try:
            with product.open() as src:
                _set_read_timeout(src, DOWNLOAD_STALL_SECONDS)
                raw = src.read()
            with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                return [
                    (name.rsplit("/", 1)[-1], zf.read(name))
                    for name in sorted(zf.namelist())
                    if is_body(name)
                ]
        except Exception as exc:  # noqa: BLE001 - the Data Store fails transiently
            if attempt == retries:
                raise ProductUnavailable(f"{product}: {type(exc).__name__}: {exc}") from exc
            logger.warning(f"mtg li: {product} failed (attempt {attempt}/{retries}): {exc}")
            time.sleep(2**attempt)
    raise AssertionError("unreachable")


def fetch(products: Sequence[Any], workers: int | None = None) -> list[tuple[str, bytes]]:
    """The body files of ``products``, in their order, downloaded ``workers`` at once."""
    with ThreadPoolExecutor(workers or DOWNLOAD_WORKERS) as pool:
        return [body for bodies in pool.map(download, products) for body in bodies]


# ----------------------------------------------------------------------------- lane


def open_repo(config: Config) -> icechunk.Repository:
    """The LI store, with the points stores' bounded chunk-reference cache."""
    return config.icechunk_repo(STORE_PREFIX, config=points.repository_config())


def run_group(
    group: str,
    config: Config,
    start: dt.datetime | None = None,
    end: dt.datetime | None = None,
    now: dt.datetime | None = None,
    store: Any = None,
) -> int:
    """Write every settled partition of ``group`` not yet stored. Returns files written.

    A partition that fails is logged and left for the next pass.
    """
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    start = start or ARCHIVE_START
    end = end or now
    store = store or datastore(config)
    repo = open_repo(config)
    points.ensure_root_attrs(repo, ROOT_ATTRS, "mtg li")
    done = points.written_partitions(repo, group)
    step = dt.timedelta(hours=PRODUCTS[group][1])
    total = 0
    for first in settled_partitions(group, start, end, now):
        label = partition_label(first)
        if label in done:
            continue
        try:
            products = search(store, group, first, first + step)
            if not products:
                if now - first > EMPTY_IS_FINAL:
                    multidim.mark_written(repo, label, label=group, group=group)
                    done.add(label)
                logger.info(f"mtg li {group} {label}: no products")
                continue
            bodies = fetch(products)
            total += points.write_partition(repo, group, label, bodies, read=read_safely)
            done.add(label)
            logger.info(f"mtg li {group} {label}: {len(products)} product(s)")
        except Exception as exc:  # noqa: BLE001 - one bad partition must not stop the rest
            logger.exception(f"mtg li {group} {label}: {type(exc).__name__}: {exc}")
    return total


def run(
    groups: Sequence[str],
    config: Config,
    start: dt.datetime | None = None,
    end: dt.datetime | None = None,
    workers: int | None = None,
) -> int:
    """One pass over ``groups``, each on its own thread. Returns files written."""
    with ThreadPoolExecutor(workers or len(groups)) as pool:
        return sum(pool.map(lambda g: run_group(g, config, start, end), groups))


def main(argv: Sequence[str] | None = None) -> int:
    """Run the lane: one pass, or with ``--follow`` a pass every hour."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--products", default=",".join(PRODUCTS), help="lef,lgr,lfl,af,afa,afr")
    parser.add_argument("--start", type=dt.datetime.fromisoformat)
    parser.add_argument("--end", type=dt.datetime.fromisoformat)
    parser.add_argument("--workers", type=int, help="products at once (default: all)")
    parser.add_argument("--downloads", type=int, help="downloads at once per product")
    parser.add_argument("--follow", action="store_true", help="keep passing, hourly")
    args = parser.parse_args(argv)
    if args.downloads:
        global DOWNLOAD_WORKERS
        DOWNLOAD_WORKERS = args.downloads
    groups = [g.strip() for g in args.products.split(",") if g.strip()]
    unknown = sorted(set(groups) - set(PRODUCTS))
    if unknown:
        parser.error(f"unknown products {unknown}; expected some of {sorted(PRODUCTS)}")
    config = get_config()
    while True:
        written = run(groups, config, args.start, args.end, args.workers)
        logger.info(f"mtg li: pass done, {written:,} file(s) copied")
        if not args.follow:
            return 0
        points.release_between_passes("mtg li")
        for _ in range(6):  # an hour, saying so every ten minutes for the box's stall guard
            time.sleep(600)
            logger.info("mtg li: waiting for the next pass")


if __name__ == "__main__":
    sys.exit(main())

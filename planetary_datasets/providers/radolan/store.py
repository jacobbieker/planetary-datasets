"""DWD RADOLAN radar composites, copied losslessly into Icechunk stores.

Sources, all anonymous HTTPS from ``opendata.dwd.de`` and licensed CC BY 4.0 (DWD terms of
use, https://www.dwd.de/copyright; source: Deutscher Wetterdienst):

- ``weather/radar/radolan/{rw,ry,sf,yw}``: the operational ODIM_H5 composites on the extended
  1200 x 1100 grid, about two days kept. Rotating, so the bytes are copied.
- ``climate_environment/CDC/grids_germany/hourly/radolan``: permanent archives. ``historical``
  (2005-2020) and ``recent`` (2021 on) hold the operational RW binary composites on the
  900 x 900 grid (``recent`` also holds the RW ODIM_H5 files of the extended grid, from
  2025-12), ``reproc/2017_002`` the 2001-onward reanalysis of RW on a 1100 x 900 grid.

RADOLAN's binary format is a header and one opaque stream of words, and the open-data files
are single-chunk HDF5, so nothing is referenced in place: every composite is decoded without
loss (:mod:`.decode`) and written as chunks of one frame. Rotating sources are copied.

One store per product and version, never mixed on one time axis::

    bkr/precipradar/radolan/hdf5/{rw,ry,sf,yw}.icechunk    operational, extended grid
    bkr/precipradar/radolan/bin/rw.icechunk                operational, 900 x 900 binary
    bkr/precipradar/radolan/reproc_2017_002/rw.icechunk    reanalysis 2017.002

Inside a store each grid layout is a group ``g<rows>x<cols>`` (``_vN`` if the same shape
carries a different projection, format or scaling), with ``late/<group>`` for composites
older than the group's newest, so ``time`` is strictly increasing in every main group. ``late/<group>`` is in arrival order
and not sorted: readers merge it with the main group and sort. A group holds
``raw`` (``uint16``, the source words with their flag bits and no-data codes), ``time``
(end of the accumulation, UTC), per-composite strings, ``x``/``y`` in metres of ``crs`` and
2-D ``latitude``/``longitude``.
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import io
import json
import os
import random
import re
import sys
import tarfile
import time
import zlib
from collections.abc import Iterator
from dataclasses import dataclass

import numpy as np
import pandas as pd
import xarray as xr
import zarr.errors
from loguru import logger

from planetary_datasets.providers.radolan import decode

LICENSE = "CC-BY-4.0"
ATTRIBUTION = "Deutscher Wetterdienst (DWD), CC BY 4.0, https://www.dwd.de/copyright"
TERMS = "https://opendata.dwd.de/climate_environment/CDC/Terms_of_use.pdf"
USER_AGENT = "planetary-datasets (radolan)"
ROOT = "bkr/precipradar/radolan"
ROTATING = "https://opendata.dwd.de/weather/radar/radolan"
CDC = "https://opendata.dwd.de/climate_environment/CDC/grids_germany/hourly/radolan"
#: Composites written per commit.
BATCH = int(os.environ.get("RADOLAN_BATCH", "48"))
WORKERS = 4
#: Passes that may fail to read one source file before it is given up on and reported.
MAX_READ_FAILURES = 5
TIME_CHUNK = 4096


#: What an absent store, group or array raises; anything else (network, credentials, a
#: corrupt store) must propagate rather than read as "empty".
NOT_FOUND = (zarr.errors.GroupNotFoundError, zarr.errors.ArrayNotFoundError, FileNotFoundError)
#: What a truncated or corrupt source file raises.
READ_FAILURES = (EOFError, zlib.error, tarfile.ReadError, OSError, ValueError, KeyError)


class WriteError(RuntimeError):
    """A write that must stop the run: a failed verification or a skipped write."""


@dataclass(frozen=True)
class Spec:
    """One store: a product of one version.

    Attributes:
        name: CLI name.
        prefix: Store prefix under the bucket.
        product: ``RW``, ``RY``, ``SF`` or ``YW``.
        rotating: Product directory under :data:`ROTATING` (None if none).
        archives: Permanent sources that fill the same store.
    """

    name: str
    prefix: str
    product: str
    rotating: str | None = None
    archives: tuple[str, ...] = ()


SPECS = {
    s.name: s
    for s in (
        Spec("hdf5-rw", f"{ROOT}/hdf5/rw.icechunk", "RW", "rw", ("recent_hdf5",)),
        Spec("hdf5-ry", f"{ROOT}/hdf5/ry.icechunk", "RY", "ry"),
        Spec("hdf5-sf", f"{ROOT}/hdf5/sf.icechunk", "SF", "sf"),
        Spec("hdf5-yw", f"{ROOT}/hdf5/yw.icechunk", "YW", "yw"),
        Spec("bin-rw", f"{ROOT}/bin/rw.icechunk", "RW", None, ("historical", "recent_bin")),
        Spec("reproc-2017_002-rw", f"{ROOT}/reproc_2017_002/rw.icechunk", "RW", None, ("reproc",)),
    )
}


# ----------------------------------------------------------------------------- sources


def http_get(url: str, attempts: int = 6) -> bytes:
    """One object, retried with backoff; a 404 raises ``FileNotFoundError`` at once."""
    import requests

    for attempt in range(attempts):
        try:
            response = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=120)
            if response.status_code == 404:
                raise FileNotFoundError(url)
            response.raise_for_status()
            return response.content
        except (requests.RequestException, OSError) as exc:
            if isinstance(exc, FileNotFoundError) or attempt == attempts - 1:
                raise
            time.sleep(min(60, 2**attempt))
    raise RuntimeError("unreachable")


def list_names(url: str, pattern: str) -> list[re.Match]:
    """Matches of ``pattern`` over the file names in an Apache index page."""
    page = http_get(url).decode("utf-8", "replace")
    names = sorted(set(re.findall(r'href="([^"?/][^"]*)"', page)))
    return [m for n in names if (m := re.fullmatch(pattern, n))]


def _month_range(start: pd.Timestamp, end: pd.Timestamp) -> list[pd.Timestamp]:
    return list(pd.date_range(start.normalize().replace(day=1), end, freq="MS"))


def archive_items(source: str, start: pd.Timestamp, end: pd.Timestamp) -> list[tuple[str, str]]:
    """``(label, url)`` of the archive objects of ``source`` that can hold ``[start, end)``.

    ``historical`` and ``reproc`` are monthly tarballs, ``recent_hdf5`` daily tarballs and
    ``recent_bin`` single gzipped files, labelled by the day they belong to.
    """
    items = []
    if source in ("historical", "reproc"):
        base = f"{CDC}/historical/bin" if source == "historical" else f"{CDC}/reproc/2017_002/bin"
        pattern = (
            r"RW-?(\d{6})\.tar\.gz" if source == "historical" else r"RW2017\.002_(\d{6})\.tar\.gz"
        )
        for year in sorted({m.year for m in _month_range(start, end)}):
            try:
                found = list_names(f"{base}/{year}/", pattern)
            except FileNotFoundError:
                continue
            for m in found:
                month = pd.Timestamp(f"{m.group(1)}01")
                if start.normalize().replace(day=1) <= month < end:
                    items.append((m.group(1), f"{base}/{year}/{m.group(0)}"))
    elif source == "recent_hdf5":
        for m in list_names(f"{CDC}/recent/hdf5/", r"RW-hdf5-(\d{6})\.tar\.gz"):
            day = pd.Timestamp(f"20{m.group(1)}")
            if start.normalize() <= day < end:
                items.append((m.group(1), f"{CDC}/recent/hdf5/{m.group(0)}"))
    elif source == "recent_bin":
        for m in list_names(f"{CDC}/recent/bin/", r"raa01-rw_10000-(\d{10})-dwd---bin\.gz"):
            stamp = pd.Timestamp(f"20{m.group(1)}")
            if start <= stamp < end:
                items.append((f"{stamp:%Y%m%d}", f"{CDC}/recent/bin/{m.group(0)}"))
    else:
        raise ValueError(f"unknown archive source {source!r}")
    return items


def _expand_tar(blob: bytes, name: str = "archive") -> Iterator[list[tuple[str, bytes]]]:
    """Members of a tar (gzipped or not) in name order, as lists of at most ``BATCH`` files.

    The members are read once in archive order, because seeking backwards in a gzip stream
    re-inflates it from the start (reading a monthly archive in name order took about 30
    minutes), then handed on sorted by name. Peak memory is the archive's members, about
    1.5 GB for a month of hourly binary composites. A nested tar (the monthly 2021-2024
    archives hold daily tars of gzipped composites) stays compressed until its turn, so a
    day at a time is inflated. A member or archive that cannot be read comes out as
    ``(name, b"")``, which :func:`decode_files` reports as failed.
    """
    members: dict[str, bytes] = {}
    try:
        with tarfile.open(fileobj=io.BytesIO(blob), mode="r:*") as tar:
            for member in tar:
                if not member.isfile():
                    continue
                try:
                    members[member.name] = tar.extractfile(member).read()
                except READ_FAILURES as exc:
                    logger.warning(f"{name}/{member.name}: read failed ({exc})")
                    members[member.name] = b""
    except READ_FAILURES as exc:
        logger.warning(f"{name}: archive read failed ({exc})")
        members[name] = b""
    plain: list[tuple[str, bytes]] = []
    for member_name in sorted(members):
        data = members.pop(member_name)
        if member_name.endswith((".tar.gz", ".tar")) and data:
            yield from _expand_tar(data, member_name)
            continue
        plain.append((member_name, data))
        if len(plain) >= BATCH:
            yield plain
            plain = []
    if plain:
        yield plain


def fetch_archive(items: list[tuple[str, str]]) -> Iterator[tuple[str, list[tuple[str, bytes]]]]:
    """Yield ``(label, [(file name, bytes)])``, one label (a month or a day) at a time."""
    labels: dict[str, list[str]] = {}
    for label, url in items:
        labels.setdefault(label, []).append(url)
    for label, urls in labels.items():
        with cf.ThreadPoolExecutor(WORKERS) as pool:
            blobs = list(pool.map(http_get, urls))
        singles = []
        for url, blob in zip(urls, blobs):
            if url.endswith(".tar.gz"):
                for files in _expand_tar(blob, url.rsplit("/", 1)[1]):
                    yield label, files
            else:
                singles.append((url.rsplit("/", 1)[1], blob))
        if singles:
            yield label, singles


def rotating_names(product: str) -> list[str]:
    """Composite file names in the rotating directory, without the ``latest`` alias."""
    pattern = rf"raa01-{product}_10000-(\d{{10}})-dwd---bin\.hdf5"
    return [m.group(0) for m in list_names(f"{ROTATING}/{product}/", pattern)]


# ----------------------------------------------------------------------------- store


def open_repo(spec: Spec, config=None):
    """Open or create the repository of ``spec``."""
    from planetary_datasets.config import get_config

    return (config or get_config()).icechunk_repo(spec.prefix)


def _layout_key(layout: dict) -> str:
    return json.dumps(layout, sort_keys=True)


def _groups(repo) -> dict[str, dict]:
    """Group name -> layout of every main (not late) group."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except NOT_FOUND:
        return {}
    return {
        name: json.loads(group.attrs["layout"])
        for name, group in root.groups()
        if name != "late" and "layout" in group.attrs
    }


def plan_group(repo, layout: dict) -> str:
    """The group of ``layout``: an existing one with the same layout, else the next free name."""
    groups = _groups(repo)
    base = f"g{layout['rows']}x{layout['cols']}"
    for name, known in groups.items():
        if _layout_key(known) == _layout_key(layout):
            return name
    name, version = base, 1
    while name in groups:
        version += 1
        name = f"{base}_v{version}"
    return name


def stored(repo, group: str, variable: str = "time") -> np.ndarray:
    """Values of a time-length variable of ``group`` (empty if the group does not exist)."""
    try:
        ds = xr.open_zarr(repo.readonly_session("main").store, group=group, consolidated=False)
    except NOT_FOUND:
        return np.array([])
    return ds[variable].values if variable in ds.variables else np.array([])


def stored_files(repo) -> set[str]:
    """Source file names already in any group, late ones included."""
    names: set[str] = set()
    for group in _groups(repo):
        for g in (group, f"late/{group}"):
            names |= {str(n) for n in stored(repo, g, "source_file")}
    return names


def conflict_files(repo) -> set[str]:
    """Names of source files recorded as conflicting with what is stored."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except NOT_FOUND:
        return set()
    return set(root.attrs.get("conflict_files", []))


def _update_attr(repo, key: str, update, message: str) -> None:
    """Apply ``update(old value) -> new value`` to a root attribute, retrying a raced commit."""
    import icechunk
    import zarr

    for _ in range(5):
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        old = root.attrs.get(key)
        new = update(old)
        if new == old:
            return
        root.attrs[key] = new
        try:
            session.commit(message, rebase_with=icechunk.ConflictDetector())
            return
        except (icechunk.ConflictError, icechunk.RebaseFailedError):
            continue
    raise WriteError(f"could not record {key}")


def record_conflicts(repo, names: list[str]) -> None:
    """Remember conflicting source files so they are neither re-fetched nor re-reported."""
    if names:
        _update_attr(
            repo,
            "conflict_files",
            lambda old: sorted(set(old or []) | set(names)),
            f"{len(names)} conflicting source file(s)",
        )


def read_failures(repo) -> dict[str, int]:
    """Source file name -> how many passes failed to read it."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except NOT_FOUND:
        return {}
    return dict(root.attrs.get("read_failures", {}))


def keep_unreadable(spec: Spec, name: str, blob: bytes) -> str:
    """Write the bytes of a source file that did not decode to the kept ``unreadable`` tree.

    The directory is ``$RADOLAN_UNREADABLE_DIR`` (default ``radolan-unreadable``) and the file
    ``<dir>/<spec>/<name>``; DWD rotates its files, so corrupt bytes are never lost.
    """
    import os
    import pathlib

    path = pathlib.Path(os.environ.get("RADOLAN_UNREADABLE_DIR", "radolan-unreadable"))
    path = path.resolve() / spec.name / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(blob)
    return str(path)


def unreadable_paths(repo) -> dict[str, str]:
    """Source file name -> where its bytes are kept."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except NOT_FOUND:
        return {}
    return dict(root.attrs.get("unreadable_paths", {}))


def record_read_failures(repo, names: list[str], paths: dict[str, str] | None = None) -> None:
    """Count one more failed read for each of ``names``; ``paths`` say where the bytes are kept.

    Only failures to decode bytes that were fetched belong here. A failure to fetch raises
    out of :func:`forward` before this is reached and is never counted.
    """
    if paths:
        _update_attr(
            repo,
            "unreadable_paths",
            lambda old: {**(old or {}), **paths},
            f"{len(paths)} unreadable source file(s) kept",
        )
    if names:
        _update_attr(
            repo,
            "read_failures",
            lambda old: {
                **(old or {}),
                **{n: (old or {}).get(n, 0) + 1 for n in names},
            },
            f"{len(names)} source file(s) failed to read",
        )


def to_dataset(frames: list[decode.Frame], group: str) -> xr.Dataset:
    """A ``(time, y, x)`` dataset of frames that share one layout, sorted by time."""
    frames = sorted(frames, key=lambda f: f.time)
    first = frames[0]
    layout = first.layout
    lat, lon = decode.latlon(first)
    raw_attrs = {
        "long_name": f"DWD RADOLAN {first.product} composite, source words",
        "comment": (
            "uint16 words exactly as issued, including flag bits and no-data codes. "
            + (
                "Bits 1-12 hold the value (units of 10^PR mm, see precision), bits 13-16 flags "
                f"{', '.join(f'0x{k:04X} {v}' for k, v in decode.BIN_FLAGS.items())}; value "
                f"{' or '.join(map(str, decode.BIN_NODATA_VALUES))} is no data. Rows run south "
                "to north. Use decode_bin_words."
                if layout["kind"] == "bin"
                else f"Value = raw * gain + offset ({layout['quantity']}); {layout['nodata']:g} "
                f"is no data, {layout['undetect']:g} below detection. Rows run north to south."
            )
        ),
        "grid_mapping": "crs",
        **{k: v for k, v in layout.items() if k in ("gain", "offset", "nodata", "undetect")},
        **({"precision": layout["precision"]} if layout["kind"] == "bin" else {}),
    }
    ds = xr.Dataset(
        {
            "raw": (("time", "y", "x"), np.stack([f.raw for f in frames]), raw_attrs),
            "source_file": ("time", np.array([f.source_name for f in frames], dtype=object)),
            "crs": (
                (),
                np.int32(0),
                {"grid_mapping_name": "polar_stereographic", "proj4": layout["projdef"]},
            ),
        },
        coords={
            "time": (
                "time",
                np.array([f.time for f in frames], dtype="datetime64[ns]"),
                {"long_name": "end of accumulation period or valid time, UTC"},
            ),
            "y": ("y", first.y, {"units": "m", "axis": "Y"}),
            "x": ("x", first.x, {"units": "m", "axis": "X"}),
            "latitude": (("y", "x"), lat, {"units": "degrees_north"}),
            "longitude": (("y", "x"), lon, {"units": "degrees_east"}),
        },
    )
    for key in first.attrs:
        values = [f.attrs[key] for f in frames]
        if isinstance(values[0], pd.Timestamp):
            ds[key] = ("time", np.array(values, dtype="datetime64[ns]"))
        else:
            ds[key] = ("time", np.array(values, dtype=object))
    ds.attrs.update(
        title=f"DWD RADOLAN {first.product} composite ({group})",
        license=LICENSE,
        attribution=ATTRIBUTION,
        terms_of_use=TERMS,
        layout=_layout_key(layout),
    )
    return ds


def _verify_staged(group: str, frames: list[decode.Frame]):
    """A ``before_commit`` hook: every frame must read back from the staged session unchanged."""

    def check(session) -> None:
        ds = xr.open_zarr(session.store, group=group, consolidated=False)
        times = ds["time"].values
        for f in frames:
            at = np.flatnonzero(times == np.datetime64(f.time, "ns"))
            if at.size != 1 or not np.array_equal(ds["raw"].isel(time=at[0]).values, f.raw):
                raise WriteError(f"{group}: {f.source_name} does not read back; nothing committed")

    return check


def _write(repo, ds: xr.Dataset, group: str, frames: list[decode.Frame]) -> None:
    """Write one batch, verifying every frame before the commit; skipping is an error."""
    from planetary_datasets.common.store import write_to_icechunk

    rows, cols = ds.sizes["y"], ds.sizes["x"]
    overrides = {"raw": {"chunks": (1, rows, cols)}, "time": {"chunks": (TIME_CHUNK,)}}
    for name, var in ds.data_vars.items():
        if var.dims == ("time",):
            overrides[name] = {"chunks": (TIME_CHUNK,)}
    done = write_to_icechunk(
        repo,
        ds,
        message=f"{group}: {ds.sizes['time']} composite(s) from {ds.time.values[0]}",
        alignment_coords=("x", "y", "latitude", "longitude"),
        encoding_overrides=overrides,
        group=group,
        before_commit=_verify_staged(group, frames),
    )
    if not done:
        raise WriteError(
            f"{group}: write of {ds.sizes['time']} composite(s) from {ds.time.values[0]} was "
            "skipped (variables or coordinates do not match the store)"
        )


def write_frames(spec: Spec, frames: list[decode.Frame], repo=None) -> dict:
    """Append composites; composites older than a group's newest go to ``late/<group>``.

    Every composite is read back from the staged session before its commit; a mismatch or a
    skipped write raises :class:`WriteError` and commits nothing of that batch.

    Returns counts: ``new``, ``late``, ``duplicate``, and ``conflicts`` (source files whose
    words differ from the composite already stored at the same time; recorded in the store
    and never overwritten).
    """
    repo = repo or open_repo(spec)
    out = {"new": 0, "late": 0, "duplicate": 0, "conflicts": []}
    by_layout: dict[str, list[decode.Frame]] = {}
    for f in frames:
        if f.product != spec.product:
            raise ValueError(f"{f.source_name}: product {f.product} in the {spec.name} store")
        by_layout.setdefault(_layout_key(f.layout), []).append(f)
    for group_frames in by_layout.values():
        group = plan_group(repo, group_frames[0].layout)
        main = stored(repo, group)
        late = stored(repo, f"late/{group}")
        known = set(main.astype("datetime64[ns]")) | set(late.astype("datetime64[ns]"))
        newest = main.max() if main.size else None
        fresh: dict[np.datetime64, decode.Frame] = {}
        for f in sorted(group_frames, key=lambda f: f.time):
            key = np.datetime64(f.time, "ns")
            if key in fresh:
                out["duplicate"] += 1
                if not np.array_equal(fresh[key].raw, f.raw):
                    out["conflicts"].append(f.source_name)
            elif key in known:
                out["duplicate"] += 1
                # Same time already stored: it must hold the same words, else record it.
                for name in (group, f"late/{group}"):
                    out["conflicts"] += check_frames(repo, name, [f], missing_ok=True)
            else:
                fresh[key] = f
        todo = [(group, [f for k, f in fresh.items() if newest is None or k > newest])]
        todo.append(
            (f"late/{group}", [f for k, f in fresh.items() if newest is not None and k <= newest])
        )
        for name, batch in todo:
            for i in range(0, len(batch), BATCH):
                part = batch[i : i + BATCH]
                _write(repo, to_dataset(part, group), name, part)
                out["late" if name.startswith("late/") else "new"] += len(part)
    record_conflicts(repo, out["conflicts"])
    return out


def check_frames(
    repo, group: str, frames: list[decode.Frame], missing_ok: bool = False
) -> list[str]:
    """Names of ``frames`` whose stored words differ from the decoded source words.

    With ``missing_ok`` a frame whose time is not in ``group``, or a group that does not
    exist, is not reported. Any other error (network, credentials, a damaged store) raises.
    """
    try:
        ds = xr.open_zarr(repo.readonly_session("main").store, group=group, consolidated=False)
    except NOT_FOUND:
        if missing_ok:
            return []
        raise
    bad = []
    times = ds["time"].values
    for f in frames:
        at = np.flatnonzero(times == np.datetime64(f.time, "ns"))
        if at.size == 0 and missing_ok:
            continue
        if at.size != 1 or not np.array_equal(ds["raw"].isel(time=at[0]).values, f.raw):
            bad.append(f.source_name)
    return bad


# ----------------------------------------------------------------------------- running


def decode_files(files: list[tuple[str, bytes]]) -> tuple[list[decode.Frame], dict[str, str]]:
    """Decode composites; the second result maps a file that did not decode to why."""
    frames, failed = [], {}
    for name, blob in files:
        if name.rsplit("/", 1)[-1].startswith(("BESCHREIBUNG", "DESCRIPTION")):
            continue
        try:
            frames.append(decode.parse(blob, name.rsplit("/", 1)[-1]))
        except READ_FAILURES as exc:
            logger.warning(f"{name}: read failed, skipped ({type(exc).__name__}: {exc})")
            failed[name] = f"{type(exc).__name__}: {exc}"[:200]
    return frames, failed


def forward(spec: Spec, source_dir: str | None = None, repo=None) -> dict:
    """Copy every rotating composite of ``spec`` that is not stored yet.

    Args:
        spec: A spec with a rotating directory.
        source_dir: Read ``<source_dir>/<product>/*.hdf5`` (a byte mirror) instead of the
            server.
    """
    import pathlib

    if spec.rotating is None:
        raise ValueError(f"{spec.name} has no rotating source")
    repo = repo or open_repo(spec)
    if source_dir:
        directory = pathlib.Path(source_dir) / spec.rotating
        if not directory.is_dir():
            raise FileNotFoundError(f"mirror directory {directory} does not exist")
        listing = sorted(p.name for p in directory.glob("raa01-*.hdf5") if "latest" not in p.name)
        read = lambda n: (directory / n).read_bytes()  # noqa: E731
    else:
        listing = rotating_names(spec.rotating)
        read = lambda n: http_get(f"{ROTATING}/{spec.rotating}/{n}")  # noqa: E731
    have = stored_files(repo) | conflict_files(repo)
    counts = read_failures(repo)
    gave_up = sorted(n for n in listing if counts.get(n, 0) >= MAX_READ_FAILURES)
    names = [n for n in listing if n not in have and n not in gave_up]
    out = {
        "listed": len(listing),
        "to_copy": len(names),
        "new": 0,
        "late": 0,
        "duplicate": 0,
        "failed": {},
        "gave_up": gave_up,
        "conflicts": [],
    }
    for i in range(0, len(names), BATCH):
        part = names[i : i + BATCH]
        with cf.ThreadPoolExecutor(WORKERS) as pool:
            files = list(zip(part, pool.map(read, part)))
        frames, failed = decode_files(files)
        out["failed"].update(failed)
        blobs = dict(files)
        paths = {n: keep_unreadable(spec, n, blobs[n]) for n in failed if blobs.get(n)}
        record_read_failures(repo, sorted(failed), paths)
        got = write_frames(spec, frames, repo)
        for key in ("new", "late", "duplicate"):
            out[key] += got[key]
        out["conflicts"] += got["conflicts"]
    return out


def backfill(spec: Spec, source: str, start: pd.Timestamp, end: pd.Timestamp, repo=None) -> dict:
    """Copy the archive ``source`` composites with time in ``[start, end)``, in time order."""
    repo = repo or open_repo(spec)
    totals = {
        "files": 0,
        "new": 0,
        "late": 0,
        "duplicate": 0,
        "failed": {},
        "conflicts": [],
    }
    for label, files in fetch_archive(archive_items(source, start, end)):
        files.sort(key=lambda item: item[0].rsplit("/", 1)[-1])
        totals["files"] += len(files)
        counts = {"new": 0, "late": 0, "duplicate": 0}
        for i in range(0, len(files), BATCH):
            frames, failed = decode_files(files[i : i + BATCH])
            got = write_frames(spec, [f for f in frames if start <= f.time < end], repo)
            for key in counts:
                counts[key] += got[key]
            totals["failed"].update(failed)
            totals["conflicts"] += got["conflicts"]
        for key, value in counts.items():
            totals[key] += value
        logger.info(f"{spec.name} {source} {label}: {len(files)} files, {counts}")
    return totals


def readback(spec: Spec, source: str, start: pd.Timestamp, end: pd.Timestamp, n: int = 5) -> dict:
    """Re-download the archive of ``n`` random stored times and compare every word."""
    repo = open_repo(spec)
    out = {"checked": 0, "mismatches": [], "missing": []}
    rng = random.Random(int(start.value))
    for group in _groups(repo):
        for g in (group, f"late/{group}"):
            times = [pd.Timestamp(t) for t in stored(repo, g) if start <= pd.Timestamp(t) < end]
            for t in rng.sample(times, min(n, len(times))):
                items = archive_items(source, t.normalize(), t.normalize() + pd.Timedelta(days=1))
                wanted = [i for i in items if i[0] in (f"{t:%Y%m}", f"{t:%y%m%d}", f"{t:%Y%m%d}")]
                for _, files in fetch_archive(wanted):
                    hour = f"{t:%y%m%d%H}"
                    frames, _ = decode_files([f for f in files if hour in f[0]])
                    hit = [f for f in frames if f.time == t]
                    if not hit:
                        out["missing"].append(str(t))
                        continue
                    bad = check_frames(repo, g, hit[:1])
                    out["checked"] += 1
                    out["mismatches"] += bad
    return out


def main(argv=None) -> int:
    """Command line: ``forward``, ``backfill`` and ``readback``; prints a JSON line."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    fwd = sub.add_parser("forward", help="copy the rotating composites not stored yet")
    fwd.add_argument("--spec", default="all", help="a spec name or 'all' rotating ones")
    fwd.add_argument("--source-dir", help="byte mirror to read instead of the server")
    for name in ("backfill", "readback"):
        p = sub.add_parser(name)
        p.add_argument("--spec", required=True, choices=sorted(SPECS))
        p.add_argument("--source", required=True)
        p.add_argument("--start", required=True)
        p.add_argument("--end", required=True)
        p.add_argument("-n", type=int, default=5)
        p.add_argument(
            "--batch",
            type=int,
            help="composites per commit (default 48 or $RADOLAN_BATCH); each is verified",
        )
    args = parser.parse_args(argv)
    if getattr(args, "batch", None):
        global BATCH
        BATCH = args.batch
    if args.command == "forward":
        names = (
            [s.name for s in SPECS.values() if s.rotating] if args.spec == "all" else [args.spec]
        )
        results = {n: forward(SPECS[n], args.source_dir) for n in names}
        bad = any(r["failed"] or r["conflicts"] for r in results.values())
    else:
        start, end = pd.Timestamp(args.start), pd.Timestamp(args.end)
        spec = SPECS[args.spec]
        if args.command == "backfill":
            results = backfill(spec, args.source, start, end)
            bad = bool(results["failed"] or results["conflicts"])
        else:
            results = readback(spec, args.source, start, end, args.n)
            bad = bool(results["mismatches"] or results["missing"])
    print(json.dumps(results, default=str))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())

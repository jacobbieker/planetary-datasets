r"""GOES-R point products materialised into Icechunk: derived motion winds and GLM lightning.

The ABI derived motion winds (``ABI-L2-DMW*``, ``ABI-L2-DMWV*``) and the GLM lightning
events (``GLM-L2-LCFA``) are lists of observations, a different length in every file, so
they cannot be appended as virtual references like the gridded L2 products
(:mod:`planetary_datasets.providers.virtualized.goes_l2`). They are copied instead, one
store per satellite with a group per product::

    bkr/geo/goes19_l2_points.icechunk
        /dmw_f_c14        derived motion winds, full disk, from band 14
        /dmwv_m1_c08      the clear-sky water vapour winds, mesoscale sector 1, band 8
        /glm_lcfa         GLM events, groups and flashes

Open the whole store with ``xr.open_datatree(store, engine="zarr", consolidated=False)``
or one product with ``xr.open_zarr(store, group="glm_lcfa", consolidated=False)``.

Each group is ragged: the observations of every file are appended along one dimension
(``wind``; for GLM ``event``, ``group`` and ``flash``), each row carrying the index of its
file (``wind_file_index``, ...) into the ``file`` dimension, which holds the file name,
coverage times and the file's scalar variables. Values are copied as published (packed
integers with their ``scale_factor``/``add_offset``, fill values declared), so the store
decodes as the files do; floats narrow only where every value survives exactly. ``lat``,
``lon`` and ``DQF`` are named ``latitude``, ``longitude`` and ``data_quality_flag``.

GLM times are offsets from each file's own start (``event_time_offset``'s units are
"seconds since <that file's start>"), so they are stored with units of seconds and the
start each counts from is ``time_offset_reference`` along ``file``: an event's time is
``time_offset_reference[event_file_index] + event_time_offset``.

Each partition (a day of winds, six hours of lightning) is one commit, recorded in its
group's ledger; the last week goes first, newest first, then the backlog oldest first.

Packed values are never re-packed or mixed. When NOAA changes a product's packing (GLM's
``event_lon`` is packed around the satellite's longitude, so its ``add_offset`` moved when
GOES-19 drifted into the GOES-East slot in 2025), partitions packed the new way go to a
generation of the group, ``<group>_<DDMMYYYY>`` named for the first partition written to
it, and a later partition joins whichever generation it is packed like. Open each with
``xr.open_zarr(store, group="glm_lcfa_15012025", ...)``; together they hold the product.

    python -m planetary_datasets.providers.goes_l2_points --satellite 19 --follow

Files are parsed in worker processes (Python's default forkserver start), which import
the calling program's main module: call :func:`run_prefix` from behind an
``if __name__ == "__main__":`` guard, as ``main`` here is.
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from typing import Sequence

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common import multidim
from planetary_datasets.config import Config, get_config
from planetary_datasets.memory import release_freed_memory
from planetary_datasets.providers.virtualized.goes_l2 import (
    SATELLITES,
    SETTLE,
    _children,
    order_days,
    source_store,
)

#: Source prefixes, by the product family a lane can be told to run.
FAMILIES = {
    "DMW": ("ABI-L2-DMWF", "ABI-L2-DMWC", "ABI-L2-DMWM"),
    "DMWV": ("ABI-L2-DMWVF", "ABI-L2-DMWVC", "ABI-L2-DMWVM"),
    "GLM": ("GLM-L2-LCFA",),
}
#: Hours per partition: a day of winds is small; a day of lightning is tens of millions
#: of events, so it goes six hours at a time.
BLOCK_HOURS = {"DMW": 24, "DMWV": 24, "GLM": 6}
#: The source's per-file list dimensions, and what they are called here. The second
#: half are the MTG Lightning Imager's (:mod:`planetary_datasets.providers.eumetsat.mtg_li`)
#: and the Lightning Imaging Sensor's (:mod:`planetary_datasets.providers.polar.lis`),
#: which no GOES file has; those modules copy their files with the functions here.
RAGGED = {
    "nMeasures": "wind",
    "number_of_events": "event",
    "number_of_groups": "group",
    "number_of_flashes": "flash",
    "events": "event",
    "groups": "group",
    "flashes": "flash",
    "truncated_flash": "truncated_flash",
    "pixels": "pixel",
    "accumulations": "accumulation",
    "event_dim": "event",
    "group_dim": "group",
    "flash_dim": "flash",
    "area_dim": "area",
    "viewtime_dim": "viewtime",
}
FILE_DIM = "file"
RENAMES = {"lat": "latitude", "lon": "longitude", "DQF": "data_quality_flag"}
#: GOES-R's own epoch: times counted from it are absolute, from anything else per file.
J2000 = pd.Timestamp("2000-01-01 12:00:00")
#: Attributes that must agree for packed values to be appended to what is stored.
PACKING = ("scale_factor", "add_offset", "_Unsigned", "units")
#: Global attributes kept per file.
FILE_ATTRS = ("time_coverage_start", "time_coverage_end", "orbital_slot", "production_site")
DOWNLOAD_WORKERS = 16
RECENT_DAYS = 7
ROOT_ATTRS = {
    "title": "GOES-R ABI derived motion winds and GLM lightning, materialised from NOAA Open Data",
    "source": "s3://noaa-goes{NN} (mirror: gs://gcp-public-data-goes-{NN})",
    "layout": (
        "One group per product: dmw[v]_<sector>_c<band>, glm_lcfa. Rows of every file are "
        "appended along wind (or event/group/flash), each with <dim>_file_index into the "
        "file dimension. Open with xr.open_datatree(store, engine='zarr', "
        "consolidated=False) or xr.open_zarr(store, group=..., consolidated=False)."
    ),
}

_DMW_NAME = re.compile(r"OR_ABI-L2-(DMWV?)(F|C|M1|M2)-M\d+C(\d\d)_G\d\d_s")


class PackingChanged(ValueError):
    """A file's packing (scale, offset, units) differs from what its group stores."""


def _agrees(key: str, a, b) -> bool:
    """One packing attribute agrees. ``units`` only conflicts when both files state one:
    an occasional file omits it (GOES-18 DMW on 2024-09-04), which changes no value."""
    if key == "units" and (a is None or b is None):
        return True
    return _same(a, b)


def _same(a, b) -> bool:
    """Packing attributes agree; numbers compared as the float32 they are published as."""
    if a is None or b is None:
        return a is None and b is None
    try:
        return bool(np.all(np.float32(a) == np.float32(b)))
    except (TypeError, ValueError):
        return str(a) == str(b)


def store_prefix(satellite: int) -> str:
    return f"bkr/geo/goes{satellite}_l2_points.icechunk"


#: Chunk references a store handle keeps cached. The groups' manifests are unsplit, so
#: each partition's commit writes its group's whole manifests anew (``glm_lcfa`` on
#: GOES-19 was 317,000 references in 2026-11) and icechunk's default cache of 15 million
#: kept those of dozens of past commits, ~5 GB. One commit reads one group's.
CACHED_CHUNK_REFS = 2_000_000


def repository_config() -> icechunk.RepositoryConfig:
    """Handle settings for the points stores: a bounded cache of chunk references."""
    return icechunk.RepositoryConfig(
        caching=icechunk.CachingConfig(num_chunk_refs=CACHED_CHUNK_REFS)
    )


def group_of(key: str) -> str | None:
    """The store group a source file belongs to, or None if it is not a point product."""
    name = key.rsplit("/", 1)[-1]
    if not name.endswith(".nc"):
        return None
    if name.startswith("OR_GLM-L2-LCFA_"):
        return "glm_lcfa"
    match = _DMW_NAME.match(name)
    if match is None:
        return None
    code, sector, band = match.groups()
    return f"{code.lower()}_{sector.lower()}_c{band}"


def family_of(group: str) -> str:
    return "GLM" if group == "glm_lcfa" else group.split("_", 1)[0].upper()


def partitions_of(day: dt.date, family: str) -> list[str]:
    """The ledger names of a day's partitions: the day, or its six-hour blocks."""
    hours = BLOCK_HOURS[family]
    if hours >= 24:
        return [day.isoformat()]
    return [f"{day.isoformat()}T{h:02d}" for h in range(0, 24, hours)]


def partition_of(key: str, day: dt.date, family: str) -> str:
    """The partition a file of ``day`` falls in, from its scan start."""
    hours = BLOCK_HOURS[family]
    if hours >= 24:
        return day.isoformat()
    stamp = next(p for p in key.rsplit("/", 1)[-1].split("_") if p.startswith("s"))
    hour = int(stamp[8:10])
    return f"{day.isoformat()}T{hour - hour % hours:02d}"


# ----------------------------------------------------------------------------- reading


def _reference(units: str) -> pd.Timestamp | None:
    if " since " not in units:
        return None
    return pd.Timestamp(units.split(" since ", 1)[1].strip().rstrip("Z"))


#: HDF5 bookkeeping attributes h5netcdf shows on variables.
_HDF_ATTRS = (
    "DIMENSION_LIST",
    "REFERENCE_LIST",
    "CLASS",
    "NAME",
    "_Netcdf4Dimid",
    "_Netcdf4Coordinates",
    "_nc3_strict",
)


def _plain(value):
    """An HDF5 attribute as a plain value: decoded bytes, a scalar for a one-element array."""
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, np.ndarray) and value.size == 1 and value.dtype.kind != "S":
        return value.reshape(()).item() if value.dtype.kind in "iuf" else value
    if isinstance(value, np.ndarray) and value.dtype.kind == "S":
        return [v.decode("utf-8", "replace") for v in value.ravel()]
    return value


def read_file(body: bytes, key: str) -> dict:
    """One file as ``{name: (dims, values, attrs)}``, ragged dimensions renamed.

    Values are the file's raw (packed) values. A list variable timed from the file's own
    start gets units of seconds, and that start is returned as ``time_offset_reference``.
    """
    import h5netcdf

    # h5netcdf directly, not through xarray: a tenth of the time per file, which decides
    # how long 27 million lightning files take.
    with h5netcdf.File(io.BytesIO(body), "r") as f:
        variables = {
            name: (
                tuple(RAGGED.get(d, d) for d in var.dimensions),
                np.asarray(var[...]),
                {k: _plain(v) for k, v in var.attrs.items() if k not in _HDF_ATTRS},
            )
            for name, var in f.variables.items()
        }
        global_attrs = {k: _plain(v) for k, v in f.attrs.items()}
    out: dict[str, tuple] = {}
    reference = None
    for name, (dims, values, attrs) in variables.items():
        if values.dtype.kind == "S":
            values = values.astype(object)
        since = _reference(str(attrs.get("units", "")))
        if since is not None and since != J2000:
            if reference is not None and since != reference:
                raise ValueError(f"{key}: time offsets count from {reference} and {since}")
            reference = since
            attrs["units"] = "s"
            attrs["comment"] = "seconds from the start of this file: time_offset_reference"
        if not (dims and dims[0] in RAGGED.values()):
            dims = (FILE_DIM, *dims)
            values = values[np.newaxis]
        out[RENAMES.get(name, name)] = (dims, values, attrs)
    out["file_name"] = ((FILE_DIM,), np.array([key.rsplit("/", 1)[-1]], dtype=object), {})
    for attr in FILE_ATTRS:
        value = global_attrs.get(attr, "")
        out[attr] = ((FILE_DIM,), np.array([str(value)], dtype=object), {})
    if reference is not None:
        out["time_offset_reference"] = (
            (FILE_DIM,),
            np.array([reference.to_datetime64()], dtype="datetime64[ns]"),
            {"long_name": "start of the file; list times are offsets from it"},
        )
    return out


def _rows(parsed: dict, dim: str) -> int:
    for dims, values, _ in parsed.values():
        if dims and dims[0] == dim:
            return values.shape[0]
    return 1 if dim == FILE_DIM else 0


def combine(files: Sequence[dict], first_file: int) -> xr.Dataset:
    """Files read by :func:`read_file` as one dataset, rows end to end.

    Each list row gets ``<dim>_file_index``, numbered on from ``first_file``. A variable
    some files lack is filled for theirs; fixed dimensions are padded to the widest.

    Raises:
        PackingChanged: The files' packing of one variable differs.
    """
    names = _layout(files)
    variables = {}
    for name, (dims, attrs, dtype) in names.items():
        lead = dims[0]
        trailing = _trailing(files, name, dims)
        fill = multidim.pad_value(attrs, np.dtype(dtype))
        parts = []
        for parsed in files:
            if name in parsed:
                values = parsed[name][1]
                widths = [(0, 0)] + [(0, t - s) for t, s in zip(trailing, values.shape[1:])]
                if any(w[1] for w in widths):
                    values = np.pad(
                        values.astype(object) if values.dtype.kind in "OUS" else values,
                        widths,
                        constant_values=fill,
                    )
            else:
                values = np.full((_rows(parsed, lead), *trailing), fill, dtype=dtype)
            parts.append(values)
        variables[name] = (dims, np.concatenate(parts), attrs)
    for dim in _ragged(names):
        index = np.concatenate(
            [np.full(_rows(p, dim), first_file + i, dtype="int32") for i, p in enumerate(files)]
        )
        variables[f"{dim}_file_index"] = ((dim,), index, _file_index_attrs(dim))
    return xr.Dataset({n: xr.Variable(d, v, a) for n, (d, v, a) in variables.items()})


def _layout(files: Sequence[dict]) -> dict[str, tuple]:
    """The ``{name: (dims, attrs, dtype)}`` of what :func:`combine` makes of ``files``.

    Each is taken from the first file holding it, with the first units any file states.

    Raises:
        PackingChanged: The files' packing of one variable differs.
    """
    names: dict[str, tuple] = {}
    for parsed in files:
        for name, (dims, values, attrs) in parsed.items():
            names.setdefault(name, (dims, attrs, values.dtype))
    for parsed in files:
        for name, (_, _, attrs) in parsed.items():
            first = names[name][1]
            if not all(_agrees(k, attrs.get(k), first.get(k)) for k in PACKING):
                raise PackingChanged(f"{name}: packing differs between files of one partition")
            if first.get("units") is None and attrs.get("units") is not None:
                dims, _, dtype = names[name]
                names[name] = (dims, {**first, "units": attrs["units"]}, dtype)
    return names


def _ragged(names: dict[str, tuple]) -> list[str]:
    return sorted({d[0] for d, _, _ in names.values() if d and d[0] in RAGGED.values()})


def _trailing(files: Sequence[dict], name: str, dims: tuple) -> list[int]:
    """The widest extent of each of ``name``'s fixed dimensions across ``files``."""
    return [max(p[name][1].shape[i] for p in files if name in p) for i in range(1, len(dims))]


def _file_index_attrs(dim: str) -> dict:
    return {"long_name": f"index into {FILE_DIM} of this {dim}'s file"}


def _combined_attrs(files: Sequence[dict]) -> list[tuple[str, np.dtype, dict]]:
    """The ``(name, dtype, attrs)`` of each variable of ``combine(files)``, in its order.

    Nothing is concatenated. The dtype is the one :func:`combine`'s concatenation
    produces: strings it pads become objects, and files lacking a variable contribute its
    first dtype.

    Raises:
        PackingChanged: The files' packing of one variable differs.
    """
    names = _layout(files)
    out = []
    for name, (dims, attrs, dtype) in names.items():
        trailing = _trailing(files, name, dims)
        kinds = []
        for parsed in files:
            if name not in parsed:
                kinds.append(np.dtype(dtype))
                continue
            values = parsed[name][1]
            padded = any(t > s for t, s in zip(trailing, values.shape[1:]))
            kinds.append(
                np.dtype(object) if padded and values.dtype.kind in "OUS" else values.dtype
            )
        out.append((name, np.result_type(*kinds), attrs))
    for dim in _ragged(names):
        out.append((f"{dim}_file_index", np.dtype("int32"), _file_index_attrs(dim)))
    return out


# ----------------------------------------------------------------------------- store


def ensure_root(repo: icechunk.Repository, satellite: int) -> None:
    """Create the root group once, before any product group, so group writers never meet."""
    attrs = {k: v.replace("{NN}", str(satellite)) for k, v in ROOT_ATTRS.items()}
    ensure_root_attrs(repo, attrs, "goes l2 points")


def ensure_root_attrs(repo: icechunk.Repository, attrs: dict, label: str) -> None:
    """Give the root group ``attrs`` (creating it) unless it has them already."""
    for attempt in range(1, 6):
        try:
            root = zarr.open_group(repo.readonly_session("main").store, mode="r")
            if dict(root.attrs) == attrs:
                return
        except (zarr.errors.GroupNotFoundError, FileNotFoundError):
            pass
        session = repo.writable_session("main")
        zarr.open_group(session.store, mode="a").attrs.update(attrs)
        try:
            session.commit(f"{label}: root group", rebase_with=icechunk.ConflictDetector())
            return
        except (icechunk.ConflictError, icechunk.RebaseFailedError):
            if attempt == 5:
                raise
            time.sleep(attempt)


def stored_files(repo: icechunk.Repository, group: str) -> int:
    """How many files a group holds; 0 before its first write."""
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
        return int(node["file_name"].shape[0]) if "file_name" in node else 0
    except (zarr.errors.GroupNotFoundError, FileNotFoundError, KeyError):
        return 0


def stored_packing(repo: icechunk.Repository, group: str) -> dict[str, dict]:
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (zarr.errors.GroupNotFoundError, FileNotFoundError):
        return {}
    return {name: {k: a.attrs.get(k) for k in PACKING} for name, a in node.arrays()}


def check_packing(ds: xr.Dataset, stored: dict[str, dict], group: str) -> None:
    """Packed values only append where they are packed as the group stores them."""
    _check_attrs(((n, v.dtype, v.attrs) for n, v in ds.variables.items()), stored, group)


def _check_attrs(variables, stored: dict[str, dict], group: str) -> None:
    """:func:`check_packing` over ``(name, dtype, attrs)`` triples."""
    for name, dtype, attrs in variables:
        # Times and strings are encoded by the writer, not carried packed.
        if name not in stored or dtype.kind in "MmOUST":
            continue
        for key in PACKING:
            new, old = attrs.get(key), stored[name].get(key)
            if not _agrees(key, new, old):
                raise PackingChanged(f"{group}/{name}: {key} {old!r} stored, {new!r} incoming")


#: Processes that parse files: HDF5 reading holds the GIL, so threads do not help (180
#: ms a lightning file on 8 threads, 20 ms on 8 processes).
PARSE_WORKERS = 8
#: Jobs a parser process runs before it is replaced. A worker otherwise kept the heap of
#: the largest files it ever parsed for the life of the lane. 200 jobs is 1,600 files,
#: so the cost of a replacement (starting a process, importing this module) is rare.
PARSER_TASKS = 200
_PARSER = None
_PARSER_LOCK = threading.Lock()


def _parser():
    global _PARSER
    with _PARSER_LOCK:
        if _PARSER is None:
            from concurrent.futures import ProcessPoolExecutor

            _PARSER = ProcessPoolExecutor(
                PARSE_WORKERS, mp_context=_parser_context(), max_tasks_per_child=PARSER_TASKS
            )
        return _PARSER


def _parser_context():
    """The default start method, or forkserver where it is fork.

    ``max_tasks_per_child`` refuses fork. The default is forkserver on Linux from Python
    3.14 and spawn on macOS, so this changes nothing there.
    """
    import multiprocessing

    context = multiprocessing.get_context()
    if context.get_start_method() == "fork":
        return multiprocessing.get_context("forkserver")
    return context


def release_between_passes(what: str = "goes points") -> None:
    """Give back what a pass held before the lane sleeps for an hour.

    The parser processes (eight, ~200 MB each once they have parsed) are stopped; the
    next pass starts a pool again. Freed heap is returned to the OS: glibc keeps what
    the pass's file bodies, parsed lists and icechunk manifests freed in its arenas, so
    an idle ``--follow`` lane held ~4 GB, besides its workers, until the next pass.

    Args:
        what: Label for the memory log line.
    """
    global _PARSER
    with _PARSER_LOCK:
        pool, _PARSER = _PARSER, None
    if pool is not None:
        pool.shutdown(wait=True, cancel_futures=True)
    release_freed_memory(what)


def _discard_parser(pool) -> None:
    """Drop ``pool`` once one of its workers has died (the OOM killer): a broken pool
    fails every later call, so without this a lane wrote nothing until restarted. Only
    the pool that broke is dropped, so threads sharing it make one replacement."""
    global _PARSER
    with _PARSER_LOCK:
        if _PARSER is pool:
            _PARSER = None
    pool.shutdown(wait=False, cancel_futures=True)


#: The result of a file that killed the process parsing it, even read alone.
CRASHED = "the parser process crashed reading it"

#: Files a worker parses per job (the pool's pickling cost is paid per job).
PARSE_CHUNK = 8


def _read_chunk(read, items: Sequence[tuple[str, bytes]]) -> list:
    return [read(item) for item in items]


def _collect(futures: dict, results: dict) -> list:
    """Store the finished jobs' results; the jobs a dead worker took with it, back."""
    lost = []
    for future, job in futures.items():
        try:
            for index, result in zip(job, future.result()):
                results[index] = result
        except BrokenProcessPool:
            lost.append(job)
    return lost


def _parse(bodies: Sequence[tuple[str, bytes]], read=None) -> list:
    """``read`` over ``bodies``, in worker processes for more than a few.

    ``read`` defaults to :func:`_read_safely`; it must be a module-level function, so
    workers can import it.

    When a worker dies the pool breaks and the jobs it held are lost. They are parsed
    again on a fresh pool while each round loses fewer, then one file per process, so a
    file that crashes the reader is isolated and comes back as :data:`CRASHED` instead
    of failing the partition.
    """
    read = read or _read_safely
    if len(bodies) <= PARSE_CHUNK:
        return [read(item) for item in bodies]
    results: dict[int, object] = {}
    pending = [
        list(range(i, min(i + PARSE_CHUNK, len(bodies))))
        for i in range(0, len(bodies), PARSE_CHUNK)
    ]
    first = True
    while pending:
        pool = _parser()
        futures: dict = {}
        unsent: list = []
        for position, job in enumerate(pending):
            try:
                futures[pool.submit(_read_chunk, read, [bodies[i] for i in job])] = job
            except BrokenProcessPool:  # shared with a thread whose worker just died
                # Jobs not yet submitted count as lost, so they go through the same
                # stall-checked recovery and a pool that keeps breaking cannot loop.
                unsent = pending[position:]
                break
        lost = _collect(futures, results) + unsent
        if not lost:
            return [results[i] for i in range(len(bodies))]
        _discard_parser(pool)
        logger.warning("goes points: a parser process died; parsing again on a new pool")
        stalled = len(lost) == len(pending) and not first
        pending, first = lost, False
        if stalled:
            break
    from concurrent.futures import ProcessPoolExecutor

    for index in (i for job in pending for i in job):
        with ProcessPoolExecutor(1) as alone:
            try:
                results[index] = alone.submit(_read_chunk, read, [bodies[index]]).result()[0]
            except BrokenProcessPool:
                results[index] = CRASHED
    return [results[i] for i in range(len(bodies))]


def _read_safely(item: tuple[str, bytes]) -> dict | str:
    """:func:`read_file`, or why it failed (an unreadable file is left out, not fatal)."""
    key, body = item
    try:
        return read_file(body, key)
    except Exception as exc:  # noqa: BLE001 - reported by the caller
        return f"{type(exc).__name__}: {exc}"


def _stripped(parsed: dict) -> bool:
    """A file published with every variable attribute missing (one GOES-18 DMW file on
    2024-09-04): what its values mean, packed or signed, is not recorded anywhere in it."""
    return not any(attrs for _, _, attrs in parsed.values())


def generations_of(repo: icechunk.Repository, group: str) -> list[str]:
    """``group`` and its packing generations (``<group>_<DDMMYYYY>``), the group first."""
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
        names = list(root.group_keys())
    except (zarr.errors.GroupNotFoundError, FileNotFoundError):
        return [group]
    later = sorted(n for n in names if re.fullmatch(rf"{re.escape(group)}_\d{{8}}", n))
    return [group, *later]


def written_partitions(repo: icechunk.Repository, group: str) -> set[str]:
    """Partitions in the ledger of ``group`` or of any of its generations."""
    done: set[str] = set()
    for name in generations_of(repo, group):
        done |= multidim.ledger(repo, group=name)
    return done


def _generation_name(group: str, partition: str) -> str:
    """``<group>_<DDMMYYYY>`` for a partition named ``YYYY-MM-DD[...]``."""
    return f"{group}_{partition[8:10]}{partition[5:7]}{partition[0:4]}"


def _target(repo: icechunk.Repository, group: str, partition: str, parsed: list) -> tuple:
    """The generation ``parsed`` is packed like (or a new one) and the dataset for it.

    Raises:
        PackingChanged: A new generation is needed but one of its name already exists,
            packed differently; writing into it would mix packings.
    """
    # Each generation is checked against the attributes combine would give the files, so
    # the files are combined once, for the generation they go to: combining for each
    # generation tried held two partition-sized copies when the first did not match.
    variables = _combined_attrs(parsed)
    generations = generations_of(repo, group)
    for name in generations:
        try:
            _check_attrs(variables, stored_packing(repo, name), name)
        except PackingChanged as exc:
            logger.info(f"{name}: {partition} is packed differently ({exc})")
            continue
        return name, combine(parsed, stored_files(repo, name))
    name = _generation_name(group, partition)
    if name in generations:
        raise PackingChanged(f"{name}: needed for {partition}, but exists packed differently")
    logger.info(f"{group}: {partition} starts a new packing generation, {name}")
    return name, combine(parsed, stored_files(repo, name))


def packing_runs(parsed: Sequence[dict]) -> list[list[dict]]:
    """``parsed`` (in file order) cut wherever a variable's packing changes.

    NOAA occasionally repacks a product partway through a partition (GOES-17 GLM on
    2018-11-19 and 2019-10-02, among others); :func:`combine` refuses such a mix, so
    each run of files packed alike is written on its own.
    """
    runs: list[list[dict]] = []
    first: dict[str, dict] = {}
    for result in parsed:
        clash = any(
            name in first and not all(_agrees(k, attrs.get(k), first[name].get(k)) for k in PACKING)
            for name, (_, _, attrs) in result.items()
        )
        if clash or not runs:
            runs.append([])
            first = {}
        runs[-1].append(result)
        for name, (_, _, attrs) in result.items():
            reference = first.setdefault(name, attrs)
            # As combine does: the first units stated hold for the run, so a later file
            # stating other units starts a new one.
            if reference.get("units") is None and attrs.get("units") is not None:
                first[name] = {**reference, "units": attrs["units"]}
    return runs


def write_partition(
    repo: icechunk.Repository,
    group: str,
    partition: str,
    bodies: Sequence[tuple[str, bytes]],
    read=None,
    release_bodies: bool = False,
) -> int:
    """Copy one partition's files into ``group``, or the generation of it they are packed
    like; one commit. Returns files written.

    ``read`` parses one ``(key, body)`` as :func:`_read_safely` does (the default); see
    :func:`_parse`. With ``release_bodies``, the list ``bodies`` is emptied once parsed, so
    the downloaded files are not held while the partition is combined and written.
    """
    keys = [k for k, _ in bodies]
    results = _parse(bodies, read)
    if release_bodies:
        bodies.clear()
    parsed = []
    crashed = []
    for key, result in zip(keys, results):
        if result == CRASHED:
            crashed.append(key)
            logger.warning(f"{group}: {key}: {result}; left out")
        elif isinstance(result, str):
            logger.warning(f"{group}: {key}: {result}")
        elif _stripped(result):
            logger.warning(
                f"{group}: {key}: no variable carries any attribute (units, _Unsigned, "
                "packing, fill), so its raw values cannot be read with certainty; left out"
            )
        else:
            parsed.append(result)
    del results
    if crashed:
        # Such a file can never be stored, so the partition is still ledgered as written.
        logger.warning(
            f"{group}: {partition}: crashed_files={len(crashed)} of {len(keys)} left out: "
            + ", ".join(crashed)
        )
    if not parsed:
        multidim.mark_written(repo, partition, label=group, group=group)
        return 0
    written = len(parsed)
    runs: list = packing_runs(parsed)
    del parsed
    done: set[str] = set()
    if len(runs) > 1:
        logger.info(f"{group}: {partition} changes packing within it; writing {len(runs)} runs")
        done = written_partitions(repo, group)
    # The partition is ledgered by its last run, so one interrupted between runs is
    # written again from the first run not yet in, under ``<partition>#<n>``.
    for number in range(1, len(runs) + 1):
        # Each run's parsed files are dropped once combined, so only the dataset being
        # written is held, not every run's raw lists as well.
        run, runs[number - 1] = runs[number - 1], None
        label = partition if number == len(runs) else f"{partition}#{number}"
        if label in done:
            continue
        target, ds = _target(repo, group, partition, run)
        del run
        fixed = [d for d in ds.dims if d != FILE_DIM and d not in RAGGED.values()]
        multidim.append_partition(repo, ds, label, fixed_dims=fixed, label=target, group=target)
        del ds
    return written


# ----------------------------------------------------------------------------- lane


def available_days(store, prefix: str) -> list[dt.date]:
    days = []
    for year in _children(store, f"{prefix}/"):
        if not year.isdigit() or int(year) < 2017:
            continue
        for doy in _children(store, f"{prefix}/{year}/"):
            if doy.isdigit():
                days.append(dt.date(int(year), 1, 1) + dt.timedelta(int(doy) - 1))
    return days


def day_keys(store, prefix: str, day: dt.date) -> list[str]:
    import obstore

    keys = []
    for batch in obstore.list(store, prefix=f"{prefix}/{day:%Y}/{day.timetuple().tm_yday:03d}/"):
        keys += [o["path"] for o in batch]
    return sorted(keys)


def fetch(store, keys: Sequence[str]) -> list[tuple[str, bytes]]:
    import obstore

    def get(key):
        return key, bytes(obstore.get(store, key).bytes())

    with ThreadPoolExecutor(DOWNLOAD_WORKERS) as pool:
        return list(pool.map(get, keys))


def run_prefix(
    satellite: int,
    prefix: str,
    config: Config,
    start: dt.date | None = None,
    end: dt.date | None = None,
    now: dt.datetime | None = None,
    store=None,
) -> int:
    """Write every settled partition of one source prefix not yet stored. Returns files."""
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    last = (now - SETTLE).date() - dt.timedelta(days=1)
    store = store or source_store(SATELLITES[satellite])
    family = "GLM" if prefix.startswith("GLM") else prefix[len("ABI-L2-") :].rstrip("FCM")
    repo = config.icechunk_repo(store_prefix(satellite), config=repository_config())
    ensure_root(repo, satellite)
    days = [d for d in available_days(store, prefix) if d <= last]
    days = [d for d in days if (start is None or d >= start) and (end is None or d <= end)]
    total = 0
    ledgers: dict[str, set[str]] = {}
    for day in order_days(days, last, RECENT_DAYS):
        keys = [k for k in day_keys(store, prefix, day) if group_of(k)]
        groups: dict[tuple[str, str], list[str]] = {}
        for key in keys:
            groups.setdefault((group_of(key), partition_of(key, day, family)), []).append(key)
        for (group, partition), members in sorted(groups.items()):
            if group not in ledgers:
                ledgers[group] = written_partitions(repo, group)
            if partition in ledgers[group]:
                continue
            try:
                bodies = fetch(store, members)
                total += write_partition(repo, group, partition, bodies, release_bodies=True)
                ledgers[group].add(partition)
                logger.info(f"goes{satellite} {group} {partition}: {len(members)} file(s)")
            except Exception as exc:  # noqa: BLE001 - one bad partition must not stop the rest
                logger.exception(
                    f"goes{satellite} {group} {partition}: {type(exc).__name__}: {exc}"
                )
            finally:
                # The lane does not go through BaseProvider.run_range, whose per-partition
                # trim it would otherwise get: without this glibc kept every partition's
                # freed bodies, lists and manifests, and a lane crept to ~20 GB.
                bodies = None
                release_freed_memory(log=False)
    return total


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--satellite", type=int, required=True, choices=sorted(SATELLITES))
    parser.add_argument("--products", default=",".join(FAMILIES), help="DMW,DMWV,GLM")
    parser.add_argument("--start", type=dt.date.fromisoformat)
    parser.add_argument("--end", type=dt.date.fromisoformat)
    parser.add_argument("--workers", type=int, default=3, help="source prefixes at once")
    parser.add_argument("--follow", action="store_true", help="keep passing, hourly")
    args = parser.parse_args(argv)
    config = get_config()
    store = source_store(SATELLITES[args.satellite])
    top = set(_children(store, ""))
    prefixes = [p for f in args.products.split(",") for p in FAMILIES[f] if p in top]
    while True:
        logger.info(f"goes{args.satellite} points: {prefixes}")
        with ThreadPoolExecutor(args.workers) as pool:
            written = sum(
                pool.map(
                    lambda p: run_prefix(args.satellite, p, config, args.start, args.end),
                    prefixes,
                )
            )
        logger.info(f"goes{args.satellite} points: pass done, {written:,} file(s) copied")
        if not args.follow:
            return 0
        release_between_passes(f"goes{args.satellite} points")
        for _ in range(6):  # an hour, saying so every ten minutes for the box's stall guard
            time.sleep(600)
            logger.info(f"goes{args.satellite} points: waiting for the next pass")


if __name__ == "__main__":
    sys.exit(main())

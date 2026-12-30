"""Writing datasets into icechunk stores.

Replaces the ``write_to_icechunk`` function that appeared in twenty files and the
encoding-dict builder that appeared in seventy-one. The append-or-create decision, the
"already written, skip" guard and the compression settings all live here.
"""

from __future__ import annotations

import contextlib
import itertools
import json
import random
import time
import warnings
from typing import Callable, Iterable, Mapping, Sequence

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
import zarr.codecs
import zarr.errors
from icechunk.xarray import to_icechunk
from loguru import logger

from planetary_datasets.common.codec_level import (
    check_clevel,
    create_clevel,
    set_blosc_level,
    set_codecs_zstd_level,
    write_clevel,
)
from planetary_datasets.common.dataset import coords_match, snap_coords_to

# Coordinates that must line up with the existing store or an append will corrupt it.
ALIGNMENT_COORDS = ("latitude", "longitude", "level", "isobaricInhPa", "height")

# Errors that mean "this store has nothing in it yet" when the repository is also empty.
STORE_READ_ERRORS = (ValueError, KeyError, FileNotFoundError, icechunk.IcechunkError)

#: Raised when a commit races another writer. ``RebaseFailedError`` is the one that
#: actually surfaces when two writers touched the same chunk; catching only
#: ``ConflictError`` leaves that case unhandled.
RACE_ERRORS = (icechunk.ConflictError, icechunk.RebaseFailedError)

#: How many times a racing commit is retried before giving up.
COMMIT_ATTEMPTS = 5

#: Start of the FutureWarning xarray raises when it decodes a timedelta variable - a
#: forecast ``step`` axis, here - from its ``units`` attribute alone.
_TIMEDELTA_DECODE_WARNING = "In a future version, xarray will not decode the variable"


class MisalignedVariables(ValueError):
    """An append would create a variable that spans only part of the append axis.

    ``to_icechunk(append_dim=...)`` makes a variable the store does not hold yet as long as
    the incoming partition only, so it ends up shorter than the axis and its rows sit at the
    wrong steps (see :mod:`planetary_datasets.common.densify`). Adding a variable to a
    populated store has to be a backfill over the whole axis, not an append.
    """


class StoreReadError(RuntimeError):
    """A store that is known to hold data could not be read.

    Distinct from an empty store. Treating this as empty would silently discard the
    archive, so it is raised rather than swallowed.
    """


@contextlib.contextmanager
def quiet_timedelta_decoding():
    """Silence xarray's timedelta-decoding FutureWarning for the duration of a write.

    Appending makes xarray read the store's own coordinates back to validate the write,
    and a ``step`` axis written before xarray started tagging timedelta variables with a
    ``dtype`` attribute - which is every forecast store in this project - warns once per
    append. The flag that settles it, ``decode_timedelta``, cannot be passed through
    icechunk's writer, so it is silenced here instead; every read this project makes
    passes ``decode_timedelta=True`` explicitly, so the future default does not change
    what we get back.

    Use it around bespoke ``to_icechunk`` calls that append to a store with a ``step``.
    """
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message=_TIMEDELTA_DECODE_WARNING, category=FutureWarning)
        yield


def has_committed_data(repo: icechunk.Repository, branch: str = "main") -> bool:
    """True when the repository has at least one commit beyond initialisation.

    ``Repository.open_or_create`` leaves a single "initialized" snapshot behind, so a
    count above one means real data has been written. This is the authoritative
    emptiness check: a failed read must never be mistaken for an empty store, or the
    create-fresh path would overwrite an existing archive.
    """
    # Stop at the second snapshot: this runs before every write, and counting a long
    # store's whole history each time grows with every commit made.
    return next(itertools.islice(repo.ancestry(branch=branch), 1, None), None) is not None


def holds_data(repo: icechunk.Repository, group: str | None = None, session=None) -> bool:
    """True when ``group`` of the repository (or the repository, for None) holds data.

    For the whole repository this is :func:`has_committed_data`. A repository holding
    several groups, each written by its own lane, has commits while one of its groups is
    still absent; that group is empty rather than unreadable, so the check is whether its
    node exists in the snapshot being read.

    Only a node that is confirmed absent counts as no data. Any other failure to read it
    propagates: reporting an unreadable group as empty would let a writer recreate it.
    """
    if group is None:
        return has_committed_data(repo)
    store = (session or repo.readonly_session("main")).store
    try:
        zarr.open_group(store, path=group.strip("/"), mode="r", zarr_format=3)
    except zarr.errors.NodeNotFoundError:
        return False
    return True


def match_string_dtypes(ds: xr.Dataset, existing: xr.Dataset) -> xr.Dataset:
    """Fixed-width string variables of ``ds`` in a dtype the store's array accepts.

    xarray 2026.9 reads a variable-length string array as ``StringDType`` and refuses to
    append a fixed-width ``<U`` one to it ("Mismatched dtypes"), which earlier versions
    accepted; an object array of the same strings appends, and is stored the same way.
    """
    cast = {}
    for name in ds.variables:
        if name not in existing.variables or ds[name].dtype.kind not in "US":
            continue
        stored = existing[name].dtype
        if stored.kind in "OT":
            cast[name] = ds[name].astype(object)
        elif stored.kind == ds[name].dtype.kind and ds[name].dtype.itemsize < stored.itemsize:
            # A narrower fixed width (<U7 into <U9) widens losslessly; xarray 2026.9
            # refuses the mismatch. A wider one is left for xarray to refuse: it would
            # truncate.
            cast[name] = ds[name].astype(stored)
    return ds.assign(cast) if cast else ds


def split_manifests_along(dim: str, chunks: int) -> icechunk.RepositoryConfig:
    """Repository settings that split every array's manifest along ``dim``.

    Unsplit, an array's manifest lists all of its chunks and every commit that touches the
    array writes it again whole, so the bytes a commit writes, and the history keeps,
    grow with the store. Split, each manifest covers ``chunks`` chunks along ``dim`` and
    an append rewrites only the piece it lands in. A reader of one step fetches one piece.

    Args:
        dim: Dimension name to split along, usually the append dimension. Arrays without
            it are not split.
        chunks: Chunks along ``dim`` per manifest piece.
    """
    if chunks < 1:
        raise ValueError(f"manifest split size must be at least 1 chunk, not {chunks}")
    splitting = icechunk.ManifestSplittingConfig.from_dict(
        {
            icechunk.ManifestSplitCondition.AnyArray(): {
                icechunk.ManifestSplitDimCondition.DimensionName(dim): chunks
            }
        }
    )
    return icechunk.RepositoryConfig(manifest=icechunk.ManifestConfig(splitting=splitting))


def build_encoding(
    ds: xr.Dataset,
    append_dim: str = "time",
    clevel: int | None = None,
) -> dict:
    """Build the zstd/bitshuffle encoding dict used for initial writes.

    ``clevel`` defaults to :func:`~planetary_datasets.common.codec_level.create_clevel`:
    9, unless ``PLANETARY_DATASETS_ZSTD_CLEVEL`` asks for another level.
    """
    if clevel is None:
        clevel = create_clevel()
    encoding: dict = {}
    for var in ds.data_vars:
        encoding[var] = {
            "compressors": zarr.codecs.BloscCodec(cname="zstd", clevel=clevel, shuffle="bitshuffle")
        }
    # Only a datetime append dimension gets CF time encoding. Applying it to, say, a
    # string station id fails in the encoder with "ufunc 'rint' not supported".
    if append_dim in ds.coords and np.issubdtype(ds.coords[append_dim].dtype, np.datetime64):
        encoding[append_dim] = {
            "units": "seconds since 1970-01-01",
            "calendar": "standard",
            "dtype": "int64",
        }
    return encoding


def set_zstd_level(
    repo: icechunk.Repository,
    clevel: int,
    group: str | None = None,
    dry_run: bool = False,
    message: str | None = None,
) -> list[str]:
    """Change the Blosc/zstd level later writes to ``group`` compress with.

    Appends take their codecs from each array's stored metadata, so the level a store was
    created with (:func:`build_encoding`'s default 9) holds for its whole life. Level 9
    selects zstd's slowest strategies: measured on VIIRS M-band and METimage granules it
    encodes at 2-12 MB/s a core, where level 7 runs 6-14x faster for 1-4% larger chunks.
    Backfills of large swath stores spend nearly all their time there.

    Only the ``zarr.json`` of each array is rewritten, in one commit. Blosc frames say how
    they were compressed, so chunks already written read back unchanged whatever the
    level. An array's metadata is also what an append changes when it resizes, so run this
    with no writer on the group; a writer that races it fails its commit and redoes it.

    Args:
        repo: Repository to update.
        clevel: Blosc compression level (1-9) for every zstd-compressed array.
        group: Zarr group whose arrays (at any depth) to change; None for the whole store.
        dry_run: Report the arrays that would change without writing anything.
        message: Commit message; a default naming the level is used when omitted.

    Returns:
        Paths of the arrays whose level was (or, with ``dry_run``, would be) changed.

    Raises:
        ValueError: ``clevel`` is outside 1-9.
    """
    from zarr.core.buffer import default_buffer_prototype
    from zarr.core.sync import sync

    check_clevel(clevel)
    session = repo.readonly_session("main") if dry_run else repo.writable_session("main")
    store = session.store
    prototype = default_buffer_prototype()
    root = zarr.open_group(store, mode="r", path=_group_path(group), zarr_format=3)
    changed: list[str] = []
    for _, node in root.members(max_depth=None):
        if not isinstance(node, zarr.Array):
            continue
        key = f"{node.path}/zarr.json"
        meta = json.loads(sync(store.get(key, prototype=prototype)).to_bytes())
        if not set_codecs_zstd_level(meta.get("codecs", []), clevel):
            continue
        changed.append(node.path)
        if not dry_run:
            sync(store.set(key, prototype.buffer.from_bytes(json.dumps(meta).encode())))
    if changed and not dry_run:
        session.commit(message or f"zstd level {clevel} for {len(changed)} array(s)")
    return sorted(changed)


#: Mantissa bits a float32 carries. Keeping all of them is a no-op.
FLOAT32_MANTISSA_BITS = 23

#: Attribute recording how many mantissa bits a variable was rounded to, so a reader can
#: see that the trailing digits are not meaningful rather than inferring it.
KEEPBITS_ATTR = "bitround_keepbits"


def bitround(values: np.ndarray, keepbits: int) -> np.ndarray:
    """Round a float array's mantissa to ``keepbits`` bits, nearest-even.

    Zeroing the low mantissa bits of a float leaves long runs of identical bits, which is
    exactly what the bitshuffle filter in :func:`build_encoding` is there to exploit: the
    compressor then has whole planes of zeros to collapse. It is the single biggest lever
    on the size of these stores — an ocean salinity field is 6.7x smaller under zstd alone
    and 23x smaller with ``keepbits=12`` — and unlike dropping to float16 it is a bounded,
    declared loss rather than a change of type.

    The error is relative: rounding to ``k`` bits leaves a value accurate to roughly one
    part in ``2**k``, so it costs the same fraction of a large value as of a small one.
    Non-finite values pass through untouched.
    """
    array = np.asarray(values)
    if keepbits >= FLOAT32_MANTISSA_BITS or array.dtype.kind != "f":
        return array
    if keepbits < 1:
        raise ValueError(f"keepbits must be >= 1, got {keepbits}")

    original = array.dtype
    # float16 has ten mantissa bits; rounding it to twelve would be a no-op that still
    # paid a round trip through float32, and rounding it lower is better done by not
    # having cast to float16 in the first place.
    if original == np.float16:
        return array

    as32 = array.astype(np.float32)
    bits = as32.view(np.uint32)
    shift = np.uint32(FLOAT32_MANTISSA_BITS - keepbits)
    mask = np.uint32((0xFFFFFFFF >> shift) << shift)
    half = np.uint32(1 << (int(shift) - 1))
    # Add half an interval, minus one, plus the lowest kept bit: the "minus one, plus the
    # tie bit" is what makes an exact tie round to even rather than always up, so a field
    # of ties does not acquire a systematic positive bias.
    ones = (bits >> shift) & np.uint32(1)
    rounded = ((bits + half - np.uint32(1) + ones) & mask).view(np.float32)
    return rounded.astype(original, copy=False)


#: Keepbits below this are not worth storing: at six bits a value is good to one part in
#: 64, which is visible in almost any geophysical field.
MIN_USEFUL_KEEPBITS = 6


def keepbits_for_tolerance(
    magnitude: float,
    absolute_tolerance: float | None = None,
    relative_tolerance: float | None = None,
) -> int:
    """The fewest mantissa bits that hold a quantity to a stated tolerance.

    This is the arithmetic behind a MARS-style per-parameter table: rather than one
    keepbits for a whole dataset, each variable gets the precision its *units* justify.

    Bitrounding is relative — keeping ``k`` bits leaves a value good to about ``2**-(k+1)``
    of itself — so an absolute tolerance has to be converted using the magnitude the
    variable actually reaches::

        k = ceil(log2(magnitude / absolute_tolerance)) - 1

    That is why the same tolerance costs a different number of bits for different
    variables, and why pressure is so expensive: 10 Pa out of 100000 Pa is one part in
    10000, or fourteen bits, while 0.01 K out of 320 K is one part in 32000, fifteen bits.

    Args:
        magnitude: The largest absolute value the variable reaches.
        absolute_tolerance: Largest acceptable error in the variable's own units.
        relative_tolerance: Largest acceptable error as a fraction of the value. Used when
            no absolute tolerance is given.

    Returns:
        Bits to keep, clamped to ``[MIN_USEFUL_KEEPBITS, FLOAT32_MANTISSA_BITS]``.
    """
    if absolute_tolerance is not None:
        if absolute_tolerance <= 0:
            raise ValueError("absolute_tolerance must be positive")
        magnitude = abs(float(magnitude))
        if not np.isfinite(magnitude) or magnitude == 0.0:
            return MIN_USEFUL_KEEPBITS
        ratio = magnitude / absolute_tolerance
    elif relative_tolerance is not None:
        if not 0 < relative_tolerance < 1:
            raise ValueError("relative_tolerance must be in (0, 1)")
        ratio = 1.0 / relative_tolerance
    else:
        raise ValueError("give either absolute_tolerance or relative_tolerance")

    bits = int(np.ceil(np.log2(ratio))) - 1
    return int(np.clip(bits, MIN_USEFUL_KEEPBITS, FLOAT32_MANTISSA_BITS))


def measured_keepbits(
    values, absolute_tolerance: float | None = None, relative_tolerance: float | None = None
) -> int:
    """:func:`keepbits_for_tolerance` with the magnitude taken from the data itself."""
    array = np.asarray(values)
    finite = array[np.isfinite(array)]
    magnitude = float(np.max(np.abs(finite))) if finite.size else 0.0
    return keepbits_for_tolerance(
        magnitude,
        absolute_tolerance=absolute_tolerance,
        relative_tolerance=relative_tolerance,
    )


def bitround_dataset(ds: xr.Dataset, keepbits) -> xr.Dataset:
    """Apply :func:`bitround` to floating point data variables, per variable.

    Args:
        ds: The dataset to round.
        keepbits: Either one number for every variable, or a callable taking a variable
            name and returning the bits to keep for it — or None to store that one
            exactly. Per-variable because how much precision is negligible is a property
            of the quantity, not of the dataset: a wind component crosses zero and is
            differenced to get direction, so it wants every bit it has, while a
            temperature field does not.

    Coordinates are never rounded: they are small, and a rounded latitude would fail the
    alignment check on the next append.
    """
    resolve = keepbits if callable(keepbits) else (lambda _name: keepbits)

    out = ds.copy()
    for name in ds.data_vars:
        bits = resolve(str(name))
        if bits is None or bits >= FLOAT32_MANTISSA_BITS:
            continue
        if ds[name].dtype.kind != "f" or ds[name].dtype == np.float16:
            continue
        rounded = xr.apply_ufunc(
            bitround,
            ds[name],
            kwargs={"keepbits": bits},
            dask="parallelized",
            keep_attrs=True,
            output_dtypes=[ds[name].dtype],
        )
        rounded.attrs = {**ds[name].attrs, KEEPBITS_ATTR: bits}
        out[name] = rounded
    return out


def missing_windows(stored: np.ndarray, desired, window) -> list:
    """The ``desired`` partitions whose window is not completely present in ``stored``.

    Args:
        stored: Times already in the store, as from :func:`existing_times`.
        desired: Partition keys.
        window: Function mapping a key to ``(start, end, expected)``: the half-open time
            window it covers (end exclusive) and how many stored times a complete one holds.

    Returns:
        The keys whose window holds fewer than ``expected`` stored times.
    """
    desired = list(desired)
    if stored.size == 0:
        return desired
    out = []
    for key in desired:
        start, end, expected = window(key)
        inside = (stored >= np.datetime64(start, "ns")) & (stored < np.datetime64(end, "ns"))
        if int(inside.sum()) < expected:
            out.append(key)
    return out


#: Name of the 0/1 flag that marks a step of a dense-grid group as written.
INGESTED = "ingested"
#: Entries of the group's ``revisions`` attribute that are kept; every revision is also in its
#: commit message, and ``revisions_total`` counts all revised values ever.
REVISIONS_KEPT = 100


def dense_grid(start, end, step) -> pd.DatetimeIndex:
    """The regular time grid ``[start, end)`` a dense group preallocates."""
    return pd.date_range(start, end, freq=step, inclusive="left")


def ingested_times(repo: icechunk.Repository, group: str) -> np.ndarray:
    """Times of the steps already written to a dense-grid group (empty before the first write)."""
    try:
        ds = xr.open_zarr(
            repo.readonly_session("main").store, group=group, consolidated=False, chunks=None
        )
    except STORE_READ_ERRORS:
        return np.array([], dtype="datetime64[ns]")
    if INGESTED not in ds:
        return np.array([], dtype="datetime64[ns]")
    return ds["time"].values[ds[INGESTED].values.astype(bool)]


def _dense_template(ds: xr.Dataset, grid: pd.DatetimeIndex, chunk_steps: int) -> xr.Dataset:
    """An all-NaN dataset on the whole ``grid`` with the variables and coordinates of ``ds``."""
    import dask.array as da

    variables = {}
    for name, var in ds.data_vars.items():
        shape = (grid.size, *var.shape[1:])
        chunks = (chunk_steps, *var.shape[1:])
        dtype = var.dtype if var.dtype.kind == "f" else np.float32
        variables[name] = (var.dims, da.full(shape, np.nan, dtype=dtype, chunks=chunks))
    variables[INGESTED] = (
        ("time",),
        da.zeros(grid.size, dtype=np.int8, chunks=chunk_steps),
    )
    coords = {k: v for k, v in ds.coords.items() if k != "time"}
    out = xr.Dataset(variables, coords={"time": grid, **coords}, attrs=ds.attrs)
    for name in ds.data_vars:
        out[name].attrs = ds[name].attrs
    out[INGESTED].attrs = {
        "long_name": "step has been written from upstream",
        "flag_values": np.array([0, 1], dtype="int8"),
        "flag_meanings": "not_ingested ingested",
        "comment": (
            "Where 0, the data variables are NaN because the step is not ingested yet. Where 1, "
            "a NaN means upstream had no value for that step."
        ),
    }
    return out


def add_group_item(repo: icechunk.Repository, group: str, attribute: str, item: str) -> bool:
    """Add ``item`` to the JSON list attribute ``attribute`` of ``group`` (once), in a commit.

    Used for facts about the source that a reader cannot tell from the data, such as months for
    which upstream publishes nothing. Nothing happens when the item is already listed or the
    group does not exist yet.

    Returns:
        Whether a commit was made.
    """
    for attempt in range(COMMIT_ATTEMPTS):
        session = repo.writable_session("main")
        try:
            zgroup = zarr.open_group(session.store, path=group, mode="r+")
        except STORE_READ_ERRORS:
            return False
        items = json.loads(zgroup.attrs.get(attribute, "[]"))
        if item in items:
            return False
        zgroup.attrs[attribute] = json.dumps(sorted([*items, item]))
        try:
            message = f"Record {item} in {group} {attribute}"
            session.commit(message, rebase_with=icechunk.ConflictDetector())
            return True
        except RACE_ERRORS:
            if attempt == COMMIT_ATTEMPTS - 1:
                raise
            _backoff(attempt)
    return False


#: A month that ended longer ago than this and has no rows is recorded as empty upstream.
EMPTY_AFTER = pd.Timedelta("60D")


def is_settled_empty(month, closed: bool = False, now=None) -> bool:
    """Whether a month without rows can be recorded as "no data upstream".

    Only for a closed group (``closed``: the source's range is over) or a month that ended more
    than ``EMPTY_AFTER`` ago; a recent month of an open group may simply not be published yet.
    """
    if closed:
        return True
    now = pd.Timestamp(now) if now is not None else pd.Timestamp.now("UTC").tz_localize(None)
    return month_window(month)[1] + EMPTY_AFTER <= now


def record_empty_month(
    repo: icechunk.Repository, group: str, month, closed: bool = False, now=None
) -> bool:
    """List ``month`` in the group attribute ``upstream_empty_months`` if it is settled empty.

    Returns:
        Whether a commit was made.
    """
    if not is_settled_empty(month, closed, now):
        return False
    return add_group_item(repo, group, "upstream_empty_months", f"{pd.Timestamp(month):%Y-%m}")


def last_source_step(
    ds: xr.Dataset, block: int = 20000, known: pd.Timestamp | None = None
) -> pd.Timestamp | None:
    """The last step of ``ds`` at which any data variable has a value, or None.

    Reads the ``ingested`` flags first and then scans backwards from the last ingested step in
    blocks of ``block`` steps, so it touches only the tail of the store. With ``known`` (the
    last source step found earlier) the scan stops there and returns it when nothing is newer
    and ``known`` still holds a value, so a source that stopped long ago does not rescan its
    whole NaN tail on every run. If the value at ``known`` has since been revised to NaN, the
    scan continues below it.
    """
    ingested = np.flatnonzero(ds[INGESTED].values.astype(bool))
    if ingested.size == 0:
        return None
    names = [name for name in ds.data_vars if name != INGESTED]

    def scan(low: int, high: int) -> pd.Timestamp | None:
        while high > low:
            start = max(low, high - block)
            part = ds.isel(time=slice(start, high))
            present = np.zeros(high - start, dtype=bool)
            for name in names:
                values = part[name].values
                present |= ~np.isnan(values.reshape(values.shape[0], -1)).all(axis=1)
            if present.any():
                return pd.Timestamp(part["time"].values[np.flatnonzero(present)[-1]])
            high = start
        return None

    stop = int(ingested[-1]) + 1
    if known is None or known not in ds.indexes["time"]:
        return scan(0, stop)
    floor = int(ds.indexes["time"].get_loc(known))
    found = scan(floor + 1, stop)
    if found is not None:
        return found
    if floor < stop and scan(floor, floor + 1) is not None:
        return known
    return scan(0, min(floor, stop))


#: A NaN tail shorter than this (hourly data on a finer grid ends up to an hour early) is not
#: reported as the source having stopped.
UPSTREAM_TAIL_MIN = pd.Timedelta("1D")


def record_upstream_state(
    repo: icechunk.Repository, group: str, month=None, closed: bool = False, now=None
) -> bool:
    """Keep ``upstream_empty_months`` and ``upstream_end`` of ``group`` true, in one commit.

    ``upstream_end`` is the last step with source data, recorded only while it is earlier than
    the last ingested step by more than ``UPSTREAM_TAIL_MIN`` (the source stopped, so the end of
    the store is a NaN tail that is not a gap); it is moved when the last source step changes and
    removed when the tail is gone.
    ``month``, when given and settled empty (see :func:`is_settled_empty`), is listed in
    ``upstream_empty_months``. The change and a ``revisions`` note go into a single commit.

    Returns:
        Whether a commit was made.
    """
    for attempt in range(COMMIT_ATTEMPTS):
        session = repo.writable_session("main")
        try:
            ds = xr.open_zarr(session.store, group=group, consolidated=False, chunks=None)
            zgroup = zarr.open_group(session.store, path=group, mode="r+")
        except STORE_READ_ERRORS:
            return False
        changes, updates, removals = [], {}, []
        if month is not None and is_settled_empty(month, closed, now):
            label = f"{pd.Timestamp(month):%Y-%m}"
            listed = json.loads(zgroup.attrs.get("upstream_empty_months", "[]"))
            if label not in listed:
                updates["upstream_empty_months"] = json.dumps(sorted([*listed, label]))
                changes.append(f"{label} empty upstream")
        stored = zgroup.attrs.get("upstream_end")
        last = last_source_step(ds, known=pd.Timestamp(stored) if stored else None)
        ingested = ds["time"].values[ds[INGESTED].values.astype(bool)]
        tail = (
            last is not None
            and ingested.size > 0
            and pd.Timestamp(ingested[-1]) - last > UPSTREAM_TAIL_MIN
        )
        if tail and stored != last.isoformat():
            updates["upstream_end"] = last.isoformat()
            changes.append(f"upstream_end {last.isoformat()}")
        elif not tail and stored is not None:
            removals.append("upstream_end")
            changes.append("upstream_end removed")
        if not changes:
            return False
        for key, value in updates.items():
            zgroup.attrs[key] = value
        for key in removals:
            del zgroup.attrs[key]
        change = f"{group}: " + ", ".join(changes)
        add_revision(zarr.open_group(session.store, mode="r+"), change, session.snapshot_id)
        try:
            session.commit(f"revision: {change}"[:200], rebase_with=icechunk.ConflictDetector())
            return True
        except RACE_ERRORS:
            if attempt == COMMIT_ATTEMPTS - 1:
                raise
            _backoff(attempt)
    return False


def add_group_count(repo: icechunk.Repository, group: str, attribute: str, count: int) -> None:
    """Add ``count`` to the integer attribute ``attribute`` of ``group`` in a new commit.

    Used to keep a running tally on the store (for example values that could not be parsed),
    so that a problem is visible to a reader and not only in a log. A zero count does nothing.
    """
    if count <= 0:
        return
    for attempt in range(COMMIT_ATTEMPTS):
        session = repo.writable_session("main")
        zgroup = zarr.open_group(session.store, path=group, mode="r+")
        zgroup.attrs[attribute] = int(zgroup.attrs.get(attribute, 0)) + int(count)
        try:
            message = f"Add {count} to {group} {attribute}"
            session.commit(message, rebase_with=icechunk.ConflictDetector())
            return
        except RACE_ERRORS:
            if attempt == COMMIT_ATTEMPTS - 1:
                raise
            _backoff(attempt)


def month_window(start) -> tuple[pd.Timestamp, pd.Timestamp]:
    """The calendar month beginning at ``start``: its first day and the first day after it."""
    first = pd.Timestamp(start)
    return first, first + pd.offsets.MonthBegin(1)


def month_steps(start, step: str) -> tuple[pd.Timestamp, pd.Timestamp, int]:
    """The month at ``start``, its end, and the number of ``step`` steps it holds."""
    first, end = month_window(start)
    return first, end, int((end - first) / pd.Timedelta(step))


class RefreshRecentMixin:
    """``refresh_recent`` for a provider with monthly ``partitions`` and ``run_partition``.

    Attributes:
        revision_months: How many of the most recent final months ``refresh_recent`` rechecks.
    """

    revision_months: int = 3

    def refresh_recent(self, now=None, months: int | None = None) -> int:
        """Re-fetch the last ``months`` final months and apply upstream revisions.

        Args:
            now: Reference time, naive UTC (default: the current time).
            months: How many of the most recent final months to recheck (default:
                ``revision_months``).

        Returns:
            The number of months in which something was written.
        """
        count = months if months is not None else self.revision_months
        recent = self.partitions(end=now)[-count:]
        return sum(bool(self.run_partition(month, refresh=True)) for month in recent)


def _runs(mask: np.ndarray) -> list[tuple[int, int]]:
    """Half-open index ranges of the contiguous True runs of ``mask``."""
    edges = np.diff(np.concatenate([[0], mask.astype(np.int8), [0]]))
    return list(zip(np.flatnonzero(edges == 1), np.flatnonzero(edges == -1)))


def write_dense_region(
    repo: icechunk.Repository,
    ds: xr.Dataset,
    group: str,
    grid: pd.DatetimeIndex,
    chunk_steps: int,
    message: str,
    revise: bool = False,
    attempts: int = COMMIT_ATTEMPTS,
    unlist: tuple[str, str] | None = None,
) -> int:
    """Write ``ds`` into its slots of a group whose time axis is the whole preallocated ``grid``.

    The group is created on first use with every step NaN and ``ingested`` 0. ``ds`` must be a
    contiguous run of ``grid`` with ``time`` as the first dimension of every variable. It is
    written by index, so the time axis never changes and stays sorted whatever order months
    arrive in. Only the contiguous runs of steps that are not yet ``ingested`` are written; the
    steps already ingested keep their values.

    With ``revise`` the steps already ingested are compared with ``ds`` too, and where upstream
    now gives a different value (a NaN upstream never overwrites a stored value) the new value
    is written in the same commit, so the old value stays in the repository history. Each
    revision is counted per variable in the commit message and appended to the group's
    ``revisions`` attribute (a JSON list of ``{"at", "variable", "count", "first", "last"}``,
    the last ``REVISIONS_KEPT`` entries) with the running ``revisions_total`` of revised values.

    Args:
        repo: Target repository.
        ds: Data on a contiguous slice of ``grid``.
        group: Zarr group.
        grid: The full preallocated grid.
        chunk_steps: Chunk length along ``time`` when the group is created.
        message: Commit message.
        revise: Apply upstream revisions of already ingested steps.
        attempts: Retries for a commit that races another writer.
        unlist: ``(attribute, item)``: remove ``item`` from that JSON list group attribute in
            the same commit as the data (for example a month once recorded as empty upstream).

    Returns:
        The number of steps written (new steps plus revised ones; 0 when nothing changed).

    Raises:
        ValueError: If ``ds`` has times outside ``grid`` (the preallocated axis ends at
            ``grid[-1]``; extend the horizon) or not a contiguous run of it.
    """
    if ds.sizes["time"] == 0:
        return 0
    positions = grid.get_indexer(pd.DatetimeIndex(ds["time"].values))
    if (positions < 0).any():
        raise ValueError(
            f"times {pd.DatetimeIndex(ds['time'].values[positions < 0])[[0, -1]].tolist()} fall "
            f"outside the preallocated grid {grid[0]} .. {grid[-1]}; extend the horizon"
        )
    if not (np.diff(positions) == 1).all():
        raise ValueError("dataset times must be a contiguous run of the preallocated grid")
    start, stop = int(positions[0]), int(positions[-1]) + 1
    for attempt in range(attempts):
        session = repo.writable_session("main")
        try:
            existing = xr.open_zarr(session.store, group=group, consolidated=False, chunks=None)
        except STORE_READ_ERRORS as exc:
            if holds_data(repo, group, session=session):
                raise StoreReadError(f"{group} holds data but could not be read: {exc}") from exc
            template = _dense_template(ds, grid, chunk_steps)
            with quiet_timedelta_decoding():
                to_icechunk(template, session, group=group, encoding=build_encoding(template))
            session.commit(f"Preallocate {group}", rebase_with=icechunk.ConflictDetector())
            continue
        have = existing[INGESTED].isel(time=slice(start, stop)).values.astype(bool)
        values, revised = {}, {}
        changed_any = np.zeros(stop - start, dtype=bool)
        for name in ds.data_vars:
            kept = existing[name].isel(time=slice(start, stop)).values
            new = ds[name].values.astype(kept.dtype)
            mask = have.reshape((-1,) + (1,) * (kept.ndim - 1))
            changed = np.zeros_like(new, dtype=bool)
            if revise:
                changed = mask & ~np.isnan(new) & ~(new == kept)
            take_new = ~mask | changed
            values[name] = np.where(take_new, new, kept)
            step_changed = changed.reshape(changed.shape[0], -1).any(axis=1)
            if step_changed.any():
                revised[name] = step_changed
                changed_any |= step_changed
        write_mask = ~have | changed_any
        if not write_mask.any():
            return 0
        out = ds.copy(deep=True)
        for name, array in values.items():
            out[name] = (ds[name].dims, array)
        out[INGESTED] = (("time",), np.ones(stop - start, dtype=np.int8))
        log = []
        for name, step_changed in revised.items():
            times = ds["time"].values[step_changed]
            log.append(
                {
                    "variable": name,
                    "count": int(step_changed.sum()),
                    "first": str(pd.Timestamp(times[0])),
                    "last": str(pd.Timestamp(times[-1])),
                }
            )
        try:
            for run_start, run_stop in _runs(write_mask):
                part = out.isel(time=slice(run_start, run_stop))
                part = part.drop_vars([v for v in part.variables if "time" not in part[v].dims])
                with quiet_timedelta_decoding():
                    to_icechunk(
                        part,
                        session,
                        group=group,
                        region={"time": slice(start + run_start, start + run_stop)},
                        safe_chunks=False,
                    )
            commit_message = message
            if unlist is not None:
                zgroup = zarr.open_group(session.store, path=group, mode="r+")
                listed = json.loads(zgroup.attrs.get(unlist[0], "[]"))
                if unlist[1] in listed:
                    listed.remove(unlist[1])
                    zgroup.attrs[unlist[0]] = json.dumps(listed)
            if log:
                zgroup = zarr.open_group(session.store, path=group, mode="r+")
                previous = json.loads(zgroup.attrs.get("revisions", "[]"))
                stamped = [{**row, "at": pd.Timestamp.now("UTC").isoformat()} for row in log]
                zgroup.attrs["revisions"] = json.dumps((previous + stamped)[-REVISIONS_KEPT:])
                zgroup.attrs["revisions_total"] = int(zgroup.attrs.get("revisions_total", 0)) + sum(
                    row["count"] for row in log
                )
                summary = "; ".join(
                    f"{r['variable']}: {r['count']} ({r['first']}..{r['last']})" for r in log
                )
                commit_message = f"{message} [revised {summary}]"
            session.commit(commit_message, rebase_with=icechunk.ConflictDetector())
        except RACE_ERRORS as exc:
            if attempt == attempts - 1:
                raise
            logger.warning(f"write raced another writer ({type(exc).__name__}), retrying")
            _backoff(attempt)
            continue
        return int(write_mask.sum())
    raise RuntimeError("unreachable")


def existing_times(
    repo: icechunk.Repository, append_dim: str = "time", group: str | None = None
) -> np.ndarray:
    """Return the values already present along ``append_dim`` (in ``group``, if given).

    An empty array is returned when the store or group does not exist yet or has no such
    coordinate, which is the normal state before the first write.
    """
    try:
        ds = xr.open_zarr(
            repo.readonly_session("main").store,
            group=group,
            consolidated=False,
            decode_timedelta=True,
        )
    except STORE_READ_ERRORS as exc:
        if holds_data(repo, group):
            raise StoreReadError(
                f"store holds committed data but could not be read ({type(exc).__name__}: {exc}). "
                "Refusing to report it as empty."
            ) from exc
        logger.debug(f"store is empty ({type(exc).__name__})")
        return np.array([])
    if append_dim not in ds.coords:
        return np.array([])
    return ds.coords[append_dim].values


def latest_time(repo: icechunk.Repository, append_dim: str = "time") -> pd.Timestamp | None:
    """The last value stored along ``append_dim``, or None for an empty store.

    :func:`write_to_icechunk` only appends after this, so it is also the answer to
    "would the store still accept a step at t?": only if ``t`` is later.
    """
    present = existing_times(repo, append_dim)
    return pd.Timestamp(present.max()) if present.size else None


def has_timestep(repo: icechunk.Repository, timestep, append_dim: str = "time") -> bool:
    """True when ``timestep`` is already present in the store."""
    times = existing_times(repo, append_dim=append_dim)
    if times.size == 0:
        return False
    value = getattr(timestep, "to_numpy", lambda: timestep)()
    return bool(np.isin(value, times).any())


def missing_timesteps(
    repo: icechunk.Repository,
    desired: Sequence,
    append_dim: str = "time",
) -> list:
    """Return the subset of ``desired`` that is not yet in the store, in order.

    One vectorised membership test: testing each value on its own re-sorted the stored axis
    every time, which for OPERA rainfall (77,000 hours against 300,000 stored frames) took
    longer than the lane's stall allowance before a pass could start.
    """
    desired = list(desired)
    times = existing_times(repo, append_dim=append_dim)
    if times.size == 0 or not desired:
        return desired
    values = np.asarray([getattr(t, "to_numpy", lambda t=t: t)() for t in desired])
    stored = np.isin(values, times)
    return [t for t, present in zip(desired, stored) if not present]


def missing_periods(
    repo: icechunk.Repository,
    desired: Sequence,
    unit: str = "D",
    append_dim: str = "time",
) -> list:
    """Return the timestamps in ``desired`` whose *period* is not represented in the store.

    :func:`missing_timesteps` asks whether an exact value is stored, which only works when
    the partition timestamp is itself one of the stored values. It is not for a swath
    archive keyed by granule time, or for a forecast archive whose initialisation dates
    fall inside the partition rather than on its first instant: there the question is
    "does the store already hold anything from this day/month?".

    Args:
        repo: Target repository.
        desired: Partition timestamps to test.
        unit: numpy datetime64 unit naming the period, e.g. ``D`` for a day or ``M`` for a
            month.
        append_dim: Dimension holding the stored timestamps.
    """
    times = existing_times(repo, append_dim=append_dim)
    if times.size == 0:
        return list(desired)
    # Truncated inside numpy: a Python set of Timestamps costs gigabytes once a swath
    # store holds tens of millions of scan times, and this runs before every partition.
    stored = np.unique(times.astype(f"datetime64[{unit}]"))
    wanted = np.array([np.datetime64(t, unit) for t in desired], dtype=f"datetime64[{unit}]")
    return [t for t, present in zip(desired, np.isin(wanted, stored)) if not present]


def already_stored(incoming: np.ndarray, present: np.ndarray) -> np.ndarray:
    """Mask of the ``incoming`` append-axis values that are in ``present``.

    ``np.isin`` on object arrays (string ids, such as the JPSS ``granule`` axis) compares
    every element of ``present`` against ``incoming`` in a Python-level loop: ~10^10
    comparisons for a few thousand ids against a group of ~10^7. A hash lookup is
    linear in both, and gives the same answer for every dtype.
    """
    incoming = np.atleast_1d(incoming)
    present = np.atleast_1d(present)
    if incoming.dtype.kind == "O" or present.dtype.kind == "O":
        return np.asarray(pd.Index(incoming).isin(present), dtype=bool)
    return np.isin(incoming, present)


def _backoff(attempt: int) -> None:
    """Sleep a jittered exponential interval before retrying a raced commit."""
    time.sleep(min(2**attempt, 30) * (0.5 + random.random()))


def _group_path(group: str | None) -> str:
    """``group`` as a Zarr path inside the store ('' for the root)."""
    return (group or "").strip("/")


def _axis_arrays(group: zarr.Group, append_dim: str) -> list[tuple[str, zarr.Array, int]]:
    """Every array in ``group`` that spans ``append_dim``, with the axis it spans it on.

    Arrays without the dimension - a static 2-D ``latitude``, the model level
    coefficients - are left alone: growing the append axis does not move them.
    """
    found = []
    for path, array in group.arrays():
        dims = tuple(array.metadata.dimension_names or ())
        if append_dim in dims:
            found.append((path, array, dims.index(append_dim)))
    return found


#: Largest array, uncompressed, that reordering rewrites rather than remaps.
#:
#: An array chunked several steps per chunk along the append axis cannot be remapped (a
#: chunk can only move whole), so its steps are read back in sorted order and written
#: again. The virtual RadF stores hold such arrays: the per-scan metadata, and a per-scan
#: copy of the fixed grid coordinates that is ~25 GB uncompressed on a seven-year store
#: but compresses to almost nothing. Anything past this is refused rather than copied.
REORDER_REWRITE_LIMIT_BYTES = 128 * 2**30

#: Threads rewriting the blocks of one such array.
REORDER_REWRITE_WORKERS = 16


def _rewritten(array: zarr.Array, axis: int) -> bool:
    """True when reordering has to rewrite ``array`` rather than remap its chunks."""
    return array.chunks[axis] != 1


def unreorderable_reason(
    repo: icechunk.Repository, append_dim: str = "time", group: str | None = None
) -> str | None:
    """Why this store's append axis cannot be reordered, or None when it can be.

    Reordering remaps chunks through :meth:`icechunk.Session.reindex_array`, which moves
    whole chunks. An array holding several steps per chunk along ``append_dim`` is
    rewritten instead (see :func:`_rewrite_sorted`), which costs a read and a write of it;
    one larger than :data:`REORDER_REWRITE_LIMIT_BYTES` is refused here. ``group`` names the
    Zarr group holding the axis, for a store with several datasets (None is the root).
    """
    session = repo.readonly_session("main")
    try:
        opened = zarr.open_group(session.store, path=_group_path(group), mode="r", zarr_format=3)
    except STORE_READ_ERRORS as exc:
        return f"store could not be opened ({type(exc).__name__}: {exc})"
    for path, array, axis in _axis_arrays(opened, append_dim):
        if path == append_dim:
            continue
        if _rewritten(array, axis) and array.nbytes > REORDER_REWRITE_LIMIT_BYTES:
            return (
                f"{path} is chunked {array.chunks[axis]} steps per chunk along "
                f"{append_dim} and holds {array.nbytes / 2**30:.0f} GiB; reordering "
                f"rewrites such arrays only up to "
                f"{REORDER_REWRITE_LIMIT_BYTES / 2**30:.0f} GiB"
            )
    return None


def _encode_axis(array: zarr.Array, values: np.ndarray) -> np.ndarray:
    """Encode append-axis values the way the stored coordinate array holds them.

    A datetime axis is written CF-encoded (``seconds since 1970-01-01`` by
    :func:`build_encoding`), so the raw integers have to be rebuilt from the array's own
    ``units``/``calendar``. Anything else - a station id, an integer member number - is
    stored as-is.
    """
    if not np.issubdtype(np.asarray(values).dtype, np.datetime64):
        return np.asarray(values).astype(array.dtype)
    encoded, _, _ = xr.coding.times.encode_cf_datetime(
        values,
        units=array.attrs["units"],
        calendar=array.attrs.get("calendar", "standard"),
    )
    return encoded.astype(array.dtype)


def _rewrite_sorted(
    array: zarr.Array,
    source: zarr.Array,
    axis: int,
    sources: np.ndarray,
) -> None:
    """Write ``array`` so that step ``i`` holds ``source``'s step ``sources[i]``.

    For an array chunked several steps per chunk along ``axis``, which
    :meth:`icechunk.Session.reindex_array` cannot remap. ``source`` is the same array in
    the snapshot the reorder started from, so nothing is read after it was overwritten.
    The work goes one chunk-row of steps at a time, skipping rows whose steps do not move,
    so it costs a read and a write of the part of the array that moves. ``sources`` holds
    -1 for a position no existing step maps onto; those keep the fill value.
    """
    from concurrent.futures import ThreadPoolExecutor

    step = array.chunks[axis]
    n = len(sources)

    def block(start: int) -> None:
        stop = min(start + step, n)
        wanted = sources[start:stop]
        if np.array_equal(wanted, np.arange(start, stop)):
            return
        keep = wanted >= 0
        if not keep.any():
            return
        selection: list = [slice(None)] * array.ndim
        selection[axis] = wanted[keep]
        values = source.get_orthogonal_selection(tuple(selection))
        if keep.all():
            selection[axis] = slice(start, stop)
            array[tuple(selection)] = values
            return
        for offset, value in zip(np.flatnonzero(keep), np.moveaxis(values, axis, 0)):
            selection[axis] = start + int(offset)
            array[tuple(selection)] = value

    with ThreadPoolExecutor(max_workers=REORDER_REWRITE_WORKERS) as pool:
        list(pool.map(block, range(0, n, step)))


def _reorder_axis(
    session: icechunk.Session,
    append_dim: str,
    old: pd.Index,
    new: pd.Index,
    source: zarr.Group | None = None,
    only: Mapping[str, tuple[int, int, int] | None] | None = None,
    group: str | None = None,
) -> None:
    """Move the append axis from ``old`` to ``new``, taking existing chunks with it.

    ``new`` must contain every value in ``old``. Arrays are resized along ``append_dim``
    and their chunks remapped with :meth:`icechunk.Session.reindex_array`: a manifest
    rewrite, so no chunk is read or copied however much data the store holds. Positions no
    existing chunk maps onto are left empty and read back as fill values. An array chunked
    several steps per chunk cannot be remapped, and is rewritten from ``source``, the store
    as it was before the reorder (see :func:`_rewrite_sorted`).

    With ``only``, just the arrays at its paths are moved, each wholly or, given a block
    ``(axis, start, stop)``, only its chunks with an index in ``start:stop`` along that
    other axis; the rest stay where they are. A large reorder is split over several
    commits that way. Chunks whose position does not change are not touched.

    ``group`` is the Zarr group holding the axis (None for the root); ``source`` must be that
    same group in the earlier snapshot.

    Nothing is committed here, and nothing else may be writing to the store while it runs;
    see :func:`sort_append_axis`, its only caller.
    """
    forward_map = new.get_indexer(old)
    backward_map = {int(dst): src for src, dst in enumerate(forward_map)}
    # A pure append leaves every existing chunk exactly where it is.
    moved = not np.array_equal(forward_map, np.arange(len(old)))

    prefix = f"{_group_path(group)}/" if _group_path(group) else ""
    opened = zarr.open_group(session.store, path=_group_path(group), mode="r+", zarr_format=3)
    for path, array, axis in _axis_arrays(opened, append_dim):
        if only is not None and path not in only:
            continue
        shape = list(array.shape)
        shape[axis] = len(new)
        if path == append_dim:
            array.resize(tuple(shape))
            array[:] = _encode_axis(array, new.values)
            continue
        array.resize(tuple(shape))
        if not moved:
            continue
        if _rewritten(array, axis):
            if source is None:
                raise ValueError(
                    f"{path} is chunked {array.chunks[axis]} steps per chunk along "
                    f"{append_dim}; reordering it needs the store as it was before"
                )
            sources = np.array([backward_map.get(i, -1) for i in range(len(new))])
            _rewrite_sorted(array, source[path], axis, sources)
            continue

        block = only.get(path) if only is not None else None

        def inside(coord, block=block):
            return block is None or block[1] <= coord[block[0]] < block[2]

        def forward(coord, axis=axis, inside=inside):
            coord = list(coord)
            target = int(forward_map[coord[axis]])
            if not inside(coord) or target == coord[axis]:
                return None  # left in place, and not recorded in the commit
            coord[axis] = target
            return coord

        def backward(coord, axis=axis, inside=inside):
            coord = list(coord)
            if not inside(coord):
                return coord
            source = backward_map.get(coord[axis])
            if source is None:
                return None
            coord[axis] = source
            return coord

        session.reindex_array(f"/{prefix}{path}", forward, backward)


def axis_is_sorted(
    repo: icechunk.Repository, append_dim: str = "time", group: str | None = None
) -> bool:
    """True when the append axis (of ``group``, if given) is in order, so it needs no reordering."""
    return pd.Index(
        existing_times(repo, append_dim=append_dim, group=group)
    ).is_monotonic_increasing


#: Most chunk references one sort commit may move. Icechunk records every moved
#: reference in the commit's change set, about 16 bytes each, in a flatbuffer limited to
#: 2 GiB (some 134 million references); it warns from 50 million. A sort moving more than
#: this is staged over several commits, a batch of arrays at a time.
SORT_REFS_PER_COMMIT = 40_000_000


def _chunk_count(array: zarr.Array) -> int:
    return int(np.prod([-(-n // c) for n, c in zip(array.shape, array.chunks)], dtype=np.int64))


def _sort_batches(
    group: zarr.Group, append_dim: str, budget: int
) -> list[dict[str, tuple[int, int, int] | None]]:
    """The axis arrays in batches of at most ``budget`` chunks, the axis itself first.

    An array larger than the budget is cut into blocks of whole chunk rows along its
    longest other axis, each within the budget (Icechunk records every chunk an array's
    reindex visits, so a block is the only way to sort an array too large for one commit).
    Arrays that are rewritten rather than remapped are never cut.
    """
    parts: list[tuple[str, tuple[int, int, int] | None, int]] = []
    arrays = sorted(_axis_arrays(group, append_dim), key=lambda a: (a[0] != append_dim, a[0]))
    for path, array, axis in arrays:
        n = _chunk_count(array)
        grid = [-(-size // chunk) for size, chunk in zip(array.shape, array.chunks)]
        others = [i for i in range(array.ndim) if i != axis]
        if n <= budget or not others or _rewritten(array, axis):
            parts.append((path, None, n))
            continue
        cut = max(others, key=lambda i: grid[i])
        per_row = n // grid[cut]
        rows = max(1, budget // per_row)
        for start in range(0, grid[cut], rows):
            stop = min(start + rows, grid[cut])
            parts.append((path, (cut, start, stop), per_row * (stop - start)))

    batches: list[dict[str, tuple[int, int, int] | None]] = [{}]
    size = 0
    for path, block, n in parts:
        if batches[-1] and (size + n > budget or path in batches[-1]):
            batches.append({})
            size = 0
        batches[-1][path] = block
        size += n
    return [b for b in batches if b]


def _sort_parts_done(
    repo: icechunk.Repository, branch: str, tip: str, message: str, total: int
) -> int | None:
    """How many parts of a staged sort ``branch`` already holds, or None if it is not ours.

    The branch is ours when its history leads straight back to ``tip`` through part
    commits of this same sort (same step count and number of parts), parts 1, 2, ... in
    order. Anything else is a leftover to discard.
    """
    parts = []
    for snapshot in repo.ancestry(branch=branch):
        if snapshot.id == tip:
            break
        parts.append(snapshot.message)
    else:
        return None
    parts.reverse()
    expected = [f"{message}, part {i}/{total}" for i in range(1, len(parts) + 1)]
    return len(parts) if parts == expected and len(parts) <= total else None


def _sort_staged(
    repo: icechunk.Repository,
    append_dim: str,
    tip: str,
    old: pd.Index,
    batches: list[dict[str, tuple[int, int, int] | None]],
    source: zarr.Group,
    group: str | None = None,
) -> None:
    """Sort on a scratch branch a batch of arrays per commit, then move ``main`` to it.

    ``main`` moves once, from ``tip`` to the sorted snapshot, so readers never see a
    half-sorted store; if anything wrote to ``main`` meanwhile the move is refused.

    A sort that was interrupted resumes after its last committed part: the batches depend
    only on ``tip``, so while ``main`` is still at ``tip`` the parts already on the scratch
    branch are still right. Scratch branches of other snapshots are stale and dropped.
    """
    prefix = f"sort-{append_dim}-"
    branch = f"{prefix}{tip[:12]}"
    message = f"Sort {append_dim} over {len(old)} step(s)"
    done = 0
    for name in repo.list_branches():
        if not name.startswith(prefix):
            continue
        if name == branch:
            found = _sort_parts_done(repo, branch, tip, message, len(batches))
            if found is not None:
                done = found
                continue
        repo.delete_branch(name)
    if done:
        logger.info(f"resuming the {append_dim} sort after part {done}/{len(batches)}")
    else:
        repo.create_branch(branch, tip)
    try:
        for i, batch in enumerate(batches[done:], done + 1):
            session = repo.writable_session(branch)
            _reorder_axis(
                session, append_dim, old, old.sort_values(), source=source, only=batch, group=group
            )
            session.commit(f"{message}, part {i}/{len(batches)}")
            logger.info(f"sorted {append_dim}: part {i}/{len(batches)} {batch}")
    except BaseException:
        # Keep the parts for the next attempt, unless main moved and they are stale.
        if repo.lookup_branch("main") != tip:
            repo.delete_branch(branch)
        raise
    sorted_tip = repo.lookup_branch(branch)
    try:
        repo.reset_branch("main", sorted_tip, from_snapshot_id=tip)
    finally:
        repo.delete_branch(branch)


def sort_append_axis(
    repo: icechunk.Repository,
    append_dim: str = "time",
    attempts: int = COMMIT_ATTEMPTS,
    refs_per_commit: int = SORT_REFS_PER_COMMIT,
    group: str | None = None,
) -> bool:
    """Sort a store's append axis in place, moving existing chunks to match.

    Out-of-order writes leave ``append_dim`` unsorted: the values are all correct and
    paired with the right data, but they do not ascend, so ``.sel(time=slice(...))`` on
    the store is unreliable. This puts them back in order by resizing nothing and moving
    nothing: the chunks are remapped onto their sorted indices through
    :meth:`icechunk.Session.reindex_array`, which rewrites the manifest only. No chunk is
    read or copied, however large the store is, except in an array chunked several steps
    per chunk along the axis, which is rewritten in sorted order (see
    :func:`_rewrite_sorted`).

    **This must not run while anything else is writing to the store.** It moves chunks, so
    a writer that looked up a position before the move would write it to the wrong index.
    Run it as its own step, with the store's ingest quiet; ``dags/factory.py`` builds the
    reorder asset into the same Dagster pool as the ingest it belongs to, which is what
    keeps the two from overlapping.

    A store with more chunks than ``refs_per_commit`` is sorted over several commits on a
    scratch branch, a batch of arrays each, and ``main`` is then moved to the result in one
    step; see :func:`_sort_staged`. One commit moving every reference of a large store
    overflows Icechunk's change set.

    ``group`` names the Zarr group whose axis is sorted, for a repository holding several
    datasets (None sorts the root, as before); the other groups are not touched.

    Returns True when the axis was changed, False when it was already sorted.
    """
    for attempt in range(attempts):
        session = repo.writable_session("main")
        old = pd.Index(
            xr.open_zarr(
                session.store,
                group=_group_path(group) or None,
                consolidated=False,
                decode_timedelta=True,
            )
            .coords[append_dim]
            .values
        )
        if old.is_monotonic_increasing:
            logger.info(f"{append_dim} is already sorted over {len(old)} step(s), nothing to do")
            return False
        if not old.is_unique:
            duplicated = old[old.duplicated()].unique()
            raise ValueError(
                f"{append_dim} holds {len(duplicated)} duplicated value(s), e.g. "
                f"{duplicated[0]}; sorting would leave two chunks claiming one position. "
                "Resolve the duplicates before reordering."
            )
        blocked = unreorderable_reason(repo, append_dim, group)
        if blocked is not None:
            raise ValueError(f"cannot reorder {append_dim}: {blocked}")

        before = zarr.open_group(
            repo.readonly_session(snapshot_id=session.snapshot_id).store,
            path=_group_path(group),
            mode="r",
            zarr_format=3,
        )
        batches = _sort_batches(before, append_dim, refs_per_commit)
        if len(batches) > 1:
            _sort_staged(repo, append_dim, session.snapshot_id, old, batches, before, group)
            logger.info(f"sorted {append_dim} over {len(old)} step(s) in {len(batches)} parts")
            return True
        _reorder_axis(session, append_dim, old, old.sort_values(), source=before, group=group)
        try:
            session.commit(f"Sort {append_dim} over {len(old)} step(s)")
        except RACE_ERRORS:
            # Something else is writing. Retrying is only safe because the sort is
            # recomputed from the new snapshot; it is still a sign the store was not quiet.
            if attempt == attempts - 1:
                raise
            logger.warning(
                f"reorder raced a writer; the store is not quiet (attempt {attempt + 1})"
            )
            _backoff(attempt)
            continue
        logger.info(f"sorted {append_dim} over {len(old)} step(s)")
        return True
    raise RuntimeError("unreachable")


def add_revision(
    root: zarr.Group, change: str, snapshot_id: str, attrs: Mapping[str, object] | None = None
) -> None:
    """Set root attributes and append ``change`` to ``revisions``, without committing.

    Lets a caller put the revision in the same commit as the change it records;
    :func:`record_revision` is this plus a commit of its own.

    Args:
        root: Writable root group of an open session.
        change: What changed.
        snapshot_id: Snapshot the session was opened from.
        attrs: Further root attributes to set in the same update.
    """
    stored = root.attrs.get("revisions", "[]")
    revisions = json.loads(stored) if isinstance(stored, str) else list(stored)
    revisions.append(
        {
            "date": pd.Timestamp.now(tz="UTC").strftime("%Y-%m-%dT%H:%MZ"),
            "change": change,
            "from_snapshot": snapshot_id,
        }
    )
    root.attrs.update({**(attrs or {}), "revisions": json.dumps(revisions)})


def record_revision(
    repo: icechunk.Repository,
    change: str,
    attrs: Mapping[str, object] | None = None,
    attempts: int = COMMIT_ATTEMPTS,
) -> str:
    """Commit root attributes and append ``change`` to the ``revisions`` attribute.

    An attribute-only commit: no data moves and the earlier state stays in history. Each
    revision records its date, what changed and the snapshot it was made from. The list is
    kept as a JSON string, the form ``densify_append_axis`` in ``common/densify.py`` writes.
    A commit that races another writer is redone from the new tip.

    Returns:
        The new snapshot id.
    """
    for attempt in range(attempts):
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="r+", zarr_format=3)
        add_revision(root, change, session.snapshot_id, attrs)
        try:
            return session.commit(f"revision: {change}"[:200])
        except RACE_ERRORS:
            if attempt == attempts - 1:
                raise
            _backoff(attempt)
    raise RuntimeError("unreachable")


def write_to_icechunk(
    repo: icechunk.Repository,
    ds: xr.Dataset,
    append_dim: str = "time",
    message: str | None = None,
    check_vars: bool = True,
    alignment_coords: Iterable[str] = ALIGNMENT_COORDS,
    require_monotonic: bool = False,
    coord_atol: float = 0.0,
    attempts: int = COMMIT_ATTEMPTS,
    encoding_overrides: Mapping[str, Mapping] | None = None,
    group: str | None = None,
    before_commit: Callable[[icechunk.Session], None] | None = None,
    clevel: int | None = None,
) -> bool:
    """Write ``ds`` to ``repo``, creating the store or adding to it along ``append_dim``.

    Returns True if data was committed, False if the write was skipped. Skipping is normal
    and not an error: it means the timestep is already stored, or the dataset does not line
    up with what is there.

    Steps may arrive in any order. A step that sorts before the end of the store is still
    appended onto the end — this only ever appends — which leaves ``append_dim`` unsorted
    until someone reorders it. That is the trade deliberately taken: a backfill can run its
    partitions in whatever order Dagster schedules them and lose nothing, where refusing
    out-of-order steps lost every one of them permanently.

    An unsorted axis is *correct but not ordered*: every value is paired with the right
    data, so ``.sel(time=t)`` and ``missing_timesteps`` are exact, but ``.sel`` over a
    *slice* is unreliable until the store is put back in order. Sorting is
    :func:`sort_append_axis`, run on its own with nothing else writing — never from here,
    because it moves chunks out from under any concurrent writer. In Dagster it is the
    separate ``<name>-reorder`` asset, which a human materialises.

    Args:
        repo: Target repository.
        ds: Dataset to write. Must have ``append_dim`` as a coordinate.
        append_dim: Dimension to add along.
        message: Commit message. A default naming the timestep is used when omitted.
        check_vars: Refuse to write when the variable set differs from the store's.
        alignment_coords: Coordinates that must match the store exactly before writing.
        require_monotonic: Drop incoming steps that fall at or before the last stored one
            instead of appending them out of order. The old behaviour, and lossy: the
            dropped steps are not written anywhere. For stores that must stay sorted at
            every instant and would rather keep a visible gap.
        coord_atol: Alignment coordinates within this of the store's are taken to be the
            same grid and given the store's exact values; see :func:`snap_coords_to`. The
            default 0 requires an exact match.
        attempts: How many times to retry a commit that races another writer.
        encoding_overrides: Per-variable encoding merged over :func:`build_encoding` when
            the store is created, e.g. ``{"radiance": {"dtype": "int16", "scale_factor":
            ...}}`` to keep a packed source packed. Appends ignore it: xarray encodes them
            with the encoding already stored, which is what keeps them consistent.
        group: Zarr group to write into, for a repository holding several datasets. A
            group is created by its own first write and every commit touches only its own
            group, so lanes writing different groups of one repository rebase past each
            other instead of conflicting.
        before_commit: Called with the writable session after the data is staged and before
            the commit. Raising from it abandons the write, so nothing is committed.
        clevel: Blosc zstd level to create the store at and, before an append, to record
            in the metadata of the arrays appended to (see
            :mod:`~planetary_datasets.common.codec_level`). Overrides
            ``PLANETARY_DATASETS_ZSTD_CLEVEL``, for stores that keep a level of their own.
            None: that variable's level if it is set, else the store's own (9 when
            creating).
    """
    if append_dim not in ds.coords:
        raise ValueError(f"dataset has no {append_dim!r} coordinate to append along")
    if clevel is not None:
        check_clevel(clevel)

    for attempt in range(attempts):
        try:
            return _write_once(
                repo,
                ds,
                append_dim=append_dim,
                message=message,
                check_vars=check_vars,
                alignment_coords=alignment_coords,
                require_monotonic=require_monotonic,
                coord_atol=coord_atol,
                encoding_overrides=encoding_overrides,
                group=group,
                before_commit=before_commit,
                clevel=clevel,
            )
        except RACE_ERRORS as exc:
            # Another writer committed under us. Everything the decision rested on - what
            # is already stored, where each step belongs on the axis - was read from that
            # stale snapshot, so the whole write is redone against the new one rather than
            # the commit simply being retried.
            if attempt == attempts - 1:
                logger.error(f"write raced another writer {attempts} times, giving up: {exc}")
                raise
            logger.warning(f"write raced another writer ({type(exc).__name__}), retrying")
            _backoff(attempt)
    raise RuntimeError("unreachable")


def _write_once(
    repo: icechunk.Repository,
    ds: xr.Dataset,
    append_dim: str,
    message: str | None,
    check_vars: bool,
    alignment_coords: Iterable[str],
    require_monotonic: bool,
    coord_atol: float = 0.0,
    encoding_overrides: Mapping[str, Mapping] | None = None,
    group: str | None = None,
    before_commit: Callable[[icechunk.Session], None] | None = None,
    clevel: int | None = None,
) -> bool:
    """One attempt at :func:`write_to_icechunk`; raises on a raced commit."""
    session = repo.writable_session("main")
    try:
        existing = xr.open_zarr(
            session.store, group=group, consolidated=False, decode_timedelta=True
        )
        first_write = append_dim not in existing.coords
    except STORE_READ_ERRORS as exc:
        # A read failure against a store that already holds data must not fall through to
        # the create-fresh path: that would overwrite the whole archive with one timestep.
        if holds_data(repo, group, session=session):
            raise StoreReadError(
                f"store holds committed data but could not be read ({type(exc).__name__}: {exc}). "
                "Refusing to overwrite it with a fresh write."
            ) from exc
        logger.debug(f"creating new store ({type(exc).__name__})")
        existing = None
        first_write = True

    # atleast_1d so a scalar append coordinate does not raise IndexError here.
    incoming = np.atleast_1d(ds[append_dim].values)

    if first_write:
        encoding = build_encoding(ds, append_dim=append_dim, clevel=clevel)
        for name, extra in (encoding_overrides or {}).items():
            if name in ds.variables:
                encoding[name] = {**encoding.get(name, {}), **extra}
        with quiet_timedelta_decoding():
            to_icechunk(ds, session, encoding=encoding, group=group)
        if before_commit is not None:
            before_commit(session)
        # A group can be created while another lane appends to a sibling group; the
        # detector lets the two commits rebase past each other. Two groups created at
        # once both write the root group and do conflict; the retry above settles that.
        session.commit(
            message or f"Initial write of {append_dim} {incoming[0]}",
            rebase_with=icechunk.ConflictDetector() if group is not None else None,
        )
        logger.info(f"created store with {ds.sizes.get(append_dim, 1)} step(s)")
        return True

    present = existing.coords[append_dim].values
    already = already_stored(incoming, present)
    if already.all():
        logger.debug(f"{incoming[0]} already in store, skipping write")
        return False

    if already.any():
        # Partial overlap: writing the whole batch would duplicate the steps that are
        # already stored. Write only the new ones.
        keep = np.flatnonzero(~already)
        logger.info(
            f"{int(already.sum())} of {incoming.size} steps already stored, "
            f"writing the remaining {keep.size}"
        )
        ds = ds.isel({append_dim: keep})
        incoming = incoming[~already]

    if check_vars and set(ds.data_vars) != set(existing.data_vars):
        only_new = set(ds.data_vars) - set(existing.data_vars)
        only_old = set(existing.data_vars) - set(ds.data_vars)
        logger.error(
            f"variable mismatch, skipping write. only in new: {sorted(only_new)}; "
            f"only in store: {sorted(only_old)}"
        )
        return False

    new_variables = sorted(
        str(name)
        for name, variable in ds.data_vars.items()
        if name not in existing.variables and append_dim in variable.dims
    )
    if new_variables:
        raise MisalignedVariables(
            f"{len(new_variables)} variable(s) are not in the store and would be created "
            f"shorter than the {append_dim} axis, e.g. {new_variables[:3]}; backfill a new "
            f"variable over the whole axis instead of appending it"
        )

    ds, snapped = snap_coords_to(existing, ds, tuple(alignment_coords), coord_atol)
    if snapped:
        logger.warning(f"{snapped} differ from the store by under {coord_atol}; using the store's")
    ok, bad = coords_match(existing, ds, tuple(alignment_coords))
    if not ok:
        logger.error(f"coordinate {bad!r} does not match the store, skipping write")
        return False

    # Steps that sort before the end of the store. A provider that revisits a partial hour
    # (MRMS and the UK radar composite both do, deliberately, while the upstream archive is
    # still filling in) and any backfill whose partitions do not run in time order produce
    # these. They are appended onto the end like anything else, leaving the axis unsorted
    # until the store's reorder asset is run.
    if present.size:
        stale = incoming < present.max()
        if stale.any() and require_monotonic:
            logger.error(
                f"{int(stale.sum())} of {incoming.size} step(s) are before the last stored "
                f"{append_dim} ({present.max()}) and require_monotonic is set; dropping "
                f"them rather than writing an unsorted {append_dim}. They are not written "
                f"anywhere. First dropped: {incoming[stale][0]}"
            )
            keep = np.flatnonzero(~stale)
            if keep.size == 0:
                return False
            ds = ds.isel({append_dim: keep})
            incoming = incoming[~stale]
        elif stale.any():
            logger.info(
                f"{int(stale.sum())} of {incoming.size} step(s) sort before the stored "
                f"{present.max()}; appending them out of order. {append_dim} will need "
                f"sorting (sort_append_axis). First: {incoming[stale][0]}"
            )

    ds = match_string_dtypes(ds, existing)

    level = clevel if clevel is not None else write_clevel()
    if level is not None:
        appended = [name for name, var in ds.variables.items() if append_dim in var.dims]
        set_blosc_level(session.store, appended, level, group=group)

    # "a-" appends only the variables that have append_dim. Everything else - static
    # 2-D latitude/longitude, say - was written with the store and was just checked
    # against it; plain "a" would rewrite it on every append.
    with quiet_timedelta_decoding():
        to_icechunk(ds, session, append_dim=append_dim, mode="a-", group=group)
    if before_commit is not None:
        before_commit(session)
    session.commit(
        message or f"Append {append_dim} {incoming[0]}",
        rebase_with=icechunk.ConflictDetector(),
    )
    logger.info(f"appended {append_dim} {incoming[0]}")
    return True

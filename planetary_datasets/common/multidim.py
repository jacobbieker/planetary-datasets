"""Append partitions to a store whose variables grow along several dimensions at once.

Observation products come in groups of different lengths: Aeolus L2B has one row per
Mie wind result, another per Rayleigh wind result, another per measurement, and so on.
Keeping each group in its own store would split one product over many, so they share a
store, each group along its own dimension, and a partition grows every one of them in a
single commit. Dimensions listed as fixed (a product's 24 range bins, say) never grow and
must match what the store already has.

The store is one flat group that ``xarray.open_zarr`` opens directly. A ledger of the
partitions written is kept in its attributes, committed with the rows, so a partition is
either wholly in the store and listed or not there at all, and the store's arrays are
never read back to decide what to skip.

Dtypes are decided by :mod:`planetary_datasets.common.lossless` when the store is
created, and every later partition is checked against them before it is written.
"""

from __future__ import annotations

import time
from typing import Iterable, Mapping

import icechunk
import numpy as np
import xarray as xr
import zarr
from icechunk.xarray import to_icechunk
from loguru import logger

from planetary_datasets.common.lossless import (
    cast_exactly,
    cast_variable_exactly,
    fits,
    narrowest_dtype,
    narrowest_dtypes,
)
from planetary_datasets.common.store import (
    STORE_READ_ERRORS,
    StoreReadError,
    build_encoding,
    has_committed_data,
    quiet_timedelta_decoding,
)

#: Store attribute listing the partitions written.
LEDGER_ATTR = "partitions_written"

#: Target uncompressed bytes per chunk along a growing dimension.
CHUNK_BYTES = 4 * 2**20
#: A string array with more chunks than this, each well under a full chunk's rows, is
#: rechunked before the next append: one row per chunk (the first partition's length, as
#: xarray chose before) put 124 million chunks into ICOADS, more than a commit can hold.
RECHUNK_MIN_CHUNKS = 1000
#: Chunk references cached while :func:`rechunk` reads: ICOADS keeps 10.6 million in one
#: manifest, and with the usual 2 million each read loaded it again (65,536 rows took over
#: 15 minutes; with this, 524,288 took 100 s in 2 GB).
RECHUNK_CACHED_CHUNK_REFS = 50_000_000
#: zstd level. Still lossless; level 9 compressed an EarthCARE frame 5% smaller than this
#: but took 15 times as long (151 s against 10 s), which no backfill can afford.
CLEVEL = 5
#: Attempts at a partition whose commit conflicts with another writer's.
COMMIT_ATTEMPTS = 5


def _open(store, group: str | None, mode: str) -> zarr.Group:
    """The store's root group, or ``group`` within it."""
    return zarr.open_group(store, path=group or "", mode=mode)


def ledger(repo: icechunk.Repository, group: str | None = None) -> set[str]:
    """Partitions a store (or ``group``) holds, from its ledger; empty if not created yet."""
    try:
        group = _open(repo.readonly_session("main").store, group, "r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return set()
    return set(group.attrs.get(LEDGER_ATTR, []))


def json_safe_attrs(attrs: Mapping) -> dict:
    """``attrs`` with numpy values made JSON-serialisable; anything else is dropped."""
    out = {}
    for key, value in attrs.items():
        if isinstance(value, np.ndarray):
            value = value.tolist()
        elif isinstance(value, np.generic):
            value = value.item()
        if isinstance(value, (str, int, float, bool, list)) or value is None:
            out[key] = value
    return out


def _chunk_rows(variable: xr.Variable) -> int:
    inner = int(np.prod(variable.shape[1:])) if variable.ndim > 1 else 1
    return max(1, CHUNK_BYTES // max(1, inner * variable.dtype.itemsize))


def _encoding(ds: xr.Dataset, fixed: set[str]) -> dict:
    encoding = build_encoding(ds, append_dim="", clevel=CLEVEL)
    for name, variable in ds.variables.items():
        if variable.dtype.kind in "OUS":
            encoding.pop(name, None)
            if variable.ndim and variable.dims[0] not in fixed:
                # Otherwise xarray makes the first partition's length the chunk.
                encoding[name] = {"chunks": (_chunk_rows(variable), *variable.shape[1:])}
            continue
        entry = encoding.setdefault(name, {})
        if "_FillValue" in variable.attrs:
            entry["_FillValue"] = np.asarray(variable.attrs.pop("_FillValue")).astype(
                variable.dtype
            )[()]
        else:
            # Otherwise xarray declares a default (NaN, or 0 for integers) that the source
            # never had, and a reader would mask real values equal to it.
            entry["_FillValue"] = None
        if variable.dtype.kind == "M":
            # Units fixed at creation that hold any later datetime exactly; xarray would
            # otherwise pick the coarsest that fits the first partition (whole days, say).
            entry.update(units=TIME_UNITS, calendar="proleptic_gregorian", dtype="int64")
            entry["_FillValue"] = NAT  # NaT, declared so it decodes back to NaT
        elif variable.dtype.kind == "m":
            entry.update(units="nanoseconds", dtype="int64")
            entry["_FillValue"] = NAT
        if variable.ndim and variable.dims[0] not in fixed:
            entry["chunks"] = (_chunk_rows(variable), *variable.shape[1:])
        # The source's fill value and dtype would otherwise override the chosen dtype.
        variable.encoding = {}
    return encoding


def _growing_variables(ds: xr.Dataset, dim: str) -> list[str]:
    return [name for name in ds.variables if ds[name].ndim and ds[name].dims[0] == dim]


def _array_dims(array: zarr.Array) -> tuple[str, ...]:
    return tuple(array.metadata.dimension_names or ())


def pad_value(attrs: Mapping, dtype: np.dtype, array_fill=None):
    """What padding is filled with: the variable's fill value, else the array's, else
    NaN for floats, "" for strings and 0 for anything else."""
    if "_FillValue" in attrs and attrs["_FillValue"] is not None:
        return attrs["_FillValue"]
    if array_fill is not None:
        return array_fill
    if dtype.kind == "f":
        return np.nan
    if dtype.kind in "OUS":
        return ""
    return 0


def pad_to(
    ds: xr.Dataset, sizes: Mapping[str, int], stored_fills: Mapping[str, object] | None = None
) -> xr.Dataset:
    """``ds`` with every variable padded at the end of each dimension in ``sizes``.

    ``stored_fills`` gives the fill value a variable already has in the store, used when the
    partition does not state one: zeros padded into an integer array whose stored fill is
    nonzero would read back as data.
    """
    variables = {}
    changed = False
    for name, variable in ds.variables.items():
        padded = _pad_variable(variable, sizes, (stored_fills or {}).get(name))
        changed = changed or padded is not variable
        variables[name] = padded
    # Built in one go: padding variable by variable leaves a dimension at two sizes.
    return xr.Dataset(variables, attrs=ds.attrs) if changed else ds


def _pad_variable(variable: xr.Variable, sizes: Mapping[str, int], stored_fill=None) -> xr.Variable:
    """One variable as :func:`pad_to` pads it; ``variable`` itself when nothing grows."""
    widths = [(0, max(0, sizes.get(d, n) - n)) for d, n in zip(variable.dims, variable.shape)]
    if not any(w[1] for w in widths):
        return variable
    values = variable.values
    fill = pad_value(variable.attrs, values.dtype, stored_fill)
    if values.dtype.kind in "OUS":
        values = values.astype(object)
    return xr.Variable(variable.dims, np.pad(values, widths, constant_values=fill), variable.attrs)


def _list_arrays(group: zarr.Group) -> dict[str, zarr.Array]:
    """Every array of ``group`` by name, from one listing.

    Each ``group.array_keys()`` and each ``group[name]`` reads and parses array metadata
    (``array_keys`` all of it), so an append that looked arrays up per fixed dimension
    parsed a store's whole metadata over and over: two thirds of an EarthCARE append's
    time, in a store every product shares. The arrays returned stay current as they are
    resized (zarr updates their metadata in place).
    """
    return dict(group.arrays())


def _stored_size(arrays: Mapping[str, zarr.Array], dim: str) -> int | None:
    """The widest any stored array is on ``dim``; None if no array has it.

    Arrays can differ (EarthCARE ATL_FM__2A stored one 2 wide on ``nvals`` and the rest 4
    wide), so the first array found is not the store's size.
    """
    sizes = [
        array.shape[dims.index(dim)]
        for array in arrays.values()
        if dim in (dims := _array_dims(array))
    ]
    return max(sizes) if sizes else None


def _grow_dim(arrays: Mapping[str, zarr.Array], dim: str, size: int) -> None:
    """Widen every stored array on ``dim`` to ``size``; the new positions read as fill."""
    for array in arrays.values():
        dims = _array_dims(array)
        if dim in dims and array.shape[dims.index(dim)] < size:
            shape = list(array.shape)
            shape[dims.index(dim)] = size
            array.resize(tuple(shape))


def _create_array(group: zarr.Group, name: str, variable: xr.Variable, rows: int) -> None:
    """A variable new to the store, ``rows`` long already (those rows read as fill)."""
    from xarray.backends.zarr import FillValueCoder

    attrs = json_safe_attrs({k: v for k, v in variable.attrs.items() if k != "_FillValue"})
    fill = variable.attrs.get("_FillValue")
    strings = variable.dtype.kind in "OUS"
    if fill is not None and not strings:
        fill = np.asarray(fill).astype(variable.dtype)[()]
        attrs["_FillValue"] = (
            FillValueCoder.encode(fill, variable.dtype)
            if variable.dtype.kind == "f"
            else fill.item()
        )
    dtype = variable.dtype
    if dtype.kind in "Mm":
        # Stored as xarray stores the times a new store is created with (int64 nanoseconds,
        # NaT as fill), so the earlier rows read back as NaT and encode_times fills the rest.
        dtype, fill = np.dtype("int64"), NAT
        attrs.update(units=TIME_UNITS if variable.dtype.kind == "M" else "nanoseconds")
        if variable.dtype.kind == "M":
            attrs["calendar"] = "proleptic_gregorian"
        attrs["_FillValue"] = NAT
    group.create_array(
        name,
        shape=(rows, *variable.shape[1:]),
        chunks=(_chunk_rows(variable), *variable.shape[1:]),
        dtype=str if strings else dtype,
        compressors=(zarr.codecs.ZstdCodec(level=CLEVEL),)
        if strings
        else (zarr.codecs.BloscCodec(cname="zstd", clevel=CLEVEL, shuffle="bitshuffle"),),
        # Without a fill value of its own, a float's earlier rows read as NaN, not 0.
        fill_value=None
        if strings
        else (np.nan if fill is None and variable.dtype.kind == "f" else fill),
        dimension_names=variable.dims,
        attributes=attrs,
    )


def _fill_rows(array: zarr.Array, start: int, stop: int) -> None:
    """Write an integer array's ``_FillValue`` into rows a partition left without values.

    Rows added by a resize read as the zarr array's own fill value, which for an array
    xarray created is 0 whatever its ``_FillValue`` attribute says: a missing flag would
    read back as a real 0. Floats read as NaN (or their fill) already; strings as "".
    """
    from xarray.backends.zarr import FillValueCoder

    fill = array.attrs.get("_FillValue")
    if array.dtype.kind not in "iub" or fill is None:
        return
    if isinstance(fill, str):
        fill = FillValueCoder.decode(fill, array.dtype)
    fill = np.asarray(fill).astype(array.dtype)[()]
    if array.fill_value is not None and np.asarray(array.fill_value).astype(array.dtype) == fill:
        return
    array[start:stop] = np.full((stop - start, *array.shape[1:]), fill, dtype=array.dtype)


#: Units every datetime array is created with: int64 nanoseconds hold any datetime64[ns].
TIME_UNITS = "nanoseconds since 1970-01-01"
_UNIT_NS = {
    "nanoseconds": 1,
    "microseconds": 10**3,
    "milliseconds": 10**6,
    "seconds": 10**9,
    "minutes": 60 * 10**9,
    "hours": 3600 * 10**9,
    "days": 86400 * 10**9,
}
NAT = np.iinfo("int64").min


def _time_fill(array: zarr.Array) -> int:
    from xarray.backends.zarr import FillValueCoder

    fill = array.attrs.get("_FillValue")
    if isinstance(fill, str):
        fill = FillValueCoder.decode(fill, array.dtype)
    return int(fill) if fill is not None else NAT


def _rescale_to_ns(array: zarr.Array) -> None:
    """Rewrite a stored time array in exact int64 nanoseconds (since 1970 for datetimes)."""
    import pandas as pd

    unit, _, since = str(array.attrs["units"]).partition(" since ")
    factor = _UNIT_NS[unit.strip()]
    fill = _time_fill(array)
    values = array[:].astype("int64")
    valid = values != fill
    offset = 0
    if since:
        ref = pd.Timestamp(since.strip())
        ref = ref.tz_convert(None) if ref.tzinfo else ref
        offset = int((ref - pd.Timestamp("1970-01-01")).value)
    rescaled = np.where(valid, values * factor + offset, NAT)
    if array.dtype != np.dtype("int64"):
        raise ValueError(f"{array.name}: cannot rescale a {array.dtype} time array in place")
    array[:] = rescaled
    attrs = dict(array.attrs)
    attrs["units"] = TIME_UNITS if since else "nanoseconds"
    attrs["_FillValue"] = NAT
    array.attrs.update(attrs)


def encode_times(array: zarr.Array, values: np.ndarray) -> np.ndarray:
    """``values`` (datetime64/timedelta64) as the stored ``array`` encodes them, exactly.

    An array whose units cannot hold the new values exactly (days, when a time has
    seconds) is first rewritten in nanoseconds; nothing is ever rounded.
    """
    import pandas as pd

    if "units" not in array.attrs:
        raise ValueError(f"{array.name}: stored time array has no units")
    unit, _, since = str(array.attrs["units"]).partition(" since ")
    unit = unit.strip()
    if unit not in _UNIT_NS:
        raise ValueError(f"{array.name}: unsupported time units {array.attrs['units']!r}")
    kind = "M" if since else "m"
    ns = np.asarray(values).astype(f"{kind}8[ns]").view("int64")
    missing = ns == NAT
    offset = 0
    if since:
        ref = pd.Timestamp(since.strip())
        ref = ref.tz_convert(None) if ref.tzinfo else ref
        offset = int((ref - pd.Timestamp("1970-01-01")).value)
    factor = _UNIT_NS[unit]
    shifted = ns - offset
    if factor != 1 and np.any((shifted % factor != 0) & ~missing):
        _rescale_to_ns(array)
        return encode_times(array, values)
    out = np.where(missing, _time_fill(array), shifted // factor)
    return out.astype(array.dtype)


def fits_stored(stored: np.dtype, wider: np.dtype) -> bool:
    """Whether every value ``stored`` can hold survives a cast to ``wider``."""
    stored, wider = np.dtype(stored), np.dtype(wider)
    if stored.kind in "iu" and wider.kind == "f":
        return stored.itemsize * 8 <= np.finfo(wider).nmant + 1
    return np.can_cast(stored, wider, "safe")


def _append(
    session: icechunk.Session,
    ds: xr.Dataset,
    fixed: set[str],
    path: str | None = None,
    casts: Mapping[str, np.dtype] | None = None,
) -> None:
    """Append ``ds`` along each of its growing dimensions.

    The partition and the store are reconciled first: a fixed dimension larger in the
    partition widens the store's arrays, and one smaller in the partition is padded. A
    variable the store lacks is created (earlier rows read as fill); one the partition
    lacks is extended with fill. Products' processing baselines differ in exactly these
    ways (EarthCARE's height grid went from 241 to 242 levels).

    Each variable named in ``casts`` is cast exactly to that dtype, then padded, as it is
    written: one variable's copy at a time, rather than every variable's at once.

    Raises:
        LossyCastError: A value does not fit its cast exactly. Arrays may have been
            written in ``session`` already; the caller must not commit it.
    """
    casts = casts or {}
    group = _open(session.store, path, "a")
    arrays = _list_arrays(group)
    targets = {}
    for dim in fixed:
        stored = _stored_size(arrays, dim)
        targets[dim] = max(ds.sizes[dim], stored or 0)
        if stored is not None:
            # Every array narrower than the target, not only when the store as a whole grows.
            _grow_dim(arrays, dim, targets[dim])
    # Floats pad with NaN, which reads as missing whatever the stored fill; integers need it.
    # The dtype is the one written: an integer column cast to a stored float pads with NaN.
    stored_fills = {
        name: arrays[name].attrs.get("_FillValue")
        for name in ds.variables
        if name in arrays and np.dtype(casts.get(name, ds[name].dtype)).kind in "iub"
    }

    def prepared(name: str) -> xr.Variable:
        variable = ds[name].variable
        if name in casts:
            variable = cast_variable_exactly(name, variable, casts[name])
        return _pad_variable(variable, targets, stored_fills.get(name))

    growing = [d for d in ds.dims if d not in fixed and ds.sizes[d]]
    written = {name for dim in growing for name in _growing_variables(ds, dim)}
    for name in casts:
        if name not in written:
            # Never written (not on a growing dimension), but a value that does not fit
            # still refuses the partition, as when every variable was cast up front.
            cast_variable_exactly(name, ds[name].variable, casts[name])
    for dim in growing:
        existing = [n for n, a in arrays.items() if _array_dims(a)[:1] == (dim,)]
        start = arrays[existing[0]].shape[0] if existing else 0
        for name in existing:
            if arrays[name].shape[0] != start:
                raise ValueError(
                    f"{name}: {arrays[name].shape[0]} rows along {dim}, expected {start}"
                )
        stop = start + ds.sizes[dim]
        names = _growing_variables(ds, dim)
        for name in existing:
            if name not in names:
                array = arrays[name]
                array.resize((stop, *array.shape[1:]))
                _fill_rows(array, start, stop)
        # The values are already in the store's encoding (read raw, cast exactly), so they
        # go to zarr as they are. A region write through xarray would re-encode them with
        # the store's attributes: dividing by a stored scale_factor, and putting the fill
        # value in place of any NaN.
        for name in names:
            variable = prepared(name)
            if name not in arrays:
                if variable.dtype.kind == "f":
                    narrowed = narrowest_dtype(variable.values, variable.attrs.get("_FillValue"))
                    variable = cast_variable_exactly(name, variable, narrowed)
                _create_array(group, name, variable, start)
                arrays[name] = group[name]
            array = arrays[name]
            array.resize((stop, *array.shape[1:]))
            if variable.dtype.kind in "Mm":
                array[start:stop] = encode_times(array, variable.values)
            elif variable.dtype.kind in "OUS":
                array[start:stop] = np.asarray(variable.values, dtype=object)
            else:
                array[start:stop] = cast_variable_exactly(name, variable, array.dtype).values
            # Dropped before the next variable is cast and padded.
            del variable


#: Suffix of an array's wider copy while :func:`widen` replaces it.
WIDENING = ".__widening"
#: Suffix of an array's rechunked copy while :func:`rechunk` replaces it.
RECHUNKING = ".__rechunking"


def _string_rows() -> int:
    """Rows per chunk for a 1-d string array (8 bytes a row, as an object array)."""
    return _chunk_rows(xr.Variable(("row",), np.empty(0, dtype=object)))


def _needs_rechunk(array: zarr.Array, fixed: set[str]) -> bool:
    """Whether ``array`` holds strings along a growing dimension in too many small chunks."""
    dims = _array_dims(array)
    if array.dtype.kind not in "OUST" or not dims or dims[0] in fixed:
        return False
    chunks = -(-array.shape[0] // array.chunks[0])
    return chunks > RECHUNK_MIN_CHUNKS and array.chunks[0] < _string_rows() // 16


def rechunk(
    repo: icechunk.Repository, name: str, rows: int, label: str = "store", group: str | None = None
) -> None:
    """Rewrite array ``name`` with ``rows`` rows per chunk, values unchanged.

    Like :func:`widen`: the array is copied, the original removed and the copy moved into
    its place in a session of its own; a rechunk interrupted between the two commits is
    finished by the next call.
    """
    # A handle of its own: ``reopen`` reports the new cache size but keeps reading through
    # the old cache (1,000 ICOADS rows took 187 s through it, 2.3 s through this).
    repo = icechunk.Repository.open(
        repo.storage,
        config=icechunk.RepositoryConfig(
            caching=icechunk.CachingConfig(num_chunk_refs=RECHUNK_CACHED_CHUNK_REFS)
        ),
    )
    copy = name + RECHUNKING
    path = group
    prefix = f"/{path}/" if path else "/"
    group = _open(repo.readonly_session("main").store, path, "r")
    if name in group:
        session = repo.writable_session("main")
        group = _open(session.store, path, "a")
        old = group[name]
        new = group.create_array(
            copy,
            shape=old.shape,
            chunks=(rows, *old.chunks[1:]),
            dtype=old.dtype,
            serializer=old.serializer,
            compressors=old.compressors,
            filters=old.filters,
            fill_value=old.fill_value,
            dimension_names=old.metadata.dimension_names,
            attributes=dict(old.attrs),
        )
        for start in range(0, old.shape[0], rows):
            new[start : start + rows] = old[start : start + rows]
            logger.debug(
                f"{label}: rechunk {name}: {min(start + rows, old.shape[0])}/{old.shape[0]}"
            )
        del group[name]
        session.commit(
            f"{label}: rechunk {name} to {rows} rows (copy)",
            rebase_with=icechunk.ConflictDetector(),
        )
    if copy in _open(repo.readonly_session("main").store, path, "r"):
        session = repo.rearrange_session("main")
        session.move(f"{prefix}{copy}", f"{prefix}{name}")
        session.commit(
            f"{label}: rechunk {name} to {rows} rows", rebase_with=icechunk.ConflictDetector()
        )
    logger.info(f"{label}: rechunked {name} to {rows} rows")


def widen(
    repo: icechunk.Repository,
    name: str,
    dtype: np.dtype,
    label: str = "store",
    group: str | None = None,
) -> None:
    """Rewrite array ``name`` in the wider ``dtype``, values unchanged.

    A float's dtype is narrowed from the first partition written; a later one can hold
    values that need more. The array is copied at the wider dtype, the original removed
    and the copy moved into its place, which icechunk only allows in a session of its
    own; a widening interrupted between the two commits is finished by the next call.
    """
    from xarray.backends.zarr import FillValueCoder

    copy = name + WIDENING
    path = group
    prefix = f"/{path}/" if path else "/"
    group = _open(repo.readonly_session("main").store, path, "r")
    if name in group:
        session = repo.writable_session("main")
        group = _open(session.store, path, "a")
        old = group[name]
        attrs = dict(old.attrs)
        if "_FillValue" in attrs and old.dtype.kind == "f":
            value = FillValueCoder.decode(attrs["_FillValue"], old.dtype)
            attrs["_FillValue"] = FillValueCoder.encode(value, dtype)
        elif "_FillValue" in attrs and np.dtype(dtype).kind == "f":
            # An integer column widened to float: xarray reads a float's fill encoded.
            value = np.asarray(attrs["_FillValue"]).astype(dtype)[()]
            attrs["_FillValue"] = FillValueCoder.encode(value, np.dtype(dtype))
        fill = old.fill_value
        new = group.create_array(
            copy,
            shape=old.shape,
            chunks=old.chunks,
            dtype=dtype,
            # A one-byte array's serializer has no byte order, which a wider dtype needs.
            serializer=old.serializer if old.dtype.itemsize == np.dtype(dtype).itemsize else "auto",
            compressors=old.compressors,
            filters=old.filters,
            fill_value=None if fill is None else np.asarray(fill).astype(dtype)[()],
            dimension_names=old.metadata.dimension_names,
            attributes=attrs,
        )
        step = max(1, old.chunks[0]) * 64
        for start in range(0, old.shape[0], step):
            new[start : start + step] = old[start : start + step].astype(dtype)
        del group[name]
        session.commit(
            f"{label}: widen {name} to {dtype} (copy)", rebase_with=icechunk.ConflictDetector()
        )
    if copy in _open(repo.readonly_session("main").store, path, "r"):
        session = repo.rearrange_session("main")
        session.move(f"{prefix}{copy}", f"{prefix}{name}")
        session.commit(f"{label}: widen {name} to {dtype}", rebase_with=icechunk.ConflictDetector())
    logger.info(f"{label}: widened {name} to {dtype}")


def append_partition(
    repo: icechunk.Repository,
    ds: xr.Dataset,
    partition: str | None,
    fixed_dims: Iterable[str] = (),
    label: str = "store",
    group: str | None = None,
    keep_dtypes: Iterable[str] = (),
    also: Iterable[str] = (),
) -> bool:
    """Write one partition's rows along every dimension and add it to the ledger.

    Several writers may share a store if they write different variables (one per
    product, say): a commit is rebased over the others', and a partition whose changes
    really do overlap another writer's is written again from the new tip.

    Returns False, writing nothing, when the ledger already lists ``partition``. With
    ``partition=None`` the ledger is neither checked nor updated: the caller keeps track of
    what it has written some other way. With ``group``, the rows, and the ledger, go to that
    group of the store; writers of different groups rebase over each other's commits.
    Variables named in ``keep_dtypes`` are created with the dtype they arrive in rather
    than the narrowest one this partition allows, so a later partition does not have to
    widen them.

    ``also`` names further partitions the rows cover, recorded in the same commit: a
    month of daily partitions written at once, say, so the store's last chunks are
    rewritten once rather than once a day. Nothing is written if the ledger already lists
    any of them.

    Raises:
        LossyCastError: A value does not fit the store's dtype exactly.
        StoreReadError: The store holds data but could not be read.
    """
    for attempt in range(1, COMMIT_ATTEMPTS + 1):
        try:
            return _append_once(
                repo, ds, partition, set(fixed_dims), label, group, set(keep_dtypes), tuple(also)
            )
        except (icechunk.ConflictError, icechunk.RebaseFailedError) as exc:
            if attempt == COMMIT_ATTEMPTS:
                raise
            logger.warning(f"{label}: commit conflicted ({exc}); writing it again")
            time.sleep(attempt)
    raise AssertionError("unreachable")


def _append_once(
    repo: icechunk.Repository,
    ds: xr.Dataset,
    partition: str | None,
    fixed: set[str],
    label: str,
    path: str | None = None,
    keep: set[str] = frozenset(),
    also: tuple[str, ...] = (),
) -> bool:
    if also and partition is None:
        raise ValueError("also needs a partition")
    ds = ds.drop_indexes(list(ds.indexes))
    clash = [d for d in ds.dims if d in ds.variables and d not in ds.coords]
    if clash:
        raise ValueError(f"variables named like dimensions: {clash}")
    session = repo.writable_session("main")
    node_exists = False
    try:
        group = _open(session.store, path, "r")
        arrays = _list_arrays(group)
        exists = bool(arrays)
        attrs = dict(group.attrs) if exists else {}
        # A group with no arrays of its own yet may hold other groups (a store whose
        # first write went to a child group): it is added to, never created over.
        node_exists = True
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError) as exc:
        # A group not created yet is expected in a store that holds others.
        missing_group = path and isinstance(exc, zarr.errors.GroupNotFoundError)
        if not missing_group and has_committed_data(repo):
            raise StoreReadError(f"{label}: store holds data but could not be read: {exc}") from exc
        exists, attrs, arrays = False, {}, {}
    # A store holding only ledger entries (empty partitions) has no arrays yet, but its
    # ledger is kept: the first real write adds to it.
    written = list(group.attrs.get(LEDGER_ATTR, [])) if node_exists else []
    if partition is not None and any(p in written for p in (partition, *also)):
        return False
    if exists:
        small = [name for name, array in arrays.items() if _needs_rechunk(array, fixed)]
        unfinished = [name.removesuffix(RECHUNKING) for name in arrays if name.endswith(RECHUNKING)]
        if small or unfinished:
            for name in dict.fromkeys(unfinished + small):
                rechunk(repo, name, _string_rows(), label, path)
            return _append_once(repo, ds, partition, fixed, label, path, keep, also)

    with quiet_timedelta_decoding():
        present = set(arrays) & set(ds.variables) if exists else set()
        if present:
            dtypes = {name: arrays[name].dtype for name in present}
            narrow = {}
            for name, dtype in dtypes.items():
                incoming = ds[name].dtype
                numeric = dtype.kind in "iuf" and incoming.kind in "iuf"
                if numeric and not fits(ds[name].values, dtype):
                    # A dtype that holds both what is stored and what arrives: an integer
                    # column a later partition brings fractions to becomes float64, which
                    # holds every int32 (and smaller) exactly.
                    wider = np.promote_types(dtype, incoming)
                    if not (fits(ds[name].values, wider) and fits_stored(dtype, wider)):
                        wider = incoming if fits_stored(dtype, incoming) else np.dtype("float64")
                    narrow[name] = wider
            if narrow:
                # Narrowed from earlier partitions, but this one needs a wider dtype.
                for name, wider in narrow.items():
                    widen(repo, name, np.dtype(wider), label, path)
                return _append_once(repo, ds, partition, fixed, label, path, keep, also)
            # Times are encoded into their stored units by encode_times, not cast: a cast of
            # datetime64 to the stored int64 is raw nanoseconds whatever the units say. The
            # casts are made variable by variable as _append writes; a LossyCastError
            # partway leaves this session uncommitted, so nothing of the partition lands.
            casts = {
                k: v for k, v in dtypes.items() if v.kind in "fiu" and ds[k].dtype.kind not in "Mm"
            }
            _append(session, ds, fixed, path, casts)
        else:
            # A new store, or variables new to it (another product sharing the store):
            # their dtypes are decided now, from this partition.
            ds = cast_exactly(ds, narrowest_dtypes(ds, skip=keep))
            for variable in ds.variables.values():
                variable.attrs = json_safe_attrs(variable.attrs)
            ds.attrs = json_safe_attrs(ds.attrs) if not exists else {}
            mode = "a" if exists or node_exists else "w-"
            # xarray encodes datetime64[s] (or [ms], [us]) under nanosecond units as NaT, so
            # every time column goes to it at nanosecond resolution.
            ds = ds.assign(
                {
                    name: ds[name].astype(f"{ds[name].dtype.kind}8[ns]")
                    for name in ds.variables
                    if ds[name].dtype.kind in "Mm"
                    and ds[name].dtype != f"{ds[name].dtype.kind}8[ns]"
                }
            )
            to_icechunk(ds, session, mode=mode, encoding=_encoding(ds, fixed), group=path)
    group = _open(session.store, path, "a")
    # Adding variables with xarray replaces the group's attributes; put them back. Left
    # alone when unchanged, so writers of different variables never touch shared metadata.
    if partition is not None:
        attrs[LEDGER_ATTR] = sorted(set(written) | {partition, *also})
    if dict(group.attrs) != attrs:
        group.attrs.update(attrs)
    name = f"{partition} .. {max(also)}" if also else partition
    session.commit(
        f"{label}: {name or ', '.join(f'{k}={v}' for k, v in ds.sizes.items())}",
        rebase_with=icechunk.ConflictDetector(),
    )
    logger.info(f"{label}: wrote {name or ''} ({dict(ds.sizes)})")
    return True


def mark_written(
    repo: icechunk.Repository, partition: str, label: str = "store", group: str | None = None
) -> None:
    """Add ``partition`` to the ledger of an existing store (or ``group``) without rows."""
    for attempt in range(1, COMMIT_ATTEMPTS + 1):
        session = repo.writable_session("main")
        node = _open(session.store, group, "a")
        written = set(node.attrs.get(LEDGER_ATTR, []))
        if partition in written:
            return
        node.attrs[LEDGER_ATTR] = sorted(written | {partition})
        try:
            session.commit(
                f"{label}: {partition} complete", rebase_with=icechunk.ConflictDetector()
            )
            return
        except (icechunk.ConflictError, icechunk.RebaseFailedError):
            if attempt == COMMIT_ATTEMPTS:
                raise
            time.sleep(attempt)


def describe_variables(
    repo: icechunk.Repository,
    attrs: Mapping[str, Mapping],
    label: str = "store",
    group: str | None = None,
) -> bool:
    """Set ``attrs`` (``{variable: {attribute: value}}``) on the stored arrays.

    Appends never touch an existing array's attributes, so a description changed in code
    reaches an existing store only this way. Arrays the store lacks are skipped, and
    nothing is committed when every attribute already matches. Returns whether it
    committed.
    """
    for attempt in range(1, COMMIT_ATTEMPTS + 1):
        session = repo.writable_session("main")
        try:
            node = _open(session.store, group, "r")
        except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
            return False
        names = set(node.array_keys())
        changes = {
            name: dict(wanted)
            for name, wanted in attrs.items()
            if name in names
            and any(node[name].attrs.get(k) != v for k, v in json_safe_attrs(wanted).items())
        }
        if not changes:
            return False
        node = _open(session.store, group, "a")
        for name, wanted in changes.items():
            node[name].attrs.update(json_safe_attrs(wanted))
        try:
            session.commit(
                f"{label}: describe {', '.join(sorted(changes))}",
                rebase_with=icechunk.ConflictDetector(),
            )
            return True
        except (icechunk.ConflictError, icechunk.RebaseFailedError):
            if attempt == COMMIT_ATTEMPTS:
                raise
            time.sleep(attempt)
    raise AssertionError("unreachable")


def concat_frames(
    frames: list[xr.Dataset], prefix: str, first_index: int, frame: str = "frame"
) -> xr.Dataset:
    """Files of one product end to end along ``<prefix>_along_track``.

    Each file's variables are expected on ``<prefix>_along_track`` (first) or on
    ``<prefix>_<frame>``, one row per file. Every track row gets ``<prefix>_<frame>_index``,
    its file's position in the store counting from ``first_index``.

    ``frames`` is emptied. The result is built variable by variable, each file's copy of a
    variable dropped once it is joined, so the files are not held alongside a padded copy
    of them and the joined result all at once. Each variable is joined exactly as
    ``xarray.concat`` of the whole files would join it.
    """
    along, per = f"{prefix}_along_track", f"{prefix}_{frame}"
    if not frames or any(ds.coords for ds in frames):
        # Coordinates take part in xarray's alignment of the whole files.
        combined = _concat_frames_whole(list(frames), prefix, first_index, frame)
        frames.clear()
        return combined
    secondary = sorted({d for ds in frames for d in ds.dims} - {along, per})
    largest = {d: max(ds.sizes.get(d, 0) for ds in frames) for d in secondary}
    items: list[dict[str, xr.Variable]] = []
    for offset, ds in enumerate(frames):
        variables = dict(ds.variables)
        variables[f"{prefix}_{frame}_index"] = xr.Variable(
            (along,), np.full(ds.sizes[along], first_index + offset, dtype="uint32")
        )
        for d in secondary:
            variables[f"{prefix}_size_{d.removeprefix(prefix + '_')}"] = xr.Variable(
                (per,), np.array([ds.sizes.get(d, 0)], "uint32")
            )
        items.append(variables)
    del ds, variables  # the last file's, which would otherwise outlive frames.clear()
    names = list(dict.fromkeys(n for d in items for n in d))
    track = [n for n in names if next(d[n] for d in items if n in d).dims[:1] == (along,)]
    if len(track) == len(names):
        # Nothing per file to join: left to xarray, as before.
        combined = _concat_frames_whole(list(frames), prefix, first_index, frame)
        frames.clear()
        return combined
    rows = [ds.sizes[along] for ds in frames]
    attrs = dict(frames[0].attrs)
    frames.clear()
    joined: dict[str, xr.Variable] = {}
    # Track variables first, as the merge of the two concatenations ordered them.
    for n in track + [n for n in names if n not in track]:
        dim = along if n in track else per
        parts = [d.pop(n, None) for d in items]
        parts = [None if v is None else _pad_variable(v, largest) for v in parts]
        like = next(v for v in parts if v is not None)
        fill = pad_value(like.attrs, like.dtype)
        dtype = object if like.dtype.kind in "OUS" else like.dtype
        for i in range(len(parts)):
            if parts[i] is None:
                # A variable some files lack is given fill there, so the files concatenate.
                shape = (rows[i] if n in track else 1, *like.shape[1:])
                parts[i] = xr.Variable(like.dims, np.full(shape, fill, dtype=dtype), like.attrs)
        del like
        joined[n] = xr.concat([xr.Dataset({n: part}) for part in parts], dim=dim, data_vars="all")[
            n
        ].variable
        del parts
    return xr.Dataset(joined, attrs=attrs)


def _concat_frames_whole(
    frames: list[xr.Dataset], prefix: str, first_index: int, frame: str
) -> xr.Dataset:
    """:func:`concat_frames` through one ``xarray.concat`` of the whole (padded) files."""
    along, per = f"{prefix}_along_track", f"{prefix}_{frame}"
    secondary = sorted({d for ds in frames for d in ds.dims} - {along, per})
    largest = {d: max(ds.sizes.get(d, 0) for ds in frames) for d in secondary}
    with_index = []
    for offset, ds in enumerate(frames):
        index = np.full(ds.sizes[along], first_index + offset, dtype="uint32")
        sizes = {
            f"{prefix}_size_{d.removeprefix(prefix + '_')}": (
                (per,),
                np.array([ds.sizes.get(d, 0)], "uint32"),
            )
            for d in secondary
        }
        ds = ds.assign({f"{prefix}_{frame}_index": ((along,), index), **sizes})
        with_index.append(pad_to(ds, largest))
    names = list(dict.fromkeys(n for d in with_index for n in d.variables))
    track = [n for n in names if next(d[n] for d in with_index if n in d).dims[:1] == (along,)]
    rest = [n for n in names if n not in track]
    # A variable some files lack is given fill there, so the files concatenate.
    for i, d in enumerate(with_index):
        missing = {}
        for n in names:
            if n in d:
                continue
            like = next(o[n] for o in with_index if n in o)
            rows = d.sizes[along] if n in track else 1
            shape = (rows, *like.shape[1:])
            fill = pad_value(like.attrs, like.dtype)
            missing[n] = xr.Variable(
                like.dims,
                np.full(shape, fill, dtype=object if like.dtype.kind in "OUS" else like.dtype),
                like.attrs,
            )
        if missing:
            with_index[i] = d.assign(missing)
    return xr.merge(
        [
            xr.concat([d[track] for d in with_index], dim=along, data_vars="all"),
            xr.concat([d[rest] for d in with_index], dim=per, data_vars="all"),
        ],
        compat="no_conflicts",
        # Variable attributes carry the fill values, units and scale factors xarray
        # decodes with; "drop" here would drop them along with the dataset's.
        combine_attrs="override",
    )


__all__ = [
    "widen",
    "pad_to",
    "pad_value",
    "CHUNK_BYTES",
    "concat_frames",
    "LEDGER_ATTR",
    "append_partition",
    "json_safe_attrs",
    "ledger",
    "mark_written",
]

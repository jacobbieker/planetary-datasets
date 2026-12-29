"""The multidim append and lossless helpers as they were before the per-variable rewrite.

A frozen copy of ``planetary_datasets.common.multidim`` and ``common.lossless`` at
origin/main 52a278d9 (the functions the rewrite touched), so the tests can write the same
partitions through both and compare the stores. Helpers the rewrite left alone are
imported from the library.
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

from planetary_datasets.common.lossless import FLOAT_LADDER, LossyCastError
from planetary_datasets.common.multidim import (
    COMMIT_ATTEMPTS,
    LEDGER_ATTR,
    RECHUNKING,
    _array_dims,
    _create_array,
    _encoding,
    _fill_rows,
    _growing_variables,
    _needs_rechunk,
    _open,
    _string_rows,
    encode_times,
    fits_stored,
    json_safe_attrs,
    pad_value,
    rechunk,
    widen,
)
from planetary_datasets.common.store import (
    STORE_READ_ERRORS,
    StoreReadError,
    has_committed_data,
    quiet_timedelta_decoding,
)


def _stored_size(group: zarr.Group, dim: str) -> int | None:
    """Frozen: looks every array up through the group, as before the one-listing change."""
    sizes = [
        group[name].shape[dims.index(dim)]
        for name in group.array_keys()
        if dim in (dims := _array_dims(group[name]))
    ]
    return max(sizes) if sizes else None


def _grow_dim(group: zarr.Group, dim: str, size: int) -> None:
    """Frozen: as :func:`_stored_size`."""
    for name in group.array_keys():
        array = group[name]
        dims = _array_dims(array)
        if dim in dims and array.shape[dims.index(dim)] < size:
            shape = list(array.shape)
            shape[dims.index(dim)] = size
            array.resize(tuple(shape))


def _round_trips(values: np.ndarray, dtype: np.dtype) -> bool:
    if values.dtype.kind in "iu" and dtype.kind in "iu" and values.size:
        # Integer casts wrap: int8 -1 goes to uint8 255 and back to -1, so a round trip
        # alone would pass it. The range has to hold.
        info = np.iinfo(dtype)
        return bool(values.min() >= info.min and values.max() <= info.max)
    with np.errstate(over="ignore", invalid="ignore"):
        narrowed = values.astype(dtype)
    back = narrowed.astype(values.dtype)
    if values.dtype.kind == "f":
        return bool(np.array_equal(back, values, equal_nan=True))
    return bool(np.array_equal(back, values))


def narrowest_dtype(values: np.ndarray, fill_value=None) -> np.dtype:
    """The narrowest float dtype that represents every value, and the fill, exactly.

    Floats step down to float32 or float16. Integers keep their dtype: their range in one
    partition says little about the next (a fill value or a count may be absent from the
    first), and under bitshuffle the unused high bytes compress to almost nothing anyway.
    Anything else, and an empty array, keeps its dtype.
    """
    values = np.asarray(values)
    if values.size == 0 or values.dtype.kind != "f":
        return values.dtype
    if fill_value is not None:
        values = np.append(values.ravel(), np.asarray(fill_value, dtype=values.dtype))
    for candidate in FLOAT_LADDER:
        if candidate.itemsize < values.dtype.itemsize and _round_trips(values, candidate):
            return candidate
    return values.dtype


def narrowest_dtypes(ds: xr.Dataset, skip: Iterable[str] = ()) -> dict[str, np.dtype]:
    """:func:`narrowest_dtype` for every float variable of ``ds`` not in ``skip``.

    A variable's ``_FillValue`` attribute (present when a file is read without CF
    decoding) must survive the narrowing too.
    """
    skip = set(skip)
    return {
        name: narrowest_dtype(ds[name].values, ds[name].attrs.get("_FillValue"))
        for name in ds.variables
        if name not in skip and ds[name].dtype.kind == "f"
    }


def fits(values: np.ndarray, dtype: np.dtype) -> bool:
    """True when every value survives a round trip through ``dtype``."""
    return _round_trips(np.asarray(values), np.dtype(dtype))


def cast_exactly(ds: xr.Dataset, dtypes: Mapping[str, np.dtype]) -> xr.Dataset:
    """``ds`` with each variable in ``dtypes`` cast to it, or :class:`LossyCastError`.

    Encoded fill values and dtypes are dropped with the cast, so the stored dtype is the
    one chosen here rather than whatever the source file declared.
    """
    out = ds.copy()
    for name, dtype in dtypes.items():
        if name not in out.variables or out[name].dtype == dtype:
            continue
        values = out[name].values
        if not _round_trips(values, np.dtype(dtype)):
            raise LossyCastError(
                f"{name}: {values.dtype} values do not all fit {np.dtype(dtype)} exactly"
            )
        variable = out[name].variable.astype(dtype)
        variable.encoding = {}
        out[name] = variable
    return out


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
        widths = [(0, max(0, sizes.get(d, n) - n)) for d, n in zip(variable.dims, variable.shape)]
        if any(w[1] for w in widths):
            values = variable.values
            fill = pad_value(variable.attrs, values.dtype, (stored_fills or {}).get(name))
            if values.dtype.kind in "OUS":
                values = values.astype(object)
            variable = xr.Variable(
                variable.dims, np.pad(values, widths, constant_values=fill), variable.attrs
            )
            changed = True
        variables[name] = variable
    # Built in one go: padding variable by variable leaves a dimension at two sizes.
    return xr.Dataset(variables, attrs=ds.attrs) if changed else ds


def _append(
    session: icechunk.Session, ds: xr.Dataset, fixed: set[str], path: str | None = None
) -> None:
    """Append ``ds`` along each of its growing dimensions.

    The partition and the store are reconciled first: a fixed dimension larger in the
    partition widens the store's arrays, and one smaller in the partition is padded. A
    variable the store lacks is created (earlier rows read as fill); one the partition
    lacks is extended with fill. Products' processing baselines differ in exactly these
    ways (EarthCARE's height grid went from 241 to 242 levels).
    """
    group = _open(session.store, path, "a")
    targets = {}
    for dim in fixed:
        stored = _stored_size(group, dim)
        targets[dim] = max(ds.sizes[dim], stored or 0)
        if stored is not None:
            # Every array narrower than the target, not only when the store as a whole grows.
            _grow_dim(group, dim, targets[dim])
    # Floats pad with NaN, which reads as missing whatever the stored fill; integers need it.
    stored_fills = {
        name: group[name].attrs.get("_FillValue")
        for name in ds.variables
        if name in group and ds[name].dtype.kind in "iub"
    }
    ds = pad_to(ds, targets, stored_fills)
    for dim in ds.dims:
        if dim in fixed or not ds.sizes[dim]:
            continue
        existing = [n for n in group.array_keys() if _array_dims(group[n])[:1] == (dim,)]
        start = group[existing[0]].shape[0] if existing else 0
        for name in existing:
            if group[name].shape[0] != start:
                raise ValueError(
                    f"{name}: {group[name].shape[0]} rows along {dim}, expected {start}"
                )
        stop = start + ds.sizes[dim]
        names = _growing_variables(ds, dim)
        for name in names:
            if name not in group:
                variable = ds[name].variable
                if variable.dtype.kind == "f":
                    narrowed = narrowest_dtype(variable.values, variable.attrs.get("_FillValue"))
                    variable = cast_exactly(xr.Dataset({name: variable}), {name: narrowed})[
                        name
                    ].variable
                _create_array(group, name, variable, start)
                existing.append(name)
        for name in existing:
            array = group[name]
            array.resize((stop, *array.shape[1:]))
            if name not in names:
                _fill_rows(array, start, stop)
        # The values are already in the store's encoding (read raw, cast exactly), so they
        # go to zarr as they are. A region write through xarray would re-encode them with
        # the store's attributes: dividing by a stored scale_factor, and putting the fill
        # value in place of any NaN.
        times = [name for name in names if ds[name].dtype.kind in "Mm"]
        for name in names:
            if name in times:
                continue
            values = ds[name].values
            if values.dtype.kind in "OUS":
                values = np.asarray(values, dtype=object)
            elif group[name].dtype != values.dtype:
                values = cast_exactly(xr.Dataset({name: ds[name]}), {name: group[name].dtype})[
                    name
                ].values
            group[name][start:stop] = values
        for name in times:
            group[name][start:stop] = encode_times(group[name], ds[name].values)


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
        exists = bool(list(group.array_keys()))
        attrs = dict(group.attrs) if exists else {}
        # A group with no arrays of its own yet may hold other groups (a store whose
        # first write went to a child group): it is added to, never created over.
        node_exists = True
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError) as exc:
        # A group not created yet is expected in a store that holds others.
        missing_group = path and isinstance(exc, zarr.errors.GroupNotFoundError)
        if not missing_group and has_committed_data(repo):
            raise StoreReadError(f"{label}: store holds data but could not be read: {exc}") from exc
        exists, attrs = False, {}
    # A store holding only ledger entries (empty partitions) has no arrays yet, but its
    # ledger is kept: the first real write adds to it.
    written = list(group.attrs.get(LEDGER_ATTR, [])) if node_exists else []
    if partition is not None and any(p in written for p in (partition, *also)):
        return False
    if exists:
        small = [name for name in group.array_keys() if _needs_rechunk(group[name], fixed)]
        unfinished = [
            name.removesuffix(RECHUNKING)
            for name in group.array_keys()
            if name.endswith(RECHUNKING)
        ]
        if small or unfinished:
            for name in dict.fromkeys(unfinished + small):
                rechunk(repo, name, _string_rows(), label, path)
            return _append_once(repo, ds, partition, fixed, label, path, keep, also)

    with quiet_timedelta_decoding():
        present = set(group.array_keys()) & set(ds.variables) if exists else set()
        if present:
            dtypes = {name: group[name].dtype for name in present}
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
            # datetime64 to the stored int64 is raw nanoseconds whatever the units say.
            ds = cast_exactly(
                ds,
                {
                    k: v
                    for k, v in dtypes.items()
                    if v.kind in "fiu" and ds[k].dtype.kind not in "Mm"
                },
            )
            _append(session, ds, fixed, path)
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


def concat_frames(
    frames: list[xr.Dataset], prefix: str, first_index: int, frame: str = "frame"
) -> xr.Dataset:
    """Files of one product end to end along ``<prefix>_along_track``.

    Each file's variables are expected on ``<prefix>_along_track`` (first) or on
    ``<prefix>_<frame>``, one row per file. Every track row gets ``<prefix>_<frame>_index``,
    its file's position in the store counting from ``first_index``.
    """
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

r"""Chunk references of many files stacked by shape class inside a day group.

A store written one group per file holds one Icechunk array per file variable, and a commit
uploads one manifest per array: about 4 manifests a second, so 140 files of 56 variables take
half an hour. Here the files of a day that are alike are stacked on a leading ``granule``
dimension instead, so a day costs a few dozen arrays however many files it has::

    /<year>/<month>/<day>/<class>/<every group of the file, same paths>/<array>   (granule, ...)
    /<year>/<month>/<day>/<class>/granule_start_time, granule_source_key, ...     (granule,)

Files are *alike* when every array has the same shape, dtype, chunk shape, codecs, fill value,
dimension names and attributes (the *signature*, hashed to the class name). Nothing is padded or
rechunked: every chunk is a reference to the source bytes, a granule's chunks are the stacked
array's chunks ``[granule, ...]``. A truncated or longer file has another signature and so
another class. Datasets that cannot be referenced (strings, compact layout, loaded index
coordinates) are stacked as copied arrays; per-file group attributes and the file's root
attributes are JSON strings in ``granule_group_attrs`` and ``granule_file_attrs``.

Two scopes. ``"day"`` (VIIRS) keeps the classes under each day. ``"global"`` (TROPOMI, where a
day holds many distinct scanline counts) puts each class at the store root with one time-sorted
granule axis for all days, so nodes grow with the number of distinct classes, not with days;
a store-wide ``granule_index/<year>/<month>`` table (key, class group, position, start, end,
listing day) finds a granule across classes and drives resume.

Granules of a class are in start-time order. A file already in the day is skipped by
``granule_source_key``, so a rerun appends only the new files along ``granule``. Existing
granules are never reordered: when a new file starts earlier than the last stored granule of its
class (a late-arriving file), the new files of that class go to a sibling group
``<class>_late<n>`` that is itself time-sorted. Readers combine ``<class>`` and its
``<class>_late<n>`` groups; :func:`verify` samples all of them. The processor version is part of
the class, so two processors never share a granule axis. A dataset's ``_FillValue`` attribute is
stored as ``source_FillValue`` (see :data:`FILL_ATTR`). Text longer than the stored width is
refused (:class:`Unreferenceable`), never truncated. A commit batches days.

:func:`retry` re-runs a batch after a lost commit race or a transient network error, with full
jitter and a bounded number of tries; refused data is never retried.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import hashlib
import io
import json
import math
import random
import re
import time
from collections.abc import Callable, Iterable, Sequence
from typing import Any

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.virtualized.tropomi_refs import (
    MARKER,
    Granule,
    Unreferenceable,
    _is_string,
    attr_value,
    attrs_of,
)

#: Source key and URL width of the per-granule index arrays.
TEXT_WIDTH = 512
#: Largest per-file attribute JSON (characters) that is copied.
MAX_ATTRS_CHARS = 1 << 22
KEY_ARRAY = "granule_source_key"
#: The source ``_FillValue`` attribute is kept under this name: xarray reads a Zarr v3
#: ``_FillValue`` attribute in its own encoding and fails on the HDF5 value.
FILL_ATTR = "source_FillValue"
#: Attributes the writer adds to an array whose per-granule attributes moved out of it.
MOVED_ATTR = "per_granule_attrs"
NOTE_ATTR = "per_granule_attrs_note"
#: Array attributes that hold a per-file statistic (histogram overflow counts), not a property
#: of the array: they differ between granules of one layout. They are not on the stacked array
#: and not part of the class; each granule's values are in ``granule_array_attrs`` (JSON).
PER_GRANULE_ATTRS = frozenset(
    {
        "number_of_overflow_values",
        "number_of_underflow_values",
        "geolocation_sampling_total",
        # TROPOMI ``delta_time`` counts from the granule's own reference date.
        "delta_time:units",
    }
)


def per_granule(name: str, key: str) -> bool:
    """True when attribute ``key`` of array ``name`` is a per-granule value."""
    return key in PER_GRANULE_ATTRS or f"{name.rsplit('/', 1)[-1]}:{key}" in PER_GRANULE_ATTRS


Fetch = Callable[[str], bytes]


@dataclasses.dataclass
class Item:
    """One parsed file ready to stack.

    Attributes:
        key: Source object key (the ledger id).
        url: Where its chunk references point.
        start: Start time (UTC, naive).
        end: End time.
        meta: Further scalar fields kept per granule (``str`` or ``int``), e.g. the orbit.
        granule: The parsed file.
        checksum: The source object's last-modified time (UTC) or ETag from its listing, passed
            to every reference so a source replaced after listing fails to read instead of
            returning other bytes. ``None`` writes no checksum.
    """

    key: str
    url: str
    start: pd.Timestamp
    end: pd.Timestamp
    meta: dict[str, str | int]
    granule: Granule
    checksum: str | dt.datetime | None = None


def _virtual_arrays(granule: Granule) -> dict[tuple[str, str], Any]:
    """``(group, name) -> ManifestArray`` of the referenced arrays of a file."""
    return {
        (group, str(name)): var.data
        for group, vds in granule.refs.items()
        for name, var in vds.variables.items()
    }


def _class_attrs(name: str, attrs: dict[str, Any], split: bool) -> dict[str, Any]:
    """Attributes that enter the class hash: all of them, bar the per-granule ones if ``split``."""
    return {k: v for k, v in attrs.items() if not (split and per_granule(name, k))}


def signature(
    granule: Granule, processor: str | int | None = None, split: bool = False
) -> dict[str, Any]:
    """What must be equal for two files to stack: every array's layout and attributes.

    Args:
        granule: The parsed file.
        processor: The processor version of the file, so versions never share a granule axis.
        split: Per-granule statistics are kept outside the class (the global scope).
    """
    parts: dict[str, Any] = {"processor": str(processor)}
    for group, vds in granule.refs.items():
        for name, var in vds.variables.items():
            meta = var.data.metadata
            parts[f"{group}/{name}"] = [
                "ref",
                list(var.shape),
                str(var.dtype),
                list(meta.chunk_grid.chunk_shape),
                repr(meta.codecs),
                repr(meta.fill_value),
                [str(d) for d in var.dims],
                _class_attrs(name, granule.array_attrs.get((group, name), {}), split),
            ]
    for (group, name), (values, dims, attrs) in granule.inline.items():
        parts[f"{group}/{name}"] = [
            "copy",
            list(values.shape),
            str(values.dtype),
            dims,
            _class_attrs(name, attrs, split),
        ]
    return parts


def class_name(
    granule: Granule, processor: str | int | None = None, split: bool = False
) -> tuple[str, dict[str, Any]]:
    """``(name, signature)`` of the shape class of a file."""
    sig = signature(granule, processor, split)
    digest = hashlib.sha1(json.dumps(sig, sort_keys=True, default=str).encode()).hexdigest()
    return f"c{digest[:10]}", sig


def _json_width(longest: int) -> int:
    """Character width for a JSON array: a power of two with headroom, at least 4096."""
    return 1 << max(12, math.ceil(math.log2(max(longest, 1) * 2)))


def stored_attrs(attrs: dict[str, Any], split: bool = False, name: str = "") -> dict[str, Any]:
    """Array attributes as stored.

    The source ``_FillValue`` goes under :data:`FILL_ATTR`. With ``split`` (the global scope)
    the per-granule attributes (:data:`PER_GRANULE_ATTRS`) are left out, to live in
    ``granule_array_attrs``, and the array says so in ``per_granule_attrs`` and
    ``per_granule_attrs_note``. A source attribute of either name is refused.
    """
    out = {
        (FILL_ATTR if k == "_FillValue" else k): v
        for k, v in attrs.items()
        if not (split and per_granule(name, k))
    }
    moved = sorted(k for k in attrs if split and per_granule(name, k))
    if moved:
        clash = {NOTE_ATTR, MOVED_ATTR} & set(attrs)
        if clash:
            raise Unreferenceable(f"{name}: the source already has the attribute {sorted(clash)}")
        out[MOVED_ATTR] = moved
        out[NOTE_ATTR] = (
            "these attributes differ between granules and are in the class's "
            "granule_array_attrs (JSON, by granule), not here"
        )
    return out


def granule_array_attrs(granule: Granule) -> dict[str, dict[str, Any]]:
    """``{array path: per-granule attributes}`` of a file (only arrays that have any)."""
    out: dict[str, dict[str, Any]] = {}
    for (group, name), attrs in granule.array_attrs.items():
        mine = {k: v for k, v in attrs.items() if per_granule(name, k)}
        if mine:
            out["/".join(p for p in (group, name) if p)] = mine
    return out


def _create_virtual(group, name: str, var, granules: int, attrs: dict[str, Any]):
    """A stacked array with the codecs, chunking and fill value of a referenced array."""
    from zarr.abc.codec import ArrayArrayCodec, ArrayBytesCodec, BytesBytesCodec

    meta = var.data.metadata
    codecs = meta.codecs
    return group.create_array(
        name,
        shape=(granules, *var.shape),
        chunks=(1, *meta.chunk_grid.chunk_shape),
        dtype=var.dtype,
        fill_value=meta.fill_value,
        filters=[c for c in codecs if isinstance(c, ArrayArrayCodec)] or None,
        serializer=next(c for c in codecs if isinstance(c, ArrayBytesCodec)),
        compressors=[c for c in codecs if isinstance(c, BytesBytesCodec)] or None,
        dimension_names=["granule", *[str(d) for d in var.dims]],
        attributes=attrs,
        chunk_key_encoding={"name": "default", "separator": "/"},
    )


def _text(values: Sequence[str], width: int, what: str) -> np.ndarray:
    """Fixed-width text; a value longer than ``width`` is refused, never cut."""
    values = list(values)
    longest = max((len(v) for v in values), default=0)
    if longest > width:
        raise Unreferenceable(f"{what}: text of {longest} characters exceeds the width {width}")
    return np.asarray(values, dtype=f"<U{width}")


def _width_of(root, path: str, default: int) -> int:
    """Character width of the stored text array at ``path`` (``default`` when absent)."""
    group_path, _, name = path.rpartition("/")
    try:
        return root[group_path][name].dtype.itemsize // 4
    except KeyError:
        return default


def _put(root, path: str, values: np.ndarray, first: int, dims=None, attrs=None) -> None:
    """Write ``values`` at ``first`` along the leading axis of ``path``, creating or growing it."""
    group_path, _, name = path.rpartition("/")
    group = _group(root, group_path)
    count = first + len(values)
    if name in group:
        array = group[name]
        if array.dtype != values.dtype and not (values.dtype.kind == "U" == array.dtype.kind):
            raise Unreferenceable(f"{path}: dtype {values.dtype} differs from {array.dtype}")
        if values.dtype.kind == "U" and values.dtype.itemsize > array.dtype.itemsize:
            raise Unreferenceable(f"{path}: text longer than the stored width")
        array.resize((count, *array.shape[1:]))
    else:
        names = ["granule", *(dims or [f"{name}_{i}" for i in range(values.ndim - 1)])]
        array = group.create_array(
            name,
            shape=(count, *values.shape[1:]),
            chunks=(1, *values.shape[1:]) if values.ndim > 1 else (1024,),
            dtype=values.dtype,
            dimension_names=names,
            attributes=dict(attrs or {}),
        )
    array[first:count] = values


def _group(root, path: str):
    """The group at ``path``, created (with its parents) when absent."""
    if not path:
        return root
    try:
        return root[path]
    except KeyError:
        return root.create_group(path)


INDEX = "granule_index"


def _index_path(day: pd.Timestamp) -> str:
    return f"{INDEX}/{day:%Y/%m}"


def day_keys(root, day: pd.Timestamp, scope: str = "day") -> set[str]:
    """Source keys already stored for ``day``.

    In the ``"day"`` scope this reads only that day's own classes; in the ``"global"`` scope the
    month of the store-wide :data:`INDEX` holding the day (every key of that month, about 450).
    """
    if scope == "global":
        try:
            month = root[_index_path(day)]
        except KeyError:
            return set()
        return {str(k) for k in month["key"][...]}
    try:
        node = root[f"{day:%Y/%m/%d}"]
    except KeyError:
        return set()
    keys: set[str] = set()
    for _, klass in node.groups():
        if KEY_ARRAY in klass:
            keys.update(str(k) for k in klass[KEY_ARRAY][...])
    return keys


def stage_day(root, day: pd.Timestamp, items: Sequence[Item], scope: str = "day") -> int:
    """Stack the files of ``day`` that the store lacks into their class groups.

    Args:
        root: Writable root group of an open session (``zarr.open_group(session.store, "a")``).
        day: The UTC day of the files' start (the listing day).
        items: Parsed files of that day.
        scope: ``"day"`` for classes under ``<year>/<month>/<day>``; ``"global"`` for classes at
            the store root, each with one time-sorted granule axis for all days, plus the
            store-wide :data:`INDEX` table.

    Returns:
        Files written.
    """
    known = day_keys(root, day, scope)
    parent = "" if scope == "global" else f"{day:%Y/%m/%d}"
    fresh = [item for item in items if item.key not in known]
    classes: dict[str, list[Item]] = {}
    signatures: dict[str, dict[str, Any]] = {}
    for item in sorted(fresh, key=lambda i: (i.start, i.key)):
        name, sig = class_name(item.granule, item.meta.get("processor"), scope == "global")
        classes.setdefault(name, []).append(item)
        signatures[name] = sig
    for name, members in classes.items():
        base = f"{parent}/{name}" if parent else name
        target = base
        try:
            starts = root[base]["granule_start_time"]
            tail = starts[starts.shape[0] - 1]
        except (KeyError, IndexError):
            tail = None
        if tail is not None and pd.Timestamp(members[0].start).to_datetime64() < tail:
            siblings = root[parent] if parent else root
            late = [g for g, _ in siblings.groups() if g.startswith(f"{name}_late")]
            target = f"{base}_late{len(late) + 1}"
            logger.warning(
                f"{base}: {len(members)} late granule(s) from {members[0].start} precede the "
                f"stored tail {tail}; writing {target}"
            )
        first = _write_class(root, target, members, signatures[name], split=scope == "global")
        if scope == "global":
            _index_rows(root, day, target, first, members)
    return len(fresh)


def _index_rows(root, day: pd.Timestamp, path: str, first: int, members: Sequence[Item]) -> None:
    """Append the store-wide index rows (key, class group, position, times) of ``members``."""
    month = _index_path(day)
    try:
        start = root[f"{month}/key"].shape[0]
    except KeyError:
        start = 0
    count = len(members)
    columns = {
        "key": _text([m.key for m in members], _width_of(root, f"{month}/key", TEXT_WIDTH), "key"),
        "class_group": _text(
            [path] * count, _width_of(root, f"{month}/class_group", TEXT_WIDTH), "class_group"
        ),
        "position": np.arange(first, first + count, dtype="int64"),
        "start": _times([m.start for m in members]),
        "end": _times([m.end for m in members]),
        "listing_day": _times([day] * count),
    }
    for name, values in columns.items():
        _put(root, f"{month}/{name}", values, start)


def _write_class(
    root, path: str, members: Sequence[Item], sig: dict[str, Any], split: bool = False
) -> int:
    """Append ``members`` (one signature) to the class group at ``path``; the first position."""
    try:
        group = root[path]
        first = group[KEY_ARRAY].shape[0]
    except KeyError:
        group = root.create_group(path)
        group.attrs.update(
            {
                "signature": json.dumps(sig, sort_keys=True, default=str),
                "layout": "granule-stacked: arrays are (granule, ...file shape)",
            }
        )
        first = 0
    template = members[0].granule
    # Referenced arrays: create (or grow), then one reference per chunk of every granule.
    for gname, name in _virtual_arrays(template):
        var = template.refs[gname][name]
        parent = _group(root, "/".join(p for p in (path, gname) if p))
        if name in parent:
            array = parent[name]
            array.resize((first + len(members), *array.shape[1:]))
        else:
            _create_virtual(
                parent,
                name,
                var,
                first + len(members),
                stored_attrs(template.array_attrs.get((gname, name), {}), split, name),
            )
    store = root.store
    for offset, item in enumerate(members):
        index = first + offset
        for (gname, name), data in _virtual_arrays(item.granule).items():
            array_path = "/".join(p for p in (path, gname, name) if p)
            for chunk, ref in data.manifest.dict().items():
                if not ref["path"]:
                    continue
                coords = "/".join([str(index), *(chunk.split(".") if data.shape else [])])
                _set_ref(store, f"{array_path}/c/{coords}", ref, item.checksum)
    # Copied arrays (strings, compact datasets, loaded coordinates).
    for (gname, name), (values, dims, attrs) in template.inline.items():
        array_path = "/".join(p for p in (path, gname, name) if p)
        stacked = np.stack([m.granule.inline[(gname, name)][0] for m in members])
        _put(root, array_path, stacked, first, dims, stored_attrs(attrs, split, name))
    # Per-granule index and attributes.
    _put(root, f"{path}/granule_start_time", _times([m.start for m in members]), first)
    _put(root, f"{path}/granule_end_time", _times([m.end for m in members]), first)
    for field, values in (
        (KEY_ARRAY, [m.key for m in members]),
        ("granule_source_url", [m.url for m in members]),
    ):
        text = _text(values, _width_of(root, f"{path}/{field}", TEXT_WIDTH), f"{path}/{field}")
        _put(root, f"{path}/{field}", text, first)
    for field in sorted({k for m in members for k in m.meta}):
        values = [m.meta[field] for m in members]
        column = (
            np.asarray(values, dtype="int64")
            if all(isinstance(v, int) for v in values)
            else _text(
                [str(v) for v in values],
                _width_of(root, f"{path}/granule_{field}", TEXT_WIDTH),
                f"{path}/granule_{field}",
            )
        )
        _put(root, f"{path}/granule_{field}", column, first)
    columns = [
        (
            "granule_file_attrs",
            [json.dumps(m.granule.group_attrs[""], sort_keys=True) for m in members],
        ),
        (
            "granule_group_attrs",
            [
                json.dumps({g: a for g, a in m.granule.group_attrs.items() if g}, sort_keys=True)
                for m in members
            ],
        ),
    ]
    if split:
        columns.append(
            (
                "granule_array_attrs",
                [json.dumps(granule_array_attrs(m.granule), sort_keys=True) for m in members],
            )
        )
    for label, texts in columns:
        longest = max(len(t) for t in texts)
        if longest > MAX_ATTRS_CHARS:
            raise Unreferenceable(f"{path}: {label} of {longest} characters exceeds the cap")
        width = _width_of(root, f"{path}/{label}", _json_width(longest))
        _put(root, f"{path}/{label}", _text(texts, width, f"{path}/{label}"), first)
    return first


def _times(stamps: Sequence[pd.Timestamp]) -> np.ndarray:
    return np.array([pd.Timestamp(s).to_datetime64() for s in stamps], dtype="datetime64[ns]")


def utc(stamp: Any) -> dt.datetime | None:
    """A listing's last-modified time as the ``datetime.timezone.utc`` datetime Icechunk takes."""
    if stamp is None:
        return None
    stamp = pd.Timestamp(stamp)
    stamp = stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")
    return stamp.to_pydatetime().astimezone(dt.timezone.utc)


def _set_ref(store, key: str, ref: dict[str, Any], checksum: str | dt.datetime | None) -> None:
    store.set_virtual_ref(
        key, ref["path"], offset=ref["offset"], length=ref["length"], checksum=checksum
    )


def sample_granules(root, per_month: int) -> list[tuple[str, int]]:
    """``(class path, granule index)`` pairs spread over the store, ``per_month`` a month."""
    picks: list[tuple[str, int]] = []
    if INDEX in root:
        for year, ygroup in root[INDEX].groups():
            for _, month in ygroup.groups():
                rows = month["key"].shape[0]
                classes = month["class_group"][...]
                positions = month["position"][...]
                for row in np.linspace(0, rows - 1, per_month).astype(int):
                    picks.append((str(classes[row]), int(positions[row])))
        return sorted(set(picks))
    for year, ygroup in root.groups():
        for month, mgroup in ygroup.groups():
            entries = [
                (f"{year}/{month}/{day}/{klass}", group[KEY_ARRAY].shape[0])
                for day, dgroup in mgroup.groups()
                for klass, group in dgroup.groups()
                if KEY_ARRAY in group
            ]
            total = sum(n for _, n in entries)
            if not total:
                continue
            for target in np.linspace(0, total - 1, per_month).astype(int):
                seen = 0
                for path, count in entries:
                    if target < seen + count:
                        picks.append((path, int(target - seen)))
                        break
                    seen += count
    return sorted(set(picks))


def verify(root, per_month: int, fetch: Fetch) -> dict[str, Any]:
    """Compare sampled granules with a direct h5py read of their source files.

    Late groups (``<class>_late<n>``) are sampled like any other. For each sampled granule:
    every dataset of the file (values, shape, dtype, fill value) and the attributes of every
    dataset, group and the file root must equal what is stored, in both directions: nothing
    stored that the source lacks and nothing missing, apart from the documented
    ``DIMENSION_LIST``/``REFERENCE_LIST`` (carried as dimension names) and the netCDF
    dimension-marker record the writer adds to a group.

    Returns:
        ``{"sampled": n, "mismatches": [...], "months": n}``.
    """
    import h5py

    picks = sample_granules(root, per_month)
    split = INDEX in root
    mismatches: list[str] = []
    for path, index in picks:
        klass = root[path]
        key = str(klass[KEY_ARRAY][index])
        label = f"{path}[{index}]"
        with h5py.File(io.BytesIO(fetch(key)), "r") as handle:
            file_attrs = json.loads(str(klass["granule_file_attrs"][index]))
            if not _equal_attrs(file_attrs, attrs_of(handle)):
                mismatches.append(f"{label}: file attrs")
            stored_groups = json.loads(str(klass["granule_group_attrs"][index]))
            stored_varying = (
                json.loads(str(klass["granule_array_attrs"][index]) or "{}")
                if "granule_array_attrs" in klass
                else {}
            )
            seen_varying: set[str] = set()
            found: list[tuple[str, Any]] = []
            handle.visititems(lambda n, o, found=found: found.append((n, o)))
            source_groups = {n for n, o in found if isinstance(o, h5py.Group)}
            if set(stored_groups) != source_groups:
                mismatches.append(f"{label}: group set")
            for name, obj in found:
                if isinstance(obj, h5py.Group):
                    have = dict(stored_groups.get(name, {}))
                    have.pop("netcdf_dimensions_without_variable", None)
                    if not _equal_attrs(have, attrs_of(obj)):
                        mismatches.append(f"{label}: group {name}")
                    continue
                if str(attr_value(obj.attrs.get("NAME", ""))).startswith(MARKER):
                    continue
                if name not in klass:
                    mismatches.append(f"{label}: missing {name}")
                    continue
                array = klass[name]
                stored = array[index]
                direct = obj.asstr()[...] if _is_string(obj) else obj[...]
                if _is_string(obj):
                    ok = stored.dtype.kind == "U" and np.array_equal(
                        stored, np.asarray(direct, dtype=stored.dtype)
                    )
                else:
                    ok = stored.dtype.newbyteorder("=") == direct.dtype.newbyteorder(
                        "="
                    ) and np.array_equal(stored, direct, equal_nan=stored.dtype.kind == "f")
                varying = {k: v for k, v in attrs_of(obj).items() if split and per_granule(name, k)}
                if varying:
                    seen_varying.add(name)
                attrs_ok = _equal_attrs(
                    array.attrs.asdict(), stored_attrs(attrs_of(obj), split, name)
                ) and _equal_attrs(stored_varying.get(name, {}), varying)
                if not (ok and stored.shape == direct.shape and attrs_ok):
                    mismatches.append(f"{label}: {name}")
            if set(stored_varying) != seen_varying:
                mismatches.append(f"{label}: per-granule attribute set")
    return {
        "sampled": len(picks),
        "mismatches": mismatches,
        "months": _months(root, picks),
    }


def _equal_attrs(stored: dict[str, Any], direct: dict[str, Any]) -> bool:
    """True when both hold the same names with equal values."""
    return set(stored) == set(direct) and all(_same(stored[k], v) for k, v in direct.items())


def _months(root, picks: Sequence[tuple[str, int]]) -> int:
    """Months the sample spans (index months for a global store)."""
    if INDEX in root:
        return sum(1 for _, year in root[INDEX].groups() for _ in year.groups())
    return len({p.rsplit("/", 2)[0] for p, _ in picks})


def _same(stored: Any, direct: Any) -> bool:
    """Equality of two attribute values, NaN equal to NaN."""
    if isinstance(direct, list) and isinstance(stored, list) and len(direct) == len(stored):
        return all(_same(a, b) for a, b in zip(stored, direct, strict=True))
    if isinstance(direct, float) and isinstance(stored, float | int):
        return bool(stored == direct or (np.isnan(stored) and np.isnan(direct)))
    return stored == direct


_TRANSIENT_TEXT = re.compile(
    r"timed? ?out|timeout|connection|temporar|\b(?:429|500|502|503|504)\b|reset by peer|"
    r"slow ?down|broken pipe",
    re.IGNORECASE,
)


_SECRET = re.compile(r"(?i)(bearer\s+\S+|authorization\S*|\?\S*)")


def redact(text: object) -> str:
    """``text`` with URL query strings (signed links) and bearer or authorization values cut."""
    return _SECRET.sub("<redacted>", str(text))


def is_transient(error: BaseException) -> bool:
    """True for a lost commit race or a transient network error; refused data is never.

    An HTTP 4xx answer (not found, forbidden, an expired login) is final, bar 408 and 429.
    """
    import icechunk

    from planetary_datasets.common.earthdata import EarthdataHTTPError

    if isinstance(error, Unreferenceable):
        return False
    if isinstance(error, EarthdataHTTPError):
        return getattr(error, "status", 0) in (408, 429)
    if isinstance(error, icechunk.ConflictError | ConnectionError | TimeoutError):
        return True
    if isinstance(error, FileNotFoundError | PermissionError):
        return False
    return isinstance(error, OSError) or bool(_TRANSIENT_TEXT.search(str(error)))


def retry(
    action: Callable[[], Any],
    *,
    tries: int = 5,
    base: float = 2.0,
    cap: float = 60.0,
    sleep: Callable[[float], None] = time.sleep,
) -> Any:
    """Run ``action``, retrying transient failures with full jitter, at most ``tries`` times.

    The pause before retry ``n`` is uniform in ``[0, min(cap, base * 2**n)]``. A non-transient
    error (refused data, a bug) raises at once; the last transient error raises after the
    final try.
    """
    for attempt in range(tries):
        try:
            return action()
        except Exception as error:
            if attempt == tries - 1 or not is_transient(error):
                raise
            pause = random.uniform(0, min(cap, base * 2**attempt))
            logger.warning(
                f"retry {attempt + 1}/{tries - 1} in {pause:.1f}s after: "
                f"{type(error).__name__}: {redact(error)}"
            )
            sleep(pause)
    raise AssertionError("unreachable")


def batches(days: Iterable[pd.Timestamp], size: int):
    """Consecutive batches of ``size`` days."""
    batch: list[pd.Timestamp] = []
    for day in days:
        batch.append(day)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


__all__ = [
    "Item",
    "batches",
    "class_name",
    "day_keys",
    "is_transient",
    "redact",
    "retry",
    "sample_granules",
    "stage_day",
    "verify",
]

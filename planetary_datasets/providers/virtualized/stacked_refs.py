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

Within a class the granules are in the order they were written (start time within one write);
use ``granule_start_time``. A file already in the day is skipped by ``granule_source_key``, so a
rerun adds only the new files, appended along ``granule``. A commit batches days.
"""

from __future__ import annotations

import dataclasses
import hashlib
import io
import json
import math
from collections.abc import Callable, Iterable, Sequence
from typing import Any

import numpy as np
import pandas as pd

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
    """

    key: str
    url: str
    start: pd.Timestamp
    end: pd.Timestamp
    meta: dict[str, str | int]
    granule: Granule


def _virtual_arrays(granule: Granule) -> dict[tuple[str, str], Any]:
    """``(group, name) -> ManifestArray`` of the referenced arrays of a file."""
    return {
        (group, str(name)): var.data
        for group, vds in granule.refs.items()
        for name, var in vds.variables.items()
    }


def signature(granule: Granule) -> dict[str, Any]:
    """What must be equal for two files to stack: every array's layout and attributes."""
    parts: dict[str, Any] = {}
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
                granule.array_attrs.get((group, name), {}),
            ]
    for (group, name), (values, dims, attrs) in granule.inline.items():
        parts[f"{group}/{name}"] = ["copy", list(values.shape), str(values.dtype), dims, attrs]
    return parts


def class_name(granule: Granule) -> tuple[str, dict[str, Any]]:
    """``(name, signature)`` of the shape class of a file."""
    sig = signature(granule)
    digest = hashlib.sha1(json.dumps(sig, sort_keys=True, default=str).encode()).hexdigest()
    return f"c{digest[:10]}", sig


def _json_width(longest: int) -> int:
    """Character width for a JSON array: a power of two with headroom, at least 4096."""
    return 1 << max(12, math.ceil(math.log2(max(longest, 1) * 1.25)))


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


def _text(values: Sequence[str], width: int) -> np.ndarray:
    return np.asarray(list(values), dtype=f"<U{width}")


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
            attributes={k: v for k, v in (attrs or {}).items() if k != "_FillValue"},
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


def day_keys(root, day: pd.Timestamp) -> set[str]:
    """Source keys already stored for ``day`` (reads only that day's own classes)."""
    try:
        node = root[f"{day:%Y/%m/%d}"]
    except KeyError:
        return set()
    keys: set[str] = set()
    for _, klass in node.groups():
        if KEY_ARRAY in klass:
            keys.update(str(k) for k in klass[KEY_ARRAY][...])
    return keys


def stage_day(root, day: pd.Timestamp, items: Sequence[Item]) -> int:
    """Stack the files of ``day`` that the store lacks into its class groups.

    Args:
        root: Writable root group of an open session (``zarr.open_group(session.store, "a")``).
        day: The UTC day of the files' start.
        items: Parsed files of that day.

    Returns:
        Files written.
    """
    known = day_keys(root, day)
    fresh = [item for item in items if item.key not in known]
    classes: dict[str, list[Item]] = {}
    signatures: dict[str, dict[str, Any]] = {}
    for item in sorted(fresh, key=lambda i: (i.start, i.key)):
        name, sig = class_name(item.granule)
        classes.setdefault(name, []).append(item)
        signatures[name] = sig
    for name, members in classes.items():
        _write_class(root, f"{day:%Y/%m/%d}/{name}", members, signatures[name])
    return len(fresh)


def _write_class(root, path: str, members: Sequence[Item], sig: dict[str, Any]) -> None:
    """Append ``members`` (one signature) to the class group at ``path``."""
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
            attrs = template.array_attrs.get((gname, name), {})
            _create_virtual(
                parent,
                name,
                var,
                first + len(members),
                {k: v for k, v in attrs.items() if k != "_FillValue"},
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
                _set_ref(store, f"{array_path}/c/{coords}", ref)
    # Copied arrays (strings, compact datasets, loaded coordinates).
    for (gname, name), (values, dims, attrs) in template.inline.items():
        array_path = "/".join(p for p in (path, gname, name) if p)
        stacked = np.stack([m.granule.inline[(gname, name)][0] for m in members])
        _put(root, array_path, stacked, first, dims, attrs)
    # Per-granule index and attributes.
    _put(root, f"{path}/granule_start_time", _times([m.start for m in members]), first)
    _put(root, f"{path}/granule_end_time", _times([m.end for m in members]), first)
    _put(root, f"{path}/{KEY_ARRAY}", _text([m.key for m in members], TEXT_WIDTH), first)
    _put(root, f"{path}/granule_source_url", _text([m.url for m in members], TEXT_WIDTH), first)
    for field in sorted({k for m in members for k in m.meta}):
        values = [m.meta[field] for m in members]
        column = (
            np.asarray(values, dtype="int64")
            if all(isinstance(v, int) for v in values)
            else _text([str(v) for v in values], TEXT_WIDTH)
        )
        _put(root, f"{path}/granule_{field}", column, first)
    for label, texts in (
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
    ):
        longest = max(len(t) for t in texts)
        if longest > MAX_ATTRS_CHARS:
            raise Unreferenceable(f"{path}: {label} of {longest} characters exceeds the cap")
        width = group[label].dtype.itemsize // 4 if label in group else _json_width(longest)
        _put(root, f"{path}/{label}", _text(texts, width), first)


def _times(stamps: Sequence[pd.Timestamp]) -> np.ndarray:
    return np.array([pd.Timestamp(s).to_datetime64() for s in stamps], dtype="datetime64[ns]")


def _set_ref(store, key: str, ref: dict[str, Any]) -> None:
    store.set_virtual_ref(key, ref["path"], offset=ref["offset"], length=ref["length"])


def sample_granules(root, per_month: int) -> list[tuple[str, int]]:
    """``(class path, granule index)`` pairs spread over the store, ``per_month`` a month."""
    picks: list[tuple[str, int]] = []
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

    For each sampled granule: every dataset of the file (values, shape, dtype, attributes),
    every group's attributes and the file's root attributes must equal what is stored.

    Returns:
        ``{"sampled": n, "mismatches": [...], "months": n}``.
    """
    import h5py

    picks = sample_granules(root, per_month)
    mismatches: list[str] = []
    for path, index in picks:
        klass = root[path]
        key = str(klass[KEY_ARRAY][index])
        label = f"{path}[{index}]"
        with h5py.File(io.BytesIO(fetch(key)), "r") as handle:
            file_attrs = json.loads(str(klass["granule_file_attrs"][index]))
            if not _same(file_attrs, attrs_of(handle)):
                mismatches.append(f"{label}: file attrs")
            stored_groups = json.loads(str(klass["granule_group_attrs"][index]))
            found: list[tuple[str, Any]] = []
            handle.visititems(lambda n, o, found=found: found.append((n, o)))
            for name, obj in found:
                if isinstance(obj, h5py.Group):
                    want = attrs_of(obj)
                    have = stored_groups.get(name, {})
                    if not all(k in have and _same(have[k], v) for k, v in want.items()):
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
                want_attrs = {k: v for k, v in attrs_of(obj).items() if k != "_FillValue"}
                have_attrs = array.attrs.asdict()
                attrs_ok = all(
                    k in have_attrs and _same(have_attrs[k], v) for k, v in want_attrs.items()
                )
                if not (ok and stored.shape == direct.shape and attrs_ok):
                    mismatches.append(f"{label}: {name}")
    return {
        "sampled": len(picks),
        "mismatches": mismatches,
        "months": len({p.rsplit("/", 2)[0] for p, _ in picks}),
    }


def _same(stored: Any, direct: Any) -> bool:
    """Equality of two attribute values, NaN equal to NaN."""
    if isinstance(direct, list) and isinstance(stored, list) and len(direct) == len(stored):
        return all(_same(a, b) for a, b in zip(stored, direct, strict=True))
    if isinstance(direct, float) and isinstance(stored, float | int):
        return bool(stored == direct or (np.isnan(stored) and np.isnan(direct)))
    return stored == direct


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
    "sample_granules",
    "stage_day",
    "verify",
]

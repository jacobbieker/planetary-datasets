r"""Sentinel-5P TROPOMI L2 aerosol layer height and aerosol index as chunk references.

The granules of ``s3://meeo-s5p`` (anonymous, eu-central-1) are not copied. Each file's HDF5
chunks are referenced in place (VirtualiZarr), one Icechunk group per file, because the files
cannot share an array: the scanline count differs per file (about 3700 to 4200) and the HDF5
chunk shape follows it (``scanline / 2``), and a Zarr array has one chunk shape.

Layout, one store per stream, product and collection
(``bkr/polar/tropomi_<stream>_<product>_c<collection>_virtual.icechunk``)::

    /<year>/<month>/<orbit>/<every group of the file, same paths>

The year and month are those of the granule start. Every group and subgroup of the file is
written (about 290: ``PRODUCT`` and its ``SUPPORT_DATA`` groups, ``METADATA/QA_STATISTICS``,
``ALGORITHM_SETTINGS``, ``GRANULE_DESCRIPTION``, ``ISO_METADATA``, ``EOP_METADATA``,
``ESA_METADATA`` ...), each with all of its attributes. Numeric arrays are chunk references;
string arrays (``time_utc``, ``state_vector_length``) are inlined as fixed-width Unicode arrays
(a vlen string cannot be referenced), and so is a compact-layout dataset (its bytes sit in the
object header, where the parser would silently read zeros). The file's root attributes are the
node attribute ``file_attrs``; the node's own attributes are the granule's ledger fields
(``start_time``, ``end_time``, ``source_key``, ``source_url``, ``orbit`` (an int), ``collection``,
``processor``, ``created``, ``size_bytes``). The only attributes not copied are the HDF5 object-
reference attributes ``DIMENSION_LIST`` and ``REFERENCE_LIST``, which Zarr carries as
``dimension_names``.
Datasets at the file root are written at the granule node root, with their attributes. A file
holding anything that can be neither referenced nor inlined (a compound or reference dataset,
an array over the inline cap) is refused with :class:`Unreferenceable`, never partly written.

When two files of one collection share an orbit (a reprocessing), the later-created one is
written as ``<orbit>_<created>``. The group path is a function of the file name, so the href
index (:mod:`planetary_datasets.providers.polar.tropomi`) stays the ledger and time lookup and
gets no extra column: :func:`group_path` rebuilds the path from an index row.

The stores only grow: a file already written is skipped (by ``source_key``). Each commit is one
day; a commit that loses a race with another writer raises and leaves the day pending, and a
rerun writes it.

Memory: a worker holds the whole file (about 80 MB) plus the in-memory copy the parser reads
(another 80 MB) while it parses, then drops both and keeps only the references (a few MB);
``workers`` (at most :data:`MAX_WORKERS`) bounds the concurrent files, so the peak is about
``workers * 200 MB`` plus the references of one day until its commit.

    python -m planetary_datasets.providers.virtualized.tropomi_refs --stream OFFL \
        --product AER_LH --collection 03 --start 2020-01-01 --end 2020-01-31
"""

from __future__ import annotations

import argparse
import dataclasses
import io
import json
import re
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.store import add_revision
from planetary_datasets.providers.polar.tropomi import _NAME, BUCKET, LICENSE, list_day

REGION = "eu-central-1"
PRODUCTS = ("AER_LH", "AER_AI")
MAX_WORKERS = 8
USER_AGENT = "planetary-datasets/tropomi-refs"
#: HDF5 object-reference attributes: Zarr carries them as ``dimension_names``.
STRUCTURAL = ("DIMENSION_LIST", "REFERENCE_LIST")
#: Largest array copied into the store instead of referenced (strings and compact datasets).
MAX_INLINE_BYTES = 8_000_000
#: NAME attribute of a netCDF4 dimension that has no variable (a placeholder, holds no data).
MARKER = "This is a netCDF dimension but not a netCDF variable"
Fetch = Callable[[str], bytes]


class Unreferenceable(RuntimeError):
    """A file holds something that can be neither referenced nor inlined."""


@dataclasses.dataclass
class Granule:
    """One parsed file: references, inlined strings and every group's attributes.

    Attributes:
        refs: Chunk references by group path, for the groups that hold datasets.
        inline: ``(group, name) -> (values, dimension names, attributes)`` of datasets copied in.
        group_attrs: Attributes of every group by path (``""`` is the file's root).
        array_attrs: ``(group, name) -> attributes`` of every dataset.
    """

    refs: dict[str, xr.Dataset]
    inline: dict[tuple[str, str], tuple[np.ndarray, list[str], dict[str, Any]]]
    group_attrs: dict[str, dict[str, Any]]
    array_attrs: dict[tuple[str, str], dict[str, Any]]


def store_prefix(stream: str, product: str, collection: str) -> str:
    """Store prefix of one stream, product and collection."""
    name = f"{stream.lower()}_{product.strip('_').lower()}_c{collection}"
    return f"bkr/polar/tropomi_{name}_virtual.icechunk"


def source_url(key: str) -> str:
    """The ``s3://`` URL of an object key (``meeo-s5p/<stream>/...``)."""
    return f"s3://{key}"


def group_path(start: pd.Timestamp, orbit: int, created: str | None = None) -> str:
    """``<year>/<month>/<orbit>`` of a granule, suffixed ``_<created>`` for a later version."""
    name = f"{int(orbit):05d}" if created is None else f"{int(orbit):05d}_{created}"
    return f"{start:%Y}/{start:%m}/{name}"


def fetch_s3(key: str) -> bytes:
    """The whole object ``key`` from the anonymous bucket.

    One request: far faster than the several dependent range reads the HDF parser makes.
    """
    import obstore

    store = obstore.store.S3Store(
        BUCKET,
        region=REGION,
        skip_signature=True,
        client_options={"timeout": "120s", "user_agent": USER_AGENT},
    )
    return bytes(store.get(key.split("/", 1)[1]).bytes())


def attr_value(value: Any) -> Any:
    """An HDF5 attribute as a JSON value: text decoded, arrays as lists, Empty as null."""
    import h5py

    if isinstance(value, h5py.Empty):
        return None
    if isinstance(value, bytes | np.bytes_):
        return bytes(value).decode("utf-8")
    if isinstance(value, np.ndarray):
        if value.dtype.kind in "SO":
            return [attr_value(v) for v in value.tolist()]
        return value.tolist()
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, str | int | float | bool):
        return value
    raise Unreferenceable(f"attribute of type {type(value).__name__} cannot be stored")


def attrs_of(obj) -> dict[str, Any]:
    """Every attribute of an h5py object except the object-reference ones."""
    return {k: attr_value(v) for k, v in obj.attrs.items() if k not in STRUCTURAL}


def _is_compact(dataset) -> bool:
    """True for compact layout, whose bytes sit in the object header and cannot be referenced."""
    import h5py

    return dataset.id.get_create_plist().get_layout() == h5py.h5d.COMPACT


def _is_string(dataset) -> bool:
    import h5py

    return h5py.check_string_dtype(dataset.dtype) is not None


def _dimension_names(dataset, group: str, name: str) -> list[str]:
    """Zarr dimension names of a dataset: its attached scales' paths, or its own if a scale."""
    if dataset.attrs.get("CLASS") == b"DIMENSION_SCALE":
        return [f"{group}/{name}".lstrip("/")]
    names = []
    for axis in range(dataset.ndim):
        scales = dataset.dims[axis]
        if not len(scales):
            raise Unreferenceable(f"{group}/{name}: axis {axis} has no dimension scale")
        names.append(scales[0].name.lstrip("/"))
    return names


def _cap(group: str, name: str, nbytes: int) -> None:
    """Refuse an array too large to copy into the store."""
    if nbytes > MAX_INLINE_BYTES:
        raise Unreferenceable(f"{group}/{name}: {nbytes} bytes to inline exceeds the cap")


def _parse(handle, url: str, registry) -> Granule:
    """References, inlined arrays and attributes of an open file."""
    import h5py
    import virtualizarr as vz
    from virtualizarr.parsers import HDFParser

    groups: dict[str, Any] = {"": handle}
    datasets: dict[str, list[str]] = {}

    def walk(name, obj):
        if isinstance(obj, h5py.Group):
            groups[name] = obj
        else:
            datasets.setdefault(name.rsplit("/", 1)[0] if "/" in name else "", []).append(
                name.rsplit("/", 1)[-1]
            )

    handle.visititems(walk)
    out = Granule({}, {}, {}, {})
    for name, group in groups.items():
        out.group_attrs[name] = attrs_of(group)
    for group, names in datasets.items():
        inline = [
            n
            for n in names
            if _is_string(handle[f"{group}/{n}"]) or _is_compact(handle[f"{group}/{n}"])
        ]
        for n in names:
            dataset = handle[f"{group}/{n}"]
            if str(attr_value(dataset.attrs.get("NAME", ""))).startswith(MARKER):
                continue
            out.array_attrs[(group, n)] = attrs_of(dataset)
            attrs = out.array_attrs[(group, n)]
            if n in inline and _is_string(dataset):
                text = dataset.asstr()[...]
                width = max([len(v) for v in text.ravel()] + [1])
                values = np.asarray(text, dtype=f"<U{width}")
                _cap(group, n, values.nbytes)
                attrs = {k: v for k, v in attrs.items() if k != "_FillValue"}
                out.inline[(group, n)] = (values, _dimension_names(dataset, group, n), attrs)
            elif n in inline:
                _cap(group, n, dataset.size * dataset.dtype.itemsize)
                out.inline[(group, n)] = (
                    dataset[...],
                    _dimension_names(dataset, group, n),
                    attrs,
                )
            elif dataset.dtype.kind == "O" or dataset.dtype.names:
                raise Unreferenceable(f"{group}/{n}: dtype {dataset.dtype} is not supported")
        vds = vz.open_virtual_dataset(
            url, registry=registry, parser=HDFParser(group=group or None, drop_variables=inline)
        )
        markers = {
            n: {
                "size": int(handle[f"{group}/{n}"].shape[0]),
                "attrs": attrs_of(handle[f"{group}/{n}"]),
            }
            for n in names
            if str(attr_value(handle[f"{group}/{n}"].attrs.get("NAME", ""))).startswith(MARKER)
        }
        if markers:
            out.group_attrs[group]["netcdf_dimensions_without_variable"] = markers
        missing = set(names) - set(inline) - set(vds.variables) - set(markers)
        if missing:
            raise Unreferenceable(f"{group}: not referenced: {sorted(missing)}")
        out.refs[group] = vds
    return out


def granule_groups(url: str, data: bytes) -> Granule:
    """Chunk references, inlined strings and attributes of every group of one file.

    Args:
        url: Where the chunks will be read from (the references point here).
        data: The whole file, parsed in memory.

    Raises:
        Unreferenceable: A dataset is neither referenced nor inlined.
    """
    import h5py
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import MemoryStore

    match = re.match(r"^([a-z0-9]+://[^/]*)/?(.*)$", url)
    if match is None:
        raise ValueError(f"not a URL: {url}")
    prefix, path = match.groups()
    memory = MemoryStore()
    memory.put(path, data)
    registry = ObjectStoreRegistry({prefix: memory})
    handle = h5py.File(io.BytesIO(data), "r")
    try:
        return _parse(handle, url, registry)
    finally:
        handle.close()


def _at(*parts: str) -> str:
    """The ``/``-joined path of the non-empty parts."""
    return "/".join(p for p in parts if p)


def _group(root, path: str):
    """The group at ``path``, created (with its parents) when absent."""
    try:
        return root[path]
    except KeyError:
        return root.create_group(path)


def write_granule(session, path: str, granule: Granule) -> None:
    """Write one parsed file under ``path``: references, strings, and every group's attributes."""
    import zarr

    # Parents first: a group written after its child's implicit parent exists would collide.
    for group, vds in sorted(
        granule.refs.items(), key=lambda kv: kv[0].count("/") if kv[0] else -1
    ):
        vds.vz.to_icechunk(session.store, group=_at(path, group))
    root = zarr.open_group(session.store, mode="a")
    for group, attrs in granule.group_attrs.items():
        if group:
            _group(root, _at(path, group)).attrs.update(attrs)
    for (group, name), (values, dims, attrs) in granule.inline.items():
        array = root[_at(path, group)].create_array(
            name,
            shape=values.shape,
            dtype=values.dtype,
            chunks=values.shape,
            dimension_names=dims,
            attributes=attrs,
        )
        array[...] = values
    for (group, name), attrs in granule.array_attrs.items():
        # What the parser did not carry (class, ids, ...); values it did are equal.
        if (group, name) not in granule.inline:
            extra = {k: v for k, v in attrs.items() if k != "_FillValue"}
            root[_at(path, group, name)].attrs.update(extra)


def stored_groups(repo, depth: int = 3) -> set[str]:
    """Paths of the granule groups (``depth`` levels below the root) in the store."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except zarr.errors.GroupNotFoundError:
        return set()

    def walk(group, prefix: str, level: int):
        for name, child in group.groups():
            path = f"{prefix}{name}"
            if level == 1:
                yield path
            else:
                yield from walk(child, f"{path}/", level - 1)

    return set(walk(root, "", depth))


def _paths(rows: list[dict[str, Any]], taken: set[str]) -> list[str]:
    """A unique group path per row; the later-created of two sharing an orbit gets a suffix."""
    out, seen = [], set(taken)
    for row in rows:
        path = group_path(row["start"], row["orbit"])
        if path in seen:
            path = group_path(row["start"], row["orbit"], row["created"])
        seen.add(path)
        out.append(path)
    return out


def append_day(
    repo,
    stream: str,
    product: str,
    collection: str,
    day: pd.Timestamp,
    *,
    fetch: Fetch = fetch_s3,
    url_for: Callable[[str], str] = source_url,
    entries: Iterable[dict] | None = None,
    workers: int = 4,
    fs=None,
) -> int:
    """Write the day's granules of one collection that the store lacks, as one commit.

    A commit that conflicts with another writer raises (``icechunk.ConflictError``) and the
    day stays pending: nothing of it is committed, so a rerun writes it.

    Returns:
        Granule groups written.
    """
    import zarr

    day = pd.Timestamp(day).normalize()
    entries = list_day(stream, product, day, fs) if entries is None else list(entries)
    rows = []
    for entry in entries:
        found = _NAME.search(entry["name"])
        if found and found["collection"] == collection:
            rows.append(
                {
                    **found.groupdict(),
                    "key": entry["name"],
                    "size": int(entry["size"]),
                    "start": pd.Timestamp(found["start"]),
                }
            )
    rows.sort(key=lambda r: (r["start"], r["created"], r["key"]))
    if not rows:
        logger.info(f"tropomi refs {stream} {product} c{collection} {day:%Y-%m-%d}: no granules")
        return 0
    taken = stored_groups(repo)
    paths = _paths(rows, taken)
    # A stored path holds the file it was written for: skip by source key, not by path.
    done_keys = set()
    if taken:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
        candidates = {group_path(r["start"], r["orbit"]) for r in rows} | {
            group_path(r["start"], r["orbit"], r["created"]) for r in rows
        }
        done_keys = {root[p].attrs.get("source_key") for p in candidates if p in taken}
    todo = [(r, p) for r, p in zip(rows, paths, strict=True) if r["key"] not in done_keys]
    if not todo:
        return 0

    def load(item):
        row, _ = item
        data = fetch(row["key"])
        return granule_groups(url_for(row["key"]), data)

    with ThreadPoolExecutor(max(1, min(workers, MAX_WORKERS))) as pool:
        parsed = list(pool.map(load, todo))
    session = repo.writable_session("main")
    first = not taken
    for (row, path), granule in zip(todo, parsed, strict=True):
        write_granule(session, path, granule)
        node = zarr.open_group(session.store, mode="a")[path]
        node.attrs.update(
            {
                "file_attrs": granule.group_attrs[""],
                "source_key": row["key"],
                "source_url": url_for(row["key"]),
                "start_time": f"{pd.Timestamp(row['start']):%Y-%m-%dT%H:%M:%S}",
                "end_time": f"{pd.Timestamp(row['stop']):%Y-%m-%dT%H:%M:%S}",
                "orbit": int(row["orbit"]),
                "collection": row["collection"],
                "processor": row["processor"],
                "created": row["created"],
                "size_bytes": row["size"],
            }
        )
    if first:
        root = zarr.open_group(session.store, mode="a")
        root.attrs.update(
            {
                "title": f"Sentinel-5P TROPOMI L2 {product} {stream} collection {collection}"
                " chunk references",
                "source": f"s3://{BUCKET}/{stream}/L2__{product}/ (anonymous, {REGION})",
                "license": LICENSE,
                "layout": "one node per file: <year>/<month>/<orbit>/<every group of the file>",
                "not_copied_attributes": json.dumps(list(STRUCTURAL)),
                "note": "References only, no data copied; the href index "
                "(bkr/polar/tropomi_*_index.icechunk) is the ledger.",
            }
        )
        add_revision(root, "created", repo.lookup_branch("main"))
    session.commit(
        f"tropomi refs {stream} {product} c{collection} {day:%Y-%m-%d}: {len(todo)} granules"
    )
    return len(todo)


def _same(stored: Any, direct: Any) -> bool:
    """Equality of two attribute values, NaN equal to NaN."""
    if isinstance(direct, list) and isinstance(stored, list) and len(direct) == len(stored):
        return all(_same(a, b) for a, b in zip(stored, direct, strict=True))
    if isinstance(direct, float) and isinstance(stored, float | int):
        return bool(stored == direct or (np.isnan(stored) and np.isnan(direct)))
    return stored == direct


def _contains(stored: dict[str, Any], direct: dict[str, Any]) -> bool:
    """True when every attribute of ``direct`` is in ``stored`` with an equal value."""
    return all(k in stored and _same(stored[k], v) for k, v in direct.items())


def verify(
    repo, per_month: int = 2, *, fetch: Fetch = fetch_s3, depth: int = 3
) -> dict[str, Any]:
    """Compare sampled granules per month with a direct read of the source files.

    For each sampled granule every group of the file must exist with equal attributes, and
    every dataset (coordinates included, strings too) must have equal values, shape, dtype
    and attributes, NaN included.

    Returns:
        ``{"sampled": n, "mismatches": [...], "months": n}``.
    """
    import h5py
    import zarr

    session = repo.readonly_session("main")
    root = zarr.open_group(session.store, mode="r")
    months: dict[str, list[str]] = {}
    for path in sorted(stored_groups(repo, depth)):
        months.setdefault("/".join(path.split("/")[:2]), []).append(path)
    sampled, mismatches = 0, []
    for paths in months.values():
        picks = sorted({paths[i] for i in np.linspace(0, len(paths) - 1, per_month).astype(int)})
        for path in picks:
            key = root[path].attrs["source_key"]
            with h5py.File(io.BytesIO(fetch(key)), "r") as handle:
                found: list[tuple[str, Any]] = [("", handle)]

                def collect(name, obj, found=found):
                    found.append((name, obj))

                handle.visititems(collect)
                if not _same(root[path].attrs["file_attrs"], attrs_of(handle)):
                    mismatches.append(f"{path}: file_attrs")
                for name, obj in found:
                    full = f"{path}/{name}" if name else path
                    if isinstance(obj, h5py.Group):
                        if name and (
                            name not in root[path]
                            or not _contains(root[full].attrs.asdict(), attrs_of(obj))
                        ):
                            mismatches.append(f"{full}: group")
                        continue
                    if str(attr_value(obj.attrs.get("NAME", ""))).startswith(MARKER):
                        if (
                            name.rsplit("/", 1)[-1]
                            not in root[full.rsplit("/", 1)[0]].attrs[
                                "netcdf_dimensions_without_variable"
                            ]
                        ):
                            mismatches.append(f"{full}: dimension marker")
                        continue
                    array = root[full]
                    direct = obj.asstr()[...] if _is_string(obj) else obj[...]
                    stored = array[...]
                    wanted = {k: v for k, v in attrs_of(obj).items() if k != "_FillValue"}
                    kinds = (
                        stored.dtype.kind == "U"
                        if _is_string(obj)
                        else stored.dtype.newbyteorder("=") == direct.dtype.newbyteorder("=")
                    )
                    same_values = (
                        np.array_equal(stored, np.asarray(direct, dtype=stored.dtype))
                        if _is_string(obj)
                        else np.array_equal(stored, direct, equal_nan=stored.dtype.kind == "f")
                    )
                    attrs_ok = _contains(array.attrs.asdict(), wanted)
                    if not (kinds and stored.shape == direct.shape and same_values and attrs_ok):
                        mismatches.append(full)
            sampled += 1
    return {"sampled": sampled, "mismatches": mismatches, "months": len(months)}


def open_repo(stream: str, product: str, collection: str, create: bool = True):
    """The store of a stream, product and collection, with the bucket as a virtual container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        store_prefix(stream, product, collection),
        virtual_buckets=f"s3://{BUCKET}",
        source_region=REGION,
        create=create,
    )


def main(argv: Sequence[str] | None = None) -> None:
    """Write the references of every day from ``--start`` to ``--end``, oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--stream", choices=("NRTI", "OFFL", "RPRO"), required=True)
    parser.add_argument("--product", choices=PRODUCTS, required=True)
    parser.add_argument("--collection", required=True)
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--verify", type=int, metavar="PER_MONTH", help="read back and stop")
    args = parser.parse_args(argv)
    repo = open_repo(args.stream, args.product, args.collection, create=args.verify is None)
    if args.verify is not None:
        result = verify(repo, args.verify)
        logger.info(f"tropomi refs verify: {result}")
        raise SystemExit(1 if result["mismatches"] else 0)
    failed = []
    for day in pd.date_range(args.start, args.end, freq="D"):
        try:
            added = append_day(
                repo, args.stream, args.product, args.collection, day, workers=args.workers
            )
        except Exception as exc:  # noqa: BLE001 - one failed day must not abort the range
            logger.error(f"tropomi refs {day:%Y-%m-%d} failed: {exc}")
            failed.append(day)
            continue
        logger.info(f"tropomi refs {args.stream} {args.product} {day:%Y-%m-%d}: {added}")
    if failed:
        raise SystemExit(f"{len(failed)} day(s) failed: {[f'{d:%Y-%m-%d}' for d in failed]}")


if __name__ == "__main__":
    main()

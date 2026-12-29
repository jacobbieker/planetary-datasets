r"""Sentinel-5P TROPOMI L2 aerosol layer height and aerosol index as chunk references.

The granules of ``s3://meeo-s5p`` (anonymous, eu-central-1) are not copied. Each file's HDF5
chunks are referenced in place (VirtualiZarr). A Zarr array has one chunk shape and the HDF5
chunk shape follows the scanline count of each file (3200 to 4200), so granules are stacked by
shape class (:mod:`planetary_datasets.providers.virtualized.stacked_refs`, ``"global"`` scope):
every class is one group at the store root whose arrays carry a leading ``granule`` dimension
for all days, sorted by time. Distinct classes are few (a dozen in a month, tens over years;
the rare ones are truncated files), so the node count and the commit cost do not grow with the
number of days.

Layout, one store per stream, product and collection
(``bkr/polar/tropomi_<stream>_<product>_c<collection>_stacked.icechunk``)::

    /<class>/<every group of the file, same paths>   (granule, ...)
    /<class>/granule_*                               (granule,)
    /<class>_late<n>/...                             (a file earlier than the class's last)
    /granule_index/<year>/<month>/{key,class_group,position,start,end,listing_day}

``granule_index`` finds a granule across classes and is the resume ledger. Every group and
subgroup of the file is written (about 290: ``PRODUCT`` and its ``SUPPORT_DATA`` groups,
``METADATA/QA_STATISTICS``, ``ALGORITHM_SETTINGS``, ``GRANULE_DESCRIPTION``, ``ISO_METADATA``,
``EOP_METADATA``,
``ESA_METADATA`` ...). Numeric arrays are chunk references; string arrays (``time_utc``,
``state_vector_length``) are inlined as fixed-width Unicode arrays (a vlen string cannot be
referenced), and so are compact-layout datasets (their bytes sit in the object header, where
the parser would silently read zeros) and loaded index coordinates. ``granule_start_time``,
``granule_end_time``, ``granule_source_key``, ``granule_source_url``, ``granule_orbit``,
``granule_collection``, ``granule_processor``, ``granule_created`` and ``granule_size_bytes``
are the ledger fields; ``granule_file_attrs`` (the file's root attributes) and
``granule_group_attrs`` (every group's attributes) and ``granule_array_attrs`` (per-file
histogram statistics kept as array attributes) are JSON. The only attributes not copied are
the HDF5 object-reference attributes ``DIMENSION_LIST`` and ``REFERENCE_LIST``, which Zarr
carries as ``dimension_names``. Datasets at the file root are written at the class root. A file
holding anything that can be neither referenced nor inlined (a compound or reference dataset,
an array over the inline cap) is refused with :class:`Unreferenceable`, never partly written.

The href index (:mod:`planetary_datasets.providers.polar.tropomi`) stays the ledger and time
lookup. The stores only grow: a file already written is skipped (by ``granule_source_key``).
A commit is a batch of days (``--batch-days``, default 7); a commit that loses a race with
another writer raises and leaves the batch pending, and a rerun writes it.

Memory: a worker holds the whole file (about 80 MB) plus the in-memory copy the parser reads
(another 80 MB) while it parses, then drops both and keeps only the references (a few MB);
``workers`` (at most :data:`MAX_WORKERS`) bounds the concurrent files, so the peak is about
``workers * 200 MB`` plus the references of the batch until its commit.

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
    """Store prefix of one stream, product and collection (store-wide shape classes)."""
    name = f"{stream.lower()}_{product.strip('_').lower()}_c{collection}"
    return f"bkr/polar/tropomi_{name}_stacked.icechunk"


def source_url(key: str) -> str:
    """The ``s3://`` URL of an object key (``meeo-s5p/<stream>/...``)."""
    return f"s3://{key}"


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
    """Every attribute of an h5py object except the object-reference ones.

    A one-element ``_FillValue`` array (how netCDF4 writes it) is stored as the scalar, which
    is what readers (xarray) decode as the fill value.
    """
    out = {k: attr_value(v) for k, v in obj.attrs.items() if k not in STRUCTURAL}
    fill = out.get("_FillValue")
    if isinstance(fill, list) and len(fill) == 1:
        out["_FillValue"] = fill[0]
    return out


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
    from virtualizarr.manifests import ManifestArray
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
        for n in names:
            if handle[f"{group}/{n}"].shape is None:
                raise Unreferenceable(
                    f"{group}/{n}: an empty (null dataspace) dataset cannot be stored"
                )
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
        # Index coordinates come back loaded, not as references: keep them as raw inlined arrays.
        loaded = [n for n, var in vds.variables.items() if not isinstance(var.data, ManifestArray)]
        for n in (n for n in loaded if n not in markers):
            dataset = handle[f"{group}/{n}"]
            _cap(group, n, dataset.size * dataset.dtype.itemsize)
            out.inline[(group, n)] = (
                dataset[...],
                [str(d) for d in vds.variables[n].dims],
                out.array_attrs[(group, n)],
            )
        out.refs[group] = vds.drop_vars(loaded)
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


def _rows(entries: Iterable[dict], collection: str) -> list[dict[str, Any]]:
    """Granules of ``collection`` among listing entries, oldest first."""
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
                    "modified": entry.get("LastModified"),
                }
            )
    rows.sort(key=lambda r: (r["start"], r["created"], r["key"]))
    return rows


def append_days(
    repo,
    stream: str,
    product: str,
    collection: str,
    days: Sequence[pd.Timestamp],
    *,
    fetch: Fetch = fetch_s3,
    url_for: Callable[[str], str] = source_url,
    entries: Callable[[pd.Timestamp], Iterable[dict]] | None = None,
    workers: int = 4,
    fs=None,
) -> int:
    """Write the granules of ``days`` that the store lacks, as one commit.

    A commit that conflicts with another writer raises (``icechunk.ConflictError``) and the
    batch stays pending: nothing of it is committed, so a rerun writes it.

    Returns:
        Granules written.
    """
    import zarr

    from planetary_datasets.providers.virtualized import stacked_refs

    days = [pd.Timestamp(d).normalize() for d in days]
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    first = "title" not in root.attrs
    written = 0
    for day in days:
        listing = list_day(stream, product, day, fs) if entries is None else entries(day)
        rows = _rows(listing, collection)
        known = stacked_refs.day_keys(root, day, "global")
        todo = [r for r in rows if r["key"] not in known]
        if not todo:
            continue

        def load(row):
            return stacked_refs.Item(
                key=row["key"],
                url=url_for(row["key"]),
                start=row["start"],
                end=pd.Timestamp(row["stop"]),
                meta={
                    "orbit": int(row["orbit"]),
                    "collection": row["collection"],
                    "processor": row["processor"],
                    "created": row["created"],
                    "size_bytes": row["size"],
                },
                granule=granule_groups(url_for(row["key"]), fetch(row["key"])),
                checksum=stacked_refs.utc(row["modified"]),
            )

        with ThreadPoolExecutor(max(1, min(workers, MAX_WORKERS))) as pool:
            items = list(pool.map(load, todo))
        written += stacked_refs.stage_day(root, day, items, scope="global")
        logger.info(f"tropomi refs {stream} {product} c{collection} {day:%Y-%m-%d}: {len(items)}")
    if not written:
        return 0
    if first:
        root.attrs.update(
            {
                "title": f"Sentinel-5P TROPOMI L2 {product} {stream} collection {collection}"
                " chunk references",
                "source": f"s3://{BUCKET}/{stream}/L2__{product}/ (anonymous, {REGION})",
                "license": LICENSE,
                "layout": "<year>/<month>/<day>/<shape class>/<every group of the file>, "
                "arrays stacked on a leading granule dimension",
                "not_copied_attributes": json.dumps(list(STRUCTURAL)),
                "note": "References only, no data copied; the href index "
                "(bkr/polar/tropomi_*_index.icechunk) is the ledger.",
            }
        )
        add_revision(root, "created", repo.lookup_branch("main"))
    session.commit(
        f"tropomi refs {stream} {product} c{collection} {days[0]:%Y-%m-%d}.."
        f"{days[-1]:%Y-%m-%d}: {written} granules"
    )
    return written


def verify(repo, per_month: int = 2, *, fetch: Fetch = fetch_s3) -> dict[str, Any]:
    """Compare sampled granules per month with a direct read of the source files.

    Returns:
        ``{"sampled": n, "mismatches": [...], "months": n}``.
    """
    import zarr

    from planetary_datasets.providers.virtualized import stacked_refs

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    return stacked_refs.verify(root, per_month, fetch)


def open_repo(stream: str, product: str, collection: str, create: bool = True):
    """The store of a stream, product and collection, with the bucket as a virtual container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        store_prefix(stream, product, collection),
        virtual_buckets=f"s3://{BUCKET}",
        source_region=REGION,
        create=create,
        split_dim="granule",
        split_size=64,
    )


def main(argv: Sequence[str] | None = None) -> None:
    """Write the references of every day from ``--start`` to ``--end``, oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--stream", choices=("NRTI", "OFFL", "RPRO"), required=True)
    parser.add_argument("--product", choices=PRODUCTS, required=True)
    parser.add_argument("--collection", required=True)
    parser.add_argument("--start", help="first day (required unless --verify)")
    parser.add_argument("--end", help="last day (default: yesterday, UTC)")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--batch-days", type=int, default=7, help="days per commit")
    parser.add_argument("--verify", type=int, metavar="PER_MONTH", help="read back and stop")
    args = parser.parse_args(argv)
    repo = open_repo(args.stream, args.product, args.collection, create=args.verify is None)
    if args.verify is not None:
        result = verify(repo, args.verify)
        logger.info(f"tropomi refs verify: {result}")
        raise SystemExit(1 if result["mismatches"] else 0)
    if not args.start:
        parser.error("--start is required")
    failed = []
    from planetary_datasets.providers.virtualized import stacked_refs

    yesterday = pd.Timestamp.now("UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    end = pd.Timestamp(args.end) if args.end else yesterday
    for batch in stacked_refs.batches(pd.date_range(args.start, end, freq="D"), args.batch_days):
        try:
            added = stacked_refs.retry(
                lambda batch=batch: append_days(
                    repo, args.stream, args.product, args.collection, batch, workers=args.workers
                )
            )
        except Exception as exc:  # noqa: BLE001 - one failed batch must not abort the range
            logger.error(
                f"tropomi refs {batch[0]:%Y-%m-%d}.. failed: "
                f"{type(exc).__name__}: {stacked_refs.redact(exc)}"
            )
            failed.extend(batch)
            continue
        logger.info(f"tropomi refs {args.stream} {args.product} {batch[0]:%Y-%m-%d}: {added}")
    if failed:
        raise SystemExit(f"{len(failed)} day(s) failed: {[f'{d:%Y-%m-%d}' for d in failed]}")


if __name__ == "__main__":
    main()

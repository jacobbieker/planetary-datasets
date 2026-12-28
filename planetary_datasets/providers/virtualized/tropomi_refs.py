r"""Sentinel-5P TROPOMI L2 aerosol layer height and aerosol index as chunk references.

The granules of ``s3://meeo-s5p`` (anonymous, eu-central-1) are not copied. Each file's HDF5
chunks are referenced in place (VirtualiZarr), one Icechunk group per file, because the files
cannot share an array: the scanline count differs per file (about 3700 to 4200) and the HDF5
chunk shape follows it (``scanline / 2``), and a Zarr array has one chunk shape.

Layout, one store per stream, product and collection
(``bkr/polar/tropomi_<stream>_<product>_c<collection>_virtual.icechunk``)::

    /<year>/<month>/<orbit>/PRODUCT                                   (variables of the file)
    /<year>/<month>/<orbit>/PRODUCT/SUPPORT_DATA/{DETAILED_RESULTS,GEOLOCATIONS,INPUT_DATA}
    /<year>/<month>/<orbit>/METADATA/QA_STATISTICS

The year and month are those of the granule start. The group attributes keep the start and end
time, the source key and URL, the orbit, collection, processor version, creation time and size.
When two files of one collection share an orbit (a reprocessing), the later-created one is
written as ``<orbit>_<created>``. The group path is a function of the file name, so the href
index (:mod:`planetary_datasets.providers.polar.tropomi`) stays the ledger and time lookup and
gets no extra column: :func:`group_path` rebuilds the path from an index row.

Two string variables are left out, because Zarr cannot hold them as references:
``PRODUCT/time_utc`` (rebuild it from ``time`` and ``delta_time``) and
``PRODUCT/state_vector_length``.

The stores only grow: a file already written is skipped. Each commit is one day.

    python -m planetary_datasets.providers.virtualized.tropomi_refs --stream OFFL \
        --product AER_LH --collection 03 --start 2020-01-01 --end 2020-01-31
"""

from __future__ import annotations

import argparse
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
#: Groups of a file that are referenced.
GROUPS = (
    "PRODUCT",
    "PRODUCT/SUPPORT_DATA/DETAILED_RESULTS",
    "PRODUCT/SUPPORT_DATA/GEOLOCATIONS",
    "PRODUCT/SUPPORT_DATA/INPUT_DATA",
    "METADATA/QA_STATISTICS",
)
#: String-typed variables Zarr cannot reference, by group.
SKIPPED = {"PRODUCT": ("time_utc", "state_vector_length")}
#: Global file attributes copied to the granule group.
FILE_ATTRS = (
    "processor_version",
    "product_version",
    "algorithm_version",
    "time_coverage_start",
    "time_coverage_end",
    "orbit",
    "identifier_product_doi",
    "title",
    "id",
)
Fetch = Callable[[str], bytes]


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
        BUCKET, region=REGION, skip_signature=True, client_options={"timeout": "120s"}
    )
    return bytes(store.get(key.split("/", 1)[1]).bytes())


def granule_groups(url: str, data: bytes) -> dict[str, xr.Dataset]:
    """Chunk references of every group of one file, parsed from its bytes in memory.

    Args:
        url: Where the chunks will be read from (the references point here).
        data: The whole file.
    """
    import virtualizarr as vz
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import MemoryStore
    from virtualizarr.parsers import HDFParser

    prefix, path = re.match(r"^([a-z0-9]+://[^/]*)/?(.*)$", url).groups()  # type: ignore[union-attr]
    memory = MemoryStore()
    memory.put(path, data)
    registry = ObjectStoreRegistry({prefix: memory})
    out = {}
    for group in GROUPS:
        out[group] = vz.open_virtual_dataset(
            url,
            registry=registry,
            parser=HDFParser(group=group, drop_variables=list(SKIPPED.get(group, ()))),
        )
    return out


def file_attrs(data: bytes) -> dict[str, Any]:
    """The :data:`FILE_ATTRS` global attributes of a file, as plain strings."""
    import io

    import h5py

    with h5py.File(io.BytesIO(data), "r") as handle:
        return {
            k: (v.decode() if isinstance(v, bytes) else str(v))
            for k, v in handle.attrs.items()
            if k in FILE_ATTRS
        }


def stored_groups(repo) -> set[str]:
    """Paths (``year/month/name``) of the granule groups in the store."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except zarr.errors.GroupNotFoundError:
        return set()
    return {
        f"{year}/{month}/{name}"
        for year, yg in root.groups()
        for month, mg in yg.groups()
        for name, _ in mg.groups()
    }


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

    Returns:
        Granule groups written.
    """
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
    import zarr

    done_keys = set()
    if taken:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
        done_keys = {
            root[p].attrs.get("source_key")
            for p in {group_path(r["start"], r["orbit"]) for r in rows}
            | {group_path(r["start"], r["orbit"], r["created"]) for r in rows}
            if p in taken
        }
    todo = [(r, p) for r, p in zip(rows, paths, strict=True) if r["key"] not in done_keys]
    if not todo:
        return 0

    def load(item):
        row, _ = item
        data = fetch(row["key"])
        return granule_groups(url_for(row["key"]), data), file_attrs(data)

    with ThreadPoolExecutor(workers) as pool:
        parsed = list(pool.map(load, todo))
    session = repo.writable_session("main")
    first = not taken
    for (row, path), (groups, attrs) in zip(todo, parsed, strict=True):
        for group, vds in groups.items():
            vds.vz.to_icechunk(session.store, group=f"{path}/{group}")
        zarr_root = zarr.open_group(session.store, mode="a")
        node = zarr_root[path]
        node.attrs.update(
            {
                "source_key": row["key"],
                "source_url": url_for(row["key"]),
                "start_time": f"{pd.Timestamp(row['start']):%Y-%m-%dT%H:%M:%S}",
                "end_time": f"{pd.Timestamp(row['stop']):%Y-%m-%dT%H:%M:%S}",
                "orbit": int(row["orbit"]),
                "collection": row["collection"],
                "processor": row["processor"],
                "created": row["created"],
                "size_bytes": row["size"],
                **attrs,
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
                "layout": "one group per file: <year>/<month>/<orbit>/<netCDF group>",
                "skipped_variables": json.dumps(SKIPPED),
                "note": "References only, no data copied; the href index "
                "(bkr/polar/tropomi_*_index.icechunk) is the ledger.",
            }
        )
        add_revision(root, "created", repo.lookup_branch("main"))
    session.commit(
        f"tropomi refs {stream} {product} c{collection} {day:%Y-%m-%d}: {len(todo)} granules"
    )
    return len(todo)


def verify(
    repo,
    per_month: int = 2,
    *,
    fetch: Fetch = fetch_s3,
    variables: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Compare sampled groups per month with a direct read of the source files.

    Every variable of every group of the sampled granules is read through the references and
    from the file itself (h5py) and must be equal, NaN included.

    Returns:
        ``{"sampled": n, "mismatches": [...], "months": n}``.
    """
    import io

    import h5py
    import zarr

    session = repo.readonly_session("main")
    root = zarr.open_group(session.store, mode="r")
    months: dict[str, list[str]] = {}
    for path in sorted(stored_groups(repo)):
        months.setdefault(path.rsplit("/", 1)[0], []).append(path)
    sampled, mismatches = 0, []
    for month, paths in months.items():
        picks = sorted({paths[i] for i in np.linspace(0, len(paths) - 1, per_month).astype(int)})
        for path in picks:
            key = root[path].attrs["source_key"]
            with h5py.File(io.BytesIO(fetch(key)), "r") as handle:
                for group in GROUPS:
                    ds = xr.open_zarr(
                        session.store,
                        group=f"{path}/{group}",
                        consolidated=False,
                        mask_and_scale=False,
                        decode_times=False,
                        decode_timedelta=False,
                        chunks=None,
                    )
                    for name in ds.data_vars:
                        if variables is not None and name not in variables:
                            continue
                        stored = np.asarray(ds[name].values)
                        direct = handle[f"{group}/{name}"][...]
                        if stored.shape != direct.shape or not np.array_equal(
                            stored, direct, equal_nan=stored.dtype.kind == "f"
                        ):
                            mismatches.append(f"{path}/{group}/{name}")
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

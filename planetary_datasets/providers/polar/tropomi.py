"""Sentinel-5P TROPOMI Level-2 granules: a time index and an in-place reader.

The Copernicus Sentinel-5P Level-2 products (NO2, CO, CH4, HCHO, O3, SO2, aerosol index and
height, cloud) sit as NetCDF, about 5 minutes of orbit and 65 MB each, in the anonymous
``s3://meeo-s5p`` bucket (``<stream>/<product>/YYYY/MM/DD/``) for the near-real-time (``NRTI``),
offline (``OFFL``) and reprocessed (``RPRO``) streams. Nothing is copied, and the file names
carry everything an index needs, so building it reads no data:

* :func:`index_day` / :func:`append_day` list one day and keep one row per granule (start, stop,
  orbit, processor version, size, key) in ``bkr/polar/tropomi_<stream>_<product>_index.icechunk``.
  The streams are separate stores because OFFL and RPRO arrive days or years after NRTI for the
  same times, and a store's time axis only grows forward. A day still being filled is completed
  on later runs (:func:`~planetary_datasets.common.period_index.append_period`).
* :func:`read` opens one granule in place with ranged reads, optionally cropped to a box, with
  the group ``PRODUCT`` as published (latitude/longitude, quality value, columns).

Licence: Copernicus Sentinel data are free, full and open (Regulation (EU) No 1159/2013); credit
"Contains modified Copernicus Sentinel data [year], processed by KNMI/ESA" (the bucket is the
Sentinel-5P archive of MEEO, anonymous).

Environment: ``s3fs`` and ``h5netcdf``; no credentials.

    python -m planetary_datasets.providers.polar.tropomi --stream NRTI --product NO2___ \\
        --start 2026-12-01 --end 2026-12-27
"""

from __future__ import annotations

import argparse
import re
from collections.abc import Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.period_index import append_period, read_ledger, record_empty
from planetary_datasets.providers.imagery.sentinel3 import crop_to_box

BUCKET = "meeo-s5p"
STREAMS = ("NRTI", "OFFL", "RPRO")
#: Products of the bucket (the part of ``L2__<product>`` after the prefix).
PRODUCTS = (
    "AER_AI",
    "AER_LH",
    "CH4___",
    "CLOUD_",
    "CO____",
    "HCHO__",
    "NO2___",
    "O3____",
    "SO2___",
)
LICENSE = (
    "Copernicus Sentinel data: free, full and open access (Regulation (EU) No 1159/2013); "
    "credit 'Contains modified Copernicus Sentinel data, processed by KNMI/ESA'"
)
_NAME = re.compile(
    r"S5P_(?P<stream>\w{4})_L2__(?P<product>\w{6})_(?P<start>\d{8}T\d{6})_(?P<stop>\d{8}T\d{6})"
    r"_(?P<orbit>\d{5})_(?P<collection>\d\d)_(?P<processor>\d{6})_(?P<created>\d{8}T\d{6})\.nc$"
)


def store_prefix(stream: str, product: str) -> str:
    """Store prefix of one stream and product's index."""
    return f"bkr/polar/tropomi_{stream.lower()}_{product.strip('_').lower()}_index.icechunk"


def list_day(stream: str, product: str, day: pd.Timestamp, fs=None) -> list[dict]:
    """The day's granules as ``{key, size}`` (empty when the folder does not exist)."""
    if fs is None:
        import s3fs

        fs = s3fs.S3FileSystem(anon=True)
    folder = f"{BUCKET}/{stream}/L2__{product}/{day:%Y/%m/%d}"
    try:
        return [e for e in fs.ls(folder, detail=True) if e["name"].endswith(".nc")]
    except FileNotFoundError:
        return []


def index_day(stream: str, product: str, day: pd.Timestamp, entries=None, fs=None) -> xr.Dataset:
    """The day's granules sorted by start; a reprocessed granule of the same start keeps the newest."""
    day = pd.Timestamp(day).normalize()
    entries = list_day(stream, product, day, fs) if entries is None else entries
    newest: dict[str, dict] = {}
    for entry in entries:
        found = _NAME.search(entry["name"])
        if not found:
            continue
        row = {**found.groupdict(), "key": entry["name"], "size": entry["size"]}
        if found["start"] not in newest or row["created"] > newest[found["start"]]["created"]:
            newest[found["start"]] = row
    if not newest:
        raise ValueError(f"no TROPOMI {stream} {product} granules on {day:%Y-%m-%d}")
    rows = [newest[k] for k in sorted(newest)]

    def stamp(token: str) -> np.datetime64:
        return np.datetime64(pd.Timestamp(token).to_datetime64(), "ns")

    ds = xr.Dataset(
        {
            "end_time": ("time", np.array([stamp(r["stop"]) for r in rows])),
            "orbit": ("time", np.array([int(r["orbit"]) for r in rows], dtype="int32")),
            "processor": ("time", np.array([r["processor"] for r in rows], dtype="<U6")),
            "collection": ("time", np.array([r["collection"] for r in rows], dtype="<U2")),
            "size_mb": ("time", np.array([r["size"] / 1e6 for r in rows], dtype="float32")),
            "key": ("time", np.array([r["key"] for r in rows], dtype="<U200")),
        },
        coords={"time": np.array([stamp(r["start"]) for r in rows])},
    )
    ds.attrs = {
        "title": f"Sentinel-5P TROPOMI L2 {product.strip('_')} {stream} granule index",
        "source": f"s3://{BUCKET}/{stream}/L2__{product}/ (anonymous)",
        "license": LICENSE,
        "note": "An index only: no data copied. key is the object key in the bucket; read with "
        "planetary_datasets.providers.polar.tropomi.read.",
    }
    return ds


def append_day(repo, stream, product, day, entries=None, fs=None, now=None) -> int:
    """Append one day's index; a day still being filled is completed on later runs.

    Returns:
        Granules added.
    """
    day = pd.Timestamp(day).normalize()
    key = f"{day:%Y-%m-%d}"
    if read_ledger(repo).get(key, {}).get("complete"):
        return 0
    try:
        ds = index_day(stream, product, day, entries, fs)
    except ValueError:
        logger.info(f"tropomi {stream} {product}: no granules on {key}")
        record_empty(repo, key, day + pd.Timedelta(days=1), now=now)
        return 0
    return append_period(
        repo,
        ds,
        key,
        day + pd.Timedelta(days=1),
        "key",
        f"tropomi {stream} {product} index {key}",
        period_start=day,
        now=now,
    )


def read(
    key: str,
    bbox: Sequence[float] | None = None,
    variables: Sequence[str] | None = None,
    group: str = "PRODUCT",
    fs=None,
) -> xr.Dataset:
    """One granule's ``group`` range-read in place, optionally cropped to a box.

    Args:
        key: Object key from the index (``meeo-s5p/<stream>/...``).
        bbox: ``(west, south, east, north)`` degrees; crops on ``latitude``/``longitude``.
        variables: Variables to load (default all); coordinates are kept for a crop.
        group: NetCDF group (``PRODUCT``, or ``PRODUCT/SUPPORT_DATA/...``).
        fs: An ``s3fs`` filesystem (anonymous by default).
    """
    if fs is None:
        import s3fs

        fs = s3fs.S3FileSystem(anon=True)
    with fs.open(key, "rb", block_size=1 << 20) as handle:
        ds = xr.open_dataset(handle, engine="h5netcdf", group=group, decode_timedelta=False)
        if variables is not None:
            keep = {*variables, "latitude", "longitude"}
            ds = ds[[n for n in ds.variables if n in keep]]
        if bbox is not None:
            ds = crop_to_box(ds, bbox, "latitude", "longitude")
        ds = ds.load()
    ds.attrs["source_key"] = key
    return ds


def main(argv: Sequence[str] | None = None) -> None:
    """Append the index of every day from ``--start`` to ``--end``, oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--stream", choices=STREAMS, required=True)
    parser.add_argument("--product", choices=PRODUCTS, required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    import s3fs

    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(store_prefix(args.stream, args.product))
    fs = s3fs.S3FileSystem(anon=True)
    failed = []
    for day in pd.date_range(args.start, args.end, freq="D"):
        try:
            added = append_day(repo, args.stream, args.product, day, fs=fs)
        except Exception as exc:  # noqa: BLE001 - one failed day must not abort the range
            logger.error(f"tropomi {args.stream} {args.product} {day:%Y-%m-%d} failed: {exc}")
            failed.append(day)
            continue
        logger.info(f"tropomi {args.stream} {args.product} {day:%Y-%m-%d}: {added}")
    if failed:
        raise SystemExit(f"{len(failed)} day(s) failed: {[f'{d:%Y-%m-%d}' for d in failed]}")


if __name__ == "__main__":
    main()

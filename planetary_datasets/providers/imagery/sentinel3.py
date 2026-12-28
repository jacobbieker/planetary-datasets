"""Sentinel-3 SLSTR and OLCI Level-2 scenes: a footprint index and an in-place reader.

Planetary Computer serves the Copernicus Sentinel-3 Level-2 products (NetCDF in Azure blob
storage, about 3 minutes of orbit per scene, a day or so after observation):

========  ==========================================  =========================
key       collection                                  main asset
========  ==========================================  =========================
``wst``   ``sentinel-3-slstr-wst-l2-netcdf``          ``l2p`` (GHRSST L2P SST)
``lst``   ``sentinel-3-slstr-lst-l2-netcdf``          ``lst-in`` (land skin T)
``frp``   ``sentinel-3-slstr-frp-l2-netcdf``          ``frp-in`` (fire power)
``wfr``   ``sentinel-3-olci-wfr-l2-netcdf``          ``iwv`` (water, 300 m)
``lfr``   ``sentinel-3-olci-lfr-l2-netcdf``          ``gifapar`` (land, 300 m)
========  ==========================================  =========================

Nothing is copied. :func:`index_day` / :func:`append_day` keep a small index per product (time,
footprint box, platform, orbit, cloud cover, item id and the unsigned link of the main asset;
about 0.3 kB a scene) in ``bkr/obs/sentinel3_<key>_index.icechunk``. A day still being filled
by the source is completed on later runs (see
:func:`~planetary_datasets.common.period_index.append_period`). :func:`read` opens any asset of
a scene in place with ranged reads and crops it to a box.

Access: the STAC API is anonymous; blobs need the short-lived SAS token the platform issues to
anyone without an account. It is fetched, cached, added at read time only and scrubbed from logs
and errors by the helpers of :mod:`planetary_datasets.providers.imagery.sentinel1_rtc` (reused,
not copied). Index links never carry a token.

Licence: Copernicus Sentinel data are free, full and open (Regulation (EU) No 1159/2013);
credit "Contains modified Copernicus Sentinel data [year]"
(https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice).

Environment: ``pystac-client``, ``fsspec``, ``aiohttp`` and ``h5netcdf``; no credentials.

    python -m planetary_datasets.providers.imagery.sentinel3 --product wst \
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

from planetary_datasets.common.period_index import (
    append_period,
    read_ledger,
    record_empty,
    to_naive_utc,
)
from planetary_datasets.providers.imagery.sentinel1_rtc import STAC_URL, sas_token, scrub

PRODUCTS = {
    "wst": ("sentinel-3-slstr-wst-l2-netcdf", "l2p"),
    "lst": ("sentinel-3-slstr-lst-l2-netcdf", "lst-in"),
    "frp": ("sentinel-3-slstr-frp-l2-netcdf", "frp-in"),
    "wfr": ("sentinel-3-olci-wfr-l2-netcdf", "iwv"),
    "lfr": ("sentinel-3-olci-lfr-l2-netcdf", "gifapar"),
}
MAIN_ASSET = {collection: asset for collection, asset in PRODUCTS.values()}
LICENSE = (
    "Copernicus Sentinel data: free, full and open access (Regulation (EU) No 1159/2013); "
    "credit 'Contains modified Copernicus Sentinel data'"
)
CITATION = "Contains modified Copernicus Sentinel data, European Union / ESA / EUMETSAT"
BLOB = re.compile(r"https://(?P<account>[^.]+)\.blob\.core\.windows\.net/(?P<container>[^/]+)/")


def store_prefix(product: str) -> str:
    """Store prefix of one product's index."""
    return f"bkr/obs/sentinel3_{product}_index.icechunk"


def _row(item) -> dict:
    props = item.properties
    west, south, east, north = item.bbox
    main = MAIN_ASSET[item.collection_id]
    return {
        "time": pd.Timestamp(props.get("start_datetime") or props["datetime"]),
        "end_time": pd.Timestamp(props.get("end_datetime") or props["datetime"]),
        "item_id": item.id,
        "platform": str(props.get("platform", "")),
        "orbit_state": str(props.get("sat:orbit_state", "")),
        "absolute_orbit": int(props.get("sat:absolute_orbit", -1)),
        "relative_orbit": int(props.get("sat:relative_orbit", -1)),
        "cloud_cover": float(props.get("eo:cloud_cover", np.nan)),
        "west": west,
        "south": south,
        "east": east,
        "north": north,
        "href": item.assets[main].href.split("?")[0] if main in item.assets else "",
    }


def index_day(product: str, day: pd.Timestamp, client=None, page: int = 1000) -> xr.Dataset:
    """Every scene of ``product`` starting on ``day`` (UTC), sorted by start, whole seconds."""
    if client is None:
        from planetary_datasets.common.stac_client import open_client

        client = open_client(STAC_URL)
    day = pd.Timestamp(day).normalize()
    last = day + pd.Timedelta(days=1, seconds=-1)
    found = client.search(
        collections=[PRODUCTS[product][0]],
        datetime=f"{day:%Y-%m-%dT%H:%M:%SZ}/{last:%Y-%m-%dT%H:%M:%SZ}",
        limit=page,
    )
    frame = pd.DataFrame([_row(item) for item in found.items()])
    if frame.empty:
        raise ValueError(f"no Sentinel-3 {product} scenes on {day:%Y-%m-%d}")
    for column in ("time", "end_time"):
        frame[column] = to_naive_utc(frame[column]).dt.floor("s")
    frame = frame[frame["time"].between(day, day + pd.Timedelta(days=1), inclusive="left")]
    frame = frame.sort_values(["time", "item_id"]).drop_duplicates("item_id")
    ds = xr.Dataset(
        {
            "end_time": ("time", frame["end_time"].to_numpy("datetime64[ns]")),
            "item_id": ("time", frame["item_id"].to_numpy().astype("<U100")),
            "platform": ("time", frame["platform"].to_numpy().astype("<U16")),
            "orbit_state": ("time", frame["orbit_state"].to_numpy().astype("<U12")),
            "absolute_orbit": ("time", frame["absolute_orbit"].to_numpy().astype("int32")),
            "relative_orbit": ("time", frame["relative_orbit"].to_numpy().astype("int16")),
            "cloud_cover": ("time", frame["cloud_cover"].to_numpy().astype("float32")),
            "west": ("time", frame["west"].to_numpy().astype("float32")),
            "south": ("time", frame["south"].to_numpy().astype("float32")),
            "east": ("time", frame["east"].to_numpy().astype("float32")),
            "north": ("time", frame["north"].to_numpy().astype("float32")),
            "href": ("time", frame["href"].to_numpy().astype("<U400")),
        },
        coords={"time": frame["time"].to_numpy("datetime64[ns]")},
    )
    ds.attrs = {
        "title": f"Sentinel-3 {product.upper()} L2 scene index (footprints, times, links)",
        "source": f"{STAC_URL}/collections/{PRODUCTS[product][0]}",
        "main_asset": PRODUCTS[product][1],
        "license": LICENSE,
        "attribution": CITATION,
        "note": "An index only: no pixels. Links are unsigned blob URLs; read with "
        "planetary_datasets.providers.imagery.sentinel3.read (SAS token at read time).",
    }
    return ds


def append_day(repo, product: str, day: pd.Timestamp, client=None, now=None) -> int:
    """Append one day's index; a day still being filled is completed on later runs.

    Returns:
        Scenes added.
    """
    day = pd.Timestamp(day).normalize()
    key = f"{day:%Y-%m-%d}"
    if read_ledger(repo).get(key, {}).get("complete"):
        return 0
    try:
        ds = index_day(product, day, client)
    except ValueError:
        logger.info(f"sentinel3 {product}: no scenes on {key}")
        record_empty(repo, key, day + pd.Timedelta(days=1), now=now)
        return 0
    return append_period(
        repo,
        ds,
        f"{day:%Y-%m-%d}",
        day + pd.Timedelta(days=1),
        "item_id",
        f"sentinel3 {product} index {day:%Y-%m-%d}",
        period_start=day,
        now=now,
    )


def signed(href: str) -> str:
    """``href`` with its container's SAS token appended (never log or store the result)."""
    found = BLOB.match(href)
    if found is None:
        raise ValueError(f"not an Azure blob link: {scrub(href)}")
    return f"{href.split('?')[0]}?{sas_token(found['account'], found['container'])}"


def sibling(href: str, name: str) -> str:
    """The link of another file of the same scene, e.g. ``sibling(href, "geodetic_in.nc")``."""
    return href.rsplit("/", 1)[0] + "/" + name


def read(
    href: str,
    bbox: Sequence[float] | None = None,
    variables: Sequence[str] | None = None,
) -> xr.Dataset:
    """One NetCDF file of a scene, range-read in place, optionally cropped to a box.

    Args:
        href: Unsigned blob link of the file (an index ``href`` or a :func:`sibling`).
        bbox: ``(west, south, east, north)`` degrees. Needs 2-D ``lat`` and ``lon`` in the
            file; the result is the smallest rows/columns window holding every pixel in the box.
        variables: Variables to load (default all). ``lat`` and ``lon`` are kept for a crop.
    """
    import fsspec

    try:
        with fsspec.open(signed(href), "rb", block_size=1 << 20) as handle:
            ds = xr.open_dataset(handle, engine="h5netcdf", decode_timedelta=False)
            if variables is not None:
                keep = set(variables) | ({"lat", "lon"} if bbox is not None else set())
                ds = ds[[name for name in ds.variables if name in keep]]
            if bbox is not None:
                ds = crop_to_box(ds, bbox)
            ds = ds.load()
    except Exception as exc:
        raise RuntimeError(scrub(f"reading {href} failed: {exc}")) from None
    ds.attrs["source_link"] = href
    return ds


def crop_to_box(
    ds: xr.Dataset, bbox: Sequence[float], lat: str = "lat", lon: str = "lon"
) -> xr.Dataset:
    """``ds`` cut to the smallest rows/columns window holding every pixel inside ``bbox``.

    Args:
        ds: A swath dataset with 2-D (possibly with a length-1 leading axis) ``lat`` and
            ``lon`` variables.
        bbox: ``(west, south, east, north)`` degrees.
        lat: Name of the latitude variable.
        lon: Name of the longitude variable.
    """
    west, south, east, north = bbox
    lat, lon = ds[lat].squeeze(), ds[lon].squeeze()
    if lat.ndim != 2:
        return ds
    inside = ((lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)).values
    if not inside.any():
        return ds.isel({d: slice(0, 0) for d in lat.dims})
    rows, cols = np.flatnonzero(inside.any(axis=1)), np.flatnonzero(inside.any(axis=0))
    return ds.isel(
        {
            lat.dims[0]: slice(rows[0], rows[-1] + 1),
            lat.dims[1]: slice(cols[0], cols[-1] + 1),
        }
    )


__all__ = [
    "crop_to_box",
    "PRODUCTS",
    "store_prefix",
    "index_day",
    "append_day",
    "signed",
    "sibling",
    "read",
]


def main(argv: Sequence[str] | None = None) -> None:
    """Append the index of every day from ``--start`` to ``--end``, oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--product", choices=sorted(PRODUCTS), required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(store_prefix(args.product))
    failed = []
    for day in pd.date_range(args.start, args.end, freq="D"):
        try:
            added = append_day(repo, args.product, day)
        except Exception as exc:  # noqa: BLE001 - one failed day must not abort the range
            logger.error(f"sentinel3 {args.product} {day:%Y-%m-%d} failed: {scrub(str(exc))}")
            failed.append(day)
            continue
        logger.info(f"sentinel3 {args.product} {day:%Y-%m-%d}: {added}")
    if failed:
        raise SystemExit(f"{len(failed)} day(s) failed: {[f'{d:%Y-%m-%d}' for d in failed]}")


if __name__ == "__main__":
    main()

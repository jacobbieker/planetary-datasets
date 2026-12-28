"""Landsat Collection 2 Level-2 scenes: a footprint index and an in-place reader.

Planetary Computer's ``landsat-c2-l2`` collection holds the USGS Landsat 4-9 surface reflectance
and surface temperature (ST) scenes as Cloud-Optimized GeoTIFFs in Azure blob storage. Nothing
is copied. Two things are offered:

* :func:`search` returns one row per scene for a box and period (footprint corners, time,
  platform, cloud cover, WRS path and row, sun elevation and plain asset links), from the
  anonymous STAC API; :func:`index_month` and :func:`append_month` turn a month of scenes (no
  box) into a small footprint, time and cloud-cover index appended to the Icechunk store
  ``bkr/obs/landsat_c2l2_index.icechunk`` (about 1 kB a scene, no pixels).
* :func:`read` range-reads the pixels of a box from one scene's COGs, calibrated: ST in kelvin,
  surface reflectance (0-1) for the optical bands, and the raw ``qa_pixel`` flags.

Access: the STAC API is anonymous; the COGs need the short-lived SAS token the platform hands
anyone without an account. That token is fetched, cached, appended at read time only and
scrubbed from logs and errors by the helpers of
:mod:`planetary_datasets.providers.imagery.sentinel1_rtc` (reused here, not copied). Links in the
index carry no token. The USGS originals (``s3://usgs-landsat``) are requester-pays and USGS
landsatlook needs an EROS login, so neither is used.

Licence: USGS Landsat data are in the public domain; credit "Landsat-8/9 imagery courtesy of
the U.S. Geological Survey" (https://www.usgs.gov/centers/eros/data-citation), DOI 10.5066/P9OGBGM6
for Landsat 8-9.

Environment: ``pystac-client`` and ``rasterio``; no credentials.
"""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.period_index import append_period, to_naive_utc
from planetary_datasets.providers.imagery import _cog
from planetary_datasets.providers.imagery.sentinel1_rtc import (
    STAC_URL,
    quiet_gdal,
    sas_token,
    scrub,
)

COLLECTION = "landsat-c2-l2"
ACCOUNT, CONTAINER = "landsateuwest", "landsat-c2"
STORE_PREFIX = "bkr/obs/landsat_c2l2_index.icechunk"
LICENSE = "Public domain (USGS Landsat data policy)"
CITATION = (
    "Landsat Collection 2 Level-2 courtesy of the U.S. Geological Survey, "
    "doi:10.5066/P9OGBGM6 (Landsat 8-9)"
)
#: Calibration of the Level-2 integer scenes: ``value = DN * scale + offset``; DN 0 is fill.
CALIBRATION = {
    "lwir11": (0.00341802, 149.0, "K"),
    "lwir": (0.00341802, 149.0, "K"),
    **{
        band: (2.75e-05, -0.2, "1")
        for band in ("coastal", "blue", "green", "red", "nir08", "nir09", "swir16", "swir22")
    },
}
BANDS = (*CALIBRATION, "qa_pixel")
RESOLUTION = 30.0
INDEX_BANDS = ("lwir11", "red", "qa_pixel")


def _rows(items) -> tuple[list[dict], int]:
    rows, skipped = [], 0
    for item in items:
        props = item.properties
        bands = [b for b in BANDS if b in item.assets]
        if not props.get("proj:code") or not bands or item.geometry is None:
            skipped += 1
            continue
        ring = item.geometry["coordinates"][0][:4]
        west, south, east, north = item.bbox
        rows.append(
            {
                "id": item.id,
                "datetime": pd.Timestamp(item.datetime),
                "west": west,
                "south": south,
                "east": east,
                "north": north,
                "corner_lon": [float(p[0]) for p in ring],
                "corner_lat": [float(p[1]) for p in ring],
                "crs": props["proj:code"],
                "platform": props.get("platform"),
                "wrs_path": int(props.get("landsat:wrs_path", -1)),
                "wrs_row": int(props.get("landsat:wrs_row", -1)),
                "cloud_cover": float(props.get("eo:cloud_cover", np.nan)),
                "cloud_cover_land": float(props.get("landsat:cloud_cover_land", np.nan)),
                "sun_elevation": float(props.get("view:sun_elevation", np.nan)),
                "off_nadir": float(props.get("view:off_nadir", np.nan)),
                "category": props.get("landsat:collection_category"),
                **{f"href_{b}": item.assets[b].href for b in bands},
            }
        )
    return rows, skipped


def _frame(rows: list[dict]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame(columns=["id", "datetime", "west", "south", "east", "north", "crs"])
    return pd.DataFrame(rows).sort_values(["datetime", "id"]).reset_index(drop=True)


def search(
    bbox: Sequence[float],
    start: str,
    end: str,
    max_cloud: float | None = None,
    limit: int = 500,
    client=None,
) -> pd.DataFrame:
    """Scenes meeting ``bbox`` (west, south, east, north, degrees) between ``start`` and ``end``.

    One row per scene (see the module notes) with plain, unsigned ``href_<band>`` links. With
    ``max_cloud`` only scenes whose ``eo:cloud_cover`` is at most that percentage. Scenes without
    a ``proj:code``, a footprint or any band are skipped (counted in ``frame.attrs["skipped"]``).
    ``client`` is a ``pystac_client.Client`` (made on demand).
    """
    _cog.check_bbox(bbox)
    if client is None:
        import pystac_client

        client = pystac_client.Client.open(STAC_URL)
    query = {"eo:cloud_cover": {"lte": max_cloud}} if max_cloud is not None else None
    found = client.search(
        collections=[COLLECTION],
        bbox=list(bbox),
        datetime=f"{start}/{end}",
        query=query,
        max_items=limit,
    )
    rows, skipped = _rows(found.items())
    if skipped:
        logger.warning(f"landsat c2l2: {skipped} scene(s) without projection or assets skipped")
    frame = _frame(rows)
    frame.attrs["skipped"] = skipped
    return frame


def index_month(year: int, month: int, client=None, page: int = 1000) -> xr.Dataset:
    """Footprint, time and cloud-cover index of every scene of one month, sorted by time.

    Times are whole seconds (the store's time array is seconds since 1970). Links are the
    unsigned blob URLs of ``INDEX_BANDS`` only.
    """
    if client is None:
        import pystac_client

        client = pystac_client.Client.open(STAC_URL)
    first = pd.Timestamp(year=year, month=month, day=1)
    last = first + pd.offsets.MonthBegin(1)
    found = client.search(
        collections=[COLLECTION],
        datetime=f"{first:%Y-%m-%dT%H:%M:%SZ}/{last - pd.Timedelta(seconds=1):%Y-%m-%dT%H:%M:%SZ}",
        limit=page,
    )
    rows, skipped = _rows(found.items())
    frame = _frame(rows)
    if frame.empty:
        raise ValueError(f"no Landsat scenes in {year}-{month:02d}")
    time_values = to_naive_utc(frame["datetime"]).dt.floor("s").to_numpy("datetime64[ns]")
    ds = xr.Dataset(
        {
            "scene_id": ("time", frame["id"].to_numpy().astype("<U40")),
            "platform": ("time", frame["platform"].fillna("").to_numpy().astype("<U12")),
            "category": ("time", frame["category"].fillna("").to_numpy().astype("<U4")),
            "crs": ("time", frame["crs"].to_numpy().astype("<U12")),
            "wrs_path": ("time", frame["wrs_path"].to_numpy().astype("int16")),
            "wrs_row": ("time", frame["wrs_row"].to_numpy().astype("int16")),
            "cloud_cover": ("time", frame["cloud_cover"].to_numpy().astype("float32")),
            "cloud_cover_land": ("time", frame["cloud_cover_land"].to_numpy().astype("float32")),
            "sun_elevation": ("time", frame["sun_elevation"].to_numpy().astype("float32")),
            "off_nadir": ("time", frame["off_nadir"].to_numpy().astype("float32")),
            "corner_lon": (("time", "corner"), np.array(frame["corner_lon"].tolist(), "float32")),
            "corner_lat": (("time", "corner"), np.array(frame["corner_lat"].tolist(), "float32")),
            **{
                f"href_{b}": (
                    "time",
                    frame.get(f"href_{b}", pd.Series("", index=frame.index))
                    .fillna("")
                    .to_numpy()
                    .astype("<U200"),
                )
                for b in INDEX_BANDS
            },
        },
        coords={"time": time_values},
    )
    ds.attrs = {
        "title": "Landsat Collection 2 Level-2 scene index (footprints, times, cloud cover)",
        "source": f"{STAC_URL}/collections/{COLLECTION}",
        "license": LICENSE,
        "attribution": CITATION,
        "note": "An index only: no pixels. Links are unsigned blob URLs; read pixels with "
        "planetary_datasets.providers.imagery.landsat_c2l2.read (SAS token at read time).",
        "skipped": skipped,
    }
    return ds


def append_month(repo, year: int, month: int, client=None, now=None) -> int:
    """Append one month of the index; a month still being filled is completed on later runs.

    Rows go in through :func:`~planetary_datasets.common.period_index.append_period`: a month
    that ended more than three days ago is marked complete, an earlier run's partial month gets
    only its new scenes. The scenes skipped for lacking projection or assets are counted per
    month in the store attribute ``periods``.

    Returns:
        Scenes added.
    """
    first = pd.Timestamp(year=year, month=month, day=1)
    try:
        ds = index_month(year, month, client)
    except ValueError:
        logger.info(f"landsat c2l2: no scenes in {year}-{month:02d}")
        return 0
    skipped = ds.attrs.pop("skipped")
    return append_period(
        repo,
        ds,
        f"{year}-{month:02d}",
        first + pd.offsets.MonthBegin(1),
        "scene_id",
        f"landsat c2l2 index {year}-{month:02d}",
        period_start=first,
        now=now,
        extra={"skipped": int(skipped)},
    )


def read(
    bbox: Sequence[float],
    scene: pd.Series,
    bands: Sequence[str] = ("lwir11",),
    sign: bool = True,
) -> xr.DataArray:
    """One scene's ``bands`` over ``bbox`` as a calibrated ``(band, y, x)`` float32 array.

    ST (``lwir11``) is in kelvin, optical bands are surface reflectance (0-1), ``qa_pixel`` is the
    raw flag word as float32; fill is NaN (``qa_pixel`` keeps 0). ``scene`` is a row of
    :func:`search`. With ``sign`` the links get the container's SAS token (False for local files).
    A failed read raises ``RuntimeError`` naming the unsigned link only.
    """
    _cog.check_bbox(bbox)
    unknown = [b for b in bands if b not in BANDS or pd.isna(scene.get(f"href_{b}"))]
    if unknown:
        raise ValueError(f"scene {scene['id']} has no bands {unknown}")
    bounds = _cog.query_bounds(bbox, scene["crs"])
    layers, transform = [], None
    for band in bands:
        href = scene[f"href_{band}"]
        failure = None
        try:
            with quiet_gdal():
                link = f"{href}?{sas_token(ACCOUNT, CONTAINER)}" if sign else href
                data, transform = _cog.read_window(
                    [link], bounds, nodata=0, dtype="float32", res=RESOLUTION
                )
        except Exception as exc:
            failure = f"{type(exc).__name__}: {scrub(str(exc))}"
        if failure is not None:
            raise RuntimeError(f"could not read {band} of scene {scene['id']} at {href}: {failure}")
        values = data[0]
        if band in CALIBRATION:
            scale, offset, _ = CALIBRATION[band]
            values = np.where(values > 0, values * scale + offset, np.nan)
        layers.append(values)
    array = np.stack(layers).astype("float32")
    y, x = _cog.grid(transform, *array.shape[1:])
    return xr.DataArray(
        array,
        dims=("band", "y", "x"),
        coords={"band": list(bands), "y": y, "x": x},
        name="landsat_l2",
        attrs={
            "crs": scene["crs"],
            "scene": scene["id"],
            "datetime": str(scene["datetime"]),
            "units": ", ".join(CALIBRATION.get(b, (0, 0, "flags"))[2] for b in bands),
            "license": LICENSE,
            "attribution": CITATION,
            "source_url": f"{STAC_URL}/collections/{COLLECTION}",
        },
    )


__all__ = ["search", "read", "index_month", "append_month"]


def main(argv=None) -> None:
    """Append the index of every month from ``--start`` to ``--end`` (YYYY-MM), oldest first."""
    import argparse

    from planetary_datasets.config import get_config

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    repo = get_config().icechunk_repo(STORE_PREFIX)
    for month in pd.period_range(args.start, args.end, freq="M"):
        added = append_month(repo, month.year, month.month)
        logger.info(f"landsat c2l2 index {month}: {added} scene(s) added")


if __name__ == "__main__":
    main()

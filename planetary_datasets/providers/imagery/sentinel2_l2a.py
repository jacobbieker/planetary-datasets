"""Sentinel-2 L2A scenes, searched and read in place from the Element84 Earth Search COGs.

Earth Search (https://earth-search.aws.element84.com/v1, collection ``sentinel-2-l2a``) is an
anonymous STAC API over the Sentinel-2 L2A Cloud-Optimized GeoTIFFs in the open
``sentinel-cogs`` bucket on AWS (us-west-2): global, 2015 to now, 10/20/60 m, one scene per
granule and date. Nothing is copied: ``search`` returns one row per scene, and ``read`` range-reads
just the window of each band COG that covers a box.

Reflectance is scaled from each asset's ``raster:bands`` metadata (scale 0.0001 and, for
processing baselines 04.00 and later, offset -0.1, as published); 0 is nodata and becomes NaN. The
scene classification layer ``scl`` is returned as float32 codes (nodata 0 becomes
NaN), not scaled. Bands of
20 m and 60 m are resampled to the 10 m grid by nearest neighbour.

Licence: the collection's licence is "proprietary" and links the Legal Notice on the Use of
Copernicus Sentinel Data and Service Information
(https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice), which
grants free, full and open access including adaptation and modification. It asks for "Copernicus
Sentinel data [Year]" where data are distributed or communicated, and "Contains modified
Copernicus Sentinel data [Year]" where they have been adapted or modified; the reflectance
arrays read here are modified, so they carry the second form with the scene's year.

A footprint, time and cloud-cover index of every scene (no pixels, about 1 kB a scene) is built a
month at a time by :func:`index_month` and :func:`append_month` into the Icechunk store
``bkr/obs/sentinel2_l2a_index.icechunk``; :func:`from_index` picks scenes out of it by box,
time and cloud cover. Run ``python -m planetary_datasets.providers.imagery.sentinel2_l2a
--start 2024-01 --end 2026-11`` to append months.

Environment: ``pystac-client`` and ``rasterio``; no credentials. Planetary Computer
is not used (it needs signed asset URLs).
"""

from __future__ import annotations

import time
from collections.abc import Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.period_index import append_period, to_naive_utc
from planetary_datasets.providers.imagery import _cog

STAC_URL = "https://earth-search.aws.element84.com/v1"
COLLECTION = "sentinel-2-l2a"
LICENSE = "Legal Notice on the Use of Copernicus Sentinel Data and Service Information"
LICENSE_URL = "https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice"
STORE_PREFIX = "bkr/obs/sentinel2_l2a_index.icechunk"
INDEX_BANDS = ("B04", "SCL")
RESOLUTION = 10.0
ASSETS = {
    "B02": "blue",
    "B03": "green",
    "B04": "red",
    "B05": "rededge1",
    "B06": "rededge2",
    "B07": "rededge3",
    "B08": "nir",
    "B8A": "nir08",
    "B11": "swir16",
    "B12": "swir22",
    "SCL": "scl",
}


def attribution(year: int) -> str:
    """The notice for modified Sentinel data, as the Copernicus legal notice words it."""
    return f"Contains modified Copernicus Sentinel data {year}"


def search(
    bbox: Sequence[float],
    start: str | pd.Timestamp,
    end: str | pd.Timestamp,
    max_cloud: float = 100.0,
    limit: int = 200,
    client=None,
) -> pd.DataFrame:
    """Scenes whose footprint meets ``bbox`` (west, south, east, north) from ``start`` to ``end``.

    Columns: ``id``, ``datetime``, ``cloud_cover`` (percent), ``crs``, ``mgrs`` (grid code),
    ``baseline`` and a ``href_<band>`` plus ``scale_<band>`` and ``offset_<band>`` for every band
    the scene has (bands as in :data:`ASSETS`). Sorted by time. ``client`` may be any object with
    a ``search`` method like ``pystac_client.Client`` (default: Earth Search, anonymous).
    """
    _cog.check_bbox(bbox)
    if client is None:
        from pystac_client import Client

        client = Client.open(STAC_URL)
    interval = f"{pd.Timestamp(start):%Y-%m-%d}/{pd.Timestamp(end):%Y-%m-%d}"
    found = client.search(
        collections=[COLLECTION],
        bbox=list(bbox),
        datetime=interval,
        query={"eo:cloud_cover": {"lte": max_cloud}},
        max_items=limit,
    )
    rows = []
    for item in found.items():
        row = {
            "id": item.id,
            "datetime": pd.Timestamp(item.datetime).tz_convert("UTC").tz_localize(None),
            "cloud_cover": item.properties.get("eo:cloud_cover"),
            "crs": item.properties.get("proj:code"),
            "mgrs": item.properties.get("grid:code"),
            "baseline": item.properties.get("s2:processing_baseline"),
        }
        for band, key in ASSETS.items():
            asset = item.assets.get(key)
            if asset is None:
                continue
            info = (asset.extra_fields.get("raster:bands") or [{}])[0]
            row[f"href_{band}"] = asset.href
            row[f"scale_{band}"] = info.get("scale")
            row[f"offset_{band}"] = info.get("offset")
        rows.append(row)
    return (
        pd.DataFrame(rows).sort_values("datetime").reset_index(drop=True)
        if rows
        else (pd.DataFrame(columns=["id", "datetime", "cloud_cover", "crs", "mgrs", "baseline"]))
    )


def reflectance_offset(scene: pd.Series, band: str) -> float:
    """The band's additive offset: the published one, else from the processing baseline.

    Baselines 04.00 and later add -0.1 to the scaled value. A scene with neither the offset nor
    a baseline raises, since guessing 0 would shift every reflectance silently.
    """
    offset = scene.get(f"offset_{band}")
    if not pd.isna(offset):
        return float(offset)
    baseline = scene.get("baseline")
    if baseline is None or pd.isna(baseline):
        raise ValueError(f"scene {scene['id']} has neither an offset for {band} nor a baseline")
    return -0.1 if float(str(baseline)) >= 4.0 else 0.0


def read(
    bbox: Sequence[float], scene: pd.Series, bands: Sequence[str] = ("B04", "B03", "B02")
) -> xr.DataArray:
    """One scene's ``bands`` over ``bbox`` as a ``(band, y, x)`` float32 array on the 10 m grid.

    ``scene`` is a row of :func:`search`. Reflectance bands are scaled by the asset's scale and
    offset, with nodata (0) as NaN; ``SCL`` is returned as float32 codes with NaN for nodata.
    Windows are read from the scene's COGs by HTTP range requests.
    """
    unknown = [b for b in bands if b not in ASSETS or f"href_{b}" not in scene.index]
    if unknown:
        raise ValueError(f"scene {scene['id']} has no bands {unknown}")
    bounds = _cog.query_bounds(bbox, scene["crs"])
    layers, transform = [], None
    for band in bands:
        href = scene[f"href_{band}"]
        dtype = "uint8" if band == "SCL" else "uint16"
        data, transform = _cog.read_window([href], bounds, nodata=0, dtype=dtype, res=RESOLUTION)
        raw = data[0]
        if band == "SCL":
            layers.append(np.where(raw == 0, np.nan, raw.astype("float32")))
            continue
        scale = scene.get(f"scale_{band}")
        scale = 0.0001 if pd.isna(scale) else float(scale)
        offset = reflectance_offset(scene, band)
        layers.append(np.where(raw == 0, np.nan, raw.astype("float32") * scale + offset))
    array = np.stack(layers).astype("float32")
    y, x = _cog.grid(transform, *array.shape[1:])
    year = pd.Timestamp(scene["datetime"]).year
    return xr.DataArray(
        array,
        dims=("band", "y", "x"),
        coords={"band": list(bands), "y": y, "x": x},
        name="reflectance",
        attrs={
            "crs": scene["crs"],
            "scene": scene["id"],
            "datetime": str(scene["datetime"]),
            "units": "surface reflectance (SCL: class code)",
            "license": LICENSE,
            "license_url": LICENSE_URL,
            "attribution": attribution(year),
            "source_url": STAC_URL,
        },
    )


def _index_rows(items) -> tuple[list[dict], int]:
    """One row per scene with a footprint, a projection and the index bands; the rest counted."""
    rows, skipped = [], 0
    for item in items:
        props = item.properties
        hrefs = {b: item.assets[ASSETS[b]].href for b in INDEX_BANDS if ASSETS[b] in item.assets}
        if not props.get("proj:code") or item.geometry is None or len(hrefs) < len(INDEX_BANDS):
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
                "mgrs": props.get("grid:code") or "",
                "platform": props.get("platform") or "",
                "baseline": str(props.get("s2:processing_baseline") or ""),
                "cloud_cover": float(props.get("eo:cloud_cover", np.nan)),
                "nodata_percent": float(props.get("s2:nodata_pixel_percentage", np.nan)),
                "cloud_shadow_percent": float(props.get("s2:cloud_shadow_percentage", np.nan)),
                "snow_ice_percent": float(props.get("s2:snow_ice_percentage", np.nan)),
                **{f"href_{b}": h for b, h in hrefs.items()},
            }
        )
    return rows, skipped


def _day_rows(client, day: pd.Timestamp, page: int, attempts: int = 4) -> tuple[list[dict], int]:
    """The index rows of one day, retried: the service answers a page now and then with a 5xx."""
    last: Exception | None = None
    for attempt in range(attempts):
        try:
            found = client.search(
                collections=[COLLECTION],
                datetime=f"{day:%Y-%m-%dT00:00:00Z}/{day:%Y-%m-%dT23:59:59Z}",
                limit=page,
            )
            return _index_rows(found.items())
        except Exception as exc:  # pystac_client.APIError and network errors
            last = exc
            logger.warning(f"sentinel2 l2a: {day:%Y-%m-%d} try {attempt + 1}/{attempts} failed")
            time.sleep(5.0 * (attempt + 1))
    raise RuntimeError(f"sentinel2 l2a: {day:%Y-%m-%d} failed {attempts} times: {last}")


def index_month(year: int, month: int, client=None, page: int = 1000) -> xr.Dataset:
    """Footprint, time and cloud-cover index of every scene of one month, sorted by time.

    Times are whole seconds (the store's time array is seconds since 1970). Links are the
    ``sentinel-cogs`` URLs of ``INDEX_BANDS`` only. Raises ``ValueError`` for a month without
    scenes.
    """
    if client is None:
        from pystac_client import Client

        client = Client.open(STAC_URL)
    first = pd.Timestamp(year=year, month=month, day=1)
    rows, skipped = [], 0
    for day in pd.date_range(first, first + pd.offsets.MonthBegin(1), freq="D", inclusive="left"):
        got, dropped = _day_rows(client, day, page)
        rows += got
        skipped += dropped
    if not rows:
        raise ValueError(f"no Sentinel-2 L2A scenes in {year}-{month:02d}")
    frame = pd.DataFrame(rows).sort_values(["datetime", "id"]).reset_index(drop=True)
    time_values = to_naive_utc(frame["datetime"]).dt.floor("s").to_numpy("datetime64[ns]")
    text = {"id": ("scene_id", 48), "crs": ("crs", 12), "mgrs": ("mgrs", 16)}
    ds = xr.Dataset(
        {
            **{
                name: ("time", frame[col].to_numpy().astype(f"<U{n}"))
                for col, (name, n) in text.items()
            },
            "platform": ("time", frame["platform"].to_numpy().astype("<U16")),
            "baseline": ("time", frame["baseline"].to_numpy().astype("<U8")),
            **{
                col: ("time", frame[col].to_numpy().astype("float32"))
                for col in (
                    "cloud_cover",
                    "nodata_percent",
                    "cloud_shadow_percent",
                    "snow_ice_percent",
                )
            },
            "corner_lon": (("time", "corner"), np.array(frame["corner_lon"].tolist(), "float32")),
            "corner_lat": (("time", "corner"), np.array(frame["corner_lat"].tolist(), "float32")),
            **{
                f"href_{b}": ("time", frame[f"href_{b}"].to_numpy().astype("<U200"))
                for b in INDEX_BANDS
            },
        },
        coords={"time": time_values},
    )
    ds.attrs = {
        "title": "Sentinel-2 L2A scene index (footprints, times, cloud cover)",
        "source": f"{STAC_URL}/collections/{COLLECTION}",
        "license": LICENSE,
        "license_url": LICENSE_URL,
        "attribution": "Contains modified Copernicus Sentinel data (scene metadata)",
        "note": "An index only: no pixels. Read pixels in place with "
        "planetary_datasets.providers.imagery.sentinel2_l2a.read.",
        "skipped": skipped,
    }
    return ds


def append_month(repo, year: int, month: int, client=None, now=None) -> int:
    """Append one month of the index; a month still being filled is completed on later runs.

    Rows go in through :func:`~planetary_datasets.common.period_index.append_period`: a month
    that ended more than three days ago is marked complete, an earlier run's partial month gets
    only its new scenes. Scenes skipped for lacking a footprint, projection or index band are
    counted per month in the store attribute ``periods``.

    Returns:
        Scenes added.
    """
    first = pd.Timestamp(year=year, month=month, day=1)
    try:
        ds = index_month(year, month, client)
    except ValueError:
        logger.info(f"sentinel2 l2a: no scenes in {year}-{month:02d}")
        return 0
    skipped = ds.attrs.pop("skipped")
    return append_period(
        repo,
        ds,
        f"{year}-{month:02d}",
        first + pd.offsets.MonthBegin(1),
        "scene_id",
        f"sentinel2 l2a index {year}-{month:02d}",
        period_start=first,
        now=now,
        extra={"skipped": int(skipped)},
    )


def from_index(
    index: xr.Dataset,
    bbox: Sequence[float],
    start: str | pd.Timestamp | None = None,
    end: str | pd.Timestamp | None = None,
    max_cloud: float = 100.0,
) -> pd.DataFrame:
    """Scenes of a loaded index whose footprint box meets ``bbox`` (west, south, east, north).

    Rows are the index's own columns (``scene_id``, ``datetime``, ``cloud_cover``, ``crs``,
    ``mgrs``, ``href_B04``, ``href_SCL`` and the rest), sorted by time, with ``start`` and ``end``
    bounding the time and ``max_cloud`` the cloud cover.
    """
    _cog.check_bbox(bbox)
    west, south, east, north = bbox
    lon, lat = index["corner_lon"].values, index["corner_lat"].values
    hit = (
        (lon.max(axis=1) >= west)
        & (lon.min(axis=1) <= east)
        & (lat.max(axis=1) >= south)
        & (lat.min(axis=1) <= north)
        & (index["cloud_cover"].values <= max_cloud)
    )
    times = index["time"].values
    if start is not None:
        hit &= times >= np.datetime64(pd.Timestamp(start))
    if end is not None:
        hit &= times < np.datetime64(pd.Timestamp(end))
    chosen = index.isel(time=np.flatnonzero(hit)).drop_vars(["corner_lon", "corner_lat"])
    frame = chosen.reset_coords().to_dataframe()
    return frame.reset_index().rename(columns={"time": "datetime"}).sort_values("datetime")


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
        logger.info(f"sentinel2 l2a index {month}: {added} scene(s) added")


if __name__ == "__main__":
    main()

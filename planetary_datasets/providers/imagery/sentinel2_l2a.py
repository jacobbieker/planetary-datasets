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

from planetary_datasets.common.period_index import (
    append_late,
    append_period,
    catch_up_revisions,
    late_rows,
    read_ledger,
    stored_ids,
    to_naive_utc,
    update_ledger,
)
from planetary_datasets.providers.imagery import _cog

STAC_URL = "https://earth-search.aws.element84.com/v1"
COLLECTION = "sentinel-2-l2a"
LICENSE = "Legal Notice on the Use of Copernicus Sentinel Data and Service Information"
LICENSE_URL = "https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice"
STORE_PREFIX = "bkr/obs/sentinel2_l2a_index.icechunk"
LATE_PREFIX = "bkr/obs/sentinel2_l2a_index_late.icechunk"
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


MAX_VERTICES = 32
#: Widths of the text variables; a value longer than its width is refused, never cut.
WIDTHS = {"scene_id": 48, "crs": 16, "mgrs": 16, "platform": 16, "baseline": 8, "href": 200}
#: Days after the end of a month before it is indexed. L2A scenes appear on Earth Search about
#: 0.2 to 0.3 days after sensing (``created`` minus ``datetime``, sampled on six days from
#: 2026-09 to 2026-12); a few are reprocessed months later, which :func:`verify_month` reports.
SETTLE = pd.Timedelta(days=3)
RETRY_ATTEMPTS = 4


class NoScenes(Exception):
    """The service lists no scene for the month (a real, reconciled zero)."""


def _number(value) -> float:
    """``value`` as a float; a missing property becomes NaN."""
    return np.nan if value is None else float(value)


def _hull(points: list[tuple[float, float]]) -> list[tuple[float, float]]:
    """Convex hull (Andrew's monotone chain) of ``points``, counter-clockwise, no repeats."""
    points = sorted(set(points))
    if len(points) <= 2:
        return points

    def cross(o, a, b):
        return (a[0] - o[0]) * (b[1] - o[1]) - (a[1] - o[1]) * (b[0] - o[0])

    lower, upper = [], []
    for point in points:
        while len(lower) >= 2 and cross(lower[-2], lower[-1], point) <= 0:
            lower.pop()
        lower.append(point)
    for point in reversed(points):
        while len(upper) >= 2 and cross(upper[-2], upper[-1], point) <= 0:
            upper.pop()
        upper.append(point)
    return lower[:-1] + upper[:-1]


SIMPLIFIED, BOXED = 1, 2


def _enclosing(
    hull: list[tuple[float, float]], limit: int, bounds: tuple[float, float, float, float]
) -> tuple[list[tuple[float, float]], int]:
    """A convex polygon of at most ``limit`` vertices that contains the convex ``hull``.

    The edge whose removal adds the least area is dropped by extending its two neighbouring
    edges until they meet (every step only adds area, so the result always contains the
    original and never shrinks it). A meeting point outside ``bounds`` (west, south, east,
    north: nearly parallel neighbours put it far away) or beyond a pole is not taken; the next
    edge is tried. If no edge can be removed, the hull's bounding box is returned, which also
    contains it.

    Returns:
        The polygon and ``SIMPLIFIED`` (an enclosing polygon) or ``BOXED`` (the bounding box).
    """
    points = list(hull)
    west, south, east, north = bounds
    while len(points) > limit:
        n, best = len(points), None
        for i in range(n):
            a, b, c, d = points[i - 1], points[i], points[(i + 1) % n], points[(i + 2) % n]
            ab, dc = (b[0] - a[0], b[1] - a[1]), (c[0] - d[0], c[1] - d[1])
            det = ab[0] * dc[1] - ab[1] * dc[0]
            if abs(det) < 1e-15:
                continue
            t = ((d[0] - a[0]) * dc[1] - (d[1] - a[1]) * dc[0]) / det
            u = ((d[0] - a[0]) * ab[1] - (d[1] - a[1]) * ab[0]) / det
            if t < 1.0 or u < 1.0:  # the lines meet behind an edge: it cannot be bridged
                continue
            p = (a[0] + t * ab[0], a[1] + t * ab[1])
            if not (west <= p[0] <= east and max(south, -90.0) <= p[1] <= min(north, 90.0)):
                continue
            added = abs((c[0] - b[0]) * (p[1] - b[1]) - (c[1] - b[1]) * (p[0] - b[0])) / 2.0
            if best is None or added < best[0]:
                best = (added, i, p)
        if best is None:
            xs, ys = [p[0] for p in hull], [p[1] for p in hull]
            box = [(min(xs), min(ys)), (max(xs), min(ys)), (max(xs), max(ys)), (min(xs), max(ys))]
            return box, BOXED
        _, i, p = best
        if i + 1 < n:
            points = [*points[:i], p, *points[i + 2 :]]
        else:  # the removed edge wraps around the end of the list
            points = [p, *points[1:i]]
    return points, SIMPLIFIED


def _rings(geometry: dict | None) -> list[list[tuple[float, float]]]:
    """Exterior rings of a Polygon or MultiPolygon as ``(lon, lat)`` lists."""
    if not geometry:
        return []
    kind, coords = geometry.get("type"), geometry.get("coordinates") or []
    if kind == "Polygon":
        polygons = [coords]
    elif kind == "MultiPolygon":
        polygons = coords
    else:
        raise ValueError(f"unsupported footprint geometry {kind}")
    return [[(float(p[0]), float(p[1])) for p in polygon[0]] for polygon in polygons if polygon]


def footprint(geometry: dict | None, bbox=None) -> dict:
    """Box and hull of a scene footprint, in one longitude frame.

    A footprint that crosses the antimeridian is moved into a frame where its negative
    longitudes get +360, so ``east`` may exceed 180 and always ``west <= east``. A footprint
    that encloses a pole spans every longitude and reaches 90 degrees of latitude on that side.
    ``corner_lon`` and ``corner_lat`` are the hull vertices (at most ``MAX_VERTICES``, padded
    with NaN); a hull with more vertices is replaced by an enclosing polygon of ``MAX_VERTICES``
    (``simplified`` 1; the bounding box, 2, if no edge can be bridged; it only ever grows the
    footprint, and the box covers it). Without a geometry the item's
    ``bbox`` is used and the hull is empty.
    """
    rings = _rings(geometry)
    if not rings:
        box = [float(v) for v in bbox] if bbox else [np.nan] * 4
        if len(box) == 6:  # a 3-D box: west, south, minimum, east, north, maximum
            box = [box[0], box[1], box[3], box[4]]
        if box[0] > box[2]:  # crosses the antimeridian: east goes into the +360 frame
            box[2] += 360.0
        return {
            "box": tuple(box),
            "hull": [],
            "crosses": False,
            "polar": False,
            "simplified": False,
        }
    polar = False
    for ring in rings:
        lons = np.array([p[0] for p in ring])
        step = (np.diff(lons) + 180.0) % 360.0 - 180.0
        if abs(step.sum()) > 180.0:
            polar = True
    points = [p for ring in rings for p in ring]
    lats = [p[1] for p in points]
    if polar:
        pole = 90.0 if np.mean(lats) > 0 else -90.0
        south, north = (min(lats), pole) if pole > 0 else (pole, max(lats))
        return {
            "box": (-180.0, south, 180.0, north),
            "hull": [],
            "crosses": False,
            "polar": True,
            "simplified": False,
        }
    lons = [p[0] for p in points]
    crosses = max(lons) - min(lons) > 180.0
    if crosses:
        points = [(lon + 360.0 if lon < 0 else lon, lat) for lon, lat in points]
    xs = [p[0] for p in points]
    hull = _hull(points)
    box = (min(xs), min(lats), max(xs), max(lats))
    simplified = 0
    if len(hull) > MAX_VERTICES:
        margin_x = max(0.1 * (box[2] - box[0]), 0.5)
        margin_y = max(0.1 * (box[3] - box[1]), 0.5)
        bounds = (box[0] - margin_x, box[1] - margin_y, box[2] + margin_x, box[3] + margin_y)
        hull, simplified = _enclosing(hull, MAX_VERTICES, bounds)
        hull_x, hull_y = [p[0] for p in hull], [p[1] for p in hull]
        box = (
            min(box[0], *hull_x),
            max(-90.0, min(box[1], *hull_y)),
            max(box[2], *hull_x),
            min(90.0, max(box[3], *hull_y)),
        )
    return {
        "box": box,
        "hull": hull,
        "crosses": crosses,
        "polar": False,
        "simplified": simplified,
    }


def _text(value, name: str, what: str) -> str:
    """``value`` as text; one longer than its column width raises instead of being cut."""
    text = "" if value is None else str(value)
    width = WIDTHS[name]
    if len(text) > width:
        raise ValueError(f"{what} {text!r} is longer than the {width} characters of {name}")
    return text


def _index_rows(items) -> tuple[list[dict], int]:
    """One row per scene, deduplicated by id; fields a scene lacks are left empty, not skipped.

    Returns the rows and the number of scenes that lack a footprint, a projection or an index
    band.
    """
    rows, seen, incomplete = [], set(), 0
    for item in items:
        if item.id in seen:
            continue
        seen.add(item.id)
        props = item.properties
        fp = footprint(item.geometry, item.bbox)
        hrefs = {b: item.assets[ASSETS[b]].href for b in INDEX_BANDS if ASSETS[b] in item.assets}
        if not props.get("proj:code") or not fp["hull"] or len(hrefs) < len(INDEX_BANDS):
            incomplete += 1
        what = f"scene {item.id}"
        rows.append(
            {
                "id": _text(item.id, "scene_id", what),
                "datetime": pd.Timestamp(item.datetime),
                "west": fp["box"][0],
                "south": fp["box"][1],
                "east": fp["box"][2],
                "north": fp["box"][3],
                "crosses_antimeridian": fp["crosses"],
                "polar": fp["polar"],
                "hull_simplified": fp["simplified"],
                "corner_lon": [p[0] for p in fp["hull"]],
                "corner_lat": [p[1] for p in fp["hull"]],
                "crs": _text(props.get("proj:code"), "crs", what),
                "mgrs": _text(props.get("grid:code"), "mgrs", what),
                "platform": _text(props.get("platform"), "platform", what),
                "baseline": _text(props.get("s2:processing_baseline"), "baseline", what),
                "cloud_cover": _number(props.get("eo:cloud_cover")),
                "nodata_percent": _number(props.get("s2:nodata_pixel_percentage")),
                "cloud_shadow_percent": _number(props.get("s2:cloud_shadow_percentage")),
                "snow_ice_percent": _number(props.get("s2:snow_ice_percentage")),
                **{f"href_{b}": _text(hrefs.get(b), "href", what) for b in INDEX_BANDS},
            }
        )
    return rows, incomplete


def _day_rows(client, day: pd.Timestamp, page: int) -> tuple[list[dict], int, int]:
    """Index rows of the day ``[day, day + 1 d)``, checked against the service's own count.

    Returns the rows, the number of incomplete scenes and the matched count. Only API and
    network errors are retried. A day whose scene count differs from ``matched`` raises, as
    does a day that comes back empty while the service says it has scenes; an empty day is
    accepted only when the count is 0 on a second query too.
    """
    from pystac_client.exceptions import APIError
    from requests import RequestException

    interval = f"{day:%Y-%m-%dT00:00:00Z}/{day:%Y-%m-%dT23:59:59.999999Z}"
    last: Exception | None = None
    for attempt in range(RETRY_ATTEMPTS):
        try:
            found = client.search(collections=[COLLECTION], datetime=interval, limit=page)
            matched = found.matched()
            rows, incomplete = _index_rows(found.items())
            if matched == 0 and not rows:
                matched = client.search(collections=[COLLECTION], datetime=interval).matched()
            break
        except (APIError, RequestException, OSError) as exc:
            last = exc
            logger.warning(f"sentinel2 l2a: {day:%Y-%m-%d} try {attempt + 1} failed")
            time.sleep(5.0 * (attempt + 1))
    else:
        raise RuntimeError(f"sentinel2 l2a: {day:%Y-%m-%d} failed {RETRY_ATTEMPTS} times") from last
    end = day + pd.Timedelta(days=1)
    rows = [r for r in rows if day <= r["datetime"].tz_convert(None) < end]
    if matched is None or len(rows) != matched:
        raise RuntimeError(
            f"sentinel2 l2a: {day:%Y-%m-%d} returned {len(rows)} scenes, service counts {matched}"
        )
    return rows, incomplete, int(matched)


def index_month(
    year: int, month: int, client=None, page: int = 200, workers: int = 6
) -> xr.Dataset:
    """Footprint, time and cloud-cover index of every scene of one month, sorted by time.

    Each day is fetched on its own (``workers`` at a time) and reconciled with the service's
    count; any mismatch raises. Times are whole seconds. Links are the ``sentinel-cogs`` URLs
    of ``INDEX_BANDS``. Raises ``ValueError`` for a month without scenes.
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed

    if client is None:
        from pystac_client import Client

        client = Client.open(STAC_URL)
    first = pd.Timestamp(year=year, month=month, day=1)
    days = list(pd.date_range(first, first + pd.offsets.MonthBegin(1), freq="D", inclusive="left"))
    parts: list = [None] * len(days)
    with ThreadPoolExecutor(workers) as pool:
        futures = {pool.submit(_day_rows, client, day, page): i for i, day in enumerate(days)}
        try:
            for future in as_completed(futures):
                parts[futures[future]] = future.result()
        except BaseException:
            for future in futures:
                future.cancel()
            raise
    rows = [row for part in parts for row in part[0]]
    incomplete = sum(part[1] for part in parts)
    matched = sum(part[2] for part in parts)
    if not rows:
        raise NoScenes(f"no Sentinel-2 L2A scenes in {year}-{month:02d}")
    frame = pd.DataFrame(rows).sort_values(["datetime", "id"]).reset_index(drop=True)
    if frame["id"].duplicated().any():
        frame = frame.drop_duplicates("id").reset_index(drop=True)
    time_values = to_naive_utc(frame["datetime"]).dt.floor("s").to_numpy("datetime64[ns]")
    corner_lon = np.full((len(frame), MAX_VERTICES), np.nan, "float64")
    corner_lat = np.full((len(frame), MAX_VERTICES), np.nan, "float64")
    for i, (lons, lats) in enumerate(zip(frame["corner_lon"], frame["corner_lat"], strict=True)):
        corner_lon[i, : len(lons)], corner_lat[i, : len(lats)] = lons, lats
    ds = xr.Dataset(
        {
            "scene_id": ("time", frame["id"].to_numpy().astype(f"<U{WIDTHS['scene_id']}")),
            "crs": ("time", frame["crs"].to_numpy().astype(f"<U{WIDTHS['crs']}")),
            "mgrs": ("time", frame["mgrs"].to_numpy().astype(f"<U{WIDTHS['mgrs']}")),
            "platform": ("time", frame["platform"].to_numpy().astype(f"<U{WIDTHS['platform']}")),
            "baseline": ("time", frame["baseline"].to_numpy().astype(f"<U{WIDTHS['baseline']}")),
            **{
                col: ("time", frame[col].to_numpy().astype("float64"))
                for col in ("west", "south", "east", "north")
            },
            "crosses_antimeridian": ("time", frame["crosses_antimeridian"].to_numpy(bool)),
            "polar": ("time", frame["polar"].to_numpy(bool)),
            "hull_simplified": ("time", frame["hull_simplified"].to_numpy("uint8")),
            **{
                col: ("time", frame[col].to_numpy().astype("float32"))
                for col in (
                    "cloud_cover",
                    "nodata_percent",
                    "cloud_shadow_percent",
                    "snow_ice_percent",
                )
            },
            "corner_lon": (("time", "vertex"), corner_lon),
            "corner_lat": (("time", "vertex"), corner_lat),
            **{
                f"href_{b}": ("time", frame[f"href_{b}"].to_numpy().astype(f"<U{WIDTHS['href']}"))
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
        "note": "An index only: no pixels. west/east are in a frame where a footprint over the "
        "antimeridian has east above 180; corner_lon/corner_lat are the convex hull of the "
        "footprint in that frame (NaN padded). Read pixels in place with "
        "planetary_datasets.providers.imagery.sentinel2_l2a.read.",
        "incomplete": incomplete,
        "matched": matched,
    }
    return ds


def ensure_hull_flag(repo) -> bool:
    """Give a store written before ``hull_simplified`` existed that variable (all 0).

    The rows already stored were never simplified (a hull over the limit raised), so the new
    array is created empty with fill value 0, in a commit of its own; no stored data is
    touched. The revision note is kept in the root attributes by every later append. Returns True
    when it was added.
    """
    import zarr

    from planetary_datasets.common.store import add_revision

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
        like = group["polar"]
    except (zarr.errors.GroupNotFoundError, KeyError):
        return False
    if "hull_simplified" in group:
        return False
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, mode="r+")
    group.create_array(
        "hull_simplified",
        shape=like.shape,
        chunks=like.chunks,
        dtype="uint8",
        fill_value=0,
        dimension_names=("time",),
        compressors=like.compressors,
    )
    group["hull_simplified"].attrs["description"] = (
        "0 exact convex hull, 1 enclosing polygon of at most 32 vertices, 2 bounding box"
    )
    add_revision(group, "added hull_simplified (0 for rows written before)", session.snapshot_id)
    session.commit("sentinel2 l2a index: add hull_simplified (0 for rows written before)")
    return True


def append_month(repo, year: int, month: int, client=None, now=None) -> int:
    """Append one month of the index once it has settled; later scenes are never dropped.

    A month is indexed only ``SETTLE`` after it ended, so it is complete when written; a month
    that has not settled is left for a later run (0 is returned). Every day is reconciled with
    the service's scene count before anything is written, scenes that arrive out of time order
    raise (``late="raise"``), and the month's matched count is kept in the store attribute
    ``periods`` for :func:`verify_month`.

    Returns:
        Scenes added.
    """
    first = pd.Timestamp(year=year, month=month, day=1)
    end = first + pd.offsets.MonthBegin(1)
    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    if now < end + SETTLE:
        logger.info(f"sentinel2 l2a: {year}-{month:02d} has not settled yet")
        return 0
    try:
        ds = index_month(year, month, client)
    except NoScenes:
        logger.info(f"sentinel2 l2a: no scenes in {year}-{month:02d}")
        return 0
    ensure_hull_flag(repo)
    extra = {"incomplete": int(ds.attrs.pop("incomplete")), "matched": int(ds.attrs.pop("matched"))}
    return append_period(
        repo,
        ds,
        f"{year}-{month:02d}",
        end,
        "scene_id",
        f"sentinel2 l2a index {year}-{month:02d}",
        period_start=first,
        settle=SETTLE,
        now=now,
        extra=extra,
        late="raise",
    )


def _service_ids(client, year: int, month: int) -> tuple[set[str], int]:
    """``(ids, matched)`` the service lists for a month, day by day (cancelled on a failure)."""
    from concurrent.futures import ThreadPoolExecutor, as_completed

    first = pd.Timestamp(year=year, month=month, day=1)
    days = list(pd.date_range(first, first + pd.offsets.MonthBegin(1), freq="D", inclusive="left"))
    parts: list = [None] * len(days)
    with ThreadPoolExecutor(6) as pool:
        futures = {pool.submit(_day_rows, client, day, 200): i for i, day in enumerate(days)}
        try:
            for future in as_completed(futures):
                parts[futures[future]] = future.result()
        except BaseException:
            for future in futures:
                future.cancel()
            raise
    return {row["id"] for part in parts for row in part[0]}, sum(part[2] for part in parts)


def _open(client):
    if client is None:
        from pystac_client import Client

        client = Client.open(STAC_URL)
    return client


def _complete_month(repo, year: int, month: int) -> str:
    """The month's ledger key; refuses a month that was never indexed or is not complete."""
    key = f"{year}-{month:02d}"
    entry = read_ledger(repo).get(key)
    if entry is None:
        raise ValueError(f"{key} was never indexed; run the append first")
    if not entry.get("complete"):
        raise ValueError(f"{key} is not complete yet; run the append again after it settles")
    return key


def verify_month(repo, late_repo, year: int, month: int, client=None, now=None) -> dict:
    """Compare a complete month's stored scene ids (main and late stores) with the service's.

    Writes ``verified_at``, ``matched_now``, ``missing_ids_count`` (on the service, not stored:
    published or reprocessed since indexing) and ``new_ids_count`` (stored, no longer on the
    service: superseded, kept and only counted) to the month's ledger entry in a commit of its
    own. Run it monthly; :func:`reconcile_month` stores the missing scenes.

    Raises:
        ValueError: The month was never indexed or is not complete.

    Returns:
        The fields written.
    """
    key = _complete_month(repo, year, month)
    client = _open(client)
    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    first = pd.Timestamp(year=year, month=month, day=1)
    end = first + pd.offsets.MonthBegin(1)
    service, matched = _service_ids(client, year, month)
    have = stored_ids(repo, "scene_id", first, end)[0] | set(
        late_rows(late_repo, key, "scene_id")[0]
    )
    fields = {
        "verified_at": str(now),
        "matched_now": int(matched),
        "missing_ids_count": len(service - have),
        "new_ids_count": len(have - service),
    }
    update_ledger(repo, key, fields, f"sentinel2 l2a verify {key}")
    return fields


def reconcile_month(repo, late_repo, year: int, month: int, client=None, now=None) -> int:
    """Add the scenes of a complete month that the index lacks to the late store.

    Scenes published or reprocessed after the month was indexed go into ``LATE_PREFIX`` with
    their arrival time as the store's ``time`` axis, the scene time as ``scene_time`` and the
    month as ``period``, and a ``revisions`` note on the month's ledger entry; nothing is
    dropped, and ids that left the service stay in the index (see :func:`verify_month`).
    Readers take the main and late stores together.

    Raises:
        ValueError: The month was never indexed or is not complete.

    Returns:
        Scenes added.
    """
    key = _complete_month(repo, year, month)
    client = _open(client)
    ensure_hull_flag(late_repo)
    first = pd.Timestamp(year=year, month=month, day=1)
    try:
        ds = index_month(year, month, client)
    except NoScenes:
        catch_up_revisions(repo, late_repo, key, "scene_id")
        return 0
    ds.attrs.pop("incomplete", None)
    ds.attrs.pop("matched", None)
    ds.attrs["note"] = (
        "Scenes published after their month was indexed. time is the arrival (reconcile) time, "
        "scene_time the scene's own time, period the month of the main index it belongs to."
    )
    return append_late(
        repo,
        late_repo,
        ds,
        key,
        first,
        first + pd.offsets.MonthBegin(1),
        "scene_id",
        f"sentinel2 l2a late scenes {key}",
        now=now,
    )


def _overlap(west: float, east: float, query_west: float, query_east: float) -> np.ndarray:
    """Whether boxes ``[west, east]`` (arrays) and ``[query_west, query_east]`` meet mod 360."""
    hit = np.zeros(np.shape(west), dtype=bool)
    for shift in (-360.0, 0.0, 360.0):
        hit |= (east >= query_west + shift) & (west <= query_east + shift)
    return hit


def from_index(
    index: xr.Dataset,
    bbox: Sequence[float],
    start: str | pd.Timestamp | None = None,
    end: str | pd.Timestamp | None = None,
    max_cloud: float = 100.0,
) -> pd.DataFrame:
    """Scenes of a loaded index whose footprint box meets ``bbox`` (west, south, east, north).

    A ``bbox`` with ``west > east`` crosses the antimeridian. Scenes are matched on their stored
    box (the hull vertices are in ``corner_lon``/``corner_lat``). Rows are the index's own
    columns, sorted by time, with ``start`` and ``end`` bounding the time and ``max_cloud`` the
    cloud cover (a scene without a cloud value passes). Pass the main and late stores combined
    (``xr.concat`` along ``time``, then sort) to include reprocessed scenes.
    """
    west, south, east, north = (float(v) for v in bbox)
    if not (-90.0 <= south <= north <= 90.0):
        raise ValueError(f"bad latitude range in {tuple(bbox)}")
    spans = [(west, east)] if west <= east else [(west, 180.0), (-180.0, east)]
    box_west, box_east = index["west"].values, index["east"].values
    hit = np.zeros(box_west.shape, dtype=bool)
    for lo, hi in spans:
        hit |= _overlap(box_west, box_east, lo, hi)
    hit &= (index["north"].values >= south) & (index["south"].values <= north)
    cloud = index["cloud_cover"].values
    hit &= np.isnan(cloud) | (cloud <= max_cloud)
    times = index["time"].values
    if start is not None:
        hit &= times >= np.datetime64(pd.Timestamp(start))
    if end is not None:
        hit &= times < np.datetime64(pd.Timestamp(end))
    chosen = index.isel(time=np.flatnonzero(hit)).drop_vars(["corner_lon", "corner_lat"])
    frame = chosen.reset_coords().to_dataframe()
    return frame.reset_index().rename(columns={"time": "datetime"}).sort_values("datetime")


def main(argv=None) -> None:
    """Append, verify or reconcile the index of every month from ``--start`` to ``--end``.

    The default run appends settled months and MUST go oldest first on an empty store (a month
    older than the store's newest row raises). ``--verify`` writes the id comparison to each
    month's ledger entry; ``--reconcile`` adds scenes published since to the late store.
    """
    import argparse

    from planetary_datasets.config import get_config

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--reconcile", action="store_true")
    args = parser.parse_args(argv)
    repo = get_config().icechunk_repo(STORE_PREFIX)
    late_repo = get_config().icechunk_repo(LATE_PREFIX)
    for month in pd.period_range(args.start, args.end, freq="M"):
        if args.verify:
            fields = verify_month(repo, late_repo, month.year, month.month)
            logger.info(f"sentinel2 l2a verify {month}: {fields}")
        elif args.reconcile:
            added = reconcile_month(repo, late_repo, month.year, month.month)
            logger.info(f"sentinel2 l2a index {month}: {added} late scene(s) added")
        else:
            added = append_month(repo, month.year, month.month)
            logger.info(f"sentinel2 l2a index {month}: {added} scene(s) added")


if __name__ == "__main__":
    main()

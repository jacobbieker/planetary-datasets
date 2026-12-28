"""Landsat Collection 2 Level-2 surface temperature (ST) over named areas of interest.

Source: the Microsoft Planetary Computer's public mirror of the USGS Landsat Collection 2
Level-2 archive (STAC ``landsat-c2-l2``, COGs on ``landsateuwest.blob.core.windows.net``,
Landsat 4/5/7/8/9, 1982 on, anonymous read with a short-lived SAS token from the public
``/api/sas/v1/token`` endpoint; no account). The USGS original (``s3://usgs-landsat``) is
requester-pays, and there is no Source Cooperative or dynamical.org copy (full catalogue
checked 2026-12-22), so each area is materialised once at 30 m: a scene archive cannot be
referenced virtually because the SAS token expires.

One store per area, ``bkr/obs/urban/landsat_st/<area>.icechunk``, on the area's UTM grid at 30 m
(scenes in another zone are warped, nearest neighbour), appended along ``time``:

- ``st(time, y, x)``: uint16 ST_B10 (``lwir11``; ``lwir`` for Landsat 4/5/7) with CF
  ``scale_factor`` 0.00341802 and ``add_offset`` 149 (kelvin), 0 = fill;
- ``qa_pixel(time, y, x)``: uint16 QA_PIXEL bit field (cloud bit 3, cloud shadow bit 4,
  dilated cloud bit 1, snow bit 5), for the reader's own masking; helper
  :func:`clear_mask`;
- per time: ``scene_id``, ``platform``, ``cloud_cover`` (percent, scene).

Licence: Landsat data from the USGS are in the public domain; USGS asks for the citation
"Landsat Collection 2 Level-2 courtesy of the U.S. Geological Survey".

    python -m planetary_datasets.providers.landsat_st --area london --bbox -0.6 51.3 0.4 51.75 \
        --start 2013-04-01 --end 2026-12-01 --max-cloud 40
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import math

import numpy as np
import xarray as xr
from loguru import logger

STAC = "https://planetarycomputer.microsoft.com/api/stac/v1"
SAS = "https://planetarycomputer.microsoft.com/api/sas/v1/token/landsateuwest/landsat-c2"
USER_AGENT = "planetary-datasets (landsat-st)"
LICENSE = "Public domain (USGS Landsat data policy)"
ATTRIBUTION = "Landsat Collection 2 Level-2 courtesy of the U.S. Geological Survey"
SCALE, OFFSET = 0.00341802, 149.0
RES = 30.0
CLOUD_BITS = (1, 3, 4)  # dilated cloud, cloud, cloud shadow


def store_prefix(area: str) -> str:
    return f"bkr/obs/urban/landsat_st/{area}.icechunk"


@dataclasses.dataclass(frozen=True)
class Scene:
    id: str
    time: dt.datetime
    platform: str
    cloud: float
    st_href: str
    qa_href: str


@dataclasses.dataclass(frozen=True)
class Area:
    """A UTM grid at 30 m covering a lon/lat box."""

    name: str
    epsg: int
    x0: float  # west edge, m
    y0: float  # north edge, m
    width: int
    height: int

    @property
    def transform(self):
        from rasterio.transform import from_origin

        return from_origin(self.x0, self.y0, RES, RES)


def utm_epsg(lon: float, lat: float) -> int:
    return (32600 if lat >= 0 else 32700) + int((lon + 180) // 6) + 1


def make_area(name: str, bbox) -> Area:
    """Area on the UTM zone of the box centre, edges snapped outward to the 30 m grid."""
    from pyproj import Transformer

    w, s, e, n = bbox
    epsg = utm_epsg((w + e) / 2, (s + n) / 2)
    tr = Transformer.from_crs(4326, epsg, always_xy=True)
    xs, ys = zip(*(tr.transform(x, y) for x in (w, e) for y in (s, n)))
    x0, x1 = math.floor(min(xs) / RES) * RES, math.ceil(max(xs) / RES) * RES
    y0, y1 = math.ceil(max(ys) / RES) * RES, math.floor(min(ys) / RES) * RES
    return Area(name, epsg, x0, y0, round((x1 - x0) / RES), round((y0 - y1) / RES))


def search(bbox, start, end, max_cloud: float = 100.0, post=None) -> list[Scene]:
    """Level-2 scenes touching ``bbox`` between ``start`` and ``end`` with an ST asset, oldest first."""
    import requests

    post = post or (
        lambda url, body: requests.post(
            url, json=body, headers={"User-Agent": USER_AGENT}, timeout=120
        ).json()
    )
    body = {
        "collections": ["landsat-c2-l2"],
        "bbox": list(bbox),
        "datetime": f"{start}/{end}",
        "query": {"eo:cloud_cover": {"lte": max_cloud}},
        "limit": 200,
    }
    out, url = [], f"{STAC}/search"
    while True:
        page = post(url, body)
        for f in page["features"]:
            a = f["assets"]
            key = "lwir11" if "lwir11" in a else "lwir" if "lwir" in a else None
            if key is None or "qa_pixel" not in a:
                continue
            p = f["properties"]
            out.append(
                Scene(
                    f["id"], dt.datetime.fromisoformat(p["datetime"].replace("Z", "+00:00")).replace(tzinfo=None),
                    p["platform"], float(p.get("eo:cloud_cover", np.nan)), a[key]["href"], a["qa_pixel"]["href"],
                )
            )  # fmt: skip
        nxt = next((link for link in page.get("links", []) if link.get("rel") == "next"), None)
        if not nxt:
            break
        url, body = nxt["href"], nxt.get("body", body)
    return sorted(out, key=lambda s: s.time)


def sas_token() -> str:
    import requests

    r = requests.get(SAS, headers={"User-Agent": USER_AGENT}, timeout=60)
    r.raise_for_status()
    return r.json()["token"]


class Signer:
    """Appends a SAS token to a URL, fetching a new one before the old (~45 min) expires."""

    def __init__(self, ttl: float = 1500.0):
        self.ttl, self._token, self._at = ttl, "", 0.0

    def __call__(self, url: str) -> str:
        import time

        if not self._token or time.time() - self._at > self.ttl:
            self._token, self._at = sas_token(), time.time()
        return f"{url}?{self._token}"


def read_window(href: str, area: Area) -> np.ndarray:
    """Read one asset onto the area's grid (warped, nearest) as uint16, 0 outside."""
    import rasterio
    from rasterio.enums import Resampling
    from rasterio.vrt import WarpedVRT

    with rasterio.open(href) as src, WarpedVRT(
        src, crs=f"EPSG:{area.epsg}", transform=area.transform, width=area.width, height=area.height,
        resampling=Resampling.nearest, src_nodata=None,
        nodata=None, dtype="uint16",
    ) as vrt:  # fmt: skip
        return vrt.read(1)


def clear_mask(qa: np.ndarray) -> np.ndarray:
    """True where QA_PIXEL flags no cloud, cloud shadow or dilated cloud."""
    return (qa & sum(1 << b for b in CLOUD_BITS)) == 0


def scene_dataset(scene: Scene, area: Area, sign=lambda u: u) -> xr.Dataset:
    dn = read_window(sign(scene.st_href), area)
    st = np.where(dn > 0, dn * np.float32(SCALE) + np.float32(OFFSET), np.nan).astype("float32")
    qa = read_window(sign(scene.qa_href), area)
    return xr.Dataset(
        {
            "st": (("time", "y", "x"), st[None]),
            "qa_pixel": (("time", "y", "x"), qa[None]),
            "scene_id": ("time", np.array([scene.id])),
            "platform": ("time", np.array([scene.platform])),
            "cloud_cover": ("time", np.array([scene.cloud], dtype="float32")),
        },
        coords={"time": [np.datetime64(scene.time, "ns")]},
    )


def base_dataset(area: Area) -> xr.Dataset:
    """Coordinates and attributes of the store, written once."""
    ds = xr.Dataset(
        coords={
            "y": ("y", area.y0 - (np.arange(area.height) + 0.5) * RES, {"units": "m", "standard_name": "projection_y_coordinate"}),
            "x": ("x", area.x0 + (np.arange(area.width) + 0.5) * RES, {"units": "m", "standard_name": "projection_x_coordinate"}),
        },
        attrs={
            "title": f"Landsat Collection 2 Level-2 surface temperature, {area.name}",
            "source": "USGS Landsat Collection 2 Level-2 via the Microsoft Planetary Computer",
            "source_url": "https://planetarycomputer.microsoft.com/dataset/landsat-c2-l2",
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "crs": f"EPSG:{area.epsg}",
            "Conventions": "CF-1.8",
        },
    )  # fmt: skip
    return ds


ENCODING = {
    "st": {"dtype": "uint16", "scale_factor": SCALE, "add_offset": OFFSET, "_FillValue": 0, "chunks": (1, 512, 512)},
    "qa_pixel": {"dtype": "uint16", "chunks": (1, 512, 512)},
}  # fmt: skip


def stored_ids(repo) -> set[str]:
    import zarr

    from planetary_datasets.common.store import has_committed_data

    if not has_committed_data(repo):
        return set()
    arr = zarr.open_group(repo.readonly_session("main").store, mode="r")["scene_id"]
    return set(map(str, arr[:]))


def run(repo, area: Area, scenes, sign=lambda u: u, batch: int = 8) -> int:
    """Append scenes not yet stored, ``batch`` per commit; returns scenes written."""
    from planetary_datasets.common.store import has_committed_data

    have = stored_ids(repo)
    todo = [s for s in scenes if s.id not in have]
    n = 0
    for i in range(0, len(todo), batch):
        parts = []
        for s in todo[i : i + batch]:
            try:
                parts.append(scene_dataset(s, area, sign))
            except Exception as e:
                logger.warning(f"{s.id}: {type(e).__name__}: {e}")
        if not parts:
            continue
        ds = xr.concat(parts, "time")
        session = repo.writable_session("main")
        base = base_dataset(area)
        ds.attrs = base.attrs
        if not has_committed_data(repo):
            ds = ds.assign_coords(x=base.x, y=base.y)
            ds.to_zarr(session.store, mode="w", encoding=ENCODING, consolidated=False)
        else:
            ds.drop_vars(["x", "y"], errors="ignore").to_zarr(
                session.store, append_dim="time", consolidated=False
            )
        session.commit(f"Landsat ST {parts[0].time.values[0]}..{parts[-1].time.values[0]}")
        n += len(parts)
    return n


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--area", required=True)
    p.add_argument("--bbox", type=float, nargs=4, metavar=("W", "S", "E", "N"), required=True)
    p.add_argument("--start", default="1982-08-22")
    p.add_argument("--end", default=dt.date.today().isoformat())
    p.add_argument("--max-cloud", type=float, default=40.0)
    a = p.parse_args(argv)
    from planetary_datasets.config import get_config

    area = make_area(a.area, a.bbox)
    scenes = search(a.bbox, a.start, a.end, a.max_cloud)
    n = run(get_config().icechunk_repo(store_prefix(a.area)), area, scenes, Signer())
    logger.info(f"{n} scenes written of {len(scenes)} found")


if __name__ == "__main__":
    main()

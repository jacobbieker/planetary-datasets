r"""GOES-R ABI fire detections (``ABI-L2-FDC*``) as points in the shared fire layout.

The ABI Fire/Hot Spot Characterization product flags fire pixels on the 2 km ABI grid in
every scan: the full disk every 10 minutes (``FDCF``), CONUS (GOES-East) or PACUS
(GOES-West) every 5 (``FDCC``). The virtual stores of the whole grids
(:mod:`planetary_datasets.providers.virtualized.goes_l2`, ``fdc_f``/``fdc_c``) keep every
pixel; this module keeps only the fire pixels, as rows in the detections layout of
:mod:`planetary_datasets.fire.schema`, so they compare directly with VIIRS, MODIS and the
other detection sources::

    bkr/obs/fire/detections/goes19_fdc_f.icechunk     full disk
    bkr/obs/fire/detections/goes19_fdc_c.icechunk     CONUS / PACUS

A pixel is kept when its fire mask is one of the fire categories (10-15, and the
temporally filtered 30-35). The common ``confidence`` is: good, saturated and high
probability fire -- high; medium probability -- nominal; low probability and cloud
contaminated -- low. ``confidence_native`` keeps the mask code. ``frp`` is ``Power``
(MW), ``fire_temperature`` ``Temp`` (K), ``fire_area`` ``Area`` (m²), NaN where the
product could not characterise the fire. ``time`` is the scan's midpoint (the file's
``t``); positions are pixel centres from the fixed grid, and ``pixel_width_km``/
``pixel_height_km`` the pixel's east-west and north-south extent on the ellipsoid there
(2 km at the sub-satellite point, growing toward the limb). ``day_night`` is from the
solar zenith angle at the pixel (day below 85°).

Each UTC day is one partition, recorded in the store's ledger; the last week first,
newest first, then the backlog oldest first. Files are parsed in worker processes;
call :func:`main` from behind an ``if __name__ == "__main__":`` guard.

    python -m planetary_datasets.providers.fire.goes_fdc --satellite 19 --follow
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Sequence

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.config import get_config
from planetary_datasets.fire import schema, store
from planetary_datasets.providers import goes_l2_points
from planetary_datasets.providers.virtualized.goes_l2 import (
    SATELLITES,
    SETTLE,
    _children,
    order_days,
    scan_start,
    source_store,
)

#: Mask codes of fire pixels, and their common confidence.
FIRE_CODES = {
    10: "high",  # good fire pixel
    11: "high",  # saturated fire pixel
    12: "low",  # cloud contaminated
    13: "high",  # high probability
    14: "nominal",  # medium probability
    15: "low",  # low probability
}
FIRE_CODES.update({code + 20: conf for code, conf in FIRE_CODES.items()})  # temporally filtered
SECTORS = {"F": "FDCF", "C": "FDCC"}
DOWNLOAD_WORKERS = 16
#: Solar zenith angle below which a pixel is in daylight, degrees.
DAY_ZENITH = 85.0


def source_name(satellite: int, sector: str) -> str:
    """The fire store's source name, e.g. ``goes19_fdc_f``."""
    return f"goes{satellite}_fdc_{sector.lower()}"


# ------------------------------------------------------------------------------ parse


def _geos(proj_attrs: dict):
    import pyproj

    h = float(proj_attrs["perspective_point_height"])
    crs = pyproj.CRS.from_dict(
        {
            "proj": "geos",
            "h": h,
            "lon_0": float(proj_attrs["longitude_of_projection_origin"]),
            "a": float(proj_attrs["semi_major_axis"]),
            "b": float(proj_attrs["semi_minor_axis"]),
            "sweep": str(proj_attrs.get("sweep_angle_axis", "x")),
        }
    )
    return pyproj.Transformer.from_crs(crs, "EPSG:4326", always_xy=True), h


def _attr(value):
    if isinstance(value, bytes):
        return value.decode()
    if isinstance(value, np.ndarray) and value.size == 1:
        value = value.item()
    return value.decode() if isinstance(value, bytes) else value


def _scaled(var, index) -> np.ndarray:
    raw = var[...][index] if index is not None else var[...]
    fill = var.attrs.get("_FillValue")
    out = raw.astype("float64")
    if fill is not None:
        out[raw == np.asarray(fill).item()] = np.nan
    scale = var.attrs.get("scale_factor")
    offset = var.attrs.get("add_offset")
    if scale is not None:
        out = out * float(np.asarray(scale).item())
    if offset is not None:
        out = out + float(np.asarray(offset).item())
    return out


def solar_zenith(when: np.datetime64, lat: np.ndarray, lon: np.ndarray) -> np.ndarray:
    """Solar zenith angle in degrees (NOAA's low-precision formulae, well under 1°)."""
    t = pd.Timestamp(when)
    doy = t.dayofyear
    hour = t.hour + t.minute / 60 + t.second / 3600
    g = 2 * np.pi / 365 * (doy - 1 + (hour - 12) / 24)
    decl = (
        0.006918
        - 0.399912 * np.cos(g)
        + 0.070257 * np.sin(g)
        - 0.006758 * np.cos(2 * g)
        + 0.000907 * np.sin(2 * g)
        - 0.002697 * np.cos(3 * g)
        + 0.00148 * np.sin(3 * g)
    )
    eqtime = 229.18 * (
        0.000075
        + 0.001868 * np.cos(g)
        - 0.032077 * np.sin(g)
        - 0.014615 * np.cos(2 * g)
        - 0.040849 * np.sin(2 * g)
    )
    solar_time = hour * 60 + eqtime + 4 * np.asarray(lon)
    hour_angle = np.radians(solar_time / 4 - 180)
    phi = np.radians(np.asarray(lat))
    cos_z = np.sin(phi) * np.sin(decl) + np.cos(phi) * np.cos(decl) * np.cos(hour_angle)
    return np.degrees(np.arccos(np.clip(cos_z, -1, 1)))


def read_file(body: bytes, key: str) -> pd.DataFrame:
    """The fire pixels of one FDC file as detection rows (may be empty)."""
    import h5py
    from pyproj import Geod

    with h5py.File(io.BytesIO(body), "r") as f:
        mask = f["Mask"][...]
        fire = np.isin(mask, list(FIRE_CODES))
        rows, cols = np.nonzero(fire)
        t_var = f["t"]
        epoch = pd.Timestamp("2000-01-01 12:00:00")
        when = epoch + pd.to_timedelta(float(np.asarray(t_var[...]).item()), unit="s")
        if not rows.size:
            return pd.DataFrame({"time": pd.Series([], dtype="datetime64[ns]")})
        x = _scaled(f["x"], cols)
        y = _scaled(f["y"], rows)
        dx = abs(float(np.asarray(f["x"].attrs["scale_factor"]).item()))
        dy = abs(float(np.asarray(f["y"].attrs["scale_factor"]).item()))
        proj = {k: _attr(v) for k, v in f["goes_imager_projection"].attrs.items()}
        index = (rows, cols)
        power = _scaled(f["Power"], index)
        temp = _scaled(f["Temp"], index)
        area = _scaled(f["Area"], index)
    to_lonlat, h = _geos(proj)
    lon, lat = to_lonlat.transform(x * h, y * h)
    west, _ = to_lonlat.transform((x - dx / 2) * h, y * h)
    east, _ = to_lonlat.transform((x + dx / 2) * h, y * h)
    _, north = to_lonlat.transform(x * h, (y + dy / 2) * h)
    _, south = to_lonlat.transform(x * h, (y - dy / 2) * h)
    geod = Geod(ellps="WGS84")
    _, _, width = geod.inv(west, lat, east, lat)
    _, _, height = geod.inv(lon, south, lon, north)
    codes = mask[rows, cols]
    zenith = solar_zenith(np.datetime64(when), lat, lon)
    platform = schema.PLATFORMS[f"goes_{int(key.split('_G')[1][:2])}"]
    frame = pd.DataFrame(
        {
            "time": np.full(rows.size, np.datetime64(when, "ns")),
            "latitude": lat,
            "longitude": lon,
            "pixel_width_km": np.abs(width) / 1000,
            "pixel_height_km": np.abs(height) / 1000,
            "frp": power,
            "fire_temperature": temp,
            "fire_area": area,
            "confidence": [schema.CONFIDENCE[FIRE_CODES[int(c)]] for c in codes],
            "confidence_native": codes.astype("int16"),
            "platform": platform,
            "day_night": (zenith < DAY_ZENITH).astype("int8"),
        }
    )
    # Pixels off the Earth's disc have no position; the mask never flags them as fire,
    # but a corrupt file could.
    return frame[np.isfinite(frame["latitude"]) & np.isfinite(frame["longitude"])]


def _read_safely(item: tuple[str, bytes]) -> pd.DataFrame | str:
    key, body = item
    try:
        return read_file(body, key)
    except Exception as exc:  # noqa: BLE001 - reported by the caller
        return f"{type(exc).__name__}: {exc}"


# ------------------------------------------------------------------------------ write


def _day_keys(src, satellite: int, sector: str, day: dt.date) -> list[str]:
    import obstore

    prefix = f"ABI-L2-{SECTORS[sector]}/{day:%Y}/{day.timetuple().tm_yday:03d}/"
    keys = []
    for batch in obstore.list(src, prefix=prefix):
        keys += [o["path"] for o in batch if o["path"].endswith(".nc")]
    return sorted(keys, key=scan_start)


def available_days(src, sector: str) -> list[dt.date]:
    """Every day the sector has a folder for in the NOAA bucket."""
    days = []
    for year in _children(src, f"ABI-L2-{SECTORS[sector]}/"):
        if not year.isdigit() or int(year) < 2017:
            continue
        for doy in _children(src, f"ABI-L2-{SECTORS[sector]}/{year}/"):
            if doy.isdigit():
                days.append(dt.date(int(year), 1, 1) + dt.timedelta(int(doy) - 1))
    return days


def write_day(satellite: int, sector: str, day: dt.date, repo, src=None) -> int:
    """One day's fire pixels into the store; the number of detections written."""
    import obstore

    src = src or source_store(SATELLITES[satellite])
    keys = _day_keys(src, satellite, sector, day)
    with ThreadPoolExecutor(DOWNLOAD_WORKERS) as pool:
        bodies = list(pool.map(lambda k: (k, bytes(obstore.get(src, k).bytes())), keys))
    parsed = goes_l2_points._parse(bodies, read=_read_safely)
    frames = []
    for (key, _), result in zip(bodies, parsed):
        if isinstance(result, str):
            logger.warning(f"{source_name(satellite, sector)}: left out {key}: {result}")
            continue
        frames.append(result)
    frame = pd.concat([f for f in frames if len(f)], ignore_index=True) if frames else None
    if frame is None or frame.empty:
        frame = pd.DataFrame(
            {
                "time": pd.Series([], dtype="datetime64[ns]"),
                "latitude": [],
                "longitude": [],
                "platform": pd.Series([], dtype="int8"),
            }
        )
    ds = schema.detections_dataset(frame, source_name(satellite, sector))
    ds.attrs.update(
        title=f"GOES-{satellite} ABI fire detections ({SECTORS[sector]}), fire pixels only",
        source_product=f"s3://{SATELLITES[satellite]}/ABI-L2-{SECTORS[sector]}/",
        files_read=len(keys),
    )
    if store.write(repo, ds, day.isoformat(), source_name(satellite, sector)):
        logger.info(
            f"{source_name(satellite, sector)} {day}: {len(keys)} file(s), "
            f"{ds.sizes['detection']:,} detection(s)"
        )
        return ds.sizes["detection"]
    return 0


def run(satellite: int, sector: str, config=None, now: dt.datetime | None = None) -> int:
    """Write every settled day not yet in the store; detections written."""
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    repo = store.repo("detections", source_name(satellite, sector), config)
    done = store.written(repo)
    src = source_store(SATELLITES[satellite])
    days = [
        d
        for d in available_days(src, sector)
        if d.isoformat() not in done
        and dt.datetime.combine(d, dt.time()) + dt.timedelta(days=1) + SETTLE <= now
    ]
    total = 0
    for day in order_days(days, now.date()):
        try:
            total += write_day(satellite, sector, day, repo, src)
        except Exception as exc:  # noqa: BLE001 - one bad day must not stop the lane
            logger.exception(f"{source_name(satellite, sector)} {day}: {type(exc).__name__}: {exc}")
    return total


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: one pass over every sector, or ``--follow`` hourly."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--satellite", type=int, required=True, choices=sorted(SATELLITES))
    parser.add_argument("--sectors", default="F,C")
    parser.add_argument("--follow", action="store_true", help="keep passing, hourly")
    args = parser.parse_args(argv)
    config = get_config()
    while True:
        for sector in args.sectors.split(","):
            written = run(args.satellite, sector, config)
            logger.info(
                f"{source_name(args.satellite, sector)}: pass done, {written:,} detection(s)"
            )
        if not args.follow:
            return 0
        goes_l2_points.release_between_passes(f"goes{args.satellite} fdc")
        for _ in range(6):  # an hour, saying so every ten minutes for the box's stall guard
            time.sleep(600)
            logger.info(f"goes{args.satellite} fdc: waiting for the next pass")


if __name__ == "__main__":
    sys.exit(main())

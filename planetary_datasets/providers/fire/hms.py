"""NOAA Hazard Mapping System (HMS) fire points and smoke polygons, in the shared fire layout.

NOAA OSPO's HMS has analysts review satellite fire detections (VIIRS, MODIS, GOES, and
before 2012 AVHRR) and draw the extent of smoke plumes seen in GOES imagery, every day
since 2003 (fire points) and 2005 (smoke). The daily files are final once published:

* Fire points, ``bkr/obs/fire/detections/hms_fire.icechunk``: one row a detection.
  ``time`` is the observation time (``YearDay`` and ``Time``, UTC). ``frp`` is NaN where
  the file has -999. ``platform`` is set for the spacecraft the shared layout names and
  0 for the rest (AVHRR, GOES East/West, which the layout has no one code for); the
  source's own ``Satellite`` and ``Method`` strings are kept as ``src_satellite`` and
  ``src_method`` (VIIRS, MODIS, NGFS, FDC, ABBA, FIMMA, ANALYSIS), and ``Ecosystem`` as
  ``src_ecosystem``. ``confidence`` is not given (nominal, native -1): an analyst has
  accepted every point.
* Smoke polygons, ``bkr/obs/fire/smoke/hms_smoke.icechunk`` (the perimeter layout, see
  :func:`planetary_datasets.fire.schema.smoke_dataset`): ``fire_id`` is
  ``YYYYMMDD-<n>``, the polygon's number in its day's file; ``time`` and ``time_start``
  the start of the analysis window, ``src_end`` its end; ``src_density`` 1, 2, 3 for
  light, medium, heavy (the 5, 16 and 27 ug/m3 classes); ``src_satellite`` the imagery's
  source; ``kind`` extent, ``method`` satellite imagery.

Time order: days are written newest first, in blocks of ``BATCH_DAYS``, so ``time`` rises
within a block but the stores as a whole are not in time order (blockwise descending).
This is accepted: the stores have no coordinate on their append dimension (``detection``
and ``perimeter``; ``time`` is a variable), so ``sort_append_axis`` does not apply.
Readers should select on ``time`` and sort what they read.

Licence: NOAA OSPO data, a US Government work with no use restrictions (NOAA Open Data
Dissemination; https://www.ospo.noaa.gov/products/land/hms.html).

Run, newest first (``--start`` and ``--end`` are dates; both default to today)::

    python -m planetary_datasets.providers.fire.hms --start 2024-01-01 --end 2024-12-31
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import pathlib
import sys
import tempfile
import zipfile
from typing import Sequence

import numpy as np
import pandas as pd
import requests
import shapely
from loguru import logger

from planetary_datasets.config import get_config
from planetary_datasets.fire import schema, store

BASE = "https://satepsanone.nesdis.noaa.gov/pub/FIRE/web/HMS"
FIRE_SOURCE = "hms_fire"
SMOKE_SOURCE = "hms_smoke"
FIRE_START = dt.date(2003, 6, 1)
SMOKE_START = dt.date(2005, 8, 1)
HEADERS = {"User-Agent": "planetary-datasets (hms)"}
INFO = {
    "institution": "NOAA NESDIS OSPO (Hazard Mapping System)",
    "license": "US Government work, no use restrictions (NOAA)",
    "source_url": "https://www.ospo.noaa.gov/products/land/hms.html",
    "attribution": "NOAA NESDIS Office of Satellite and Product Operations, Hazard Mapping System",
}
_PLATFORMS = {
    "SUOMI NPP": "suomi_npp",
    "NOAA 20": "noaa_20",
    "NOAA 21": "noaa_21",
    "MODIS TERRA": "terra",
    "MODIS AQUA": "aqua",
}
DENSITY = {"light": 1, "medium": 2, "heavy": 3}


def fire_url(day: dt.date) -> str:
    """The daily fire-point text file."""
    return f"{BASE}/Fire_Points/Text/{day:%Y/%m}/hms_fire{day:%Y%m%d}.txt"


def smoke_url(day: dt.date) -> str:
    """The daily smoke-polygon shapefile archive."""
    return f"{BASE}/Smoke_Polygons/Shapefile/{day:%Y/%m}/hms_smoke{day:%Y%m%d}.zip"


def _yearday_clock(yearday: pd.Series, clock: pd.Series) -> pd.Series:
    """``YYYYDDD`` and ``HHMM`` as timestamps; NaT where either field is not a valid one.

    Some older files run the clock to 2400 (the end of the day, 00:00 of the next one), which
    a ``%H%M`` parse refuses, so the date and the minutes are added instead. A few older
    rows hold a truncated day (``645``) or an impossible clock; they come back as NaT.
    """
    hhmm = pd.to_numeric(clock.str.strip(), errors="coerce")
    valid = (hhmm >= 0) & (hhmm <= 2400) & (hhmm % 100 < 60)
    minutes = ((hhmm // 100) * 60 + hhmm % 100).where(valid)
    date = pd.to_datetime(yearday.str.strip(), format="%Y%j", errors="coerce")
    return date + pd.to_timedelta(minutes, unit="min")


def _stamp(column: pd.Series) -> pd.Series:
    """``YYYYDDD HHMM`` strings (smoke ``Start`` and ``End``) as timestamps."""
    parts = column.astype("string").str.strip().str.split(r"\s+", n=1, expand=True).reindex(columns=[0, 1])
    return _yearday_clock(parts[0].astype("string"), parts[1].astype("string"))


def parse_fire(body: bytes) -> pd.DataFrame:
    """Fire points as columns of :data:`schema.DETECTION_VARIABLES` (plus ``src_*``)."""
    raw = pd.read_csv(io.BytesIO(body), skipinitialspace=True, dtype=str)
    raw.columns = [c.strip() for c in raw.columns]
    raw = raw.apply(lambda c: c.str.strip())
    if raw.empty:
        return pd.DataFrame(
            {
                "time": pd.Series([], dtype="datetime64[ns]"),
                "latitude": pd.Series([], dtype="float64"),
                "longitude": pd.Series([], dtype="float64"),
                "platform": pd.Series([], dtype="int8"),
            }
        )
    when = _yearday_clock(raw["YearDay"], raw["Time"])
    unreadable = when.isna().to_numpy()
    if unreadable.any():
        logger.warning(
            f"hms: dropping {int(unreadable.sum())} fire row(s) with an invalid YearDay or Time"
        )
        raw, when = (
            raw[~unreadable].reset_index(drop=True),
            when[~unreadable].reset_index(drop=True),
        )
    satellite = (
        raw["Satellite"].str.upper().str.replace("-", " ").str.replace(r"\s+", " ", regex=True)
    )
    platform = satellite.map(lambda s: schema.PLATFORMS[_PLATFORMS[s]] if s in _PLATFORMS else 0)
    frp = pd.to_numeric(raw["FRP"], errors="coerce").to_numpy("float64")
    frp[frp <= -900] = np.nan
    return pd.DataFrame(
        {
            "time": when.to_numpy(dtype="datetime64[ns]"),
            "latitude": raw["Lat"].astype("float64").to_numpy(),
            "longitude": raw["Lon"].astype("float64").to_numpy(),
            "frp": frp.astype("float32"),
            "confidence": np.full(len(raw), schema.CONFIDENCE["nominal"], dtype="int8"),
            "confidence_native": np.full(len(raw), -1, dtype="int16"),
            "platform": platform.to_numpy("int8"),
            "src_satellite": raw["Satellite"].to_numpy(),
            "src_method": raw["Method"].to_numpy(),
            "src_ecosystem": pd.to_numeric(raw["Ecosystem"], errors="coerce")
            .fillna(-1)
            .astype("int16")
            .to_numpy(),
        }
    )


def parse_smoke(path: pathlib.Path, day: dt.date) -> tuple[pd.DataFrame, list]:
    """Smoke rows (shared perimeter columns plus ``src_*``) and their polygons."""
    import pyogrio

    source = f"/vsizip/{path}"
    # on_invalid="fix" (pyogrio >= 0.13) closes unclosed rings but reports nothing. Read once
    # with invalid geometries as None and re-read with the repair only if any were found.
    gdf = pyogrio.read_dataframe(source, on_invalid="ignore")
    unreadable = int(gdf.geometry.isna().sum())
    if unreadable:
        logger.warning(f"hms_smoke {day}: {unreadable} geometries unreadable before repair")
        gdf = pyogrio.read_dataframe(source, on_invalid="fix")
    gdf = gdf.to_crs(4326)
    gdf["geometry"] = shapely.make_valid(gdf.geometry.to_numpy())
    areal = gdf.geometry.geom_type.isin(["Polygon", "MultiPolygon"])
    gdf = gdf[areal & ~gdf.geometry.is_empty].reset_index(drop=True)
    start = _stamp(gdf["Start"])
    end = _stamp(gdf["End"])
    density = gdf["Density"].astype("string").str.strip().str.lower().map(DENSITY)
    if density.isna().any():
        raise ValueError(f"hms_smoke {day}: unknown density {sorted(set(gdf['Density']))}")
    rows = pd.DataFrame(
        {
            "fire_id": [f"{day:%Y%m%d}-{i}" for i in range(len(gdf))],
            "name": gdf["Density"].astype("string").str.strip().to_numpy(dtype=object),
            "time": start.to_numpy(dtype="datetime64[ns]"),
            "time_start": start.to_numpy(dtype="datetime64[ns]"),
            "kind": schema.PERIMETER_KINDS["extent"],
            "method": schema.METHODS["satellite_imagery"],
            "src_end": end.to_numpy(dtype="datetime64[ns]"),
            "src_density": density.to_numpy("int8"),
            "src_satellite": gdf["Satellite"].astype("string").str.strip().to_numpy(dtype=object),
        }
    )
    return rows, list(gdf.geometry)


def get(url: str, session: requests.Session) -> bytes | None:
    """The body of ``url``, or None where the day has no file (404)."""
    response = session.get(url, headers=HEADERS, timeout=120)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return response.content


def is_zip(body: bytes | None) -> bool:
    """Whether ``body`` is a zip archive (a missing day can come back as a web page)."""
    return body is not None and zipfile.is_zipfile(io.BytesIO(body))


def write_fire(days: dict[dt.date, bytes], repo) -> int | None:
    """Fire points of several days in one commit; None if they were already written."""
    parts = [parse_fire(body) for body in days.values()]
    rows = pd.concat([p for p in parts if len(p)] or parts[:1], ignore_index=True)
    ds = schema.detections_dataset(rows, FIRE_SOURCE)
    for name, text in (
        ("src_satellite", "satellite or sensor as named in the HMS file"),
        ("src_method", "HMS detection method (VIIRS, MODIS, NGFS, FDC, ABBA, FIMMA, ANALYSIS)"),
        ("src_ecosystem", "HMS ecosystem class, -1 where not given"),
    ):
        if name in ds:
            ds[name].attrs.update(long_name=text)
    ds.attrs.update(title="NOAA HMS analyst-reviewed fire points", **INFO)
    first, *rest = (d.isoformat() for d in sorted(days))
    if store.write(repo, ds, first, FIRE_SOURCE, also=rest):
        return ds.sizes["detection"]
    return None


def write_smoke(days: dict[dt.date, bytes], repo) -> int | None:
    """Smoke polygons of several days in one commit; None if already written."""
    frames, geoms = [], []
    with tempfile.TemporaryDirectory() as tmp:
        for day, body in sorted(days.items()):
            path = pathlib.Path(tmp) / f"{day:%Y%m%d}.zip"
            path.write_bytes(body)
            rows, shapes = parse_smoke(path, day)
            frames.append(rows)
            geoms.extend(shapes)
    rows = pd.concat(frames, ignore_index=True)
    ds = schema.smoke_dataset(rows, geoms, SMOKE_SOURCE)
    ds["src_density"].attrs.update(long_name="1 light, 2 medium, 3 heavy")
    ds["src_end"].attrs.update(long_name="end of the analysis window")
    ds.attrs.update(title="NOAA HMS analyst-drawn smoke extents", **INFO)
    first, *rest = (d.isoformat() for d in sorted(days))
    if store.write(repo, ds, first, SMOKE_SOURCE, also=rest):
        return ds.sizes["perimeter"]
    return None


#: Days written per commit: one commit for several rewrites the store's last chunks once.
BATCH_DAYS = 30


def run(
    start: dt.date,
    end: dt.date,
    config=None,
    products: Sequence[str] = ("fire", "smoke"),
    session: requests.Session | None = None,
) -> dict[str, int]:
    """Write the days from ``end`` back to ``start`` not yet in the stores; rows written.

    Days are fetched newest first and written :data:`BATCH_DAYS` a commit. A day without
    a file is left out of the ledger and asked for again next time.
    """
    session = session or requests.Session()
    config = config or get_config()
    layers = {
        "fire": (FIRE_SOURCE, "detections", fire_url, write_fire, FIRE_START),
        "smoke": (SMOKE_SOURCE, "smoke", smoke_url, write_smoke, SMOKE_START),
    }
    totals = {}
    for product in products:
        source, layer, url, write, first = layers[product]
        repo = store.repo(layer, source, config)
        done = store.written(repo)
        totals[product] = 0
        pending, day = {}, end
        while day >= max(start, first):
            if day.isoformat() not in done:
                body = get(url(day), session)
                if body is None or (product == "smoke" and not is_zip(body)):
                    logger.info(f"{source} {day}: no file")
                else:
                    pending[day] = body
            day -= dt.timedelta(days=1)
            if pending and (len(pending) >= BATCH_DAYS or day < max(start, first)):
                n = write(pending, repo)
                totals[product] += n or 0
                logger.info(f"{source} {min(pending)} .. {max(pending)}: {n} row(s)")
                pending = {}
    return totals


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy the days between ``--start`` and ``--end``, newest first."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    today = dt.datetime.now(dt.timezone.utc).date()
    parser.add_argument("--start", type=dt.date.fromisoformat, default=today - dt.timedelta(days=7))
    parser.add_argument("--end", type=dt.date.fromisoformat, default=today - dt.timedelta(days=1))
    parser.add_argument("--products", default="fire,smoke")
    args = parser.parse_args(argv)
    print(run(args.start, args.end, products=args.products.split(",")))
    return 0


if __name__ == "__main__":
    sys.exit(main())

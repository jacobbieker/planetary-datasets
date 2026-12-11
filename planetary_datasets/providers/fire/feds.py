r"""NASA FEDS fire perimeters and active fronts every 12 hours, in the shared fire layout.

The Fire Event Data Suite (Chen et al. 2022, ESSD; FEDS algorithm v1.4.1) clusters VIIRS
375 m active-fire detections into fire events and draws each event's perimeter (an alpha
shape around its pixels) and its actively spreading part every 12 hours, for every fire
over about 4 km². Two sources are kept, each with a perimeters and a firelines store::

    bkr/obs/fire/perimeters/feds_conus.icechunk   CONUS archive 2012-2025 (S-NPP), Zenodo
    bkr/obs/fire/firelines/feds_conus.icechunk      record 22921773, one partition a year
    bkr/obs/fire/perimeters/feds_nrt.icechunk     North America from 2025-03 (S-NPP and
    bkr/obs/fire/firelines/feds_nrt.icechunk        NOAA-20), the OGC API on openveda.cloud,
                                                    one partition per 12-hour step

Rows follow :mod:`planetary_datasets.fire.schema`: ``kind`` is ``extent`` (all burned so
far), ``method`` ``satellite_active_fire``, ``fire_id`` ``<region>|<fire id>``,
``area_km2_reported`` FEDS's ``farea``. FEDS's own attributes are kept as ``src_*``:
``src_n_pixels``, ``src_n_newpixels``, ``src_mean_frp`` (MW), ``src_fireline_km``,
``src_perimeter_km``, ``src_duration_days``, ``src_time_label``.

The near-real-time service repeats a fire that did not grow at later steps with the
``t`` of its last growth; the step a row stands for is the last part of its
``primarykey``, which is what is used. Those repeats are filed under that older ``t``,
so ones published after the older step was copied are not picked up; they add no area.

**Times.** FEDS labels its steps by *local solar* date and half-day, not UTC: a VIIRS
detection belongs to ``<local date>T00`` ("AM", local hour before 06 or from 18) or
``<local date>T12`` ("PM"), local hour being UTC plus longitude/15 (``FireIO.
AFP_setampm``). The perimeter at a step therefore shows the fire as the overpasses of
about 01:30 or 13:30 local solar time saw it. ``time`` here is that overpass time in
UTC, from the label and the longitude of the perimeter's representative point::

    time = label + 1 h 30 min - longitude / 15 h

so FEDS compares with other sources on one clock. The label itself is kept as
``src_time_label``. ``time_start`` (archive only, from ``t_st``) is converted the same way.

The archive's fires are post-processed (merges resolved); near-real-time fires can still
be merged or relabelled for :data:`NRT_SETTLE` after a step, so a step is copied only
once that has passed. Licence: CC BY 4.0 (archive); NASA open data (NRT).

    python -m planetary_datasets.providers.fire.feds archive
    python -m planetary_datasets.providers.fire.feds nrt --follow
"""

from __future__ import annotations

import argparse
import pathlib
import sys
import tempfile
import time
from typing import Iterable, Sequence

import numpy as np
import pandas as pd
import requests
from loguru import logger

from planetary_datasets.common.download import download_one
from planetary_datasets.config import get_config
from planetary_datasets.fire import schema, store

ARCHIVE_RECORD = "22921773"
ARCHIVE_URL = "https://zenodo.org/api/records/{record}/files/{name}/content"
ARCHIVE_YEARS = range(2012, 2026)
ARCHIVE_SOURCE = "feds_conus"
NRT_SOURCE = "feds_nrt"
NRT_URL = "https://openveda.cloud/api/features/collections/public.eis_fire_lf_{kind}_nrt/items"
#: The first near-real-time step.
NRT_START = pd.Timestamp("2025-03-06T00:00")
#: FEDS associates detections with a fire for 5 days, so a step can still change (a
#: merge, a new id) that long after; it is copied once this has passed.
NRT_SETTLE = pd.Timedelta(days=6)
#: Features per request: the API answers 500 or more with an internal error.
NRT_PAGE = 200
#: Hours after a step's label of the overpass it describes (01:30 / 13:30 local solar).
OVERPASS_OFFSET = pd.Timedelta(hours=1, minutes=30)

#: FEDS attribute -> shared or src_ column. Both sources' spellings are listed.
_COLUMNS = {
    "farea": "area_km2_reported",
    "n_pixels": "src_n_pixels",
    "n_newpixels": "src_n_newpixels",
    "meanFRP": "src_mean_frp",
    "meanfrp": "src_mean_frp",
    "flinelen": "src_fireline_km",
    "fperim": "src_perimeter_km",
    "duration": "src_duration_days",
}


def overpass_time(labels: Iterable, longitude: np.ndarray) -> np.ndarray:
    """UTC time of the overpass a FEDS step label (local solar date, T00/T12) stands for."""
    local = pd.to_datetime(pd.Series(list(labels))) + OVERPASS_OFFSET
    shift = pd.to_timedelta(np.asarray(longitude, dtype="float64") * 240, unit="s")  # lon/15 h
    return (local - shift).to_numpy("datetime64[ns]")


def _fire_ids(frame: pd.DataFrame) -> list[str]:
    ids = frame["fireID"] if "fireID" in frame.columns else frame["fireid"]
    return [f"{r}|{int(i)}" for r, i in zip(frame["region"], ids)]


def step_labels(gdf) -> pd.Series:
    """Each row's step label, from ``primarykey`` (``region|fire|step``).

    In the near-real-time service a fire that did not grow keeps the ``t`` of its last
    growth on the rows of later steps, so ``t`` alone would date them early.
    """
    if "primarykey" in gdf.columns:
        return gdf["primarykey"].astype(str).str.rsplit("|", n=1).str[-1]
    return gdf["t"].astype(str)


def _representative_lon(geoms) -> np.ndarray:
    return np.array(
        [np.nan if g is None or g.is_empty else g.representative_point().x for g in geoms]
    )


def perimeter_rows(gdf) -> tuple[pd.DataFrame, list]:
    """FEDS perimeters (a GeoDataFrame, any CRS) as shared-layout columns and polygons."""
    gdf = gdf.to_crs(4326) if gdf.crs is not None else gdf
    gdf = gdf[gdf.geometry.notna() & ~gdf.geometry.is_empty].reset_index(drop=True)
    geoms = list(gdf.geometry)
    lon = _representative_lon(geoms)
    labels = step_labels(gdf)
    frame = pd.DataFrame(
        {
            "fire_id": _fire_ids(gdf),
            "time": overpass_time(labels, lon),
            "kind": schema.PERIMETER_KINDS["extent"],
            "method": schema.METHODS["satellite_active_fire"],
            "src_time_label": labels.to_numpy(),
        }
    )
    if "t_st" in gdf.columns:
        frame["time_start"] = overpass_time(gdf["t_st"], lon)
    for name, column in _COLUMNS.items():
        if name in gdf.columns:
            frame[column] = pd.to_numeric(gdf[name], errors="coerce").to_numpy("float64")
    for column in set(_COLUMNS.values()):
        if column not in frame.columns:
            frame[column] = np.nan
    return frame, geoms


def fireline_rows(gdf) -> tuple[pd.DataFrame, list]:
    """FEDS active fronts as shared-layout columns and lines."""
    gdf = gdf.to_crs(4326) if gdf.crs is not None else gdf
    gdf = gdf[gdf.geometry.notna() & ~gdf.geometry.is_empty].reset_index(drop=True)
    geoms = list(gdf.geometry)
    lon = _representative_lon(geoms)
    labels = step_labels(gdf)
    frame = pd.DataFrame(
        {
            "fire_id": _fire_ids(gdf),
            "time": overpass_time(labels, lon),
            "method": schema.METHODS["satellite_active_fire"],
            "src_time_label": labels.to_numpy(),
        }
    )
    if "t_st" in gdf.columns:
        frame["time_start"] = overpass_time(gdf["t_st"], lon)
    return frame, geoms


def _attrs(ds, source: str, origin: str):
    ds.attrs.update(
        title="NASA Fire Event Data Suite (FEDS) large-fire tracking, 12-hourly",
        source_product=origin,
        references="Chen et al. 2022, ESSD 14:4931; FEDS v1.4.1",
        time_note="time = overpass UTC from FEDS's local-solar step label (src_time_label)",
    )
    return ds


# ----------------------------------------------------------------------------- archive


def write_archive_year(year: int, config=None, temp_dir: pathlib.Path | None = None) -> int:
    """One archive year's perimeters and firelines; rows written."""
    import pyogrio

    written = 0
    for layer, kind, rows, build in (
        ("perimeters", "perimeter", perimeter_rows, schema.perimeters_dataset),
        ("firelines", "fireline", fireline_rows, schema.firelines_dataset),
    ):
        repo = store.repo(layer, ARCHIVE_SOURCE, config)
        if str(year) in store.written(repo):
            continue
        name = f"feds_{year}_lf_{kind}.fgb"
        url = ARCHIVE_URL.format(record=ARCHIVE_RECORD, name=name)
        with tempfile.TemporaryDirectory(dir=temp_dir) as tmp:
            path = download_one(url, pathlib.Path(tmp) / name, retries=5, timeout=600)
            if path is None:
                raise RuntimeError(f"could not download {url}")
            gdf = pyogrio.read_dataframe(path)
        frame, geoms = rows(gdf)
        ds = _attrs(build(frame, geoms, ARCHIVE_SOURCE), ARCHIVE_SOURCE, url)
        if store.write(repo, ds, str(year), f"{ARCHIVE_SOURCE} {layer}"):
            logger.info(f"{ARCHIVE_SOURCE} {layer} {year}: {len(frame):,} row(s)")
            written += len(frame)
    return written


def run_archive(config=None, years: Sequence[int] = ARCHIVE_YEARS) -> int:
    """Every archive year not yet written."""
    return sum(write_archive_year(y, config) for y in years)


# --------------------------------------------------------------------------------- NRT


def nrt_steps(now: pd.Timestamp | None = None) -> list[pd.Timestamp]:
    """Step labels old enough to copy, oldest first."""
    now = now or pd.Timestamp.now(tz="UTC").tz_localize(None)
    return list(pd.date_range(NRT_START, now - NRT_SETTLE, freq="12h"))


def fetch_nrt(kind: str, label: pd.Timestamp, session: requests.Session | None = None):
    """Every feature of one step from the OGC API, as a GeoDataFrame in lon/lat."""
    import geopandas as gpd

    session = session or requests.Session()
    url = NRT_URL.format(kind=kind)
    # Offset paging needs a fixed order: unsorted, pages repeated some features and
    # skipped others.
    params = {"t": label.strftime("%Y-%m-%dT%H:%M:%S"), "limit": NRT_PAGE, "sortby": "primarykey"}
    features = []
    while url:
        for attempt in range(5):
            try:
                response = session.get(url, params=params, timeout=300)
                response.raise_for_status()
                break
            except requests.RequestException:
                if attempt == 4:
                    raise
                time.sleep(2**attempt * 5)
        page = response.json()
        features += page.get("features", [])
        url = next((link["href"] for link in page.get("links", []) if link["rel"] == "next"), None)
        params = None  # the next link carries the query
    if not features:
        return gpd.GeoDataFrame({"t": [], "region": [], "fireid": []}, geometry=[], crs=4326)
    gdf = gpd.GeoDataFrame.from_features(features, crs=4326)
    if "primarykey" in gdf.columns:
        gdf = gdf.drop_duplicates("primarykey").reset_index(drop=True)
    return gdf


def write_nrt_step(label: pd.Timestamp, config=None, session=None) -> int:
    """One 12-hour step's perimeters and firelines; rows written."""
    written = 0
    key = label.strftime("%Y-%m-%dT%H")
    for layer, kind, rows, build in (
        ("perimeters", "perimeter", perimeter_rows, schema.perimeters_dataset),
        ("firelines", "fireline", fireline_rows, schema.firelines_dataset),
    ):
        repo = store.repo(layer, NRT_SOURCE, config)
        if key in store.written(repo):
            continue
        frame, geoms = rows(fetch_nrt(kind, label, session))
        ds = _attrs(build(frame, geoms, NRT_SOURCE), NRT_SOURCE, NRT_URL.format(kind=kind))
        if store.write(repo, ds, key, f"{NRT_SOURCE} {layer}"):
            logger.info(f"{NRT_SOURCE} {layer} {key}: {len(frame):,} row(s)")
            written += len(frame)
    return written


def run_nrt(config=None, now: pd.Timestamp | None = None) -> int:
    """Every settled step not yet written, oldest first."""
    config = config or get_config()
    done = {
        layer: store.written(store.repo(layer, NRT_SOURCE, config))
        for layer in ("perimeters", "firelines")
    }
    session = requests.Session()
    total = 0
    for label in nrt_steps(now):
        key = label.strftime("%Y-%m-%dT%H")
        if all(key in d for d in done.values()):
            continue
        try:
            total += write_nrt_step(label, config, session)
        except Exception as exc:  # noqa: BLE001 - one step must not stop the rest
            logger.exception(f"{NRT_SOURCE} {key}: {type(exc).__name__}: {exc}")
    return total


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: ``archive`` once, or ``nrt`` (``--follow`` re-checks every 6 hours)."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("what", choices=("archive", "nrt"))
    parser.add_argument("--follow", action="store_true")
    args = parser.parse_args(argv)
    config = get_config()
    while True:
        if args.what == "archive":
            written = run_archive(config)
        else:
            written = run_nrt(config)
        logger.info(f"feds {args.what}: pass done, {written:,} row(s)")
        if not args.follow:
            return 0
        for _ in range(36):  # six hours, saying so every ten minutes for the stall guard
            time.sleep(600)
            logger.info(f"feds {args.what}: waiting for the next pass")


if __name__ == "__main__":
    sys.exit(main())

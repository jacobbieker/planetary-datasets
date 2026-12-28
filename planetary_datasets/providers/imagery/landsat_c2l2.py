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

Index store and migration: months are indexed once, oldest first, ``SETTLE`` after they end
(ledger field ``settle_days``), and scenes that appear later go to the late store. A month that
an earlier writer left in the store (rows with no ledger entry, or an entry without
``settle_days``, possibly incomplete and with scenes it skipped) is *adopted*, never raised on:
its rows are counted into a ledger entry marked ``adopted`` and everything the source lists that
the store lacks goes to the late store through
:func:`~planetary_datasets.common.period_index.append_late`. After the code is deployed run
``--reconcile`` once over the whole indexed range so those old-writer skipped and late scenes
land in the late store; then run reconciles monthly and serially.

Environment: ``pystac-client`` and ``rasterio``; no credentials.
"""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.period_index import (
    adopt_period,
    append_late,
    append_period,
    catch_up_revisions,
    has_rows_from,
    read_ledger,
    record_empty,
    to_naive_utc,
    update_ledger,
)
from planetary_datasets.providers.imagery import _cog
from planetary_datasets.providers.imagery._stac import confirmed_items, item_time
from planetary_datasets.providers.imagery.sentinel1_rtc import (
    STAC_URL,
    quiet_gdal,
    sas_token,
    scrub,
)

COLLECTION = "landsat-c2-l2"
ACCOUNT, CONTAINER = "landsateuwest", "landsat-c2"
STORE_PREFIX = "bkr/obs/landsat_c2l2_index.icechunk"
LATE_PREFIX = "bkr/obs/landsat_c2l2_index_late.icechunk"
#: Widths of the text columns; a longer value raises instead of being cut.
WIDTHS = {"scene_id": 40, "platform": 12, "category": 4, "crs": 12, "href": 200}
#: Days after a month ends before it is indexed. PC ``created`` minus acquisition time was a
#: median of 4 to 15 days and at most 16 days on four sampled days (2025-06 to 2026-12), with a
#: 134-day case on 2026-06-10; later scenes go through :func:`reconcile_month`.
SETTLE = pd.Timedelta(days=20)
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


def _rows(items, keep_incomplete: bool = False) -> tuple[list[dict], int]:
    """One row per scene id (repeats are dropped).

    A scene without a projection, a footprint or any band is left out, and counted, when
    ``keep_incomplete`` is false (the reader needs all three); with it true the scene is kept
    with empty fields and only counted. Returns the rows and that count.
    """
    rows, seen, incomplete = [], set(), 0
    for item in items:
        if item.id in seen:
            continue
        seen.add(item.id)
        props = item.properties
        bands = [b for b in BANDS if b in item.assets]
        complete = bool(props.get("proj:code") and bands and item.geometry is not None)
        if not complete:
            incomplete += 1
            if not keep_incomplete:
                continue
        ring = item.geometry["coordinates"][0][:4] if item.geometry is not None else []
        ring = [*ring, *[(np.nan, np.nan)] * (4 - len(ring))]
        west, south, east, north = item.bbox if item.bbox else [np.nan] * 4
        rows.append(
            {
                "id": item.id,
                "datetime": item_time(item),
                "west": west,
                "south": south,
                "east": east,
                "north": north,
                "corner_lon": [float(p[0]) for p in ring],
                "corner_lat": [float(p[1]) for p in ring],
                "crs": props.get("proj:code") or "",
                "platform": props.get("platform"),
                "wrs_path": int(props.get("landsat:wrs_path", -1)),
                "wrs_row": int(props.get("landsat:wrs_row", -1)),
                "cloud_cover": _number(props.get("eo:cloud_cover")),
                "cloud_cover_land": _number(props.get("landsat:cloud_cover_land")),
                "sun_elevation": _number(props.get("view:sun_elevation")),
                "off_nadir": _number(props.get("view:off_nadir")),
                "category": props.get("landsat:collection_category"),
                **{f"href_{b}": item.assets[b].href for b in bands},
            }
        )
    return rows, incomplete


class NoScenes(Exception):
    """The service lists no scene for the month."""


def _fit(values, name: str) -> np.ndarray:
    """``values`` as fixed-width text; a value longer than the column raises ``ValueError``."""
    width = WIDTHS[name]
    array = np.asarray(values).astype(str)
    longest = max((len(v) for v in array), default=0)
    if longest > width:
        raise ValueError(f"a {name} value is {longest} characters, longer than the {width} column")
    return array.astype(f"<U{width}")


def _number(value) -> float:
    """``value`` as a float; a missing property becomes NaN."""
    return np.nan if value is None else float(value)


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
    listing = confirmed_items(
        client, COLLECTION, first, first + pd.offsets.MonthBegin(1), page=page
    )
    rows, incomplete = _rows(listing.items, keep_incomplete=True)
    frame = _frame(rows)
    check = {
        "matched": listing.matched,
        "count_check": listing.count_check,
        "pass_counts": listing.pass_counts,
    }
    if frame.empty:
        raise NoScenes(f"no Landsat scenes in {year}-{month:02d}", check)
    time_values = to_naive_utc(frame["datetime"]).dt.floor("s").to_numpy("datetime64[ns]")
    ds = xr.Dataset(
        {
            "scene_id": ("time", _fit(frame["id"], "scene_id")),
            "platform": ("time", _fit(frame["platform"].fillna(""), "platform")),
            "category": ("time", _fit(frame["category"].fillna(""), "category")),
            "crs": ("time", _fit(frame["crs"], "crs")),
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
                    _fit(
                        frame.get(f"href_{b}", pd.Series("", index=frame.index)).fillna(""),
                        "href",
                    ),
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
        "incomplete": incomplete,
        **check,
    }
    return ds


def _adopt_legacy(repo, year: int, month: int, now: pd.Timestamp) -> bool:
    """Adopt a settled month an earlier writer left behind; True if its late scenes are pending.

    A legacy month has stored rows but no ledger entry, or an entry without ``settle_days``
    (written before the settle rule, possibly marked incomplete), or no rows at all while the
    store already holds later rows (a hole the earlier writer left, adopted as 0 rows). The
    adopted entry carries ``pending_late`` until :func:`reconcile_month` has put the scenes
    the store lacks into the late store, so a crash in between is resumed, never skipped. A
    month that has not settled is not adopted.
    """
    key = f"{year}-{month:02d}"
    first = pd.Timestamp(year=year, month=month, day=1)
    end = first + pd.offsets.MonthBegin(1)
    entry = read_ledger(repo).get(key)
    if entry is not None and "settle_days" in entry:
        return bool(entry.get("pending_late"))
    if now < end + SETTLE:
        return False
    return adopt_period(
        repo,
        key,
        "scene_id",
        first,
        end,
        SETTLE,
        now,
        {"settle_days": SETTLE.days, "pending_late": True},
        force=has_rows_from(repo, end),
    )


def append_month(repo, year: int, month: int, client=None, now=None, late_repo=None) -> int:
    """Append one month of the index once it has settled; a scene is never left out.

    A month is indexed only ``SETTLE`` after it ended, so it is complete when written; an
    earlier month is left for a later run (0 is returned). Rows go in through
    :func:`~planetary_datasets.common.period_index.append_period` with ``late="raise"``: a scene
    older than the store's newest row raises instead of being counted and dropped. Scenes that
    lack a projection, a footprint or a band are indexed with empty fields and counted per month
    as ``incomplete`` in the store attribute ``periods``. A month the service lists nothing for
    (confirmed by a second count) is recorded as empty. Scenes published after the month was
    indexed are added by :func:`reconcile_month`.

    A month left by an earlier writer (see the module notes) is adopted and its missing scenes
    go to ``late_repo`` (required then) instead of raising.

    Returns:
        Scenes added.
    """
    first = pd.Timestamp(year=year, month=month, day=1)
    end = first + pd.offsets.MonthBegin(1)
    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    if now < end + SETTLE:
        logger.info(f"landsat c2l2: {year}-{month:02d} has not settled yet")
        return 0
    if _adopt_legacy(repo, year, month, now):
        if late_repo is None:
            raise ValueError(f"{year}-{month:02d} was left by an earlier writer; pass late_repo")
        return reconcile_month(repo, late_repo, year, month, client, now)
    done = read_ledger(repo).get(f"{year}-{month:02d}")
    if done and done.get("complete") and "settle_days" in done and not done.get("pending_late"):
        return 0
    try:
        ds = index_month(year, month, client)
    except NoScenes as caught:
        logger.info(f"landsat c2l2: no scenes in {year}-{month:02d}")
        record_empty(repo, f"{year}-{month:02d}", end, now=now, settle=SETTLE)
        check = caught.args[1] if len(caught.args) > 1 else {}
        update_ledger(
            repo,
            f"{year}-{month:02d}",
            {"settle_days": SETTLE.days, **check},
            f"landsat c2l2 index {year}-{month:02d} empty",
        )
        return 0
    incomplete = ds.attrs.pop("incomplete")
    check = {k: ds.attrs.pop(k) for k in ("matched", "count_check", "pass_counts")}
    return append_period(
        repo,
        ds,
        f"{year}-{month:02d}",
        end,
        "scene_id",
        f"landsat c2l2 index {year}-{month:02d}",
        period_start=first,
        settle=SETTLE,
        now=now,
        extra={"incomplete": int(incomplete), "settle_days": SETTLE.days, **check},
        late="raise",
    )


def reconcile_month(repo, late_repo, year: int, month: int, client=None, now=None) -> int:
    """Add the scenes of an indexed month that the source lists now and the index lacks.

    Landsat scenes are published up to about two weeks after acquisition and a few months later
    when reprocessed. The new rows go to ``late_repo`` (arrival time on its ``time`` axis, see
    :func:`~planetary_datasets.common.period_index.append_late`) with a ``revisions`` note on the
    month's ledger entry; the main store is not touched. A month left by an earlier writer is
    adopted first (its skipped and late scenes land here too). Run it monthly and serially.

    Raises:
        ValueError: The month was never indexed or is not complete.

    Returns:
        Late scenes added.
    """
    key = f"{year}-{month:02d}"
    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    pending = _adopt_legacy(repo, year, month, now)
    entry = read_ledger(repo).get(key)
    if entry is None or not entry.get("complete"):
        raise ValueError(f"{key} is not indexed and complete; run the append first")
    first = pd.Timestamp(year=year, month=month, day=1)
    try:
        ds = index_month(year, month, client)
    except NoScenes as caught:
        catch_up_revisions(repo, late_repo, key, "scene_id")
        if pending:
            _finish_adoption(repo, key, caught.args[1] if len(caught.args) > 1 else {})
        return 0
    check = {name: ds.attrs.pop(name) for name in ("matched", "count_check", "pass_counts")}
    ds.attrs.pop("incomplete")
    ds.attrs["note"] = (
        "Scenes published after their month was indexed. time is the arrival (reconcile) time, "
        "scene_time the scene's own time, period the month of the main index it belongs to."
    )
    added = append_late(
        repo,
        late_repo,
        ds,
        key,
        first,
        first + pd.offsets.MonthBegin(1),
        "scene_id",
        f"landsat c2l2 late scenes {key}",
        now=now,
    )
    if pending:
        _finish_adoption(repo, key, check)
    return added


def _finish_adoption(repo, key: str, check: dict) -> None:
    """Clear ``pending_late`` once the month's scenes are in the late store; keep the check."""
    update_ledger(repo, key, {**check, "pending_late": False}, f"landsat c2l2 {key} adoption done")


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
    if pd.isna(scene.get("crs")) or not scene.get("crs"):
        raise ValueError(f"scene {scene['id']} has no projection (an incomplete index row)")
    unknown = [
        b
        for b in bands
        if b not in BANDS or pd.isna(scene.get(f"href_{b}")) or not scene.get(f"href_{b}")
    ]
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


__all__ = ["search", "read", "index_month", "append_month", "reconcile_month"]


def main(argv=None) -> None:
    """Append (or ``--reconcile``) the index of every month from ``--start`` to ``--end``.

    The append run MUST go oldest first (a month older than the store's newest row raises);
    reconciles run serially. Months an earlier writer left in the store (no ledger entry, or an
    entry without ``settle_days``, perhaps incomplete) are adopted, not raised on, and their
    missing scenes go to the late store. After deploying, run ``--reconcile`` once over the
    whole indexed range so scenes the old writer skipped or that arrived late land there.
    """
    import argparse

    from planetary_datasets.config import get_config

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--reconcile", action="store_true")
    args = parser.parse_args(argv)
    repo = get_config().icechunk_repo(STORE_PREFIX)
    late_repo = get_config().icechunk_repo(LATE_PREFIX)
    for month in pd.period_range(args.start, args.end, freq="M"):
        if args.reconcile:
            added = reconcile_month(repo, late_repo, month.year, month.month)
            logger.info(f"landsat c2l2 index {month}: {added} late scene(s) added")
        else:
            added = append_month(repo, month.year, month.month, late_repo=late_repo)
            logger.info(f"landsat c2l2 index {month}: {added} scene(s) added")


if __name__ == "__main__":
    main()

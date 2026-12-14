"""US interagency fire perimeters from NIFC's ArcGIS services, in the shared fire layout.

Four perimeter sources, each a store ``bkr/obs/fire/perimeters/<source>.icechunk``:

* ``wfigs`` -- ``WFIGS_Interagency_Perimeters``: the best available perimeter of every
  US wildland fire from 2020, one polygon a fire, replaced in place as the fire grows and
  when its final perimeter is certified. Copied repeatedly, so each version the service
  has shown is kept: a fire's rows build up into its progression, ending with the final.
* ``wfigs_daily`` -- ``WFIGS_Daily_Perimeters_Public``: every perimeter shape submitted
  since May 2021, a new row for each change of shape. Interim edits and mistakes are
  included; NIFC says it is not an official progression.
* ``geomac`` -- ``Historic_Geomac_Perimeters_<year>``, 2000-2019: the GeoMAC perimeters
  of each fire as it grew (``src_latest`` ``Y`` marks the last of a fire). Frozen.
* ``nifc_history`` -- ``InterAgencyFirePerimeterHistory_All_Years_View``: the agencies'
  final perimeters up to 2019 (WFIGS carries on from 2020). Frozen.

Rows follow :mod:`planetary_datasets.fire.schema`:

* ``fire_id`` is the fire's IRWIN id where the row has one (upper case, no braces, so it
  matches across these and other agency sources), else its unique fire identifier
  (``2018-COSJF-000930``). Both are kept as ``src_irwin_id`` and ``src_unique_fire_id``.
* ``time`` is the time the polygon was mapped (``poly_PolygonDateTime``,
  ``perimeterdatetime``, ``DATE_CUR``); a time before 1900 or after the copy is a data
  entry slip and becomes NaT. Pre-2020 times are often midnight, a date only.
  ``time_start`` is WFIGS's discovery time; the older sources have none.
* ``kind`` is ``final`` for a "Final Fire Perimeter" (and every ``nifc_history`` row),
  else ``extent``. Prescribed fires are kept; ``src_feature_category`` and, for WFIGS,
  ``src_incident_type`` (``WF``, ``RX``) tell them apart.
* ``method`` is mapped from the free-text map method (:func:`map_method`); the text is
  kept as ``src_map_method``.
* ``area_km2_reported`` is the GIS acres.

``src_version`` names a row's version (the source row, its mapped time, category and
shape size): a copy fetches shapes only for versions the store lacks, so the live sources
can be copied as often as wanted. Shapes come reprojected to lon/lat by the service.

Licence: US federal data, public domain, with NIFC's no-warranty disclaimer. Run::

    python -m planetary_datasets.providers.fire.nifc --source wfigs --follow
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import sys
import time
from typing import Callable, Sequence

import numpy as np
import pandas as pd
import requests
from loguru import logger

from planetary_datasets.common import arcgis, multidim
from planetary_datasets.config import get_config
from planetary_datasets.fire import schema, store

BASE = "https://services3.arcgis.com/T4QMspbfLg3qTGWY/arcgis/rest/services"
ACRE_KM2 = 0.0040468564224
#: Rows written a commit, so a first copy of a large service is not one huge commit.
COMMIT_ROWS = 2000
#: How often ``--follow`` copies the live sources again.
FOLLOW_EVERY = dt.timedelta(hours=6)


def layer_url(service: str) -> str:
    """The feature layer of one NIFC service."""
    return f"{BASE}/{service}/FeatureServer/0"


def _text(values: pd.Series) -> pd.Series:
    """Strings with blanks (NIFC writes ``' '`` for nothing) as empty."""
    return values.astype(object).where(values.notna(), "").astype(str).str.strip()


def fire_ids(irwin: pd.Series, unique: pd.Series) -> pd.Series:
    """IRWIN id (upper case, no braces) where given, else the unique fire identifier."""
    irwin = _text(irwin).str.strip("{}").str.upper()
    return irwin.where(irwin != "", _text(unique))


def epoch_ms(values: pd.Series, now: dt.datetime) -> np.ndarray:
    """ArcGIS dates (ms since 1970, UTC) as naive UTC, NaT where missing or implausible."""
    ms = pd.to_numeric(pd.Series(values), errors="coerce").astype("float64")
    # Out-of-range years (0202, 9999) would overflow nanoseconds, so drop them first.
    lo, hi = (pd.Timestamp(t).value // 1_000_000 for t in ("1900-01-01", "2200-01-01"))
    times = pd.to_datetime(ms.where((ms >= lo) & (ms < hi)), unit="ms")
    return _plausible(times, now)


def _plausible(times: pd.Series, now: dt.datetime) -> np.ndarray:
    times = pd.Series(pd.to_datetime(times), dtype="datetime64[ns]")
    latest = pd.Timestamp(now + dt.timedelta(days=1))
    bad = (times < pd.Timestamp("1900-01-01")) | (times > latest)
    return times.mask(bad).to_numpy("datetime64[ns]")


def date_strings(values: pd.Series, now: dt.datetime) -> np.ndarray:
    """``YYYYMMDDhhmmss`` strings as naive times, NaT where missing or implausible."""
    times = pd.to_datetime(_text(values).str[:14], format="%Y%m%d%H%M%S", errors="coerce")
    return _plausible(times, now)


#: Map-method text, lower case, by its start, to a :data:`schema.METHODS` name. First
#: match wins. Aircraft GPS has no method of its own and stays ``unknown``.
_METHOD_PREFIXES = (
    ("ir ", "airborne_infrared"),
    ("infrared", "airborne_infrared"),
    ("gps-flight", "unknown"),
    ("gps", "ground"),
    ("mixed", "mixed"),
    ("image interpretation", "satellite_imagery"),
    ("digitized-image", "satellite_imagery"),
    ("remote sensing", "satellite_imagery"),
)


def map_method(text: pd.Series) -> np.ndarray:
    """``method`` codes from NIFC map-method text (anything unrecognised is ``unknown``)."""
    lowered = _text(text).str.lower()
    out = np.full(len(lowered), schema.METHODS["unknown"], dtype="int8")
    done = np.zeros(len(lowered), dtype=bool)
    for prefix, method in _METHOD_PREFIXES:
        hit = lowered.str.startswith(prefix).to_numpy() & ~done
        out[hit] = schema.METHODS[method]
        done |= hit
    return out


def kinds(category: pd.Series) -> np.ndarray:
    """``final`` for a final fire perimeter, else ``extent``."""
    final = _text(category).str.lower().str.contains("final").to_numpy()
    return np.where(final, schema.PERIMETER_KINDS["final"], schema.PERIMETER_KINDS["extent"])


def _col(frame: pd.DataFrame, name: str) -> pd.Series:
    return (
        frame[name] if name in frame.columns else pd.Series([None] * len(frame), index=frame.index)
    )


def _version(frame: pd.DataFrame, service: str, *columns: str) -> pd.Series:
    parts = [pd.Series(service, index=frame.index)]
    for name in columns:
        values = _col(frame, name)
        if pd.api.types.is_float_dtype(values):
            values = values.map(lambda v: "" if pd.isna(v) else f"{v:.6g}")
        parts.append(_text(values))
    return pd.concat(parts, axis=1).agg("|".join, axis=1)


def _acres(values: pd.Series) -> np.ndarray:
    return pd.to_numeric(values, errors="coerce").to_numpy("float64") * ACRE_KM2


def wfigs_rows(frame: pd.DataFrame, service: str, now: dt.datetime) -> pd.DataFrame:
    """Shared-layout columns of WFIGS rows (lower-cased field names)."""
    out = pd.DataFrame(
        {
            "fire_id": fire_ids(
                _col(frame, "poly_irwinid").fillna(_col(frame, "attr_irwinid")),
                _col(frame, "attr_uniquefireidentifier"),
            ).to_numpy(),
            "name": _text(
                _col(frame, "poly_incidentname").fillna(_col(frame, "attr_incidentname"))
            ),
            "time": epoch_ms(_col(frame, "poly_polygondatetime"), now),
            "time_start": epoch_ms(_col(frame, "attr_firediscoverydatetime"), now),
            "kind": kinds(_col(frame, "poly_featurecategory")),
            "method": map_method(_col(frame, "poly_mapmethod")),
            "area_km2_reported": _acres(_col(frame, "poly_gisacres")),
            "src_irwin_id": _text(_col(frame, "poly_irwinid")).str.strip("{}").str.upper(),
            "src_unique_fire_id": _text(_col(frame, "attr_uniquefireidentifier")),
            "src_feature_category": _text(_col(frame, "poly_featurecategory")),
            "src_map_method": _text(_col(frame, "poly_mapmethod")),
            "src_incident_type": _text(_col(frame, "attr_incidenttypecategory")),
            "src_poly_source": _text(_col(frame, "poly_source")),
            "src_date_current": epoch_ms(_col(frame, "poly_datecurrent"), now),
            "src_version": _version(
                frame.assign(
                    poly_sourceglobalid=_col(frame, "poly_sourceglobalid").fillna(
                        _col(frame, "globalid")
                    )
                ),
                service,
                "poly_sourceglobalid",
                "poly_polygondatetime",
                "poly_featurecategory",
                "shape__area",
                "shape__length",
            ),
        }
    )
    if "burnperiod" in frame.columns:
        out["src_burn_period"] = pd.to_numeric(frame["burnperiod"], errors="coerce").to_numpy(
            "float32"
        )
    return out


def geomac_rows(frame: pd.DataFrame, service: str, now: dt.datetime) -> pd.DataFrame:
    """Shared-layout columns of Historic GeoMAC rows (lower-cased field names)."""
    return pd.DataFrame(
        {
            "fire_id": fire_ids(_col(frame, "irwinid"), _col(frame, "uniquefireidentifier")),
            "name": _text(_col(frame, "incidentname")),
            "time": epoch_ms(_col(frame, "perimeterdatetime"), now),
            "kind": schema.PERIMETER_KINDS["extent"],
            "method": map_method(_col(frame, "mapmethod")),
            "area_km2_reported": _acres(_col(frame, "gisacres")),
            "src_irwin_id": _text(_col(frame, "irwinid")).str.strip("{}").str.upper(),
            "src_unique_fire_id": _text(_col(frame, "uniquefireidentifier")),
            "src_map_method": _text(_col(frame, "mapmethod")),
            "src_latest": _text(_col(frame, "latest")),
            "src_agency": _text(_col(frame, "agency")),
            "src_date_current": epoch_ms(_col(frame, "datecurrent"), now),
            "src_version": _version(frame, service, "objectid"),
        }
    )


def history_rows(frame: pd.DataFrame, service: str, now: dt.datetime) -> pd.DataFrame:
    """Shared-layout columns of the pre-2020 history view (lower-cased field names)."""
    return pd.DataFrame(
        {
            "fire_id": fire_ids(_col(frame, "irwinid"), _col(frame, "unqe_fire_id")),
            "name": _text(_col(frame, "incident")),
            "time": date_strings(_col(frame, "date_cur"), now),
            "kind": schema.PERIMETER_KINDS["final"],
            "method": map_method(_col(frame, "map_method")),
            "area_km2_reported": _acres(_col(frame, "gis_acres")),
            "src_irwin_id": _text(_col(frame, "irwinid")).str.strip("{}").str.upper(),
            "src_unique_fire_id": _text(_col(frame, "unqe_fire_id")),
            "src_feature_category": _text(_col(frame, "feature_ca")),
            "src_map_method": _text(_col(frame, "map_method")),
            "src_agency": _text(_col(frame, "agency")),
            "src_fire_year": pd.to_numeric(_col(frame, "fire_year_int"), errors="coerce")
            .fillna(-1)
            .astype("int32")
            .to_numpy(),
            "src_version": _version(frame, service, "globalid"),
        }
    )


@dataclasses.dataclass(frozen=True)
class Source:
    """One perimeters store and the NIFC services copied into it."""

    services: tuple[str, ...]
    rows: Callable[[pd.DataFrame, str, dt.datetime], pd.DataFrame]
    title: str
    live: bool


SOURCES = {
    "wfigs": Source(
        ("WFIGS_Interagency_Perimeters",),
        wfigs_rows,
        "WFIGS interagency fire perimeters (every version copied)",
        live=True,
    ),
    "wfigs_daily": Source(
        ("WFIGS_Daily_Perimeters_Public",),
        wfigs_rows,
        "WFIGS daily fire perimeters",
        live=True,
    ),
    "geomac": Source(
        tuple(f"Historic_Geomac_Perimeters_{year}" for year in range(2000, 2019))
        + ("Historic_GeoMAC_Perimeters_2019",),
        geomac_rows,
        "Historic GeoMAC fire perimeters 2000-2019",
        live=False,
    ),
    "nifc_history": Source(
        ("InterAgencyFirePerimeterHistory_All_Years_View",),
        history_rows,
        "Interagency fire perimeter history, final perimeters to 2019",
        live=False,
    ),
}


def stored_versions(repo) -> set[str]:
    """``src_version`` of every row the store holds."""
    import zarr

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (zarr.errors.GroupNotFoundError, FileNotFoundError):
        return set()
    if "src_version" not in group:
        return set()
    return {str(v) for v in group["src_version"][:]}


def _attrs(ds, source: str, services: Sequence[str]):
    ds.attrs.update(
        title=SOURCES[source].title,
        source_product=", ".join(layer_url(s) for s in services),
        institution="National Interagency Fire Center",
        license="US Government work, public domain (NIFC no-warranty disclaimer)",
        time_note="time = when the polygon was mapped; NaT where missing or implausible",
    )
    return ds


def copy_service(
    repo,
    source: str,
    service: str,
    have: set[str],
    now: dt.datetime,
    session: requests.Session | None = None,
) -> int:
    """Copy the versions of one service's rows the store lacks; rows written.

    ``have`` is updated with what was written.
    """
    session = session or requests.Session()
    layer = layer_url(service)
    id_field, ids = arcgis.object_ids(layer, session=session)
    if not ids:
        return 0
    frame = arcgis.attributes(layer, ids, session=session)
    frame.columns = [c.lower() for c in frame.columns]
    rows = SOURCES[source].rows(frame, service, now)
    rows["_oid"] = frame[id_field.lower()].to_numpy("int64")
    rows = rows[~rows["src_version"].isin(have)].drop_duplicates("src_version")
    logger.info(f"{source}: {service} has {len(frame):,} row(s), {len(rows):,} new")
    written = 0
    for start in range(0, len(rows), COMMIT_ROWS):
        part = rows.iloc[start : start + COMMIT_ROWS]
        found: dict[int, object] = {}
        for batch in arcgis.shapes(layer, id_field, part["_oid"].tolist(), session=session):
            found.update(batch)
        geoms = [found.get(int(oid)) for oid in part["_oid"]]
        keep = np.array([g is not None and not g.is_empty for g in geoms], dtype=bool)
        if not keep.all():
            logger.debug(f"{source}: {int((~keep).sum())} row(s) of {service} without a shape")
        part = part[keep].drop(columns="_oid")
        if part.empty:
            continue
        ds = schema.perimeters_dataset(part, [g for g, k in zip(geoms, keep) if k], source)
        if store.write(repo, _attrs(ds, source, SOURCES[source].services), None, source):
            have.update(part["src_version"])
            written += len(part)
            logger.info(f"{source}: {service} {written:,}/{len(rows):,} row(s) written")
    return written


def run(source: str, config=None, now: dt.datetime | None = None, session=None) -> int:
    """Copy every service of ``source``; rows written.

    A frozen source is copied once (its services go in the ledger); a live one is
    copied whenever asked, and the copy's hour goes in the ledger.
    """
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    repo = store.repo("perimeters", source, config)
    done = store.written(repo)
    have = stored_versions(repo)
    written = 0
    for service in SOURCES[source].services:
        if service in done:
            continue
        written += copy_service(repo, source, service, have, now, session)
        if not SOURCES[source].live and have:
            multidim.mark_written(repo, service, label=source)
    if SOURCES[source].live and have:
        multidim.mark_written(repo, now.strftime("%Y-%m-%dT%H"), label=source)
    return written


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy one source, once or (``--follow``) every few hours."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--source", choices=sorted(SOURCES), required=True)
    parser.add_argument("--follow", action="store_true", help="copy again every 6 hours")
    args = parser.parse_args(argv)
    config = get_config()
    while True:
        written = run(args.source, config)
        logger.info(f"{args.source}: {written:,} row(s) written")
        if not (args.follow and SOURCES[args.source].live):
            return 0
        time.sleep(FOLLOW_EVERY.total_seconds())


if __name__ == "__main__":
    sys.exit(main())

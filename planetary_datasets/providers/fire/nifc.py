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
from planetary_datasets.providers.fire import agency

BASE = "https://services3.arcgis.com/T4QMspbfLg3qTGWY/arcgis/rest/services"
#: How often ``--follow`` copies the live sources again.
FOLLOW_EVERY = dt.timedelta(hours=6)


def layer_url(service: str) -> str:
    """The feature layer of one NIFC service."""
    return f"{BASE}/{service}/FeatureServer/0"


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
    lowered = agency.text(text).str.lower()
    out = np.full(len(lowered), schema.METHODS["unknown"], dtype="int8")
    done = np.zeros(len(lowered), dtype=bool)
    for prefix, method in _METHOD_PREFIXES:
        hit = lowered.str.startswith(prefix).to_numpy() & ~done
        out[hit] = schema.METHODS[method]
        done |= hit
    return out


def kinds(category: pd.Series) -> np.ndarray:
    """``final`` for a final fire perimeter, else ``extent``."""
    final = agency.text(category).str.lower().str.contains("final").to_numpy()
    return np.where(final, schema.PERIMETER_KINDS["final"], schema.PERIMETER_KINDS["extent"])


def _acres(values: pd.Series) -> np.ndarray:
    return pd.to_numeric(values, errors="coerce").to_numpy("float64") * agency.ACRE_KM2


def wfigs_rows(frame: pd.DataFrame, service: str, now: dt.datetime) -> pd.DataFrame:
    """Shared-layout columns of WFIGS rows (lower-cased field names)."""
    out = pd.DataFrame(
        {
            "fire_id": agency.fire_ids(
                agency.column(frame, "poly_irwinid").fillna(agency.column(frame, "attr_irwinid")),
                agency.column(frame, "attr_uniquefireidentifier"),
            ).to_numpy(),
            "name": agency.text(
                agency.column(frame, "poly_incidentname").fillna(
                    agency.column(frame, "attr_incidentname")
                )
            ),
            "time": agency.epoch_ms(agency.column(frame, "poly_polygondatetime"), now),
            "time_start": agency.epoch_ms(agency.column(frame, "attr_firediscoverydatetime"), now),
            "kind": kinds(agency.column(frame, "poly_featurecategory")),
            "method": map_method(agency.column(frame, "poly_mapmethod")),
            "area_km2_reported": _acres(agency.column(frame, "poly_gisacres")),
            "src_irwin_id": agency.irwin_ids(agency.column(frame, "poly_irwinid")),
            "src_unique_fire_id": agency.text(agency.column(frame, "attr_uniquefireidentifier")),
            "src_feature_category": agency.text(agency.column(frame, "poly_featurecategory")),
            "src_map_method": agency.text(agency.column(frame, "poly_mapmethod")),
            "src_incident_type": agency.text(agency.column(frame, "attr_incidenttypecategory")),
            "src_poly_source": agency.text(agency.column(frame, "poly_source")),
            "src_date_current": agency.epoch_ms(agency.column(frame, "poly_datecurrent"), now),
            "src_version": agency.versions(
                frame.assign(
                    poly_sourceglobalid=agency.column(frame, "poly_sourceglobalid").fillna(
                        agency.column(frame, "globalid")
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
            "fire_id": agency.fire_ids(
                agency.column(frame, "irwinid"), agency.column(frame, "uniquefireidentifier")
            ),
            "name": agency.text(agency.column(frame, "incidentname")),
            "time": agency.epoch_ms(agency.column(frame, "perimeterdatetime"), now),
            "kind": schema.PERIMETER_KINDS["extent"],
            "method": map_method(agency.column(frame, "mapmethod")),
            "area_km2_reported": _acres(agency.column(frame, "gisacres")),
            "src_irwin_id": agency.irwin_ids(agency.column(frame, "irwinid")),
            "src_unique_fire_id": agency.text(agency.column(frame, "uniquefireidentifier")),
            "src_map_method": agency.text(agency.column(frame, "mapmethod")),
            "src_latest": agency.text(agency.column(frame, "latest")),
            "src_agency": agency.text(agency.column(frame, "agency")),
            "src_date_current": agency.epoch_ms(agency.column(frame, "datecurrent"), now),
            "src_version": agency.versions(frame, service, "objectid"),
        }
    )


def history_rows(frame: pd.DataFrame, service: str, now: dt.datetime) -> pd.DataFrame:
    """Shared-layout columns of the pre-2020 history view (lower-cased field names)."""
    return pd.DataFrame(
        {
            "fire_id": agency.fire_ids(
                agency.column(frame, "irwinid"), agency.column(frame, "unqe_fire_id")
            ),
            "name": agency.text(agency.column(frame, "incident")),
            "time": agency.parse_times(
                agency.column(frame, "date_cur"), "%Y%m%d%H%M%S", now, width=14
            ),
            "kind": schema.PERIMETER_KINDS["final"],
            "method": map_method(agency.column(frame, "map_method")),
            "area_km2_reported": _acres(agency.column(frame, "gis_acres")),
            "src_irwin_id": agency.irwin_ids(agency.column(frame, "irwinid")),
            "src_unique_fire_id": agency.text(agency.column(frame, "unqe_fire_id")),
            "src_feature_category": agency.text(agency.column(frame, "feature_ca")),
            "src_map_method": agency.text(agency.column(frame, "map_method")),
            "src_agency": agency.text(agency.column(frame, "agency")),
            "src_fire_year": pd.to_numeric(agency.column(frame, "fire_year_int"), errors="coerce")
            .fillna(-1)
            .astype("int32")
            .to_numpy(),
            "src_version": agency.versions(frame, service, "globalid"),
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


def _attrs(source: str, services: Sequence[str]) -> dict:
    return dict(
        title=SOURCES[source].title,
        source_product=", ".join(layer_url(s) for s in services),
        institution="National Interagency Fire Center",
        license="US Government work, public domain (NIFC no-warranty disclaimer)",
        time_note="time = when the polygon was mapped; NaT where missing or implausible",
    )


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
    new = int((~rows["src_version"].isin(have)).sum())
    logger.info(f"{source}: {service} has {len(frame):,} row(s), {new:,} new")

    def shapes(part: pd.DataFrame) -> list:
        found: dict[int, object] = {}
        for batch in arcgis.shapes(layer, id_field, part["_oid"].tolist(), session=session):
            found.update(batch)
        return [found.get(int(oid)) for oid in part["_oid"]]

    attrs = _attrs(source, SOURCES[source].services)
    return agency.write_new(repo, rows, shapes, source, attrs, have)


def run(source: str, config=None, now: dt.datetime | None = None, session=None) -> int:
    """Copy every service of ``source``; rows written.

    A frozen source is copied once (its services go in the ledger); a live one is
    copied whenever asked, and the copy's hour goes in the ledger.
    """
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    repo = store.repo("perimeters", source, config)
    done = store.written(repo)
    have = agency.stored_versions(repo)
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

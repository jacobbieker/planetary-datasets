"""CAL FIRE (FRAP) historic fire perimeters for California, in the shared fire layout.

The Fire and Resource Assessment Program's perimeter collection holds the final
perimeter of California fires back to 1878 (complete for large fires from 1950),
gathered from CAL FIRE, the federal agencies and local departments and released each
spring (``firep25_1`` adds 2025). It goes to ``bkr/obs/fire/perimeters/frap.icechunk``:

* ``kind`` ``final``. ``time`` is the containment date (``CONT_DATE``), NaT where none
  is given; ``time_start`` the alarm date (``ALARM_DATE``). Both are local dates stored
  at midnight.
* ``method`` from the collection method (``C_METHOD``): GPS ground ``ground``, infrared
  ``airborne_infrared``, other imagery and photo interpretation ``satellite_imagery``,
  mixed ``mixed``; GPS air, hand drawn and unknown are ``unknown``. The code is kept as
  ``src_collection_method``.
* ``fire_id`` is the IRWIN id where given, else ``<year>|<unit>|<incident number>``
  (``<year>|<fire name>`` without a number). ``area_km2_reported`` is ``GIS_ACRES``.
* Extras: ``src_year``, ``src_agency``, ``src_unit_id``, ``src_incident_number``,
  ``src_cause`` and ``src_objective`` (1 suppression, 2 resource benefit), as coded by
  FRAP.

Read from CAL FIRE's ArcGIS layer; a copy adds only row versions the store lacks (see
:mod:`planetary_datasets.providers.fire.agency`), so it can be repeated as often as
wanted and a release that revises a perimeter adds the revision. Prescribed burns are a
separate FRAP collection and are not copied.

Licence: Creative Commons Attribution (data.ca.gov), with CAL FIRE's no-warranty
disclaimer. Run::

    python -m planetary_datasets.providers.fire.frap --follow
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
import time
from typing import Sequence

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.common import multidim
from planetary_datasets.config import get_config
from planetary_datasets.fire import schema, store
from planetary_datasets.providers.fire import agency

SOURCE = "frap"
LAYER = (
    "https://services1.arcgis.com/jUJYIo9tSA7EHvfZ/arcgis/rest/services/"
    "California_Historic_Fire_Perimeters/FeatureServer/0"
)
#: How often ``--follow`` copies again (the collection is released yearly).
FOLLOW_EVERY = dt.timedelta(days=7)
#: ``C_METHOD`` codes to :data:`schema.METHODS` names.
METHOD_CODES = {
    1: "ground",  # GPS ground
    2: "unknown",  # GPS air
    3: "airborne_infrared",
    4: "satellite_imagery",  # other imagery
    5: "satellite_imagery",  # photo interpretation
    6: "unknown",  # hand drawn
    7: "mixed",
    8: "unknown",
}
ATTRS = {
    "title": "CAL FIRE FRAP historic fire perimeters",
    "source_product": LAYER,
    "institution": "CAL FIRE Fire and Resource Assessment Program",
    "license": "CC-BY (data.ca.gov); CAL FIRE no-warranty disclaimer",
    "time_note": "time = containment date, time_start = alarm date (local dates)",
}


def _int(values) -> pd.Series:
    return pd.to_numeric(pd.Series(values), errors="coerce").fillna(-1).astype("int32")


def perimeter_rows(frame: pd.DataFrame, now: dt.datetime) -> pd.DataFrame:
    """Shared-layout columns of FRAP rows (lower-cased field names)."""

    def col(name: str) -> pd.Series:
        return agency.column(frame, name)

    year = _int(col("year_"))
    number = agency.text(col("inc_num"))
    own = np.where(
        number != "",
        year.astype(str) + "|" + agency.text(col("unit_id")) + "|" + number,
        year.astype(str) + "|" + agency.text(col("fire_name")),
    )
    methods = _int(col("c_method"))
    return pd.DataFrame(
        {
            "fire_id": agency.fire_ids(col("irwinid"), pd.Series(own, index=frame.index)),
            "name": agency.text(col("fire_name")),
            "time": agency.epoch_ms(col("cont_date"), now),
            "time_start": agency.epoch_ms(col("alarm_date"), now),
            "kind": schema.PERIMETER_KINDS["final"],
            "method": np.array(
                [schema.METHODS[METHOD_CODES.get(int(m), "unknown")] for m in methods],
                dtype="int8",
            ),
            "area_km2_reported": pd.to_numeric(col("gis_acres"), errors="coerce").to_numpy(
                "float64"
            )
            * agency.ACRE_KM2,
            "src_irwin_id": agency.irwin_ids(col("irwinid")),
            "src_year": year,
            "src_agency": agency.text(col("agency")),
            "src_unit_id": agency.text(col("unit_id")),
            "src_incident_number": number,
            "src_collection_method": methods.astype("int8"),
            "src_cause": _int(col("cause")).astype("int8"),
            "src_objective": _int(col("objective")).astype("int8"),
            "src_version": agency.versions(
                frame,
                SOURCE,
                "year_",
                "unit_id",
                "inc_num",
                "fire_name",
                "alarm_date",
                "cont_date",
                "gis_acres",
                "shape__area",
            ),
        }
    )


def run(config=None, now: dt.datetime | None = None, session=None) -> int:
    """Copy the row versions the store lacks; rows written. The copy's date is ledgered."""
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    repo = store.repo("perimeters", SOURCE, config)
    have = agency.stored_versions(repo)
    written = agency.copy_layer(
        repo, LAYER, lambda frame: perimeter_rows(frame, now), SOURCE, ATTRS, have, session
    )
    if have:
        multidim.mark_written(repo, now.strftime("%Y-%m-%d"), label=SOURCE)
    return written


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy once, or (``--follow``) every week."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--follow", action="store_true", help="copy again every week")
    args = parser.parse_args(argv)
    config = get_config()
    while True:
        logger.info(f"{SOURCE}: {run(config):,} row(s) written")
        if not args.follow:
            return 0
        time.sleep(FOLLOW_EVERY.total_seconds())


if __name__ == "__main__":
    sys.exit(main())

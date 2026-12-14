"""Read an ArcGIS REST feature layer: every object id, then attributes and shapes in batches.

A feature layer returns at most ``maxRecordCount`` features a query, and paging by
``resultOffset`` shifts under a layer edited while it is read. Asking for the object ids
first (one request, uncapped) and then for the features by id avoids both, and lets a
caller fetch shapes only for the rows it does not hold yet.
"""

from __future__ import annotations

import time
from typing import Iterator, Sequence

import pandas as pd
import requests
import shapely.geometry
from loguru import logger

#: Rows a request asks for: attributes are small, shapes (perimeters with thousands of
#: vertices) are not, and large responses are where hosted services time out.
ATTRIBUTE_BATCH = 2000
SHAPE_BATCH = 100


class ArcGISError(RuntimeError):
    """The service answered with an error, every time it was asked."""


def query(
    layer: str,
    params: dict,
    session: requests.Session | None = None,
    retries: int = 6,
    backoff: float = 5.0,
    timeout: float = 300.0,
) -> dict:
    """POST one query to ``<layer>/query`` and return the decoded response.

    ArcGIS reports failures (a busy server, a timed-out query) as an ``error`` member of a
    200 response; those are retried like HTTP and connection errors.

    Raises:
        ArcGISError: The last attempt still failed.
    """
    session = session or requests.Session()
    params = {"f": "json", **params}
    last: object = None
    for attempt in range(1, retries + 1):
        try:
            response = session.post(f"{layer}/query", data=params, timeout=timeout)
            response.raise_for_status()
            body = response.json()
            if "error" not in body:
                return body
            last = body["error"]
        except (requests.RequestException, ValueError) as exc:
            last = exc
        if attempt < retries:
            pause = backoff * 2 ** (attempt - 1)
            logger.debug(f"{layer}: query failed ({last}), retrying in {pause:.0f}s")
            time.sleep(pause)
    raise ArcGISError(f"{layer}: {last}")


def object_ids(
    layer: str, where: str = "1=1", session: requests.Session | None = None
) -> tuple[str, list[int]]:
    """The layer's object id field and the ids of the features ``where`` selects, sorted."""
    body = query(layer, {"where": where, "returnIdsOnly": "true"}, session)
    return body["objectIdFieldName"], sorted(body.get("objectIds") or [])


def _batches(ids: Sequence[int], size: int) -> Iterator[Sequence[int]]:
    for start in range(0, len(ids), size):
        yield ids[start : start + size]


def attributes(
    layer: str,
    ids: Sequence[int],
    fields: str = "*",
    session: requests.Session | None = None,
    batch: int = ATTRIBUTE_BATCH,
) -> pd.DataFrame:
    """Attributes (no shapes) of the features ``ids``, one row each.

    Dates come as the service gives them: integer milliseconds since 1970, UTC.
    """
    rows = []
    for chunk in _batches(ids, batch):
        body = query(
            layer,
            {
                "objectIds": ",".join(map(str, chunk)),
                "outFields": fields,
                "returnGeometry": "false",
            },
            session,
        )
        rows.extend(feature["attributes"] for feature in body.get("features", []))
    return pd.DataFrame(rows)


def shapes(
    layer: str,
    id_field: str,
    ids: Sequence[int],
    session: requests.Session | None = None,
    batch: int = SHAPE_BATCH,
) -> Iterator[dict[int, object]]:
    """Shapes of the features ``ids`` in lon/lat (EPSG:4326), a batch at a time.

    ``id_field`` is the layer's object id field (see :func:`object_ids`). Each batch maps
    object id to a Shapely geometry (None where the feature has none).
    """
    for chunk in _batches(ids, batch):
        body = query(
            layer,
            {
                "objectIds": ",".join(map(str, chunk)),
                "outFields": id_field,
                "returnGeometry": "true",
                "outSR": "4326",
                "f": "geojson",
            },
            session,
        )
        found: dict[int, object] = {}
        for feature in body.get("features", []):
            geom = feature.get("geometry")
            found[int(feature["properties"][id_field])] = (
                shapely.geometry.shape(geom) if geom else None
            )
        yield found

"""OpenStreetMap power lines (``power=line|minor_line|cable``) from Geofabrik extracts.

**Opt-in, ODbL 1.0.** The output is a Produced-from-OSM database extract. It is share-alike:
a derived database you publicly use must be offered under ODbL, and every use needs the
credit "(c) OpenStreetMap contributors". Nothing in this package reads it by default.

Two passes keep memory small without a node index: pass 1 reads only ways carrying a
``power`` tag; pass 2 reads only the nodes those ways use (``IdFilter``). Needs the optional
``osmium`` (pyosmium) package. One Parquet per region and snapshot::

    bkr/obs/grid/osm_power_lines/snapshot=2026-12-20/us.parquet
"""

from __future__ import annotations

import pathlib
import re
from typing import Iterator

import pyarrow as pa

from planetary_datasets.common.vector_archive import write_archive

PREFIX = "bkr/obs/grid/osm_power_lines"
POWER_VALUES = frozenset({"line", "minor_line", "cable"})
GEOFABRIK = "https://download.geofabrik.de/"
REGIONS = {
    "us": "north-america/us-latest.osm.pbf",
    "europe": "europe-latest.osm.pbf",
}
TAG_COLUMNS = (
    "voltage",
    "circuits",
    "cables",
    "wires",
    "frequency",
    "operator",
    "name",
    "ref",
    "location",
    "line",
)
LICENSE_SUMMARY = (
    "ODbL 1.0 (https://opendatacommons.org/licenses/odbl/1-0/). Contains information from "
    "OpenStreetMap, (c) OpenStreetMap contributors (https://www.openstreetmap.org/copyright). "
    "Share-alike: publicly used derived databases must be offered under ODbL."
)

SCHEMA = pa.schema(
    [
        ("osm_id", pa.int64()),
        ("power", pa.string()),
        *[(c, pa.string()) for c in TAG_COLUMNS],
        ("voltage_max_v", pa.float64()),
        ("geometry", pa.binary()),
    ]
)


def max_voltage_v(value: str | None) -> float | None:
    """Largest voltage in volts of an OSM ``voltage`` tag (``"220000;110000"``), else None."""
    if not value:
        return None
    nums = [float(m) for m in re.findall(r"\d+(?:\.\d+)?", value.replace(",", ""))]
    return max(nums) if nums else None


def iter_ways(pbf: str) -> Iterator[tuple[int, dict, list[int]]]:
    """Pass 1: yield ``(way_id, tags, node_ids)`` for power lines."""
    import osmium

    fp = osmium.FileProcessor(pbf, osmium.osm.WAY).with_filter(osmium.filter.KeyFilter("power"))
    for way in fp:
        power = way.tags.get("power")
        if power in POWER_VALUES and len(way.nodes) >= 2:
            yield way.id, {t.k: t.v for t in way.tags}, [n.ref for n in way.nodes]


def node_coords(pbf: str, ids: list[int]) -> dict[int, tuple[float, float]]:
    """Pass 2: ``{node_id: (lon, lat)}`` for ``ids`` only."""
    import osmium

    fp = osmium.FileProcessor(pbf, osmium.osm.NODE).with_filter(osmium.filter.IdFilter(ids))
    return {n.id: (n.location.lon, n.location.lat) for n in fp if n.location.valid()}


def build_table(pbf: str) -> pa.Table:
    """Extract power lines from ``pbf`` into a GeoParquet-ready table (WKB LineStrings)."""
    from shapely.geometry import LineString

    ways = list(iter_ways(pbf))
    coords = node_coords(pbf, sorted({n for _, _, ns in ways for n in ns}))
    cols: dict[str, list] = {f.name: [] for f in SCHEMA}
    for way_id, tags, nodes in ways:
        pts = [coords[n] for n in nodes if n in coords]
        if len(pts) < 2:
            continue
        cols["osm_id"].append(way_id)
        cols["power"].append(tags["power"])
        for c in TAG_COLUMNS:
            cols[c].append(tags.get(c))
        cols["voltage_max_v"].append(max_voltage_v(tags.get("voltage")))
        cols["geometry"].append(LineString(pts).wkb)
    return with_geo_metadata(pa.table(cols, schema=SCHEMA))


def with_geo_metadata(table: pa.Table) -> pa.Table:
    """Attach GeoParquet 1.1 ``geo`` metadata (WKB LineString, EPSG:4326)."""
    import json

    from pyproj import CRS

    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["LineString"],
                "crs": CRS.from_epsg(4326).to_json_dict(),
            }
        },
    }
    meta = dict(table.schema.metadata or {})
    meta[b"geo"] = json.dumps(geo).encode()
    return table.replace_schema_metadata(meta)


def pbf_timestamp(pbf: str) -> str:
    """Snapshot date (``YYYY-MM-DD``) from the extract's header timestamp."""
    import osmium

    with osmium.io.Reader(pbf, osmium.osm.osm_entity_bits.NOTHING) as reader:
        header = reader.header()
        stamp = header.get("osmosis_replication_timestamp") or header.get("timestamp")
    if not stamp:
        raise ValueError(f"{pbf} has no header timestamp")
    return stamp[:10]


def archive(pbf: str, region: str, config=None) -> str:
    """Extract ``pbf`` and write it once under ``bkr/obs/grid/osm_power_lines``.

    Args:
        pbf: Local Geofabrik ``.osm.pbf`` path.
        region: Short region name, e.g. ``us`` or ``europe``.
        config: Configuration override.

    Returns:
        The path written; raises ``AlreadyArchived`` if that snapshot and region exist.
    """
    snapshot = pbf_timestamp(pbf)
    table = build_table(pbf)
    url = GEOFABRIK + REGIONS.get(region, f"{region}-latest.osm.pbf")
    attrs = {
        "title": f"OpenStreetMap power lines, {region}, snapshot {snapshot}",
        "license": LICENSE_SUMMARY,
        "source": "OpenStreetMap via Geofabrik extract",
        "source_url": url,
        "attribution": "Contains information from OpenStreetMap, (c) OpenStreetMap contributors",
        "snapshot": snapshot,
        "opt_in": "ODbL share-alike; not read by any default reader",
        "filter": "ways with power=line|minor_line|cable",
        "rows": str(table.num_rows),
    }
    odbl = (pathlib.Path(__file__).parent / "ODbL-1.0.txt").read_text()
    return write_archive(
        table,
        f"{PREFIX}/snapshot={snapshot}",
        f"{region}.parquet",
        attrs,
        {f"LICENSE-ODbL-{region}.txt": odbl},
        config,
    )

"""OpenStreetMap power generators, plants and substations from Geofabrik extracts.

**Opt-in, ODbL 1.0.** Sibling of :mod:`planetary_datasets.providers.grid.osm_power_lines`
(same licence caveat: share-alike, credit "(c) OpenStreetMap contributors", never read by
default). Features are nodes and ways tagged ``power=generator|plant|substation``; relation
(multipolygon) features are not extracted. Needs the optional ``osmium`` package.

Pass 1 reads only nodes and ways carrying a ``power`` tag; pass 2 reads only the nodes the
way features use. Closed ways become Polygons, open ways LineStrings, nodes Points; every
row also carries the centroid ``lon``/``lat``. One Parquet per region and snapshot::

    bkr/obs/energy/osm_power_features/snapshot=2026-12-21/us.parquet
"""

from __future__ import annotations

import pathlib
import re
from typing import Iterator

import pyarrow as pa

from planetary_datasets.common.vector_archive import write_archive
from planetary_datasets.providers.grid.osm_power_lines import (
    GEOFABRIK,
    LICENSE_SUMMARY,
    REGIONS,
    max_voltage_v,
    pbf_timestamp,
    with_geo_metadata,
)

PREFIX = "bkr/obs/energy/osm_power_features"
POWER_VALUES = frozenset({"generator", "plant", "substation"})
TAG_COLUMNS = (
    "name",
    "operator",
    "ref",
    "voltage",
    "frequency",
    "substation",
    "location",
    "generator:source",
    "generator:method",
    "generator:type",
    "generator:output:electricity",
    "plant:source",
    "plant:method",
    "plant:output:electricity",
    "start_date",
    "wikidata",
)
SCHEMA = pa.schema(
    [
        ("osm_id", pa.int64()),
        ("osm_type", pa.string()),
        ("power", pa.string()),
        *[(c, pa.string()) for c in TAG_COLUMNS],
        ("voltage_max_v", pa.float64()),
        ("output_w", pa.float64()),
        ("lon", pa.float64()),
        ("lat", pa.float64()),
        ("geometry", pa.binary()),
    ]
)
_UNITS = {"": 1.0, "w": 1.0, "kw": 1e3, "mw": 1e6, "gw": 1e9}


def output_w(*values: str | None) -> float | None:
    """Rated output in watts from an OSM ``*:output:electricity`` tag (``"2.5 MW"``), else None.

    Args:
        values: Candidate tag values; the first parseable one wins.
    """
    for value in values:
        m = re.fullmatch(r"\s*(\d+(?:[.,]\d+)?)\s*([kKmMgG]?[wW])?\s*", value or "")
        if m:
            unit = _UNITS.get((m.group(2) or "").lower())
            if unit is not None:
                return float(m.group(1).replace(",", ".")) * unit
    return None


def iter_features(pbf: str) -> Iterator[tuple[str, int, dict, list[int] | tuple[float, float]]]:
    """Pass 1: yield ``(osm_type, id, tags, node_ids | (lon, lat))`` for power features."""
    import osmium

    fp = osmium.FileProcessor(pbf, osmium.osm.NODE | osmium.osm.WAY).with_filter(
        osmium.filter.KeyFilter("power")
    )
    for obj in fp:
        if obj.tags.get("power") not in POWER_VALUES:
            continue
        tags = {t.k: t.v for t in obj.tags}
        if obj.is_node():
            if obj.location.valid():
                yield "node", obj.id, tags, (obj.location.lon, obj.location.lat)
        elif len(obj.nodes) >= 2:
            yield "way", obj.id, tags, [n.ref for n in obj.nodes]


def node_coords(pbf: str, ids: list[int]) -> dict[int, tuple[float, float]]:
    """Pass 2: ``{node_id: (lon, lat)}`` for ``ids`` only."""
    import osmium

    fp = osmium.FileProcessor(pbf, osmium.osm.NODE).with_filter(osmium.filter.IdFilter(ids))
    return {n.id: (n.location.lon, n.location.lat) for n in fp if n.location.valid()}


def build_table(pbf: str) -> pa.Table:
    """Extract power features from ``pbf`` into a GeoParquet-ready table (WKB)."""
    from shapely.geometry import LineString, Point, Polygon

    feats = list(iter_features(pbf))
    coords = node_coords(pbf, sorted({n for _, _, _, g in feats if isinstance(g, list) for n in g}))
    cols: dict[str, list] = {f.name: [] for f in SCHEMA}
    for kind, osm_id, tags, g in feats:
        if kind == "node":
            geom = Point(*g)
        else:
            pts = [coords[n] for n in g if n in coords]
            if len(pts) < 2:
                continue
            closed = g[0] == g[-1] and len(pts) >= 4
            geom = Polygon(pts) if closed else LineString(pts)
        c = geom.centroid
        cols["osm_id"].append(osm_id)
        cols["osm_type"].append(kind)
        cols["power"].append(tags["power"])
        for t in TAG_COLUMNS:
            cols[t].append(tags.get(t))
        cols["voltage_max_v"].append(max_voltage_v(tags.get("voltage")))
        cols["output_w"].append(
            output_w(tags.get("generator:output:electricity"), tags.get("plant:output:electricity"))
        )
        cols["lon"].append(c.x)
        cols["lat"].append(c.y)
        cols["geometry"].append(geom.wkb)
    table = pa.table(cols, schema=SCHEMA)
    return _geo(with_geo_metadata(table))


def _geo(table: pa.Table) -> pa.Table:
    """Widen the geometry types of ``with_geo_metadata`` (it declares LineString only)."""
    import json

    meta = dict(table.schema.metadata)
    geo = json.loads(meta[b"geo"])
    geo["columns"]["geometry"]["geometry_types"] = ["Point", "LineString", "Polygon"]
    meta[b"geo"] = json.dumps(geo).encode()
    return table.replace_schema_metadata(meta)


def archive(pbf: str, region: str, config=None) -> str:
    """Extract ``pbf`` and write it once under ``bkr/obs/energy/osm_power_features``.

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
        "title": f"OpenStreetMap power generators, plants, substations, {region}, snapshot {snapshot}",
        "license": LICENSE_SUMMARY,
        "source": "OpenStreetMap via Geofabrik extract",
        "source_url": url,
        "attribution": "Contains information from OpenStreetMap, (c) OpenStreetMap contributors",
        "snapshot": snapshot,
        "opt_in": "ODbL share-alike; not read by any default reader",
        "filter": "nodes and ways with power=generator|plant|substation (no relations)",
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

"""PyPSA-Eur OSM prebuilt grid and OEP German substations (opt-in, ODbL 1.0).

**Opt-in, ODbL 1.0.** Both layers are derived from OpenStreetMap. They are share-alike:
a derived database you publicly use must be offered under ODbL, and every use needs the
credit "(c) OpenStreetMap contributors". Nothing in this package reads them by default.

* PyPSA-Eur prebuilt network (Xiong, Fioriti, Neumann, Riepin, Brown), Zenodo concept
  10.5281/zenodo.12799201, licence ``odc-odbl`` on the record: ``buses``, ``lines``,
  ``links``, ``transformers``, ``converters`` CSVs of the 220-750 kV European grid,
  stored as GeoParquet under ``bkr/obs/energy/pypsa_eur_osm/zenodo=<record id>/``.
* Open Energy Platform ``grid`` tables ``ego_dp_ehv_substation`` and ``ego_dp_hvmv_substation`` (Germany, OSM-derived), read through the public REST rows API
  (no login), stored under ``bkr/obs/energy/oep_substations/``.

Append-only: an existing file raises ``AlreadyArchived``.
"""

from __future__ import annotations

import io
import json
import pathlib
from typing import Iterable

import pyarrow as pa

from planetary_datasets.common.vector_archive import write_archive

PYPSA_PREFIX = "bkr/obs/energy/pypsa_eur_osm"
OEP_PREFIX = "bkr/obs/energy/oep_substations"
ZENODO_API = "https://zenodo.org/api/records/"
CONCEPT_ID = "12799201"
OEP_API = "https://openenergyplatform.org/api/v0/schema/grid/tables/"
# ego_dp_mvlv_substation is left out: millions of point rows over many versions, paged at ~8 s
# per 2000 rows by the public API.
OEP_TABLES = ("ego_dp_ehv_substation", "ego_dp_hvmv_substation")
PYPSA_TABLES = ("buses", "lines", "links", "transformers", "converters")
UA = "planetary-datasets (asset-maps)"
SHARE_ALIKE = (
    "ODbL 1.0 (https://opendatacommons.org/licenses/odbl/1-0/). Contains information from "
    "OpenStreetMap, (c) OpenStreetMap contributors (https://www.openstreetmap.org/copyright). "
    "Share-alike: publicly used derived databases must be offered under ODbL."
)
OPT_IN = "ODbL share-alike; not read by any default reader or schedule"


def _odbl_text() -> str:
    return (pathlib.Path(__file__).parent.parent / "grid" / "ODbL-1.0.txt").read_text()


def geo_metadata(table: pa.Table, geometry_types: list[str]) -> pa.Table:
    """Attach GeoParquet 1.1 ``geo`` metadata (WKB column ``geometry``, EPSG:4326)."""
    from pyproj import CRS

    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": geometry_types,
                "crs": CRS.from_epsg(4326).to_json_dict(),
            }
        },
    }
    meta = dict(table.schema.metadata or {})
    meta[b"geo"] = json.dumps(geo).encode()
    return table.replace_schema_metadata(meta)


def pypsa_table(csv_text: str) -> pa.Table:
    """A PyPSA-Eur CSV as a table; the quoted WKT ``geometry`` column becomes WKB."""
    import pandas as pd
    from shapely import wkt

    df = pd.read_csv(
        io.StringIO(csv_text),
        keep_default_na=False,
        na_values=[""],
        dtype={"tags": str},
        quotechar="'",
    )
    geoms = [wkt.loads(g.strip("'")) for g in df.pop("geometry")]
    df["geometry"] = [g.wkb for g in geoms]
    types = sorted({g.geom_type for g in geoms})
    return geo_metadata(pa.Table.from_pandas(df, preserve_index=False), types)


def fetch_pypsa(record: str | None = None) -> tuple[dict, dict[str, str]]:
    """Latest record metadata of the concept DOI and the text of its CSV tables."""
    import requests

    s = requests.Session()
    s.headers["User-Agent"] = UA
    rec = s.get(f"{ZENODO_API}{record or CONCEPT_ID}", timeout=60)
    rec.raise_for_status()
    rec = rec.json()
    if not str(rec["metadata"]["license"]["id"]).startswith("odc-odbl"):
        raise ValueError(f"unexpected licence {rec['metadata']['license']}")
    files = {f["key"]: f for f in rec["files"]}
    texts = {}
    for name in PYPSA_TABLES:
        r = s.get(files[f"{name}.csv"]["links"]["self"], timeout=300)
        r.raise_for_status()
        texts[name] = r.text
    return rec, texts


def archive_pypsa(config=None, record: str | None = None) -> list[str]:
    """Archive the PyPSA-Eur OSM tables once for the (latest) Zenodo record.

    Args:
        config: Configuration override.
        record: Zenodo record id; default the concept DOI's latest.

    Returns:
        Paths written.
    """
    rec, texts = fetch_pypsa(record)
    meta = rec["metadata"]
    out = []
    for name, text in texts.items():
        table = pypsa_table(text)
        attrs = {
            "title": f"PyPSA-Eur OSM prebuilt network, {name}, v{meta.get('version')}",
            "license": SHARE_ALIKE + " Zenodo record licence id: " + meta["license"]["id"],
            "source": "Zenodo, Prebuilt Electricity Network for PyPSA-Eur based on OpenStreetMap Data",
            "source_url": f"https://zenodo.org/records/{rec['id']}",
            "citation": "Xiong, B., Fioriti, D., Neumann, F., Riepin, I., Brown, T. (2025) Sci Data, "
            "doi:10.1038/s41597-025-04550-7; dataset doi:" + str(rec.get("doi")),
            "attribution": "Contains information from OpenStreetMap, (c) OpenStreetMap contributors",
            "snapshot_date": str(meta["publication_date"]),
            "version": str(meta.get("version")),
            "opt_in": OPT_IN,
            "rows": str(table.num_rows),
        }
        out.append(
            write_archive(
                table,
                f"{PYPSA_PREFIX}/zenodo={rec['id']}",
                f"{name}.parquet",
                attrs,
                {"LICENSE-ODbL.txt": _odbl_text()},
                config,
            )
        )
    return out


def oep_rows(table: str, page: int = 2000) -> Iterable[dict]:
    """All rows of an OEP ``grid`` table, paged in a total order.

    ``subst_id`` repeats across table versions, so ordering by it alone let tied rows swap
    between offset pages (2 rows lost per table). Rows are ordered by ``(version, <id>)``,
    which is unique, and every row is yielded as served.
    """
    import requests

    order = "mvlv_subst_id" if table.endswith("mvlv_substation") else "subst_id"
    s = requests.Session()
    s.headers["User-Agent"] = UA
    off = 0
    while True:
        r = s.get(
            f"{OEP_API}{table}/rows/",
            params={"limit": page, "offset": off, "orderby": ["version", order]},
            timeout=120,
        )
        r.raise_for_status()
        rows = r.json()
        if not rows:
            return
        yield from rows
        off += page


def oep_meta(table: str) -> dict:
    """OEP metadata for ``table`` (licence, sources)."""
    import requests

    r = requests.get(f"{OEP_API}{table}/meta/", headers={"User-Agent": UA}, timeout=60)
    r.raise_for_status()
    return r.json()


def oep_table(rows: list[dict]) -> pa.Table:
    """OEP rows to GeoParquet: EWKB hex columns to WKB, ``geometry`` in EPSG:4326.

    ``point``/``polygon`` are WGS84 and become ``geometry`` (polygon if present, else
    point). ``geom`` is the LAEA EPSG:3035 geometry and is kept as ``geom_3035`` WKB; for
    tables with only ``geom`` (mvlv) it is reprojected to ``geometry``.
    """
    import pandas as pd
    import shapely
    from pyproj import Transformer

    df = pd.DataFrame(rows)

    def wkb(col):
        if col not in df:
            return [None] * len(df)
        return [shapely.from_wkb(v) if isinstance(v, str) else None for v in df[col]]

    point, poly, geom = wkb("point"), wkb("polygon"), wkb("geom")
    tr = Transformer.from_crs(3035, 4326, always_xy=True)
    out = []
    for p, pg, g in zip(point, poly, geom):
        if pg is not None:
            out.append(pg)
        elif p is not None:
            out.append(p)
        elif g is not None:
            out.append(_reproject(g, tr))
        else:
            out.append(None)
    for col in ("point", "polygon", "geom"):
        if col in df:
            df = df.drop(columns=col)
    df["geom_3035"] = [None if g is None else g.wkb for g in geom]
    df["point_wgs84"] = [None if g is None else g.wkb for g in point]
    df["geometry"] = [None if g is None else g.wkb for g in out]
    types = sorted({g.geom_type for g in out if g is not None})
    return geo_metadata(pa.Table.from_pandas(df, preserve_index=False), types)


def _reproject(g, tr):
    import shapely

    x, y = tr.transform(*shapely.get_coordinates(g).T)
    return shapely.set_coordinates(g, list(zip(x, y)))


def archive_oep(
    config=None, tables: Iterable[str] = OEP_TABLES, snapshot: str | None = None
) -> list[str]:
    """Archive the OEP substation tables once under ``bkr/obs/energy/oep_substations``.

    Args:
        config: Configuration override.
        tables: OEP ``grid`` table names.
        snapshot: Snapshot date ``YYYY-MM-DD`` (default today, UTC).

    Returns:
        Paths written.
    """
    import datetime as dt

    snapshot = snapshot or dt.datetime.now(dt.timezone.utc).date().isoformat()
    out = []
    for name in tables:
        meta = oep_meta(name)
        lic = meta["resources"][0]["licenses"][0]
        table = oep_table(list(oep_rows(name)))
        attrs = {
            "title": f"Open Energy Platform grid.{name}",
            "license": f"{lic['title']} ({lic['path']}): {lic['instruction']} " + SHARE_ALIKE,
            "source": "Open Energy Platform, schema grid, table " + name,
            "source_url": f"https://openenergyplatform.org/dataedit/view/grid/{name}",
            "citation": f"Open Energy Platform grid.{name} (eGo data processing, {lic.get('attribution')})",
            "attribution": f"{lic.get('attribution')}; Contains information from OpenStreetMap, (c) OpenStreetMap contributors",
            "snapshot_date": snapshot,
            "opt_in": OPT_IN,
            "rows": str(table.num_rows),
        }
        out.append(
            write_archive(
                table,
                f"{OEP_PREFIX}/snapshot={snapshot}",
                f"{name}.parquet",
                attrs,
                {
                    "LICENSE-ODbL.txt": _odbl_text(),
                    f"oep-meta-{name}.json": json.dumps(meta, indent=1),
                },
                config,
            )
        )
    return out

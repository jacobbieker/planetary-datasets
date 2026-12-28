"""HIFLD electric power transmission lines (>= 69 kV, CONUS plus HI/PR/Guam), frozen 2025-08.

The HIFLD Open portal was retired on 2025-08-26. The ready store is SeerAI's GeoParquet
archive on Source Cooperative (``seerai/hifld/transmission-lines``, 94,619 features). This
module copies that one 44 MB file under ``bkr/obs/grid`` so the layer does not depend on a
third party's prefix, and reads it back.

Known defect inherited from the archive: ``SOURCEDATE`` and ``VAL_DATE`` were epoch
milliseconds squeezed into int32, so they are overflowed and unrecoverable; use the other
columns. The archive carries no CRS; the geometry is WGS84 lon/lat (EPSG:4326).
"""

from __future__ import annotations

import json

import pyarrow as pa
import pyarrow.parquet as pq

from planetary_datasets.common.vector_archive import open_archive, write_archive

PREFIX = "bkr/obs/grid/hifld_transmission_lines"
FILENAME = "transmission_lines.parquet"
SOURCE_URL = (
    "s3://us-west-2.opendata.source.coop/seerai/hifld/transmission-lines/"
    "transmission-lines/transmission-lines.parquet"
)
EXPECTED_ROWS = 94_619
UNRELIABLE = ("SOURCEDATE", "VAL_DATE")

LICENSE_TEXT = """\
HIFLD Open Electric Power Transmission Lines. Original publisher: US Department of
Homeland Security HIFLD (portal retired 2025-08-26); US government work.
Archive copy: SeerAI, Inc. (2025) "HIFLD Archive", released under the Creative Commons
Attribution 4.0 International licence (CC BY 4.0, https://creativecommons.org/licenses/by/4.0/):
"The HIFLD archive provided by SeerAI is released under the Creative Commons Attribution
4.0 International (CC BY 4.0)." (seerai/hifld/LICENSE.txt, Source Cooperative.)
Attribution: SeerAI, Inc. (2025). HIFLD Archive. Retrieved from https://www.seer.ai/
The Data Rescue Project / DataLumos copy (project 240591) states no licence on its page.
"""

ATTRS = {
    "title": "HIFLD Electric Power Transmission Lines (frozen 2025-08)",
    "license": "CC BY 4.0 (SeerAI archive of a US government work)",
    "source": "SeerAI HIFLD Archive on Source Cooperative; original DHS HIFLD Open",
    "source_url": SOURCE_URL,
    "citation": "SeerAI, Inc. (2025). HIFLD Archive. https://www.seer.ai/",
    "crs": "EPSG:4326 (not recorded in the source file)",
    "snapshot": "archive generated 2025-08-25; no updates (portal retired)",
    "unreliable_columns": "SOURCEDATE, VAL_DATE (int32-overflowed epoch ms)",
}


def with_crs(table: pa.Table) -> pa.Table:
    """Record EPSG:4326 in the GeoParquet ``geo`` metadata, which the source leaves null."""
    meta = dict(table.schema.metadata or {})
    geo = json.loads(meta[b"geo"])
    from pyproj import CRS

    geo["columns"][geo["primary_column"]]["crs"] = CRS.from_epsg(4326).to_json_dict()
    meta[b"geo"] = json.dumps(geo).encode()
    return table.replace_schema_metadata(meta)


def archive(source: str = SOURCE_URL, config=None) -> str:
    """Copy the SeerAI file to ``bkr/obs/grid/hifld_transmission_lines`` (once).

    Args:
        source: Parquet path or ``s3://`` URI (anonymous read).
        config: Configuration override.

    Returns:
        The path written. Raises ``AlreadyArchived`` if it exists, ``ValueError`` if the
        row count differs from the published 94,619.
    """
    if source.startswith("s3://"):
        import fsspec

        with fsspec.filesystem("s3", anon=True).open(source, "rb") as f:
            table = pq.read_table(f)
    else:
        table = pq.read_table(source)
    if table.num_rows != EXPECTED_ROWS:
        raise ValueError(f"expected {EXPECTED_ROWS} rows, got {table.num_rows}")
    return write_archive(
        with_crs(table), PREFIX, FILENAME, ATTRS, {"LICENSE.txt": LICENSE_TEXT}, config
    )


def read(config=None, drop_unreliable: bool = True):
    """Read the archive as a GeoDataFrame in EPSG:4326."""
    import geopandas as gpd

    with open_archive(PREFIX, FILENAME, config) as f:
        gdf = gpd.read_parquet(f)
    return gdf.drop(columns=list(UNRELIABLE)) if drop_unreliable else gdf

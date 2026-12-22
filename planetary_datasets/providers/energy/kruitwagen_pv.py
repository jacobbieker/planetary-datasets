"""Kruitwagen et al. (2021) global inventory of solar PV generating units, end of 2018.

Zenodo 10.5281/zenodo.5005868 (v1.0.0, 2021-10-27), licence CC BY 4.0. Two GeoParquet
files are archived once under ``bkr/obs/energy/kruitwagen_pv`` (the layer is frozen):

* ``predicted_set.parquet``: 68,661 predicted utility-scale polygons with area, capacity
  (``capacity_mw``), install date, country, GTI/PVOUT, land cover and yield columns.
* ``validation_polygons.parquet``: the labelled cross-validation (6,281) and test (7,263)
  polygons, with a ``split`` column.

Not archived: ``trn_polygons.geojson`` (training labels taken from OpenStreetMap in 2017,
so ODbL material) and the sampling tile files.
"""

from __future__ import annotations

import json
import pathlib
import zipfile

import pyarrow as pa

from planetary_datasets.common.vector_archive import write_archive

PREFIX = "bkr/obs/energy/kruitwagen_pv"
RECORD = "https://zenodo.org/records/5005868"
ZIP_URL = "https://zenodo.org/api/records/5005868/files/global_pv_inventory_all.zip/content"
ZIP_MD5 = "418adba10ebd05d079ed5be9ab6788dd"
DOI = "10.5281/zenodo.5005868"
EXPECTED = {"predicted_set": 68_661, "cv_polygons": 6_281, "test_polygons": 7_263}
LICENSE_TEXT = """\
Kruitwagen, L., Story, K., Friedrich, J., Byers, L., Skillman, S., & Hepburn, C. (2021).
A global inventory of solar photovoltaic generating units - dataset (v1.0.0).
Zenodo, https://doi.org/10.5281/zenodo.5005868 (record https://zenodo.org/records/5005868).
Licence stated on the Zenodo record: Creative Commons Attribution 4.0 International
(CC-BY-4.0, https://creativecommons.org/licenses/by/4.0/legalcode).
Paper: Nature 598, 604-610 (2021), https://doi.org/10.1038/s41586-021-03957-7.
The OSM-derived training polygons (trn_polygons.geojson, ODbL) are NOT part of this archive.
"""
ATTRS = {
    "license": "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/), stated on the Zenodo record",
    "source": "Zenodo record 5005868 v1.0.0, Kruitwagen et al. (2021)",
    "source_url": RECORD,
    "citation": (
        "Kruitwagen, L. et al. (2021) A global inventory of photovoltaic solar generating "
        "units. Nature 598, 604-610; dataset doi:10.5281/zenodo.5005868"
    ),
    "attribution": "Kruitwagen, Story, Friedrich, Byers, Skillman, Hepburn (2021), CC BY 4.0",
    "snapshot_date": "2018-12-31 (state of deployed capacity); record published 2021-10-27",
    "crs": "EPSG:4326",
}


def _read(zf: zipfile.ZipFile, name: str):
    import geopandas as gpd

    with zf.open(f"{name}.geojson") as f:
        return gpd.read_file(f)


def _jsonable(v):
    return v.tolist() if hasattr(v, "tolist") else v


def _table(gdf) -> pa.Table:
    """GeoParquet table; nested list columns (``wdpa_10km``, ``ind_comm_10km``) become JSON."""
    import io

    import pyarrow.parquet as pq

    gdf = gdf.copy()
    for col in gdf.columns.drop(gdf.geometry.name):
        if gdf[col].map(lambda v: isinstance(v, (list, tuple)) or hasattr(v, "tolist")).any():
            gdf[col] = gdf[col].map(lambda v: json.dumps(_jsonable(v), default=str))
    buf = io.BytesIO()
    gdf.to_parquet(buf)
    buf.seek(0)
    return pq.read_table(buf)


def build_tables(zip_path: str | pathlib.Path, expected: dict | None = None) -> dict[str, pa.Table]:
    """Read the Zenodo zip into the two GeoParquet tables.

    Args:
        zip_path: Local ``global_pv_inventory_all.zip``.
        expected: Row counts to require; default the published ``EXPECTED``.

    Returns:
        ``{"predicted_set": ..., "validation_polygons": ...}``.
    """
    import geopandas as gpd
    import pandas as pd

    with zipfile.ZipFile(zip_path) as zf:
        pred = _read(zf, "predicted_set")
        cv = _read(zf, "cv_polygons")
        test = _read(zf, "test_polygons")
    expected = EXPECTED if expected is None else expected
    for name, gdf in (("predicted_set", pred), ("cv_polygons", cv), ("test_polygons", test)):
        if len(gdf) != expected[name]:
            raise ValueError(f"{name}: expected {expected[name]} rows, got {len(gdf)}")
    cv["split"] = "cv"
    test["split"] = "test"
    val = pd.concat([cv, test], ignore_index=True)
    val = gpd.GeoDataFrame(val, geometry="geometry", crs="EPSG:4326")
    return {"predicted_set": _table(pred), "validation_polygons": _table(val)}


def archive(zip_path: str | pathlib.Path, config=None, expected: dict | None = None) -> list[str]:
    """Write both tables once under ``bkr/obs/energy/kruitwagen_pv``.

    Args:
        zip_path: Local Zenodo zip (md5 ``ZIP_MD5``).
        config: Configuration override.
        expected: Row counts to require (tests only).

    Returns:
        Paths written; raises ``AlreadyArchived`` if a file exists.
    """
    out = []
    for name, table in build_tables(zip_path, expected).items():
        attrs = {
            "title": f"Kruitwagen et al. global PV inventory: {name}",
            **ATTRS,
            "rows": str(table.num_rows),
        }
        out.append(
            write_archive(
                table, PREFIX, f"{name}.parquet", attrs, {"LICENSE.txt": LICENSE_TEXT}, config
            )
        )
    return out


def read(name: str = "predicted_set", config=None):
    """Read one archived table as a GeoDataFrame (EPSG:4326)."""
    import geopandas as gpd

    from planetary_datasets.common.vector_archive import open_archive

    with open_archive(PREFIX, f"{name}.parquet", config) as f:
        return gpd.read_parquet(f)


def attrs_of(name: str = "predicted_set", config=None) -> dict:
    """Licence and provenance attrs stored in the archive."""
    from planetary_datasets.common.vector_archive import read_archive

    return read_archive(PREFIX, f"{name}.parquet", config)[1]


__all__ = ["archive", "build_tables", "read", "attrs_of"]

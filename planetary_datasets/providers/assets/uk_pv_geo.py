"""UKPVGeo, crowd-sourced geometries of UK solar PV (ODbL, opt-in), in ``bkr/obs/energy/uk_pv_geo.icechunk``.

Stowell et al. (2020): 265,406 OpenStreetMap-derived PV features (mostly rooftop nodes, plus
farm polygons) with REPD matches, capacity where known (``capacity_repd_MWp``,
``capacity_osm_MWp``), roof/ground placement, orientation and polygon area. One frozen release
(Zenodo 4059881, published 2020-09-30), stored as one ``snapshot_date`` slice. ``latitude`` /
``longitude`` are a point inside each feature (the point itself for nodes); ``geometry_wkt`` holds
the full WGS84 geometry.

OPT-IN: ODbL 1.0 is share-alike. A database built from this store, or adapted from it, may be
distributed only under ODbL, with attribution to the authors and "OpenStreetMap contributors".
Keep it out of default readers and schedules (the Dagster asset is tagged manual).

Licence: Zenodo record licence "odc-odbl"; README: "UKPVGeo is open data, licensed under the Open
Data Commons Open Database License (ODbL) https://opendatacommons.org/licenses/odbl/ ... You are
free to copy, distribute, transmit and adapt our data, as long as you credit the source. If you
alter or build upon our data, you may distribute the result only under the same licence."
"""

from __future__ import annotations

import hashlib
import pathlib
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr

from planetary_datasets.providers.assets._register import RegisterProvider, frame_to_dataset

RECORD = "https://zenodo.org/api/records/4059881"
FILE = "ukpvgeo_geometries.geojson"
MD5 = "6aa0f4fbd6766c214b8ead48c556eec1"
SNAPSHOT = pd.Timestamp("2020-09-30")
USER_AGENT = "planetary-datasets (uk-pv-geo)"
LICENSE = (
    "ODC Open Database License (ODbL) 1.0, https://opendatacommons.org/licenses/odbl/ . Zenodo "
    "record 4059881 licence 'odc-odbl'. README: 'UKPVGeo is open data, licensed under the Open "
    "Data Commons Open Database License (ODbL). You are free to copy, distribute, transmit and "
    "adapt our data, as long as you credit the source. If you alter or build upon our data, you "
    "may distribute the result only under the same licence.' SHARE-ALIKE: opt-in use only."
)
ATTRS = {
    "title": "UKPVGeo: solar panels and solar farms in the UK (2020-09, frozen)",
    "source": "Stowell et al. (Open Climate Fix, Alan Turing Institute) and OpenStreetMap contributors",
    "source_url": "https://zenodo.org/records/4059881",
    "doi": "10.5281/zenodo.4059881",
    "license": LICENSE,
    "citation": (
        "Stowell, D., Kelly, J., Tanner, D., Taylor, J., Jones, E., Geddes, J., Chalstrey, E. "
        "(2020). Solar photovoltaic installations in the UK, production of a harmonised open "
        "dataset with high coverage. Scientific Data 7, 394. doi:10.1038/s41597-020-00739-0"
    ),
    "attribution": "UKPVGeo authors and OpenStreetMap contributors (c) OpenStreetMap, ODbL",
    "opt_in": "ODbL share-alike; not for default readers or schedules",
}
UNITS = {
    "capacity_repd_MWp": "MW",
    "capacity_osm_MWp": "MW",
    "area_sqm": "m2",
    "orientation": "degree",
    "latitude": "degrees_north",
    "longitude": "degrees_east",
}
TEXT_COLUMNS = ("osm_id", "old_repd_id", "source_capacity", "source_obj", "match_rule")


def parse(path: str | pathlib.Path) -> pd.DataFrame:
    """Read the geometries GeoJSON into a flat table with a point and the WKT geometry."""
    import geopandas as gpd

    gdf = gpd.read_file(path, engine="pyogrio")
    geom = gdf.geometry
    point = geom.representative_point()
    frame = pd.DataFrame(gdf.drop(columns="geometry"))
    for col in TEXT_COLUMNS:
        frame[col] = frame[col].astype(object).where(frame[col].notna(), "").astype(str)
    for col in ("repd_id", "osm_cluster_id", "repd_cluster_id"):
        frame[col] = frame[col].astype("float64")
    frame["geometry_type"] = geom.geom_type.to_numpy(object)
    frame["latitude"] = point.y.to_numpy("float64")
    frame["longitude"] = point.x.to_numpy("float64")
    frame["geometry_wkt"] = geom.to_wkt(rounding_precision=7).to_numpy(object)
    return frame


class UKPVGeoProvider(RegisterProvider):
    """The frozen UKPVGeo release; only the 2020-09 partition has data."""

    name = "uk-pv-geo"
    store_prefix = "bkr/obs/energy/uk_pv_geo.icechunk"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download and md5-check the GeoJSON; ``[]`` for any month but the release's."""
        if not self.partition_bounds(it)[0] <= SNAPSHOT < self.partition_bounds(it)[1]:
            return []
        dest = self.scratch(temp_dir, FILE)
        url = f"{RECORD}/files/{FILE}/content"
        digest = hashlib.md5()
        with requests.get(url, headers={"User-Agent": USER_AGENT}, stream=True, timeout=300) as r:
            r.raise_for_status()
            with open(dest, "wb") as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
                    digest.update(chunk)
        if digest.hexdigest() != MD5:
            raise ValueError(f"{FILE}: md5 {digest.hexdigest()} != {MD5}")
        return [str(dest)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Parse the GeoJSON into the snapshot dataset."""
        return frame_to_dataset(parse(input_files[0]), SNAPSHOT, ATTRS, UNITS)

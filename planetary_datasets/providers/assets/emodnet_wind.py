"""EMODnet Human Activities offshore wind farms (Europe), dated snapshots.

Store ``bkr/obs/energy/emodnet_wind.icechunk``: the EMODnet WFS layers ``emodnet:windfarms`` (points)
and ``emodnet:windfarmspoly`` (polygons) of offshore wind farms in 18 European countries (CETMAR,
updated yearly): name, country, number of turbines, power (MW), status (Approved, Planned,
Construction, Production, Dismantled, Test site), installation type, start year, update year,
distance to coast, area. One row per feature; ``geometry_kind`` is ``point`` or ``polygon``,
``latitude``/``longitude`` a point inside it and ``geometry_wkt`` the WGS84 geometry. Points and
polygons often describe the same farm; group by ``name`` and ``country``.

The WFS has no version; ``snapshot_date`` is the UTC day the layers were fetched and only the
current year's partition can be run. Annual partitions.

Licence: dataset metadata record (EMODnet GeoNetwork, id 8201070b-4b0b-4d54-8910-abcea5dce57f):
"Creative Commons CC-BY 4.0 https://creativecommons.org/licenses/by/4.0/" and "No limitations
on public access"; "The data originator is CETMAR."
"""

from __future__ import annotations

import json
import pathlib
from typing import List

import pandas as pd
import requests
import xarray as xr

from planetary_datasets.providers.assets._register import RegisterProvider, frame_to_dataset

WFS = "https://ows.emodnet-humanactivities.eu/wfs"
RECORD_ID = "8201070b-4b0b-4d54-8910-abcea5dce57f"
RECORD_URL = (
    "https://ows.emodnet-humanactivities.eu/geonetwork/srv/eng/csw?service=CSW&version=2.0.2"
    f"&request=GetRecordById&elementsetname=full&id={RECORD_ID}"
    "&outputschema=http://www.isotc211.org/2005/gmd"
)
USER_AGENT = "planetary-datasets (emodnet-wind)"
LAYERS = {"point": "emodnet:windfarms", "polygon": "emodnet:windfarmspoly"}
LICENSE = (
    "Creative Commons CC-BY 4.0 https://creativecommons.org/licenses/by/4.0/ (EMODnet metadata "
    "record " + RECORD_ID + ": 'Creative Commons CC-BY 4.0'; 'No limitations on public access'; "
    "'The data originator is CETMAR.')"
)
ATTRS = {
    "title": "EMODnet Human Activities: offshore wind farms (points and polygons)",
    "source": "EMODnet Human Activities, data originator CETMAR",
    "source_url": "https://emodnet.ec.europa.eu/en/human-activities",
    "metadata_url": RECORD_URL,
    "license": LICENSE,
    "citation": "EMODnet Human Activities (CETMAR), Wind Farms. https://emodnet.ec.europa.eu/en/human-activities",
    "attribution": "EMODnet Human Activities, CETMAR; CC BY 4.0",
    "snapshot_note": "snapshot_date is the UTC fetch day; the WFS is unversioned",
}
UNITS = {
    "power_mw": "MW",
    "dist_coast_m": "m",
    "area_km2": "km2",
    "latitude": "degrees_north",
    "longitude": "degrees_east",
}
TEXT = ("country", "name", "status", "installation_type", "notes", "layer")


def parse(collections: dict[str, dict]) -> pd.DataFrame:
    """GeoJSON FeatureCollections (``{"point": ..., "polygon": ...}``) -> one table."""
    from shapely.geometry import shape

    rows = []
    for kind, collection in collections.items():
        for feat in collection["features"]:
            props = feat["properties"]
            geom = shape(feat["geometry"])
            point = geom.representative_point()
            rows.append(
                {
                    "geometry_kind": kind,
                    "country": props.get("country"),
                    "name": props.get("name"),
                    "n_turbines": props.get("n_turbines"),
                    "power_mw": props.get("power_mw"),
                    "status": props.get("status"),
                    "installation_type": props.get("type_inst"),
                    "start_year": props.get("year"),
                    "update_year": props.get("updateyear"),
                    "dist_coast_m": props.get("dist_coast"),
                    "area_km2": props.get("area_sqkm"),
                    "notes": props.get("notes"),
                    "latitude": point.y,
                    "longitude": point.x,
                    "geometry_wkt": geom.wkt,
                }
            )
    frame = pd.DataFrame(rows)
    for col in ("n_turbines", "start_year", "update_year"):
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    for col in ("power_mw", "dist_coast_m", "area_km2"):
        frame[col] = pd.to_numeric(frame[col], errors="coerce").astype("float64")
    return frame


class EMODnetWindProvider(RegisterProvider):
    """EMODnet offshore wind farms; partition = year, snapshot = fetch day (current year only)."""

    name = "emodnet-wind"
    store_prefix = "bkr/obs/energy/emodnet_wind.icechunk"
    partition_freq = "YS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download both layers as GeoJSON; ``[]`` unless ``it`` is in the current year."""
        if self.partition_bounds(it)[0].year != pd.Timestamp.now("UTC").year:
            return []
        paths = []
        for kind, layer in LAYERS.items():
            params = {
                "service": "WFS",
                "version": "2.0.0",
                "request": "GetFeature",
                "typeNames": layer,
                "outputFormat": "application/json",
                "srsName": "EPSG:4326",
            }
            response = requests.get(
                WFS, params=params, headers={"User-Agent": USER_AGENT}, timeout=300
            )
            response.raise_for_status()
            dest = self.scratch(temp_dir, f"{kind}.json")
            dest.write_bytes(response.content)
            paths.append(str(dest))
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Parse the two layers into one snapshot dataset dated today (UTC)."""
        collections = {
            kind: json.loads(pathlib.Path(path).read_text())
            for kind, path in zip(LAYERS, input_files)
        }
        return frame_to_dataset(
            parse(collections), pd.Timestamp.now("UTC").normalize().tz_localize(None), ATTRS, UNITS
        )

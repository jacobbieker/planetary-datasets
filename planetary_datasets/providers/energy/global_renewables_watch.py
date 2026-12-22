"""Global Renewables Watch v1.0 (2024Q2): solar PV polygons and wind turbine points.

Source: ``github.com/microsoft/global-renewables-watch`` release v1.0 (GeoPackages), Robinson
et al. 2025, arXiv 2503.14860. Detections from PlanetScope imagery 2017Q4-2024Q2 with an
estimated construction year/quarter and the 2018 land cover.

Licence is ambiguous and so this is a research opt-in, never a default reader or schedule:
the repository LICENSE is MIT (software), and the maintainer states in issue #13 that the
data are CDLA-Permissive-2.0, but no licence statement sits in the repository itself.

Layout (static, one file per layer, never overwritten)::

    bkr/obs/energy/global_renewables_watch/{solar,wind}.parquet   GeoParquet, EPSG:4326
    bkr/obs/energy/global_renewables_watch/LICENSE.txt, README.md

Caveats: ``construction_year`` 2017 includes everything built before the 2017Q4 baseline
(about 39 % of wind turbines); ``area`` is in the source's EPSG:3857 m^2 (inflated away
from the equator), so use ``local_utm_*`` for wind or recompute area from the geometry.
"""

from __future__ import annotations

import io
import json
from typing import Mapping

import pyarrow as pa
import pyarrow.parquet as pq

from planetary_datasets.config import Config, get_config

PREFIX = "bkr/obs/energy/global_renewables_watch"
RELEASE_URL = "https://github.com/microsoft/global-renewables-watch/releases/download/v1.0/"
LAYERS = {"solar": "solar_all_2024q2_v1.gpkg", "wind": "wind_all_2024q2_v1.gpkg"}
META_KEY = b"planetary_datasets"

LICENSE_TEXT = """\
Global Renewables Watch v1.0 dataset (solar_all_2024q2_v1.gpkg, wind_all_2024q2_v1.gpkg).
Licence status: AMBIGUOUS. Research opt-in only; keep out of default readers and schedules.

1. Repository LICENSE (https://github.com/microsoft/global-renewables-watch/blob/main/LICENSE),
   covers the repository, written for software:
   "MIT License. Copyright (c) Microsoft Corporation. Permission is hereby granted, free of
   charge, to any person obtaining a copy of this software and associated documentation
   files (the "Software"), to deal in the Software without restriction, ..."

2. Maintainer statement (calebrob6, 2026-11-27, issue #13 "License of the released datasets",
   https://github.com/microsoft/global-renewables-watch/issues/13):
   "Hi @ctoffalini they are covered under CDLA-Permissive-2.0 -- does this answer your
   questions?"

3. Issue #14 ("License for the GRW v1.0 dataset") asks the same question and was still open
   with no repository-level licence file for the data when this copy was made (2026-12-22).

Caveat: CDLA-Permissive-2.0 is the maintainer's comment, not a licence file shipped with the
data. The README and release page carry no data licence. Use for research; re-check before
redistributing or commercial use.
Citation: Robinson, C. et al. (2025). Global Renewables Watch: A Temporal Dataset of Solar and
Wind Energy Derived from Satellite Imagery. arXiv:2503.14860.
"""

ATTRS = {
    "title": "Global Renewables Watch v1.0 (2024Q2) solar PV polygons and wind turbine points",
    "license": "AMBIGUOUS: repo LICENSE MIT (software); maintainer states CDLA-Permissive-2.0 "
    "(github.com/microsoft/global-renewables-watch/issues/13). Research opt-in; see LICENSE.txt",
    "source": "Microsoft / Planet / Univ. Global Renewables Watch, GitHub release v1.0",
    "source_url": "https://github.com/microsoft/global-renewables-watch/releases/tag/v1.0",
    "citation": "Robinson et al. (2025), arXiv:2503.14860",
    "snapshot_date": "2024Q2 (release v1.0); archived 2026-12-22",
    "crs": "EPSG:4326 (source EPSG:3857, reprojected); local_utm_x/y kept for wind",
}


class AlreadyArchived(FileExistsError):
    """The target exists; archives are append-only and never overwritten."""


def _fs(config: Config):
    import fsspec

    if config.use_local_store:
        return fsspec.filesystem("file")
    return fsspec.filesystem("s3", **config.fsspec_storage_options())


def archive(
    layer: str, gpkg_path: str, config: Config | None = None, attrs: Mapping[str, str] | None = None
) -> str:
    """Write one layer to ``bkr/obs/energy/global_renewables_watch/<layer>.parquet`` (once).

    Args:
        layer: ``solar`` or ``wind``.
        gpkg_path: Local path of the release GeoPackage.
        config: Configuration override.
        attrs: Extra attributes for the Parquet metadata.

    Returns:
        The path written. Raises :class:`AlreadyArchived` if it exists.
    """
    import geopandas as gpd

    config = config or get_config()
    fs = _fs(config)
    root = config.store_path(PREFIX)
    target = f"{root.rstrip('/')}/{layer}.parquet"
    if fs.exists(target):
        raise AlreadyArchived(target)
    gdf = gpd.read_file(gpkg_path).to_crs(4326)
    fs.makedirs(root, exist_ok=True)
    meta = {**ATTRS, "layer": layer, "rows": str(len(gdf)), **(attrs or {})}
    buf = io.BytesIO()
    gdf.to_parquet(buf, index=False)
    table = pq.read_table(buf)
    table = table.replace_schema_metadata(
        {**(table.schema.metadata or {}), META_KEY: json.dumps(meta, sort_keys=True).encode()}
    )
    for name, text in {"LICENSE.txt": LICENSE_TEXT, "README.md": _readme()}.items():
        path = f"{root.rstrip('/')}/{name}"
        if not fs.exists(path):
            with fs.open(path, "w") as f:
                f.write(text)
    with fs.open(target, "wb") as f:
        pq.write_table(table, f, compression="zstd", row_group_size=100_000)
    return target


def _readme() -> str:
    return "\n".join(
        [f"# {ATTRS['title']}", ""]
        + [f"- **{k}**: {v}" for k, v in ATTRS.items() if k != "title"]
        + ["", "See LICENSE.txt.", ""]
    )


def read(layer: str, config: Config | None = None):
    """Read a layer as a GeoDataFrame (EPSG:4326). Research opt-in: see ``LICENSE.txt``."""
    import geopandas as gpd

    config = config or get_config()
    path = f"{config.store_path(PREFIX).rstrip('/')}/{layer}.parquet"
    with _fs(config).open(path, "rb") as f:
        return gpd.read_parquet(f)


def download(layer: str, dest_dir) -> str:
    """Download a layer's GeoPackage into ``dest_dir`` (an existing, empty directory)."""
    import pathlib

    import requests

    path = pathlib.Path(dest_dir) / LAYERS[layer]
    with requests.get(
        RELEASE_URL + LAYERS[layer],
        stream=True,
        timeout=120,
        headers={"User-Agent": "planetary-datasets (global-renewables-watch)"},
    ) as r:
        r.raise_for_status()
        with open(path, "wb") as f:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
    return str(path)

"""Satellogic EarthView 1 m imagery, read in place from the AWS Open Data bucket.

``s3://satellogic-earthview`` (anonymous, https://satellogic-earthview.s3.us-west-2.amazonaws.com)
holds about 7 million 384 x 384 px, 1 m tiles of Satellogic NewSat L1 imagery (red, green, blue
and near-infrared, July to December 2022, worldwide but patchy) as Cloud-Optimized GeoTIFFs, one
top-of-atmosphere (``_TOA``, uint16) and one 8-bit ``_VISUAL`` file per tile and date. Nothing is
copied. The bucket ships its own footprint index, ``colab/satellogic-earthview-items.parquet``
(path, UTM zone, region, date and a footprint polygon per tile); :func:`search` filters it and
:func:`read` range-reads only the pixels of the box from the tile COGs.

The TOA files record no scale. Their values (0 to about 2700 over Hawaii) fit reflectance
x 10000, so ``read`` multiplies by ``scale`` (default 0.0001); this is an inference, not a
documented scale. Zero is nodata.

Licence: CC BY 4.0, stated in every tile's STAC metadata ("license": "CC-BY-4.0"; provider
Satellogic, processor, producer and licensor; hosted by the AWS Open Data Sponsorship Program).
Attribution carried on the arrays: "Satellogic EarthView (CC BY 4.0), hosted by the AWS Open Data
Sponsorship Program". The user decided to use this set for pre-training only.

Environment: ``rasterio``, ``pyarrow``, ``fsspec`` and ``shapely``; no credentials.
"""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np
import pandas as pd
import pyarrow.compute as pc
import shapely
import xarray as xr

from planetary_datasets.providers.imagery import _cog

BASE_URL = "https://satellogic-earthview.s3.us-west-2.amazonaws.com"
INDEX_URL = f"{BASE_URL}/colab/satellogic-earthview-items.parquet"
LICENSE = "CC-BY-4.0"
LICENSE_URL = "https://creativecommons.org/licenses/by/4.0/"
ATTRIBUTION = "Satellogic EarthView (CC BY 4.0), hosted by the AWS Open Data Sponsorship Program"
BANDS = ("red", "green", "blue", "nir")
RESOLUTION = 1.0


def epsg_of_zone(zone: str) -> str:
    """The UTM CRS of an index zone such as ``04N`` or ``33S``."""
    number, hemisphere = int(zone[:-1]), zone[-1].upper()
    if not (1 <= number <= 60 and hemisphere in "NS"):
        raise ValueError(f"not a UTM zone: {zone!r}")
    return f"EPSG:{32600 + number if hemisphere == 'N' else 32700 + number}"


def tile_href(json_path: str, product: str = "TOA") -> str:
    """URL of a tile's ``TOA`` or ``VISUAL`` GeoTIFF from its index ``json_path``."""
    if product not in ("TOA", "VISUAL"):
        raise ValueError(f"product must be TOA or VISUAL, not {product!r}")
    head, name = json_path.replace("/json/", "/tif/").rsplit("/", 1)
    stem = name.removesuffix("_metadata.json")
    return f"{BASE_URL}/{head}/{stem}_{product}.tif"


def search(
    bbox: Sequence[float],
    start: str,
    end: str,
    index: str = INDEX_URL,
) -> pd.DataFrame:
    """Tiles whose footprint meets ``bbox`` (west, south, east, north, degrees) in ``start..end``.

    Reads the bucket's own index (about 270 MB, range-read; the footprints are filtered here).
    Returns one row per tile with ``id``, ``zone``, ``crs``, ``date`` and ``href_toa``.
    """
    _cog.check_bbox(bbox)
    table = _cog.read_index(index, ["json_path", "zone", "date", "geometry"])
    day = pc.and_(
        pc.greater_equal(table["date"], pd.Timestamp(start).to_datetime64()),
        pc.less_equal(table["date"], pd.Timestamp(end).to_datetime64()),
    )
    table = table.filter(day)
    columns = ["id", "zone", "crs", "date", "href_toa"]
    if table.num_rows == 0:
        return pd.DataFrame(columns=columns)
    footprints = shapely.from_wkb(table["geometry"].to_numpy(zero_copy_only=False))
    hit = shapely.intersects(footprints, shapely.box(*bbox))
    table = table.drop_columns(["geometry"]).filter(hit.tolist())
    frame = table.to_pandas()
    frame["id"] = frame["json_path"].str.rsplit("/", n=1).str[-1].str.removesuffix("_metadata.json")
    frame["crs"] = frame["zone"].map(epsg_of_zone)
    frame["href_toa"] = frame["json_path"].map(tile_href)
    return frame[columns].sort_values(["date", "id"]).reset_index(drop=True)


def read(bbox: Sequence[float], tiles: pd.DataFrame, scale: float = 0.0001) -> xr.DataArray:
    """``bbox`` from the TOA COGs of ``tiles`` as a ``(band, y, x)`` float32 array at 1 m.

    ``tiles`` are rows of :func:`search` in one UTM zone (their order is the paint order: a
    later tile covers an earlier one where both have data). Zero is nodata and becomes NaN.
    """
    _cog.check_bbox(bbox)
    if tiles.empty:
        raise ValueError("no tiles to read")
    crs = tiles["crs"].unique()
    if len(crs) != 1:
        raise ValueError(f"tiles span several UTM zones {sorted(crs)}; read one zone at a time")
    bounds = _cog.query_bounds(bbox, crs[0])
    data, transform = _cog.read_window(
        list(tiles["href_toa"][::-1]), bounds, nodata=0, dtype="uint16", res=RESOLUTION
    )
    array = np.where(data == 0, np.nan, data.astype("float32") * scale).astype("float32")
    y, x = _cog.grid(transform, *array.shape[1:])
    return xr.DataArray(
        array,
        dims=("band", "y", "x"),
        coords={"band": list(BANDS), "y": y, "x": x},
        name="reflectance",
        attrs={
            "crs": crs[0],
            "dates": sorted({str(pd.Timestamp(d).date()) for d in tiles["date"]}),
            "units": "top-of-atmosphere reflectance (assumed DN x 0.0001)",
            "license": LICENSE,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION,
            "source_url": f"{BASE_URL}/index.html",
        },
    )

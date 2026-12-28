"""Bavaria 20 cm digital orthophotos (DOP20 RGB), read in place from the state's open-data host.

The Bayerische Vermessungsverwaltung publishes Bavaria-wide aerial orthophotos at 20 cm as
1 km x 1 km GeoTIFF tiles (EPSG:25832, 3-band uint8, 256 px internal tiles, LZW, no overviews)
at ``https://download1.bayernwolke.de/a/dop20/data/32<E>_<N>.tif``, where E and N are the tile's
south-west corner in kilometres (the leading 32 is the UTM zone, so 698000 m east is
``32698``). Tiles are named by position, so no index is needed: ``tiles`` computes the names that
cover a box. Nothing is copied; ``read`` range-reads only the pixels of the box.

Licence: CC BY 4.0, from the product record of the open-data catalogue
(https://geodaten.bayern.de/opengeodata/json/opengeodata_datensaetze.json, product ``dop20rgb``,
``produkt_lizenz``: "CC BY 4.0") and the terms page
(https://www.geodaten.bayern.de/odd/m/3/html/nutzungsbedingungen.html). Attribution carried on the
arrays: "Bayerische Vermessungsverwaltung - www.geodaten.bayern.de". The flight date is not
recorded in the tiles (the delivery is "losweise", by lots), so none is attached.

Environment: ``rasterio`` and ``requests``; no credentials.
"""

from __future__ import annotations

import math
from collections.abc import Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.download import url_status
from planetary_datasets.providers.imagery import _cog

BASE_URL = "https://download1.bayernwolke.de/a/dop20/data"
CRS = "EPSG:25832"
TILE_M = 1000
RESOLUTION = 0.2
MAX_TILES = 400
LICENSE = "CC BY 4.0"
LICENSE_URL = "https://creativecommons.org/licenses/by/4.0/deed.de"
TERMS_URL = "https://www.geodaten.bayern.de/odd/m/3/html/nutzungsbedingungen.html"
ATTRIBUTION = "Bayerische Vermessungsverwaltung - www.geodaten.bayern.de"
BANDS = ("red", "green", "blue")


def tile_href(east_km: int, north_km: int) -> str:
    """URL of the tile whose south-west corner is at (``east_km``, ``north_km``) in EPSG:25832."""
    return f"{BASE_URL}/32{east_km:03d}_{north_km}.tif"


def tiles(bbox: Sequence[float], check: bool = True) -> pd.DataFrame:
    """The tiles covering ``bbox`` (west, south, east, north, degrees) as ``id`` and ``href``.

    With ``check`` each tile is probed with a HEAD request and the ones the host does not hold
    (outside Bavaria; 404 or 403) are left out; any other status raises. A box of more than
    ``MAX_TILES`` tiles raises ``ValueError`` before any request is sent.
    """
    _cog.check_bbox(bbox)
    west, south, east, north = _cog.query_bounds(bbox, CRS)
    columns = range(math.floor(west / TILE_M), math.ceil(east / TILE_M))
    lines = range(math.floor(south / TILE_M), math.ceil(north / TILE_M))
    if len(columns) * len(lines) > MAX_TILES:
        raise ValueError(
            f"the box covers {len(columns) * len(lines)} tiles of 1 km, more than the limit of "
            f"{MAX_TILES}; use a smaller box"
        )
    rows = [{"id": f"32{e:03d}_{n}", "href": tile_href(e, n)} for e in columns for n in lines]
    frame = pd.DataFrame(rows, columns=["id", "href"])
    if not check or frame.empty:
        return frame
    status = frame["href"].map(url_status)
    odd = status[~status.isin([200, 403, 404])]
    if len(odd):
        raise RuntimeError(f"unexpected status {odd.iloc[0]} for {frame['href'][odd.index[0]]}")
    return frame[status == 200].reset_index(drop=True)


def read(bbox: Sequence[float], tile_rows: pd.DataFrame) -> xr.DataArray:
    """``bbox`` from the COGs of ``tile_rows`` as a ``(band, y, x)`` uint8 array at 0.2 m.

    The grid is EPSG:25832. Pixels outside every tile are 0 (the files carry no nodata value).
    """
    _cog.check_bbox(bbox)
    if tile_rows.empty:
        raise ValueError("no Bavarian tiles cover the box")
    bounds = _cog.query_bounds(bbox, CRS)
    data, transform = _cog.read_window(
        list(tile_rows["href"]), bounds, nodata=0, dtype="uint8", res=RESOLUTION
    )
    y, x = _cog.grid(transform, *data.shape[1:])
    return xr.DataArray(
        np.asarray(data),
        dims=("band", "y", "x"),
        coords={"band": list(BANDS), "y": y, "x": x},
        name="orthophoto",
        attrs={
            "crs": CRS,
            "units": "8-bit colour",
            "license": LICENSE,
            "license_url": LICENSE_URL,
            "terms_url": TERMS_URL,
            "attribution": ATTRIBUTION,
            "source_url": "https://geodaten.bayern.de/opengeodata/OpenDataDetail.html?pn=dop20",
        },
    )

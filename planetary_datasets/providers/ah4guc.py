"""AH4GUC global 1 km anthropogenic heat flux, 2010s and 2050s (Varquez et al. 2021).

Source: figshare article 12612458 (v6), 26 single-band GeoTIFFs (EPSG:4326, 1/120 degree,
21600 x 43200, int32 = W m-2 x 100000, no nodata): ``AHE_<2010|2050>_<MM>_average.tif`` monthly
means and ``AHE_<2010|2050>_year.tif`` annual means. 2050s is one business-as-usual scenario
(RCP8.5 / SSP3). The hourly-representative maps are only on the authors' university server and
are not mirrored here (that server did not answer on 2026-12-22). A 0.5 degree OpenBench
climatology of the 2010s exists on Zenodo (24987470); this store supersedes it at 1 km.
Not on Source Cooperative or dynamical.org (full catalogue checked 2026-12-22).

Store ``bkr/obs/urban/ah4guc.icechunk``: ``ahe(period, month, lat, lon)`` int32 with CF
``scale_factor`` 1e-5, units W m-2; ``month`` 1..12 monthly means and 0 = annual mean;
``period`` is ``2010`` or ``2050``; chunks 1 x 1 x 2160 x 2160.

Licence: the figshare record carries no licence field. The Scientific Data article is
CC BY 4.0 and the OpenBench derivative record (Zenodo 24987470) states "distributed under the
source CC BY 4.0 license"; recorded here as CC BY 4.0, attribution required.
Citation: Varquez, Kiyomoto, Khanh, Kanda, 2021, Global 1-km present and future hourly
anthropogenic heat flux, Sci. Data 8, 64, doi:10.1038/s41597-021-00850-w; data
doi:10.6084/m9.figshare.12612458.v6.

    python -m planetary_datasets.providers.ah4guc <directory with the 26 GeoTIFFs>
"""

from __future__ import annotations

import pathlib
import sys

import numpy as np
import xarray as xr
from loguru import logger

STORE_PREFIX = "bkr/obs/urban/ah4guc.icechunk"
SOURCE_URL = "https://doi.org/10.6084/m9.figshare.12612458.v6"
FIGSHARE_API = "https://api.figshare.com/v2/articles/12612458/files?page_size=200"
LICENSE = (
    "CC BY 4.0 (figshare record has no licence field; "
    "article and OpenBench derivative state CC BY 4.0)"
)
CITATION = (
    "Varquez et al. (2021) Sci. Data 8, 64, doi:10.1038/s41597-021-00850-w; "
    "data doi:10.6084/m9.figshare.12612458.v6"
)
PERIODS = (2010, 2050)
SCALE = 1e-5
CHUNK = 2160


def file_name(period: int, month: int) -> str:
    """Source file for ``period`` and ``month`` (0 = annual mean)."""
    return f"AHE_{period}_year.tif" if month == 0 else f"AHE_{period}_{month:02d}_average.tif"


def create(store, height: int, width: int, lat, lon, chunk: int = CHUNK) -> None:
    """Write coordinates and the empty ``ahe`` array."""
    import zarr

    ds = xr.Dataset(
        coords={
            "period": (
                "period",
                np.array(PERIODS, dtype="int16"),
                {"long_name": "decade (2010s, 2050s)"},
            ),
            "month": (
                "month",
                np.arange(13, dtype="int8"),
                {"long_name": "month, 0 = annual mean"},
            ),
            "lat": ("lat", lat, {"units": "degrees_north"}),
            "lon": ("lon", lon, {"units": "degrees_east"}),
        },
        attrs={
            "title": "AH4GUC anthropogenic heat flux, 1 km, 2010s and 2050s",
            "source": "Varquez et al. 2021, figshare",
            "source_url": SOURCE_URL,
            "license": LICENSE,
            "citation": CITATION,
            "attribution": CITATION,
            "scenario": "2050s: RCP8.5 / SSP3 business-as-usual",
            "Conventions": "CF-1.8",
        },
    )  # fmt: skip
    ds.to_zarr(store, mode="w", consolidated=False)
    zarr.open_group(store, mode="r+").create_array(
        "ahe", shape=(len(PERIODS), 13, height, width), chunks=(1, 1, chunk, chunk), dtype="int32",
        fill_value=0, dimension_names=("period", "month", "lat", "lon"),
        attributes={
            "long_name": "anthropogenic heat flux",
            "units": "W m-2",
            "scale_factor": SCALE,
        },
    )  # fmt: skip


def copy_one(store, path, period: int, month: int, rows: int = CHUNK) -> None:
    """Copy one GeoTIFF strip by strip into ``ahe[period, month]``."""
    import rasterio
    import zarr
    from rasterio.windows import Window

    arr = zarr.open_group(store, mode="r+")["ahe"]
    p, m = PERIODS.index(period), month
    with rasterio.open(path) as f:
        if (f.height, f.width) != arr.shape[2:]:
            raise ValueError(f"{path} is {f.height}x{f.width}, store has {arr.shape[2:]}")
        for r0 in range(0, f.height, rows):
            h = min(rows, f.height - r0)
            arr[p, m, r0 : r0 + h, :] = f.read(1, window=Window(0, r0, f.width, h))


def grid(path):
    """``(height, width, lat, lon)`` of cell centres of a north-up EPSG:4326 GeoTIFF."""
    import rasterio

    with rasterio.open(path) as f:
        t = f.transform
        if t.b or t.d or t.e >= 0 or f.crs is None or f.crs.to_epsg() != 4326:
            raise ValueError(f"{path}: need a north-up EPSG:4326 grid")
        return (
            f.height,
            f.width,
            t.f + (np.arange(f.height) + 0.5) * t.e,
            t.c + (np.arange(f.width) + 0.5) * t.a,
        )


def write_store(repo, directory, chunk: int = CHUNK) -> int:
    """Create the store from the GeoTIFFs in ``directory``, one commit each; returns the count."""
    from planetary_datasets.common.store import has_committed_data

    if has_committed_data(repo):
        raise RuntimeError("store already holds data; AH4GUC is written once, never over it")
    d = pathlib.Path(directory)
    found = [(p, m) for p in PERIODS for m in range(13) if (d / file_name(p, m)).exists()]
    if not found:
        raise FileNotFoundError(f"no AHE_*.tif in {d}")
    h, w, lat, lon = grid(d / file_name(*found[0]))
    session = repo.writable_session("main")
    create(session.store, h, w, lat, lon, chunk)
    session.commit("create AH4GUC grid")
    for p, m in found:
        session = repo.writable_session("main")
        copy_one(session.store, d / file_name(p, m), p, m, chunk)
        session.commit(f"AH4GUC {p} month {m}")
        logger.info(f"{file_name(p, m)} written")
    return len(found)


def main(argv=None) -> None:
    from planetary_datasets.config import get_config

    a = list(sys.argv[1:] if argv is None else argv)
    if len(a) != 1:
        raise SystemExit(__doc__)
    write_store(get_config().icechunk_repo(STORE_PREFIX), a[0])


if __name__ == "__main__":
    main()

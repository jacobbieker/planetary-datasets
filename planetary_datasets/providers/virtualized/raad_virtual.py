"""Reading the virtual Icechunk stores that the Australian Antarctic Division publishes.

``ausantarctic/gebco``, ``ausantarctic/ibcso`` and ``ausantarctic/bedmachine`` on Source
Cooperative each hold Cloud-Optimized GeoTIFFs and, beside them, an Icechunk repository per
release (``virtual/<dataset>/icechunk``) whose chunks are byte ranges of those GeoTIFFs,
fetched over HTTPS from ``https://data.source.coop/``. Nothing here copies or writes data:
this module opens those repositories anonymously, gives their overview pyramid a uniform name,
and samples them by longitude and latitude.

A repository holds one array per variable on the full grid (dimensions ``y``, ``x``) and, for
the COGs that have overviews, one per overview factor named ``<variable>_x<factor>`` on its
own coordinates ``y_x<factor>``, ``x_x<factor>``. :func:`open_level` returns any one level as
a Dataset with the plain names.

Vertical datums differ between the products and must not be mixed: GEBCO is height above
mean sea level, BedMachine is height above the EIGEN-6C4 geoid, and the IBCSO files do not
state their datum. Every elevation variable carries ``vertical_datum`` and ``positive``
attributes saying what its publisher states; do not difference variables of different
products without reconciling them first.

Where the GeoTIFF used a predictor (GEBCO 2025 and 2026) its chunks carry the
``imagecodecs_delta`` filter, so reading those needs ``imagecodecs`` installed.
"""

from __future__ import annotations

import dataclasses
import re
from typing import TYPE_CHECKING, Any, Sequence

import numpy as np
from loguru import logger

from planetary_datasets.common.download import _with_retries

if TYPE_CHECKING:
    import icechunk
    import xarray as xr

BUCKET = "us-west-2.opendata.source.coop"
REGION = "us-west-2"
#: Where the references point: the HTTPS front of the same bucket.
SOURCE_URL = "https://data.source.coop/"

_LEVEL = re.compile(r"^(?P<name>.+)_x(?P<factor>\d+)$")


@dataclasses.dataclass(frozen=True)
class Release:
    """One published release of a dataset, and the terms it is used under.

    Attributes:
        dataset: Name of the virtual store directory, e.g. ``gebco-2026``.
        prefix: Prefix of the Icechunk repository in the Source Cooperative bucket.
        title: Human title.
        license: SPDX identifier, or ``other`` with the terms in ``license_note``.
        license_note: Where the terms are stated, and what they require.
        attribution: Text that users of the data must show.
        citation: Full recommended citation.
        doi: DOI of the release (empty if the publisher gives none).
        crs: EPSG code of the grid.
        vertical: ``{variable: (vertical_datum, positive)}`` for elevation variables, as the
            publisher states them (``positive`` is ``up`` for heights, so negative depths).
        nodata: ``{variable: value}`` that the arrays mark as missing; masked to NaN on open
            if the store did not already do so.
    """

    dataset: str
    prefix: str
    title: str
    license: str
    license_note: str
    attribution: str
    citation: str
    doi: str
    crs: str
    vertical: dict[str, tuple[str, str]] = dataclasses.field(default_factory=dict)
    nodata: dict[str, float] = dataclasses.field(default_factory=dict)

    @property
    def attrs(self) -> dict[str, str]:
        """The provenance written onto every Dataset opened from this release."""
        return {
            "title": self.title,
            "license": self.license,
            "license_note": self.license_note,
            "attribution": self.attribution,
            "citation": self.citation,
            "doi": self.doi,
            "source": f"{SOURCE_URL}{self.prefix.rsplit('/icechunk', 1)[0]}",
            "crs": self.crs,
            "comment": (
                "Read in place: chunks of this virtual Icechunk store are byte ranges of the "
                "publisher's Cloud-Optimized GeoTIFFs; nothing is copied."
            ),
        }


def authorized_containers() -> "dict[str, Any]":
    """The anonymous HTTPS credential the stores' virtual chunk container needs.

    Raises:
        RuntimeError: If this icechunk has no ``credentials.HttpAccess`` (it is older than 2).
    """
    import icechunk

    access = getattr(getattr(icechunk, "credentials", None), "HttpAccess", None)
    if access is None:
        raise RuntimeError("icechunk >= 2 is needed: icechunk.credentials.HttpAccess is missing")
    return icechunk.containers_credentials({SOURCE_URL: access})


def open_repo(
    prefix: str, *, bucket: str = BUCKET, region: str = REGION, retries: int = 4
) -> "icechunk.Repository":
    """Open a published repository read-only and anonymously, retrying transient failures.

    Args:
        prefix: Repository prefix, e.g. ``ausantarctic/gebco/virtual/gebco-2026/icechunk``.
        bucket: Bucket holding it.
        region: Bucket region.
        retries: Attempts before the last error is raised.

    Returns:
        A repository whose HTTPS virtual chunks are authorised.
    """
    import icechunk

    def attempt() -> "icechunk.Repository":
        storage = icechunk.s3_storage(bucket=bucket, prefix=prefix, region=region, anonymous=True)
        return icechunk.Repository.open(
            storage, authorize_virtual_chunk_access=authorized_containers()
        )

    repo = _with_retries(attempt, f"s3://{bucket}/{prefix}", retries=retries, backoff=2.0)
    if repo is None:
        raise FileNotFoundError(f"no Icechunk repository at s3://{bucket}/{prefix}")
    containers = repo.config.virtual_chunk_containers or {}
    if not any(str(url).startswith(SOURCE_URL) for url in containers):
        raise RuntimeError(
            f"{prefix} has no virtual chunk container for {SOURCE_URL}: its chunks could "
            f"not be read (it has {sorted(containers)})"
        )
    return repo


def open_dataset(repo: "icechunk.Repository", branch: str = "main") -> "xr.Dataset":
    """The whole repository as a lazy Dataset, every overview level included."""
    import xarray as xr

    return xr.open_zarr(repo.readonly_session(branch).store, consolidated=False, chunks={})


def factors(ds: "xr.Dataset") -> list[int]:
    """Overview factors present in a Dataset from :func:`open_dataset`, ``1`` first."""
    found = {1}
    for name in ds.data_vars:
        match = _LEVEL.match(str(name))
        if match and f"y_x{match['factor']}" in ds.dims:
            found.add(int(match["factor"]))
    return sorted(found)


def open_level(ds: "xr.Dataset", factor: int = 1) -> "xr.Dataset":
    """One level of the pyramid as a Dataset on plain ``y``/``x`` dimensions.

    Args:
        ds: Dataset from :func:`open_dataset`.
        factor: ``1`` for the full grid, or an overview factor such as ``16``.

    Raises:
        KeyError: If the repository has no such level.
    """
    if factor == 1:
        keep = [n for n in ds.data_vars if set(ds[n].dims) <= {"y", "x"}]
        return ds[keep]
    suffix = f"_x{factor}"
    names = [n for n in ds.data_vars if str(n).endswith(suffix)]
    if not names:
        raise KeyError(f"no overview level x{factor}; have {factors(ds)}")
    out = ds[names].rename({f"y{suffix}": "y", f"x{suffix}": "x"})
    return out.rename({n: str(n)[: -len(suffix)] for n in names})


def with_attrs(ds: "xr.Dataset", release: Release) -> "xr.Dataset":
    """``ds`` with the release's terms as global attributes, and its datums and nodata applied.

    Variables named in ``release.nodata`` have that value masked to NaN (lazily; a store whose
    ``_FillValue`` already did so is unchanged), and those in ``release.vertical`` get
    ``vertical_datum`` and ``positive`` attributes.
    """
    ds = ds.copy()
    for name, missing in release.nodata.items():
        if name in ds.data_vars:
            keep = np.isfinite(ds[name]) if np.isinf(missing) else ds[name] != missing
            ds[name] = ds[name].where(keep)
    for name, (datum, positive) in release.vertical.items():
        if name in ds.data_vars:
            ds[name].attrs.update(vertical_datum=datum, positive=positive)
    ds.attrs.update(release.attrs)
    return ds


def open_release(
    release: Release, *, factor: int = 1, repo: "icechunk.Repository | None" = None
) -> "xr.Dataset":
    """Open one level of one release, with its provenance attached.

    Args:
        release: The release to open.
        factor: Pyramid level (see :func:`open_level`).
        repo: An already open repository (for tests, or to reuse a connection).
    """
    repo = repo if repo is not None else open_repo(release.prefix)
    logger.debug(f"opening {release.dataset} level x{factor}")
    return with_attrs(open_level(open_dataset(repo), factor), release)


def _spacing(values: np.ndarray, name: str) -> float:
    """The cell size of a regularly spaced coordinate (negative if it descends)."""
    if values.size < 2:
        raise ValueError(f"cannot sample a grid with {values.size} {name} cell(s)")
    step = (values[-1] - values[0]) / (values.size - 1)
    if not np.allclose(np.diff(values), step, rtol=1e-3, atol=abs(step) * 1e-3):
        raise ValueError(f"{name} is not regularly spaced; nearest-cell sampling needs that")
    return float(step)


def sample_points(
    da: "xr.DataArray",
    lon: Sequence[float],
    lat: Sequence[float],
    *,
    crs: str = "EPSG:4326",
    nodata: float | None = None,
) -> np.ndarray:
    """Nearest-cell values of a ``(y, x)`` array at points given in longitude and latitude.

    Points outside the grid, or on a cell the grid does not fill, give NaN. On a geographic
    grid longitudes are wrapped into the grid's own range (``-180..180``, or ``0..360`` for a
    grid that starts at or east of 0), so 190 and -170 are the same point.

    Args:
        da: Array on regularly spaced ``y`` and ``x`` coordinates (cell centres) in ``crs``;
            either may ascend or descend.
        lon: Longitudes in degrees east.
        lat: Latitudes in degrees north.
        crs: CRS of the grid; points are projected into it from EPSG:4326.
        nodata: A stored value that means missing, returned as NaN.

    Raises:
        ValueError: If a coordinate is not regularly spaced.
    """
    lon = np.asarray(lon, dtype="f8")
    lat = np.asarray(lat, dtype="f8")
    xs = np.asarray(da["x"].values, dtype="f8")
    ys = np.asarray(da["y"].values, dtype="f8")
    dx = _spacing(xs, "x")
    dy = _spacing(ys, "y")
    if crs.upper() == "EPSG:4326":
        low = 0.0 if xs.min() >= 0.0 and xs.max() > 180.0 else -180.0
        px, py = np.mod(lon - low, 360.0) + low, lat
    else:
        from pyproj import Transformer

        px, py = Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform(lon, lat)
    col = np.rint((np.asarray(px) - xs[0]) / dx).astype("i8")
    row = np.rint((np.asarray(py) - ys[0]) / dy).astype("i8")
    inside = (col >= 0) & (col < xs.size) & (row >= 0) & (row < ys.size)
    out = np.full(lon.shape, np.nan, dtype="f8")
    if inside.any():
        picked = da.isel(y=("pt", row[inside]), x=("pt", col[inside])).values.astype("f8")
        if nodata is not None:
            picked[picked == nodata] = np.nan
        out[inside] = picked
    return out

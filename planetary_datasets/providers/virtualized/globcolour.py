"""Copernicus GlobColour L3 plankton, read in place from a virtual Icechunk store.

Two virtual Icechunk stores over the Copernicus Marine product
``OCEANCOLOUR_GLO_BGC_L3_MY_009_103`` (multi-sensor SeaWiFS, MODIS, MERIS, VIIRS and OLCI ocean
colour, 4 km, 4320 x 8640, daily from 1997-09-04) are readable here, both in place (nothing is
copied; their chunks are byte ranges of the NetCDF files at Copernicus Marine's CloudFerro
object store in Warsaw, read anonymously over HTTPS):

* ``"202611"`` (the default): ``bkr/marine/globcolour_l3_plankton_4km.icechunk``, built by
  :mod:`planetary_datasets.providers.virtualized.globcolour_l3` over the 202611 reprocessing,
  1997-09-04 to 2026-12-19. Every reference is bound to the modification time of its file.
* ``"fish-pace"``: ``fish-pace/globcolour``, published by others over the older 202603 folder
  (10,490 days to 2026-07-17); kept as a fallback and for comparison. Most of it is stale, below.

The stores hold ``CHL`` (chlorophyll-a, mg m-3), the phytoplankton-type chlorophylls
``DIATO``, ``DINO``, ``HAPTO``, ``GREEN``, ``PROKAR``, ``PROCHLO``, ``MICRO``, ``NANO`` and
``PICO``, an ``_uncertainty`` (percent) for each, and ``flags`` (1 = land); the 202611 store
also has ``CHL_gradient``. They have no diffuse attenuation ``KD490`` and no remote-sensing
reflectance: ocean-colour optics are the separate Copernicus products
``OCEANCOLOUR_GLO_BGC_L3_MY_009_107`` (optics) and ``..._009_104`` (reflectance).

References go stale. Each is bound to the checksum of the NetCDF it points into, and
Copernicus replaces those files as it reprocesses: in the ``"fish-pace"`` store on 2026-12-27
every day from 2026-02-01 to
2026-07-17 (167 days, the last of the store) failed with "the checksum of the object owning
the virtual chunk has changed", while 1997-09-04 to 2026-01-31 read. Icechunk raises
``icechunk.StorageError`` for a stale chunk on every read path (``.values``, ``.load()``,
``.compute()``, ``to_netcdf``): it never returns the bytes of a different file and never
turns the chunk into NaN or fill. :func:`read_box` converts that error to
:class:`StaleReference`; other paths see the ``StorageError``. :func:`probe` and
:func:`last_readable_time` find where the readable range ends; a day with no reference at
all (which Icechunk would read as fill) counts as unreadable.

``CHL`` and the type chlorophylls are linear mass concentrations in mg m-3 (not log10);
:func:`open_globcolour` refuses a store whose ``CHL`` units say otherwise.

Reads from outside the EU can be slow: the bytes come from CloudFerro.

Licence: the Copernicus Marine Service licence
(https://marine.copernicus.eu/user-corner/service-commitments-and-licence): free of charge,
worldwide, perpetual; users may copy, modify, derive and redistribute for any purpose, and
must credit the service and cite the product DOI, https://doi.org/10.48670/moi-00280:
"E.U. Copernicus Marine Service Information; https://doi.org/10.48670/moi-00280" on
redistribution, and "Generated using E.U. Copernicus Marine Service Information;
https://doi.org/10.48670/moi-00280" on value-added products and derivative works. The
store's own attribute asks for "Generated using CMEMS Products, production centre ACRI-ST".

Usage::

    from planetary_datasets.providers.virtualized import globcolour

    ds = globcolour.open_globcolour()
    cutoff = globcolour.last_readable_time(ds)
    chl = globcolour.read_box(
        ds, "CHL", "2025-06-01", "2025-06-07", west=-30, south=40, east=-10, north=55
    )
"""

from __future__ import annotations

import datetime
from typing import TYPE_CHECKING, Any, Sequence

import numpy as np
from loguru import logger

from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries

if TYPE_CHECKING:
    import icechunk
    import xarray as xr

STORE_URL = (
    "https://data.source.coop/fish-pace/globcolour/"
    "cmems_obs-oc_glo_bgc-plankton_my_l3-multi-4km_P1D"
)
CHL_UNITS = "milligram m-3"
BKR_BUCKET = "us-west-2.opendata.source.coop"
BKR_PREFIX = "bkr/marine/globcolour_l3_plankton_4km.icechunk"
PRODUCT_ID = "OCEANCOLOUR_GLO_BGC_L3_MY_009_103"
DOI = "10.48670/moi-00280"
LICENSE = "other"
LICENSE_NOTE = (
    "Copernicus Marine Service licence, https://marine.copernicus.eu/user-corner/"
    "service-commitments-and-licence: free of charge, worldwide, perpetual; copy, modify, "
    "derive and redistribute for any purpose; credit the Copernicus Marine Service and cite "
    "the product DOI."
)
ATTRIBUTION = f"E.U. Copernicus Marine Service Information; https://doi.org/{DOI}"
ATTRIBUTION_DERIVED = f"Generated using {ATTRIBUTION}"
CITATION = (
    "E.U. Copernicus Marine Service Information (CMEMS). Global Ocean Colour (Copernicus-"
    "GlobColour), Bio-Geo-Chemical, L3 (daily) from Satellite Observations (1997-ongoing), "
    f"{PRODUCT_ID}. Production centre ACRI-ST. https://doi.org/{DOI}"
)
#: Where :func:`probe` reads, as fractions of the grid: open south-east Pacific, so the chunk
#: holds ocean on every day. A window of a few cells; a chunk is fetched whole.
PROBE_AT = (0.55, 0.17)
PROBE_SIZE = 4
_STALE = "checksum of the object owning the virtual chunk has changed"


class StaleReference(RuntimeError):
    """A reference whose source NetCDF has been replaced since the store was built."""


class MissingReference(StaleReference):
    """A requested day for which the store holds no reference (Icechunk would read fill)."""


def _is_stale(exc: BaseException) -> bool:
    """Whether an error is Icechunk refusing a replaced source object."""
    return _STALE in str(exc)


def open_repo(
    store: str = "202611", *, retries: int = 4, fallback: bool = True
) -> "icechunk.Repository":
    """Open one of the two published stores anonymously, authorising its source containers.

    Args:
        store: ``"202611"`` for the Copernicus 202611 reprocessing in ``bkr``
            (:data:`BKR_PREFIX`; every reference is bound to its file's modification time and
            the file set is the whole series to 2026-12-19), or ``"fish-pace"`` for the older
            store of the 202603 folder, most of whose references from 2026-02-01 are stale.
        retries: Attempts before the last error is raised.
        fallback: For ``"202611"``, open the ``"fish-pace"`` store instead, with a warning, when
            the bkr store does not exist (other errors are raised). Its days from 2026-02-01 are
            stale and raise :class:`StaleReference` when read.

    Raises:
        ValueError: For another ``store`` name.
        FileNotFoundError: If the store does not exist.
    """
    import icechunk

    if store == "202611" and fallback:
        try:
            return open_repo(store, retries=retries, fallback=False)
        except (FileNotFoundError, icechunk.RepositoryNotFoundError) as exc:
            logger.warning(
                f"the {store} store was not found ({type(exc).__name__}: {exc}); "
                "falling back to the fish-pace store, whose days from 2026-02-01 are stale"
            )
            return open_repo("fish-pace", retries=retries, fallback=False)

    if store not in ("202611", "fish-pace"):
        raise ValueError(f"unknown store {store!r}; use '202611' or 'fish-pace'")
    where = STORE_URL if store == "fish-pace" else f"s3://{BKR_BUCKET}/{BKR_PREFIX}"

    def attempt() -> "icechunk.Repository":
        if store == "fish-pace":
            storage = icechunk.http_storage(STORE_URL)
        else:
            storage = icechunk.s3_storage(
                bucket=BKR_BUCKET, prefix=BKR_PREFIX, region="us-west-2", anonymous=True
            )
        repo = icechunk.Repository.open(storage)
        containers = repo.config.virtual_chunk_containers or {}
        if not containers:
            raise RuntimeError(f"{where} lists no virtual chunk containers")
        return repo.reopen(
            authorize_virtual_chunk_access={
                prefix: icechunk.Credentials.HttpAccess() for prefix in containers
            }
        )

    repo = with_retries(attempt, where, retries=retries, backoff=2.0)
    if repo is None:
        raise FileNotFoundError(where)
    return repo


def open_globcolour(
    *,
    repo: "icechunk.Repository | None" = None,
    variables: Sequence[str] | None = None,
    store: str = "202611",
) -> "xr.Dataset":
    """The store as a lazy Dataset on ``time``, ``lat``, ``lon``, with the licence attributes.

    Args:
        repo: An open repository (from :func:`open_repo`), to reuse a connection.
        variables: Variables to keep (default all).
        store: Which published store to open when ``repo`` is not given; see
            :func:`open_repo`.

    Returns:
        Float32 variables with NaN for missing data (the store's -999 fill is decoded).
        Not every calendar day is present. In the ``"fish-pace"`` store days from
        2026-02-01 are stale (see :func:`last_readable_time`).
    """
    import xarray as xr

    repo = repo if repo is not None else open_repo(store)
    store = repo.readonly_session("main").store
    ds = xr.open_zarr(store, consolidated=False, chunks=None)
    units = ds["CHL"].attrs.get("units")
    if units != CHL_UNITS:
        raise ValueError(f"CHL units are {units!r}, expected the linear {CHL_UNITS!r}")
    if variables is not None:
        ds = ds[list(variables)]
    ds.encoding["store"] = store
    ds.attrs.update(
        license=LICENSE,
        license_note=LICENSE_NOTE,
        attribution=ATTRIBUTION,
        attribution_derived=ATTRIBUTION_DERIVED,
        citation=CITATION,
        doi=DOI,
        product_id=PRODUCT_ID,
        comment=(
            "Read in place: chunks are byte ranges of Copernicus Marine NetCDF files; days "
            "whose source file has been replaced raise StaleReference."
        ),
    )
    return ds


def _chunk_key(ds: "xr.Dataset", index: int, variable: str) -> tuple[str, tuple[slice, slice]]:
    """The zarr key of the chunk :func:`probe` reads, and the window inside it."""
    lat = min(int(PROBE_AT[0] * ds.sizes["lat"]), ds.sizes["lat"] - 1)
    lon = min(int(PROBE_AT[1] * ds.sizes["lon"]), ds.sizes["lon"] - 1)
    chunks = ds[variable].encoding.get("chunks") or (1, ds.sizes["lat"], ds.sizes["lon"])
    key = f"{variable}/c/{index // chunks[0]}/{lat // chunks[1]}/{lon // chunks[2]}"
    return key, (slice(lat, lat + PROBE_SIZE), slice(lon, lon + PROBE_SIZE))


def probe(ds: "xr.Dataset", index: int, variable: str = "CHL") -> bool:
    """Whether the day at position ``index`` of ``time`` can be read.

    Reads one small window of one chunk. ``False`` for a replaced source file, and for a day
    that has no reference at all (Icechunk would answer that with fill). Any other error is
    raised.

    Args:
        ds: From :func:`open_globcolour`.
        index: Position along ``time``.
        variable: Variable to read.
    """
    import icechunk
    from zarr.core.sync import sync

    key, (lat, lon) = _chunk_key(ds, index, variable)
    store = ds.encoding.get("store")
    if store is not None and not sync(store.exists(key)):
        return False
    try:
        ds[variable].isel(time=index, lat=lat, lon=lon).values
    except icechunk.StorageError as exc:
        if _is_stale(exc):
            return False
        raise
    return True


def last_readable_time(ds: "xr.Dataset", variable: str = "CHL") -> np.datetime64:
    """The newest day that reads, assuming the stale days are a suffix of ``time``.

    The stale days of the published store were found to be one run to the end of the store
    (2026-02-01 onward); this bisects on that, so it costs a handful of chunk reads. Check
    a few of the days it returns if the store has been rewritten since.

    Raises:
        StaleReference: If not even the first day reads.
    """
    low, high = 0, ds.sizes["time"] - 1
    if probe(ds, high, variable):
        return ds["time"].values[high]
    if not probe(ds, low, variable):
        raise StaleReference("not even the first day of the store reads")
    while high - low > 1:
        mid = (low + high) // 2
        low, high = (mid, high) if probe(ds, mid, variable) else (low, mid)
    return ds["time"].values[low]


def _require_references(ds: "xr.Dataset", block: "xr.DataArray", variable: str) -> None:
    """Raise :class:`MissingReference` for a requested day that has no chunk in the box."""
    from zarr.core.sync import sync

    store = ds.encoding.get("store")
    chunks = ds[variable].encoding.get("chunks")
    if store is None or chunks is None or block.size == 0:
        return
    days = ds.get_index("time").get_indexer(block["time"].values)
    lats = ds.get_index("lat").get_indexer(block["lat"].values) // chunks[1]
    lons = ds.get_index("lon").get_indexer(block["lon"].values) // chunks[2]
    keys = [(la, lo) for la in np.unique(lats) for lo in np.unique(lons)]
    for day, stamp in zip(days // chunks[0], block["time"].values, strict=True):
        if not any(sync(store.exists(f"{variable}/c/{day}/{la}/{lo}")) for la, lo in keys):
            raise MissingReference(f"{variable}: the store has no reference for {str(stamp)[:10]}")


def read_box(
    ds: "xr.Dataset",
    variable: str,
    start: str | datetime.date | np.datetime64,
    end: str | datetime.date | np.datetime64,
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    retries: int = 4,
) -> "xr.DataArray":
    """Read a time range and box into memory, retrying transient failures.

    Args:
        ds: From :func:`open_globcolour`.
        variable: Variable name, e.g. ``CHL``.
        start: First day, inclusive.
        end: Last day, inclusive.
        west: West edge, degrees east (-180..180; a box across 180 is two reads).
        south: South edge, degrees north.
        east: East edge.
        north: North edge.
        retries: Attempts for transient errors.

    Raises:
        ValueError: If ``west`` is greater than ``east``.
        MissingReference: If a requested day has no reference in the box.
        StaleReference: If any requested day's source file has been replaced; nothing is
            returned for such a request.
        FileNotFoundError, PermissionError, IsADirectoryError: Permanent errors of the store or a
            source file (a missing file, a 403, a folder where a file should be) are raised as
            themselves and not retried.
    """
    if west > east:
        raise ValueError(
            f"west={west} is east of east={east}: a box across 180 degrees is two reads, "
            "one each side"
        )
    block = ds[variable].sel(
        time=slice(np.datetime64(start), np.datetime64(end)),
        lat=slice(south, north)
        if ds["lat"].values[0] < ds["lat"].values[-1]
        else slice(north, south),
        lon=slice(west, east),
    )
    _require_references(ds, block, variable)
    stale: list[BaseException] = []
    gone: list[BaseException] = []

    def permanent(exc: BaseException) -> bool:
        """A replaced or missing source file is not going to come back on a retry."""
        if _is_stale(exc):
            stale.append(exc)
            return True
        if isinstance(exc, PERMANENT_ERRORS):
            gone.append(exc)
            return True
        return False

    def attempt() -> Any:
        return block.load()

    result = with_retries(
        attempt, f"{STORE_URL}:{variable}", retries=retries, backoff=2.0, is_permanent=permanent
    )
    if stale:
        logger.warning(
            f"{variable} {start}..{end}: source files replaced since the store was built"
        )
        raise StaleReference(
            f"{variable} {start}..{end}: the source NetCDF of a requested day has been replaced "
            f"since the references were written ({stale[0]})"
        ) from stale[0]
    if gone:
        raise gone[0]
    return result

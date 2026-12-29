"""MERRA-2 aerosol collections, referenced in place from the GES DISC Earthdata Cloud bucket.

NASA GMAO's MERRA-2 (GEOS-5.12.4 with GOCART aerosols and aerosol optical depth assimilation,
1980 to now, 0.5 x 0.625 degree) publishes one file per day (per month for the monthly
means). Each collection here is an Icechunk store of virtual references to the chunks of
those files in ``s3://gesdisc-cumulus-prod-protected``; no data are copied (see
:mod:`planetary_datasets.providers.virtualized.earthdata_virtual` for how to open one).

Collections (``bkr/geos/merra2_<short name>.icechunk``):

* ``M2I3NVAER``: 3-hourly instantaneous mixing ratios on the 72 model levels (dust 5 bins,
  sea salt 5 bins, hydrophobic and hydrophilic OC and BC, SO4, SO2, DMS, MSA, plus
  ``AIRDENS``, ``DELP``, ``RH``, ``PS``, ``LWI``).
* ``M2T1NXAER``: hourly time-averaged 2-D aerosol diagnostics (AOD, extinction and scattering
  AOD by species, emissions, deposition, column mass, surface mass concentrations).
* ``M2T1NXADG``: hourly time-averaged extended aerosol diagnostics (the speciated AOD
  and fluxes not in ``M2T1NXAER``).
* ``M2IMNXGAS``: monthly mean instantaneous 2-D aerosol optical depth analysis.
* ``M2TMNXAER``: monthly means of ``M2T1NXAER``.

Codec eras: ``M2IMNXGAS`` and ``M2TMNXAER`` files change their layout from 2015-07: up to
2015-06 each array is chunked ``(1, 91, 144)`` with shuffle and zlib; from 2015-07 it is one
uncompressed
``(1, 361, 576)`` chunk. One array cannot hold both, so the series is two stores,
``merra2_instM_2d_gas_nx.icechunk`` (1980-01 to 2015-06) and
``merra2_instM_2d_gas_nx_2015on.icechunk`` (2015-07 on), with the same variable names (the
same for ``merra2_tavgM_2d_aer_nx`` and ``merra2_tavgM_2d_aer_nx_2015on``). Before
every append the granule's chunks, codecs and dtype are compared with the store's arrays
(and a fingerprint is kept in the store attributes); a change raises :class:`CodecEraChange`
naming the month, so a new era is added to ``ERAS`` deliberately. Each store's attributes say
the series continues in the other (:func:`link_eras`), and :func:`open_series` opens the
collection as one checked dataset on ``time``.

Every variable of the file is kept, with the source fill value (``9.96921e+36``) untouched.
The ``time`` axis is the file's own (minutes since the file's day, decoded to UTC);
``lat`` is -90 to 90 and ``lon`` -180 to 179.375, as published.

Building the references reads each file's metadata only, by byte range (no file is downloaded):

* ``access="http"`` (default): ranges over HTTPS behind Earthdata Login (the ``~/.netrc`` or
  ``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` login), which works from anywhere. A monthly file
  takes seconds; a daily 2-D file about 7 minutes and a daily 3-D file longer, which is slower
  than downloading it, because HDF5 B-tree nodes are fetched one request at a time.
* ``access="s3"``: ranges from ``s3://gesdisc-cumulus-prod-protected`` with the temporary keys
  GES DISC issues at ``https://data.gesdisc.earthdata.nasa.gov/s3credentials`` (an Earthdata
  login, keys valid about an hour, refreshed here). The keys only work inside AWS us-west-2,
  where this is fast; run backfills there.
* ``access="download"``: fetch each whole file (4.1 GB a day for M2I3NVAER), parse and delete it.

A granule already in the store is skipped before anything is fetched. References append in
ascending time only, so backfill from the oldest day forward. The monthly collections are one
file a month: any day of the month finds that month's file, and the file is referenced once.

Licence: NASA EOSDIS open data, free to use with citation; reading the referenced bytes needs
an Earthdata login.

Citation: Global Modeling and Assimilation Office (GMAO) (2015), MERRA-2 collections
(M2I3NVAER inst3_3d_aer_Nv, M2T1NXAER tavg1_2d_aer_Nx, ...), Goddard Earth Sciences Data and
Information Services Center (GES DISC), doi:10.5067/LTVB4GPCOTK2 (M2I3NVAER),
doi:10.5067/KLICLTZ8EM9D (M2T1NXAER), doi:10.5067/HM00OHQBHKTP (M2T1NXADG),
doi:10.5067/XOGNBQEPLUC5 (M2IMNXGAS), doi:10.5067/FH9A0MLJPC7N (M2TMNXAER).

Source: https://gmao.gsfc.nasa.gov/reanalysis/MERRA-2/

    python -m planetary_datasets.providers.virtualized.merra2 --short-name M2T1NXAER
        --start 2024-06-01 --end 2024-06-02
"""

from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import re
import threading
from typing import Any, Sequence

import h5py
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common.earthdata import EarthdataHttpStore, EarthdataS3, granules
from planetary_datasets.common.store import add_revision
from planetary_datasets.providers.virtualized.earthdata_virtual import (
    GESDISC_BUCKET,
    GESDISC_DATA,
    EarthdataVirtualProvider,
    data_link,
    https_to_s3,
    virtual_dataset,
)

VERSION = "5.12.4"
START = "1980-01-01"
#: ``short name -> (store name, file stem, title)``.
COLLECTIONS = {
    "M2I3NVAER": (
        "merra2_inst3_3d_aer_nv",
        "inst3_3d_aer_Nv",
        "3-hourly 3-D aerosol mixing ratios",
    ),
    "M2T1NXAER": ("merra2_tavg1_2d_aer_nx", "tavg1_2d_aer_Nx", "hourly 2-D aerosol diagnostics"),
    "M2T1NXADG": (
        "merra2_tavg1_2d_adg_nx",
        "tavg1_2d_adg_Nx",
        "hourly extended aerosol diagnostics",
    ),
    "M2IMNXGAS": (
        "merra2_instM_2d_gas_nx",
        "instM_2d_gas_Nx",
        "monthly aerosol optical depth analysis",
    ),
    "M2TMNXAER": ("merra2_tavgM_2d_aer_nx", "tavgM_2d_aer_Nx", "monthly aerosol diagnostics means"),
}
#: Collections whose files change codec part-way: ``short name -> ((era, first month), ...)``.
#: The first era keeps the collection's own store; each later one is ``<store>_<era>``.
ERAS = {"M2IMNXGAS": (("2015on", "2015-07-01"),), "M2TMNXAER": (("2015on", "2015-07-01"),)}
FINGERPRINT_ATTR = "codec_fingerprint"
#: Global attributes that describe one file (the store keeps those of the newest granule), so
#: they differ between the eras without the series differing. ``Filename`` is among them, so
#: :func:`open_series` checks its production stream (``MERRA2_<stream>.``) separately; the
#: series reports these from the newest era.
GRANULE_ATTRS = frozenset(
    {
        "Comment",
        "Filename",
        "GranuleID",
        "History",
        "ProductionDateTime",
        "RangeBeginningDate",
        "RangeBeginningTime",
        "RangeEndingDate",
        "RangeEndingTime",
        "Source",
        "TemporalRange",
    }
)
_FINGERPRINT_KEYS = ("data_type", "chunk_grid", "codecs", "fill_value")


class CodecEraChange(Exception):
    """A granule's chunks, codecs or dtype differ from the store's: a new codec era starts."""


def array_fingerprint(metadata) -> dict:
    """The parts of a Zarr v3 array's metadata that decide whether chunks can share an array."""
    full = metadata.to_dict()
    return json.loads(json.dumps({k: full.get(k) for k in _FINGERPRINT_KEYS}, default=str))


def fingerprint_hash(fingerprint: dict) -> str:
    """A short stable hash of a set of array fingerprints, for the store attributes."""
    return hashlib.sha256(json.dumps(fingerprint, sort_keys=True).encode()).hexdigest()[:16]


COORDS = ("lat", "lon", "lev")
_UNITS = re.compile(r"minutes since (\d{4}-\d{2}-\d{2})[ T](\d{2}):(\d{2}):(\d{2})")


def store_prefix(short_name: str, era: str = "") -> str:
    """Store location of a collection (and codec era; "" for the first)."""
    return f"bkr/geos/{store_name(short_name, era)}.icechunk"


def store_name(short_name: str, era: str = "") -> str:
    """Store name of a collection and codec era ("" for the first)."""
    return COLLECTIONS[short_name][0] + (f"_{era}" if era else "")


def era_names(short_name: str) -> list[str]:
    """The codec eras of a collection, the first (own store) as ``""``."""
    return ["", *(era for era, _ in ERAS.get(short_name, ()))]


def era_attrs(short_name: str, era: str = "") -> dict[str, str]:
    """Attributes pointing from one era's store to its neighbours (none if the series is whole)."""
    names = era_names(short_name)
    if len(names) == 1:
        return {}
    index = names.index(era)
    why = (
        "the source files change their chunking and compression part-way, which one array "
        "cannot hold; use planetary_datasets.providers.virtualized.merra2.open_series to read "
        "the whole series on time"
    )
    out = {}
    if index + 1 < len(names):
        first = dict(ERAS[short_name])[names[index + 1]]
        out["series_continues_in"] = store_prefix(short_name, names[index + 1])
        out["series_continues_from_month"] = first[:7]
    if index > 0:
        out["series_continues_from"] = store_prefix(short_name, names[index - 1])
    out["series_split_reason"] = why
    return out


def attrs(short_name: str, era: str = "") -> dict[str, str]:
    """Global attributes of a collection's store (with the pointer to the other era)."""
    _, stem, title = COLLECTIONS[short_name]
    return {
        **era_attrs(short_name, era),
        "title": f"MERRA-2 {stem} ({short_name}) {title}, 0.5 x 0.625 degree (references)",
        "source": f"NASA GMAO MERRA-2 {short_name} v{VERSION}, GES DISC (references only)",
        "source_url": f"https://doi.org/10.5067/{DOIS[short_name]}",
        "doi": f"10.5067/{DOIS[short_name]}",
        "license": (
            "NASA EOSDIS open data: freely, openly, and fully available to use without "
            "restrictions, provided that you cite the data; reading needs an Earthdata login"
        ),
        "attribution": (
            f"Global Modeling and Assimilation Office (GMAO) (2015), MERRA-2 {stem}: {title} "
            f"V5.12.4, Goddard Earth Sciences Data and Information Services Center (GES DISC), "
            f"doi:10.5067/{DOIS[short_name]}"
        ),
        "fill_value_note": "variables keep the source fill value 9.96921e+36; nothing is masked",
    }


DOIS = {
    "M2I3NVAER": "LTVB4GPCOTK2",
    "M2T1NXAER": "KLICLTZ8EM9D",
    "M2T1NXADG": "HM00OHQBHKTP",
    "M2IMNXGAS": "XOGNBQEPLUC5",
    "M2TMNXAER": "FH9A0MLJPC7N",
}


def file_times(path: pathlib.Path) -> np.ndarray:
    """The file's time axis as ``datetime64[ns]`` (UTC), from minutes since its base date."""
    with h5py.File(path, "r") as f:
        minutes = f["time"][:].astype("int64")
        units = f["time"].attrs["units"]
    units = units.decode() if isinstance(units, bytes) else str(units)
    match = _UNITS.fullmatch(units.strip())
    if match is None:
        raise ValueError(f"unexpected MERRA-2 time units {units!r}")
    base = np.datetime64(f"{match[1]}T{match[2]}:{match[3]}:{match[4]}", "ns")
    return base + minutes * np.timedelta64(1, "m")


MONTHLY = ("M2IMNXGAS", "M2TMNXAER")
ACCESS = ("http", "s3", "download")


class Merra2Provider(EarthdataVirtualProvider):
    """One MERRA-2 collection, a file (a day, or a month) per granule."""

    version = VERSION
    start = START
    manifest_time_split = 366
    short_name: str
    #: Codec era of the store ("" for the collection's own, first store).
    era = ""
    #: Last month the store may hold, for a collection that continues in a later era's store.
    until: str | None = None

    def __init_subclass__(cls, **kwargs):
        """Derive the store name, prefix and attributes from the short name and codec era."""
        super().__init_subclass__(**kwargs)
        cls.name = store_name(cls.short_name, cls.era)
        cls.store_prefix = store_prefix(cls.short_name, cls.era)
        cls.attrs = attrs(cls.short_name, cls.era)
        eras = ERAS.get(cls.short_name, ())
        if cls.era:
            cls.start = dict(eras)[cls.era]
            later = [first for era, first in eras if first > cls.start]
            if later:
                cls.until = str(pd.Period(min(later), "M") - 1)
        elif eras:
            cls.until = str(pd.Period(eras[0][1], "M") - 1)

    def __init__(self, config=None, fetcher=None, access: str = "http"):
        """Build the provider.

        Args:
            config: Override the process-wide configuration.
            fetcher: ``fetcher(https_url, directory)`` returning a local copy of the file; when
                given, files are read from it (tests) and ``access`` is ignored.
            access: How references are built: ``"http"``, ``"s3"`` or ``"download"`` (see the
                module docstring).
        """
        if access not in ACCESS:
            raise ValueError(f"access must be one of {ACCESS}, got {access!r}")
        super().__init__(config=config, fetcher=fetcher)
        self.access = "download" if fetcher is not None else access
        self._s3 = None
        self._s3_lock = threading.Lock()
        self._local = threading.local()

    def open_granule(self, path: pathlib.Path, entry: dict[str, Any]) -> xr.Dataset:
        """The file's variables as virtual arrays with a decoded ``time`` coordinate."""
        ds = virtual_dataset(path, loadable_variables=list(COORDS), drop_variables=["time"])
        return ds.assign_coords(time=("time", file_times(path)))

    def list_granules(self, day: pd.Timestamp) -> list[dict[str, Any]]:
        """CMR entries for ``day``; a monthly collection's one file for the day's month."""
        month = pd.Period(pd.Timestamp(day), "M")
        if self.era and month < pd.Period(self.start, "M"):
            raise ValueError(
                f"{month}: before {self.start[:7]}, where {self.name}'s codec era starts; use "
                f"era_provider({self.short_name!r}, day) or the main CLI, which routes it"
            )
        if self.until and month > pd.Period(self.until, "M"):
            raise ValueError(
                f"{month}: after {self.until[:7]}, where {self.name}'s codec era ends; use "
                f"era_provider({self.short_name!r}, day) or the main CLI, which routes it"
            )
        if self.short_name not in MONTHLY:
            return super().list_granules(day)
        import requests

        self._http = self._http or requests.Session()
        first = pd.Timestamp(day).normalize().replace(day=1)
        return list(
            granules(
                self.short_name, self.version, first, first + pd.offsets.MonthBegin(1), self._http
            )
        )

    def _registry(self, url: str):
        """An object-store registry that reads ``url``'s file by byte range."""
        from obspec_utils.registry import ObjectStoreRegistry

        if self.access == "s3":
            from obstore.store import S3Store

            with self._s3_lock:
                self._s3 = self._s3 or EarthdataS3("gesdisc", self.config)
            credentials = self._s3.credentials()
            store = S3Store(
                GESDISC_BUCKET,
                region="us-west-2",
                access_key_id=credentials["accessKeyId"],
                secret_access_key=credentials["secretAccessKey"],
                session_token=credentials["sessionToken"],
            )
            return ObjectStoreRegistry({f"s3://{GESDISC_BUCKET}": store}), url
        root = GESDISC_DATA.rstrip("/")
        if getattr(self._local, "registry", None) is None:  # one login per worker thread
            self._local.registry = ObjectStoreRegistry(
                {root: EarthdataHttpStore(root, self.config)}
            )
        return self._local.registry, url

    def open_remote(self, url: str) -> xr.Dataset:
        """Virtual dataset of the file read by byte range (metadata only), at s3 paths."""
        import virtualizarr as vz

        _, key, s3_url = https_to_s3(url)
        registry, location = self._registry(url)
        if self.access == "s3":
            location = s3_url
        ds = vz.open_virtual_dataset(
            location,
            registry=registry,
            parser=vz.parsers.HDFParser(),
            loadable_variables=[*COORDS, "time"],
        )
        ds = ds.vz.rename_paths(lambda p: s3_url if p == location else p)
        # The file's own int32 "minutes since" encoding would differ from the one a download
        # build writes (int64 from the datetime64 values), so modes could not append to each
        # other's stores. Both write the default encoding.
        ds["time"].encoding = {}
        return ds

    def stored_fingerprint(self) -> dict | None:
        """The fingerprints of the store's time-dependent arrays, or ``None`` when it is empty."""
        if len(self.stored_times()) == 0:
            return None
        group = zarr.open_group(self.get_icechunk_repo().readonly_session("main").store, mode="r")
        return {
            name: array_fingerprint(array.metadata)
            for name, array in group.arrays()
            if name != "time" and (array.metadata.dimension_names or ("",))[0] == "time"
        }

    def _commit(self, vds: xr.Dataset, url: str) -> int:
        """Append the granule after checking its chunks and codecs against the store's arrays.

        Raises:
            CodecEraChange: They differ: the granule's month starts a new codec era.
        """
        fresh = {
            name: array_fingerprint(vds[name].data.metadata)
            for name in vds.data_vars
            if hasattr(vds[name].data, "metadata") and vds[name].dims[:1] == ("time",)
        }
        stored = self.stored_fingerprint()
        if stored is not None and stored != fresh:
            month = pd.Timestamp(vds.time.values[0]).strftime("%Y-%m")
            diffs = [
                f"{name}.{field}: store {stored[name][field]} vs granule {fresh[name][field]}"
                for name in sorted(set(stored) & set(fresh))
                for field in _FINGERPRINT_KEYS
                if stored[name][field] != fresh[name][field]
            ] or [f"variables differ: {sorted(set(stored) ^ set(fresh))}"]
            raise CodecEraChange(
                f"{self.name} {month}: the granule cannot join this store ({diffs[0]}); add a "
                "codec era to ERAS from this month"
            )
        return super()._commit(vds.assign_attrs({FINGERPRINT_ATTR: fingerprint_hash(fresh)}), url)

    def _prepare(
        self, entry: dict[str, Any], scratch: pathlib.Path
    ) -> tuple[xr.Dataset, str] | None:
        """The granule's references and link (read remotely unless downloading), or ``None``."""
        if self.access == "download":
            return super()._prepare(entry, scratch)
        if self.already_stored(entry):
            return None
        url = data_link(entry)
        return self.open_remote(url), url


class M2I3NVAER(Merra2Provider):
    """3-hourly model-level aerosol mixing ratios."""

    short_name = "M2I3NVAER"


class M2T1NXAER(Merra2Provider):
    """Hourly 2-D aerosol diagnostics."""

    short_name = "M2T1NXAER"


class M2T1NXADG(Merra2Provider):
    """Hourly extended aerosol diagnostics."""

    short_name = "M2T1NXADG"


class M2IMNXGAS(Merra2Provider):
    """Monthly mean aerosol optical depth analysis (one file a month, dated the 1st)."""

    short_name = "M2IMNXGAS"


class M2TMNXAER(Merra2Provider):
    """Monthly mean aerosol diagnostics (one file a month, dated the 1st)."""

    short_name = "M2TMNXAER"


PROVIDERS = {cls.short_name: cls for cls in (M2I3NVAER, M2T1NXAER, M2T1NXADG, M2IMNXGAS, M2TMNXAER)}
#: One provider per later era, generated from ``ERAS``: ``(short name, era) -> class``.
ERA_PROVIDERS = {
    (short, era): type(
        f"{short}_{era}",
        (Merra2Provider,),
        {
            "short_name": short,
            "era": era,
            "__module__": __name__,
            "__doc__": f"{short} from {first}",
        },
    )
    for short, eras in ERAS.items()
    for era, first in eras
}


def era_provider(short_name: str, day, **kwargs) -> Merra2Provider:
    """The provider whose codec era holds ``day`` (the collection's own when it has one era)."""
    chosen = ""
    for era, first in ERAS.get(short_name, ()):
        if pd.Timestamp(day) >= pd.Timestamp(first):
            chosen = era
    cls = ERA_PROVIDERS[(short_name, chosen)] if chosen else PROVIDERS[short_name]
    return cls(**kwargs)


def _era_class(short_name: str, era: str):
    """The provider class of one codec era (``""`` is the collection's own store)."""
    return PROVIDERS[short_name] if not era else ERA_PROVIDERS[(short_name, era)]


def _holds_data(short_name: str, era: str, config) -> bool:
    """True when the era's store exists and has time steps (never creates one)."""
    import icechunk

    provider = _era_class(short_name, era)(config=config)
    storage = provider.config.icechunk_storage(provider.store_prefix)
    return icechunk.Repository.exists(storage) and len(provider.stored_times()) > 0


def link_eras(short_name: str, config=None) -> int:
    """Record in every era's store that the series continues in the others, and why.

    Writes the pointer attributes, the codec fingerprint of the store's arrays and a ``revisions``
    entry (the repository convention). Idempotent; each change is one commit. Existing stores
    need this once, because they were written before the split was known. Until every era store
    holds data nothing is written and no store is created.

    Returns:
        Stores updated.
    """
    names = era_names(short_name)
    empty = [era or "first" for era in names if not _holds_data(short_name, era, config)]
    if empty:
        logger.info(f"{short_name}: eras {empty} hold no data yet; not linking")
        return 0
    changed = 0
    for era in names:
        provider = _era_class(short_name, era)(config=config)
        wanted = {
            **era_attrs(short_name, era),
            FINGERPRINT_ATTR: fingerprint_hash(provider.stored_fingerprint()),
        }
        session = provider.get_icechunk_repo().writable_session("main")
        root = zarr.open_group(session.store, mode="r+")
        if all(root.attrs.get(k) == v for k, v in wanted.items()):
            continue
        add_revision(
            root,
            f"linked to the other codec era store(s) of {short_name}: "
            f"{', '.join(store_prefix(short_name, e) for e in names if e != era)}",
            session.snapshot_id,
            attrs=wanted,
        )
        session.commit(f"{provider.name}: record that the series continues in another store")
        changed += 1
    return changed


def _stream(filename: Any) -> str | None:
    """The MERRA-2 production stream of a file name (``MERRA2_400.`` -> ``400``), if it has one."""
    found = re.match(r"MERRA2_(\d{3})\.", str(filename))
    return found[1] if found else None


def open_series(short_name: str, config=None) -> xr.Dataset:
    """The whole collection as one dataset on ``time``: the codec eras' stores concatenated.

    Every era's store must exist and hold data. Before joining, the eras must have the same
    variables, dimensions, coordinate values, dtypes and attributes (the era pointers and
    fingerprint aside), and ``time`` must be strictly increasing across them.

    Raises:
        FileNotFoundError: An era's store is missing or empty.
        ValueError: The eras differ, or overlap in time.
    """
    names = era_names(short_name)
    missing = [era or "first" for era in names if not _holds_data(short_name, era, config)]
    if missing:
        raise FileNotFoundError(f"{short_name}: no data in the era store(s) {missing}")
    parts = []
    for era in names:
        session = _era_class(short_name, era)(config=config).get_icechunk_repo()
        parts.append(
            xr.open_zarr(
                session.readonly_session("main").store, consolidated=False, mask_and_scale=False
            )
        )
    first = parts[0]
    pointer = {FINGERPRINT_ATTR, "revisions", "refused_granules"} | GRANULE_ATTRS
    pointer |= set(era_attrs(short_name, names[-1]))
    pointer |= {k for part in parts for k in part.attrs if k.startswith("series_")}
    for era, part in zip(names[1:], parts[1:]):
        label = f"era {era}"
        if set(part.data_vars) != set(first.data_vars):
            raise ValueError(f"{label}: variables differ from the first era's")
        for name in first.data_vars:
            if part[name].dims != first[name].dims or part[name].dtype != first[name].dtype:
                raise ValueError(f"{label}: {name} has other dims or dtype")
            if part[name].attrs != first[name].attrs:
                raise ValueError(f"{label}: {name} has other attributes")
        for name in set(first.coords) - {"time"}:
            if name not in part.coords or not np.array_equal(first[name].values, part[name].values):
                raise ValueError(f"{label}: coordinate {name} differs")
        ours = {k: v for k, v in part.attrs.items() if k not in pointer}
        theirs = {k: v for k, v in first.attrs.items() if k not in pointer}
        if ours != theirs:
            raise ValueError(f"{label}: global attributes differ from the first era's")
    streams = {_stream(part.attrs.get("Filename")) for part in parts} - {None}
    if len(streams) > 1:
        raise ValueError(f"{short_name}: the eras come from different MERRA-2 streams {streams}")
    series = xr.concat(parts, dim="time", join="exact")
    series.attrs.update({k: parts[-1].attrs[k] for k in GRANULE_ATTRS if k in parts[-1].attrs})
    if not bool((np.diff(series.time.values.astype("int64")) > 0).all()):
        raise ValueError(f"{short_name}: time is not strictly increasing across eras")
    return series


def partition_days(short_name: str, start: str, end: str) -> pd.DatetimeIndex:
    """The partitions covering ``start`` to ``end``: days, or the months they fall in.

    A monthly collection has one file a month, so a mid-month ``start`` begins at its month
    rather than skipping to the next one.
    """
    if short_name in MONTHLY:
        first = pd.Timestamp(start).replace(day=1)
        return pd.date_range(first, end, freq="MS")
    return pd.date_range(start, end, freq="D")


def main(argv: Sequence[str] | None = None) -> None:
    """Reference a date range of one collection."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--short-name", choices=sorted(PROVIDERS), required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--access", choices=ACCESS, default="http")
    args = parser.parse_args(argv)
    for day in partition_days(args.short_name, args.start, args.end):
        era_provider(args.short_name, day, access=args.access).run_partition(day)
    if args.short_name in ERAS:
        link_eras(args.short_name)


if __name__ == "__main__":
    main()

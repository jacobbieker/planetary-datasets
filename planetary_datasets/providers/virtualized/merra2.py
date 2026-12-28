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

Codec eras: ``M2IMNXGAS`` files change their compression from 2015-07 (shuffle and zlib are
added), and one array cannot hold chunks of two codecs, so the series is two stores,
``merra2_instM_2d_gas_nx.icechunk`` (1980-01 to 2015-06) and
``merra2_instM_2d_gas_nx_2015on.icechunk`` (2015-07 on), with the same layout and variable names.
Each store's attributes say the series continues in the other (:func:`link_eras`), and
:func:`open_series` opens the collection as one dataset on ``time``. Another collection that
hits the same split is added to ``ERAS``.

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
import pathlib
import re
from typing import Any, Sequence

import h5py
import numpy as np
import pandas as pd
import xarray as xr
import zarr

from planetary_datasets.common.earthdata import EarthdataHttpStore, EarthdataS3, granules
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
ERAS = {"M2IMNXGAS": (("2015on", "2015-07-01"),)}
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
        "the source files change their chunk compression part-way (shuffle and zlib are added), "
        "which one array cannot hold; use planetary_datasets.providers.virtualized.merra2."
        "open_series to read the whole series on time"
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
    #: Last month the store holds, for a collection that continues in a later era's store.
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
        elif eras:
            cls.until = (pd.Timestamp(eras[0][1]) - pd.offsets.MonthBegin(1)).strftime("%Y-%m-%d")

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

    def open_granule(self, path: pathlib.Path, entry: dict[str, Any]) -> xr.Dataset:
        """The file's variables as virtual arrays with a decoded ``time`` coordinate."""
        ds = virtual_dataset(path, loadable_variables=list(COORDS), drop_variables=["time"])
        return ds.assign_coords(time=("time", file_times(path)))

    def list_granules(self, day: pd.Timestamp) -> list[dict[str, Any]]:
        """CMR entries for ``day``; a monthly collection's one file for the day's month."""
        if self.until and pd.Timestamp(day) > pd.Timestamp(self.until):
            raise ValueError(
                f"{day:%Y-%m}: after {self.until[:7]}, where {self.name}'s codec era ends; use "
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
        store = EarthdataHttpStore(root, self.config)
        return ObjectStoreRegistry({root: store}), url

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

    def _add(self, entry: dict[str, Any], scratch: pathlib.Path) -> int:
        if self.access == "download":
            return super()._add(entry, scratch)
        if self.already_stored(entry):
            return 0
        url = data_link(entry)
        return self._commit(self.open_remote(url), url)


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


class M2IMNXGAS_2015on(Merra2Provider):  # noqa: N801 - the era is part of the store's name
    """Monthly mean AOD analysis from 2015-07, after the files' codec change."""

    short_name = "M2IMNXGAS"
    era = "2015on"


PROVIDERS = {cls.short_name: cls for cls in (M2I3NVAER, M2T1NXAER, M2T1NXADG, M2IMNXGAS, M2TMNXAER)}
ERA_PROVIDERS = {("M2IMNXGAS", "2015on"): M2IMNXGAS_2015on}


def era_provider(short_name: str, day, **kwargs) -> Merra2Provider:
    """The provider whose codec era holds ``day`` (the collection's own when it has one era)."""
    chosen = ""
    for era, first in ERAS.get(short_name, ()):
        if pd.Timestamp(day) >= pd.Timestamp(first):
            chosen = era
    cls = ERA_PROVIDERS[(short_name, chosen)] if chosen else PROVIDERS[short_name]
    return cls(**kwargs)


def link_eras(short_name: str, config=None) -> int:
    """Record in every era's store attributes that the series continues in the others.

    Idempotent; each change is a new commit. Existing stores need this once, because their
    attributes were written before the split was known.

    Returns:
        Stores updated.
    """
    changed = 0
    for era in era_names(short_name):
        cls = PROVIDERS[short_name] if not era else ERA_PROVIDERS[(short_name, era)]
        provider = cls(config=config)
        wanted = era_attrs(short_name, era)
        session = provider.get_icechunk_repo().writable_session("main")
        root = zarr.open_group(session.store, mode="r+")
        if all(root.attrs.get(k) == v for k, v in wanted.items()):
            continue
        root.attrs.update(wanted)
        session.commit(f"{provider.name}: record that the series continues in another store")
        changed += 1
    return changed


def open_series(short_name: str, config=None) -> xr.Dataset:
    """The whole collection as one dataset on ``time``: the codec eras' stores concatenated.

    Eras with no data yet are skipped. Variable names and layout are the same in every era.
    """
    parts = []
    for era in era_names(short_name):
        cls = PROVIDERS[short_name] if not era else ERA_PROVIDERS[(short_name, era)]
        session = cls(config=config).get_icechunk_repo().readonly_session("main")
        try:
            parts.append(xr.open_zarr(session.store, consolidated=False, mask_and_scale=False))
        except (zarr.errors.GroupNotFoundError, FileNotFoundError):
            continue
    if not parts:
        raise FileNotFoundError(f"no store of {short_name} holds data yet")
    return parts[0] if len(parts) == 1 else xr.concat(parts, dim="time", join="exact")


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

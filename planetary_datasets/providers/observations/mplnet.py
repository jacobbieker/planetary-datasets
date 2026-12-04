"""NASA MPLNET micro-pulse lidar profiles, copied from the V3 data portal into one store.

MPLNET (https://mplnet.gsfc.nasa.gov) is NASA's federated network of micro-pulse lidars,
co-located with AERONET sun photometers. Version 3 publishes one NetCDF-4 file per site,
UTC day, processing level and product on its data portal::

    https://mplnet.gsfc.nasa.gov/out/data/V3/<site>/Y<yyyy>/M<mm>/D<dd>/
        MPLNET_V3_<level>_<product>_<yyyymmdd>_<instrument>_<site>.nc4

with ``level`` one of ``L1`` (near real time), ``L15`` (cloud screened, quality assured
in near real time) and ``L2`` (final, after post-deployment calibration), and
``product`` one of ``NRB`` (normalized relative backscatter), ``CLD`` (cloud heights,
phase and optical depth), ``AER`` (aerosol backscatter, extinction, depolarization and
layers) and ``PBL`` (boundary-layer height). Every file holds 1,440 one-minute profiles on
400 range bins of 75 m from the site's surface to 30 km, with per-profile and per-bin
quality flags (``qa_*``, ``flag_*``). Only the sites whose PIs release their data are on
the portal (28 of 93 in December 2026); the rest answer 404.

Why a copy. The files are HDF5 with contiguous, uncompressed arrays, which VirtualiZarr
could reference. It is not used: the portal is an Apache server, not object storage, so a
virtual store would put every read on it, uncompressed; files are regenerated in place
under the same name (a 2024 day's ``L15_CLD`` file was written again in November 2026),
which moves byte offsets and would break references silently; and the arrays are mostly
NaN above the signal, so a compressed copy is several times smaller than the source.

Layout. One zarr group per product and level (``/aer_l15``, ``/nrb_l1``, ``/pbl_l2``,
...; see :func:`group_name`), each with three growing dimensions:

* ``profile``: one row per one-minute profile: ``time`` (UTC, the centre of the
  averaging window), ``site_index``, ``file_index`` and every per-time variable of the
  file under its own name (``extinction``, ``qa_extinction``, ``flag_data``, ``latitude``,
  ...). Profiles are on ``altitude_bin`` (the file's ``altitude`` dimension; ``altitude``
  itself is per profile, height above sea level in km, so sites at different elevations
  share a group), ``channel`` (the file's ``wavelength`` dimension) and the product's
  small fixed dimensions (``aerosols``, ``clouds``, ``calibration_zone``, ...).
* ``file``: one row per source file: ``file_name``, ``site_index``, ``instrument``,
  ``file_date``, ``profile_start`` and ``profile_count`` (its rows on ``profile``), when
  and how MPLNET processed it, the inputs it names, the site's partner PIs, and the
  file's per-day variables (``wavelength``, ``total_cloud_fraction_daily``, ...).
* ``site``: one row per site seen in the group: ``site_name``, ``site_latitude``,
  ``site_longitude``, ``site_elevation`` from MPLNET's site list.

The file table is the time index: a file is one site-day, so :func:`open_mplnet` reads
``file_date`` and then only the profile rows of the files asked for. It is used instead
of a ``day`` index because late files (Level 1.5 and 2 arrive months or years after
Level 1) are appended after later days, so a day's rows are not one contiguous run.

Values are as published: floats in their published dtype (NaN for missing; MPLNET
declares no fill values) and flags as their published integers. Where fixed dimensions
of two files differ, the shorter is padded at the end, with NaN for floats and 0 for
integers (0 is not a valid MPLNET flag or QA value).

Bookkeeping. A partition is one UTC day of every site, attempted once :data:`SETTLE_DAYS`
have passed (Level 1 AER/CLD/PBL are written about three days after the day). The days
done are in the root group's ledger. A file whose name a group already holds is never
written again, so a day can be re-read at any time; a file MPLNET regenerates under the
same name keeps its first version (``processing_time`` says which). Files that arrive
after their day was ledgered (Level 1.5 and 2, mostly) are picked up by
:meth:`MplnetProvider.revisit`, which reads the month directories over a window and
re-reads only the day directories modified after their day settled.

Data policy (https://mplnet.gsfc.nasa.gov/data-policy). The data are public domain, but
MPLNET asks users to consult the site PIs, offer co-authorship for significant use, cite
MPLNET publications and include its acknowledgement; see the store's ``license`` and
``acknowledgement`` attributes and the per-file PI variables.
"""

from __future__ import annotations

import contextlib
import fcntl
import html
import io
import pathlib
import re
import time
from typing import Dict, Iterable, Iterator, List, Sequence, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_many, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = "https://mplnet.gsfc.nasa.gov"
DATA_URL = f"{BASE_URL}/out/data/V3/"
SITES_URL = f"{BASE_URL}/operations/sites?api&sites=all&format=csv"
STORE_PREFIX = "bkr/obs/mplnet.icechunk"
#: First day on the portal (GSFC, January 2001).
FIRST_DAY = "2001-01-01"
#: Days after a day before it is attempted: Level 1 NRB arrives the same day, AER, CLD
#: and PBL about three days on.
SETTLE_DAYS = 4
#: Days :meth:`MplnetProvider.revisit` looks back by default. Level 1.5 files have
#: appeared more than two years after their day.
REVISIT_DAYS = 3 * 366
#: Concurrent requests to the portal.
HTTP_WORKERS = 4
#: Files of one group appended per commit: a 32 MB AER file is ~32 MB in memory.
BATCH_FILES = 8
#: Seconds a listing of the sites, or of a site's years, is reused for.
LISTING_TTL = 6 * 3600
#: :meth:`MplnetProvider.fetch`'s input for a day with nothing (more) to write.
EMPTY_SOURCE = "empty:"
LEVELS = ("L1", "L15", "L2")
PRODUCTS = ("AER", "CLD", "NRB", "PBL")
#: Julian day of 1970-01-01T00:00 UTC; the files give times as Julian days.
JD_UNIX_EPOCH = 2440587.5

FILE_RE = re.compile(
    r"^MPLNET_V3_(?P<level>L1|L15|L2)_(?P<product>AER|CLD|NRB|PBL)_(?P<date>\d{8})_"
    r"(?P<instrument>MPL[0-9A-Za-z]+)_(?P<site>.+)\.nc4$"
)
#: An Apache index row: name, modification time.
LISTING_RE = re.compile(
    r'href="([^"?/][^"]*)"[^>]*>[^<]*</a>\s*</td>\s*<td[^>]*>\s*(\d{4}-\d\d-\d\d \d\d:\d\d)'
)

#: File dimensions renamed in the store: ``time`` becomes the growing ``profile``; the
#: others would clash with the variables ``altitude`` and ``wavelength``.
DIM_NAMES = {"time": "profile", "altitude": "altitude_bin", "wavelength": "channel"}
GROWING = ("profile", "file", "site")
#: HDF5 bookkeeping attributes netCDF leaves on variables.
HDF5_ATTRS = {"CLASS", "NAME", "_Netcdf4Dimid", "_Netcdf4Coordinates", "DIMENSION_LIST",
              "REFERENCE_LIST", "_FillValue"}  # fmt: skip
#: Global attributes kept per file, as strings.
FILE_ATTRS = (
    "history",
    "note",
    "file_nrb",
    "file_cld",
    "file_sunphotometer",
    "file_met",
    "partner_principal_investigator",
    "partner_science_contact",
    "partner_technical_contact",
    "partner_institution",
)

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "observation time (centre of the averaging window), UTC"},
    "site_index": {"long_name": "row of this profile's site on the site dimension"},
    "file_index": {"long_name": "row of this profile's source file on the file dimension"},
    "file_name": {"long_name": "MPLNET file the rows were read from"},
    "file_site_index": {"long_name": "row of the file's site on the site dimension"},
    "instrument": {"long_name": "MPLNET instrument number"},
    "file_date": {"long_name": "UTC day of the file"},
    "profile_start": {"long_name": "first row of this file on the profile dimension"},
    "profile_count": {"long_name": "rows of this file on the profile dimension"},
    "processing_time": {"long_name": "when MPLNET processed the file, UTC"},
    "n_time_with_data": {"long_name": "profiles of the file with data, as MPLNET counts"},
    "site_name": {"long_name": "MPLNET site name"},
    "site_latitude": {"units": "degrees_north", "long_name": "site latitude"},
    "site_longitude": {"units": "degrees_east", "long_name": "site longitude"},
    "site_elevation": {"units": "m", "long_name": "site elevation above sea level"},
    **{name: {"long_name": f"global attribute {name} of the file"} for name in FILE_ATTRS},
}

ACKNOWLEDGEMENT = (
    "The MPLNET project is funded by the NASA Earth Science Division Atmosphere: Radiation "
    "Sciences Program and Enabling Capabilities: Ground Networks Program. Thank each site's "
    "PI not included as a co-author: 'We thank the MPLNET (PI) for (its/their) effort in "
    "establishing and maintaining (site name(s)) sites.'"
)
ROOT_ATTRS = {
    "title": "NASA MPLNET Version 3 micro-pulse lidar profiles",
    "source": f"NASA MPLNET data portal, {DATA_URL}",
    "references": f"{BASE_URL}/product-info",
    "conventions": "CF-1.10",
    "layout": (
        "One group per product and level (/aer_l15, /cld_l1, /nrb_l15, /pbl_l2, ...). In each, "
        "one row per one-minute profile along `profile`, one per source file along `file` and "
        "one per site along `site`; `site_index` and `file_index` tie a profile to them, and "
        "`profile_start`/`profile_count` give a file's profiles. Open one product with "
        'xarray.open_zarr(store, group="aer_l15", consolidated=False), or use '
        "planetary_datasets.providers.observations.mplnet.open_mplnet."
    ),
    "license": (
        "Public domain (NASA). MPLNET's data policy asks users to consult the site PIs, to "
        "offer co-authorship to them for a significant contribution, to send them the final "
        "citation, to cite MPLNET publications and to include the acknowledgement: "
        f"{BASE_URL}/data-policy"
    ),
    "acknowledgement": ACKNOWLEDGEMENT,
}


# ---------------------------------------------------------------------------- names


def parse_file_name(name: str) -> Dict[str, str] | None:
    """The level, product, date, instrument and site of an MPLNET file name, or None."""
    match = FILE_RE.match(pathlib.PurePosixPath(name).name)
    return match.groupdict() if match else None


def group_name(level: str, product: str) -> str:
    """The store group of a level and product: ``("L15", "AER")`` is ``aer_l15``."""
    return f"{product.lower()}_{level.lower()}"


def day_url(site: str, day: pd.Timestamp, base_url: str = DATA_URL) -> str:
    """The portal directory of one site and day."""
    return f"{base_url}{site}/Y{day:%Y}/M{day:%m}/D{day:%d}/"


def settled(day: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether ``day``'s Level 1 files should all be on the portal."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now >= naive_utc(day).normalize() + pd.Timedelta(SETTLE_DAYS + 1, "D")


def julian_to_datetime(values) -> np.ndarray:
    """Julian days as datetime64[ns], rounded to the millisecond.

    A float64 Julian day resolves about 40 microseconds; MPLNET times are whole seconds.
    """
    days = np.asarray(values, dtype="float64") - JD_UNIX_EPOCH
    ms = np.round(days * 86_400_000.0)
    out = np.full(ms.shape, np.datetime64("NaT", "ns"))
    finite = np.isfinite(ms)
    out[finite] = ms[finite].astype("int64").astype("datetime64[ms]").astype("datetime64[ns]")
    return out


def parse_listing(text: str) -> Dict[str, pd.Timestamp]:
    """An Apache directory index as ``{entry: modification time}``; directories end in /."""
    return {html.unescape(name): pd.Timestamp(stamp) for name, stamp in LISTING_RE.findall(text)}


# ---------------------------------------------------------------------------- portal


class Portal:
    """The data portal's directory tree, listed on demand and cached where it is final.

    A listing is reused for a day only if it was taken after that day settled, so a day
    is never judged from a listing older than its files.
    """

    def __init__(self, base_url: str = DATA_URL):
        """A portal rooted at ``base_url``."""
        self.base_url = base_url
        self._sites: Tuple[float, List[str]] | None = None
        self._years: Dict[str, Tuple[float, pd.Timestamp, set[int]]] = {}
        self._months: Dict[Tuple[str, int, int], Tuple[pd.Timestamp, Dict[int, pd.Timestamp]]] = {}

    def get(self, url: str) -> str | None:
        """A page's text, or None if it does not exist."""
        raw = read_bytes(url, retries=5, backoff=2.0, timeout=120.0)
        return None if raw is None else raw.decode("utf-8", errors="replace")

    def listing(self, url: str) -> Dict[str, pd.Timestamp]:
        """The entries of a directory; empty if it does not exist."""
        text = self.get(url)
        return {} if text is None else parse_listing(text)

    def sites(self) -> List[str]:
        """Every site directory on the portal."""
        if self._sites is None or time.monotonic() - self._sites[0] > LISTING_TTL:
            names = [n.rstrip("/") for n in self.listing(self.base_url) if n.endswith("/")]
            self._sites = (time.monotonic(), sorted(names))
        return self._sites[1]

    def years(self, site: str, day: pd.Timestamp) -> set[int]:
        """Years ``site`` has a directory for, listed after ``day`` settled."""
        now = naive_utc(pd.Timestamp.now(tz="UTC"))
        cached = self._years.get(site)
        if (
            cached is None
            or time.monotonic() - cached[0] > LISTING_TTL
            or not settled(day, now=cached[1])
        ):
            entries = self.listing(f"{self.base_url}{site}/")
            years = {int(n[1:5]) for n in entries if re.fullmatch(r"Y\d{4}/", n)}
            cached = (time.monotonic(), now, years)
            self._years[site] = cached
        return cached[2]

    def month(
        self, site: str, year: int, month: int, day: pd.Timestamp | None = None
    ) -> Dict[int, pd.Timestamp]:
        """``{day of month: directory modification time}`` of one site and month.

        Listed afresh unless a listing taken after ``day`` settled is cached; with no
        ``day``, always afresh.
        """
        key = (site, year, month)
        cached = self._months.get(key)
        if cached is None or day is None or not settled(day, now=cached[0]):
            entries = self.listing(f"{self.base_url}{site}/Y{year:04d}/M{month:02d}/")
            days = {int(n[1:3]): t for n, t in entries.items() if re.fullmatch(r"D\d\d/", n)}
            cached = (naive_utc(pd.Timestamp.now(tz="UTC")), days)
            self._months[key] = cached
        return cached[1]

    def day_files(self, site: str, day: pd.Timestamp) -> List[str]:
        """URLs of the MPLNET files of one site and day."""
        url = day_url(site, day, self.base_url)
        return [url + name for name in sorted(self.listing(url)) if parse_file_name(name)]

    def files_for(self, day: pd.Timestamp) -> List[str]:
        """URLs of every site's files for ``day``."""
        day = naive_utc(day).normalize()
        urls = []
        for site in self.sites():
            if day.year not in self.years(site, day):
                continue
            if day.day in self.month(site, day.year, day.month, day):
                urls += self.day_files(site, day)
        return urls

    def changed_days(self, start: pd.Timestamp, end: pd.Timestamp) -> List[pd.Timestamp]:
        """Days in ``[start, end]`` whose directory at some site changed after it settled.

        One listing per site and month; the day directories themselves are not read.
        """
        start, end = naive_utc(start).normalize(), naive_utc(end).normalize()
        found = set()
        for site in self.sites():
            years = self.years(site, end)
            for first in pd.date_range(start.replace(day=1), end, freq="MS"):
                if first.year not in years:
                    continue
                for dom, modified in self.month(site, first.year, first.month).items():
                    day = first.replace(day=dom)
                    if start <= day <= end and settled(day, now=modified):
                        found.add(day)
        return sorted(found)


# ---------------------------------------------------------------------------- files


def _clean_attrs(attrs: dict) -> dict:
    out = {}
    for key, value in attrs.items():
        if key in HDF5_ATTRS:
            continue
        if isinstance(value, bytes):
            value = value.decode("utf-8", errors="replace")
        elif isinstance(value, np.ndarray) and value.dtype.kind in "OSU":
            value = [v.decode() if isinstance(v, bytes) else str(v) for v in value.ravel()]
        out[key] = value
    return out


def _attr_text(value) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, np.ndarray):
        return " ".join(str(v) for v in value.ravel())
    return str(value)


def read_file(path: str | pathlib.Path) -> Tuple[xr.Dataset, xr.Dataset]:
    """One MPLNET file as its profile rows and its single file row.

    Returns:
        Variables on ``profile`` (``time`` as datetime64[ns], every per-time variable with
        ``profile`` first) and variables on ``file`` (one row: the per-day and scalar
        variables, ``instrument``, ``processing_time``, ``n_time_with_data`` and
        :data:`FILE_ATTRS`).

    Raises:
        ValueError: The file has a ``days`` dimension longer than one.
    """
    with xr.open_dataset(path, decode_cf=False, mask_and_scale=False, decode_times=False) as raw:
        raw = raw.load()
    if raw.sizes.get("days", 1) != 1:
        raise ValueError(f"{path}: {raw.sizes['days']} days in one file")
    profile, per_file = {}, {}
    for name, variable in raw.variables.items():
        variable = xr.Variable(variable.dims, variable.values, _clean_attrs(variable.attrs))
        if "days" in variable.dims:
            variable = variable.isel(days=0)
        dims = tuple(DIM_NAMES.get(d, d) for d in variable.dims)
        variable = xr.Variable(dims, variable.values, variable.attrs)
        if name == "time":
            attrs = {k: v for k, v in variable.attrs.items() if k not in ("units", "calendar")}
            variable = xr.Variable(("profile",), julian_to_datetime(variable.values), attrs)
        if "profile" in variable.dims:
            order = ("profile", *[d for d in variable.dims if d != "profile"])
            profile[name] = variable.transpose(*order)
        else:
            per_file[name] = xr.Variable(
                ("file", *variable.dims), variable.values[np.newaxis], variable.attrs
            )
    attrs = raw.attrs
    per_file["instrument"] = xr.Variable(("file",), [str(attrs.get("instrument", ""))])
    processing = np.atleast_1d(attrs.get("processing_time", np.nan))[:1]
    per_file["processing_time"] = xr.Variable(("file",), julian_to_datetime(processing))
    per_file["n_time_with_data"] = xr.Variable(
        ("file",), np.atleast_1d(attrs.get("n_time_with_data", -1))[:1].astype("int32")
    )
    for key in FILE_ATTRS:
        per_file[key] = xr.Variable(("file",), [_attr_text(attrs.get(key, ""))])
    return xr.Dataset(profile), xr.Dataset(per_file)


def _concat(datasets: Sequence[xr.Dataset], dim: str) -> xr.Dataset:
    """``datasets`` end to end along ``dim``, padded to common sizes on every other dim.

    A variable some lack is filled there (NaN, 0 or "").
    """
    sizes: Dict[str, int] = {}
    for ds in datasets:
        for d, n in ds.sizes.items():
            if d != dim:
                sizes[d] = max(sizes.get(d, 0), n)
    padded = [multidim.pad_to(ds, sizes) for ds in datasets]
    names = list(dict.fromkeys(n for ds in padded for n in ds.variables))
    filled = []
    for ds in padded:
        missing = {}
        for name in names:
            if name in ds.variables:
                continue
            like = next(o[name] for o in padded if name in o.variables)
            shape = tuple(ds.sizes[dim] if d == dim else sizes[d] for d in like.dims)
            kind = object if like.dtype.kind in "OUS" else like.dtype
            fill = multidim.pad_value(like.attrs, like.dtype)
            missing[name] = xr.Variable(like.dims, np.full(shape, fill, dtype=kind), like.attrs)
        filled.append(ds.assign(missing) if missing else ds)
    return xr.concat(filled, dim=dim, data_vars="all", combine_attrs="override")


# ---------------------------------------------------------------------------- sites


def site_table(text: str) -> pd.DataFrame:
    """MPLNET's site list (``Site, Latitude, Longitude, Elevation_km, ...``) by site."""
    frame = pd.read_csv(io.StringIO(text), dtype=str)
    frame.columns = [c.strip() for c in frame.columns]
    frame["Site"] = frame["Site"].str.strip()
    return frame.drop_duplicates("Site", keep="last").set_index("Site")


def _number(table: pd.DataFrame | None, site: str, column: str) -> float:
    if table is None or site not in table.index or column not in table.columns:
        return float("nan")
    value = pd.to_numeric(table.at[site, column], errors="coerce")
    return float(value) if pd.notna(value) else float("nan")


# ---------------------------------------------------------------------------- store


@contextlib.contextmanager
def _locked(path: pathlib.Path) -> Iterator[None]:
    """An exclusive lock on ``path`` while the block runs."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def ensure_root(repo: icechunk.Repository) -> None:
    """Give the store's root group :data:`ROOT_ATTRS`, keeping its ledger; once."""
    for attempt in range(1, multidim.COMMIT_ATTEMPTS + 1):
        try:
            root = zarr.open_group(repo.readonly_session("main").store, mode="r")
            if all(root.attrs.get(k) == v for k, v in ROOT_ATTRS.items()):
                return
        except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
            pass
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        root.attrs.update(ROOT_ATTRS)
        try:
            session.commit("mplnet: root group", rebase_with=icechunk.ConflictDetector())
            return
        except (icechunk.ConflictError, icechunk.RebaseFailedError):
            if attempt == multidim.COMMIT_ATTEMPTS:
                raise
            time.sleep(attempt)


class GroupState:
    """What one group holds: its sites, file names and row counts."""

    def __init__(self, repo: icechunk.Repository, group: str):
        """Read ``group`` of ``repo``; empty if it does not exist yet."""
        self.group = group
        self.sites: List[str] = []
        self.files: set[str] = set()
        self.n_files = 0
        self.n_profiles = 0
        try:
            node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
        except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError, KeyError):
            return
        if "file_name" not in node:
            return
        self.sites = [str(s) for s in node["site_name"][:]]
        names = [str(s) for s in node["file_name"][:]]
        self.files = set(names)
        self.n_files = len(names)
        self.n_profiles = int(node["time"].shape[0])


def stored_files(repo: icechunk.Repository) -> set[str]:
    """Every file name any group of the store holds."""
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return set()
    names: set[str] = set()
    for group in root.group_keys():
        node = root[group]
        if "file_name" in node:
            names.update(str(s) for s in node["file_name"][:])
    return names


def group_dataset(
    paths: Sequence[pathlib.Path], state: GroupState, sites: pd.DataFrame | None, group: str
) -> xr.Dataset:
    """Files of one group, in the store's layout, to append after what ``state`` holds.

    Args:
        paths: The files, all of ``group`` and none already stored.
        state: What the group holds.
        sites: MPLNET's site list (:func:`site_table`), for new sites' positions.
        group: The group's name, for the dataset's attributes.

    Returns:
        Variables on ``profile``, ``file`` and (for sites new to the group) ``site``.
    """
    known = {name: i for i, name in enumerate(state.sites)}
    new_sites: List[str] = []
    profiles, files = [], []
    start = state.n_profiles
    for offset, path in enumerate(paths):
        info = parse_file_name(path.name)
        site = info["site"]
        if site not in known:
            known[site] = len(known)
            new_sites.append(site)
        rows, row = read_file(path)
        count = rows.sizes.get("profile", 0)
        rows = rows.assign(
            site_index=("profile", np.full(count, known[site], "int16")),
            file_index=("profile", np.full(count, state.n_files + offset, "int32")),
        )
        row = row.assign(
            file_name=("file", [path.name]),
            file_site_index=("file", np.array([known[site]], "int16")),
            file_date=("file", np.array([np.datetime64(pd.Timestamp(info["date"]), "ns")])),
            profile_start=("file", np.array([start], "int64")),
            profile_count=("file", np.array([count], "int64")),
        )
        start += count
        profiles.append(rows)
        files.append(row)
    ds = xr.merge(
        [_concat(profiles, "profile"), _concat(files, "file")],
        compat="no_conflicts",
        combine_attrs="override",
    )
    if new_sites:
        ds = ds.assign(
            site_name=("site", np.array(new_sites, dtype=object)),
            site_latitude=("site", [_number(sites, s, "Latitude") for s in new_sites]),
            site_longitude=("site", [_number(sites, s, "Longitude") for s in new_sites]),
            site_elevation=(
                "site",
                [_number(sites, s, "Elevation_km") * 1000.0 for s in new_sites],
            ),
        )
    for name, attrs in DESCRIPTIONS.items():
        if name in ds.variables:
            ds[name].attrs.update(attrs)
    level, product = group.split("_")[1].upper(), group.split("_")[0].upper()
    ds.attrs = {
        "title": f"MPLNET V3 {level} {product}",
        "source": f"NASA MPLNET, {DATA_URL}",
        "references": f"{BASE_URL}/product-info",
        "license": ROOT_ATTRS["license"],
    }
    return ds


class MplnetProvider(BaseProvider):
    """One UTC day of every MPLNET site, level and product into ``bkr/obs/mplnet.icechunk``.

    Args:
        config: The configuration; defaults to the process-wide one.
        portal: The data portal; defaults to :data:`DATA_URL`.
        levels: Levels to copy.
        products: Products to copy.
    """

    name = "mplnet"
    append_dim = "profile"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(
        self,
        config=None,
        portal: Portal | None = None,
        levels: Iterable[str] = LEVELS,
        products: Iterable[str] = PRODUCTS,
    ):
        """A provider reading ``portal`` for ``levels`` and ``products``."""
        super().__init__(config=config)
        self.portal = portal if portal is not None else Portal()
        self.levels = tuple(levels)
        self.products = tuple(products)
        self._sites: pd.DataFrame | None = None

    def _wanted(self, url: str) -> bool:
        info = parse_file_name(url.rsplit("/", 1)[-1])
        return bool(info) and info["level"] in self.levels and info["product"] in self.products

    def site_list(self) -> pd.DataFrame | None:
        """MPLNET's site list, read once; None if the service is down."""
        if self._sites is None:
            text = self.portal.get(SITES_URL)
            if text is None:
                return None
            self._sites = site_table(text)
        return self._sites

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Days not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m-%d}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """URLs of the day's files not yet stored, once the day has settled.

        :data:`EMPTY_SOURCE` when there are none but the day is not in the ledger yet, so
        it gets recorded; nothing when it is.
        """
        day = naive_utc(it).normalize()
        if not settled(day):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        repo = self.get_icechunk_repo()
        stored = stored_files(repo)
        urls = [
            u
            for u in self.portal.files_for(day)
            if self._wanted(u) and u.rsplit("/", 1)[-1] not in stored
        ]
        if urls:
            return urls
        return [] if f"{day:%Y-%m-%d}" in multidim.ledger(repo) else [EMPTY_SOURCE]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Download the day's files and list them, by group, for the writer.

        The files are read group by group, a few at a time, in :meth:`write_to_icechunk`:
        a day of every site is several gigabytes of uncompressed arrays.

        Raises:
            RuntimeError: A file could not be downloaded; the day is retried whole.
        """
        day = f"{naive_utc(it):%Y-%m-%d}"
        urls = [u for u in input_files if u != EMPTY_SOURCE]
        paths: List[str] = []
        if urls:
            if temp_dir is None:
                raise ValueError(f"{self.name}: a temporary directory is needed to download")
            started = time.monotonic()
            got = download_many(
                urls, pathlib.Path(temp_dir) / day, workers=HTTP_WORKERS, retries=5, backoff=5.0
            )
            if len(got) != len(urls):
                raise RuntimeError(f"{self.name}: {len(urls) - len(got)} file(s) of {day} failed")
            paths = [str(p) for p in got]
            size = sum(pathlib.Path(p).stat().st_size for p in paths) / 1e6
            logger.info(
                f"{self.name}: {len(paths)} file(s), {size:.0f} MB, for {day} "
                f"in {time.monotonic() - started:.0f} s"
            )
        ds = xr.Dataset({"path": ("input", np.array(paths, dtype=object))})
        ds.attrs["mplnet_day"] = day
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append each group's new files, then add the day to the ledger.

        Returns:
            True if any rows were written.
        """
        day = processed.attrs["mplnet_day"]
        by_group: Dict[str, List[pathlib.Path]] = {}
        for path in map(pathlib.Path, processed["path"].values.tolist()):
            info = parse_file_name(path.name)
            if info is None:
                continue
            by_group.setdefault(group_name(info["level"], info["product"]), []).append(path)
        written = False
        lock = pathlib.Path(self.config.data_dir) / "mplnet" / "store.lock"
        with _locked(lock):
            ensure_root(repo)
            for group in sorted(by_group):
                paths = sorted(by_group[group], key=lambda p: p.name)
                for first in range(0, len(paths), BATCH_FILES):
                    state = GroupState(repo, group)
                    batch = [
                        p for p in paths[first : first + BATCH_FILES] if p.name not in state.files
                    ]
                    if not batch:
                        continue
                    ds = group_dataset(batch, state, self.site_list(), group)
                    fixed = [d for d in ds.dims if d not in GROWING]
                    multidim.append_partition(
                        repo, ds, None, fixed_dims=fixed, label=f"{self.name} {group}", group=group
                    )
                    written = True
            multidim.mark_written(repo, day, label=self.name)
        return written

    def revisit(self, start: pd.Timestamp | None = None, end: pd.Timestamp | None = None) -> int:
        """Pick up files that arrived after their day was written.

        Lists every site's month directories from ``start`` to ``end`` and re-reads the
        days whose directory changed after the day settled (Level 1.5 and 2 files arrive
        late; MPLNET also adds whole levels years on). Files already stored are skipped.

        Args:
            start: First day; defaults to :data:`REVISIT_DAYS` before ``end``.
            end: Last day; defaults to the last settled day.

        Returns:
            Days that had new files written.
        """
        now = naive_utc(pd.Timestamp.now(tz="UTC")).normalize()
        end = naive_utc(end) if end is not None else now - pd.Timedelta(SETTLE_DAYS + 1, "D")
        start = naive_utc(start) if start is not None else end - pd.Timedelta(REVISIT_DAYS, "D")
        days = self.portal.changed_days(start, end)
        logger.info(f"{self.name}: {len(days)} day(s) changed since they settled")
        written = 0
        for day in days:
            try:
                if self.run_partition(day, check_present=False):
                    written += 1
            except Exception as exc:  # noqa: BLE001 - one bad day must not stop the pass
                logger.exception(f"{self.name}: revisiting {day:%Y-%m-%d} failed: {exc}")
        return written


# ---------------------------------------------------------------------------- reading


def open_mplnet(
    start,
    end,
    product: str = "AER",
    level: str = "L15",
    sites: str | Iterable[str] | None = None,
    variables: Iterable[str] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Profiles of one product and level between two times, with their sites.

    Only the profiles of files whose day can hold such times are read, through the
    ``file`` table.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        product: ``AER``, ``CLD``, ``NRB`` or ``PBL``.
        level: ``L1``, ``L15`` or ``L2``.
        sites: Keep only these site names.
        variables: Profile variables to read; all when None. ``time``, ``site_index``
            and ``file_index`` are always read.
        bbox: Keep only sites inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``profile`` (and the product's fixed dimensions), ordered by time,
        with each profile's ``site_name``, ``site_latitude``, ``site_longitude``,
        ``site_elevation``, ``file_name`` and ``instrument``.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    group = group_name(level.upper(), product.upper())
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    store = xr.open_zarr(session.store, group=group, consolidated=False)
    file_table = store[
        [
            "file_name",
            "instrument",
            "file_date",
            "file_site_index",
            "profile_start",
            "profile_count",
        ]
    ].load()
    site_vars = store[["site_name", "site_latitude", "site_longitude", "site_elevation"]].load()
    dates = file_table["file_date"].values
    wanted = (dates >= np.datetime64(start.floor("D"), "ns")) & (dates < np.datetime64(end, "ns"))
    site_index = file_table["file_site_index"].values.astype("int64")
    if sites is not None:
        names = {sites} if isinstance(sites, str) else set(sites)
        wanted &= np.isin(site_vars["site_name"].values[site_index], list(names))
    if bbox is not None:
        west, south, east, north = bbox
        lat = site_vars["site_latitude"].values[site_index]
        lon = site_vars["site_longitude"].values[site_index]
        wanted &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    first = file_table["profile_start"].values[wanted]
    count = file_table["profile_count"].values[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    profile_vars = [n for n, v in store.data_vars.items() if v.dims[:1] == ("profile",)]
    if variables is not None:
        keep = set(variables) | {"time", "site_index", "file_index"}
        profile_vars = [n for n in profile_vars if n in keep]
    names = list(dict.fromkeys(["time", *profile_vars]))
    obs = store[names]
    obs = obs.isel(profile=rows).load() if rows.size else obs.isel(profile=slice(0, 0))
    times = obs["time"].values
    obs = obs.isel(
        profile=np.flatnonzero(
            (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
        )
    )
    site_rows = site_vars.isel(site=obs["site_index"].values.astype("int64")).rename(site="profile")
    file_rows = (
        file_table[["file_name", "instrument"]]
        .isel(file=obs["file_index"].values.astype("int64"))
        .rename(file="profile")
    )
    out = xr.merge([obs, site_rows, file_rows], combine_attrs="override")
    return out.isel(profile=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "DATA_URL",
    "FIRST_DAY",
    "MplnetProvider",
    "Portal",
    "REVISIT_DAYS",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "group_dataset",
    "group_name",
    "julian_to_datetime",
    "open_mplnet",
    "parse_file_name",
    "parse_listing",
    "read_file",
    "settled",
    "site_table",
]

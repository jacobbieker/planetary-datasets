"""SKYNET sky-radiometer aerosol retrievals (ESR products) from the ISDC bulk downloads.

SKYNET is the international network of Prede POM sun-sky radiometers (POM-01: seven
channels 315-1020 nm; POM-02: eleven, 315-2200 nm). The International SKYNET Data Center
(ISDC, https://www.skynet-isdc.org) runs the European SKYNET Radiometers network (ESR)
analysis flow and publishes two families of products, one NetCDF file per site, instrument
and local solar day:

* ``ESR-sunrad`` (SUNRAD.pack, direct sun only): aerosol optical thickness ``aot`` at
  340-1020 nm, the Angström exponent ``ae`` (400-1020 nm) and the turbidity coefficient
  ``beta``, at the 1-minute sun cadence. Cloud screened after Smirnov et al. (2000).
* ``ESR-MRI`` (SKYRAD_MRI.pack v2, Kudo et al. 2021, sun and sky scans): single-scattering
  albedo ``ssa``, real and imaginary refractive index ``refr``/``refi``, asymmetry factor
  ``asm``, lidar ratio ``lir`` and linear depolarisation ratio ``dep`` per wavelength, the
  volume size distribution ``dVdlnr`` on 20 radii (0.036-25 µm), and ``cfr``, a cloud flag
  (Momoi et al. 2020; cloudy retrievals are flagged 1, not removed), every 10 minutes.

Levels: ``L2A`` is processed in near-real time with the previous month's calibration
constants; ``L2`` is the same data reprocessed with the updated constants, released
monthly. ISDC keeps both, and they differ (L2A AOT by ~0.01 at the median), so they are
never mixed. Versions: ``v0.9-1`` and ``v2-1`` are reprocessings of the whole record
(values differ from ``v0.9``/``v2`` in nearly every file: median AOT change 0.004, SSA 0.02)
and add sites and years, but they are not supersets: each older product holds about 1,100
site-days (all of TorVergata, Rome after mid-2022, Cambridge 2014-2016, ...) the newer one
lacks. Every product is therefore kept, each in its own group (:data:`GROUPS`), and
:func:`open_skynet` reads the newest L2 by default.

Source. The ISDC "batch download" gives one zip per product (``ESR-MRI_v2-1_L2.zip``...)
behind a click-through notice (:data:`LICENSE`), laid out ``<product>/<site>/<year>/<file>``.
The zips are read in place from ``<data_dir>/skynet/`` (or ``source=``); members are read
straight from the zip, never extracted. A zip whose product another zip already holds (a
second download, ``... (1).zip``) is ignored.

Layout. One group per product in ``bkr/obs/skynet.icechunk``, named ``<method>_v<version>
_<level>`` (``sunrad_v09_1_l2``, ``mri_v2_1_l2a``). In each, like
:mod:`~planetary_datasets.providers.observations.openaq`:

* ``observation``: one row per retrieval: ``time`` (UTC), ``site_index``, ``file_index``,
  the published variables (on ``wavelength``/``radius`` where spectral), as float32 exactly
  as published. Rows with every value missing (placeholder rows at 00:00:00 in some sunrad
  files) are dropped. Within a partition, rows are ordered by time, then site.
* ``wavelength`` / ``radius``: fixed coordinates, µm. Each product's wavelengths are the
  union of all its files' (:data:`WAVELENGTHS`); channels a file lacks are NaN.
* ``site``: one row per site and published position (``site_id``, ``site_name``,
  ``latitude``, ``longitude``, ``elevation``): a site whose header coordinates change
  (Rome, Phimai, Merak, ...) gets a row per position.
* ``file``: one row per source file: ``file_name``, ``file_site_index``, ``file_date`` (the
  local solar day it covers), ``instrument_type`` (pom01/pom02), ``serial_number``,
  ``lon0`` (the solar-time reference longitude of its day), ``history``, ``source_label``
  and ``observation_count``. Files already stored are never read again.
* ``day``: ``day_date``, ``day_start``, ``day_count``: runs of rows of one UTC day.
  :func:`open_skynet` reads only the days asked for.

Partitions are calendar years of the files' dates (local solar days, so the first rows of
a year may fall on 31 December UTC). The root group's ledger lists the years done.

Quirks kept as published: ``ae`` and ``beta`` use -9.9999 for "not computed"
(:data:`SENTINEL`; :func:`open_skynet` masks it by default); ``aot`` can be slightly
negative; a few files repeat a time; some serial numbers are ``0000000``; the MRI ``v2-1``
files' ``Source`` attribute still says ``ESR-MRI v2`` (the group name comes from the zip).
"""

from __future__ import annotations

import contextlib
import pathlib
import re
import time
import zipfile
from typing import Dict, Iterable, List, Tuple

import icechunk
import netCDF4
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

STORE_PREFIX = "bkr/obs/skynet.icechunk"
#: First year any product has (``ESR-MRI v2-1 L2``, Etchujima).
FIRST_YEAR = 2004
#: Inputs of a year no product covers; recorded in the ledger without rows.
EMPTY_SOURCE = "empty:"
#: Separates a zip's path from a member's name in :meth:`SkynetProvider.fetch`'s inputs.
MEMBER_SEP = "!"
#: ``ae`` and ``beta`` when SUNRAD could not compute them.
SENTINEL = np.float32(-9.9999)
#: The group :func:`open_skynet` reads unless told otherwise.
DEFAULT_PRODUCT = "sunrad_v09_1_l2"

TERMS_URL = "https://www.skynet-isdc.org/data_down_agree_bulk.php"
POLICY_URL = "https://www.skynet-isdc.org/ISC_data_policy/Data_policy_users.pdf"
LICENSE = (
    "SKYNET ISDC data policy for data users (June 2021), accepted on the bulk-download "
    f"page {TERMS_URL}; full policy {POLICY_URL}. No licence for redistribution is "
    "granted ('Copyright (c) SKYNET, All rights reserved'). Notice to users, verbatim: "
    '"The processed data you are about to download are produced by ISDC. Each site has a '
    "Principal Investigator(s) (PI), responsible for deployment and maintenance of the "
    "instrument of data collection. The PI has priority use of the data collected at the "
    "site. The PI is entitled to be informed of any other use of that site data. "
    "Recommended guidelines for data use and publication: Using SKYNET data: Please "
    "consult with the PI(s) of the data to be used. Referencing: Always cite the "
    "appropriate key SKYNET papers for any publications. Publishing SKYNET data from a "
    "'few' sites: Please consider authorship for the PI(s) and/or the following "
    "acknowledgement: 'We thank the PI(s) for (its/their) effort in establishing and "
    "maintaining (site name(s)) sites.' Publishing data from 'many' sites: A general "
    "acknowledgement is typically sufficient and may read: 'We thank the PI(s) and their "
    "staff for establishing and maintaining the (site name(s)) sites used in this "
    "investigation.' However, if the SKYNET data are a principal component of the paper, "
    "then co-authorship to PI would be appreciated to be offered. The contact person is: "
    'Monica Campanelli (m.campanelli@isac.cnr.it)."'
)

#: Product directories in the zips: ``ESR-sunrad_v09-1_L2``, ``ESR-MRI_v2_L2A``.
PRODUCT_RE = re.compile(r"^ESR-(?P<method>sunrad|MRI)_v(?P<version>\d+(?:-\d+)?)_(?P<level>L2A?)$")
#: Members: ``ESR-MRI_v2_L2/Rome/2020/ESR-MRI_v2_L2_Rome_pom01_20200615.nc``.
MEMBER_RE = re.compile(
    r"^(?P<product>ESR-[^/]+)/(?P<site>[^/]+)/(?P<year>\d{4})/"
    r"(?P<file>[^/]+_(?P<instrument>pom\d+)_(?P<date>\d{8})\.nc)$"
)
#: Published version labels of the directories' version strings.
VERSION_LABELS = {"09": "0.9", "09-1": "0.9-1", "2": "2", "2-1": "2-1"}

#: Every product ISDC offers for the ESR flow (``sunrad_v09_1_l2a`` was not downloaded).
GROUPS = (
    "sunrad_v09_l2",
    "sunrad_v09_l2a",
    "sunrad_v09_1_l2",
    "sunrad_v09_1_l2a",
    "mri_v2_l2",
    "mri_v2_l2a",
    "mri_v2_1_l2",
    "mri_v2_1_l2a",
)

#: Each method's wavelengths, µm: the union of every file's (POM-01 lacks 340/380 nm or
#: has only 400-1020 nm; two sunrad files have 443 and 940 nm).
WAVELENGTHS = {
    "sunrad": np.array([0.34, 0.38, 0.4, 0.443, 0.5, 0.675, 0.87, 0.94, 1.02], "float32"),
    "mri": np.array([0.34, 0.38, 0.4, 0.443, 0.5, 0.675, 0.87, 1.02], "float32"),
}
#: The size distribution's radii, µm, as every MRI file publishes them.
RADII = np.array(
    [
        0.03566, 0.05036, 0.07114, 0.1005, 0.1419, 0.2005, 0.2832, 0.4001, 0.5651, 0.7982,
        1.128, 1.593, 2.25, 3.178, 4.489, 6.34, 8.956, 12.65, 17.87, 25.24,
    ],
    "float32",
)  # fmt: skip
TIME_FIELDS = ("year", "month", "day", "hour", "minute", "second")

ROOT_ATTRS = {
    "title": "SKYNET sky-radiometer aerosol products (ISDC, ESR-sunrad and ESR-MRI)",
    "source": f"International SKYNET Data Center bulk downloads, {TERMS_URL}",
    "references": "https://www.skynet-isdc.org/methodology.php",
    "conventions": "CF-1.10",
    "layout": (
        "One group per product, version and level (sunrad_v09_l2, sunrad_v09_l2a, "
        "sunrad_v09_1_l2, mri_v2_l2, mri_v2_l2a, mri_v2_1_l2, mri_v2_1_l2a). In each, one "
        "row per retrieval along `observation` (time, site_index, file_index, values on "
        "`wavelength`/`radius` where spectral), one row per site position along `site`, "
        "one per source file along `file`, and runs of rows of one UTC day along `day`."
    ),
    "comment": (
        "Values exactly as published (float32). ae and beta use -9.9999 for 'not "
        "computed'. L2A uses the previous month's calibration, L2 the updated one."
    ),
    "license": LICENSE,
    "citation": (
        "Nakajima, T., et al. (2020), An overview of and issues with sky radiometer "
        "technology and SKYNET, Atmos. Meas. Tech., 13, 4195-4218; Kudo, R., et al. "
        "(2021), Atmos. Meas. Tech., 14, 3395-3426 (MRI); Estelles, V., et al. (2012), "
        "Atmos. Chem. Phys. Discuss., 12, 4341-4371 (SUNRAD). Consult the site PIs."
    ),
}

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "retrieval time, UTC"},
    "site_index": {"long_name": "row of this retrieval's site on the site dimension"},
    "file_index": {"long_name": "row of this retrieval's source file on the file dimension"},
    "wavelength": {"units": "micrometer", "long_name": "wavelength"},
    "radius": {"units": "micrometer", "long_name": "particle radius"},
    "ae": {"comment": "-9.9999 where not computed"},
    "beta": {"comment": "-9.9999 where not computed"},
    "cfr": {"flag_values": "0, 1", "flag_meanings": "clear_sky cloudy_sky"},
    "site_id": {"long_name": "site directory name in the ISDC archive"},
    "site_name": {"long_name": "site name, from the file header"},
    "latitude": {"units": "degrees_north", "long_name": "site latitude, from the file header"},
    "longitude": {"units": "degrees_east", "long_name": "site longitude, from the file header"},
    "elevation": {"units": "m", "long_name": "site elevation, from the file header"},
    "file_name": {"long_name": "source file name"},
    "file_site_index": {"long_name": "row of the file's site on the site dimension"},
    "file_date": {"long_name": "local solar day the file covers (UTC + lon0 / 15 h)"},
    "instrument_type": {"long_name": "Prede sky radiometer model (pom01, pom02)"},
    "serial_number": {"long_name": "instrument serial number, as written in the file"},
    "lon0": {"units": "degrees_east", "long_name": "reference longitude of the file's day"},
    "history": {"long_name": "file creation note, as published"},
    "source_label": {"long_name": "the file's Source attribute, as published"},
    "observation_count": {"long_name": "rows of this file stored on observation"},
    "day_date": {"long_name": "UTC day of this run of rows"},
    "day_start": {"long_name": "first row of this run on the observation dimension"},
    "day_count": {"long_name": "rows of this run on the observation dimension"},
}

SITE_VARIABLES = ("site_id", "site_name", "latitude", "longitude", "elevation")
FILE_VARIABLES = (
    "file_name",
    "file_site_index",
    "file_date",
    "instrument_type",
    "serial_number",
    "lon0",
    "history",
    "source_label",
    "observation_count",
)


class SkynetFormatError(ValueError):
    """A SKYNET file does not have the layout this module reads."""


# ---------------------------------------------------------------------------- naming


def parse_product(product: str) -> Dict[str, str]:
    """``ESR-MRI_v2-1_L2A`` as its group, method, version label and level.

    Raises:
        SkynetFormatError: ``product`` is not an ESR product directory.
    """
    found = PRODUCT_RE.match(product)
    if not found:
        raise SkynetFormatError(f"not an ESR product: {product!r}")
    method, version, level = found["method"].lower(), found["version"], found["level"]
    return {
        "group": f"{method}_v{version.replace('-', '_')}_{level.lower()}",
        "method": method,
        "version": VERSION_LABELS.get(version, version),
        "level": level,
        "product": product,
    }


def group_name(product: str) -> str:
    """The store group of a product directory: ``ESR-sunrad_v09-1_L2`` -> ``sunrad_v09_1_l2``."""
    return parse_product(product)["group"]


def method_of(group: str) -> str:
    """``sunrad`` or ``mri``, from a group name."""
    return group.split("_", 1)[0]


# ---------------------------------------------------------------------------- archive


class Archive:
    """The bulk zips under a directory (or given one by one), indexed by product.

    Args:
        source: A directory holding ``ESR-*.zip``, or one zip, or several.
    """

    def __init__(self, source: pathlib.Path | Iterable[pathlib.Path]):
        """Index the zips' members; nothing is read yet."""
        if isinstance(source, (str, pathlib.Path)):
            source = pathlib.Path(source)
            if source.is_dir():
                paths = sorted(source.glob("ESR-*.zip"), key=lambda p: (len(p.name), p.name))
            elif source.exists():
                paths = [source]
            else:
                raise FileNotFoundError(f"skynet: no bulk zips at {source}")
        else:
            paths = [pathlib.Path(p) for p in source]
        if not paths:
            raise FileNotFoundError(f"skynet: no ESR-*.zip in {source}")
        self.zips: Dict[str, pathlib.Path] = {}
        self.members: Dict[str, Dict[str, List[str]]] = {}
        self.info: Dict[str, Dict[str, str]] = {}
        for path in paths:
            with zipfile.ZipFile(path) as archive:
                names = archive.namelist()
            by_year: Dict[str, List[str]] = {}
            products = set()
            for name in names:
                found = MEMBER_RE.match(name)
                if found:
                    products.add(found["product"])
                    by_year.setdefault(found["year"], []).append(name)
            if len(products) != 1:
                logger.warning(f"skynet: {path.name} holds {sorted(products)}; skipped")
                continue
            try:
                info = parse_product(products.pop())
            except SkynetFormatError as exc:
                logger.warning(f"skynet: {path.name}: {exc}; skipped")
                continue
            group = info["group"]
            if group in self.zips:
                logger.warning(
                    f"skynet: {path.name} repeats {info['product']} "
                    f"(already read from {self.zips[group].name}); ignored"
                )
                continue
            self.zips[group] = path
            self.members[group] = {y: sorted(v) for y, v in by_year.items()}
            self.info[group] = info

    @property
    def groups(self) -> List[str]:
        """Groups the zips hold, in :data:`GROUPS` order."""
        return sorted(self.zips, key=lambda g: (GROUPS.index(g) if g in GROUPS else 99, g))

    def years(self) -> List[int]:
        """Every year any product has files for."""
        return sorted({int(y) for members in self.members.values() for y in members})

    def inputs(self, year: int, groups: Iterable[str] | None = None) -> List[str]:
        """``<zip>!<member>`` of every file of ``year``, product by product."""
        wanted = self.groups if groups is None else [g for g in self.groups if g in set(groups)]
        return [
            f"{self.zips[g]}{MEMBER_SEP}{name}"
            for g in wanted
            for name in self.members[g].get(f"{year:04d}", [])
        ]


def split_input(entry: str) -> Tuple[pathlib.Path, str]:
    """``<zip>!<member>`` as the zip's path and the member's name."""
    path, _, member = entry.rpartition(MEMBER_SEP)
    return pathlib.Path(path), member


# ---------------------------------------------------------------------------- parsing


def _header_number(text: str) -> float:
    """``"41.902 (degrees north)"`` -> 41.902."""
    return float(str(text).split()[0])


def _on_grid(values: np.ndarray, grid: np.ndarray, what: str) -> np.ndarray:
    """Positions of ``values`` on ``grid``.

    Raises:
        SkynetFormatError: A value is not on the grid.
    """
    values = np.asarray(values, dtype="float64")
    close = np.isclose(values[:, None], grid.astype("float64")[None, :], rtol=2e-3, atol=0)
    if not close.any(axis=1).all():
        raise SkynetFormatError(f"{what} {values[~close.any(axis=1)].tolist()} not in {grid}")
    return close.argmax(axis=1)


def read_file(raw: bytes, method: str) -> Tuple[Dict[str, np.ndarray], Dict[str, object]]:
    """One SKYNET NetCDF file as its rows and its header.

    Args:
        raw: The file's bytes.
        method: ``sunrad`` or ``mri``: which wavelength grid the rows go on.

    Returns:
        The rows (``time`` and every published variable, spectral ones as
        ``(row, wavelength)``/``(row, radius)`` on the method's grid), rows with every value
        missing dropped; and the header (``Site_name``, ``latitude``, ``longitude``,
        ``elevation``, ``lon0``, ``Instrument_type``, ``SN``, ``History``, ``Source``)
        plus ``attrs``, each variable's published attributes.

    Raises:
        SkynetFormatError: The file lacks a time field or a variable is on unknown axes.
        OSError: The bytes are not a readable NetCDF file.
    """
    grid = WAVELENGTHS[method]
    with netCDF4.Dataset("skynet.nc", mode="r", memory=raw) as nc:
        nc.set_auto_mask(False)
        nc.set_auto_scale(False)
        variables = nc.variables
        missing = [f for f in TIME_FIELDS if f not in variables]
        if missing:
            raise SkynetFormatError(f"no {missing} in the file")
        parts = pd.DataFrame({f: np.asarray(variables[f][:], dtype="int64") for f in TIME_FIELDS})
        times = pd.to_datetime(parts, errors="raise").to_numpy("datetime64[ns]")
        n = len(times)
        rows: Dict[str, np.ndarray] = {"time": times}
        attrs: Dict[str, Dict[str, str]] = {}
        wl_index = (
            _on_grid(variables["wavelength"][:], grid, "wavelength")
            if "wavelength" in variables
            else None
        )
        if "radius" in variables:
            _on_grid(variables["radius"][:], RADII, "radius")
            if len(variables["radius"][:]) != len(RADII):
                raise SkynetFormatError(f"{len(variables['radius'][:])} radii, not {len(RADII)}")
        for name, var in variables.items():
            if name in TIME_FIELDS or name in ("wavelength", "radius"):
                continue
            values = np.asarray(var[:])
            attrs[name] = {a: str(var.getncattr(a)) for a in var.ncattrs()}
            if var.dimensions == ("time",):
                rows[name] = values
            elif var.dimensions == ("wavelength", "time") and wl_index is not None:
                out = np.full((n, len(grid)), np.nan, dtype=values.dtype)
                out[:, wl_index] = values.T
                rows[name] = out
            elif var.dimensions == ("radius", "time"):
                rows[name] = np.ascontiguousarray(values.T)
            else:
                raise SkynetFormatError(f"{name} on unknown axes {var.dimensions}")
        header = {a: str(nc.getncattr(a)) for a in nc.ncattrs()}
    floats = [v for k, v in rows.items() if k != "time" and v.dtype.kind == "f"]
    if floats:
        empty = np.ones(n, bool)
        for values in floats:
            flat = values.reshape(n, -1)
            empty &= np.isnan(flat).all(axis=1)
        if empty.any():
            rows = {k: v[~empty] for k, v in rows.items()}
    info = {
        "Site_name": header.get("Site_name", ""),
        "latitude": _header_number(header["Latitude"]),
        "longitude": _header_number(header["Longitude"]),
        "elevation": _header_number(header["Elevation"]),
        "lon0": _header_number(header.get("lon0", "nan")),
        "Instrument_type": header.get("Instrument_type", ""),
        "SN": header.get("SN", ""),
        "History": header.get("History", ""),
        "Source": header.get("Source", ""),
        "attrs": attrs,
    }
    return rows, info


# ---------------------------------------------------------------------------- store


class GroupState:
    """What one group holds: its sites, its files and its length along ``observation``.

    Args:
        repo: The store.
        group: The group.
    """

    def __init__(self, repo: icechunk.Repository, group: str):
        """Read ``group``; empty if it has not been written."""
        self.sites: List[Tuple[str, float, float, float]] = []
        self.files: set[str] = set()
        self.n_files = 0
        self.n_rows = 0
        try:
            node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
        except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
            return
        if "file_name" not in node:
            return
        self.sites = list(
            zip(
                [str(s) for s in node["site_id"][:]],
                np.asarray(node["latitude"][:], "float64").tolist(),
                np.asarray(node["longitude"][:], "float64").tolist(),
                np.asarray(node["elevation"][:], "float64").tolist(),
            )
        )
        names = [str(s) for s in node["file_name"][:]]
        self.files = set(names)
        self.n_files = len(names)
        self.n_rows = int(node["time"].shape[0])


def group_dataset(
    files: List[Tuple[str, str, Dict[str, np.ndarray], Dict[str, object]]],
    state: GroupState,
    info: Dict[str, str],
) -> xr.Dataset | None:
    """Files of one group, in the store's layout, to append after what ``state`` holds.

    Args:
        files: ``(site directory, file name, rows, header)`` per file, as
            :func:`read_file` returns them.
        state: What the group holds.
        info: The product, from :func:`parse_product`.

    Returns:
        Variables on ``observation`` (ordered by time, then site), ``file``, ``site``
        (positions new to the group) and ``day``; None if the files hold no rows.
    """
    method = info["method"]
    known = {key: i for i, key in enumerate(state.sites)}
    new_sites: List[Tuple[str, str, float, float, float]] = []
    blocks: List[Dict[str, np.ndarray]] = []
    records: Dict[str, list] = {name: [] for name in FILE_VARIABLES}
    attrs: Dict[str, Dict[str, str]] = {}
    for offset, (site, name, rows, header) in enumerate(files):
        key = (site, header["latitude"], header["longitude"], header["elevation"])
        if key not in known:
            known[key] = len(known)
            new_sites.append((site, str(header["Site_name"]), *key[1:]))
        site_index = known[key]
        count = len(rows["time"])
        blocks.append(
            {
                **rows,
                "site_index": np.full(count, site_index, "int32"),
                "file_index": np.full(count, state.n_files + offset, "int32"),
            }
        )
        date = re.search(r"_(\d{8})\.nc$", name)
        records["file_name"].append(name)
        records["file_site_index"].append(site_index)
        records["file_date"].append(np.datetime64(pd.Timestamp(date.group(1)), "ns"))
        records["instrument_type"].append(str(header["Instrument_type"]))
        records["serial_number"].append(str(header["SN"]))
        records["lon0"].append(header["lon0"])
        records["history"].append(str(header["History"]))
        records["source_label"].append(str(header["Source"]))
        records["observation_count"].append(count)
        for var, var_attrs in header["attrs"].items():
            attrs.setdefault(var, var_attrs)
    total = sum(len(b["time"]) for b in blocks)
    if total == 0:
        return None
    names = list(dict.fromkeys(n for b in blocks for n in b))
    obs = "observation"
    columns: Dict[str, np.ndarray] = {}
    for name in names:
        like = next(b[name] for b in blocks if name in b)
        parts = []
        for b in blocks:
            if name in b:
                parts.append(b[name])
            else:
                fill = np.nan if like.dtype.kind == "f" else 0
                parts.append(np.full((len(b["time"]), *like.shape[1:]), fill, like.dtype))
        columns[name] = np.concatenate(parts)
    order = np.lexsort((columns["file_index"], columns["site_index"], columns["time"]))
    variables: Dict[str, xr.Variable] = {}
    for name, values in columns.items():
        values = values[order]
        if values.ndim == 1:
            dims: Tuple[str, ...] = (obs,)
        elif values.shape[1] == len(WAVELENGTHS[method]):
            dims = (obs, "wavelength")
        else:
            dims = (obs, "radius")
        variables[name] = xr.Variable(dims, values, attrs.get(name, {}))
    times = columns["time"][order]
    days = times.astype("datetime64[D]")
    starts = np.flatnonzero(np.concatenate(([True], days[1:] != days[:-1])))
    counts = np.diff(np.append(starts, len(days)))
    variables["day_date"] = xr.Variable(("day",), days[starts].astype("datetime64[ns]"))
    variables["day_start"] = xr.Variable(("day",), (state.n_rows + starts).astype("int64"))
    variables["day_count"] = xr.Variable(("day",), counts.astype("int64"))
    file_dtypes = {
        "file_site_index": "int32",
        "file_date": "datetime64[ns]",
        "lon0": "float64",
        "observation_count": "int32",
    }
    for name in FILE_VARIABLES:
        variables[name] = xr.Variable(
            ("file",), np.asarray(records[name], dtype=file_dtypes.get(name, object))
        )
    if new_sites:
        for i, name in enumerate(SITE_VARIABLES):
            dtype = object if i < 2 else "float64"
            variables[name] = xr.Variable(
                ("site",), np.asarray([s[i] for s in new_sites], dtype=dtype)
            )
    coords = {"wavelength": ("wavelength", WAVELENGTHS[method])}
    if any(v.dims[-1:] == ("radius",) for v in variables.values()):
        coords["radius"] = ("radius", RADII)
    ds = xr.Dataset(variables, coords=coords)
    if not any("wavelength" in v.dims for v in ds.data_vars.values()):
        ds = ds.drop_vars("wavelength")
    for name, extra in DESCRIPTIONS.items():
        if name in ds.variables:
            ds[name].attrs.update(extra)
    ds.attrs = {
        "title": (
            f"SKYNET ESR-{'MRI' if method == 'mri' else 'sunrad'} v{info['version']} "
            f"{info['level']}"
        ),
        "product": info["product"],
        "method": method,
        "version": info["version"],
        "level": info["level"],
        "level_description": (
            "near-real time, previous month's calibration constants"
            if info["level"] == "L2A"
            else "reprocessed with the updated calibration constants"
        ),
        "source": f"International SKYNET Data Center, {TERMS_URL}",
        "license": LICENSE,
    }
    return ds


def ensure_root(repo: icechunk.Repository) -> None:
    """Give the store's root group :data:`ROOT_ATTRS`, keeping its ledger; once."""
    for attempt in range(1, multidim.COMMIT_ATTEMPTS + 1):
        with contextlib.suppress(*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
            root = zarr.open_group(repo.readonly_session("main").store, mode="r")
            if all(root.attrs.get(k) == v for k, v in ROOT_ATTRS.items()):
                return
        session = repo.writable_session("main")
        zarr.open_group(session.store, mode="a").attrs.update(ROOT_ATTRS)
        try:
            session.commit("skynet: root group", rebase_with=icechunk.ConflictDetector())
            return
        except (icechunk.ConflictError, icechunk.RebaseFailedError):
            if attempt == multidim.COMMIT_ATTEMPTS:
                raise
            time.sleep(attempt)


# ---------------------------------------------------------------------------- provider


class SkynetProvider(BaseProvider):
    """One calendar year of every SKYNET product in the bulk zips, each into its group.

    Args:
        config: The configuration; defaults to the process-wide one.
        source: A directory of ``ESR-*.zip`` (or one zip) to read instead of
            ``<data_dir>/skynet``.
        products: Groups to copy (:data:`GROUPS`); every product the zips hold if None.
    """

    name = "skynet"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(
        self,
        config=None,
        source: str | pathlib.Path | None = None,
        products: Iterable[str] | None = None,
    ):
        """A provider reading ``source`` for ``products``."""
        super().__init__(config=config)
        self.source = pathlib.Path(source) if source is not None else None
        if products is not None:
            unknown = sorted(set(products) - set(GROUPS))
            if unknown:
                raise ValueError(f"unknown SKYNET products {unknown}; known: {GROUPS}")
        self.products = tuple(products) if products is not None else None
        self._archive: Archive | None = None

    @property
    def source_dir(self) -> pathlib.Path:
        """Where the bulk zips are: ``source``, or ``<data_dir>/skynet``."""
        return self.source if self.source is not None else self.config.data_dir / "skynet"

    def archive(self) -> Archive:
        """The zips, indexed once.

        Raises:
            FileNotFoundError: No zips where :attr:`source_dir` points.
        """
        if self._archive is None:
            self._archive = Archive(self.source_dir)
        return self._archive

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """``<zip>!<member>`` of the year's files; :data:`EMPTY_SOURCE` if there are none."""
        year = naive_utc(it).year
        inputs = self.archive().inputs(year, self.products)
        return inputs or [EMPTY_SOURCE]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """List the year's files for the writer, which reads them group by group.

        Which files are new depends on the store, and a year of every product is a few
        hundred megabytes of arrays, so the files are read in :meth:`write_to_icechunk`.
        """
        entries = [e for e in input_files if e != EMPTY_SOURCE]
        ds = xr.Dataset({"input": ("input", np.array(entries, dtype=object))})
        ds.attrs["skynet_year"] = f"{naive_utc(it).year:04d}"
        return ds

    def _read_group(
        self, group: str, entries: List[str], state: GroupState
    ) -> List[Tuple[str, str, Dict[str, np.ndarray], Dict[str, object]]]:
        """Parse the group's files the store does not hold; unreadable ones are skipped."""
        method = method_of(group)
        out = []
        handles: Dict[pathlib.Path, zipfile.ZipFile] = {}
        try:
            for entry in entries:
                path, member = split_input(entry)
                found = MEMBER_RE.match(member)
                if found is None or found["file"] in state.files:
                    continue
                if path not in handles:
                    handles[path] = zipfile.ZipFile(path)
                try:
                    rows, header = read_file(handles[path].read(member), method)
                except (OSError, KeyError, ValueError) as exc:
                    logger.warning(f"{self.name}/{group}: {member} unreadable, skipped: {exc}")
                    continue
                out.append((found["site"], found["file"], rows, header))
        finally:
            for handle in handles.values():
                handle.close()
        return out

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append each group's files not yet stored, then add the year to the ledger.

        Returns:
            True if any group gained rows.
        """
        year = processed.attrs["skynet_year"]
        entries = [str(e) for e in processed["input"].values]
        if not entries:
            if multidim.ledger(repo):
                multidim.mark_written(repo, year, label=self.name)
                logger.info(f"{self.name}: no files for {year}; recorded as empty")
            return False
        by_group: Dict[str, List[str]] = {}
        for entry in entries:
            found = MEMBER_RE.match(split_input(entry)[1])
            if found is None:
                continue
            by_group.setdefault(group_name(found["product"]), []).append(entry)
        ensure_root(repo)
        written = False
        for group in sorted(by_group, key=lambda g: GROUPS.index(g) if g in GROUPS else 99):
            started = time.monotonic()
            state = GroupState(repo, group)
            files = self._read_group(group, by_group[group], state)
            if not files:
                logger.info(f"{self.name}/{group}: nothing new in {year}")
                continue
            info = parse_product(MEMBER_RE.match(split_input(by_group[group][0])[1])["product"])
            ds = group_dataset(files, state, info)
            if ds is None:
                logger.info(f"{self.name}/{group}: {len(files)} file(s) of {year} hold no rows")
                continue
            fixed = [d for d in ("wavelength", "radius") if d in ds.dims]
            multidim.append_partition(
                repo, ds, None, fixed_dims=fixed, label=f"{self.name}/{group}", group=group
            )
            written = True
            logger.info(
                f"{self.name}/{group}: {year}: {ds.sizes['observation']:,} row(s) from "
                f"{ds.sizes['file']} file(s) in {time.monotonic() - started:.0f} s"
            )
        multidim.mark_written(repo, year, label=self.name)
        return written


# ---------------------------------------------------------------------------- reading


def open_skynet(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    product: str = DEFAULT_PRODUCT,
    sites: str | Iterable[str] | None = None,
    variables: Iterable[str] | None = None,
    mask_sentinels: bool = True,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """One product's retrievals between two times, with their site and instrument.

    Only the rows of the UTC days asked for are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only sites inside ``(west, south, east, north)``, degrees.
        product: The group, one of :data:`GROUPS`.
        sites: Keep only these ``site_id`` values (``"Chiba"``).
        variables: Observation variables to read; all when None.
        mask_sentinels: Read :data:`SENTINEL` in ``ae`` and ``beta`` as NaN.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` (and ``wavelength``/``radius``), ordered by time, with
        each row's ``site_id``, ``site_name``, ``latitude``, ``longitude``,
        ``elevation``, ``instrument_type``, ``serial_number`` and ``file_name``.

    Raises:
        ValueError: ``product`` is not one of :data:`GROUPS`.
    """
    if product not in GROUPS:
        raise ValueError(f"product must be one of {GROUPS}, got {product!r}")
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    store = xr.open_zarr(session.store, group=product, consolidated=False, mask_and_scale=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = store["day_start"].values[wanted]
    count = store["day_count"].values[wanted]
    rows = np.unique(
        np.concatenate(
            [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
            or [np.array([], "int64")]
        )
    )
    names = [n for n, v in store.data_vars.items() if v.dims[:1] == ("observation",)]
    if variables is not None:
        keep = set(variables) | {"time", "site_index", "file_index"}
        names = [n for n in names if n in keep]
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    site_table = store[list(SITE_VARIABLES)].load()
    site_index = obs["site_index"].values.astype("int64")
    if sites is not None:
        ids = {sites} if isinstance(sites, str) else set(sites)
        keep &= np.isin(site_table["site_id"].values[site_index], list(ids))
    if bbox is not None:
        west, south, east, north = bbox
        lat = site_table["latitude"].values[site_index]
        lon = site_table["longitude"].values[site_index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    if mask_sentinels:
        for name in ("ae", "beta"):
            if name in obs:
                obs[name] = obs[name].where(obs[name] != SENTINEL)
    site_rows = site_table.isel(site=obs["site_index"].values.astype("int64")).rename(
        site="observation"
    )
    file_table = store[["file_name", "instrument_type", "serial_number"]].load()
    file_rows = file_table.isel(file=obs["file_index"].values.astype("int64")).rename(
        file="observation"
    )
    out = xr.merge([obs, site_rows, file_rows], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "Archive",
    "DEFAULT_PRODUCT",
    "FIRST_YEAR",
    "GROUPS",
    "LICENSE",
    "RADII",
    "SENTINEL",
    "STORE_PREFIX",
    "SkynetFormatError",
    "SkynetProvider",
    "WAVELENGTHS",
    "group_dataset",
    "group_name",
    "open_skynet",
    "parse_product",
    "read_file",
]

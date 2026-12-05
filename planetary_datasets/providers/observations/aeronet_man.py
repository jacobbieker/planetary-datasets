"""AERONET Maritime Aerosol Network (MAN) ship-borne sun photometry in one ragged store.

MAN is the ship-borne arm of AERONET: hand-held Microtops II sun photometers carried on
research vessels and ships of opportunity, about 800 cruise legs since late 2004. NASA
publishes every cruise as one tarball, regenerated whole every day::

    https://aeronet.gsfc.nasa.gov/new_web/All_MAN_Data_V3.tar.gz

(~200 MB, ~750 MB of text). It holds one text file per cruise leg, product, averaging and
quality level, ``AOD/<cruise>_<averaging>.lev<NN>`` and ``SDA/<cruise>_<averaging>.ONEILL_<NN>``,
in AERONET's version 3 layout: five header lines (level description; cruise, averaging and
whether 500 nm is interpolated; a co-authorship notice; the principal investigators), then
comma-separated rows with a date, a time and the ship's position.

Groups. Every product, averaging and quality level is its own group of
``bkr/obs/aeronet_man.icechunk`` (:data:`GROUPS`), named as in
:mod:`~planetary_datasets.providers.observations.aeronet_archive`: ``aod_level10``,
``aod_level15``, ``aod_level20`` (all points), ``aod_series_level15``,
``aod_daily_level20``, ``sda_level15`` (Spectral Deconvolution Algorithm), and so on.
Levels are never mixed: Level 1.0 is unscreened, 1.5 cloud screened, 2.0 quality assured
with final calibration. ``series`` averages each run of measurements a few minutes long,
``daily`` each day of a cruise.

Layout. In each group, like :mod:`~planetary_datasets.providers.observations.openaq`:

* ``observation``: one row per measurement, with its ``time`` (UTC), ``cruise_index``
  (row on ``cruise``), the ship's ``latitude`` and ``longitude`` at that time, every
  published column, ``last_processing_time``, and the ``aeronet_number`` and
  ``microtops_number`` of the instrument. Values are exactly as published (float32 where
  that reprints every published value, else float64; ``-999`` the fill value), named as
  :func:`~planetary_datasets.providers.observations.aeronet_archive.column_name` names
  them, with :data:`RENAMES` for the few MAN headers that would start with a digit.
* ``cruise``: one row per cruise leg, written when first seen: ``cruise_id`` (e.g.
  ``Aegaeo_11_0``: vessel, year, leg), ``vessel``, ``principal_investigators`` (the header
  line, with e-mail addresses) and ``interpolated_500nm`` (1 where the 500 nm channel is
  interpolated, so the 500 nm columns are named ``..._500nm_int``).
* ``day``: ``day_date``, ``day_start`` and ``day_count``: runs of rows of one UTC day.
  :func:`open_aeronet_man` reads only the rows of the days asked for.

Refreshes. The tarball has no history of its own, so a partition is a *refresh*: the
tarball as read on a given day, ``it``. Each refresh reads every file and appends only the
rows the group does not hold yet, identified by cruise, time and instrument
(:func:`row_keys`); new cruises, new legs of a running cruise and rows newly promoted to
Level 2.0 come in, everything else is skipped. Within a refresh rows are ordered by time,
then cruise. A row AERONET revises after it is stored (Level 1.5 can change until 2.0 is
out) keeps its first published value: Level 2.0 is the final one. Rows AERONET withdraws
stay in the store. Each group's ledger lists the refreshes written into it, and the root
group's ledger the refreshes finished, so an interrupted refresh resumes at the groups it
had not reached. A partition older than the newest finished refresh has nothing to add
and is skipped (:meth:`AeronetMANProvider.missing_timesteps`).

Terms. NASA describes the data as public domain, but MAN asks more than AERONET does:
"use of data requires offering co-authorship to Principal Investigators", and PIs are
"entitled to be notified when using their cruise data". The cruise table keeps each PI's
contact line; :data:`LICENSE` is recorded in the store's attributes.
"""

from __future__ import annotations

import contextlib
import pathlib
import re
import tarfile
import time
from typing import Dict, Iterator, List

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc
from planetary_datasets.providers.observations.aeronet_archive import (
    CONVERSIONS,
    FILL,
    contains_sorted,
    parse_table,
)

TARBALL_URL = "https://aeronet.gsfc.nasa.gov/new_web/All_MAN_Data_V3.tar.gz"
STORE_PREFIX = "bkr/obs/aeronet_man.icechunk"
#: First weekly refresh (a Sunday, as Dagster starts weeks); it reads the whole record.
FIRST_REFRESH = "2026-11-29"
#: Seconds to wait on the download; the tarball is ~200 MB.
TIMEOUT = 600
#: Separates a group's name from a variable's in :meth:`AeronetMANProvider.process`.
SEP = "."

LICENSE = (
    "Public domain (NASA AERONET Maritime Aerosol Network). MAN data use requires offering "
    "co-authorship to each cruise's principal investigators, who are also entitled to be "
    "notified of use: https://aeronet.gsfc.nasa.gov/new_web/data_usage.html and the "
    "data_usage_policy.txt shipped in the tarball. Contacts are in the cruise table."
)

#: Member names in the tarball: ``AOD/Aegaeo_11_0_all_points.lev15``,
#: ``SDA/AEROSE_daily.ONEILL_20``.
MEMBER_RE = re.compile(
    r"^(?:.*/)?(?P<family>AOD|SDA)/(?P<cruise>.+)_(?P<averaging>all_points|series|daily)"
    r"\.(?:lev|ONEILL_)(?P<level>\d\d)$"
)
#: Infix of each averaging in a group name: all points are the default.
AVERAGING = {"all_points": "", "series": "series_", "daily": "daily_"}


def group_name(family: str, averaging: str, level: str) -> str:
    """The store group of a product, averaging and level: ``aod_series_level15``."""
    return f"{family.lower()}_{AVERAGING[averaging]}level{level}"


#: Every group the tarball fills: Level 1.0 is published for all points only.
GROUPS = tuple(
    group_name(family, averaging, level)
    for family in ("AOD", "SDA")
    for averaging in AVERAGING
    for level in ("10", "15", "20")
    if not (level == "10" and averaging != "all_points")
)

#: MAN headers the archive's names would start with a digit for, renamed.
RENAMES = {
    "water_vapor": "total_column_water_vapour",
    "standard_deviation_water_vapor": "standard_deviation_total_column_water_vapour",
    "440_870nm_angstrom_exponent": "angstrom_exponent_440_870nm",
    "standard_deviation_440_870nm_angstrom_exponent": (
        "standard_deviation_angstrom_exponent_440_870nm"
    ),
}
#: ``870nm_input_aerosol_optical_depth`` -> ``input_aerosol_optical_depth_870nm``.
INPUT_AOD_RE = re.compile(r"^(stdev_)?(\d+nm(?:_int)?)_input_aerosol_optical_depth$")
#: Columns stored as integers, ``-999`` their fill value.
INTEGERS = ("number_of_observations", "aeronet_number", "microtops_number")
#: Variables that, with the cruise and time, identify a row.
KEY_COLUMNS = ("aeronet_number", "microtops_number")
#: Variables of the cruise table, and their descriptions.
CRUISE_VARIABLES = {
    "cruise_id": "MAN cruise leg (vessel, two-digit year, leg), as AERONET names it",
    "vessel": "ship, from the cruise name",
    "principal_investigators": "principal investigators and their e-mail, as published",
    "interpolated_500nm": "1 where the cruise's 500 nm channel is interpolated (*_500nm_int)",
}

ROOT_ATTRS = {
    "title": "NASA AERONET Maritime Aerosol Network (MAN), Version 3, every product",
    "source": f"NASA AERONET MAN, {TARBALL_URL}",
    "conventions": "CF-1.10",
    "layout": (
        "One group per product, averaging and quality level (aod_level10, aod_level15, "
        "aod_level20, aod_series_level15, aod_daily_level20, sda_level15, ...). In each, "
        "one row per measurement along `observation` (time, ship latitude/longitude, "
        "values, cruise_index), one row per cruise leg along `cruise`, and runs of rows of "
        "one UTC day along `day` (day_date, day_start, day_count). Open one product with "
        'xarray.open_zarr(store, group="aod_level20", consolidated=False).'
    ),
    "comment": "Values as published, -999 the fill value; the first published value is kept.",
    "license": LICENSE,
    "citation": (
        "Smirnov, A., et al. (2009), Maritime Aerosol Network as a component of AERONET, "
        "J. Geophys. Res., 114, D06204, doi:10.1029/2008JD011257; offer co-authorship to "
        "the cruise PIs."
    ),
}

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "measurement time, UTC"},
    "cruise_index": {"long_name": "row of this measurement's cruise on the cruise dimension"},
    "latitude": {"units": "degrees_north", "long_name": "ship latitude at the measurement"},
    "longitude": {"units": "degrees_east", "long_name": "ship longitude at the measurement"},
    "aeronet_number": {"long_name": "AERONET instrument number"},
    "microtops_number": {"long_name": "Microtops II serial number"},
    "number_of_observations": {"long_name": "measurements averaged into this row"},
    "day_date": {"long_name": "UTC day of this run of rows"},
    "day_start": {"long_name": "first row of this run on the observation dimension"},
    "day_count": {"long_name": "rows of this run on the observation dimension"},
}


# ---------------------------------------------------------------------------- parsing


def man_name(name: str) -> str:
    """A MAN variable's stored name: :data:`RENAMES`, and no leading digit."""
    if name in RENAMES:
        return RENAMES[name]
    found = INPUT_AOD_RE.match(name)
    if found:
        return f"{found.group(1) or ''}input_aerosol_optical_depth_{found.group(2)}"
    if name.startswith("2nd_"):
        return "second_" + name.removeprefix("2nd_")
    if name.startswith("stdev_2nd_"):
        return "stdev_second_" + name.removeprefix("stdev_2nd_")
    return name


def vessel_of(cruise_id: str) -> str:
    """``Ak_Fedorov_19_1`` -> ``Ak_Fedorov``; a name without year and leg is kept."""
    found = re.match(r"^(.+?)_\d{2}_\d+$", cruise_id)
    return found.group(1) if found else cruise_id


def parse_file(text: str) -> tuple[pd.DataFrame, dict, dict]:
    """One MAN file as its rows, the variables' attributes and the cruise's metadata.

    Args:
        text: The file, decoded.

    Returns:
        The rows (time, values, :data:`INTEGERS` as int32 with ``-999`` for missing), each
        variable's attributes, and the cruise's :data:`CRUISE_VARIABLES` plus
        ``level_description`` (the first header line).

    Raises:
        ValueError: The file has no column header, or a count is not an integer.
    """
    table = parse_table(text)
    lines = text.splitlines()
    title = lines[1].split(",") if len(lines) > 1 else [""]
    cruise_id = title[0].strip()
    rows = table.rows.rename(columns=lambda c: man_name(c))
    attrs = {man_name(k): dict(v) for k, v in table.attrs.items()}
    for name in INTEGERS:
        if name in rows:
            values = rows[name].to_numpy("float64")
            if not np.array_equal(values, np.round(values)):
                raise ValueError(f"{cruise_id}: {name} is not integral")
            rows[name] = values.astype("int32")
            attrs[name] = {**attrs.get(name, {}), "_FillValue": FILL}
    for name in ("total_column_water_vapour", "standard_deviation_total_column_water_vapour"):
        if name in attrs:
            source = attrs[name].get("units")
            attrs[name] = {
                **attrs[name],
                **CONVERSIONS["total_column_water_vapour"],
                "source_units": source,
            }
    for name, extra in DESCRIPTIONS.items():
        if name in attrs:
            attrs[name] = {**attrs[name], **extra}
    cruise = {
        "cruise_id": cruise_id,
        "vessel": vessel_of(cruise_id),
        "principal_investigators": table.principal_investigators,
        "interpolated_500nm": int("interpolated 500nm" in lines[1].lower()),
        "level_description": lines[0].strip() if lines else "",
    }
    return rows, attrs, cruise


def tarball_files(path: pathlib.Path) -> Iterator[tuple[str, str, str]]:
    """``(group, member name, text)`` of every data file in the tarball."""
    with tarfile.open(path, mode="r:gz") as archive:
        for member in archive:
            if not member.isfile():
                continue
            found = MEMBER_RE.match(member.name)
            if not found:
                continue  # data_usage_policy.{txt,pdf}
            group = group_name(found["family"], found["averaging"], found["level"])
            if group not in GROUPS:
                logger.warning(f"aeronet_man: {member.name} is not in a known group; skipped")
                continue
            handle = archive.extractfile(member)
            if handle is None:
                continue
            yield group, member.name, handle.read().decode("latin-1")


def _seen_name(name: str) -> str:
    """A cruise variable's name on ``seen``: ``cruise_id``, ``cruise_vessel``, ..."""
    return name if name == "cruise_id" else f"cruise_{name}"


def group_table(files: List[tuple[pd.DataFrame, dict, dict]], group: str) -> xr.Dataset:
    """One group's files as one table: rows on ``<group>.row``, cruises on ``<group>.seen``.

    Rows carry ``seen_index``, their row of the cruise table, and are ordered by time,
    then cruise. A column one file has and another lacks is ``-999`` there.
    """
    frames, attrs, cruises = [], {}, []
    for index, (rows, file_attrs, cruise) in enumerate(files):
        frames.append(rows.assign(seen_index=np.int32(index)))
        for name, attr in file_attrs.items():
            attrs.setdefault(name, attr)
        cruises.append(cruise)
    rows = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame({"time": []})
    for name in rows.columns:
        if rows[name].isna().any() and rows[name].dtype.kind != "M":
            # The widest any file has: one file's float64 must not go through float32.
            kind = np.result_type(*[f[name].dtype for f in frames if name in f])
            rows[name] = rows[name].fillna(FILL).astype(kind)
    rows = rows.sort_values(["time", "seen_index"], kind="stable").reset_index(drop=True)
    row, seen = f"{group}{SEP}row", f"{group}{SEP}seen"
    variables = {}
    for name in rows.columns:
        values = rows[name].to_numpy()
        if values.dtype.kind == "M":
            values = values.astype("datetime64[ns]")
        variables[f"{group}{SEP}{name}"] = xr.Variable((row,), values, attrs.get(name, {}))
    for name in CRUISE_VARIABLES:
        values = [c[name] for c in cruises]
        dtype = "uint8" if name == "interpolated_500nm" else object
        variables[f"{group}{SEP}{_seen_name(name)}"] = xr.Variable(
            (seen,), np.asarray(values, dtype=dtype)
        )
    ds = xr.Dataset(variables)
    ds.attrs[f"{group}{SEP}level_description"] = cruises[0]["level_description"] if cruises else ""
    return ds


def split_group(processed: xr.Dataset, group: str) -> xr.Dataset | None:
    """``group``'s part of :meth:`AeronetMANProvider.process`'s output, names unprefixed."""
    prefix = f"{group}{SEP}"
    names = [n for n in processed.data_vars if str(n).startswith(prefix)]
    if not names:
        return None
    part = processed[names]
    part = part.rename({n: str(n).removeprefix(prefix) for n in names})
    part = part.rename_dims({d: str(d).removeprefix(prefix) for d in part.dims})
    part.attrs = {
        "level_description": processed.attrs.get(f"{prefix}level_description", ""),
        "refresh": processed.attrs["man_refresh"],
    }
    return part


# ---------------------------------------------------------------------------- store


def row_keys(cruise_index: np.ndarray, times: np.ndarray, frame: pd.DataFrame) -> np.ndarray:
    """A 64-bit hash per row of its identity: cruise, time and instrument."""
    key = pd.DataFrame(
        {
            "cruise_index": np.asarray(cruise_index, dtype="int64"),
            "time": np.asarray(times).astype("datetime64[ns]").view("int64"),
            **{
                name: np.asarray(frame[name], dtype="int64")
                if name in frame
                else np.full(len(times), FILL, dtype="int64")
                for name in KEY_COLUMNS
            },
        }
    )
    return pd.util.hash_pandas_object(key, index=False).to_numpy("uint64")


class StoredGroup:
    """What one group holds: its cruises, the keys of its rows and its length.

    Args:
        cruises: ``cruise_id`` as stored, in order.
        keys: :func:`row_keys` of every stored row, sorted and unique.
        rows: Length along ``observation``.
    """

    def __init__(self, cruises: List[str], keys: np.ndarray, rows: int):
        """A group's state."""
        self.cruises = cruises
        self.keys = keys
        self.rows = rows

    @classmethod
    def read(cls, repo: icechunk.Repository, group: str) -> "StoredGroup":
        """The state of ``group``; empty if it has not been written."""
        session = repo.readonly_session("main")
        try:
            node = zarr.open_group(session.store, path=group, mode="r")
        except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
            return cls([], np.empty(0, "uint64"), 0)
        if "cruise_id" not in node:
            return cls([], np.empty(0, "uint64"), 0)
        names = ["time", "cruise_index", *[k for k in KEY_COLUMNS if k in node]]
        ds = xr.open_zarr(session.store, group=group, consolidated=False, mask_and_scale=False)
        stored = ds[names].load()
        keys = row_keys(
            stored["cruise_index"].values,
            stored["time"].values,
            pd.DataFrame({k: stored[k].values for k in KEY_COLUMNS if k in stored}),
        )
        keys = np.unique(keys)
        return cls([str(c) for c in node["cruise_id"][:]], keys, int(node["time"].shape[0]))

    @property
    def exists(self) -> bool:
        """Whether the group has been written."""
        return bool(self.cruises)


def to_dataset(part: xr.Dataset, stored: StoredGroup) -> xr.Dataset | None:
    """A group's rows not yet stored, in the store's layout; None if there are none.

    Args:
        part: The group's :func:`group_table`, unprefixed (:func:`split_group`).
        stored: What the group holds.

    Returns:
        Variables on ``observation`` (the new rows, in the order given), on ``cruise``
        (cruises new to the group only) and on ``day`` (a run per UTC day).
    """
    seen_ids = [str(c) for c in part["cruise_id"].values]
    known = {c: i for i, c in enumerate(stored.cruises)}
    new_ids = [c for c in dict.fromkeys(seen_ids) if c not in known]
    index = {**known, **{c: len(known) + i for i, c in enumerate(new_ids)}}
    seen_to_cruise = np.array([index[c] for c in seen_ids], dtype="int64")
    rows = part.drop_vars([n for n in part.data_vars if part[n].dims == ("seen",)])
    cruise_index = seen_to_cruise[rows["seen_index"].values.astype("int64")]
    frame = pd.DataFrame({k: rows[k].values for k in KEY_COLUMNS if k in rows})
    keys = row_keys(cruise_index, rows["time"].values, frame)
    fresh = ~contains_sorted(stored.keys, keys)
    _, first = np.unique(keys, return_index=True)
    once = np.zeros(len(keys), bool)
    once[first] = True
    keep = np.flatnonzero(fresh & once)
    if not keep.size:
        return None
    skipped = len(keys) - keep.size
    if skipped:
        logger.debug(f"aeronet_man: {skipped} row(s) already stored or repeated; skipped")
    cruise_index = cruise_index[keep]
    # Only cruises with new rows are added, numbered in order of first appearance.
    present = set(cruise_index.tolist())
    used = [c for c in new_ids if index[c] in present]
    renumber = {index[c]: len(known) + i for i, c in enumerate(used)}
    cruise_index = np.array([renumber.get(i, i) for i in cruise_index], dtype="int32")
    obs = "observation"
    variables = {"cruise_index": xr.Variable((obs,), cruise_index)}
    for name in rows.data_vars:
        if name == "seen_index":
            continue
        variable = rows[name].variable
        variables[str(name)] = xr.Variable((obs,), variable.values[keep], dict(variable.attrs))
    first_seen = {c: seen_ids.index(c) for c in used}
    for name in CRUISE_VARIABLES:
        values = part[_seen_name(name)].values
        picked = [values[first_seen[c]] for c in used]
        dtype = "uint8" if name == "interpolated_500nm" else object
        variables[name] = xr.Variable(("cruise",), np.asarray(picked, dtype=dtype))
    times = variables["time"].values
    days = times.astype("datetime64[D]")
    # Runs of one day; the rows are ordered by time, so each day is one run.
    starts = np.flatnonzero(np.concatenate(([True], days[1:] != days[:-1])))
    counts = np.diff(np.append(starts, len(days)))
    variables["day_date"] = xr.Variable(("day",), days[starts].astype("datetime64[ns]"))
    variables["day_start"] = xr.Variable(("day",), (stored.rows + starts).astype("int64"))
    variables["day_count"] = xr.Variable(("day",), counts.astype("int64"))
    ds = xr.Dataset(variables)
    for name, attrs in {
        **DESCRIPTIONS,
        **{k: {"long_name": v} for k, v in CRUISE_VARIABLES.items()},
    }.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    ds.attrs = {
        "title": "AERONET Maritime Aerosol Network (MAN)",
        "level_description": part.attrs.get("level_description", ""),
        "source": f"NASA AERONET MAN, {TARBALL_URL}",
        "license": LICENSE,
    }
    return ds


def ensure_root(repo: icechunk.Repository) -> None:
    """Give the store's root group :data:`ROOT_ATTRS`, once, before any group is written."""
    for attempt in range(1, multidim.COMMIT_ATTEMPTS + 1):
        with contextlib.suppress(*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
            root = zarr.open_group(repo.readonly_session("main").store, mode="r")
            if all(root.attrs.get(k) == v for k, v in ROOT_ATTRS.items()):
                return
        session = repo.writable_session("main")
        zarr.open_group(session.store, mode="a").attrs.update(ROOT_ATTRS)
        try:
            session.commit("aeronet_man: root group", rebase_with=icechunk.ConflictDetector())
            return
        except (icechunk.ConflictError, icechunk.RebaseFailedError):
            if attempt == multidim.COMMIT_ATTEMPTS:
                raise
            time.sleep(attempt)


# ---------------------------------------------------------------------------- provider


class AeronetMANProvider(BaseProvider):
    """One refresh of every MAN product from the daily tarball into its groups.

    A partition is the day the tarball is read; see the module docstring for how a
    refresh appends only the rows a group lacks.

    Args:
        config: The configuration; defaults to the process-wide one.
        source: A local copy of the tarball to read instead of downloading it.
    """

    name = "aeronet_man"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names given here.
    names_in_writer = True

    def __init__(self, config=None, source: str | pathlib.Path | None = None):
        """A provider reading ``source``, or :data:`TARBALL_URL`."""
        super().__init__(config=config)
        self.source = pathlib.Path(source) if source is not None else None

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Refreshes not finished and newer than the newest finished one."""
        done = multidim.ledger(self.get_icechunk_repo())
        newest = max(done) if done else ""
        out = []
        for it in desired:
            day = f"{naive_utc(it):%Y-%m-%d}"
            if day not in done and day > newest:
                out.append(it)
        return out

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The tarball, downloaded into ``temp_dir``; nothing for a day still to come."""
        day = naive_utc(it).normalize()
        if day > naive_utc(pd.Timestamp.now(tz="UTC")):
            return []
        if self.source is not None:
            return [str(self.source)]
        dest = pathlib.Path(temp_dir or self.config.scratch_dir) / "All_MAN_Data_V3.tar.gz"
        if (
            download_one(
                TARBALL_URL, dest, retries=5, backoff=10.0, timeout=TIMEOUT, overwrite=True
            )
            is None
        ):
            raise RuntimeError(f"{self.name}: could not download {TARBALL_URL}")
        return [str(dest)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Every file of the tarball, one :func:`group_table` per group, in one dataset.

        A group's variables are named ``<group>.<variable>`` on ``<group>.row`` and
        ``<group>.seen``; :meth:`write_to_icechunk` splits them again. A file that cannot
        be parsed is skipped with a warning.
        """
        started = time.monotonic()
        files: Dict[str, list] = {}
        for group, member, text in tarball_files(pathlib.Path(input_files[0])):
            try:
                files.setdefault(group, []).append(parse_file(text))
            except ValueError as exc:
                logger.warning(f"{self.name}: {member} skipped: {exc}")
        if not files:
            raise RuntimeError(f"{self.name}: no MAN data files in {input_files[0]}")
        parts = [group_table(files[g], g) for g in GROUPS if g in files]
        ds = xr.merge(parts, combine_attrs="no_conflicts")
        ds.attrs["man_refresh"] = f"{naive_utc(it):%Y-%m-%d}"
        rows = sum(ds.sizes[f"{g}{SEP}row"] for g in files)
        logger.info(
            f"{self.name}: {rows:,} row(s) in {sum(len(v) for v in files.values())} file(s) "
            f"read in {time.monotonic() - started:.0f} s"
        )
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append each group's new rows, then record the refresh in the root ledger.

        Returns:
            True if any group gained rows.
        """
        refresh = processed.attrs["man_refresh"]
        ensure_root(repo)
        wrote = False
        for group in GROUPS:
            part = split_group(processed, group)
            if part is None:
                continue
            if refresh in multidim.ledger(repo, group):
                continue
            stored = StoredGroup.read(repo, group)
            ds = to_dataset(part, stored)
            if ds is None:
                if stored.exists:
                    multidim.mark_written(repo, refresh, label=f"{self.name}/{group}", group=group)
                logger.info(f"{self.name}/{group}: nothing new in {refresh}")
                continue
            multidim.append_partition(repo, ds, refresh, label=f"{self.name}/{group}", group=group)
            wrote = True
            logger.info(
                f"{self.name}/{group}: {ds.sizes['observation']:,} new row(s), "
                f"{ds.sizes['cruise']} new cruise(s)"
            )
        multidim.mark_written(repo, refresh, label=self.name)
        return wrote


# ---------------------------------------------------------------------------- reading


def open_aeronet_man(
    start,
    end,
    product: str = "aod_level20",
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """One product's measurements between two times, with their cruise, as one table.

    Only the runs of rows of the days asked for are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        product: The group, one of :data:`GROUPS`.
        bbox: Keep only measurements taken inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with every stored variable and the cruise's
        ``cruise_id``, ``vessel`` and ``principal_investigators``, ordered by time.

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
    store = xr.open_zarr(session.store, group=product, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = store["day_start"].values[wanted]
    count = store["day_count"].values[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    rows = np.unique(rows)
    obs = store[[n for n in store.data_vars if store[n].dims == ("observation",)]]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = obs["latitude"].values, obs["longitude"].values
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    cruises = store[["cruise_id", "vessel", "principal_investigators"]].load()
    attrs = cruises.isel(cruise=obs["cruise_index"].values.astype("int64")).rename(
        cruise="observation"
    )
    out = xr.merge([obs.drop_vars("cruise_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "AeronetMANProvider",
    "FIRST_REFRESH",
    "GROUPS",
    "LICENSE",
    "STORE_PREFIX",
    "TARBALL_URL",
    "group_name",
    "man_name",
    "open_aeronet_man",
    "parse_file",
    "to_dataset",
]

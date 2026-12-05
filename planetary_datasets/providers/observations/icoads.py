"""ICOADS R3 marine surface reports, 1677 to the present, one month per partition.

The International Comprehensive Ocean-Atmosphere Data Set (ICOADS, release 3) is the
archive of surface marine reports: ships, moored and drifting buoys, coastal stations
and more, from 1662 on. NCEI publishes it as one NetCDF file per month in
https://www.ncei.noaa.gov/data/international-comprehensive-ocean-atmosphere/v3/archive/nrt/monthly/:

* ``ICOADS_R3.0.0_dYYYYMM_c20230502.nc`` for 1662-10 to 2014-12 (the R3.0 archive), and
* ``icoads-nrt_r3.0.<n>_final_dYYYYMM_cYYYYMMDD.nc`` from 2015-01 on (the near-real-time
  R3.0.2 / R3.0.3 extension), each published about ten days after its month.

The NetCDF product is read rather than the IMMA1 ASCII: it carries every IMMA1 core
field and the ICOADS, IMMT, model-QC, error and unique-id attachment fields as one
variable each, already decoded, so the whole record is kept without an IMMA parser. The
variables differ between eras (R3.0 has the ``QI*`` reanalysis-QC fields, the extension
has ``SIM``, ``AWSI`` and others); a variable absent from a month reads as its fill.

Layout. A flat store, ``bkr/obs/icoads.icechunk``:

* ``observation``: one row per report, every variable of the source file under its
  IMMA name (``SLP``, ``AT``, ``SST``, ``W``, ``D``, ``ID``, ``UID``, ``DCK``, ``SID``,
  ``PT``, ``DUPS``, the ``QI*`` and ``*NC`` flags, ...), raw values with the source's
  ``_FillValue``, units and flag attributes. ``time`` is decoded to UTC; where the
  day or hour is missing ICOADS computes it with day 0 / hour 0, so ``date`` (kept as
  the integer ``YYYYMMDD``, day 99 meaning missing) and ``HR`` (fill -9999) say what
  was actually reported. ``lon`` is 0-360 as published. Rows are ordered by time within
  a month. Times are nanoseconds, which cannot go before 1677-09-21, so the 14 files of
  1662-10 to 1677-09 (a few hundred reports) are left out: the store starts at
  :data:`FIRST_MONTH`.
* ``day``: one row per day written: ``day_date``, ``day_start``, ``day_count`` and
  ``day_month`` (its row on ``month``).
* ``month``: one row per source file written: ``month_date``, ``month_file``,
  ``month_start`` and ``month_count``.

Updates. NCEI occasionally replaces a month with a new creation date (2024-09 was
reissued four days after its first release). The ledger lists source *file names*,
so a replaced month is missing again and is appended as a new ``month`` row; readers
(:func:`open_icoads`) use only the newest file of each month, so the superseded rows
remain but are never returned.

The ICOADS NetCDF files state: "These data may be redistributed and used without
restriction." Cite ICOADS R3.0 (Freeman et al. 2017) and the NOAA NCEI distribution.
"""

from __future__ import annotations

import pathlib
import re
import time
from typing import Dict, Iterable, List

import icechunk
import netCDF4
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger
from xarray.backends.zarr import FillValueCoder

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = (
    "https://www.ncei.noaa.gov/data/international-comprehensive-ocean-atmosphere/"
    "v3/archive/nrt/monthly/"
)
STORE_PREFIX = "bkr/obs/icoads.icechunk"
#: The store keeps times as datetime64[ns], which start at 1677-09-21: the 14 monthly files
#: before this (1662-10 to 1663-05 and 1677-04 to 1677-09) are not ingested.
FIRST_MONTH = "1677-10-01"
#: Days after a month ends before its file is expected. The near-real-time files appear
#: 8-12 days on, and a reissue has followed within days; 20 leaves room for both.
SETTLE_DAYS = 20
LISTING_TTL = 3600
FILE_RE = re.compile(
    r"(?:ICOADS_R3\.0\.0_d(\d{6})_c(\d{8})\.nc|icoads-nrt_r3\.0\.\d+_final_d(\d{6})_c(\d{8})\.nc)"
)
#: ICOADS times count in days from 1662-10-15 12:00, this many seconds before 1970.
EPOCH_OFFSET_S = int(
    (np.datetime64("1970-01-01T00:00:00", "s") - np.datetime64("1662-10-15T12:00:00", "s")).astype(
        "int64"
    )
)

DERIVED = {
    "time": {"long_name": "report time, UTC; a missing day or hour counts as 0 (see date, HR)"},
    "date": {"long_name": "reported date as YYYYMMDD; day 99 means the day is missing"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
    "day_month": {"long_name": "row on the month dimension of the file these rows came from"},
    "month_date": {"long_name": "first day of the month of this source file"},
    "month_file": {"long_name": "source file name; the newest file of a month supersedes"},
    "month_start": {"long_name": "first row of this file on the observation dimension"},
    "month_count": {"long_name": "rows of this file on the observation dimension"},
}

STORE_ATTRS = {
    "title": "ICOADS R3 marine surface reports",
    "source": BASE_URL,
    "references": "https://icoads.noaa.gov/r3.html; Freeman et al. (2017), doi:10.1002/joc.4775",
    "license": "These data may be redistributed and used without restriction (NOAA NCEI).",
}


def parse_listing(html: str) -> Dict[str, str]:
    """``{"YYYY-MM": file name}`` from a directory listing, the newest file per month."""
    months: Dict[str, tuple[str, str]] = {}
    for match in FILE_RE.finditer(html):
        ym = match.group(1) or match.group(3)
        created = match.group(2) or match.group(4)
        key = f"{ym[:4]}-{ym[4:]}"
        if key not in months or created > months[key][0]:
            months[key] = (created, match.group(0))
    return {k: v[1] for k, v in sorted(months.items())}


def settled(month: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether the file for ``month`` should be final by ``now``."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    end = naive_utc(month).to_period("M").end_time.normalize() + pd.Timedelta(1, "D")
    return now >= end + pd.Timedelta(SETTLE_DAYS, "D")


def _strings(values: np.ndarray) -> np.ndarray:
    """A NetCDF char array ``(n, len)`` as ``n`` stripped strings."""
    if values.ndim == 1:
        values = values[:, None]
    width = values.shape[1]
    joined = np.ascontiguousarray(values).view(f"S{width}").ravel()
    return np.char.strip(np.char.decode(joined, "latin-1")).astype(object)


def _attrs(var) -> dict:
    """A NetCDF variable's attributes, numpy values made plain."""
    out = {}
    for name in var.ncattrs():
        value = var.getncattr(name)
        if isinstance(value, np.ndarray):
            value = value.tolist()
        elif isinstance(value, np.generic):
            value = value.item()
        out[name] = value
    return out


def read_month(path: str | pathlib.Path) -> xr.Dataset:
    """One ICOADS monthly NetCDF as a table on ``row``, ordered by time.

    Every variable on ``obs`` is kept with its raw values and attributes; char arrays
    become strings, ``date`` becomes the integer YYYYMMDD and ``time`` is decoded.
    """
    with netCDF4.Dataset(path) as nc:
        nc.set_auto_maskandscale(False)
        data = {}
        for name, var in nc.variables.items():
            if not var.dimensions or var.dimensions[0] != "obs":
                continue
            values = var[:]
            attrs = _attrs(var)
            if name == "time":
                seconds = np.round(np.asarray(values, "float64") * 86400.0)
                good = np.isfinite(seconds)
                stamps = np.full(seconds.shape, np.datetime64("NaT", "ns"))
                since_1970 = seconds[good].astype("int64") - EPOCH_OFFSET_S
                stamps[good] = (since_1970 * 10**9).astype("datetime64[ns]")
                data["time"] = ("row", stamps, DERIVED["time"])
            elif name == "date":
                text = _strings(values)
                ints = pd.to_numeric(pd.Series(text), errors="coerce").fillna(-1)
                data["date"] = ("row", ints.to_numpy("int32"), DERIVED["date"])
            elif values.dtype.kind == "S":
                attrs = {k: v for k, v in attrs.items() if k not in ("valid_min", "valid_max")}
                data[name] = ("row", _strings(values), attrs)
            else:
                data[name] = ("row", np.asarray(values), attrs)
    ds = xr.Dataset(data)
    order = np.argsort(ds["time"].values, kind="stable")
    return ds.isel(row=order)


def to_dataset(
    table: xr.Dataset, file_name: str, month: pd.Timestamp, start: int, month_row: int
) -> xr.Dataset:
    """A month's table in the store's layout.

    Args:
        table: From :func:`read_month`.
        file_name: The source file.
        month: First day of the month.
        start: The store's length on ``observation``.
        month_row: The store's length on ``month``, the row this file will take.

    Returns:
        Variables on ``observation``, ``day`` and ``month``.
    """
    ds = table.rename(row="observation")
    times = ds["time"].values
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    known = ~np.isnat(days)
    day_dates, first, counts = np.unique(days[known], return_index=True, return_counts=True)
    first = np.flatnonzero(known)[first] if known.any() else first
    extra = xr.Dataset(
        {
            "day_date": ("day", day_dates),
            "day_start": ("day", (start + first).astype("int64")),
            "day_count": ("day", counts.astype("int64")),
            "day_month": ("day", np.full(day_dates.size, month_row, dtype="int64")),
            "month_date": ("month", np.array([np.datetime64(month, "ns")])),
            "month_file": ("month", np.array([file_name], dtype=object)),
            "month_start": ("month", np.array([start], dtype="int64")),
            "month_count": ("month", np.array([ds.sizes["observation"]], dtype="int64")),
        }
    )
    for name in extra.variables:
        extra[name].attrs.update(DERIVED[name])
    out = xr.merge([ds, extra], combine_attrs="override")
    out.attrs = dict(STORE_ATTRS)
    return out


def _stored(repo: icechunk.Repository) -> tuple[int, int, Dict[str, tuple[np.dtype, object]]]:
    """The store's lengths on ``observation`` and ``month``, and its observation arrays.

    The arrays map to their dtype and declared fill value. Zeros and nothing if the store
    is not created yet.
    """
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return 0, 0, {}
    if "time" not in group or "month_file" not in group:
        return 0, 0, {}
    arrays = {
        name: (array.dtype, array.attrs.get("_FillValue"))
        for name, array in group.arrays()
        if tuple(array.metadata.dimension_names or ())[:1] == ("observation",)
    }
    return int(group["time"].shape[0]), int(group["month_file"].shape[0]), arrays


def fill_absent(ds: xr.Dataset, arrays: Dict[str, tuple[np.dtype, object]]) -> xr.Dataset:
    """``ds`` with every stored observation variable it lacks, filled with its fill value.

    Variables come and go between eras of ICOADS. A stored integer array extended
    without values reads as its zarr fill (0), not the ``_FillValue`` the source declares,
    so absent variables are written out explicitly.
    """
    n = ds.sizes["observation"]
    extra = {}
    for name, (dtype, fill) in arrays.items():
        if name in ds.variables:
            continue
        if dtype.kind in "OUST":
            extra[name] = ("observation", np.full(n, "", dtype=object))
        elif dtype.kind == "f" or fill is None:
            # NaN reads as missing whatever the declared fill.
            extra[name] = ("observation", np.full(n, np.nan if dtype.kind == "f" else 0, dtype))
        else:
            if isinstance(fill, str):
                fill = FillValueCoder.decode(fill, dtype)
            extra[name] = ("observation", np.full(n, fill, dtype=dtype))
    return ds.assign(extra) if extra else ds


class ICOADSProvider(BaseProvider):
    """One month of ICOADS R3 reports into ``bkr/obs/icoads.icechunk``."""

    name = "icoads"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    names_in_writer = True

    def __init__(self, config=None):
        """A provider listing :data:`BASE_URL` at most once per :data:`LISTING_TTL`."""
        super().__init__(config=config)
        self._listing: tuple[float, Dict[str, str]] | None = None

    def listing(self) -> Dict[str, str]:
        """The newest source file of each month."""
        if self._listing is None or time.monotonic() - self._listing[0] > LISTING_TTL:
            raw = read_bytes(BASE_URL, retries=5, backoff=5.0)
            if raw is None:
                raise FileNotFoundError(f"icoads: could not list {BASE_URL}")
            self._listing = (time.monotonic(), parse_listing(raw.decode("utf-8", "replace")))
        return self._listing[1]

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months whose newest file is not in the ledger (or whose file is not out yet)."""
        done = multidim.ledger(self.get_icechunk_repo())
        files = self.listing()
        return [
            it
            for it in desired
            if files.get(f"{naive_utc(it):%Y-%m}", f"pending:{naive_utc(it):%Y-%m}") not in done
        ]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The month's newest file, downloaded; empty if it is not due or ICOADS has none.

        Raises:
            FileNotFoundError: The month is due but its file is not published.
        """
        if naive_utc(it) < pd.Timestamp(FIRST_MONTH):
            logger.warning(f"{self.name}: {it} is before {FIRST_MONTH}; ns times cannot hold it")
            return []
        month = naive_utc(it).to_period("M").to_timestamp()
        key = f"{month:%Y-%m}"
        name = self.listing().get(key)
        if name is None:
            if not settled(month):
                logger.debug(f"{self.name}: {key} is not due yet")
                return []
            if month < pd.Timestamp("2015-01-01"):
                # The R3.0 archive has gaps in its earliest centuries (no reports at all).
                logger.info(f"{self.name}: ICOADS has no file for {key}")
                return []
            raise FileNotFoundError(f"{self.name}: no file for {key} at {BASE_URL}")
        dest = pathlib.Path(temp_dir or self.config.data_dir / "icoads") / name
        path = download_one(BASE_URL + name, dest, retries=5, backoff=10.0)
        if path is None:
            raise OSError(f"{self.name}: could not download {BASE_URL + name}")
        return [str(path)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The month's reports on ``row``, ordered by time."""
        path = pathlib.Path(input_files[0])
        started = time.monotonic()
        table = read_month(path)
        table.attrs["icoads_file"] = path.name
        table.attrs["icoads_month"] = f"{naive_utc(it):%Y-%m}"
        logger.info(
            f"{self.name}: {table.sizes['row']} report(s), {len(table.data_vars)} variable(s) "
            f"from {path.name} in {time.monotonic() - started:.0f} s"
        )
        return table

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the month's rows, day index and month row; the ledger gets the file name.

        One writer at a time: the Dagster asset holds the ``icoads`` concurrency key.
        """
        file_name = processed.attrs.pop("icoads_file")
        month = pd.Timestamp(processed.attrs.pop("icoads_month") + "-01")
        start, month_row, arrays = _stored(repo)
        ds = fill_absent(to_dataset(processed, file_name, month, start, month_row), arrays)
        return multidim.append_partition(repo, ds, file_name, label=self.name)


def open_icoads(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    variables: Iterable[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Reports between two times, optionally inside a box.

    Only days of each month's newest file are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only reports inside ``(west, south, east, north)``, degrees; west and
            east may be given in -180..180 or 0..360.
        variables: Variables to return besides ``time``, ``lat`` and ``lon``; defaults
            to all.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation``, ordered by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    month_dates = store["month_date"].values
    # The newest row of each month wins.
    newest = pd.Series(np.arange(month_dates.size)).groupby(month_dates).max().to_numpy()
    t0 = np.datetime64(naive_utc(pd.Timestamp(start)), "ns")
    t1 = np.datetime64(naive_utc(pd.Timestamp(end)), "ns")
    days = store["day_date"].values
    wanted = (
        (days >= t0.astype("datetime64[D]").astype("datetime64[ns]"))
        & (days < t1)
        & np.isin(store["day_month"].values, newest)
    )
    first = store["day_start"].values[wanted].astype("int64")
    count = store["day_count"].values[wanted].astype("int64")
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    obs_vars = [n for n in store.variables if store[n].dims == ("observation",)]
    names = ["time", "lat", "lon", *(obs_vars if variables is None else variables)]
    names = list(dict.fromkeys(n for n in names if n in store.variables))
    obs = store[names].isel(observation=rows).load()
    times = obs["time"].values
    keep = (times >= t0) & (times < t1)
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = obs["lat"].values, obs["lon"].values % 360
        west, east = west % 360, east % 360
        inside_lon = (
            (lon >= west) & (lon <= east) if west <= east else (lon >= west) | (lon <= east)
        )
        keep &= (lat >= south) & (lat <= north) & inside_lon
    obs = obs.isel(observation=np.flatnonzero(keep))
    return obs.isel(observation=np.argsort(obs["time"].values, kind="stable"))


__all__ = [
    "FIRST_MONTH",
    "ICOADSProvider",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "open_icoads",
    "parse_listing",
    "read_month",
    "settled",
    "to_dataset",
]

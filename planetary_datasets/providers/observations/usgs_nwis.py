"""USGS National Water Information System (NWIS) streamflow and stage.

The US Geological Survey measures discharge and gage height at ~11,000 stream gauges
across the US and its territories. Two stores, one row per gauge, parameter set and time
along a ragged ``observation`` dimension (the layout of
:mod:`~planetary_datasets.providers.observations.coops`):

``bkr/obs/usgs_nwis_iv.icechunk`` (:class:`USGSInstantaneousProvider`)
    Instantaneous values, the gauges' own 5 to 60 minute readings, a calendar month
    (UTC) per partition from 2007 on.

``bkr/obs/usgs_nwis_dv.icechunk`` (:class:`USGSDailyProvider`)
    Daily mean values, a calendar year per partition from 1900 on. The day is the
    gauge's local calendar day, stored as that date at 00:00.

Both come from the NWIS Water Services (:data:`SERVICE`) in RDB format, a state at a
time, for parameters 00060 (discharge, ft3 s-1) and 00065 (gage height, ft). Values are
kept as published, in those units; the sites' position, name, type, drainage area and
HUC are on the ``station`` dimension, written when a gauge is first seen. When a gauge
runs several sensors for one parameter, the first listed is kept.

Each value has a qualifier byte, :data:`QUALIFIER_BITS`: approved (A), provisional (P),
estimated (e), revised (R), below (<) or above (>) the measurable range, or any other
code. Provisional data are revised by USGS afterwards and are not rewritten here; values
the service prints as text (``Ice``, ``Eqp``, ...) have no number and are dropped.

A month is some 35 million rows, so gauges are held as integer codes into one sorted
table of ids from the download to the store.

The RDB output answers 503 to some windows: seen for Mountain and Pacific gauges over the
hour the clocks go forward in March. A refused instantaneous window is asked for again in
halves, and a piece of :data:`SMALLEST_WINDOW` or less that is still refused is read from
the JSON output. A partition with a state that did not answer is not written.

Only a 404 means "no data". A request turned down any other way (USGS answers 403 to an
address that asks too much) is no answer.

The answers of a partition are kept under ``<data_dir>/<provider name>/<partition>`` until
it is committed, so a retry asks only for what is missing.

Only whole, ended periods are taken. The legacy Water Services are being replaced by the
OGC API at https://api.waterdata.usgs.gov; the RDB endpoint is the one used here.

Licence: USGS Water Data are US Government works in the public domain, with the USGS
provisional-data statement attached to unapproved values; see
https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits and
https://waterdata.usgs.gov/provisional-data-statement/.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Tuple

import icechunk
import numpy as np
import pandas as pd
from pandas.api.types import union_categoricals
import requests
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS, StoreReadError, holds_data
from planetary_datasets.providers.observations._points import naive_utc

SERVICE = "https://nwis.waterservices.usgs.gov/nwis"
#: Parameter codes kept, and the variables they are stored as.
PARAMETERS = {"00060": "discharge", "00065": "gage_height"}
UNITS = {"discharge": "ft3 s-1", "gage_height": "ft"}
#: Daily mean statistic code.
MEAN_STAT = "00003"
#: Every state and territory the services accept (``as``, American Samoa, is answered 400).
STATES = (
    "al ak az ar ca co ct de dc fl ga hi id il in ia ks ky la me md ma mi mn ms mo mt ne "
    "nv nh nj nm ny nc nd oh ok or pa ri sc sd tn tx ut vt va wa wv wi wy pr vi gu mp"
).split()
#: Concurrent requests: USGS asks automated users to be gentle.
WORKERS = 2
#: Padding of an instantaneous-values window, see :func:`data_url`.
IV_PAD = pd.Timedelta(3, "h")
#: A refused window this long or shorter is read as JSON instead of being halved again.
SMALLEST_WINDOW = pd.Timedelta(6, "h")
FIRST_IV_MONTH = "2007-10-01"
FIRST_DV_YEAR = "1900-01-01"

#: Bits of a qualifier byte, by the qualifier code.
QUALIFIER_BITS = {"A": 1, "P": 2, "e": 4, "R": 8, "<": 16, ">": 32}
OTHER_BIT = 64

#: Offsets from UTC of the time-zone codes the RDB output prints, in hours.
TZ_HOURS = {
    "UTC": 0, "GMT": 0, "EST": -5, "EDT": -4, "CST": -6, "CDT": -5, "MST": -7, "MDT": -6,
    "PST": -8, "PDT": -7, "AKST": -9, "AKDT": -8, "HST": -10, "HDT": -9, "AST": -4,
    "ADT": -3, "SST": -11, "ChST": 10, "CHST": 10, "GST": 10,
}  # fmt: skip

SITE_COLUMNS = {
    "site_no": "station_id",
    "station_nm": "station_name",
    "site_tp_cd": "site_type",
    "dec_lat_va": "latitude",
    "dec_long_va": "longitude",
    "alt_va": "altitude_ft",
    "drain_area_va": "drainage_area_mi2",
    "huc_cd": "huc",
    "state_cd": "state_fips",
}
_SITE_FLOATS = ("latitude", "longitude", "altitude_ft", "drainage_area_mi2")
_SITE_STRINGS = ("station_id", "station_name", "site_type", "huc", "state_fips")

DESCRIPTIONS = {
    "time": {"long_name": "observation time, UTC (daily: local calendar day at 00:00)"},
    "station_index": {"long_name": "row of this value's gauge on the station dimension"},
    "discharge": {"units": "ft3 s-1", "long_name": "discharge (parameter 00060)"},
    "gage_height": {"units": "ft", "long_name": "gage height (parameter 00065)"},
    **{
        f"{v}_qualifier": {
            "long_name": f"USGS qualifiers of {v}",
            "flag_masks": "1 2 4 8 16 32 64",
            "flag_meanings": "approved provisional estimated revised below_range above_range other",
        }
        for v in PARAMETERS.values()
    },
    "station_id": {"long_name": "USGS site number"},
    "station_name": {"long_name": "USGS site name"},
    "site_type": {"long_name": "USGS site type code, e.g. ST stream, LK lake"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "altitude_ft": {"units": "ft", "long_name": "land-surface altitude, datum as in USGS"},
    "drainage_area_mi2": {"units": "mi2", "long_name": "drainage area"},
    "huc": {"long_name": "hydrologic unit code"},
    "state_fips": {"long_name": "FIPS code of the state or territory"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

LICENSE = (
    "Public domain (US Government work); provisional data are subject to revision, "
    "https://waterdata.usgs.gov/provisional-data-statement/"
)
ATTRIBUTION = (
    "U.S. Geological Survey, National Water Information System, https://waterdata.usgs.gov"
)


def _status(url: str) -> int:
    """The HTTP status ``url`` is answered with, without reading the body."""
    with requests.get(url, stream=True, timeout=120.0) as response:
        return response.status_code


def qualifier_bits(codes: pd.Series) -> np.ndarray:
    """Qualifier strings (``"A"``, ``"A:e"``, ``"P:R"``, blank) as :data:`QUALIFIER_BITS`."""
    out = np.zeros(len(codes), dtype="uint8")
    for text in pd.unique(codes.fillna("").astype(str)):
        if not text.strip():
            continue
        bits = 0
        for part in text.strip().split(":"):
            bits |= QUALIFIER_BITS.get(part.strip(), OTHER_BIT)
        out[(codes == text).to_numpy()] = bits
    return out


def split_blocks(raw: bytes) -> List[Tuple[List[str], List[str]]]:
    """An RDB answer as ``(header columns, data lines)`` per block, comments dropped.

    NWIS prints one block per site, each with its own header (its time-series ids are in
    the column names), then a line of column formats, then the rows.
    """
    blocks: List[Tuple[List[str], List[str]]] = []
    header = None
    rows: List[str] = []
    skip_formats = False
    for line in raw.decode("utf-8", "replace").splitlines():
        if not line or line.startswith("#"):
            continue
        if line.startswith("agency_cd\t"):
            if header is not None:
                blocks.append((header, rows))
            header, rows, skip_formats = line.split("\t"), [], True
        elif skip_formats:
            skip_formats = False
        elif header is not None:
            rows.append(line)
    if header is not None:
        blocks.append((header, rows))
    return blocks


def _tz_hours(tz: pd.Series) -> np.ndarray:
    unknown = sorted(set(tz.dropna().unique()) - set(TZ_HOURS))
    if unknown:
        raise ValueError(f"usgs_nwis: unknown time-zone code(s) {unknown}")
    return tz.map(TZ_HOURS).to_numpy("float64")


def parse_values(raw: bytes | None, daily: bool) -> pd.DataFrame:
    """The rows of an IV or DV answer: ``station_id``, ``time`` and each parameter.

    Columns are ``discharge``, ``gage_height`` and their ``_qualifier`` bytes. Rows
    without a number for either parameter are dropped, the first column of a parameter
    is kept when a site has several, and duplicate site and time keep the first.
    """
    columns = ["station_id", "time"]
    for name in PARAMETERS.values():
        columns += [name, f"{name}_qualifier"]
    frames = []
    for header, lines in split_blocks(raw or b""):
        if not lines:
            continue
        table = pd.read_csv(
            io.StringIO("\n".join(lines)),
            sep="\t",
            header=None,
            names=header,
            dtype=str,
            keep_default_na=False,
            usecols=range(len(header)),
        )
        stamp = "datetime"
        if stamp not in table or (not daily and "tz_cd" not in table):
            logger.warning(f"usgs_nwis: skipping a block without {stamp}/tz_cd: {header[:5]}")
            continue
        if daily:
            times = pd.to_datetime(table[stamp], format="%Y-%m-%d", errors="coerce")
        else:
            local = pd.to_datetime(table[stamp], format="%Y-%m-%d %H:%M", errors="coerce")
            times = local - pd.to_timedelta(_tz_hours(table["tz_cd"]), unit="h")
        out = pd.DataFrame({"station_id": table["site_no"].astype("category"), "time": times})
        for code, name in PARAMETERS.items():
            suffix = f"_{code}_{MEAN_STAT}" if daily else f"_{code}"
            value_cols = [c for c in header if c.endswith(suffix) and c.split("_")[0].isdigit()]
            if value_cols:
                col = value_cols[0]
                out[name] = pd.to_numeric(table[col], errors="coerce")
                out[f"{name}_qualifier"] = qualifier_bits(table[f"{col}_cd"])
            else:
                out[name] = np.nan
                out[f"{name}_qualifier"] = np.zeros(len(out), dtype="uint8")
        frames.append(out)
    if not frames:
        return _empty_rows()
    rows = _concat(frames)
    values = rows[list(PARAMETERS.values())].to_numpy("float64")
    rows = rows[np.isfinite(values).any(axis=1) & rows["time"].notna().to_numpy()]
    return rows.drop_duplicates(["station_id", "time"], keep="first").reset_index(drop=True)[
        columns
    ]


def _concat(frames: List[pd.DataFrame]) -> pd.DataFrame:
    """Stack frames keeping ``station_id`` categorical, so its strings are stored once."""
    ids = union_categoricals([f["station_id"].astype("category") for f in frames])
    ids = ids.reorder_categories(sorted(ids.categories))
    rows = pd.concat([f.drop(columns="station_id") for f in frames], ignore_index=True)
    rows.insert(0, "station_id", pd.Series(ids))
    return rows


def _empty_rows() -> pd.DataFrame:
    data = {"station_id": pd.Series(dtype=object), "time": pd.Series(dtype="datetime64[ns]")}
    for name in PARAMETERS.values():
        data[name] = pd.Series(dtype="float64")
        data[f"{name}_qualifier"] = pd.Series(dtype="uint8")
    return pd.DataFrame(data)


def parse_sites(raw: bytes | None) -> pd.DataFrame:
    """The site service's expanded RDB answer as the station table."""
    columns = list(SITE_COLUMNS.values())
    blocks = split_blocks(raw or b"")
    if not blocks:
        return pd.DataFrame({c: pd.Series(dtype=object) for c in columns})
    header, lines = blocks[0]
    table = pd.read_csv(
        io.StringIO("\n".join(lines)),
        sep="\t",
        header=None,
        names=header,
        dtype=str,
        keep_default_na=False,
        usecols=range(len(header)),
    )
    out = table[list(SITE_COLUMNS)].rename(columns=SITE_COLUMNS)
    for c in _SITE_FLOATS:
        out[c] = pd.to_numeric(out[c], errors="coerce")
    return out.drop_duplicates("station_id").reset_index(drop=True)[columns]


def data_url(state: str, daily: bool, start: pd.Timestamp, end: pd.Timestamp) -> str:
    """The request for ``state``'s values from ``start`` up to (not including) ``end``."""
    codes = ",".join(PARAMETERS)
    if daily:
        last = end - pd.Timedelta(1, "D")
        return (
            f"{SERVICE}/dv/?format=rdb&stateCd={state}&parameterCd={codes}"
            f"&statCd={MEAN_STAT}&startDT={start:%Y-%m-%d}&endDT={last:%Y-%m-%d}"
        )
    # The service answers a UTC window an hour early while a site is on daylight time
    # (checked against its JSON output), so the window is padded and the rows clipped.
    return _iv_url(state, start - IV_PAD, end + IV_PAD - pd.Timedelta(1, "min"))


def _iv_url(state: str, first: pd.Timestamp, last: pd.Timestamp, kind: str = "rdb") -> str:
    """The instantaneous-values request from ``first`` to ``last`` (UTC, inclusive)."""
    return (
        f"{SERVICE}/iv/?format={kind}&stateCd={state}&parameterCd={','.join(PARAMETERS)}"
        f"&startDT={first:%Y-%m-%dT%H:%M}Z&endDT={last:%Y-%m-%dT%H:%M}Z"
    )


def parse_json(raw: bytes | None) -> pd.DataFrame:
    """An instantaneous-values JSON answer as :func:`parse_values` gives the RDB one."""
    series = json.loads(raw)["value"]["timeSeries"] if raw else []
    tables = []
    for code, name in PARAMETERS.items():
        records = []
        for entry in series:
            if entry["variable"]["variableCode"][0]["value"] != code:
                continue
            site = entry["sourceInfo"]["siteCode"][0]["value"]
            missing = float(entry["variable"]["noDataValue"])
            # As in RDB, which leaves out sensors with nothing and keeps the first listed.
            values = next((m["value"] for m in entry["values"] if m["value"]), [])
            for v in values:
                number = float(pd.to_numeric(v["value"], errors="coerce"))
                codes = v["qualifiers"]
                if number == missing:
                    # RDB prints the reason (Ice, Eqp, ...) in place of the number.
                    number, codes = np.nan, [c for c in codes if c in QUALIFIER_BITS]
                records.append((site, v["dateTime"], number, ":".join(codes)))
        table = pd.DataFrame(records, columns=["station_id", "time", name, "codes"])
        table[f"{name}_qualifier"] = qualifier_bits(table.pop("codes"))
        tables.append(table.drop_duplicates(["station_id", "time"]))
    rows = tables[0].merge(tables[1], on=["station_id", "time"], how="outer")
    if rows.empty:
        return _empty_rows()
    rows["time"] = pd.to_datetime(rows["time"], utc=True, format="ISO8601").dt.tz_localize(None)
    for name in PARAMETERS.values():
        rows[f"{name}_qualifier"] = rows[f"{name}_qualifier"].fillna(0).astype("uint8")
    rows["station_id"] = rows["station_id"].astype("category")
    rows = rows[np.isfinite(rows[list(PARAMETERS.values())].to_numpy("float64")).any(axis=1)]
    return rows.reset_index(drop=True)[list(_empty_rows().columns)]


def site_url(state: str, daily: bool) -> str:
    """The expanded site-service request for ``state``'s gauges of :data:`PARAMETERS`."""
    kind = "dv" if daily else "iv"
    return (
        f"{SERVICE}/site/?format=rdb&stateCd={state}&siteOutput=expanded"
        f"&parameterCd={','.join(PARAMETERS)}&hasDataTypeCd={kind}&siteStatus=all"
    )


def _stack(frames: list, start: pd.Timestamp, end: pd.Timestamp) -> Tuple[np.ndarray, dict]:
    """The frames' rows inside ``[start, end)``, sorted by time and station id.

    Returns the sorted station ids and one array per column, ``station_code`` indexing the
    ids; of rows with the same station and time the first in ``frames`` is kept. ``frames``
    is emptied, so that each state's rows are freed once copied.
    """
    ids = sorted(set().union(*(f["station_id"].cat.categories for f in frames)))
    index = pd.Index(ids, dtype=object)
    low, high = np.datetime64(start, "ns"), np.datetime64(end, "ns")

    def inside(frame: pd.DataFrame) -> np.ndarray:
        times = frame["time"].to_numpy("datetime64[ns]")
        return (times >= low) & (times < high)

    total = sum(int(inside(f).sum()) for f in frames)
    empty = _empty_rows()
    columns = {"station_code": np.empty(total, "int32"), "time": np.empty(total, "datetime64[ns]")}
    for name in empty.columns[2:]:
        columns[name] = np.empty(total, empty[name].dtype)
    at = 0
    frames.reverse()
    while frames:
        frame = frames.pop()
        keep = inside(frame)
        stop = at + int(keep.sum())
        codes = index.get_indexer(frame["station_id"].cat.categories)
        columns["station_code"][at:stop] = codes[frame["station_id"].cat.codes.to_numpy()[keep]]
        columns["time"][at:stop] = frame["time"].to_numpy("datetime64[ns]")[keep]
        for name in empty.columns[2:]:
            columns[name][at:stop] = frame[name].to_numpy()[keep]
        at = stop
        del frame
    # lexsort is stable, so the first of equal (time, station) is the first stacked.
    order = np.lexsort((columns["station_code"], columns["time"]))
    for name in columns:
        columns[name] = columns[name][order]
    del order
    times, codes = columns["time"], columns["station_code"]
    first = np.ones(total, dtype=bool)
    first[1:] = (times[1:] != times[:-1]) | (codes[1:] != codes[:-1])
    del times, codes
    if not first.all():
        for name in columns:
            columns[name] = columns[name][first]
    return np.array(ids, dtype=object), columns


def pack(ids: np.ndarray, columns: dict, sites: pd.DataFrame, partition: str) -> xr.Dataset:
    """:func:`_stack`'s rows and the site table as one dataset, without copying the rows.

    Dimensions ``row``, ``gauge`` (the ids ``station_code`` indexes) and ``site``.
    """
    data = {name: ("row", values) for name, values in columns.items()}
    data["gauge_id"] = ("gauge", ids.astype(str))
    for c in _SITE_STRINGS:
        data[f"site_{c}"] = ("site", sites[c].fillna("").to_numpy(str))
    for c in _SITE_FLOATS:
        data[f"site_{c}"] = ("site", sites[c].to_numpy("float64"))
    return xr.Dataset(data, attrs={"usgs_partition": partition})


def to_dataset(
    rows: pd.DataFrame, sites: pd.DataFrame, stored_ids: np.ndarray, start: int, attrs: dict
) -> xr.Dataset:
    """A partition's rows in the store's layout (``observation``, ``station``, ``day``).

    Rows already in time and station order, with sorted categories, are not copied.

    Raises:
        ValueError: A row's gauge is not in ``sites``.
    """
    station = pd.Categorical(rows["station_id"])
    if not station.categories.is_monotonic_increasing:
        station = station.reorder_categories(sorted(station.categories))
    ids = np.asarray(station.categories, dtype=object)
    codes = station.codes
    times = rows["time"].to_numpy("datetime64[ns]")
    values = {}
    for name in PARAMETERS.values():
        values[name] = rows[name].to_numpy("float64")
        values[f"{name}_qualifier"] = rows[f"{name}_qualifier"].to_numpy("uint8")
    later = times[1:] > times[:-1]
    if not (later | ((times[1:] == times[:-1]) & (codes[1:] >= codes[:-1]))).all():
        order = np.lexsort((codes, times))
        codes, times = codes[order], times[order]
        values = {name: column[order] for name, column in values.items()}
    del later
    known = pd.Index(np.asarray(stored_ids, dtype=object))
    present = np.zeros(len(ids), dtype=bool)
    present[codes] = True
    new_ids = [s for s in ids[present] if s not in known]
    table = sites.drop_duplicates("station_id").set_index("station_id")
    missing = [s for s in new_ids if s not in table.index]
    if missing:
        # Gauges the site service has no entry for keep their id with no metadata.
        logger.warning(f"usgs_nwis: no site metadata for {len(missing)} gauge(s)")
        blank = pd.DataFrame(index=pd.Index(missing, name="station_id"), columns=table.columns)
        for c in _SITE_FLOATS:
            blank[c] = np.nan
        table = pd.concat([table, blank.fillna({c: "" for c in _SITE_STRINGS[1:]})])
    new = table.loc[new_ids].reset_index() if new_ids else table.iloc[:0].reset_index()
    index = known.append(pd.Index(new_ids, dtype=object))
    if len(times):
        day = np.timedelta64(1, "D")
        every = np.arange(times[0].astype("datetime64[D]"), times[-1].astype("datetime64[D]") + day)
        first = np.searchsorted(times, every.astype("datetime64[ns]"))
    else:
        every, first = np.array([], "datetime64[D]"), np.array([], "int64")
    counts = np.diff(np.append(first, len(times)))
    held = counts > 0
    dates, first, counts = every[held].astype("datetime64[ns]"), first[held], counts[held]
    obs = "observation"
    data = {
        "time": (obs, times),
        "station_index": (obs, index.get_indexer(ids).astype("int32")[codes]),
    }
    for name, column in values.items():
        data[name] = (obs, column)
    data["day_date"] = ("day", dates)
    data["day_start"] = ("day", (start + first).astype("int64"))
    data["day_count"] = ("day", counts.astype("int64"))
    for c in _SITE_STRINGS:
        data[c] = ("station", new[c].fillna("").astype(str).to_numpy(str))
    for c in _SITE_FLOATS:
        data[c] = ("station", new[c].to_numpy("float64"))
    ds = xr.Dataset(data)
    for name, described in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(described)
    if start == 0:
        ds.attrs.update(attrs)
    return ds


def _stored(repo: icechunk.Repository) -> Tuple[np.ndarray, int]:
    """The store's ``station_id`` and its length on ``observation``; empty if no rows yet.

    Raises:
        StoreReadError: The store holds committed data but could not be read; reporting
            it as empty would restart ``station_index`` at 0 and corrupt the archive.
    """
    try:
        node = zarr.open_group(repo.readonly_session("main").store, mode="r")
        if "station_id" not in node:
            return np.array([], dtype=object), 0
        return (
            np.asarray(node["station_id"][:]).astype(str).astype(object),
            int(node["time"].shape[0]),
        )
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError, KeyError) as exc:
        if holds_data(repo):
            raise StoreReadError(
                f"usgs_nwis: store holds committed data but could not be read "
                f"({type(exc).__name__}: {exc}). Refusing to report it as empty."
            ) from exc
        return np.array([], dtype=object), 0


class _NWISProvider(BaseProvider):
    """Shared machinery of the IV and DV providers: a state at a time, a partition each."""

    append_dim = "observation"
    names_in_writer = True
    daily: bool
    title: str
    request_interval = 0.5

    def __init__(self, config=None, states=None, workers: int = WORKERS):
        """A provider reading ``states`` (default all) with ``workers`` concurrent requests."""
        super().__init__(config=config)
        self.states = list(states) if states is not None else list(STATES)
        self.workers = workers
        #: Where the current partition's answers are kept; None keeps none.
        self._kept = None

    # -- partitions -------------------------------------------------------------------
    def bounds(self, it) -> Tuple[pd.Timestamp, pd.Timestamp]:
        """First instant of ``it``'s partition and of the next."""
        it = naive_utc(it)
        if self.daily:
            start = pd.Timestamp(year=it.year, month=1, day=1)
            return start, start + pd.DateOffset(years=1)
        start = pd.Timestamp(year=it.year, month=it.month, day=1)
        return start, start + pd.DateOffset(months=1)

    def label(self, it) -> str:
        """The ledger entry of ``it``'s partition."""
        start, _ = self.bounds(it)
        return f"{start:%Y}" if self.daily else f"{start:%Y-%m}"

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Partitions not in the ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if self.label(it) not in done]

    # -- fetching ---------------------------------------------------------------------
    def _get(self, url: str, retries: int = 5) -> bytes | None:
        """``url``'s answer, kept for a retry of the partition; None for a 404 only.

        Raises:
            RuntimeError: The request was turned down with anything but a 404.
        """
        kept = None
        if self._kept is not None:
            kept = self._kept / f"{hashlib.sha256(url.encode()).hexdigest()}.gz"
            if kept.exists():
                return gzip.decompress(kept.read_bytes())
        time.sleep(self.request_interval)
        raw = read_bytes(url, retries=retries, backoff=10.0, timeout=900.0)
        if raw is None:
            # read_bytes gives None for 401, 403 and 410 as well: ask which it was.
            time.sleep(self.request_interval)
            status = _status(url)
            if status != 404:
                raise RuntimeError(f"{self.name}: no answer, HTTP {status} for {url}")
        # Only what looks like RDB or JSON: an error page must be asked for again.
        if kept is not None and raw and raw[:1] in (b"#", b"{"):
            kept.parent.mkdir(parents=True, exist_ok=True)
            partial = kept.with_suffix(f".{os.getpid()}-{threading.get_ident()}")
            partial.write_bytes(gzip.compress(raw, compresslevel=1))
            partial.replace(kept)
        return raw

    def fetch(self, it: pd.Timestamp, temp_dir=None, **kwargs) -> List[str]:
        """One request per state, once the partition has ended."""
        start, end = self.bounds(it)
        if end > pd.Timestamp.now(tz="UTC").tz_localize(None).normalize():
            logger.debug(f"{self.name}: {self.label(it)} has not ended yet")
            return []
        return [data_url(s, self.daily, start, end) for s in self.states]

    def _window(
        self, state: str, first: pd.Timestamp, last: pd.Timestamp, retries: int = 3
    ) -> Tuple[List[pd.DataFrame], bool]:
        """The rows from ``first`` to ``last``, halving a window answered 503.

        Returns the frames and whether anything was answered. A 503 to a JSON request
        raises, as does any other error.
        """
        try:
            raw = self._get(_iv_url(state, first, last), retries)
        except Exception as exc:
            if getattr(exc, "status", None) != 503:
                raise
        else:
            return [parse_values(raw, daily=False)], raw is not None
        return self._split(state, first, last)

    def _split(
        self, state: str, first: pd.Timestamp, last: pd.Timestamp
    ) -> Tuple[List[pd.DataFrame], bool]:
        """A refused window in two halves, or from the JSON output once it is small."""
        length = last - first + pd.Timedelta(1, "min")
        if length <= SMALLEST_WINDOW:
            logger.warning(f"{self.name}: {state} {first} to {last} refused, reading JSON")
            raw = self._get(_iv_url(state, first, last, "json"))
            return [parse_json(raw)], raw is not None
        logger.warning(f"{self.name}: {state} {first} to {last} refused, asking in halves")
        middle = first + (length / 2).floor("h")
        # An hour of overlap: the service shifts windows by an hour under daylight time.
        early = self._window(state, first, middle + pd.Timedelta(59, "min"))
        late = self._window(state, middle, last)
        return early[0] + late[0], early[1] or late[1]

    def _one(self, url: str) -> Tuple[pd.DataFrame, pd.DataFrame, bool]:
        state = url.split("stateCd=")[1].split("&")[0]
        try:
            raw = self._get(url)
        except Exception as exc:
            if self.daily or getattr(exc, "status", None) != 503:
                raise
            first, last = (
                pd.Timestamp(url.split(f"{key}=")[1].split("&")[0].rstrip("Z"))
                for key in ("startDT", "endDT")
            )
            frames, answered = self._split(state, first, last)
            rows = _concat([f for f in frames if not f.empty] or [_empty_rows()])
        else:
            answered = raw is not None
            rows = parse_values(raw, self.daily)
        sites = pd.DataFrame()
        if not rows.empty:
            sites = parse_sites(self._get(site_url(state, self.daily)))
        logger.info(f"{self.name}: {state} {len(rows)} row(s)")
        return rows, sites, answered

    def process(self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs):
        """Every state's rows and sites, as one dataset.

        Raises:
            RuntimeError: A state, or every state, did not answer.
        """
        self._kept = self.config.data_dir / self.name / self.label(it)

        def ask(url: str):
            try:
                return self._one(url)
            except Exception as exc:  # noqa: BLE001 - the other states are still asked
                logger.warning(f"{self.name}: no answer for {url}: {type(exc).__name__}")
                return exc

        with ThreadPoolExecutor(self.workers) as pool:
            results = list(pool.map(ask, input_files))
        failed = [(url, r) for url, r in zip(input_files, results) if isinstance(r, Exception)]
        if failed:
            states = ", ".join(url.split("stateCd=")[1].split("&")[0] for url, _ in failed)
            raise RuntimeError(
                f"{self.name}: no answer from {states} for {self.label(it)}; nothing written, "
                f"the other answers are kept in {self._kept}"
            ) from failed[0][1]
        if not any(answered for _, _, answered in results):
            # 404 is the service's "no data for this state"; nothing at all is a refusal,
            # which must not be ledgered as an empty partition.
            raise RuntimeError(f"{self.name}: no state answered for {self.label(it)}")
        sites = pd.concat([s for _, s, _ in results if not s.empty] or [parse_sites(None)])
        frames = [r for r, _, _ in results if not r.empty] or [_empty_rows()]
        results.clear()
        if frames[0].empty:
            frames[0]["station_id"] = frames[0]["station_id"].astype("category")
        ids, columns = _stack(frames, *self.bounds(it))
        return pack(ids, columns, sites, self.label(it))

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the partition's rows, its new stations and its day index, with the ledger."""
        partition = processed.attrs["usgs_partition"]
        columns = {
            c: processed[c].values
            for c in processed.data_vars
            if processed[c].dims == ("row",) and c != "station_code"
        }
        ids = processed["gauge_id"].values.astype(object)
        columns["station_id"] = pd.Categorical.from_codes(processed["station_code"].values, ids)
        rows = pd.DataFrame(columns, copy=False)
        sites = pd.DataFrame(
            {
                c.removeprefix("site_"): processed[c].values
                for c in processed.data_vars
                if processed[c].dims == ("site",)
            }
        )
        if partition in multidim.ledger(repo):
            self._forget(partition)
            return False
        if rows.empty:
            multidim.mark_written(repo, partition, label=self.name)
            self._forget(partition)
            return False
        attrs = {
            "title": self.title,
            "source": SERVICE,
            "institution": "U.S. Geological Survey",
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "history": "RDB from NWIS Water Services; discharge in ft3 s-1, gage height in ft",
        }
        # The station ids and the row offset are read afresh on every attempt: a commit
        # that conflicts is written again from the new tip, and the dataset built against
        # the old one would point its rows at the wrong stations.
        for attempt in range(1, multidim.COMMIT_ATTEMPTS + 1):
            stored_ids, start = _stored(repo)
            ds = to_dataset(rows, sites, stored_ids, start, attrs)
            try:
                written = multidim._append_once(repo, ds, partition, set(), self.name)
                self._forget(partition)
                return written
            except (icechunk.ConflictError, icechunk.RebaseFailedError) as exc:
                if attempt == multidim.COMMIT_ATTEMPTS:
                    raise
                logger.warning(f"{self.name}: commit conflicted ({exc}); writing it again")
                time.sleep(attempt)
        raise AssertionError("unreachable")

    def _forget(self, partition: str) -> None:
        """Delete the answers kept for a partition that is now in the store."""
        shutil.rmtree(self.config.data_dir / self.name / partition, ignore_errors=True)


class USGSInstantaneousProvider(_NWISProvider):
    """One UTC month of every gauge's instantaneous discharge and gage height."""

    name = "usgs_nwis_iv"
    store_prefix = "bkr/obs/usgs_nwis_iv.icechunk"
    daily = False
    title = "USGS NWIS instantaneous discharge and gage height"


class USGSDailyProvider(_NWISProvider):
    """One calendar year of every gauge's daily mean discharge and gage height."""

    name = "usgs_nwis_dv"
    store_prefix = "bkr/obs/usgs_nwis_dv.icechunk"
    daily = True
    title = "USGS NWIS daily mean discharge and gage height"


def open_usgs_nwis(
    start,
    end,
    daily: bool = False,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values between two times with their gauges' attributes, as one table.

    Only the days holding such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        daily: Read the daily-mean store instead of the instantaneous one.
        bbox: Keep only gauges inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to the configured one.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        prefix = USGSDailyProvider.store_prefix if daily else USGSInstantaneousProvider.store_prefix
        repo = get_config().icechunk_repo(prefix)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    node = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(node["day_start"][:])[wanted]
    count = np.asarray(node["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    names = [n for n, v in store.data_vars.items() if v.dims == ("observation",)]
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    stations = store[["station_id", "station_name", "latitude", "longitude"]].load()
    index = obs["station_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = stations["latitude"].values[index], stations["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = stations.isel(station=obs["station_index"].values.astype("int64")).rename(
        station="observation"
    )
    return xr.merge([obs.drop_vars("station_index"), attrs], combine_attrs="override")


__all__ = [
    "PARAMETERS",
    "USGSDailyProvider",
    "USGSInstantaneousProvider",
    "data_url",
    "open_usgs_nwis",
    "parse_json",
    "parse_sites",
    "parse_values",
    "qualifier_bits",
    "site_url",
    "to_dataset",
]

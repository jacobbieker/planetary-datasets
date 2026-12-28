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

Only whole, ended periods are taken. The legacy Water Services are being replaced by the
OGC API at https://api.waterdata.usgs.gov; the RDB endpoint is the one used here.

Licence: USGS Water Data are US Government works in the public domain, with the USGS
provisional-data statement attached to unapproved values; see
https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits and
https://waterdata.usgs.gov/provisional-data-statement/.
"""

from __future__ import annotations

import io
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Tuple

import icechunk
import numpy as np
import pandas as pd
from pandas.api.types import union_categoricals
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
    first = start - IV_PAD
    last = end + IV_PAD - pd.Timedelta(1, "min")
    return (
        f"{SERVICE}/iv/?format=rdb&stateCd={state}&parameterCd={codes}"
        f"&startDT={first:%Y-%m-%dT%H:%M}Z&endDT={last:%Y-%m-%dT%H:%M}Z"
    )


def site_url(state: str, daily: bool) -> str:
    """The expanded site-service request for ``state``'s gauges of :data:`PARAMETERS`."""
    kind = "dv" if daily else "iv"
    return (
        f"{SERVICE}/site/?format=rdb&stateCd={state}&siteOutput=expanded"
        f"&parameterCd={','.join(PARAMETERS)}&hasDataTypeCd={kind}&siteStatus=all"
    )


def pack(rows: pd.DataFrame, sites: pd.DataFrame, partition: str) -> xr.Dataset:
    """Rows and the stations they need as one dataset (``row`` and ``site`` dimensions)."""
    data = {
        "station_id": ("row", rows["station_id"].to_numpy(object)),
        "time": ("row", rows["time"].to_numpy("datetime64[ns]")),
    }
    for name in PARAMETERS.values():
        data[name] = ("row", rows[name].to_numpy("float64"))
        data[f"{name}_qualifier"] = ("row", rows[f"{name}_qualifier"].to_numpy("uint8"))
    for c in _SITE_STRINGS:
        data[f"site_{c}"] = ("site", sites[c].fillna("").to_numpy(str))
    for c in _SITE_FLOATS:
        data[f"site_{c}"] = ("site", sites[c].to_numpy("float64"))
    return xr.Dataset(data, attrs={"usgs_partition": partition})


def to_dataset(
    rows: pd.DataFrame, sites: pd.DataFrame, stored_ids: np.ndarray, start: int, attrs: dict
) -> xr.Dataset:
    """A partition's rows in the store's layout (``observation``, ``station``, ``day``).

    Raises:
        ValueError: A row's gauge is not in ``sites``.
    """
    rows = rows.sort_values(["time", "station_id"], kind="stable")
    known = pd.Index(np.asarray(stored_ids, dtype=object))
    present = pd.unique(rows["station_id"].to_numpy(object))
    new_ids = [s for s in sorted(present) if s not in known]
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
    times = rows["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    dates, first, counts = np.unique(days, return_index=True, return_counts=True)
    obs = "observation"
    data = {
        "time": (obs, times),
        "station_index": (
            obs,
            index.get_indexer(rows["station_id"].to_numpy(object)).astype("int32"),
        ),
    }
    for name in PARAMETERS.values():
        data[name] = (obs, rows[name].to_numpy("float64"))
        data[f"{name}_qualifier"] = (obs, rows[f"{name}_qualifier"].to_numpy("uint8"))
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
    def _get(self, url: str) -> bytes | None:
        time.sleep(self.request_interval)
        return read_bytes(url, retries=5, backoff=10.0, timeout=900.0)

    def fetch(self, it: pd.Timestamp, temp_dir=None, **kwargs) -> List[str]:
        """One request per state, once the partition has ended."""
        start, end = self.bounds(it)
        if end > pd.Timestamp.now(tz="UTC").tz_localize(None).normalize():
            logger.debug(f"{self.name}: {self.label(it)} has not ended yet")
            return []
        return [data_url(s, self.daily, start, end) for s in self.states]

    def _one(self, url: str) -> Tuple[pd.DataFrame, pd.DataFrame, bool]:
        state = url.split("stateCd=")[1].split("&")[0]
        raw = self._get(url)
        answered = raw is not None
        rows = parse_values(raw, self.daily)
        sites = pd.DataFrame()
        if not rows.empty:
            sites = parse_sites(self._get(site_url(state, self.daily)))
        logger.info(f"{self.name}: {state} {len(rows)} row(s)")
        return rows, sites, answered

    def process(self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs):
        """Every state's rows and sites, as one dataset."""
        with ThreadPoolExecutor(self.workers) as pool:
            results = list(pool.map(self._one, input_files))
        if not any(answered for _, _, answered in results):
            # 404 is the service's "no data for this state"; nothing at all is a refusal,
            # which must not be ledgered as an empty partition.
            raise RuntimeError(f"{self.name}: no state answered for {self.label(it)}")
        rows = _concat([r for r, _, _ in results if not r.empty] or [_empty_rows()])
        start, end = self.bounds(it)
        rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
        sites = pd.concat([s for _, s, _ in results if not s.empty] or [parse_sites(None)])
        rows = rows.drop_duplicates(["station_id", "time"], keep="first")
        return pack(rows.reset_index(drop=True), sites, self.label(it))

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the partition's rows, its new stations and its day index, with the ledger."""
        partition = processed.attrs["usgs_partition"]
        rows = pd.DataFrame(
            {c: processed[c].values for c in processed.data_vars if processed[c].dims == ("row",)}
        )
        rows["station_id"] = rows["station_id"].astype(object)
        sites = pd.DataFrame(
            {
                c.removeprefix("site_"): processed[c].values
                for c in processed.data_vars
                if processed[c].dims == ("site",)
            }
        )
        if partition in multidim.ledger(repo):
            return False
        if rows.empty:
            multidim.mark_written(repo, partition, label=self.name)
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
                return multidim._append_once(repo, ds, partition, set(), self.name)
            except (icechunk.ConflictError, icechunk.RebaseFailedError) as exc:
                if attempt == multidim.COMMIT_ATTEMPTS:
                    raise
                logger.warning(f"{self.name}: commit conflicted ({exc}); writing it again")
                time.sleep(attempt)
        raise AssertionError("unreachable")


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
    "parse_sites",
    "parse_values",
    "qualifier_bits",
    "site_url",
    "to_dataset",
]

"""KNMI CHM15k ceilometer calibrated attenuated backscatter profiles (E-PROFILE level 2).

KNMI Data Platform dataset ``ceilonet_chm15k_backsct_la1_t05``: calibrated, unvalidated
attenuated backscatter of the CHM15k ceilometers (1064 nm) of KNMI's observation network,
processed by the EUMETNET E-PROFILE ALC data hub: 512 gates of 30 m, a profile every
5 minutes, plus the quality flag, uncertainty, vertical visibility, up to three cloud base
heights, cloud amount and calibration constant. Licence: CC BY 4.0 (attribution: KNMI;
processing: EUMETNET E-PROFILE).

Two versions of the dataset exist on the open-data API
(``https://api.dataplatform.knmi.nl/open-data/v1``):

* ``v1.0``: one daily file per site, ``ceilonet_chm15k_backsct_la1_t05_v1.0_<wmo>_A<YYYYMMDD>.nc``
  (about 2.3 MB, ~282 profiles), five sites (Cabauw, De Kooy, Eelde, Maastricht,
  Vlissingen), from 2020-06-22 and still published (listed to 2026-12-21).
* ``v2.0``: one file per site and 5 minutes, ``L2_<wigos>_A<YYYYMMDDHHMM>.nc`` (about
  62 KB), 33 sites, from 2025-08-01.

Access and cost. The API key (``KNMI_API_KEY``) allows 1000 requests an hour, and each
file costs one request for its temporary URL (a listing is one request per site-day for
v2). A v1 day of the five sites costs 5 requests, so its archive is ~10,000 requests; a v2
day of five sites costs ~1,450 and of all 33 sites ~9,500, which one key cannot keep up with
while also copying other KNMI data. A partition therefore reads the sites named in
``sites`` (:data:`DEFAULT_SITES`, the five v1 sites) of the ``version`` asked for (v1.0
by default, which is still published daily).

Layout. Like :mod:`~planetary_datasets.providers.observations.knmi` the store
``bkr/obs/knmi_chm15k.icechunk`` is a ragged store with growing dimensions:

* ``observation``: one row per site and profile time with ``time`` (UTC, the file's calibration
  period time), ``start_time``, ``station_index``, ``attenuated_backscatter`` and
  ``attenuated_backscatter_uncertainty`` (``observation`` x ``gate``, 1e-6/(m sr)),
  ``quality_flag`` (int16), ``vertical_visibility``, ``cloud_base_height`` and
  ``cloud_base_height_uncertainty`` (``observation`` x ``layer``), ``cloud_amount`` (octa) and
  ``calibration_constant``.
* ``station``: one row per distinct instrument description: ``wigos_id``, ``wmo_id``,
  ``site_name``, ``instrument_id``, ``instrument_serial``, ``latitude``, ``longitude``,
  ``height`` (station altitude as published, -1 if unknown), ``wavelength`` and ``altitude``
  (``station`` x ``gate``, gate height above sea level in m). Re-processing or a moved
  instrument gets another row.
* ``day``: ``day_date``, ``day_start``, ``day_count``, so :func:`open_knmi_chm15k` reads
  only the days asked for.

Values are stored as published (float64: 8 decimals, which float32 would not hold).
Partitions are UTC days, recorded in the store's ledger.
"""

from __future__ import annotations

import pathlib
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Sequence, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.providers.observations._points import naive_utc, read_station_days
from planetary_datasets.providers.observations.knmi import (
    API,
    MAX_CONCURRENT,
    KNMIClient,
    KNMIError,
)

DATASET = "ceilonet_chm15k_backsct_la1_t05"
URL = f"{API}/datasets/{DATASET}/versions"
STORE_PREFIX = "bkr/obs/knmi_chm15k.icechunk"
FIRST_DAY = "2020-06-22"
#: The sites of version 1.0 (WMO numbers): Cabauw, De Kooy, Eelde, Maastricht, Vlissingen.
DEFAULT_SITES = ("06348", "06235", "06280", "06380", "06310")
#: Gates in a profile.
N_GATES = 512
#: A day is copied this long after it ends.
SETTLE = pd.Timedelta(3, "h")
LICENSE = "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/); attribution: KNMI"
SITE_COLUMNS = (
    "wigos_id",
    "wmo_id",
    "site_name",
    "instrument_id",
    "instrument_serial",
    "latitude",
    "longitude",
    "height",
    "wavelength",
)
STRING_COLUMNS = ("wigos_id", "wmo_id", "site_name", "instrument_id", "instrument_serial")
#: Source variable -> (store name, dtype, attributes), per profile.
PROFILE_VARIABLES = {
    "attenuated_backscatter_0": ("attenuated_backscatter", "float64"),
    "uncertainties_att_backscatter_0": ("attenuated_backscatter_uncertainty", "float64"),
    "quality_flag": ("quality_flag", "int16"),
}
SCALAR_VARIABLES = {
    "vertical_visibility": "vertical_visibility",
    "cloud_amount": "cloud_amount",
    "calibration_constant_0": "calibration_constant",
}
LAYER_VARIABLES = {
    "cloud_base_height": "cloud_base_height",
    "cbh_uncertainties": "cloud_base_height_uncertainty",
}
VARIABLE_ATTRS = ("units", "long_name")
DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "time of the profile (calibration period), UTC"},
    "start_time": {"long_name": "start time of the measurements, UTC"},
    "station_index": {"long_name": "row of this profile's instrument on the station dimension"},
    "altitude": {"units": "m", "long_name": "gate height above sea level"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "height": {"units": "m", "long_name": "station altitude as published (-1: unknown)"},
    "wavelength": {"units": "nm", "long_name": "laser wavelength"},
    "quality_flag": {"long_name": "attenuated backscatter quality flag (E-PROFILE)"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}
STORE_ATTRS = {
    "title": "KNMI CHM15k ceilometer calibrated attenuated backscatter profiles",
    "source": f"{URL} (KNMI Data Platform open-data API, dataset {DATASET})",
    "license": LICENSE,
    "institution": "Royal Netherlands Meteorological Institute (KNMI)",
    "attribution": "KNMI; level 2 processing by the EUMETNET E-PROFILE ALC data hub",
    "references": "https://dataplatform.knmi.nl/dataset/ceilonet-chm15k-backsct-la1-t05-v2-0",
}

_V1_RE = re.compile(rf"^{DATASET}_v1\.0_(\w+)_A(\d{{8}})\.nc$")
_V2_RE = re.compile(r"^L2_([\d-]+)_A(\d{12})\.nc$")


def v1_name(wmo: str, day: pd.Timestamp) -> str:
    """The version 1.0 daily file of a site."""
    return f"{DATASET}_v1.0_{wmo}_A{naive_utc(day):%Y%m%d}.nc"


def wigos_for(wmo: str) -> str:
    """The WIGOS id of a Dutch site, as v2.0 file names carry it."""
    return f"0-20000-0-{wmo}"


def settled(day: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether ``day``'s files are all published: :data:`SETTLE` has passed since it ended."""
    now = naive_utc(now if now is not None else pd.Timestamp.now(tz="UTC"))
    return now >= naive_utc(day).normalize() + pd.Timedelta(1, "D") + SETTLE


def _text(value) -> str:
    return "" if value is None else str(value)


def read_file(path: str | pathlib.Path) -> Tuple[dict, dict] | None:
    """One file's profiles as arrays.

    Returns:
        ``(site, rows)``: the instrument description (:data:`SITE_COLUMNS` and ``altitude``)
        and the profile arrays by store name, first axis time. None if the file has no
        profile.
    """
    with xr.open_dataset(path) as ds:
        if ds.sizes.get("time", 0) == 0:
            return None
        ds = ds.transpose("time", "altitude", ..., missing_dims="ignore")
        attrs = ds.attrs
        site = {
            "wigos_id": _text(attrs.get("wigos_station_id")),
            "wmo_id": _text(attrs.get("wmo_id")),
            "site_name": _text(attrs.get("site_location")),
            "instrument_id": _text(attrs.get("instrument_id")),
            "instrument_serial": _text(attrs.get("instrument_serial_number")),
            "latitude": float(ds["station_latitude"]),
            "longitude": float(ds["station_longitude"]),
            "height": float(ds["station_altitude"]),
            "wavelength": float(ds["l0_wavelength"]),
            "altitude": ds["altitude"].values.astype("float64"),
        }
        n = ds.sizes["time"]
        rows = {
            "time": ds["time"].values.astype("datetime64[ns]"),
            "start_time": ds["start_time"].values.astype("datetime64[ns]"),
        }
        for source, (name, dtype) in PROFILE_VARIABLES.items():
            rows[name] = ds[source].values.astype(dtype)
        for source, name in SCALAR_VARIABLES.items():
            rows[name] = ds[source].values.astype("float64")
        for source, name in LAYER_VARIABLES.items():
            rows[name] = ds[source].values.astype("float64")
        units = {
            name: {k: str(ds[source].attrs[k]) for k in VARIABLE_ATTRS if k in ds[source].attrs}
            for source, name in {
                **{s: n_ for s, (n_, _) in PROFILE_VARIABLES.items()},
                **SCALAR_VARIABLES,
                **LAYER_VARIABLES,
            }.items()
        }
    for name, values in rows.items():
        if len(values) != n:
            raise ValueError(f"knmi_chm15k: {path}: {name} has {len(values)} rows, not {n}")
    site["units"] = units
    return site, rows


def day_table(paths: Sequence[str], day: pd.Timestamp) -> xr.Dataset:
    """Every file's profiles on ``day``, on ``row``, ordered by time then instrument.

    Each row carries its instrument's :data:`SITE_COLUMNS` and ``altitude`` (gates), and the
    profile variables (``gate`` and ``layer`` dimensions); a repeated (time, instrument) is
    kept once.
    """
    day = naive_utc(day).normalize()
    lo, hi = day.to_datetime64(), (day + pd.Timedelta(1, "D")).to_datetime64()
    parts = []
    for path in sorted(paths):
        found = read_file(path)
        if found is None:
            continue
        site, rows = found
        keep = np.flatnonzero((rows["time"] >= lo) & (rows["time"] < hi))
        if not keep.size:
            continue
        n = keep.size
        part = {k: v[keep] for k, v in rows.items()}
        part.update({c: np.full(n, site[c]) for c in SITE_COLUMNS})
        part["altitude"] = np.tile(site["altitude"], (n, 1))
        parts.append((part, site["units"]))
    if not parts:
        return xr.Dataset()
    cat = {k: np.concatenate([p[k] for p, _ in parts]) for k in parts[0][0]}
    key = pd.DataFrame({"t": cat["time"], "w": cat["wigos_id"], "i": cat["instrument_id"]})
    key = key.drop_duplicates(keep="last").sort_values(["t", "w", "i"], kind="stable")
    order = key.index.to_numpy()
    data = {}
    for name, values in cat.items():
        values = values[order]
        if values.ndim == 1:
            data[name] = ("row", values)
        else:
            data[name] = (("row", "gate" if values.shape[1] == N_GATES else "layer"), values)
    ds = xr.Dataset(data)
    for name, attrs in parts[0][1].items():
        ds[name].attrs.update(attrs)
    return ds


def to_dataset(
    table: xr.Dataset, stored: pd.DataFrame, start: int, first: bool
) -> Tuple[xr.Dataset, List[str]]:
    """A day's rows in the store's layout.

    Args:
        table: From :func:`day_table`.
        stored: The store's station rows, in order (:data:`SITE_COLUMNS`).
        start: The store's length on ``observation``.
        first: Whether this is the store's first write.

    Returns:
        The dataset and the names of its measured variables.
    """
    frame = pd.DataFrame({c: table[c].values for c in SITE_COLUMNS})
    seen = frame.drop_duplicates().reset_index(drop=True)
    index = pd.MultiIndex.from_frame(stored[list(SITE_COLUMNS)].astype(_KEY_TYPES))
    seen_key = pd.MultiIndex.from_frame(seen.astype(_KEY_TYPES))
    new = np.flatnonzero(~seen_key.isin(index))
    index = index.append(seen_key[new])
    station_index = index.get_indexer(pd.MultiIndex.from_frame(frame.astype(_KEY_TYPES)))
    first_row = frame.reset_index().merge(seen.iloc[new], on=list(SITE_COLUMNS))
    first_row = first_row.drop_duplicates(list(SITE_COLUMNS)).set_index(list(SITE_COLUMNS))
    new_rows = seen.iloc[new]
    altitude = (
        table["altitude"]
        .values[[first_row.loc[tuple(r)]["index"] for r in new_rows.itertuples(index=False)]]
        .reshape(-1, N_GATES)
    )
    times = table["time"].values.astype("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    names = [
        n for n in table.data_vars if n not in ("time", "start_time", "altitude", *SITE_COLUMNS)
    ]
    obs = "observation"
    data = {
        "time": (obs, times),
        "start_time": (obs, table["start_time"].values.astype("datetime64[ns]")),
        "station_index": (obs, station_index.astype("int32")),
        **{
            c: ("station", new_rows[c].to_numpy(str if c in STRING_COLUMNS else "float64"))
            for c in SITE_COLUMNS
        },
        "altitude": (("station", "gate"), altitude),
        "day_date": ("day", day_dates),
        "day_start": ("day", (start + day_first).astype("int64")),
        "day_count": ("day", day_counts.astype("int64")),
        **{
            n: (tuple(obs if d == "row" else d for d in table[n].dims), table[n].values)
            for n in names
        },
    }
    ds = xr.Dataset(data)
    for name in names:
        ds[name].attrs.update(table[name].attrs)
    for name, attrs in DESCRIPTIONS.items():
        ds[name].attrs.update(attrs)
    if first:
        ds.attrs.update(STORE_ATTRS)
    return ds, names


_KEY_TYPES = {
    **{c: str for c in STRING_COLUMNS},
    "latitude": "float64",
    "longitude": "float64",
    "height": "float64",
    "wavelength": "float64",
}


class KNMIChm15kProvider(BaseProvider):
    """One UTC day of CHM15k profiles at ``sites`` into ``bkr/obs/knmi_chm15k``."""

    name = "knmi_chm15k"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    names_in_writer = True

    def __init__(
        self,
        config=None,
        client: KNMIClient | None = None,
        sites: Sequence[str] = DEFAULT_SITES,
        version: str = "v1.0",
    ):
        """A provider for the sites' WMO numbers, using ``client`` or one from the key.

        ``version`` is the dataset version: ``v1.0`` (daily files, the five default sites,
        still published) or ``v2.0`` (5-minute files, 33 sites, from 2025-08-01).
        """
        if version not in ("v1.0", "v2.0"):
            raise ValueError(f"knmi_chm15k: unknown version {version!r}")
        self.version = version
        super().__init__(config=config)
        self._client = client
        self.sites = tuple(sites)

    @property
    def client(self) -> KNMIClient:
        """The API client.

        Raises:
            MissingCredential: ``KNMI_API_KEY`` is not set.
        """
        if self._client is None:
            (key,) = self.config.credentials.require("knmi_api_key")
            self._client = KNMIClient(key)
        return self._client

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Days not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m-%d}" not in done]

    def _entries(self, day: pd.Timestamp) -> List[str]:
        """File names to fetch for a day."""
        if self.version == "v1.0":
            return [v1_name(w, day) for w in self.sites]
        names = []
        for wmo in self.sites:
            prefix = f"L2_{wigos_for(wmo)}_A"
            begin, end = f"{prefix}{day:%Y%m%d}0000.nc", f"{prefix}{day:%Y%m%d}2359.nc"
            listing = self.client.get(
                f"{URL}/v2.0/files", {"begin": begin, "end": end, "maxKeys": 500}
            )
            names += [f["filename"] for f in listing.get("files", [])]
        return names

    def _download(self, filename: str, version: str, folder: pathlib.Path) -> str | None:
        dest = folder / filename
        if dest.is_file():
            return str(dest)
        try:
            url = self.client.get(f"{URL}/{version}/files/{filename}/url")["temporaryDownloadUrl"]
        except KNMIError as exc:
            if "not found" in str(exc):
                return None
            raise
        if download_one(url, dest, retries=3, backoff=2.0, overwrite=True) is None:
            raise KNMIError(f"knmi_chm15k: could not download {filename}")
        return str(dest)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The day's files for ``sites``, downloaded, once the day has settled.

        Returns:
            Local paths; [] before the day settles or if KNMI has none for it.

        Raises:
            KNMIError: A file could not be downloaded (nothing is written for the day).
        """
        day = naive_utc(it).normalize()
        if not settled(day):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        version = self.version
        names = self._entries(day)
        folder = pathlib.Path(temp_dir or self.config.data_dir / self.name) / f"{day:%Y%m%d}"
        folder.mkdir(parents=True, exist_ok=True)
        with ThreadPoolExecutor(MAX_CONCURRENT) as pool:
            found = list(pool.map(lambda n: self._download(n, version, folder), names))
        paths = [p for p in found if p]
        if not paths:
            logger.warning(f"{self.name}: KNMI has no files for {day:%Y-%m-%d}")
        else:
            logger.info(f"{self.name}: {len(paths)} file(s) for {day:%Y-%m-%d} ({version})")
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The day's profiles on ``row``, each with its instrument's description."""
        day = naive_utc(it).normalize()
        ds = day_table(input_files, day)
        ds.attrs["knmi_day"] = f"{day:%Y-%m-%d}"
        logger.info(f"{self.name}: {ds.sizes.get('row', 0)} profile(s), {day:%F}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the day's profiles, new instruments and the day, with the ledger."""
        day = processed.attrs["knmi_day"]
        if processed.sizes.get("row", 0) == 0:
            logger.warning(f"{self.name}: {day} has no profiles; not recorded")
            return False
        stored, start, exists = _stored_sites(repo)
        ds, names = to_dataset(processed, stored, start, not exists)
        return multidim.append_partition(
            repo, ds, day, label=self.name, keep_dtypes=names, fixed_dims=("gate", "layer")
        )


def _stored_sites(repo: icechunk.Repository) -> Tuple[pd.DataFrame, int, bool]:
    """The store's site rows, its length on ``observation``, and whether it exists."""
    import zarr

    from planetary_datasets.common.store import STORE_READ_ERRORS

    empty = pd.DataFrame({c: [] for c in SITE_COLUMNS})
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return empty, 0, False
    if "wigos_id" not in group:
        return empty, 0, False
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    sites = pd.DataFrame({c: store[c].values for c in SITE_COLUMNS})
    return sites, int(group["time"].shape[0]), True


def open_knmi_chm15k(
    start,
    end,
    bbox: Tuple[float, float, float, float] | None = None,
    names: Sequence[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Profiles between two times, with their instruments' attributes, as one table.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only sites inside ``(west, south, east, north)``, degrees.
        names: Profile variables to read; defaults to all on ``observation``.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` ordered by time, with each row's site columns.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    if names is None:
        store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
        names = [
            n
            for n in store.data_vars
            if store[n].dims[:1] == ("observation",) and n != "station_index"
        ]
    return read_station_days(repo, start, end, SITE_COLUMNS, bbox, names)


__all__ = [
    "FIRST_DAY",
    "KNMIChm15kProvider",
    "STORE_PREFIX",
    "day_table",
    "open_knmi_chm15k",
    "read_file",
    "settled",
    "to_dataset",
]

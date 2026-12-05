"""EARLINET aerosol lidar profiles from the ACTRIS ARES data centre, as one ragged store.

EARLINET (the European Aerosol Research Lidar Network, now the ACTRIS Aerosol Remote
Sensing unit, ARES) publishes one NetCDF file per optical product: a backscatter
(``b``) or extinction (``e``) profile at one wavelength from one station's measurement,
with its uncertainty, lidar ratio, depolarisation ratios, effective vertical resolution
and cloud mask on an altitude grid. The archive starts in December 1997.

Access. The ARES REST API (:data:`API`) is open: no account or key is needed to list or
download. ``opticalproducts?fromDate=&toDate=&levels=2`` lists the products of a date
range with their metadata (station, wavelength, version, md5 checksum, handle PID), at
most :data:`RESULT_CAP` per answer, so a range that fills the cap is halved and listed
again. ``opticalproducts/id/<id>/downloads`` returns one file. Only quality-assured
Level 2 products are copied; Level 1 (not quality-assured, ~twice as many) is not.

Licence. The ACTRIS data policy licenses Level 2 data CC BY 4.0, and "recommends" CC BY
4.0 for legacy Level 2 data (EARLINET products from before ACTRIS ERIC); the files carry
no licence attribute of their own. Cite EARLINET/ACTRIS and the station's PI (``pi`` and
``data_originator`` on ``profile``).

Layout. The store is flat, with three dimensions, all written in one commit per month:

* ``profile`` -- one row per product (per wavelength and time, should a file hold more
  than one): ``time`` (measurement start, UTC) and ``time_end``, the station and its
  position, ``wavelength`` (as measured) and ``nominal_wavelength`` (from the product
  type, ``b0355`` is 355), the product and file identifiers (``product_id``,
  ``filename``, ``product_key``, ``pid``, ``version``, ``checksum``), the file's QC
  levels and method flags as published, and ``profile_level_start`` /
  ``profile_level_count``, the profile's rows on ``level``. Profiles are ordered by time,
  then station, then product.
* ``level`` -- one row per altitude of a profile: ``altitude`` (m above sea level) and
  every altitude-resolved variable of the file (``backscatter``, ``extinction``,
  ``lidarratio``, depolarisation ratios, their ``error_*``, ``vertical_resolution``,
  ``cloud_mask``), NaN where a product lacks the variable. Values are as published: the
  writer narrows a float64 column to float32 only when every value survives the cast.
* ``day`` -- one row per day with profiles: ``day_date``, ``day_start`` (first row on
  ``profile``) and ``day_count``. :func:`open_earlinet` reads only the days asked for.

Bookkeeping. A month is written once it has :func:`settled` (:data:`SETTLE_DAYS` after
its end) and is then listed in the store's ledger. Level 2 products keep arriving long
after that (quality control and re-processing run months to years behind; a June 2024
product was created in January 2026), so a provider built with ``refresh=True`` lists a
month again and appends only the products whose :func:`product_key` (the file name
without its version) the store does not hold yet. A newer version of a product already
stored is not re-read.
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Dict, Iterable, List

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

API = "https://api.actris-ares.eu/api/services/restapi"
STORE_PREFIX = "bkr/obs/earlinet.icechunk"
#: The first month with products in the archive.
FIRST_MONTH = "1997-12-01"
#: Data level copied.
LEVEL = 2
#: Products one listing answers with at most; a range that returns this many is split.
RESULT_CAP = 1000
#: Concurrent downloads from the API host.
WORKERS = 4
#: Days after a month's end before it is written. Level 2 products are quality-controlled
#: and uploaded in batches well after the measurement.
SETTLE_DAYS = 183
#: :meth:`EarlinetProvider.fetch`'s input for a settled month without products.
EMPTY_SOURCE = "empty:"
#: Name of the listing :meth:`EarlinetProvider.fetch` saves beside the files.
LISTING = "listing.json"

#: Global attributes kept on ``profile``, by the name stored.
GLOBAL_ATTRS = {
    "location": "station_location",
    "system": "system",
    "institution": "institution",
    "measurement_ID": "measurement_id",
    "PI": "pi",
    "PI_affiliation": "pi_affiliation",
    "Data_Originator": "data_originator",
    "data_processing_institution": "data_processing_institution",
    "processor_name": "processor_name",
    "processor_version": "processor_version",
    "scc_version": "scc_version",
    "evaluation_method": "evaluation_method",
    "resolution_evaluated": "resolution_evaluated",
    "input_parameters": "input_parameters",
    "comment": "comment",
    "hoi_system_ID": "hoi_system_id",
    "hoi_configuration_ID": "hoi_configuration_id",
    "__file_format_version": "file_format_version",
}
#: File variables that are coordinates or bookkeeping, not data.
_SKIP = {"time", "time_bounds", "altitude", "wavelength", "latitude", "longitude"}

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "measurement start, UTC"},
    "time_end": {"long_name": "measurement end, UTC"},
    "station_id": {"long_name": "EARLINET station code, e.g. pot"},
    "station_location": {"long_name": "station location as the file names it"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "station_altitude": {"units": "m", "long_name": "station altitude above sea level"},
    "wavelength": {"units": "nm", "long_name": "wavelength of the product, as measured"},
    "nominal_wavelength": {"units": "nm", "long_name": "wavelength named by the product type"},
    "product_type": {"long_name": "ARES product type, e.g. b0355, e0532"},
    "file_type": {"long_name": "b: backscatter product, e: extinction product"},
    "product_id": {"long_name": "ARES optical product id"},
    "filename": {"long_name": "ARES file name"},
    "product_key": {"long_name": "file name without its version, one per product"},
    "pid": {"long_name": "handle of this version of the product"},
    "version": {"long_name": "ARES version of the product"},
    "checksum": {"long_name": "md5 of the file as published"},
    "creation_date": {"long_name": "when ARES created this version, UTC"},
    "data_level": {"long_name": "ACTRIS data level"},
    "qc_version": {"long_name": "EARLINET quality control version applied"},
    "profile_level_start": {"long_name": "first row of this profile on the level dimension"},
    "profile_level_count": {"long_name": "rows of this profile on the level dimension"},
    "altitude": {"units": "m", "long_name": "height above sea level"},
    "day_date": {"long_name": "UTC day of this day's profiles (by measurement start)"},
    "day_start": {"long_name": "first row of this day on the profile dimension"},
    "day_count": {"long_name": "rows of this day on the profile dimension"},
}

STORE_ATTRS = {
    "title": "EARLINET / ACTRIS ARES Level 2 aerosol lidar optical profiles",
    "source": f"{API} (opticalproducts, level 2)",
    "references": "https://www.earlinet.org; https://data.actris.eu",
    "license": (
        "CC BY 4.0 under the ACTRIS data policy (Level 2; recommended for legacy Level 2 "
        "data). Acknowledge EARLINET/ACTRIS and the station PIs."
    ),
}

_VERSION_RE = re.compile(r"_v\d+(_qc\d+)?\.nc$")


def settled(month: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether :data:`SETTLE_DAYS` have passed since the end of ``month``."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    end = naive_utc(month).normalize().replace(day=1) + pd.offsets.MonthBegin(1)
    return now - end >= pd.Timedelta(SETTLE_DAYS, "D")


def product_key(filename: str) -> str:
    """A file name without its version: ``..._v03_qc04.nc`` becomes ``...``."""
    return _VERSION_RE.sub("", filename)


def _get_json(url: str):
    raw = read_bytes(url, retries=5, backoff=5.0, timeout=300.0)
    if raw is None:
        raise RuntimeError(f"earlinet: could not read {url}")
    return json.loads(raw)


def list_products(
    start: pd.Timestamp,
    end: pd.Timestamp,
    get_json: Callable[[str], list] | None = None,
    level: int = LEVEL,
) -> List[dict]:
    """Every product listed from day ``start`` to day ``end``, both included.

    A range whose answer reaches :data:`RESULT_CAP` is split in two and listed again; a
    single day that still fills it raises, since its listing would be incomplete.
    """
    get_json = get_json or _get_json
    start, end = naive_utc(start).normalize(), naive_utc(end).normalize()
    url = f"{API}/opticalproducts?fromDate={start:%Y-%m-%d}&toDate={end:%Y-%m-%d}&levels={level}"
    found = get_json(url)
    if len(found) < RESULT_CAP:
        return list(found)
    if start == end:
        raise RuntimeError(f"earlinet: {start:%Y-%m-%d} lists {len(found)} products, the cap")
    middle = start + (end - start) / 2
    middle = middle.normalize()
    return list_products(start, middle, get_json, level) + list_products(
        middle + pd.Timedelta(1, "D"), end, get_json, level
    )


def _api_time(text: str | None) -> pd.Timestamp:
    if not text:
        return pd.NaT
    return naive_utc(pd.Timestamp(text))


def month_products(
    month: pd.Timestamp, get_json: Callable[[str], list] | None = None
) -> List[dict]:
    """The latest version of each product whose measurement starts in ``month``."""
    first = naive_utc(month).normalize().replace(day=1)
    last = first + pd.offsets.MonthEnd(0)
    latest: Dict[str, dict] = {}
    for product in list_products(first, last, get_json):
        started = _api_time(product.get("Start Time"))
        if pd.isna(started) or not (first <= started < last + pd.Timedelta(1, "D")):
            continue
        key = product_key(product["Filename"])
        if key not in latest or product.get("Version", 0) > latest[key].get("Version", 0):
            latest[key] = product
    return sorted(latest.values(), key=lambda p: (p["Start Time"], p["Filename"]))


def download_url(product_id: int) -> str:
    """Where one product's file is downloaded from."""
    return f"{API}/opticalproducts/id/{product_id}/downloads"


def _md5(path: pathlib.Path) -> str:
    digest = hashlib.md5(usedforsecurity=False)  # noqa: S324 - ARES publishes md5 checksums.
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(2**20), b""):
            digest.update(block)
    return digest.hexdigest()


def _text(value) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return "" if value is None else str(value)


def _parse_attr_time(text: str) -> pd.Timestamp:
    try:
        return naive_utc(pd.Timestamp(text))
    except (ValueError, TypeError):
        return pd.NaT


def _nominal_wavelength(product_type: str) -> int:
    match = re.search(r"(\d{3,4})$", product_type or "")
    return int(match.group(1)) if match else -1


def _meta_columns(meta: dict) -> Dict[str, object]:
    station = meta.get("Station") or {}
    qc = meta.get("Quality Control Status") or {}
    product_type = _text(meta.get("Product Type"))
    return {
        "product_id": int(meta.get("ID", -1)),
        "filename": _text(meta.get("Filename")),
        "product_key": product_key(_text(meta.get("Filename"))),
        "pid": _text((meta.get("PID") or {}).get("pid")),
        "version": int(meta.get("Version") or 0),
        "checksum": _text(meta.get("Checksum")),
        "creation_date": _api_time(meta.get("Creation Date")),
        "product_type": product_type,
        "nominal_wavelength": _nominal_wavelength(product_type),
        "file_type": _text((meta.get("File Type") or {}).get("Code")),
        "data_level": int((meta.get("Level") or {}).get("Level") or LEVEL),
        "qc_version": _text(qc.get("Version Name")),
        "station_id": _text(station.get("ID")),
        "_api_latitude": float(station.get("Latitude", np.nan) or np.nan),
        "_api_longitude": float(station.get("Longitude", np.nan) or np.nan),
        "_api_altitude": float(station.get("Altitude", np.nan) or np.nan),
    }


def read_product(path: str | pathlib.Path, meta: dict) -> List[tuple[dict, dict]]:
    """One product file as ``(profile columns, level columns)`` per wavelength and time.

    Args:
        path: The NetCDF file (NetCDF-3 or NetCDF-4).
        meta: The product's entry in the API listing.

    Returns:
        For each profile, a mapping of scalar columns (API metadata, the file's global
        attributes of :data:`GLOBAL_ATTRS` and its per-profile variables) and a mapping
        of level columns (``altitude`` and every altitude-resolved variable).
    """
    with xr.open_dataset(path, decode_timedelta=False) as ds:
        ds = ds.load()
    base = _meta_columns(meta)
    for attr, name in GLOBAL_ATTRS.items():
        base[name] = _text(ds.attrs.get(attr, ""))
    if not base["station_id"]:
        base["station_id"] = _text(ds.attrs.get("station_ID", "")).upper()
    for name in ("latitude", "longitude", "station_altitude"):
        api = base[f"_api_{'altitude' if name == 'station_altitude' else name}"]
        value = float(ds[name].values) if name in ds.variables else np.nan
        base[name] = value if np.isfinite(value) else api
    for name in [k for k in base if k.startswith("_api_")]:
        del base[name]

    n_wave = ds.sizes.get("wavelength", 1)
    n_time = ds.sizes.get("time", 1)
    bounds = ds["time_bounds"].values if "time_bounds" in ds else None
    attr_start = _parse_attr_time(_text(ds.attrs.get("measurement_start_datetime")))
    attr_stop = _parse_attr_time(_text(ds.attrs.get("measurement_stop_datetime")))
    altitude = np.asarray(ds["altitude"].values)

    out = []
    for w in range(n_wave):
        for t in range(n_time):
            profile = dict(base)
            if n_time == 1 and not pd.isna(attr_start):
                start, stop = attr_start, attr_stop
            elif bounds is not None:
                start, stop = pd.Timestamp(bounds[t, 0]), pd.Timestamp(bounds[t, 1])
            else:
                start = stop = pd.Timestamp(ds["time"].values[t])
            profile["time"], profile["time_end"] = start, stop
            profile["wavelength"] = (
                float(ds["wavelength"].values[w]) if "wavelength" in ds.variables else np.nan
            )
            levels: Dict[str, np.ndarray] = {"altitude": altitude}
            for name, var in ds.data_vars.items():
                if name in _SKIP or var.dtype.kind not in "iuf":
                    continue
                dims = var.dims
                index = {
                    d: (w if d == "wavelength" else t) for d in dims if d in ("wavelength", "time")
                }
                if not set(dims) <= {"wavelength", "time", "altitude", "nv"}:
                    logger.debug(f"earlinet: skipped {name} with dims {dims}")
                    continue
                values = var.isel(index).values if index else var.values
                if "altitude" in dims:
                    levels[name] = np.asarray(values)
                elif "nv" in dims:
                    profile[f"{name}_bottom"], profile[f"{name}_top"] = values[0], values[1]
                else:
                    profile[name] = np.asarray(values).item()
            out.append((profile, levels))
    return out


def month_table(products: List[tuple[dict, dict]], month: str) -> xr.Dataset:
    """A month's profiles, on ``row`` (profiles) and ``lrow`` (their levels).

    Profiles are ordered by time, station and file name. ``row_level_start`` is relative
    to the month's first level row; :func:`to_dataset` makes it absolute.
    """
    order = sorted(
        range(len(products)),
        key=lambda i: (
            products[i][0]["time"],
            products[i][0]["station_id"],
            products[i][0]["filename"],
        ),
    )
    profiles = [products[i][0] for i in order]
    levels = [products[i][1] for i in order]
    frame = pd.DataFrame(profiles)
    counts = np.array([len(lv["altitude"]) for lv in levels], dtype="int64")
    starts = (
        np.concatenate([[0], np.cumsum(counts)[:-1]]).astype("int64") if len(counts) else counts
    )
    data = {}
    for column in frame.columns:
        series = frame[column]
        if column in ("time", "time_end", "creation_date"):
            data[column] = ("row", pd.to_datetime(series).to_numpy("datetime64[ns]"))
        elif series.map(lambda v: isinstance(v, str)).all():
            data[column] = ("row", series.to_numpy(dtype=object))
        else:
            values = series.to_numpy()
            if values.dtype == object:
                values = pd.to_numeric(series, errors="coerce").to_numpy("float64")
            data[column] = ("row", values)
    data["row_level_start"] = ("row", starts)
    data["row_level_count"] = ("row", counts)
    names: List[str] = []
    for lv in levels:
        names += [n for n in lv if n not in names]
    total = int(counts.sum())
    for name in names:
        dtypes = [lv[name].dtype for lv in levels if name in lv]
        dtype = np.result_type(*dtypes)
        if dtype.kind in "iu" and len(dtypes) != len(levels):
            dtype = np.dtype("float64")
        filled = np.full(total, np.nan if dtype.kind == "f" else 0, dtype=dtype)
        for lv, a, n in zip(levels, starts, counts):
            if name in lv:
                filled[a : a + n] = lv[name]
        data[name] = ("lrow", filled)
    ds = xr.Dataset(data)
    ds.attrs["earlinet_month"] = month
    return ds


def to_dataset(table: xr.Dataset, profile_start: int, level_start: int, first: bool) -> xr.Dataset:
    """A :func:`month_table` in the store's layout.

    Args:
        table: The month.
        profile_start: The store's length on ``profile``.
        level_start: The store's length on ``level``.
        first: Whether this is the store's first write (store attributes are set).
    """
    ds = table.rename({"row": "profile", "lrow": "level"})
    ds = ds.rename(
        {"row_level_start": "profile_level_start", "row_level_count": "profile_level_count"}
    )
    ds["profile_level_start"] = ds["profile_level_start"] + level_start
    days = pd.to_datetime(ds["time"].values).floor("D").to_numpy("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    ds["day_date"] = ("day", day_dates)
    ds["day_start"] = ("day", (profile_start + day_first).astype("int64"))
    ds["day_count"] = ("day", day_counts.astype("int64"))
    ds.attrs = dict(STORE_ATTRS) if first else {}
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def _stored(repo: icechunk.Repository) -> tuple[int, int, set[str]]:
    """The store's lengths on ``profile`` and ``level`` and its product keys."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return 0, 0, set()
    if "product_key" not in group:
        return 0, 0, set()
    keys = {str(k) for k in group["product_key"][:]}
    return int(group["product_key"].shape[0]), int(group["altitude"].shape[0]), keys


class EarlinetProvider(BaseProvider):
    """One month of EARLINET Level 2 optical products into ``bkr/obs/earlinet.icechunk``.

    Args:
        config: The configuration; defaults to the process-wide one.
        refresh: List an already written month again and append only the products the
            store does not hold yet.
    """

    name = "earlinet"
    append_dim = "profile"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True
    workers = WORKERS

    def __init__(self, config=None, refresh: bool = False):
        """A provider; with ``refresh``, written months are listed again for new products."""
        super().__init__(config=config)
        self.refresh = refresh

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months not in the store's ledger (every month with :attr:`refresh`)."""
        if self.refresh:
            return list(desired)
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m}" not in done]

    def _download(self, product: dict, temp_dir: pathlib.Path) -> pathlib.Path | None:
        """One product file, checked against its md5; None if it never matches."""
        dest = temp_dir / product["Filename"]
        url = download_url(int(product["ID"]))
        for attempt in (1, 2):
            path = download_one(url, dest, retries=5, backoff=5.0, overwrite=True, timeout=300)
            if path is None:
                raise RuntimeError(f"{self.name}: could not download {url}")
            expected = (product.get("Checksum") or "").lower()
            if not expected or _md5(path) == expected:
                return path
            if attempt == 2:
                logger.warning(f"{self.name}: {product['Filename']} fails its md5; skipped")
                path.unlink(missing_ok=True)
        return None

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The month's listing and the files of its products not yet stored.

        Returns:
            ``[listing, file, ...]``; :data:`EMPTY_SOURCE` for a settled month with
            nothing new; nothing for a month that has not settled.
        """
        month = naive_utc(it).normalize().replace(day=1)
        if not settled(month):
            logger.debug(f"{self.name}: {month:%Y-%m} has not settled yet")
            return []
        temp_dir = pathlib.Path(temp_dir or self.config.data_dir / "earlinet")
        temp_dir.mkdir(parents=True, exist_ok=True)
        products = month_products(month)
        _, _, stored_keys = _stored(self.get_icechunk_repo())
        new = [p for p in products if product_key(p["Filename"]) not in stored_keys]
        logger.info(
            f"{self.name}: {len(products)} product(s) listed for {month:%Y-%m}, "
            f"{len(new)} not stored yet"
        )
        if not new:
            return [EMPTY_SOURCE]
        listing = temp_dir / LISTING
        listing.write_text(json.dumps(new))
        with ThreadPoolExecutor(self.workers) as pool:
            paths = [p for p in pool.map(lambda p: self._download(p, temp_dir), new) if p]
        return [str(listing), *map(str, paths)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Read every downloaded product into a :func:`month_table`."""
        month = f"{naive_utc(it):%Y-%m}"
        if input_files == [EMPTY_SOURCE]:
            ds = xr.Dataset()
            ds.attrs["earlinet_month"] = month
            return ds
        listing = {p["Filename"]: p for p in json.loads(pathlib.Path(input_files[0]).read_text())}
        products: List[tuple[dict, dict]] = []
        for path in input_files[1:]:
            meta = listing[pathlib.Path(path).name]
            try:
                products += read_product(path, meta)
            except (OSError, ValueError, KeyError) as exc:
                logger.warning(f"{self.name}: skipped unreadable {pathlib.Path(path).name}: {exc}")
        if not products:
            ds = xr.Dataset()
            ds.attrs["earlinet_month"] = month
            return ds
        table = month_table(products, month)
        logger.info(
            f"{self.name}: {table.sizes['row']} profile(s), {table.sizes['lrow']} level(s) "
            f"for {month}"
        )
        return table

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the month's profiles, levels and day index, with the ledger.

        A refresh of a month already in the ledger is recorded under ``<month>@<now>``.

        Returns:
            True if profiles were written.
        """
        month = processed.attrs["earlinet_month"]
        done = multidim.ledger(repo)
        partition = month
        if month in done:
            partition = f"{month}@{pd.Timestamp.now(tz='UTC'):%Y%m%dT%H%M%S}"
        if processed.sizes.get("row", 0) == 0:
            if done and month not in done:
                multidim.mark_written(repo, month, label=self.name)
                logger.info(f"{self.name}: {month} has no products; recorded as empty")
            return False
        profiles, levels, _ = _stored(repo)
        ds = to_dataset(processed, profiles, levels, first=profiles == 0)
        return multidim.append_partition(repo, ds, partition, label=self.name)


def open_earlinet(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    wavelength: int | Iterable[int] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Profiles starting between two times, with their levels.

    Only the days that hold such profiles are read, through the ``day`` index.

    Args:
        start: First measurement start, UTC, inclusive.
        end: Last measurement start, UTC, exclusive.
        bbox: Keep only stations inside ``(west, south, east, north)``, degrees.
        wavelength: Keep only these nominal wavelengths, nm (``355``, ``[355, 532]``).
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset with the selected ``profile`` rows, ordered by time, and their
        ``level`` rows; ``profile_level_start`` points into the returned ``level``.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(group["day_start"][:])[wanted]
    count = np.asarray(group["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    profile_vars = [n for n, v in store.data_vars.items() if v.dims == ("profile",)]
    level_vars = [n for n, v in store.data_vars.items() if v.dims == ("level",)]
    profiles = store[profile_vars].isel(profile=rows).load()
    times = profiles["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = profiles["latitude"].values, profiles["longitude"].values
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    if wavelength is not None:
        wanted_w = [wavelength] if isinstance(wavelength, int) else list(wavelength)
        keep &= np.isin(profiles["nominal_wavelength"].values, wanted_w)
    profiles = profiles.isel(profile=np.flatnonzero(keep))
    profiles = profiles.isel(profile=np.argsort(profiles["time"].values, kind="stable"))
    starts = profiles["profile_level_start"].values.astype("int64")
    counts = profiles["profile_level_count"].values.astype("int64")
    level_rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(starts, counts)]
        or [np.array([], "int64")]
    )
    levels = store[level_vars].isel(level=level_rows).load()
    new_starts = (
        np.concatenate([[0], np.cumsum(counts)[:-1]]).astype("int64") if len(counts) else counts
    )
    profiles["profile_level_start"] = ("profile", new_starts)
    return xr.merge([profiles, levels], combine_attrs="override")


__all__ = [
    "API",
    "EarlinetProvider",
    "FIRST_MONTH",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "list_products",
    "month_products",
    "month_table",
    "open_earlinet",
    "product_key",
    "read_product",
    "settled",
    "to_dataset",
]

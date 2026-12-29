"""JPSS CrIS full-spectral-resolution SDR radiances and geolocation, referenced in place.

``bkr/polar/jpss_cris_fsr_<sat>.icechunk`` (``n20``, ``n21``, ``snpp``) holds Icechunk chunk
references (no radiance is copied) into NOAA's NODD products
``s3://noaa-nesdis-<sat>-pds/CrIS-FS-SDR/`` (the SDR: calibrated, apodised-free full-resolution
radiance spectra) and ``CrIS-SDR-GEO/`` (its geolocation). NODD keeps both products without a
rolling deletion (the AWS Open Data registry lists them among the JPSS products provided
continually), so the references do not go stale. The buckets are public and read anonymously.

Layout. A source granule is 32 s, four 8 s scans, each of 30 fields of regard (``for``) of
3 x 3 fields of view (``fov``, nine detectors). Granules are stacked on a leading ``granule``
dimension whose value is the granule start. Every array of an SDR granule's ``All_Data`` group
and of its geolocation granule is kept raw, one chunk per granule, with the names the files use::

    ES_RealLW / ES_RealMW / ES_RealSW         (granule, scan, for, fov, wn_lw|wn_mw|wn_sw)
    ES_ImaginaryLW / MW / SW, ES_NEdNLW / MW / SW      same shape (the radiance, its imaginary
                                              part and the noise-equivalent radiance)
    QF1_SCAN_CRISSDR, QF2..QF4_CRISSDR, ES_ZPD*, SDRFringeCount, DS_*, ICT_*, laser wavelengths
                                              quality flags and calibration diagnostics
    Latitude, Longitude, Height, SatelliteZenithAngle, SatelliteAzimuthAngle, SatelliteRange,
    SolarZenithAngle, SolarAzimuthAngle       (granule, scan, for, fov) from the GEO granule
    FORTime, StartTime, MidTime, SCPosition, SCVelocity, SCAttitude, ...

``wn_lw`` (717 points, 648.75-1096.25 cm-1), ``wn_mw`` (869, 1208.75-1751.25) and ``wn_sw``
(637, 2153.75-2551.25) are the documented 0.625 cm-1 grids of the FSR bands including their guard
channels; they are written as coordinates. Radiance units are mW m-2 sr-1 cm-1. Raw IDPS
missing-value codes are kept (``-999.9`` not applicable ... ``-999.3`` value does not exist,
``-999.2`` SOUB). Index variables ride on the same dimension: ``granule_stop``, ``orbit``,
``sdr_name``/``geo_name``, ``sdr_created``/``geo_created`` and the granule's own processing
metadata (software/algorithm/granule version, quality summary, percent missing).

An SDR granule is referenced only together with its GEO granule (same start, end and orbit).
Every other key in the listing is recorded, one row per key and with no cap, in the ``skipped``
group (``key``, ``product``, ``day``, ``size``, ``reason``) in the same commit as its day.
Reasons: ``sdr_without_geo``, ``geo_without_sdr``, ``legacy_no_geo`` (the legacy 8-minute SDR),
``superseded_duplicate`` (an older copy, or the loser of a tie on creation time, which goes to
the full path), ``unreadable``, ``unsupported_layout`` (an array stored contiguous or compact
rather than as one gzip+shuffle chunk, which references cannot express), ``unrecognised_name``,
``newer_version_unapplied`` and ``placeholder``. A granule whose HDF5 structure (array set,
shape, dtype, fill) or product (``CrIS-FS-SDR``/``CrIS-SDR-GEO``, four scans) differs from the
store's stops the run (:class:`FormatChanged`) instead of being mixed in; the IDPS algorithm and
software versions are kept per granule, since they change over the archive with the layout.

The main ``granule`` axis is only ever appended to, oldest day first, and never reordered. A day
is recorded in ``days_written`` with its counts and a fingerprint of its listing in ``day_info``.
Each run lists the last few recorded days again: granules that appeared late for a written day,
and days older than the tail that were never recorded (gaps), go to a new sibling group
``late/<day>_<n>`` with its own time-sorted axis, in their own commit, and are logged. A lost
commit race re-reads the store and starts the day again with a jittered pause. A day is built in
slices of ``SLICE_GRANULES`` granules, so memory is bounded by one slice of references plus the
session's pending manifests (measured peak RSS 670 MB for a full
2700-granule day at 8 workers). Source reads retry on 429,
5xx and timeouts with full-jitter backoff, never on 404, and the client has a generic user agent
and explicit timeouts. ``--verify N`` compares sampled granules with h5py and checks the counts.

Archive notes (sampled 2022-2026, all three satellites): the HDF5 structure of both products is
identical throughout (only the IDPS algorithm and software versions change). NOAA-20 days before
2022-11-07 hold only a legacy 8-minute SDR product with no geolocation granules, which this
store leaves unpaired, and that product continues in parallel (180 files a day) until
2023-06-08; NOAA-21 starts 2023-05-11 and Suomi NPP ends 2025-12-23. On Suomi NPP one whole band is
fill: the mid-wave band until the outage of 2023-08-14 to 2023-09-06, the long-wave band after it.

Source: https://registry.opendata.aws/noaa-jpss/. The files carry the notice "These data were
produced by NOAA and are not subject to copyright protection in the United States ... CC0-1.0".
NOAA data disseminated through NODD are open to the public and can be used as desired; NOAA
requests attribution for unaltered data and that no endorsement is stated or implied.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import functools
import hashlib
import io
import json
import multiprocessing
import random
import re
import sys
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Sequence

import numpy as np
import obstore
import xarray as xr
from loguru import logger

from planetary_datasets.common.ref_checksums import checksum_time, listing_time
from planetary_datasets.config import Config, get_config
from planetary_datasets.providers.virtualized.efire_viirs import (
    _metadata,
    _RangedFile,
    _text,
    _timestamp,
)

#: Satellite -> (name, filename code).
SATELLITES = {"n20": ("NOAA-20", "j01"), "snpp": ("Suomi NPP", "npp"), "n21": ("NOAA-21", "j02")}
SOURCE_REGION = "us-east-1"
STORE_ROOT = "bkr/polar"
SDR_PREFIX = "CrIS-FS-SDR"
GEO_PREFIX = "CrIS-SDR-GEO"
SDR_GROUP = "All_Data/CrIS-FS-SDR_All"
GEO_GROUP = "All_Data/CrIS-SDR-GEO_All"
SDR_META = "Data_Products/CrIS-FS-SDR/CrIS-FS-SDR_Gran_0"
_sleep = time.sleep
#: Days before this are placeholder objects (``CrIS-FS-SDR/1958/01/01``), never data.
FIRST_REAL_DAY = dt.date(2011, 10, 1)
LEDGER_ATTR = "days_written"
DAY_INFO_ATTR = "day_info"
LATE_ATTR = "late_groups"
LATE_PREFIX = "late"
SKIP_GROUP = "skipped"
#: SDR files at least this large without a GEO pair are the legacy 8-minute product.
LEGACY_MIN_BYTES = 100_000_000
#: Days re-listed on each run, so objects that arrive late are noticed.
RECHECK_DAYS = 7
#: Granules whose references are held in memory at once while a day is built.
SLICE_GRANULES = 500
#: Requests in flight for one file's metadata, source-read retries and lost-race retries.
FETCH_THREADS = 4
RETRIES = 5
CONFLICT_RETRIES = 5
#: Start method of the worker processes; spawn is safe next to the Rust runtimes.
MP_START_METHOD = "spawn"
BACKOFF_BASE = 0.5
BACKOFF_CAP = 30.0
USER_AGENT = "planetary-datasets (jpss cris fsr references)"
CLIENT_TIMEOUT = "60s"
CONNECT_TIMEOUT = "10s"
SDR_PRODUCT_GROUP = "Data_Products/CrIS-FS-SDR"
GEO_PRODUCT_GROUP = "Data_Products/CrIS-SDR-GEO"
EXPECTED_SDR_PRODUCT = "CrIS-FS-SDR/SDR"
EXPECTED_GEO_PRODUCT = "CrIS-SDR-GEO/GEO"
#: A granule has four scan slots; a partial one has fewer real scans and pads the rest with fill.
EXPECTED_SCANS = 4
CAVEATS = {
    "snpp": (
        "One whole band is fill (-999.3) in every granule: the mid-wave band (ES_*MW) from the "
        "start until the outage of 2023-08-14 to 2023-09-06, the long-wave band (ES_*LW) after "
        "it. Check the band before use."
    )
}
#: Manifest rows per split along ``granule``: a day's granules, a little over.
MANIFEST_GRANULES = 2800
WORKERS = 8
#: Bytes per block while reading a granule's HDF5 metadata, and read rounds allowed.
BLOCK = 1 << 14
ROUNDS = 64
#: Blocks fetched up front from the start and the end of a file: its object headers sit
#: there, and the chunk indexes they point to follow in one more round.
HEAD_BLOCKS = 4
TAIL_BLOCKS = 12
LICENSE = (
    "NOAA data disseminated through NODD are open to the public and can be used as desired. "
    "The source files state: These data were produced by NOAA and are not subject to copyright "
    "protection in the United States; NOAA waives any potential copyright and related rights "
    "worldwide through the Creative Commons Zero 1.0 Universal Public Domain Dedication (CC0-1.0)."
)
ATTRIBUTION = (
    "NOAA NESDIS / JPSS Interface Data Processing Segment (IDPS) CrIS SDR, via the NOAA Open "
    "Data Dissemination program. NOAA requests attribution for unaltered data. Not endorsed by "
    "or affiliated with NOAA."
)
NOTE = (
    "Chunk references into NOAA's NODD bucket; no radiance is copied. One chunk per granule "
    "and array. Raw IDPS missing-value codes are kept (-999.9 not applicable, -999.8 missing, "
    "-999.7 off-board, -999.6 off-ground, -999.5 error, -999.4 ELINT, -999.3 value does not "
    "exist, -999.2 SOUB)."
)

#: Size of each named dimension of the source arrays.
DIM_SIZES = {
    "scan": 4,
    "for": 30,
    "fov": 9,
    "band": 3,
    "pair": 2,
    "xyz": 3,
    "wn_lw": 717,
    "wn_mw": 869,
    "wn_sw": 637,
}
#: Wavenumber grids (first, last) in cm-1 of the three FSR bands, 0.625 cm-1 apart.
WAVENUMBERS = {
    "wn_lw": (648.75, 1096.25),
    "wn_mw": (1208.75, 1751.25),
    "wn_sw": (2153.75, 2551.25),
}
_SPECTRA = {
    f"{kind}{band}": ("scan", "for", "fov", f"wn_{band.lower()}")
    for kind in ("ES_Real", "ES_Imaginary", "ES_NEdN")
    for band in ("LW", "MW", "SW")
}
_PER_BAND = ("scan", "for", "fov", "band")
#: Name -> dimensions of every array kept from an SDR granule.
SDR_ARRAYS: dict[str, tuple[str, ...]] = {
    **_SPECTRA,
    "ES_RDRImpulseNoise": _PER_BAND,
    "ES_ZPDAmplitude": _PER_BAND,
    "ES_ZPDFringeCount": _PER_BAND,
    "QF3_CRISSDR": _PER_BAND,
    "QF4_CRISSDR": _PER_BAND,
    "SDRFringeCount": _PER_BAND,
    "DS_SpectralStability": ("scan", "pair", "fov", "band"),
    "DS_WindowSize": ("scan", "pair", "fov", "band"),
    "ICT_SpectralStability": ("scan", "pair", "fov", "band"),
    "ICT_WindowSize": ("scan", "pair", "fov", "band"),
    "DS_Symmetry": ("scan", "fov", "band"),
    "QF2_CRISSDR": ("scan", "fov", "band"),
    "ICT_TemperatureConsistency": ("scan",),
    "MeasuredLaserWavelength": ("scan",),
    "MonitoredLaserWavelength": ("scan",),
    "ResamplingLaserWavelength": ("scan",),
    "QF1_SCAN_CRISSDR": ("scan",),
    "ICT_TemperatureStability": ("scan", "pair"),
    "NumberOfValidPRTTemps": ("scan", "pair"),
}
_FOV = ("scan", "for", "fov")
#: Name -> dimensions of every array kept from a geolocation granule.
GEO_ARRAYS: dict[str, tuple[str, ...]] = {
    **{
        name: _FOV
        for name in (
            "Height",
            "Latitude",
            "Longitude",
            "SatelliteAzimuthAngle",
            "SatelliteRange",
            "SatelliteZenithAngle",
            "SolarAzimuthAngle",
            "SolarZenithAngle",
        )
    },
    "FORTime": ("scan", "for"),
    "MidTime": ("scan",),
    "StartTime": ("scan",),
    "PadByte1": ("scan",),
    "QF1_CRISSDRGEO": ("scan",),
    "SCAttitude": ("scan", "xyz"),
    "SCPosition": ("scan", "xyz"),
    "SCVelocity": ("scan", "xyz"),
}
UNITS = {
    **{k: "mW m-2 sr-1 cm-1" for k in _SPECTRA},
    "Latitude": "degrees_north",
    "Longitude": "degrees_east",
    "Height": "m",
    "SatelliteRange": "m",
    "SatelliteZenithAngle": "degrees",
    "SatelliteAzimuthAngle": "degrees",
    "SolarZenithAngle": "degrees",
    "SolarAzimuthAngle": "degrees",
    "FORTime": "microseconds (IET, epoch 1958-01-01)",
    "StartTime": "microseconds (IET, epoch 1958-01-01)",
    "MidTime": "microseconds (IET, epoch 1958-01-01)",
}
#: Per-granule metadata read from the SDR granule's ``Gran_0`` attributes: name -> (attribute,
#: dtype). Strings are kept as text, the rest as numbers.
GRANULE_META = {
    "granule_id": ("N_Granule_ID", str),
    "granule_version": ("N_Granule_Version", str),
    "algorithm_version": ("N_Algorithm_Version", str),
    "software_version": ("N_Software_Version", str),
    "flight_software_version": ("N_Instrument_Flight_SW_Version", "int32"),
    "ascending": ("Ascending/Descending_Indicator", "uint8"),
    "n_scans": ("N_Number_Of_Scans", "int32"),
    "percent_missing": ("N_Percent_Missing_Data", "float32"),
    "percent_erroneous": ("N_Percent_Erroneous_Data", "float32"),
}
_NAME = re.compile(
    r"^(?P<prod>SCRIF|GCRSO)_(?P<sat>[a-z0-9]+)_d(?P<day>\d{8})_t(?P<start>\d{7})_e(?P<stop>\d{7})"
    r"_b(?P<orbit>\d+)_c(?P<created>\d+)_\w+_ops\.h5$"
)


class FormatChanged(RuntimeError):
    """A granule's HDF5 structure or product differs from the one the store was made with."""


class UnsupportedLayout(ValueError):
    """An array is stored in a layout references cannot express (contiguous or compact)."""


def store_prefix(satellite: str) -> str:
    """Store location of one satellite, relative to the configured bucket."""
    return f"{STORE_ROOT}/jpss_cris_fsr_{satellite}.icechunk"


def bucket(satellite: str) -> str:
    """The NODD bucket of ``satellite``."""
    return f"noaa-nesdis-{satellite}-pds"


def source(satellite: str) -> tuple[str, Any]:
    """URL prefix the references point at, and an anonymous object store reading it.

    The client has a generic user agent and explicit timeouts, so a stalled read fails (and is
    retried) instead of hanging.
    """
    url = f"s3://{bucket(satellite)}"
    return url, obstore.store.from_url(
        url,
        region=SOURCE_REGION,
        skip_signature=True,
        client_options={
            "user_agent": USER_AGENT,
            "timeout": CLIENT_TIMEOUT,
            "connect_timeout": CONNECT_TIMEOUT,
        },
    )


def open_store(config: Config, satellite: str, create: bool = True):
    """The store's repository, with the satellite's bucket as a virtual chunk container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        store_prefix(satellite),
        virtual_buckets=[f"s3://{bucket(satellite)}"],
        split_size=MANIFEST_GRANULES,
        split_dim="granule",
        source_region=SOURCE_REGION,
        config=config,
        create=create,
    )


# ----------------------------------------------------------------------------- retries


_TRANSIENT = re.compile(
    r"\b(429|500|502|503|504)\b|timed? ?out|timeout|connection (closed|reset|refused)"
    r"|SlowDown|temporar|dispatch failure|error sending request|IncompleteMessage",
    re.IGNORECASE,
)


def is_transient(exc: BaseException) -> bool:
    """Whether a source read error is worth retrying: 429, 5xx, timeouts, dropped connections.

    A missing object (404) and any other client error are not.
    """
    if isinstance(exc, obstore.exceptions.NotFoundError):
        return False
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return True
    if isinstance(exc, (obstore.exceptions.BaseError, OSError)):
        return bool(_TRANSIENT.search(str(exc)))
    return False


def full_jitter(attempt: int) -> float:
    """Seconds to wait before retry ``attempt``: uniform in ``[0, min(cap, base * 2**attempt)]``."""
    return random.uniform(0, min(BACKOFF_CAP, BACKOFF_BASE * 2**attempt))


def retrying(call, *args, **kwargs):
    """``call(*args, **kwargs)``, retried with full-jitter backoff while the error is transient."""
    for attempt in range(RETRIES):
        try:
            return call(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001 - classified by is_transient
            if attempt == RETRIES - 1 or not is_transient(exc):
                raise
            logger.warning(f"retrying after {type(exc).__name__}: {str(exc)[:120]}")
            _sleep(full_jitter(attempt))


# ----------------------------------------------------------------------------- listing


def _children(store, prefix: str) -> list[str]:
    listed = retrying(obstore.list_with_delimiter, store, prefix=prefix)
    return sorted(p.rstrip("/").rsplit("/", 1)[-1] for p in listed["common_prefixes"])


def all_days(store, product: str = SDR_PREFIX) -> list[dt.date]:
    """Every day ``product`` has a folder for, placeholders included."""
    days = []
    for year in _children(store, f"{product}/"):
        for month in _children(store, f"{product}/{year}/"):
            for day in _children(store, f"{product}/{year}/{month}/"):
                try:
                    days.append(dt.date(int(year), int(month), int(day)))
                except ValueError:
                    continue
    return sorted(days)


def available_days(store) -> list[dt.date]:
    """Real days of the SDR product: the bogus 1958 placeholder folder is left out."""
    return [d for d in all_days(store) if d >= FIRST_REAL_DAY]


def _list_timed(store, product: str, day: dt.date) -> list[tuple[str, int, dt.datetime]]:
    """``(key, size, last_modified)`` of every object of ``product`` on ``day``."""
    folder = f"{product}/{day:%Y/%m/%d}/"

    def go():
        return [
            (i["path"], int(i["size"]), i["last_modified"])
            for batch in obstore.list(store, prefix=folder)
            for i in batch
        ]

    return retrying(go)


def _list(store, product: str, day: dt.date) -> list[tuple[str, int]]:
    return [(key, size) for key, size, _ in _list_timed(store, product, day)]


def placeholder_rows(store) -> list[tuple[str, str, str, int, str]]:
    """Rows ``(key, product, day, size, "placeholder")`` of every object in a placeholder folder."""
    rows = []
    for product, label in ((SDR_PREFIX, "sdr"), (GEO_PREFIX, "geo")):
        for day in (d for d in all_days(store, product) if d < FIRST_REAL_DAY):
            rows += [
                (key, label, day.isoformat(), size, "placeholder")
                for key, size in _list(store, product, day)
            ]
    return rows


@dataclass
class DayPlan:
    """What a day's listing holds: the paired granules and every key left out, with reasons."""

    paired: list[tuple[str, str, str, int, int]]
    skipped: list[tuple[str, str, str, int, str]]
    fingerprint: str
    listed_at: dt.datetime | None = None


def _group(items: list[tuple[str, int]]):
    """Group listed objects by granule identity; newest creation wins, ties go to the path."""
    groups: dict[tuple[str, str, str], list[tuple[str, str, int]]] = {}
    unrecognised = []
    for key, size in items:
        match = _NAME.match(key.rsplit("/", 1)[-1])
        if match is None:
            unrecognised.append((key, size))
            continue
        identity = (match["day"] + match["start"], match["stop"], match["orbit"])
        groups.setdefault(identity, []).append((match["created"], key, size))
    winners, losers = {}, []
    for identity, found in groups.items():
        found.sort()
        winners[identity] = found[-1][1:]
        losers += [(key, size) for _, key, size in found[:-1]]
    return winners, losers, unrecognised


def day_plan(store, day: dt.date) -> DayPlan:
    """List ``day`` and decide every object: paired granule or a skipped key with its reason.

    Reasons: ``superseded_duplicate`` (an older or tie-losing copy of a granule),
    ``sdr_without_geo``, ``legacy_no_geo`` (an SDR without geolocation that is a legacy
    8-minute file), ``geo_without_sdr`` and ``unrecognised_name``.
    """
    stamp = listing_time()  # just before listing; raised below to the newest object listed
    sdr_timed = _list_timed(store, SDR_PREFIX, day)
    geo_timed = _list_timed(store, GEO_PREFIX, day)
    sdr_items = [(key, size) for key, size, _ in sdr_timed]
    geo_items = [(key, size) for key, size, _ in geo_timed]
    listed_at = checksum_time(max([stamp, *(checksum_time(m) for *_, m in sdr_timed + geo_timed)]))
    sdr, sdr_lost, sdr_odd = _group(sdr_items)
    geo, geo_lost, geo_odd = _group(geo_items)
    iso = day.isoformat()
    skipped = [(k, "sdr", iso, s, "superseded_duplicate") for k, s in sdr_lost]
    skipped += [(k, "geo", iso, s, "superseded_duplicate") for k, s in geo_lost]
    skipped += [(k, "sdr", iso, s, "unrecognised_name") for k, s in sdr_odd]
    skipped += [(k, "geo", iso, s, "unrecognised_name") for k, s in geo_odd]
    paired = []
    for identity in sorted(sdr):
        key, size = sdr[identity]
        if identity in geo:
            paired.append((identity[0], key, geo[identity][0], size, geo[identity][1]))
        else:
            reason = "legacy_no_geo" if size >= LEGACY_MIN_BYTES else "sdr_without_geo"
            skipped.append((key, "sdr", iso, size, reason))
    for identity in sorted(geo):
        if identity not in sdr:
            skipped.append((geo[identity][0], "geo", iso, geo[identity][1], "geo_without_sdr"))
    text = json.dumps(sorted(sdr_items + geo_items))
    return DayPlan(paired, skipped, hashlib.sha256(text.encode()).hexdigest()[:16], listed_at)


# ----------------------------------------------------------------------------- structure


def signature(file, group: str, arrays: dict[str, tuple[str, ...]]) -> dict[str, list]:
    """Structure of the arrays of ``group`` an open HDF5 ``file`` holds, as comparable lists.

    Raises:
        FormatChanged: An array is missing, the group holds an array this module does not know,
            or an array is not the shape this module was written for.
        UnsupportedLayout: An array is not one gzip+shuffle chunk (a contiguous or compact
            array cannot be referenced with the same codecs, so the granule is refused).
    """
    import h5py

    names = {n for n, o in file[group].items() if isinstance(o, h5py.Dataset)}
    if names != set(arrays):
        raise FormatChanged(
            f"{group}: arrays differ (extra {sorted(names - set(arrays))}, "
            f"missing {sorted(set(arrays) - names)})"
        )
    found = {}
    for name, dims in arrays.items():
        dataset = file[group][name]
        expected = tuple(DIM_SIZES[d] for d in dims)
        if tuple(dataset.shape) != expected:
            raise FormatChanged(f"{group}/{name}: shape {dataset.shape}, expected {expected}")
        if (
            dataset.chunks is None
            or tuple(dataset.chunks) != expected
            or dataset.compression != "gzip"
            or not dataset.shuffle
        ):
            raise UnsupportedLayout(
                f"{group}/{name}: chunks {dataset.chunks}, {dataset.compression}, shuffle "
                f"{dataset.shuffle}; need one gzip+shuffle chunk"
            )
        found[name] = [list(dims), np.dtype(dataset.dtype).str, float(dataset.fillvalue)]
    return found


def layout_digest(sdr: dict, geo: dict, product: Sequence[str] = ()) -> str:
    """Short digest of the structures of a granule's two files and the products they belong to."""
    text = json.dumps([sdr, geo, list(product)], sort_keys=True)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


# ----------------------------------------------------------------------------- virtual


@functools.lru_cache(maxsize=None)
def _array_metadata(shape: tuple, chunks: tuple, dtype: str, fill: float, shuffle: bool):
    """Zarr metadata of a one-granule array; the same for every granule, so built once."""
    return _metadata(shape, chunks, np.dtype(dtype), fill, shuffle)


def _references(dataset: Any, url: str):
    """``dataset`` (an h5py dataset of gzip chunks) as one granule of chunk references."""
    from virtualizarr.manifests import ChunkManifest, ManifestArray

    if dataset.compression != "gzip" or dataset.chunks is None:
        raise UnsupportedLayout(f"{dataset.name}: not gzip-chunked")
    chunks = tuple(dataset.chunks)
    entries = {}
    for i in range(dataset.id.get_num_chunks()):
        info = dataset.id.get_chunk_info(i)
        if info.filter_mask:
            raise UnsupportedLayout(f"{dataset.name}: chunk {info.chunk_offset} skips a filter")
        index = ".".join(str(o // c) for o, c in zip(info.chunk_offset, chunks))
        entries[f"0.{index}"] = {"path": url, "offset": info.byte_offset, "length": info.size}
    meta = _array_metadata(
        tuple(dataset.shape),
        chunks,
        np.dtype(dataset.dtype).str,
        dataset.fillvalue.item(),
        bool(dataset.shuffle),
    )
    grid = (1, *(-(-n // c) for n, c in zip(dataset.shape, chunks)))
    return ManifestArray(chunkmanifest=ChunkManifest(entries, shape=grid), metadata=meta)


def _attr(value: Any) -> Any:
    value = _text(value)
    if isinstance(value, np.ndarray):
        value = value.ravel()
        value = value[0] if len(value) else None
        value = _text(value)
    return value.item() if isinstance(value, np.generic) else value


class _CoalescedFile(_RangedFile):
    """A :class:`_RangedFile` that fetches runs of adjacent blocks in one request.

    A known ``size`` (from the listing) saves the request for it. At most ``FETCH_THREADS``
    requests are in flight for one file.
    """

    def __init__(self, store, key: str, block: int, size: int | None = None) -> None:
        self.store, self.key, self.block = store, key, block
        self.size = size if size is not None else int(retrying(obstore.head, store, key)["size"])
        self.pos = 0
        self.cache: dict[int, bytes] = {}
        self.missing: set[int] = set()

    def fetch(self, indices: set[int]) -> None:
        """Fetch ``indices``, each run of consecutive blocks as one range request."""
        runs: list[list[int]] = []
        for index in sorted(indices):
            if runs and index == runs[-1][1] + 1:
                runs[-1][1] = index
            else:
                runs.append([index, index])

        def get(run: list[int]) -> dict[int, bytes]:
            first, last = run
            end = min(self.size, (last + 1) * self.block)
            data = bytes(
                retrying(obstore.get_range, self.store, self.key, start=first * self.block, end=end)
            )
            return {
                i: data[(i - first) * self.block : (i - first + 1) * self.block]
                for i in range(first, last + 1)
            }

        with ThreadPoolExecutor(min(len(runs), FETCH_THREADS)) as pool:
            for part in pool.map(get, runs):
                self.cache.update(part)

    def prefetch(self) -> None:
        """Fetch the head and the tail of the file."""
        count = -(-self.size // self.block)
        self.fetch(
            set(range(min(HEAD_BLOCKS, count))) | set(range(max(0, count - TAIL_BLOCKS), count))
        )


def _read(
    store,
    key: str,
    url: str,
    group: str,
    arrays: dict,
    product_group: str,
    meta: str | None,
    size: int | None = None,
):
    """References, structure, per-granule metadata and product of one file.

    Metadata is read in rounds: a block not yet fetched reads as zeros and is noted; the noted
    blocks are fetched together and the read repeats until one misses nothing (see
    ``_RangedFile``). That also makes compact datasets (data inside the object header) read
    correctly; they are refused anyway as :class:`UnsupportedLayout`.

    Returns:
        ``(references, signature, attributes, quality summary, product)``.
    """
    import h5py

    file = _CoalescedFile(store, key, BLOCK, size)
    file.prefetch()
    found, refs, attrs, quality, product = {}, {}, {}, None, ""
    for _ in range(ROUNDS):
        file.missing = set()
        try:
            with h5py.File(file) as f:
                found = signature(f, group, arrays)
                refs = {n: _references(f[group][n], url) for n in arrays}
                group_attrs = f[product_group].attrs
                product = (
                    f"{_attr(group_attrs.get('N_Collection_Short_Name'))}/"
                    f"{_attr(group_attrs.get('N_Dataset_Type_Tag'))}"
                )
                attrs = (
                    {k: _attr(v) for k, v in f[meta].attrs.items() if k in _wanted()}
                    if meta
                    else {}
                )
                quality = f[meta].attrs.get("N_Quality_Summary_Values") if meta else None
            error = None
        except Exception as exc:  # noqa: BLE001 - zeros were read where blocks are missing
            error = exc
        if not file.missing:
            if error is not None:
                raise error
            return refs, found, attrs, quality, product
        file.fetch(file.missing)
    raise RuntimeError(f"{key}: metadata still missing after {ROUNDS} reads")


def _wanted() -> set[str]:
    return {attribute for attribute, _ in GRANULE_META.values()}


def _stamp(token: str) -> np.datetime64:
    return np.datetime64(_timestamp(token).to_datetime64(), "ns")


def open_granule(
    url_base: str,
    store,
    sdr_key: str,
    geo_key: str,
    sdr_size: int | None = None,
    geo_size: int | None = None,
) -> tuple[xr.Dataset | None, str, str]:
    """One granule (SDR plus GEO) as a one-step dataset of references.

    Returns ``(dataset, "", "")``, or ``(None, reason, detail)`` for a granule that cannot be
    referenced: ``unreadable`` (not HDF5 or damaged) or ``unsupported_layout``. The dataset's
    ``layout`` attribute is the digest of the two files' structure and products.

    Raises:
        FormatChanged: The files' structure or product is not what this module was written for.
        Exception: A transient source error that outlasted its retries; the granule is not
            recorded as unreadable, so a later run tries it again.
    """
    name = sdr_key.rsplit("/", 1)[-1]
    geo_name = geo_key.rsplit("/", 1)[-1]
    match = _NAME.match(name)
    try:
        with ThreadPoolExecutor(2) as pool:
            geo_job = pool.submit(
                _read,
                store,
                geo_key,
                f"{url_base}/{geo_key}",
                GEO_GROUP,
                GEO_ARRAYS,
                GEO_PRODUCT_GROUP,
                None,
                geo_size,
            )
            sdr_refs, sdr_sig, attrs, quality, sdr_product = _read(
                store,
                sdr_key,
                f"{url_base}/{sdr_key}",
                SDR_GROUP,
                SDR_ARRAYS,
                SDR_PRODUCT_GROUP,
                SDR_META,
                sdr_size,
            )
            geo_refs, geo_sig, _, _, geo_product = geo_job.result()
    except (FormatChanged, UnsupportedLayout) as exc:
        if isinstance(exc, FormatChanged):
            raise FormatChanged(f"{name}: {exc}") from exc
        return None, "unsupported_layout", f"{name}: {exc}"
    except Exception as exc:  # noqa: BLE001 - one unreadable granule must not stop the day
        if is_transient(exc):
            raise
        return None, "unreadable", f"{name}: {type(exc).__name__}: {exc}"
    if (sdr_product, geo_product) != (EXPECTED_SDR_PRODUCT, EXPECTED_GEO_PRODUCT):
        raise FormatChanged(f"{name}: products {sdr_product}, {geo_product} are not the FSR SDR")
    scans = attrs.get("N_Number_Of_Scans")
    if not isinstance(scans, int) or not 1 <= scans <= EXPECTED_SCANS:
        raise FormatChanged(f"{name}: {scans} scans, not 1 to {EXPECTED_SCANS}")
    data_vars = {}
    for refs, arrays in ((sdr_refs, SDR_ARRAYS), (geo_refs, GEO_ARRAYS)):
        for var, manifest in refs.items():
            data_vars[var] = xr.DataArray(
                manifest,
                dims=("granule", *arrays[var]),
                attrs={"units": UNITS[var]} if var in UNITS else {},
            )
    begin = _stamp(match["day"] + match["start"])
    ds = xr.Dataset(data_vars, coords={"granule": np.array([begin], dtype="datetime64[ns]")})
    ds["granule_stop"] = (
        "granule",
        np.array([_stamp(match["day"] + match["stop"])], dtype="datetime64[ns]"),
    )
    ds["orbit"] = ("granule", np.array([int(match["orbit"])], dtype="int32"))
    ds["sdr_name"] = ("granule", np.array([name], dtype=object))
    ds["geo_name"] = ("granule", np.array([geo_name], dtype=object))
    ds["sdr_created"] = ("granule", np.array([match["created"]], dtype=object))
    ds["geo_created"] = ("granule", np.array([_NAME.match(geo_name)["created"]], dtype=object))
    for var, (attribute, kind) in GRANULE_META.items():
        value = attrs.get(attribute)
        if kind is str:
            ds[var] = ("granule", np.array(["" if value is None else str(value)], dtype=object))
        else:
            fill = np.nan if kind == "float32" else 0
            ds[var] = ("granule", np.array([fill if value is None else value], dtype=kind))
    values = np.full(3, -1, dtype="int32")
    if quality is not None:
        values = np.asarray(quality, dtype="int32").ravel()[:3]
    ds["quality_summary"] = (("granule", "quality_item"), values[None, :])
    ds.attrs["layout"] = layout_digest(sdr_sig, geo_sig, (sdr_product, geo_product))
    return ds, "", ""


def _static() -> xr.Dataset:
    """The wavenumber grids of the three bands."""
    return xr.Dataset(
        coords={
            dim: (
                dim,
                np.linspace(first, last, DIM_SIZES[dim]),
                {"units": "cm-1", "long_name": "wavenumber"},
            )
            for dim, (first, last) in WAVENUMBERS.items()
        }
    )


def _encode_times(ds: xr.Dataset) -> xr.Dataset:
    """Give the time variables an explicit int64 encoding with ``NaT`` (int64 min) as fill."""
    for name in ("granule", "granule_stop"):
        ds[name].encoding = {
            "dtype": "int64",
            "units": "nanoseconds since 1970-01-01",
            "_FillValue": np.iinfo("int64").min,
        }
    return ds


# ----------------------------------------------------------------------------- store


def _root_attrs(repo) -> dict:
    """Root attributes; ``{}`` only when the store has no root group yet.

    Any other error (a transient store failure) is raised, so a day is never written as if the
    store were empty.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        return dict(zarr.open_group(repo.readonly_session("main").store, mode="r").attrs)
    except GroupNotFoundError:
        return {}


def written_days(repo) -> list[str]:
    """Days the store's ledger lists, ascending."""
    return sorted(_root_attrs(repo).get(LEDGER_ATTR, []))


def skipped_table(repo) -> xr.Dataset | None:
    """The per-key skip ledger (``skipped`` group), or ``None`` before anything is skipped."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return None
    if SKIP_GROUP not in root:
        return None
    return xr.open_zarr(
        repo.readonly_session("main").store,
        group=SKIP_GROUP,
        consolidated=False,
        chunks=None,
    ).load()


def _written_names(repo, day: dt.date, attrs: dict) -> set[str]:
    """SDR and GEO file names of ``day`` already in the store, main axis and late groups."""
    names: set[str] = set()
    root_ds = xr.open_zarr(
        repo.readonly_session("main").store, consolidated=False, chunks=None, mask_and_scale=False
    )
    if "granule" in root_ds.coords:
        low = np.datetime64(day.isoformat(), "ns")
        times = root_ds["granule"].values
        first = int(np.searchsorted(times, low))
        last = int(np.searchsorted(times, low + np.timedelta64(1, "D")))
        for var in ("sdr_name", "geo_name"):
            names |= set(root_ds[var].isel(granule=slice(first, last)).values.tolist())
    for info in attrs.get(LATE_ATTR, {}).values():
        if info["day"] == day.isoformat():
            names |= set(info["names"])
    return names


def _identity(name: str) -> tuple[str, str, str]:
    match = _NAME.match(name)
    return (match["day"] + match["start"], match["stop"], match["orbit"])


def _slices(items: Sequence, size: int):
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _concat(parts: list[xr.Dataset]) -> xr.Dataset:
    return xr.concat(
        parts,
        dim="granule",
        data_vars="minimal",
        coords="minimal",
        compat="override",
        combine_attrs="override",
    )


def _open_many(url_base: str, store, items, threads: int) -> list:
    """Open ``items`` on ``threads`` threads; runs in the main process or in a worker process."""
    with ThreadPoolExecutor(threads) as pool:
        return list(pool.map(lambda g: open_granule(url_base, store, *g[1:]), items))


def _init_worker(dim_sizes: dict[str, int]) -> None:
    """Give a spawned worker the parent's layout, which a fresh import does not carry."""
    DIM_SIZES.update(dim_sizes)


def _open_slice(url_base: str, store, chunk, workers: int, pool, processes: int) -> list:
    """Open one slice of granules, spread over the worker processes of ``pool`` when given.

    Opening a granule is mostly Python (parsing and building references), so one process is
    bound by the interpreter lock at a few granules a second; processes scale it out.
    """
    if pool is None:
        return _open_many(url_base, store, chunk, workers)
    parts = [chunk[i::processes] for i in range(processes)]
    jobs = [pool.submit(_open_many, url_base, store, part, workers) for part in parts if part]
    results = [job.result() for job in jobs]
    out = [None] * len(chunk)
    for i, part in enumerate(p for p in parts if p):
        out[i::processes] = results[i]
    return out


def _write_granules(
    session,
    group: str | None,
    exists: bool,
    url_base: str,
    store,
    granules: Sequence[tuple[str, str, str, int, int]],
    workers: int,
    layout: str | None,
    previous_start: np.datetime64 | None,
    processes: int = 1,
    listed_at: dt.datetime | None = None,
):
    """Append ``granules`` to ``group`` of ``session`` in slices of ``SLICE_GRANULES``.

    Only one slice of references is held at a time (plus the session's own pending manifests),
    which bounds memory per day. Times must rise strictly within the day and above
    ``previous_start``.

    ``listed_at`` (:attr:`DayPlan.listed_at`) is stored as every reference's checksum, so a
    source object modified after the day was listed fails to read; without it the write time
    is used, which misses a change between listing and writing.

    Returns:
        ``(written, unreadable rows, layout, last start, written names)``.

    Raises:
        FormatChanged: A granule differs from ``layout`` (or from the first granule read).
        RuntimeError: Start times are not strictly increasing.
    """
    rows: list[tuple[str, str, str, int, str]] = []
    written: list[str] = []
    with contextlib.ExitStack() as stack:
        pool = None
        if processes > 1:
            context = multiprocessing.get_context(MP_START_METHOD)
            pool = stack.enter_context(
                ProcessPoolExecutor(
                    processes,
                    mp_context=context,
                    initializer=_init_worker,
                    initargs=(dict(DIM_SIZES),),
                )
            )
        for chunk in _slices(list(granules), SLICE_GRANULES):
            opened = _open_slice(url_base, store, chunk, workers, pool, processes)
            parts = []
            for granule, (ds, reason, detail) in zip(chunk, opened):
                if ds is None:
                    logger.warning(f"left out {reason}: {detail}")
                    day = _timestamp(granule[0]).date().isoformat()
                    rows.append((granule[1], "sdr", day, granule[3], reason))
                    rows.append((granule[2], "geo", day, granule[4], reason))
                else:
                    parts.append(ds)
            if not parts:
                continue
            layout = layout or parts[0].attrs["layout"]
            for part in parts:
                if part.attrs["layout"] != layout:
                    raise FormatChanged(
                        f"{part['sdr_name'].values[0]}: layout {part.attrs['layout']} differs from "
                        f"{layout}"
                    )
            ds = _encode_times(_concat(parts))
            ds.attrs.clear()
            starts = ds["granule"].values
            if (np.diff(starts.astype("int64")) <= 0).any() or (
                previous_start is not None and starts[0] <= previous_start
            ):
                raise RuntimeError(f"start times are not strictly increasing at {starts[0]}")
            previous_start = starts[-1]
            kwargs = {"group": group} if group else {}
            kwargs["last_updated_at"] = listed_at
            if exists:
                ds.vz.to_icechunk(session.store, append_dim="granule", **kwargs)
            else:
                ds.vz.to_icechunk(session.store, mode="a", **kwargs)
                exists = True
            written += ds["sdr_name"].values.tolist() + ds["geo_name"].values.tolist()
    return len(written) // 2, rows, layout, previous_start, written


def _append_skips(session, rows: list[tuple[str, str, str, int, str]], exists: bool, detail=""):
    """Append ``rows`` to the ``skipped`` group of ``session``."""
    table = xr.Dataset(
        {
            "key": ("skip", np.array([r[0] for r in rows], dtype=object)),
            "product": ("skip", np.array([r[1] for r in rows], dtype=object)),
            "day": ("skip", np.array([r[2] for r in rows], dtype=object)),
            "size": ("skip", np.array([r[3] for r in rows], dtype="int64")),
            "reason": ("skip", np.array([r[4] for r in rows], dtype=object)),
        }
    )
    kwargs = {"append_dim": "skip"} if exists else {}
    table.to_zarr(session.store, group=SKIP_GROUP, mode="a", consolidated=False, **kwargs)


def _commit(session, message: str) -> str:
    """Commit ``session``; raises ``icechunk.ConflictError`` if the branch moved."""
    return session.commit(message)


def write_day(
    satellite: str,
    day: dt.date,
    config: Config,
    workers: int = WORKERS,
    granule_limit: int | None = None,
    processes: int = 1,
) -> int:
    """Reference one day's granules, and record every key it leaves out, in one commit.

    A day newer than the store's tail is appended to the main ``granule`` axis. A day older
    than the tail, or granules that appeared later for a day already written, go to a new
    sibling group ``late/<day>_<n>`` with its own sorted axis; the main axis is never reordered.
    A lost race (``icechunk.ConflictError``) re-reads the store and starts again, after a
    full-jitter pause, up to ``CONFLICT_RETRIES`` times.

    ``granule_limit`` keeps only the day's first granules, for a trial into a scratch store.
    Returns the granules written.

    Raises:
        RuntimeError: Paired granules exist but none could be opened.
        FormatChanged: A granule's structure or product differs from the store's.
    """
    import icechunk

    for attempt in range(CONFLICT_RETRIES):
        try:
            return _write_day_once(satellite, day, config, workers, granule_limit, processes)
        except icechunk.ConflictError:
            if attempt == CONFLICT_RETRIES - 1:
                raise
            logger.warning(f"jpss_cris_fsr_{satellite} {day}: lost a commit race, starting again")
            _sleep(full_jitter(attempt))
    return 0


def _write_day_once(
    satellite: str,
    day: dt.date,
    config: Config,
    workers: int,
    granule_limit: int | None,
    processes: int,
) -> int:
    import zarr

    url_base, store = source(satellite)
    plan = day_plan(store, day)
    paired = plan.paired[:granule_limit]
    repo = open_store(config, satellite)
    attrs = _root_attrs(repo)
    info = dict(attrs.get(DAY_INFO_ATTR, {}))
    iso = day.isoformat()
    known = iso in info
    if known and info[iso]["fingerprint"] == plan.fingerprint:
        return 0
    tail = attrs.get("tail_start")
    root_exists = bool(attrs)
    has_axis = tail is not None
    rows = list(plan.skipped)
    if not root_exists and not attrs.get("placeholders_recorded"):
        rows += placeholder_rows(store)
    if known:
        names = _written_names(repo, day, attrs)
        have = {_identity(n) for n in names}
        newer = [g for g in paired if _identity(g[1].rsplit("/", 1)[-1]) in have]
        paired = [g for g in paired if _identity(g[1].rsplit("/", 1)[-1]) not in have]
        for g in newer:
            for key, label, size in ((g[1], "sdr", g[3]), (g[2], "geo", g[4])):
                if key.rsplit("/", 1)[-1] not in names:
                    logger.warning(f"{key}: newer version of a written granule, not applied")
                    rows.append((key, label, iso, size, "newer_version_unapplied"))
        rows = [r for r in rows if r[0].rsplit("/", 1)[-1] not in names]
    existing = skipped_table(repo)
    seen = set() if existing is None else set(existing["key"].values.tolist())
    rows = [r for r in rows if r[0] not in seen]
    late = has_axis and (known or (paired and _stamp(paired[0][0]) <= np.datetime64(tail, "ns")))
    session = repo.writable_session("main")
    snapshot_before = repo.lookup_branch("main")
    layout = attrs.get("layout_digest")
    late_groups = dict(attrs.get(LATE_ATTR, {}))
    count, unreadable, last, names_written = 0, [], None, []
    group, name = None, None
    if paired:
        if late:
            seq = sum(1 for v in late_groups.values() if v["day"] == iso) + 1
            name = f"{LATE_PREFIX}/{iso}_{seq}"
            group = name
        count, unreadable, layout, last, names_written = _write_granules(
            session,
            group,
            False if late else has_axis,
            url_base,
            store,
            paired,
            workers,
            layout,
            None if late else (np.datetime64(tail, "ns") if tail else None),
            processes,
            listed_at=plan.listed_at,
        )
        if not count and not unreadable:
            raise RuntimeError(f"jpss_cris_fsr_{satellite} {day}: no granule could be opened")
        if count and not late and not has_axis:
            _static().to_zarr(session.store, mode="a", consolidated=False, zarr_format=3)
    rows += [r for r in unreadable if r[0] not in seen]
    if rows:
        _append_skips(session, rows, existing is not None)
    root = zarr.open_group(session.store, mode="a")
    revisions = list(attrs.get("revisions", []))
    today = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    if not root_exists:
        revisions.append(
            {"date": today, "snapshot_before": snapshot_before, "change": f"created from {day}"}
        )
    if late and count:
        late_groups[name] = {"day": iso, "granules": count, "names": names_written}
        revisions.append(
            {
                "date": today,
                "snapshot_before": snapshot_before,
                "change": f"{count} late granules of {iso} in group {name}",
            }
        )
        logger.warning(f"jpss_cris_fsr_{satellite} {day}: {count} late granules in {name}")
    previous = info.get(iso, {"paired": 0, "skipped": 0, "late": 0})
    info[iso] = {
        "paired": previous["paired"] + (0 if late else count),
        "late": previous["late"] + (count if late else 0),
        "skipped": previous["skipped"] + sum(1 for r in rows if r[4] != "placeholder"),
        "fingerprint": plan.fingerprint,
    }
    placeholders = sum(1 for r in rows if r[4] == "placeholder") + attrs.get("placeholder_rows", 0)
    name_, code = SATELLITES[satellite]
    root.attrs.update(
        {
            LEDGER_ATTR: sorted(set(attrs.get(LEDGER_ATTR, [])) | {iso}),
            DAY_INFO_ATTR: info,
            LATE_ATTR: late_groups,
            "tail_start": (str(last) if (count and not late and last is not None) else tail),
            "placeholders_recorded": True,
            "placeholder_rows": placeholders,
            **({"layout_digest": layout} if layout else {}),
            "revisions": revisions,
            "title": f"CrIS full-spectral-resolution SDR radiances and geolocation, {name_}",
            "platform": name_,
            "instrument": "CrIS (FSR)",
            "source": f"s3://{bucket(satellite)}/{SDR_PREFIX}/ and /{GEO_PREFIX}/ (mirror "
            f"gs://gcp-noaa-nesdis-{satellite})",
            "source_url": "https://registry.opendata.aws/noaa-jpss/",
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "note": NOTE,
            "filename_code": code,
            **({"data_caveats": CAVEATS[satellite]} if satellite in CAVEATS else {}),
        }
    )
    _commit(
        session,
        f"jpss_cris_fsr_{satellite}: {day} ({count} granules"
        f"{' late' if late else ''}, {len(rows)} keys skipped)",
    )
    logger.info(f"jpss_cris_fsr_{satellite} {day}: {count} granules, {len(rows)} skipped")
    return count


def run(
    satellite: str,
    config: Config,
    start: dt.date | None = None,
    end: dt.date | None = None,
    now: dt.datetime | None = None,
    max_days: int | None = None,
    workers: int = WORKERS,
    recheck: int | None = RECHECK_DAYS,
    processes: int = 1,
) -> int:
    """Process every settled day not yet recorded, oldest first. Returns granules written.

    Days already recorded are listed again (the last ``recheck`` of them; ``None`` for all) so
    late objects are noticed and go to a ``late`` group. A day older than the tail that was
    never recorded is a gap day and goes to a ``late`` group too.
    """
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    last = now.date() - dt.timedelta(days=1)
    _, store = source(satellite)
    repo = open_store(config, satellite)
    done = set(written_days(repo))
    days = [
        d
        for d in available_days(store)
        if d <= last and (start is None or d >= start) and (end is None or d <= end)
    ]
    todo = [d for d in days if d.isoformat() not in done]
    again = [d for d in days if d.isoformat() in done]
    if recheck is not None:
        again = again[-recheck:] if recheck else []
    if max_days is not None:
        todo = todo[:max_days]
    total, began = 0, time.monotonic()
    for day in again:
        total += write_day(satellite, day, config, workers, processes=processes)
    for i, day in enumerate(todo, 1):
        total += write_day(satellite, day, config, workers, processes=processes)
        rate = i / ((time.monotonic() - began) / 3600)
        logger.info(f"jpss_cris_fsr_{satellite}: {i}/{len(todo)} days, {rate:.2f} days/hour")
    return total


# ----------------------------------------------------------------------------- verify


def _compare_granule(ds: xr.Dataset, index: int, store, report: dict, label: str) -> None:
    """Compare granule ``index`` of ``ds`` with a direct h5py read of its two source files."""
    import h5py

    name = str(ds["sdr_name"].values[index])
    day = dt.datetime.strptime(_NAME.match(name)["day"], "%Y%m%d")
    for variable, prefix, group, arrays in (
        ("sdr_name", SDR_PREFIX, SDR_GROUP, SDR_ARRAYS),
        ("geo_name", GEO_PREFIX, GEO_GROUP, GEO_ARRAYS),
    ):
        file_name = str(ds[variable].values[index])
        key = f"{prefix}/{day:%Y/%m/%d}/{file_name}"
        raw = bytes(retrying(obstore.get, store, key).bytes())
        with h5py.File(io.BytesIO(raw)) as f:
            for var in arrays:
                direct = f[group][var][()]
                try:
                    via = retrying(lambda v=var: ds[v].isel(granule=index).values)
                except Exception as exc:  # noqa: BLE001 - a read error is a mismatch
                    report["mismatches"].append(f"{label} {file_name} {var}: {exc}"[:200])
                    continue
                report["arrays"] += 1
                if via.shape != direct.shape or via.dtype != direct.dtype:
                    report["mismatches"].append(f"{label} {file_name} {var}: shape or dtype")
                elif not np.array_equal(direct, via, equal_nan=True):
                    report["mismatches"].append(f"{label} {file_name} {var}: values")
                expected_units = UNITS.get(var)
                if expected_units and ds[var].attrs.get("units") != expected_units:
                    report["mismatches"].append(f"{label} {file_name} {var}: units attr")
            if prefix == SDR_PREFIX:
                meta = f[SDR_META].attrs
                for var, (attribute, kind) in GRANULE_META.items():
                    value = _attr(meta.get(attribute))
                    stored = ds[var].isel(granule=index).values.item()
                    if kind is str:
                        value = "" if value is None else str(value)
                    if stored != value and not (value is None and stored in (0, 0.0)):
                        if not (isinstance(value, float) and np.isnan(stored)):
                            report["mismatches"].append(f"{label} {file_name} {var}: attr")


def verify(
    satellite: str, config: Config, samples: int = 8, seed: int = 0, store=None
) -> dict[str, Any]:
    """Check the store against its source: counts, and ``samples`` granules read with h5py.

    The ledger counts must add up (main axis granules and ``skipped`` rows against the per-day
    records). Sampled granules of the main axis and of each late group are compared array by
    array (values, shapes, dtypes), plus the units and per-granule metadata attributes.

    Returns:
        A report with ``mismatches`` (empty when everything agrees), ``granules`` and
        ``arrays`` compared and the counts.
    """
    url_base, source_store = source(satellite)
    source_store = store or source_store
    repo = open_store(config, satellite, create=False)
    attrs = _root_attrs(repo)
    session_store = repo.readonly_session("main").store
    report: dict[str, Any] = {"mismatches": [], "arrays": 0, "granules": 0}
    info = attrs.get(DAY_INFO_ATTR, {})
    ds = xr.open_zarr(session_store, consolidated=False, mask_and_scale=False)
    expected_main = sum(v["paired"] for v in info.values())
    report["main_granules"] = int(ds.sizes.get("granule", 0))
    if report["main_granules"] != expected_main:
        report["mismatches"].append(
            f"main axis has {report['main_granules']} granules, day records say {expected_main}"
        )
    table = skipped_table(repo)
    rows = 0 if table is None else int(table.sizes["skip"])
    expected_rows = sum(v["skipped"] for v in info.values()) + attrs.get("placeholder_rows", 0)
    report["skipped_rows"] = rows
    if rows != expected_rows:
        report["mismatches"].append(f"skipped has {rows} rows, day records say {expected_rows}")
    for name, late in attrs.get(LATE_ATTR, {}).items():
        late_ds = xr.open_zarr(session_store, group=name, consolidated=False, mask_and_scale=False)
        if int(late_ds.sizes["granule"]) != late["granules"]:
            report["mismatches"].append(f"{name}: granule count")
        report["granules"] += 1
        _compare_granule(late_ds, 0, source_store, report, name)
    rng = random.Random(seed)
    for index in sorted(
        rng.sample(range(report["main_granules"]), min(samples, report["main_granules"]))
    ):
        report["granules"] += 1
        _compare_granule(ds, index, source_store, report, f"granule {index}")
    return report


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: reference the unwritten days of one satellite, oldest first, or verify."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--satellite", required=True, choices=sorted(SATELLITES))
    parser.add_argument("--start", type=dt.date.fromisoformat)
    parser.add_argument("--end", type=dt.date.fromisoformat)
    parser.add_argument("--days", type=int, help="write at most this many days, oldest first")
    parser.add_argument("--workers", type=int, default=WORKERS, help="threads per process")
    parser.add_argument("--processes", type=int, default=1, help="worker processes")
    parser.add_argument(
        "--recheck", type=int, default=RECHECK_DAYS, help="re-list this many written days (-1: all)"
    )
    parser.add_argument("--verify", type=int, metavar="N", help="verify N sampled granules only")
    args = parser.parse_args(argv)
    if args.verify:
        report = verify(args.satellite, get_config(), samples=args.verify)
        logger.info(f"verify: {report}")
        return 1 if report["mismatches"] else 0
    written = run(
        args.satellite,
        get_config(),
        args.start,
        args.end,
        max_days=args.days,
        workers=args.workers,
        processes=args.processes,
        recheck=None if args.recheck < 0 else args.recheck,
    )
    logger.info(f"jpss_cris_fsr_{args.satellite}: {written:,} granule(s) referenced")
    return 0


if __name__ == "__main__":
    sys.exit(main())

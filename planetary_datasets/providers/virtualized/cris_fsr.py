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

An SDR granule is referenced only together with its GEO granule (same start, end and orbit); a
granule missing its pair is counted and named (first 25) in the root attribute
``unpaired_granules`` and not
referenced. Unreadable granules are in ``left_out_granules``. A granule whose HDF5 structure
(array set, dtype, shape, chunking, codecs, fill) differs from the structure the store was made
with stops the run (:class:`FormatChanged`) instead of being mixed in. Days are written oldest
first, one commit each, and recorded in ``days_written``, so a rerun resumes and an older day
cannot be appended behind a newer one.

    python -m planetary_datasets.providers.virtualized.cris_fsr --satellite n20 --start 2026-12-01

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
import datetime as dt
import hashlib
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Sequence

import numpy as np
import obstore
import xarray as xr
from loguru import logger

from planetary_datasets.config import Config, get_config
from planetary_datasets.providers.virtualized.efire_viirs import (
    _RangedFile,
    _references,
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
#: Days before this are placeholder objects (``CrIS-FS-SDR/1958/01/01``), never data.
FIRST_REAL_DAY = dt.date(2011, 10, 1)
FIRST_DAY = dt.date(2022, 1, 1)
LEDGER_ATTR = "days_written"
UNPAIRED_ATTR = "unpaired_granules"
#: Unpaired granule names kept per day and kind in the root attribute; the count is always kept.
MAX_LISTED = 25
LEFT_OUT_ATTR = "left_out_granules"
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
    "FORTime": "microseconds since 1958-01-01 (IET)",
    "StartTime": "microseconds since 1958-01-01 (IET)",
    "MidTime": "microseconds since 1958-01-01 (IET)",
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
    """A granule's HDF5 structure differs from the one the store was made with."""


def store_prefix(satellite: str) -> str:
    """Store location of one satellite, relative to the configured bucket."""
    return f"{STORE_ROOT}/jpss_cris_fsr_{satellite}.icechunk"


def bucket(satellite: str) -> str:
    """The NODD bucket of ``satellite``."""
    return f"noaa-nesdis-{satellite}-pds"


def source(satellite: str) -> tuple[str, Any]:
    """URL prefix the references point at, and an anonymous object store reading it."""
    url = f"s3://{bucket(satellite)}"
    return url, obstore.store.from_url(url, region=SOURCE_REGION, skip_signature=True)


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


# ----------------------------------------------------------------------------- listing


def _children(store, prefix: str) -> list[str]:
    listed = obstore.list_with_delimiter(store, prefix=prefix)
    return sorted(p.rstrip("/").rsplit("/", 1)[-1] for p in listed["common_prefixes"])


def all_days(store) -> list[dt.date]:
    """Every day the SDR product has a folder for, placeholders included."""
    days = []
    for year in _children(store, f"{SDR_PREFIX}/"):
        for month in _children(store, f"{SDR_PREFIX}/{year}/"):
            for day in _children(store, f"{SDR_PREFIX}/{year}/{month}/"):
                try:
                    days.append(dt.date(int(year), int(month), int(day)))
                except ValueError:
                    continue
    return sorted(days)


def available_days(store) -> list[dt.date]:
    """Real days of the SDR product: the bogus 1958 placeholder folder is left out."""
    return [d for d in all_days(store) if d >= FIRST_REAL_DAY]


def placeholder_days(store) -> list[str]:
    """Placeholder folders under the SDR product (``d19580101`` objects), as ISO dates."""
    return [d.isoformat() for d in all_days(store) if d < FIRST_REAL_DAY]


def _listing(store, product: str, day: dt.date) -> dict[tuple[str, str, str], tuple[str, str, int]]:
    """``(start, stop, orbit) -> (created, key, size)`` of ``day``'s files, newest creation wins."""
    folder = f"{product}/{day:%Y/%m/%d}/"
    found: dict[tuple[str, str, str], tuple[str, str, int]] = {}
    for batch in obstore.list(store, prefix=folder):
        for item in batch:
            match = _NAME.match(item["path"].rsplit("/", 1)[-1])
            if match is None:
                continue
            key = (match["day"] + match["start"], match["stop"], match["orbit"])
            if key not in found or match["created"] > found[key][0]:
                found[key] = (match["created"], item["path"], int(item["size"]))
    return found


def day_granules(store, day: dt.date) -> tuple[list[tuple[str, str, str, int, int]], dict]:
    """``([(start, sdr key, geo key, sdr size, geo size)...], unpaired)`` of ``day`` by start.

    ``start`` is ``YYYYMMDDHHMMSST``. A granule listed twice (reprocessed) keeps the newest
    creation. ``unpaired`` names the SDR granules without a geolocation granule and the other
    way round; neither is referenced.
    """
    sdr = _listing(store, SDR_PREFIX, day)
    geo = _listing(store, GEO_PREFIX, day)
    paired = [(k[0], sdr[k][1], geo[k][1], sdr[k][2], geo[k][2]) for k in sorted(sdr) if k in geo]
    unpaired = {
        "sdr_without_geo": [sdr[k][1].rsplit("/", 1)[-1] for k in sorted(sdr) if k not in geo],
        "geo_without_sdr": [geo[k][1].rsplit("/", 1)[-1] for k in sorted(geo) if k not in sdr],
    }
    return paired, {k: v for k, v in unpaired.items() if v}


def summarise_unpaired(unpaired: dict[str, list[str]]) -> dict[str, Any]:
    """``unpaired`` as ``{kind: {"count", "names"}}`` with at most ``MAX_LISTED`` names a kind."""
    return {
        kind: {"count": len(names), "names": names[:MAX_LISTED]} for kind, names in unpaired.items()
    }


# ----------------------------------------------------------------------------- structure


def signature(file, group: str, arrays: dict[str, tuple[str, ...]]) -> dict[str, list]:
    """Structure of the arrays of ``group`` an open HDF5 ``file`` holds, as comparable lists.

    Raises:
        FormatChanged: An array is missing or not the same shape, dtype, chunking or codec as
            the layout this module was written for, or the group holds an array it does not
            know.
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
        if (
            tuple(dataset.shape) != expected
            or dataset.chunks is None
            or tuple(dataset.chunks) != expected
            or dataset.compression != "gzip"
            or not dataset.shuffle
        ):
            raise FormatChanged(
                f"{group}/{name}: shape {dataset.shape}, chunks {dataset.chunks}, "
                f"{dataset.compression}, shuffle {dataset.shuffle}; expected {expected} "
                "in one gzip+shuffle chunk"
            )
        found[name] = [list(dims), np.dtype(dataset.dtype).str, float(dataset.fillvalue)]
    return found


def layout_digest(sdr: dict, geo: dict) -> str:
    """Short digest of the SDR and GEO structures of a granule's two files."""
    text = json.dumps([sdr, geo], sort_keys=True)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


# ----------------------------------------------------------------------------- virtual


def _attr(value: Any) -> Any:
    value = _text(value)
    if isinstance(value, np.ndarray):
        value = value.ravel()
        value = value[0] if len(value) else None
        value = _text(value)
    return value.item() if isinstance(value, np.generic) else value


class _CoalescedFile(_RangedFile):
    """A :class:`_RangedFile` that fetches runs of adjacent blocks in one request.

    A known ``size`` (from the listing) saves the request for it.
    """

    def __init__(self, store, key: str, block: int, size: int | None = None) -> None:
        if size is None:
            super().__init__(store, key, block)
            return
        self.store, self.key, self.block, self.size = store, key, block, size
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
            data = bytes(obstore.get_range(self.store, self.key, start=first * self.block, end=end))
            return {
                i: data[(i - first) * self.block : (i - first + 1) * self.block]
                for i in range(first, last + 1)
            }

        with ThreadPoolExecutor(len(runs)) as pool:
            for part in pool.map(get, runs):
                self.cache.update(part)

    def prefetch(self) -> None:
        """Fetch the head and the tail of the file."""
        count = -(-self.size // self.block)
        self.fetch(
            set(range(min(HEAD_BLOCKS, count))) | set(range(max(0, count - TAIL_BLOCKS), count))
        )


def _read(
    store, key: str, url: str, group: str, arrays: dict, meta: str | None, size: int | None = None
):
    """References, structure and per-granule metadata of one file, reading metadata in rounds.

    A block not yet fetched reads as zeros and is noted; the noted blocks are fetched together
    and the read repeats until one misses nothing (see ``_RangedFile``).
    """
    import h5py

    file = _CoalescedFile(store, key, BLOCK, size)
    file.prefetch()
    found, refs, attrs, quality = {}, {}, {}, None
    for _ in range(ROUNDS):
        file.missing = set()
        try:
            with h5py.File(file) as f:
                found = signature(f, group, arrays)
                refs = {n: _references(f[group][n], url) for n in arrays}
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
            return refs, found, attrs, quality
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
) -> tuple[xr.Dataset | None, str]:
    """One granule (SDR plus GEO) as a one-step dataset of references, or ``None`` and why.

    The dataset's ``layout`` attribute is the digest of the two files' structure.

    Raises:
        FormatChanged: The files' structure is not the layout this module was written for.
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
                None,
                geo_size,
            )
            sdr_refs, sdr_sig, attrs, quality = _read(
                store, sdr_key, f"{url_base}/{sdr_key}", SDR_GROUP, SDR_ARRAYS, SDR_META, sdr_size
            )
            geo_refs, geo_sig, _, _ = geo_job.result()
    except FormatChanged as exc:
        raise FormatChanged(f"{name}: {exc}") from exc
    except Exception as exc:  # noqa: BLE001 - one unreadable granule must not stop the day
        return None, f"{name}: {type(exc).__name__}: {exc}"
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
    ds["sdr_name"] = ("granule", np.array([name], dtype=str))
    ds["geo_name"] = ("granule", np.array([geo_name], dtype=str))
    ds["sdr_created"] = ("granule", np.array([match["created"]], dtype=str))
    ds["geo_created"] = ("granule", np.array([_NAME.match(geo_name)["created"]], dtype=str))
    for var, (attribute, kind) in GRANULE_META.items():
        value = attrs.get(attribute)
        if kind is str:
            ds[var] = ("granule", np.array(["" if value is None else str(value)], dtype=str))
        else:
            fill = np.nan if kind == "float32" else 0
            ds[var] = ("granule", np.array([fill if value is None else value], dtype=kind))
    values = np.full(3, -1, dtype="int32")
    if quality is not None:
        values = np.asarray(quality, dtype="int32").ravel()[:3]
    ds["quality_summary"] = (("granule", "quality_item"), values[None, :])
    ds.attrs["layout"] = layout_digest(sdr_sig, geo_sig)
    return ds, ""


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


def build_day(
    url_base: str,
    store,
    granules: Sequence[tuple[str, str, str, int, int]],
    workers: int,
    layout: str | None,
):
    """The day's granules stacked on ``granule`` in time order, why any were left out, layout.

    ``layout`` is the digest the store was made with; ``None`` takes the first granule's.

    Raises:
        FormatChanged: A granule's structure differs from ``layout`` (or the first granule's).
    """
    with ThreadPoolExecutor(workers) as pool:
        opened = list(pool.map(lambda g: open_granule(url_base, store, *g[1:]), granules))
    parts = [ds for ds, _ in opened if ds is not None]
    left_out = [why for ds, why in opened if ds is None]
    if not parts:
        return None, left_out, layout
    layout = layout or parts[0].attrs["layout"]
    for ds in parts:
        if ds.attrs["layout"] != layout:
            raise FormatChanged(
                f"{ds['sdr_name'].values[0]}: layout {ds.attrs['layout']} differs from {layout}"
            )
    ds = xr.concat(
        parts,
        dim="granule",
        data_vars="minimal",
        coords="minimal",
        compat="override",
        combine_attrs="drop",
    )
    return ds, left_out, layout


def write_day(
    satellite: str,
    day: dt.date,
    config: Config,
    workers: int = WORKERS,
    granule_limit: int | None = None,
) -> int:
    """Reference one day's granules in one commit. Returns granules written.

    ``granule_limit`` keeps only the day's first granules, for a trial into a scratch store.

    Raises:
        RuntimeError: No granule opened, or ``day`` is not newer than the store's last day.
        FormatChanged: A granule's HDF5 structure differs from the store's.
    """
    import icechunk
    import zarr

    url_base, store = source(satellite)
    paired, unpaired = day_granules(store, day)
    granules = [g for g in paired if _timestamp(g[0]).date() == day][:granule_limit]
    if not granules:
        logger.warning(f"jpss_cris_fsr_{satellite} {day}: no paired granules")
        return 0
    repo = open_store(config, satellite)
    attrs_now = _root_attrs(repo)
    done = sorted(attrs_now.get(LEDGER_ATTR, []))
    if done and day.isoformat() <= done[-1]:
        raise RuntimeError(f"jpss_cris_fsr_{satellite}: {day} is not after the last day {done[-1]}")
    ds, left_out, digest = build_day(
        url_base, store, granules, workers, attrs_now.get("layout_digest")
    )
    if ds is None:
        raise RuntimeError(f"jpss_cris_fsr_{satellite} {day}: no granule could be opened")
    for why in left_out:
        logger.warning(f"jpss_cris_fsr_{satellite} {day}: left out {why}")
    session = repo.writable_session("main")
    snapshot_before = repo.lookup_branch("main")
    if done:
        ds.vz.to_icechunk(session.store, append_dim="granule")
    else:
        ds.vz.to_icechunk(session.store)
        _static().to_zarr(session.store, mode="a", consolidated=False, zarr_format=3)
    root = zarr.open_group(session.store, mode="a")
    revisions = list(attrs_now.get("revisions", []))
    if not done:
        revisions.append(
            {
                "date": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d"),
                "snapshot_before": snapshot_before,
                "change": f"created from {day}",
            }
        )
    name, code = SATELLITES[satellite]
    root.attrs.update(
        {
            LEDGER_ATTR: [*done, day.isoformat()],
            UNPAIRED_ATTR: {
                **attrs_now.get(UNPAIRED_ATTR, {}),
                **({day.isoformat(): summarise_unpaired(unpaired)} if unpaired else {}),
            },
            LEFT_OUT_ATTR: {
                **attrs_now.get(LEFT_OUT_ATTR, {}),
                **({day.isoformat(): left_out} if left_out else {}),
            },
            "layout_digest": digest,
            "revisions": revisions,
            "title": f"CrIS full-spectral-resolution SDR radiances and geolocation, {name}",
            "platform": name,
            "instrument": "CrIS (FSR)",
            "source": f"s3://{bucket(satellite)}/{SDR_PREFIX}/ and /{GEO_PREFIX}/ (mirror "
            f"gs://gcp-noaa-nesdis-{satellite})",
            "source_url": "https://registry.opendata.aws/noaa-jpss/",
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "note": NOTE,
            "excluded_placeholders": placeholder_days(store),
            "filename_code": code,
        }
    )
    session.commit(
        f"jpss_cris_fsr_{satellite}: {day} "
        f"({ds.sizes['granule']} granules, {len(left_out)} left out)",
        rebase_with=icechunk.ConflictDetector(),
    )
    logger.info(f"jpss_cris_fsr_{satellite} {day}: {ds.sizes['granule']} granules")
    return int(ds.sizes["granule"])


def run(
    satellite: str,
    config: Config,
    start: dt.date | None = None,
    end: dt.date | None = None,
    now: dt.datetime | None = None,
    max_days: int | None = None,
    workers: int = WORKERS,
) -> int:
    """Write every settled, unwritten day oldest first. Returns granules written."""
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
    if max_days is not None:
        todo = todo[:max_days]
    total, began = 0, time.monotonic()
    for i, day in enumerate(todo, 1):
        total += write_day(satellite, day, config, workers)
        rate = i / ((time.monotonic() - began) / 3600)
        logger.info(f"jpss_cris_fsr_{satellite}: {i}/{len(todo)} days, {rate:.2f} days/hour")
    return total


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: reference the unwritten days of one satellite, oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--satellite", required=True, choices=sorted(SATELLITES))
    parser.add_argument("--start", type=dt.date.fromisoformat, default=FIRST_DAY)
    parser.add_argument("--end", type=dt.date.fromisoformat)
    parser.add_argument("--days", type=int, help="write at most this many days, oldest first")
    parser.add_argument("--workers", type=int, default=WORKERS)
    args = parser.parse_args(argv)
    written = run(
        args.satellite, get_config(), args.start, args.end, max_days=args.days, workers=args.workers
    )
    logger.info(f"jpss_cris_fsr_{args.satellite}: {written:,} granule(s) referenced")
    return 0


if __name__ == "__main__":
    sys.exit(main())

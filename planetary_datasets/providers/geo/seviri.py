r"""Materialised Meteosat SEVIRI stores (MSG-1..4), from the EUMETSAT Data Store.

One store per satellite, resolution and scanning mode, for the satellite's whole life::

    bkr/geo/materialized/meteosat{8,9,10,11}_seviri_fes_3km.icechunk   11 VIS/IR channels
    bkr/geo/materialized/meteosat{8,9,10,11}_seviri_fes_1km.icechunk   HRV
    bkr/geo/materialized/meteosat{8,9,10,11}_seviri_rss_3km.icechunk   rapid scan, 11 channels
    bkr/geo/materialized/meteosat{8,9,10,11}_seviri_rss_1km.icechunk   rapid scan, HRV

``fes`` is the Full Earth Scan: every 15 minutes, from 0 degrees (collection
``EO:EUM:DAT:MSG:HRSEVIRI``) or over the Indian Ocean (``EO:EUM:DAT:MSG:HRSEVIRI-IODC``,
Meteosat-8 at 41.5 E 2016-2022, Meteosat-9 at 45.5 E since). A satellite that moved
between them keeps one store: each scan has its own position and projection along ``t``.
``rss`` is the Rapid Scanning Service (``EO:EUM:DAT:MSG:MSG15-RSS``, 9.5 E): every 5
minutes, the northern third of the disk only.

Layout (see :mod:`.materialized`):

* Stored north up and west left (row 0 is the northern edge, column 0 the western), unlike
  the Level 1.5 file, whose line 1 is the southern edge and column 1 the eastern. ``x``
  grows eastwards and ``y`` northwards, as on the other imagers' stores.
* FES 3 km: ``(3712, 3712)``. HRV: the full HRV grid ``(11136, 11136)``, NaN outside the
  two HRV windows (the lower one, which moves east-west with the season, and the upper
  one). RSS 3 km: the three northern segments, ``(1392, 3712)``; RSS HRV ``(4176, 11136)``:
  the lower window only, wherever it is. ``HRV_{lower,upper}_{south_line,north_line,
  east_column,west_column}`` keep every scan's windows in the file's own line/column
  numbers (lines from 1 in the south, columns from 1 in the east), and ``valid_*`` the
  bounding box of the data in the stored arrays.
* Coordinates come from satpy's area definition for the file (so they include the
  1.5 km/0.5 km georeferencing shift of the files before December 2017, earth model 1):
  per scan as ``x_scan``/``y_scan`` and as an affine ``x/y_scale_factor``,
  ``x/y_add_offset`` (scan angles in radians, stored orientation). The native format
  carries no CFAC/LFAC/COFF/LOFF; those stay NaN.
* Values: satpy ``seviri_l1b_native`` with its defaults: ``calib_mode="nominal"`` (the
  file's own count-to-radiance slope and offset; GSICS corrections are infrared only and
  exist only for part of the archive, so they would break the series), reflectance in
  percent with the Earth-Sun distance correction for VIS006, VIS008, IR_016 and HRV,
  brightness temperature in K for the others (spectral or effective radiances, whichever
  the file declares, so the quantity stays one across the 2008 change). Every scan's
  slope, offset and radiance type are kept as ``<band>_cal_slope``/``_cal_offset``/
  ``_radiance_type``.
* Timing: ``<band>_time_start``/``_time_end`` are the file's forward-scan start and end,
  and ``<band>_line_time(t, y)`` each line's own acquisition time from the line headers,
  in seconds after ``time_start`` (SEVIRI scans from south to north).

Run one lane per satellite and mode::

    python -m planetary_datasets.providers.geo.materialized \
        --mission meteosat10_fes --live --backfill
    python -m planetary_datasets.providers.geo.materialized --mission meteosat8_rss --backfill
"""

from __future__ import annotations

import datetime as dt
import fcntl
import os
import shutil
import time
import zipfile
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import numpy as np
from loguru import logger

from planetary_datasets.providers.geo.materialized import BandData, MatMission
from planetary_datasets.providers.virtualized.geo_res import FileInfo, Generation, to_seconds

#: Data Store collections, by short name.
COLLECTIONS = {
    "fes": "EO:EUM:DAT:MSG:HRSEVIRI",
    "iodc": "EO:EUM:DAT:MSG:HRSEVIRI-IODC",
    "rss": "EO:EUM:DAT:MSG:MSG15-RSS",
}
#: Meteosat number -> the Data Store's satellite token.
SATELLITE_TOKEN = {8: "MSG1", 9: "MSG2", 10: "MSG3", 11: "MSG4"}
VISIR_BANDS = (
    "VIS006",
    "VIS008",
    "IR_016",
    "IR_039",
    "WV_062",
    "WV_073",
    "IR_087",
    "IR_097",
    "IR_108",
    "IR_120",
    "IR_134",
)
REFLECTIVE = ("VIS006", "VIS008", "IR_016", "HRV")
WAVELENGTH_UM = {
    "VIS006": 0.635,
    "VIS008": 0.81,
    "IR_016": 1.64,
    "IR_039": 3.92,
    "WV_062": 6.25,
    "WV_073": 7.35,
    "IR_087": 8.70,
    "IR_097": 9.66,
    "IR_108": 10.80,
    "IR_120": 12.00,
    "IR_134": 13.40,
    "HRV": 0.75,
}
#: Full-disk lines/columns of the two grids.
VISIR_N = 3712
HRV_N = 11136
#: Stored grids (largest extent used) per mode and resolution.
GRIDS = {
    "fes": {"3km": (VISIR_N, VISIR_N), "1km": (HRV_N, HRV_N)},
    "rss": {"3km": (1392, VISIR_N), "1km": (4176, HRV_N)},
}
CADENCE_MIN = {"fes": 15, "rss": 5}
#: Products in the scratch download cache are dropped this long after their last use.
CACHE_SECONDS = 1800
_HRV_WINDOW_KEYS = tuple(
    f"{w}_{k}"
    for w in ("lower", "upper")
    for k in ("south_line", "north_line", "east_column", "west_column")
)

_BAND_SCALARS: dict[str, dict[str, Any]] = {
    "cal_slope": {
        "units": "mW m-2 sr-1 (cm-1)-1",
        "long_name": "nominal count-to-radiance slope (Level15ImageCalibration CalSlope)",
    },
    "cal_offset": {
        "units": "mW m-2 sr-1 (cm-1)-1",
        "long_name": "nominal count-to-radiance offset (Level15ImageCalibration CalOffset)",
    },
    "radiance_type": {
        "long_name": "radiance type the file declares for the band",
        "flag_values": [1, 2, 3],
        "flag_meanings": "spectral effective spectral_with_correction",
    },
    "earth_model": {
        "long_name": "TypeOfEarthModel: 1 before the December 2017 georeferencing fix "
        "(data shifted 1.5 km north-west), 2 after",
    },
    **{
        f"{k}": {
            "long_name": f"HRV {k.replace('_', ' ')} (file numbering: lines from 1 in the "
            "south, columns from 1 in the east)",
            "comment": "HRV only; NaN for the other bands and for the upper window in RSS",
        }
        for k in _HRV_WINDOW_KEYS
    },
}

#: Where each satellite and mode was, from the Data Store's monthly product counts
#: (probe of 2026-12-31): ``(collection, first day, end day exclusive or None)``. A span
#: only says where to search; the store does not split at its edges.
SPANS: dict[tuple[int, str], tuple[tuple[str, str, str | None], ...]] = {
    (8, "fes"): (
        ("fes", "2004-01-01", "2007-06-01"),  # 114070 scans
        ("fes", "2007-12-01", "2008-04-01"),  # 5860 scans
        ("fes", "2008-05-01", "2008-06-01"),  # 520 scans
        ("fes", "2008-11-01", "2009-01-01"),  # 2026 scans
        ("fes", "2009-04-01", "2009-05-01"),  # 544 scans
        ("fes", "2009-08-01", "2009-09-01"),  # 574 scans
        ("fes", "2013-01-01", "2013-03-01"),  # 94 scans
        ("fes", "2013-05-01", "2013-06-01"),  # 23 scans
        ("fes", "2013-07-01", "2013-08-01"),  # 773 scans
        ("fes", "2013-09-01", "2013-10-01"),  # 1 scans
        ("fes", "2013-11-01", "2013-12-01"),  # 1 scans
        ("fes", "2014-11-01", "2015-01-01"),  # 634 scans
        ("fes", "2015-04-01", "2015-06-01"),  # 2903 scans
        ("fes", "2015-07-01", "2015-08-01"),  # 1 scans
        ("fes", "2015-11-01", "2016-01-01"),  # 905 scans
        ("fes", "2016-03-01", "2016-04-01"),  # 1 scans
        ("fes", "2016-05-01", "2016-06-01"),  # 10 scans
        ("iodc", "2017-02-01", "2022-07-01"),  # 186210 scans
    ),
    (8, "rss"): (
        ("rss", "2008-05-01", "2013-02-01"),  # 429039 scans
        ("rss", "2013-03-01", "2013-12-01"),  # 22921 scans
        ("rss", "2014-03-01", "2015-01-01"),  # 6387 scans
        ("rss", "2015-03-01", "2016-01-01"),  # 6630 scans
        ("rss", "2016-03-01", "2016-07-01"),  # 3378 scans
        ("rss", "2021-06-01", "2021-07-01"),  # 1 scans
    ),
    (9, "fes"): (
        ("fes", "2006-05-01", "2006-06-01"),  # 2 scans
        ("fes", "2006-09-01", "2013-03-01"),  # 221006 scans
        ("fes", "2014-01-01", "2014-03-01"),  # 672 scans
        ("fes", "2016-10-01", "2016-11-01"),  # 188 scans
        ("fes", "2018-05-01", "2018-06-01"),  # 146 scans
        ("fes", "2018-07-01", "2018-08-01"),  # 18 scans
        ("fes", "2019-01-01", "2019-02-01"),  # 673 scans
        ("fes", "2019-05-01", "2019-06-01"),  # 14 scans
        ("fes", "2019-07-01", "2019-08-01"),  # 3 scans
        ("fes", "2020-01-01", "2020-02-01"),  # 1344 scans
        ("fes", "2021-12-01", "2022-02-01"),  # 1465 scans
        ("iodc", "2022-06-01", None),  # 160568 scans
    ),
    (9, "rss"): (
        ("rss", "2013-02-01", "2020-01-01"),  # 482664 scans
        ("rss", "2020-03-01", "2021-02-01"),  # 7184 scans
        ("rss", "2021-03-01", "2021-11-01"),  # 6557 scans
        ("rss", "2022-01-01", "2022-02-01"),  # 576 scans
    ),
    (10, "fes"): (
        ("fes", "2012-12-01", "2018-03-01"),  # 178312 scans
        ("fes", "2021-04-01", "2021-05-01"),  # 1 scans
        ("fes", "2023-03-01", None),  # 131834 scans
    ),
    (10, "rss"): (
        ("rss", "2018-03-01", "2023-04-01"),  # 444104 scans
    ),
    (11, "fes"): (
        ("fes", "2018-02-01", "2023-04-01"),  # 174351 scans
        ("fes", "2024-08-01", "2024-09-01"),  # 258 scans
        ("fes", "2025-11-01", "2025-12-01"),  # 97 scans
        ("fes", "2026-04-01", "2026-05-01"),  # 338 scans
    ),
    (11, "rss"): (
        ("rss", "2018-06-01", "2018-08-01"),  # 2 scans
        ("rss", "2018-11-01", "2018-12-01"),  # 1 scans
        ("rss", "2021-06-01", "2021-08-01"),  # 2 scans
        ("rss", "2021-09-01", "2021-11-01"),  # 2 scans
        ("rss", "2022-03-01", "2022-04-01"),  # 1 scans
        ("rss", "2022-06-01", "2022-07-01"),  # 1 scans
        ("rss", "2023-03-01", None),  # 343117 scans
    ),
}


def _spans(sat: int, mode: str) -> tuple[Generation, ...]:
    out = []
    for collection, start, end in SPANS[(sat, mode)]:
        s = dt.datetime.fromisoformat(start)
        out.append(
            Generation(
                s,
                dt.datetime.fromisoformat(end) if end else None,
                "",
                COLLECTIONS[collection],
            )
        )
    return tuple(out)


class DataStoreSource:
    """The EUMETSAT Data Store, as the framework's "source store"."""

    def __init__(self) -> None:
        """Connect lazily: nothing is opened until the first search or download."""
        self._ds = None
        self._cols: dict[str, Any] = {}

    def datastore(self) -> Any:
        """The authenticated Data Store (credentials from the shared config)."""
        if self._ds is None:
            import eumdac

            from planetary_datasets.config import get_config

            key, secret = get_config().credentials.require(
                "eumetsat_consumer_key", "eumetsat_consumer_secret"
            )
            self._ds = eumdac.DataStore(eumdac.AccessToken((key, secret)))
        return self._ds

    def collection(self, cid: str) -> Any:
        """A Data Store collection, cached."""
        if cid not in self._cols:
            self._cols[cid] = self.datastore().get_collection(cid)
        return self._cols[cid]


def _query(collection: str, start: dt.datetime, end: dt.datetime) -> str:
    return f"{collection}|{start.isoformat()}|{end.isoformat()}"


class SeviriMat(MatMission):
    """One MSG satellite in one scanning mode (FES or RSS)."""

    projection_name = "seviri_imager_projection"
    instrument = "SEVIRI"
    line_times = True
    scan_direction = "south_to_north"
    line_time_method = (
        "exact per line: each line's acquisition time from the Level 1.5 line headers "
        "(<band>_line_time); SEVIRI scans the disk from south to north, one line of "
        "3 km (three of HRV) per east-west sweep"
    )
    grace = dt.timedelta(hours=3)
    band_scalars = _BAND_SCALARS

    def __init__(self, sat: int, mode: str) -> None:
        """Meteosat ``sat`` (8-11) in ``mode`` (``fes`` or ``rss``)."""
        self.sat = sat
        self.mode = mode
        self.token = SATELLITE_TOKEN[sat]
        self.name = f"meteosat{sat}_{mode}"
        self.store_name = f"meteosat{sat}_seviri_{mode}"
        self.platform = f"Meteosat-{sat}"
        what = "Rapid Scanning Service" if mode == "rss" else "Full Earth Scan"
        self.title = f"Meteosat-{sat} ({self.token}) SEVIRI Level 1.5, {what}, materialised"
        self.resolutions = {"3km": VISIR_BANDS, "1km": ("HRV",)}
        self.grid = dict(GRIDS[mode])
        self.spans = _spans(sat, mode)
        self.cadence = dt.timedelta(minutes=CADENCE_MIN[mode])

    # -- naming and attrs
    def keepbits(self, band: str) -> tuple[int, bool]:
        """Bits kept for ``band`` (the ``seviri`` family's table)."""
        from planetary_datasets.providers.geo import keepbits as kb

        return kb.keepbits_for(f"meteosat{self.sat}", band)

    def band_attrs(self, band: str) -> dict[str, Any]:
        """CF attributes of a band variable."""
        reflective = band in REFLECTIVE
        return {
            "long_name": f"SEVIRI {band} "
            + ("reflectance" if reflective else "brightness temperature"),
            "standard_name": "toa_bidirectional_reflectance"
            if reflective
            else "toa_brightness_temperature",
            "units": "%" if reflective else "K",
            "central_wavelength_um": WAVELENGTH_UM[band],
            "comment": "satpy seviri_l1b_native, calib_mode nominal"
            + (", Earth-Sun distance corrected" if reflective else "")
            + "; zero (no data) counts are NaN",
        }

    def url(self, path: str) -> str:
        """A product's location, for logs and the ledger."""
        return f"eumetsat-datastore://{path}"

    # -- the nominal grid
    def nominal_nav(self, res: str) -> dict[str, float]:
        """The nominal grid of a new store (satpy's native-format area, north up)."""
        ny, nx = self.grid[res]
        n_full = HRV_N if res == "1km" else VISIR_N
        step_km = 1.0001343 if res == "1km" else 3.0004032
        h = 35785831.0
        step = step_km * 1000.0 / h
        # Satpy's native area: pixel centres symmetric about the centre of the full grid.
        centre = (n_full - 1) / 2.0
        return {
            "longitude_of_projection_origin": 9.5 if self.mode == "rss" else 0.0,
            "latitude_of_projection_origin": 0.0,
            "perspective_point_height": h,
            "semi_major_axis": 6378169.0,
            "semi_minor_axis": 6356583.8,
            "sweep_angle_axis": 1,
            "x_scale_factor": step,
            "x_add_offset": -centre * step,
            "y_scale_factor": -step,
            "y_add_offset": centre * step,
            "valid_ny": ny,
            "valid_nx": nx,
            "valid_y0": 0,
            "valid_x0": 0,
        }

    def coordinates(self, res: str, nav: dict[str, float]) -> tuple[np.ndarray, np.ndarray]:
        """Scan angles of a scan's grid, from its affine navigation."""
        x = nav["x_add_offset"] + np.arange(int(nav["valid_nx"])) * nav["x_scale_factor"]
        y = nav["y_add_offset"] + np.arange(int(nav["valid_ny"])) * nav["y_scale_factor"]
        return x, y

    # -- listing
    def source_store(self) -> Any:
        """The Data Store."""
        return DataStoreSource()

    def day_prefixes(self, day: dt.date, span: Generation) -> list[str]:
        """One search per day: ``collection|start|end``."""
        start = dt.datetime.combine(day, dt.time())
        return [_query(span.product, start, start + dt.timedelta(days=1))]

    def hour_prefixes(self, start: dt.datetime, end: dt.datetime, span: Generation) -> list[str]:
        """One search over the window: ``collection|start|end``."""
        s = start.replace(minute=0, second=0, microsecond=0)
        return [_query(span.product, s, end + dt.timedelta(hours=1))]

    def slot_of(self, sensing_start: dt.datetime) -> int:
        """The nominal slot: the repeat cycle's start (FES 15, RSS 5 minutes)."""
        step = int(self.cadence.total_seconds())
        s = to_seconds(sensing_start.replace(tzinfo=None))
        return s - s % step

    def list_files(self, store: Any, prefixes: Iterable[str]) -> list[FileInfo]:
        """Every band of every slot found: one FileInfo per band, all naming the product."""
        out: dict[int, FileInfo] = {}
        for prefix in prefixes:
            cid, start, end = prefix.split("|")
            results = store.collection(cid).search(
                dtstart=dt.datetime.fromisoformat(start),
                dtend=dt.datetime.fromisoformat(end),
                sat=self.token,
                sort="start,time,1",
            )
            for p in results:
                pid = str(p)
                if not pid.startswith(self.token):
                    continue
                slot = self.slot_of(p.sensing_start)
                size = int(getattr(p, "size", 0) or 0) * 1024
                old = out.get(slot)
                if old is not None and old.path >= f"{cid}/{pid}":
                    continue  # a re-processed copy: keep the latest product id
                out[slot] = FileInfo("*", slot, f"{cid}/{pid}", size, None, 0)
        files = []
        for info in out.values():
            for band in self.bands():
                files.append(FileInfo(band, info.slot, info.path, info.size, None, 0))
        return files

    # -- decoding
    def fetch(self, store: Any, path: str, scratch: str) -> Path:
        """The product's .nat in the scratch cache: downloaded once for all its bands."""
        cache = Path(scratch) / "seviri"
        cache.mkdir(parents=True, exist_ok=True)
        cid, pid = path.split("/", 1)
        nat = cache / f"{pid}.nat"
        with open(cache / f"{pid}.lock", "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                if not nat.exists():
                    _evict(cache)
                    _download(store, cid, pid, cache, nat)
                os.utime(nat)
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
        return nat

    def read(self, store: Any, band: str, files: list[FileInfo], scratch: str) -> BandData:
        """One band of one scan: the product is downloaded once and shared by its bands."""
        nat = self.fetch(store, files[0].path, scratch)
        return read_native(nat, band, self.mode, self.grid[self.res_of(band)])


def _evict(cache: Path) -> None:
    now = time.time()
    for f in cache.glob("*.nat"):
        try:
            if now - f.stat().st_mtime > CACHE_SECONDS:
                f.unlink()
                (cache / f"{f.stem}.lock").unlink(missing_ok=True)
        except FileNotFoundError:
            continue


def _download(store: DataStoreSource, cid: str, pid: str, cache: Path, nat: Path) -> None:
    """Download the product zip (about two thirds of the .nat) and unpack the .nat."""
    product = store.datastore().get_product(collection_id=cid, product_id=pid)
    part = cache / f"{pid}.zip.part"
    t0 = time.perf_counter()
    try:
        with product.open() as src, open(part, "wb") as out:
            shutil.copyfileobj(src, out, 1 << 20)
        with zipfile.ZipFile(part) as z:
            name = next(n for n in z.namelist() if n.endswith(".nat"))
            tmp = cache / f"{pid}.nat.part"
            with z.open(name) as src, open(tmp, "wb") as out:
                shutil.copyfileobj(src, out, 1 << 20)
        os.replace(tmp, nat)
    finally:
        part.unlink(missing_ok=True)
    logger.debug(f"{pid}: {nat.stat().st_size / 1e6:.0f} MB in {time.perf_counter() - t0:.0f}s")


def _cds_seconds(acq: np.ndarray) -> np.ndarray:
    secs = (
        acq.astype("datetime64[ns]") - np.datetime64("1970-01-01T00:00:00", "ns")
    ) / np.timedelta64(1, "s")
    secs = np.asarray(secs, dtype="f8")
    secs[np.isnat(acq)] = np.nan
    return secs


def assemble(
    values: np.ndarray,
    acq: np.ndarray,
    windows: list[tuple[int, int, int, int]],
    is_full_disk: bool,
    n_full: int,
    shape: tuple[int, int],
) -> tuple[np.ndarray, np.ndarray, tuple[int, int]]:
    """Turn satpy's un-padded band north up and west left, on the stored grid.

    Args:
        values: The band as satpy reads it with ``fill_disk=False``: rows from south to
            north, columns from east to west. For FES, all lines of the full grid (HRV:
            each window's lines hold that window's columns); otherwise the window's lines.
        acq: Each of those rows' acquisition time, seconds since 1970 (NaN if none).
        windows: ``(south, north, east, west)`` per window, in file numbering (from 1).
        is_full_disk: Whether ``values`` spans the full grid's lines.
        n_full: Lines (and columns) of the full grid.
        shape: The stored ``(ny, nx)``: the northern ``ny`` rows of the full grid.

    Returns:
        ``(data, line_times, (y0, x0))``: the data's bounding box in stored orientation,
        its rows' times, and where the box sits in the stored arrays.
    """
    y_lo = min(n_full - w[1] for w in windows)
    y_hi = max(n_full - w[0] for w in windows) + 1
    x_lo = min(n_full - w[3] for w in windows)
    x_hi = max(n_full - w[2] for w in windows) + 1
    ny, nx = shape
    if y_hi > ny or nx != n_full:
        raise ValueError(f"data rows {y_lo}..{y_hi} do not fit the stored {shape}")
    data = np.full((y_hi - y_lo, x_hi - x_lo), np.nan, dtype=np.float32)
    line = np.full(y_hi - y_lo, np.nan)
    used = 0
    for k, (south, north, east, west) in enumerate(windows):
        nl, nc = north - south + 1, west - east + 1
        if is_full_disk:
            block, times = values[south - 1 : north], acq[south - 1 : north]
        else:
            block, times = values[used : used + nl], acq[used : used + nl]
            used += nl
        if block.shape != (nl, nc):
            raise ValueError(f"window {k} is {block.shape}, not {(nl, nc)}")
        r0, c0 = n_full - north - y_lo, n_full - west - x_lo
        data[r0 : r0 + nl, c0 : c0 + nc] = block[::-1, ::-1]
        line[r0 : r0 + nl] = times[::-1]
    return data, line, (y_lo, x_lo)


def read_native(nat: Path, band: str, mode: str, shape: tuple[int, int]) -> BandData:
    """One band of a Level 1.5 native file, calibrated by satpy and turned north up.

    Args:
        nat: The ``.nat`` file.
        band: SEVIRI channel name.
        mode: ``fes`` or ``rss`` (the stored grid's extent).
        shape: The stored ``(ny, nx)``.

    Returns:
        The band on the scan's own grid (the bounding box of its data, north up and west
        left), with its navigation, times and per-line acquisition times.
    """
    import warnings

    import dask
    from satpy import Scene

    hrv = band == "HRV"
    n_full = HRV_N if hrv else VISIR_N
    with warnings.catch_warnings(), dask.config.set(scheduler="synchronous"):
        warnings.simplefilter("ignore")
        scene = Scene([str(nat)], reader="seviri_l1b_native", reader_kwargs={"fill_disk": False})
        if band not in scene.available_dataset_names():
            raise KeyError(f"{nat.name}: no {band}")
        scene.load([band])
        da = scene[band]
        fh = next(iter(scene._readers["seviri_l1b_native"].file_handlers.values()))[0]
        values = da.values.astype(np.float32, copy=False)
        acq = _cds_seconds(da.coords["acq_time"].values)
        bounds = fh.image_boundaries.get_img_bounds({"name": band}, fh.is_roi())
        area = da.attrs["area"]
        orbital = fh._get_orbital_parameters()
        proj = fh.mda["projection_parameters"]
        h15 = fh.header["15_DATA_HEADER"]
        cal = h15["RadiometricProcessing"]["Level15ImageCalibration"]
        ci = (
            ["VIS006", "VIS008", "IR_016", "IR_039", "WV_062", "WV_073", "IR_087", "IR_097"]
            + ["IR_108", "IR_120", "IR_134", "HRV"]
        ).index(band)
        rad_type = fh._get_radiance_type(band) if hasattr(fh, "_get_radiance_type") else None
        earth_model = int(h15["GeometricProcessing"]["EarthModel"]["TypeOfEarthModel"])
        t_start = fh.observation_start_time
        t_end = fh.observation_end_time
        is_full_disk = bool(fh.mda["is_full_disk"])
        del scene
    windows = list(zip(*[list(map(int, bounds[k])) for k in bounds]))
    data, line, (y_lo, x_lo) = assemble(values, acq, windows, is_full_disk, n_full, shape)
    del values
    y_hi, x_hi = y_lo + data.shape[0], x_lo + data.shape[1]
    # Coordinates: satpy's area of the first window, as an affine over the full grid.
    first = area.defs[0] if hasattr(area, "defs") else area
    xs, ys = first.get_proj_vectors()
    hgt = float(proj["h"])
    south, north, east, west = windows[0]
    # File column c (from the east) is xs[c - east]; stored column j is c = n_full - j.
    x_step = -(float(xs[1]) - float(xs[0])) / hgt  # radians per stored column (> 0)
    x_at_east = float(xs[0]) / hgt
    y_step = -(float(ys[1]) - float(ys[0])) / hgt  # radians per stored row (< 0)
    y_at_south = float(ys[0]) / hgt
    nav: dict[str, float] = {
        "longitude_of_projection_origin": float(proj["ssp_longitude"]),
        "latitude_of_projection_origin": 0.0,
        "perspective_point_height": hgt,
        "semi_major_axis": float(proj["a"]),
        "semi_minor_axis": float(proj["b"]),
        "sweep_angle_axis": 1,
        "subsatellite_lon": float(orbital["satellite_nominal_longitude"]),
        "subsatellite_lat": float(orbital["satellite_nominal_latitude"]),
        "x_scale_factor": x_step,
        "x_add_offset": x_at_east + ((n_full - x_lo) - east) * (-x_step),
        "y_scale_factor": y_step,
        "y_add_offset": y_at_south + ((n_full - y_lo) - south) * (-y_step),
        "valid_ny": y_hi - y_lo,
        "valid_nx": x_hi - x_lo,
        "valid_y0": y_lo,
        "valid_x0": x_lo,
    }
    if "satellite_actual_longitude" in orbital:
        nav["satellite_actual_lon"] = float(orbital["satellite_actual_longitude"])
        nav["satellite_actual_lat"] = float(orbital["satellite_actual_latitude"])
        nav["satellite_actual_distance"] = _distance(
            nav["satellite_actual_lon"],
            nav["satellite_actual_lat"],
            float(orbital["satellite_actual_altitude"]),
            float(proj["a"]),
            float(proj["b"]),
        )
    x = nav["x_add_offset"] + np.arange(x_hi - x_lo) * x_step
    y = nav["y_add_offset"] + np.arange(y_hi - y_lo) * y_step
    start_s = to_seconds(t_start) + t_start.microsecond / 1e6
    end_s = to_seconds(t_end) + t_end.microsecond / 1e6
    line_time = (line - start_s).astype(np.float32)
    scalars: dict[str, float] = {
        "cal_slope": float(cal["CalSlope"][ci]),
        "cal_offset": float(cal["CalOffset"][ci]),
        "radiance_type": float(rad_type) if rad_type is not None else float("nan"),
        "earth_model": float(earth_model),
    }
    if hrv:
        for w, name in enumerate(("lower", "upper")):
            for k, key in enumerate(("south_line", "north_line", "east_column", "west_column")):
                scalars[f"{name}_{key}"] = (
                    float(windows[w][k]) if w < len(windows) else float("nan")
                )
    return BandData({band: data}, nav, x, y, start_s, end_s, line_time, scalars)


def _distance(lon: float, lat: float, alt: float, a: float, b: float) -> float:
    """Distance from the Earth's centre of a geodetic position on the (a, b) ellipsoid."""
    lon_r, lat_r = np.deg2rad(lon), np.deg2rad(lat)
    e2 = 1 - (b / a) ** 2
    n = a / np.sqrt(1 - e2 * np.sin(lat_r) ** 2)
    xx = (n + alt) * np.cos(lat_r) * np.cos(lon_r)
    yy = (n + alt) * np.cos(lat_r) * np.sin(lon_r)
    zz = (n * (1 - e2) + alt) * np.sin(lat_r)
    return float(np.sqrt(xx * xx + yy * yy + zz * zz))


def _make(sat: int, mode: str) -> Callable[[], MatMission]:
    return lambda: SeviriMat(sat, mode)


MISSIONS: dict[str, Callable[[], MatMission]] = {
    f"meteosat{sat}_{mode}": _make(sat, mode) for (sat, mode) in SPANS
}

"""MTG-I FCI L1c full disk in the materialised per-resolution stores.

Meteosat Third Generation Imager-1 (MTG-I1, Meteosat-12) carries the Flexible Combined
Imager. EUMETSAT's Data Store publishes its L1c full disk in two collections, both one
product per 10-minute repeat cycle, each product forty netCDF "chunk" files (south to
north) plus a trailer:

==========  ===============  ======================================================
mission     collection       stores (``bkr/geo/materialized/``)
==========  ===============  ======================================================
mtgi1_fdhsi ``EO:EUM:DAT:0662``  ``mtgi1_fci_fdhsi_1km``: vis_04 .. nir_22 (8 bands)
                             ``mtgi1_fci_fdhsi_2km``: ir_38 .. ir_133 (8 bands)
mtgi1_hrfi  ``EO:EUM:DAT:0665``  ``mtgi1_fci_hrfi_500m``: vis_06, nir_22
                             ``mtgi1_fci_hrfi_1km``: ir_38, ir_105
==========  ===============  ======================================================

The layout is that of :mod:`.materialized`; this module only lists and decodes.

Orientation. The L1c reference grid has its origin in the south-west, rows increasing
northward and the azimuth ``x`` positive towards the west. The stores keep the house
orientation of the other imagers instead: row 0 is the northern edge, column 0 the
western one, and ``x``/``y`` are PROJ-style geostationary scan angles (``x`` positive
east, ``y`` positive north). So each disk is flipped north-south on write, ``x`` is the
negated file azimuth and ``y`` the file elevation read from the northern edge. The
per-scan ``x_scale_factor``/``x_add_offset``/``y_scale_factor``/``y_add_offset`` are in
the store's convention: ``x = x_add_offset + i * x_scale_factor`` for stored column ``i``.

Calibration follows satpy's ``fci_l1c_nc`` defaults (no clipping of negative radiances):
counts outside ``valid_range`` are NaN; radiance is ``count * scale_factor + add_offset``
(ir_38's warm counts, 4096..8191, use ``warm_scale_factor``/``warm_add_offset``);
reflectance (%) is ``100 * pi * radiance * d**2 / channel_effective_solar_irradiance``
with ``d`` the chunk's mean Earth-Sun distance in AU; brightness temperature (K) is the
PUG's ``c2 vc / (a ln(1 + c1 vc**3 / radiance)) - b / a``. All in float32, as satpy.
Reflectance and brightness temperature, rather than effective radiance, so the stores
hold the same quantities as the AHI and AMI ones and as satpy gives by default; each
band's per-scan conversion coefficients are kept along ``t``, so radiance can be
recovered.

Timing. Every pixel of an L1c chunk has an index into the chunk's geometric data vectors,
whose ``time`` is the UTC at which that part of the swath was observed. A row's pixels
span up to ~28 s (median 16 s: FCI sweeps tilted east-west swaths while stepping north),
so ``<band>_line_time`` is each row's median pixel time, good to about +-15 s; the band's
``time_start``/``time_end`` are its earliest and latest pixel times.

Run::

    python -m planetary_datasets.providers.geo.materialized --mission mtgi1_fdhsi --live --backfill
    python -m planetary_datasets.providers.geo.materialized --mission mtgi1_hrfi --live --backfill
"""

from __future__ import annotations

import concurrent.futures as cf
import datetime as dt
import fcntl
import glob
import os
import re
import shutil
import time
import warnings
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import numpy as np
from loguru import logger

from planetary_datasets.providers.geo.materialized import (
    BandData,
    MatMission,
)
from planetary_datasets.providers.virtualized.geo_res import FileInfo, Generation, to_seconds

#: Seconds from 1970-01-01 to 2000-01-01 00:00:00, the L1c time epoch.
FCI_EPOCH_UNIX = 946684800.0
#: Data Store collections by mode.
COLLECTIONS = {"fdhsi": "EO:EUM:DAT:0662", "hrfi": "EO:EUM:DAT:0665"}
#: The first repeat cycle in the Data Store (both collections; probe of 2026-12-31).
ARCHIVE_START = dt.datetime(2024, 9, 24, 8, 30)
FDHSI_BANDS = {
    "1km": ("vis_04", "vis_05", "vis_06", "vis_08", "vis_09", "nir_13", "nir_16", "nir_22"),
    "2km": ("ir_38", "wv_63", "wv_73", "ir_87", "ir_97", "ir_105", "ir_123", "ir_133"),
}
HRFI_BANDS = {"500m": ("vis_06", "nir_22"), "1km": ("ir_38", "ir_105")}
#: Reference grid per resolution: columns (= rows), and the file's x packing (scale,
#: offset; the packed value is the 1-based column, the file's y is its negation).
FCI_GRID = {
    "500m": (22272, -1.39717882e-05, 0.15559682),
    "1km": (11136, -2.79435763e-05, 0.1556038),
    "2km": (5568, -5.58871526e-05, 0.15561778),
}
CENTRAL_WAVELENGTH_UM = {
    "vis_04": 0.444,
    "vis_05": 0.510,
    "vis_06": 0.640,
    "vis_08": 0.865,
    "vis_09": 0.914,
    "nir_13": 1.380,
    "nir_16": 1.610,
    "nir_22": 2.250,
    "ir_38": 3.80,
    "wv_63": 6.30,
    "wv_73": 7.35,
    "ir_87": 8.70,
    "ir_97": 9.66,
    "ir_105": 10.50,
    "ir_123": 12.30,
    "ir_133": 13.30,
}
#: Per-band per-scan calibration scalars, from each band's ``measured`` group.
FCI_BAND_SCALARS: dict[str, dict[str, Any]] = {
    "radiance_unit_conversion_coefficient": {
        "units": "(W m-2 sr-1 um-1) / (mW m-2 sr-1 (cm-1)-1)",
        "long_name": "factor from radiance per wavenumber to radiance per wavelength",
    },
    "channel_effective_solar_irradiance": {
        "units": "mW m-2 (cm-1)-1",
        "long_name": "channel effective solar irradiance at 1 AU (VIS/NIR bands)",
    },
    "earth_sun_distance": {"units": "au", "long_name": "mean Earth-Sun distance of the scan"},
    "radiance_to_bt_conversion_coefficient_wavenumber": {"units": "cm-1", "long_name": "vc"},
    "radiance_to_bt_conversion_coefficient_a": {"units": "1", "long_name": "a"},
    "radiance_to_bt_conversion_coefficient_b": {"units": "K", "long_name": "b"},
    "radiance_to_bt_conversion_constant_c1": {"units": "1", "long_name": "c1"},
    "radiance_to_bt_conversion_constant_c2": {"units": "1", "long_name": "c2"},
    "central_wavelength_actual": {"units": "um", "long_name": "actual central wavelength"},
}
_FILL_F4 = 9.96921e36
#: A product directory with no activity for this long is from a dead or finished run.
_STALE_SECONDS = 1800
#: Chunk files downloaded at once per product.
DOWNLOAD_THREADS = 8
_PRODUCT = re.compile(
    r"MTI(?P<sat>\d)\+FCI-1C-RRAD-(?P<mode>FDHSI|HRFI)-(?P<cov>FD|Q4)--x-x---x_C_EUMT_"
    r"(?P<proc>\d{14})_(?P<fac>[A-Z0-9]+)_(?P<env>[A-Z]+)_(?P<s>\d{14})_(?P<e>\d{14})_"
    r"(?P<pm>[A-Z])_(?P<sc>[A-Z]?)_(?P<dm>[A-Z])_(?P<rc>\d{4})_0000$"
)


def parse_product(name: str) -> dict[str, Any] | None:
    """Fields of a full-disk product id, with ``slot`` (seconds); None for anything else.

    The slot is the nominal repeat-cycle start, as satpy's ``nominal_start_time``:
    midnight of the observation start plus ``(repeat cycle in day - 1) * 10`` minutes.
    """
    m = _PRODUCT.search(name)
    if m is None or m["cov"] != "FD":
        return None
    start = dt.datetime.strptime(m["s"], "%Y%m%d%H%M%S")
    day = start.replace(hour=0, minute=0, second=0)
    slot = day + dt.timedelta(minutes=10 * (int(m["rc"]) - 1))
    return {
        "satellite": int(m["sat"]),
        "mode": m["mode"].lower(),
        "slot": to_seconds(slot),
        "start": start,
        "end": dt.datetime.strptime(m["e"], "%Y%m%d%H%M%S"),
        "processed": dt.datetime.strptime(m["proc"], "%Y%m%d%H%M%S"),
        "environment": m["env"],
    }


class DataStoreSource:
    """A lazily authenticated EUMETSAT Data Store handle (one per process)."""

    def __init__(self) -> None:
        self._ds = None

    @property
    def datastore(self) -> Any:
        if self._ds is None:
            from planetary_datasets.providers.eumetsat.mtg import open_datastore

            self._ds = open_datastore()
        return self._ds

    def search(self, collection: str, start: dt.datetime, end: dt.datetime) -> list[Any]:
        """Every product of ``collection`` sensed in ``[start, end)``."""
        col = self.datastore.get_collection(collection)
        return list(col.search(dtstart=start, dtend=end))

    def product(self, collection: str, product_id: str) -> Any:
        return self.datastore.get_product(collection_id=collection, product_id=product_id)


def _f(value: Any) -> float:
    value = float(np.ravel(value)[0])
    return float("nan") if abs(value) >= _FILL_F4 * 0.999 else value


def _vector(f: Any, path: str) -> np.ndarray:
    v = np.asarray(f[path][()], dtype="f8")
    v[np.abs(v) >= _FILL_F4 * 0.999] = np.nan
    return v


def calibrate(counts: np.ndarray, g: Any, band: str, sun_au: float) -> np.ndarray:
    """One chunk's counts to reflectance (%) or brightness temperature (K), as satpy."""
    er = g["effective_radiance"]
    lo, hi = (int(v) for v in er.attrs["valid_range"])
    valid = (counts >= lo) & (counts <= hi)
    c = counts.astype(np.float32)
    scale = np.float32(np.ravel(er.attrs["scale_factor"])[0])
    offset = np.float32(np.ravel(er.attrs["add_offset"])[0])
    rad = c * scale + offset
    if band == "ir_38" and "warm_scale_factor" in er.attrs:
        warm = (counts > 2**12 - 1) & (counts <= 2**13 - 1)
        ws = np.float32(np.ravel(er.attrs["warm_scale_factor"])[0])
        wo = np.float32(np.ravel(er.attrs["warm_add_offset"])[0])
        rad = np.where(warm, c * ws + wo, rad)
    rad[~valid] = np.nan
    if band.startswith(("vis", "nir")):
        cesi = np.float32(_f(g["channel_effective_solar_irradiance"][()]))
        return 100 * rad * np.float32(np.pi) * np.float32(sun_au) ** np.float32(2) / cesi
    vc = np.float32(_f(g["radiance_to_bt_conversion_coefficient_wavenumber"][()]))
    a = np.float32(_f(g["radiance_to_bt_conversion_coefficient_a"][()]))
    b = np.float32(_f(g["radiance_to_bt_conversion_coefficient_b"][()]))
    c1 = np.float32(_f(g["radiance_to_bt_conversion_constant_c1"][()]))
    c2 = np.float32(_f(g["radiance_to_bt_conversion_constant_c2"][()]))
    with np.errstate(divide="ignore", invalid="ignore"):
        nom = c2 * vc
        denom = a * np.log(1 + (c1 * vc ** np.float32(3.0)) / rad)
        return (nom / denom - b / a).astype(np.float32)


class FciMat(MatMission):
    """MTG-I FCI L1c full disk, one acquisition mode (FDHSI or HRFI)."""

    projection_name = "mtg_geos_projection"
    grace = dt.timedelta(hours=1)
    band_scalars = FCI_BAND_SCALARS
    line_times = True
    scan_direction = "south_to_north"
    line_time_method = (
        "per row, the median of the L1c per-pixel times (index_map into the chunk's "
        "geometric time vector); a row's pixels span up to ~28 s (median 16 s), so a "
        "line's time is good to about +-15 s"
    )
    region = "eumetsat"

    def __init__(self, satellite: int, mode: str) -> None:
        self.satellite = satellite
        self.mode = mode
        self.collection = COLLECTIONS[mode]
        self.name = f"mtgi{satellite}_{mode}"
        self.store_name = f"mtgi{satellite}_fci_{mode}"
        self.platform = f"MTG-I{satellite}"
        self.instrument = "FCI"
        self.title = f"MTG-I{satellite} FCI L1c full disk ({mode.upper()}), materialised"
        self.resolutions = dict(FDHSI_BANDS if mode == "fdhsi" else HRFI_BANDS)
        self.grid = {res: (FCI_GRID[res][0],) * 2 for res in self.resolutions}
        self.spans = (Generation(ARCHIVE_START),)
        self.bucket = self.collection

    # -- naming and layout
    def url(self, path: str) -> str:
        return f"eumetsat-datastore://{self.collection}/{path}"

    def group(self, band: str) -> str:
        return f"data/{band}{'_hr' if self.mode == 'hrfi' else ''}/measured"

    def band_attrs(self, band: str) -> dict[str, Any]:
        vis = band.startswith(("vis", "nir"))
        return {
            "long_name": f"FCI {band} " + ("reflectance" if vis else "brightness temperature"),
            "standard_name": "toa_bidirectional_reflectance"
            if vis
            else "toa_brightness_temperature",
            "units": "%" if vis else "K",
            "central_wavelength_um": CENTRAL_WAVELENGTH_UM[band],
            "comment": "calibrated as satpy fci_l1c_nc (no negative-radiance clipping); "
            "row 0 is the northern edge. Radiance: see <band>_* conversion coefficients.",
        }

    def nominal_nav(self, res: str) -> dict[str, float]:
        n, sx, ox = FCI_GRID[res]
        return {
            "longitude_of_projection_origin": 0.0,
            "latitude_of_projection_origin": 0.0,
            "perspective_point_height": 35786400.0,
            "semi_major_axis": 6378137.0,
            "semi_minor_axis": 6356752.31424518,
            "sweep_angle_axis": 1,
            **self._store_axes(n, n, sx, ox, -sx, -ox),
        }

    @staticmethod
    def _store_axes(
        ny: int, nx: int, sx: float, ox: float, sy: float, oy: float
    ) -> dict[str, float]:
        """The file's packing (1-based column/row from the south-west) in store terms."""
        return {
            "x_scale_factor": -sx,
            "x_add_offset": -(ox + sx),
            "y_scale_factor": -sy,
            "y_add_offset": oy + ny * sy,
            "valid_ny": ny,
            "valid_nx": nx,
            "valid_y0": 0,
            "valid_x0": 0,
        }

    def coordinates(self, res: str, nav: dict[str, float]) -> tuple[np.ndarray, np.ndarray]:
        x = nav["x_add_offset"] + np.arange(int(nav["valid_nx"])) * nav["x_scale_factor"]
        y = nav["y_add_offset"] + np.arange(int(nav["valid_ny"])) * nav["y_scale_factor"]
        return x, y

    # -- listing
    def source_store(self) -> DataStoreSource:
        return DataStoreSource()

    def day_prefixes(self, day: dt.date, span: Generation) -> list[str]:
        start = dt.datetime.combine(day, dt.time())
        return [f"{start.isoformat()}/{(start + dt.timedelta(days=1)).isoformat()}"]

    def hour_prefixes(self, start: dt.datetime, end: dt.datetime, span: Generation) -> list[str]:
        lo = start.replace(minute=0, second=0, microsecond=0)
        hi = end.replace(minute=0, second=0, microsecond=0) + dt.timedelta(hours=1)
        return [f"{lo.isoformat()}/{hi.isoformat()}"]

    def list_files(self, store: DataStoreSource, prefixes: Iterable[str]) -> list[FileInfo]:
        best: dict[int, tuple[dict[str, Any], Any]] = {}
        for window in prefixes:
            lo, hi = (dt.datetime.fromisoformat(s) for s in window.split("/"))
            for product in store.search(self.collection, lo, hi):
                name = str(product)
                p = parse_product(name)
                if p is None or p["satellite"] != self.satellite or p["mode"] != self.mode:
                    continue
                if p["environment"] != "OPE":
                    continue
                old = best.get(p["slot"])
                if old is None or p["processed"] > old[0]["processed"]:
                    best[p["slot"]] = (p | {"name": name}, product)
        out = []
        for slot, (p, product) in best.items():
            size = int(float(getattr(product, "size", 0) or 0) * 1024)
            for band in self.bands():
                out.append(FileInfo(band, slot, p["name"], size, p["processed"], 0))
        return out

    # -- downloading (in a worker, once per product)
    def _product_dir(self, scratch: str, product_id: str) -> Path:
        p = parse_product(product_id)
        key = f"{self.store_name}_{p['slot'] if p else abs(hash(product_id))}"
        return Path(scratch) / "fci" / key

    def fetch(self, store: DataStoreSource, product_id: str, scratch: str) -> list[Path]:
        """The product's chunk files in scratch, downloaded once by whichever band is first."""
        self._sweep(Path(scratch) / "fci")
        root = self._product_dir(scratch, product_id)
        root.mkdir(parents=True, exist_ok=True)
        with open(root / ".lock", "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            done = root / ".complete"
            if not done.exists():
                self._download(store, product_id, root)
                done.touch()
        return sorted(root.glob("*-CHK-BODY-*.nc"))

    def _download(self, store: DataStoreSource, product_id: str, root: Path) -> None:
        from planetary_datasets.providers.polar._eumdac import (
            DOWNLOAD_STALL_SECONDS,
            _set_read_timeout,
        )

        t0 = time.perf_counter()
        product = store.product(self.collection, product_id)
        entries = [e for e in product.entries if "-CHK-BODY-" in e and e.endswith(".nc")]

        def one(entry: str) -> int:
            dest = root / Path(entry).name
            if dest.exists():
                return dest.stat().st_size
            part = dest.with_name(dest.name + ".part")
            last: Exception | None = None
            for attempt in range(4):
                try:
                    with product.open(entry=entry) as src, open(part, "wb") as out:
                        _set_read_timeout(src, DOWNLOAD_STALL_SECONDS)
                        expected = (getattr(src, "headers", None) or {}).get("content-length")
                        shutil.copyfileobj(src, out, 1 << 20)
                    got = part.stat().st_size
                    if expected is not None and got != int(expected):
                        raise OSError(f"short read: {got} of {expected} bytes")
                    os.replace(part, dest)
                    return dest.stat().st_size
                except Exception as exc:  # noqa: BLE001 - network errors are retried
                    last = exc
                    part.unlink(missing_ok=True)
                    time.sleep(5 * (attempt + 1))
            raise OSError(f"{entry}: download failed: {last}")

        with cf.ThreadPoolExecutor(DOWNLOAD_THREADS) as pool:
            sizes = list(pool.map(one, entries))
        logger.info(
            f"{self.store_name}: {len(entries)} chunk file(s), {sum(sizes) / 1e6:.0f} MB in "
            f"{time.perf_counter() - t0:.0f}s"
        )

    def _sweep(self, parent: Path) -> None:
        """Remove product directories nothing has touched for a while."""
        now = time.time()
        for d in parent.glob(f"{self.store_name}_*"):
            try:
                newest = max((p.stat().st_mtime for p in d.iterdir()), default=d.stat().st_mtime)
            except FileNotFoundError:
                continue
            if now - newest > _STALE_SECONDS:
                shutil.rmtree(d, ignore_errors=True)

    def _invalidate(self, root: Path) -> None:
        """Make the next :meth:`fetch` download the product again, the first time only."""
        with open(root / ".lock", "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if (root / ".invalidated").exists():
                return
            logger.warning(f"{root.name}: a chunk file does not decode; downloading again")
            (root / ".complete").unlink(missing_ok=True)
            for f in root.glob("*-CHK-BODY-*.nc"):
                f.unlink()
            (root / ".invalidated").touch()

    def _release(self, root: Path, band: str) -> None:
        """Mark ``band`` read; the last band of the product removes the directory."""
        try:
            (root / f".done_{band}").touch()
        except FileNotFoundError:  # already removed (or never made, in tests)
            return
        if len(list(root.glob(".done_*"))) >= len(self.bands()):
            shutil.rmtree(root, ignore_errors=True)

    # -- decoding
    def read(self, store: Any, band: str, files: list[FileInfo], scratch: str) -> BandData:
        (info,) = files
        root = self._product_dir(scratch, info.path)
        chunks = self.fetch(store, info.path, scratch)
        try:
            out = self.decode(band, chunks)
        except OSError:
            # A chunk file that opens but does not decode: download the product again
            # (once) for the caller's retry.
            self._invalidate(root)
            raise
        # Only a band read whole counts towards removing the product; one that fails for
        # good leaves the directory to the sweep.
        self._release(root, band)
        return out

    def decode(self, band: str, chunks: list[Path]) -> BandData:
        """One band of one repeat cycle from its chunk files, in the store's orientation."""
        import h5py

        if not chunks:
            raise ValueError("no chunk files")
        res = self.res_of(band)
        n = self.grid[res][0]
        out = np.full((n, n), np.nan, dtype=np.float32)
        row_time = np.full(n, np.nan)
        nav: dict[str, float] = {}
        scalars: dict[str, list[float]] = {k: [] for k in FCI_BAND_SCALARS}
        lon, lat, alt, times = [], [], [], []
        group = self.group(band)
        for path in chunks:
            with h5py.File(path, "r") as f:
                g = f[group]
                er = g["effective_radiance"]
                if er.shape[0] == 0:
                    continue
                r0 = int(g["start_position_row"][()])
                r1 = int(g["end_position_row"][()])
                c0 = int(g["start_position_column"][()])
                c1 = int(g["end_position_column"][()])
                sun = np.nanmean(_vector(f, "state/celestial/earth_sun_distance")) / 149597870.7
                counts = er[()]
                values = calibrate(counts, g, band, sun)
                del counts
                # File rows count from 1 at the south; stored row 0 is the north.
                top, bottom = n - r1, n - r0 + 1
                out[top:bottom, c0 - 1 : c1] = values[::-1]
                # Per-pixel times through the index map, then a median per row.
                tvec = _vector(f, "time")
                imap = g["index_map"][()].astype(np.int64)
                ok = imap != 65535
                k = np.clip(imap - int(np.min(f["index"][()])), 0, len(tvec) - 1)
                pt = np.where(ok, tvec[k], np.nan)
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", RuntimeWarning)  # rows off the disk
                    med = np.nanmedian(np.where(np.isfinite(values), pt, np.nan), axis=1)
                row_time[top:bottom] = med[::-1]
                fin = pt[np.isfinite(values)]
                if fin.size:
                    times.append((np.nanmin(fin), np.nanmax(fin)))
                lon.append(_vector(f, "state/platform/subsatellite_longitude"))
                lat.append(_vector(f, "state/platform/subsatellite_latitude"))
                alt.append(_vector(f, "state/platform/platform_altitude"))
                for key in FCI_BAND_SCALARS:
                    if key == "earth_sun_distance":
                        scalars[key].append(sun)
                    elif key == "central_wavelength_actual":
                        scalars[key].append(_f(f[group.rsplit("/", 1)[0]][key][()]))
                    elif key in g:
                        scalars[key].append(_f(g[key][()]))
                if not nav:
                    proj = f["data/mtg_geos_projection"]
                    for k2 in (
                        "longitude_of_projection_origin",
                        "latitude_of_projection_origin",
                        "perspective_point_height",
                        "semi_major_axis",
                        "semi_minor_axis",
                    ):
                        nav[k2] = float(np.ravel(proj.attrs[k2])[0])
                    sweep = proj.attrs.get("sweep_angle_axis", "y")
                    sweep = sweep[0] if isinstance(sweep, np.ndarray) else sweep
                    sweep = sweep.decode() if isinstance(sweep, bytes) else str(sweep)
                    nav["sweep_angle_axis"] = 0 if sweep == "x" else 1
                    sx = float(np.ravel(g["x"].attrs["scale_factor"])[0])
                    ox = float(np.ravel(g["x"].attrs["add_offset"])[0])
                    sy = float(np.ravel(g["y"].attrs["scale_factor"])[0])
                    oy = float(np.ravel(g["y"].attrs["add_offset"])[0])
                    nav.update(self._store_axes(n, n, sx, ox, sy, oy))
                del values
        if not times:
            raise ValueError(f"{band}: no valid pixel in {len(chunks)} chunk file(s)")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            nav["subsatellite_lon"] = float(np.nanmean(np.concatenate(lon)))
            nav["subsatellite_lat"] = float(np.nanmean(np.concatenate(lat)))
            nav["satellite_actual_lon"] = nav["subsatellite_lon"]
            nav["satellite_actual_lat"] = nav["subsatellite_lat"]
            altitude = float(np.nanmean(np.concatenate(alt)))
        nav["satellite_actual_distance"] = altitude + nav["semi_major_axis"]
        start = min(t[0] for t in times) + FCI_EPOCH_UNIX
        end = max(t[1] for t in times) + FCI_EPOCH_UNIX
        line = (row_time + FCI_EPOCH_UNIX - start).astype(np.float32)
        x, y = self.coordinates(res, nav)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)  # a scalar the band lacks
            means = {k: float(np.nanmean(v)) if v else float("nan") for k, v in scalars.items()}
        return BandData(
            {band: out},
            nav,
            x,
            y,
            start,
            end,
            line_time=line,
            scalars=means,
        )


def cleanup(scratch: str) -> None:
    """Remove every FCI product directory under ``scratch`` (for tests and tools)."""
    for d in glob.glob(os.path.join(scratch, "fci", "*")):
        shutil.rmtree(d, ignore_errors=True)


MISSIONS = {
    "mtgi1_fdhsi": lambda: FciMat(1, "fdhsi"),
    "mtgi1_hrfi": lambda: FciMat(1, "hrfi"),
}

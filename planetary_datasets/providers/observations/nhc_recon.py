"""Tropical-cyclone aircraft reconnaissance from the National Hurricane Center archive.

Three point stores, one monthly partition each, decoded from the plain-text bulletins the
NHC archives at ``https://www.nhc.noaa.gov/archive/recon/<year>/<WMO product>/``:

``bkr/obs/nhc_recon_hdob.icechunk`` (:class:`HDOBProvider`)
    High Density Observations (URNT15/URPN15/URPA15), the 30-s flight-level data of the
    USAF and NOAA hurricane hunters: position, static pressure, geopotential height,
    extrapolated surface pressure (at or below 550 hPa) or D-value (above), temperature,
    dew point, flight-level wind and its 10-s peak, SFMR surface wind peak and rain rate,
    and the two QC flag digits. Atlantic, East/Central Pacific and West Pacific.

``bkr/obs/nhc_recon_vdm.icechunk`` (:class:`VDMProvider`)
    Vortex Data Messages (URNT12): the centre fix time and position, minimum height at the
    standard level, minimum sea-level pressure, and, from the June 2018 format on, the
    dropsonde surface wind at the centre, the maximum inbound/outbound surface and
    flight-level winds with bearing and range from the centre, and the temperature items.

``bkr/obs/nhc_recon_dropsonde.icechunk`` (:class:`DropsondeProvider`)
    Dropsonde messages (URNT13, WMO TEMP DROP): one row per level (surface, standard,
    significant-temperature and significant-wind levels) with pressure, height, temperature,
    dew point, wind. Rows of one sonde share ``time`` (the release time) and ``sonde_id``;
    the drift is not modelled, latitude and longitude are the release position.

Not decoded (deferred): RECCO observations (URNT10/11), supplementary VDMs, the plan of the
day, and the pre-2005 archive. The NOAA AOML Hurricane Research Division's own SFMR/TDR
archives sit behind a CloudFront block (HTTP 403) and are not mirrored.

Known defects in the first backfill (2015-2025; the stores were written before these fixes and
are not rewritten): ``nhc_recon_hdob`` holds 180 of 2,102,403 rows whose time is wrong
(years 1899 and 2001, from garbled message headers), which also gives 17 backward time steps,
and 7 rows whose latitude is exactly 0 (a partial GPS dropout; the decoder now blanks it).
``nhc_recon_vdm`` holds 21 placeholder messages with fix position 0N 0E, midnight time and no
pressure or height (the decoder now skips them). ``nhc_recon_dropsonde`` has 628 level rows of
12 sondes with latitude exactly 0 (not blanked by the decoder: it cannot tell a real
equatorial release from a dropout) and 7 backward steps. Providers now keep every month's
observations to its own window (reading messages issued up to an hour either side, so the
observations around a month boundary are not lost). Read the stores through :func:`open_nhc_recon`, which drops rows outside the
store's valid range and turns the zero placeholders into NaN.

Aircraft identity: the aircraft and mission identifiers in the message headers are replaced by
salted one-way hashes (:mod:`planetary_datasets.common.aircraft_ids`); the storm name or
ATCF id is kept. Units are SI: Pa, K, m, m s-1, mm h-1 for rain rate.

Licence: NHC products are US Government (NOAA/NWS) works in the public domain
(https://www.weather.gov/disclaimer). No credentials beyond the aircraft-id salt.
"""

from __future__ import annotations

import pathlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from typing import ClassVar, List, Sequence

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.common.aircraft_ids import (
    aircraft_id_salt,
    hash_aircraft_id,
)
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

ARCHIVE_URL = "https://www.nhc.noaa.gov/archive/recon"
USER_AGENT = "planetary-datasets (nhc recon)"
LICENSE = "Public domain (US Government work, NOAA/NHC), https://www.weather.gov/disclaimer"
FIRST_YEAR = 2005

KNOT = 0.514444
HPA = 100.0
NM = 1852.0

_FILE = re.compile(r'href="([A-Z0-9]+-[A-Z]{4}\.(\d{12})\.txt)"')
_HDOB_LINE = re.compile(
    r"^(\d{6}) (\d{4})([NS]) (\d{5})([EW]) (\S{4}) (\S{5}) (\S{4}) (\S{4}) (\S{4}) "
    r"(\S{3})(\S{3}) (\S{3}) (\S{3}) (\S{3}) (\S{2})\s*$"
)


def _num(text: str, scale: float = 1.0) -> float:
    """Numeric field with ``/`` or ``9``-fill meaning missing."""
    try:
        return int(text) * scale
    except ValueError:
        return np.nan


def _signed_tenths(text: str) -> float:
    try:
        return int(text) / 10.0
    except ValueError:
        return np.nan


def _strings(values: Sequence) -> np.ndarray:
    return np.array([("" if v is None else str(v)) for v in values], dtype=object)


# ------------------------------------------------------------------------ fetching


def _get(url: str, retries: int = 4) -> requests.Response:
    """GET with a generic User-Agent, retrying 5xx and transport errors."""
    reason = ""
    for attempt in range(retries):
        try:
            response = requests.get(url, timeout=60, headers={"User-Agent": USER_AGENT})
            if response.status_code < 500 and response.status_code != 429:
                return response
            reason = f"HTTP {response.status_code}"
        except requests.RequestException as exc:
            reason = f"{type(exc).__name__}: {exc}"
        if attempt + 1 < retries:
            time.sleep(3 * 2**attempt)
    raise RuntimeError(f"{url} failed after {retries} attempts: {reason}")


def list_window(product: str, lo: pd.Timestamp, hi: pd.Timestamp) -> list[tuple[int, str]]:
    """(year, file name) of ``product`` bulletins stamped in ``[lo, hi)``.

    The archive is a directory per year, so a window that spans New Year reads two; a missing
    directory gives no files.
    """
    found: set[tuple[int, str]] = set()
    for year in range(lo.year, (hi - pd.Timedelta(seconds=1)).year + 1):
        response = _get(f"{ARCHIVE_URL}/{year}/{product}/")
        if response.status_code == 404:
            continue
        response.raise_for_status()
        for name, stamp in _FILE.findall(response.text):
            issued = pd.to_datetime(stamp, format="%Y%m%d%H%M")
            if lo <= issued < hi:
                found.add((year, name))
    return sorted(found)


def _download(args: tuple[str, pathlib.Path]) -> str | None:
    url, dest = args
    response = _get(url)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    dest.write_bytes(response.content)
    return str(dest)


class NHCReconProvider(PointObservationProvider):
    """Shared month fetch for the three NHC recon products."""

    append_dim = "time"
    partition_freq = "MS"
    #: WMO product directories to read (Atlantic, East/Central Pacific, West Pacific).
    products: ClassVar[tuple[str, ...]] = ()
    #: Download workers; the archive is a plain web server so stay light.
    workers = 2

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the bulletins issued in the month plus one hour either side.

        ``[]`` when the archive holds none. The extra hour gives the observations of a message
        issued just after a month boundary to the month they were made in; :meth:`process`
        then keeps only those inside the month.
        """
        start, end = self.partition_bounds(it)
        if start.year < FIRST_YEAR:
            return []
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("nhc_recon")
        dest_dir.mkdir(parents=True, exist_ok=True)
        jobs = []
        for product in self.products:
            for year, name in list_window(
                product, start - pd.Timedelta(hours=1), end + pd.Timedelta(hours=1)
            ):
                jobs.append((f"{ARCHIVE_URL}/{year}/{product}/{name}", dest_dir / name))
        with ThreadPoolExecutor(self.workers) as pool:
            files = [f for f in pool.map(_download, jobs) if f]
        logger.info(f"{self.name} {start:%Y-%m}: {len(files)} bulletins")
        return sorted(files)

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Decode every bulletin into one time-sorted dataset."""
        salt = aircraft_id_salt(self.config)
        frames = []
        for path in input_files:
            stamp = pd.to_datetime(pathlib.Path(path).name.split(".")[1], format="%Y%m%d%H%M")
            text = pathlib.Path(path).read_text(errors="replace")
            rows = self.decode(text, stamp, salt)
            if rows:
                frames.append(pd.DataFrame(rows))
        if not frames:
            raise ValueError(f"{self.name}: no decodable records in {len(input_files)} files")
        # A message sent by both the primary and the backup centre decodes to identical rows.
        df = pd.concat(frames, ignore_index=True).drop_duplicates()
        df = df.sort_values("time", kind="stable")
        ds = clip_to_window(self.to_dataset(df), *self.partition_bounds(it))
        if ds.sizes["time"] == 0:
            raise ValueError(f"{self.name}: no records inside {it:%Y-%m}")
        return ds.chunk({"time": min(200_000, ds.sizes["time"])})

    def decode(self, text: str, stamp: pd.Timestamp, salt: bytes) -> list[dict]:
        raise NotImplementedError

    def to_dataset(self, df: pd.DataFrame) -> xr.Dataset:
        times = np.asarray(df["time"].to_numpy(), dtype="datetime64[ns]")
        data = {}
        for column in df.columns.drop("time"):
            values = df[column].to_numpy()
            if values.dtype == object:
                data[column] = ("time", _strings(values))
            elif values.dtype.kind == "f" and column not in ("latitude", "longitude"):
                data[column] = ("time", values.astype("float32"))
            else:
                data[column] = ("time", values)
        ds = xr.Dataset(data, coords={"time": ("time", times)}, attrs=self.attrs())
        for name, unit in self.units.items():
            if name in ds:
                ds[name].attrs["units"] = unit
        return ds

    units: ClassVar[dict[str, str]] = {}
    title: ClassVar[str] = ""

    def attrs(self) -> dict:
        return {
            "title": self.title,
            "source": "NOAA National Hurricane Center aircraft reconnaissance archive",
            "source_url": ARCHIVE_URL + "/",
            "license": LICENSE,
            "attribution": "NOAA/NWS National Hurricane Center",
            "remarks": "Aircraft and mission identifiers are keyed one-way hashes (HMAC-SHA256) under a dedicated recon salt",
        }


# ---------------------------------------------------------------------------- HDOB


def _lat(text: str, hemi: str) -> float:
    value = int(text[:2]) + int(text[2:]) / 60.0
    return -value if hemi == "S" else value


def _lon(text: str, hemi: str) -> float:
    value = int(text[:3]) + int(text[3:]) / 60.0
    return -value if hemi == "W" else value


def _pressure_hpa(text: str) -> float:
    """Tenths of hPa with the leading 1 dropped at or above 1000 hPa."""
    value = _num(text, 0.1)
    if np.isnan(value):
        return value
    return value + 1000.0 if value < 100.0 else value


def decode_hdob(text: str, salt: bytes) -> list[dict]:
    """Rows of every HDOB message in ``text``."""
    rows: list[dict] = []
    lines = text.splitlines()
    ident = None
    day = None
    last = None
    for line in lines:
        header = re.match(r"^(.*?)\s+HDOB\s+(\d+)\s+(\d{8})\s*$", line)
        if header:
            tokens = header.group(1).split()
            name = " ".join(t for t in tokens[2:] if not t.isdigit())
            ident = (
                hash_aircraft_id(tokens[0], salt) if tokens else "",
                hash_aircraft_id(" ".join(tokens[:2]), salt) if len(tokens) > 1 else "",
                name,
                int(header.group(2)),
            )
            day = pd.to_datetime(header.group(3), format="%Y%m%d")
            last = None
            continue
        m = _HDOB_LINE.match(line)
        if not m or ident is None:
            continue
        hhmmss, la, ns, lo, ew, p, gh, x, t, td, wd, ws, peak, sfmr, rain, ff = m.groups()
        offset = pd.Timedelta(
            hours=int(hhmmss[:2]), minutes=int(hhmmss[2:4]), seconds=int(hhmmss[4:])
        )
        if last is not None and offset < last:
            day = day + pd.Timedelta(days=1)
        last = offset
        no_fix = la == "0000" and lo == "00000"  # GPS dropout is reported as 0N 0E
        pressure = _pressure_hpa(p)
        flight = np.isfinite(pressure) and pressure >= 550.0
        xv = _num(x)
        if flight:
            extrap = _pressure_hpa(x)
            dvalue = np.nan
        else:
            extrap = np.nan
            dvalue = np.nan if np.isnan(xv) else (xv if xv < 5000 else 5000 - xv)
        direction = _num(wd)
        speed = _num(ws, KNOT)
        wind_missing = direction == 999 or np.isnan(direction) or np.isnan(speed) or ws == "999"
        sfmr_v = _num(sfmr, KNOT)
        peak_v = _num(peak, KNOT)
        rows.append(
            {
                "time": day + offset,
                "latitude": np.nan if no_fix else _lat(la, ns),
                "longitude": np.nan if no_fix else _lon(lo, ew),
                "static_pressure": pressure * HPA,
                "geopotential_height": _num(gh),
                "extrapolated_surface_pressure": extrap * HPA,
                "d_value": dvalue,
                "air_temperature": _signed_tenths(t) + 273.15,
                "dew_point": _signed_tenths(td) + 273.15,
                "wind_direction": np.nan if wind_missing else direction,
                "wind_speed": np.nan if wind_missing else speed,
                "wind_speed_peak_10s": np.nan if peak == "999" else peak_v,
                "sfmr_surface_wind_peak_10s": np.nan if sfmr == "999" else sfmr_v,
                "sfmr_rain_rate": np.nan if rain == "999" else _num(rain),
                "position_qc": int(ff[0]),
                "meteorological_qc": int(ff[1]),
                "aircraft_hash": ident[0],
                "mission_hash": ident[1],
                "storm_name": ident[2],
                "message_number": ident[3],
            }
        )
    return _blank_position_dropouts(rows)


def _blank_position_dropouts(rows: list[dict], limit: float = 1.0) -> list[dict]:
    """NaN a latitude or longitude of exactly 0 that jumps ``limit`` degrees from its neighbours."""
    for name in ("latitude", "longitude"):
        values = np.array([r[name] for r in rows], dtype=float)
        for i in np.flatnonzero(values == 0):
            near = values[max(i - 2, 0) : i + 3]
            near = near[np.isfinite(near) & (near != 0)]
            if near.size and np.abs(near - 0).min() > limit:
                rows[i][name] = np.nan
    return rows


class HDOBProvider(NHCReconProvider):
    """Monthly HDOB bulletins (Atlantic, East/Central Pacific, West Pacific)."""

    name = "nhc_recon_hdob"
    store_prefix = "bkr/obs/nhc_recon_hdob.icechunk"
    products = ("AHONT1", "AHOPN1", "AHOPA1")
    title = "NHC aircraft reconnaissance High Density Observations (HDOB)"
    units = {
        "latitude": "degrees_north",
        "longitude": "degrees_east",
        "static_pressure": "Pa",
        "geopotential_height": "m",
        "extrapolated_surface_pressure": "Pa",
        "d_value": "m",
        "air_temperature": "K",
        "dew_point": "K",
        "wind_direction": "degree",
        "wind_speed": "m s-1",
        "wind_speed_peak_10s": "m s-1",
        "sfmr_surface_wind_peak_10s": "m s-1",
        "sfmr_rain_rate": "mm h-1",
    }

    def decode(self, text: str, stamp: pd.Timestamp, salt: bytes) -> list[dict]:
        return decode_hdob(text, salt)


# ----------------------------------------------------------------------------- VDM

_VDM_ITEM = re.compile(r"^([A-U])\.\s+(.*)$")
_VDM_WIND = re.compile(r"(\d{1,3})\s*deg\s+(\d+)\s*kt", re.I)
_VDM_POS = re.compile(r"(\d{3})\s*deg\s+(\d+)\s*nm", re.I)


def _date_near(day: int, stamp: pd.Timestamp) -> pd.Timestamp:
    """Midnight of day-of-month ``day`` in the month (previous, same or next) nearest ``stamp``."""
    first = stamp.normalize().replace(day=1)
    best = None
    for shift in (-1, 0, 1):
        month = first + pd.DateOffset(months=shift)
        if day > month.days_in_month:
            continue
        candidate = month.replace(day=day)
        if best is None or abs(candidate - stamp) < abs(best - stamp):
            best = candidate
    return best


def _vdm_wind(item: str) -> tuple[float, float]:
    m = _VDM_WIND.search(item or "")
    return (float(m.group(1)), int(m.group(2)) * KNOT) if m else (np.nan, np.nan)


def _vdm_bearing_range(item: str) -> tuple[float, float]:
    m = _VDM_POS.search(item or "")
    return (float(m.group(1)), int(m.group(2)) * NM) if m else (np.nan, np.nan)


def _vdm_speed(item: str) -> float:
    m = re.search(r"(\d+)\s*kt", item or "", re.I)
    return int(m.group(1)) * KNOT if m else np.nan


def _vdm_temp_height(item: str) -> tuple[float, float]:
    m = re.match(r"\s*(-?\d+)\s*C\s*/\s*(\d+)\s*m", item or "")
    return (int(m.group(1)) + 273.15, float(m.group(2))) if m else (np.nan, np.nan)


def decode_vdm(text: str, stamp: pd.Timestamp, salt: bytes) -> list[dict]:
    """The row of the Vortex Data Message in ``text``; ``[]`` when it holds none."""
    if "VORTEX DATA MESSAGE" not in text:
        return []
    head = re.search(r"VORTEX DATA MESSAGE\s+([A-Z]{2}\d{6})?", text)
    items: dict[str, str] = {}
    last = ""
    for line in text.splitlines():
        m = _VDM_ITEM.match(line.strip())
        if m and m.group(1) not in items:
            last = m.group(1)
            items[last] = m.group(2).strip()
        elif last == "B" and line.strip() and not m:  # the position wraps onto a second line
            items["B"] += " " + line.strip()
            last = ""
    fix = re.match(r"(\d{2})/(\d{2}):(\d{2}):?(\d{2})?Z?", items.get("A", ""))
    pos = re.match(r"([\d.]+)\s*deg\s*([NS])\s+([\d.]+)\s*deg\s*([EW])", items.get("B", ""))
    if not pos:
        old = re.match(
            r"(\d+)\s*deg\s*(\d+)\s*min\s*([NS])\s+(\d+)\s*deg\s*(\d+)\s*min\s*([EW])",
            items.get("B", ""),
        )
        if old:
            deg = (
                int(old.group(1)) + int(old.group(2)) / 60,
                int(old.group(4)) + int(old.group(5)) / 60,
            )
            pos = (repr(deg[0]), old.group(3), repr(deg[1]), old.group(6))
    else:
        pos = pos.groups()
    if not fix or not pos:
        return []
    day = int(fix.group(1))
    when = _date_near(day, stamp) + pd.Timedelta(
        hours=int(fix.group(2)), minutes=int(fix.group(3)), seconds=int(fix.group(4) or 0)
    )
    lat = float(pos[0]) * (-1 if pos[1] == "S" else 1)
    lon = float(pos[2]) * (-1 if pos[3] == "W" else 1)
    if lat == 0 and lon == 0:
        return []  # a placeholder message: no position, no pressure, midnight time
    level = re.match(r"(\d+)\s*mb\s+(\d+)\s*m", items.get("C", ""))
    new = bool(_VDM_POS.search(items.get("O", "")))  # item O is a bearing/range from June 2018
    slp = re.search(r"(\d{3,4})\s*mb", items.get("D" if new else "H", ""))
    row = {
        "time": when,
        "latitude": lat,
        "longitude": lon,
        "standard_level": int(level.group(1)) * HPA if level else np.nan,
        "minimum_height": float(level.group(2)) if level else np.nan,
        "minimum_sea_level_pressure": int(slp.group(1)) * HPA if slp else np.nan,
        "slp_extrapolated": "EXTRAP" in items.get("D" if new else "H", "").upper(),
        "storm_id": (head.group(1) if head and head.group(1) else ""),
        "format_2018": new,
        "aircraft_hash": "",
    }
    names = {
        "dropsonde": "E",
        "max_inbound_surface": "H",
        "max_inbound_flight_level": "J",
        "max_outbound_surface": "L",
        "max_outbound_flight_level": "N",
    }
    for key, letter in names.items():
        item = items.get(letter, "") if new else ""
        if key == "dropsonde":
            row["dropsonde_surface_wind_direction"], row["dropsonde_surface_wind_speed"] = (
                _vdm_wind(item)
            )
        else:
            row[f"{key}_wind"] = _vdm_speed(item) if item else np.nan
            if letter != "E":
                follow = chr(ord(letter) + 1)
                row[f"{key}_bearing"], row[f"{key}_range"] = _vdm_bearing_range(
                    items.get(follow, "")
                )
    outside, inside = ("P", "Q") if new else ("I", "J")
    t_out, h_out = _vdm_temp_height(items.get(outside, ""))
    t_in, h_in = _vdm_temp_height(items.get(inside, ""))
    if not new:
        sonde = re.search(r"DROPSONDE SFC WIND\s+(\d+)\s*/\s*(\d+)\s*KT", text)
        if sonde:
            row["dropsonde_surface_wind_direction"] = float(sonde.group(1))
            row["dropsonde_surface_wind_speed"] = int(sonde.group(2)) * KNOT
    row.update(
        flight_level_temperature_outside_eye=t_out,
        flight_level_pressure_altitude_outside_eye=h_out,
        flight_level_temperature_inside_eye=t_in,
        flight_level_pressure_altitude_inside_eye=h_in,
    )
    key = "U" if new else "P"
    remark = re.match(r"([A-Z0-9]{3,6})\s", items.get(key, "") + " ")
    if remark and key in items:
        row["aircraft_hash"] = hash_aircraft_id(remark.group(1), salt)
    return [row]


class VDMProvider(NHCReconProvider):
    """Monthly Vortex Data Messages."""

    name = "nhc_recon_vdm"
    store_prefix = "bkr/obs/nhc_recon_vdm.icechunk"
    products = ("REPNT2", "REPPN2", "REPPA2")
    title = "NHC aircraft reconnaissance Vortex Data Messages (VDM)"
    units = {
        "latitude": "degrees_north",
        "longitude": "degrees_east",
        "standard_level": "Pa",
        "minimum_height": "m",
        "minimum_sea_level_pressure": "Pa",
        "dropsonde_surface_wind_direction": "degree",
        "dropsonde_surface_wind_speed": "m s-1",
        "max_inbound_surface_wind": "m s-1",
        "max_inbound_flight_level_wind": "m s-1",
        "max_outbound_surface_wind": "m s-1",
        "max_outbound_flight_level_wind": "m s-1",
        "flight_level_temperature_outside_eye": "K",
        "flight_level_temperature_inside_eye": "K",
        "flight_level_pressure_altitude_outside_eye": "m",
        "flight_level_pressure_altitude_inside_eye": "m",
    }

    def decode(self, text: str, stamp: pd.Timestamp, salt: bytes) -> list[dict]:
        return decode_vdm(text, stamp, salt)

    def to_dataset(self, df: pd.DataFrame) -> xr.Dataset:
        ds = super().to_dataset(df)
        for name in ds.data_vars:
            if name.endswith("_bearing"):
                ds[name].attrs["units"] = "degree"
            elif name.endswith("_range"):
                ds[name].attrs["units"] = "m"
        return ds


# ------------------------------------------------------------------------ dropsonde

#: Standard isobaric surfaces of TEMP part A, by their two-digit identifier, in hPa.
STANDARD_LEVELS = {"00": 1000, "92": 925, "85": 850, "70": 700, "50": 500, "40": 400,
                   "30": 300, "25": 250, "20": 200, "15": 150, "10": 100}  # fmt: skip
#: Last wind level indicator Id of YYGGI -> pressure of the highest level with winds, hPa.
WIND_TOP = {"1": 100, "2": 200, "3": 300, "4": 400, "5": 500, "7": 700, "8": 850, "0": 1000}


def _temp(group: str) -> tuple[float, float]:
    """TTTDD -> (temperature K, dew point K); NaN where ``/`` is reported."""
    ttt, dd = group[:3], group[3:]
    if "/" in ttt:
        return np.nan, np.nan
    t = int(ttt) / 10.0
    if int(ttt) % 2 == 1:  # the tenths digit's parity carries the sign
        t = -t
    if "/" in dd:
        return t + 273.15, np.nan
    d = int(dd)
    depression = d / 10.0 if d <= 50 else (d - 50.0 if d >= 56 else np.nan)
    return t + 273.15, t - depression + 273.15


def _wind(group: str) -> tuple[float, float]:
    """dddff -> (direction degrees, speed m s-1); the hundreds of speed ride on ddd."""
    if "/" in group:
        return np.nan, np.nan
    ddd, ff = int(group[:3]), int(group[3:])
    return float(ddd - ddd % 5), (ff + 100 * (ddd % 5)) * KNOT


def _std_height(level: int, hhh: str) -> float:
    if "/" in hhh:
        return np.nan
    v = int(hhh)
    if level == 1000:
        return -(v - 500.0) if v >= 500 else float(v)
    if level in (925,):
        return float(v)
    if level == 850:
        return 1000.0 + v
    if level == 700:
        return (2000.0 if v > 500 else 3000.0) + v
    if level in (500, 400):
        return v * 10.0
    if level in (300, 250):
        return (v if v >= 300 else v + 1000) * 10.0
    return (v + 1000) * 10.0


def _sig_pressure(ppp: str) -> float:
    v = int(ppp)
    return (v + 1000 if v < 100 else v) * HPA


def decode_dropsondes(text: str, stamp: pd.Timestamp, salt: bytes) -> list[dict]:
    """Level rows of every TEMP DROP message (parts A and B) in ``text``."""
    rows: list[dict] = []
    tokens = re.sub(r"[=;]", " ", text).split()
    i = 0
    n = len(tokens)
    aircraft = ""
    # The aircraft id sits after "61616"; pre-scan to attach it to the preceding sondes.
    while i < n:
        if tokens[i] not in ("XXAA", "XXBB"):
            i += 1
            continue
        part = tokens[i]
        j = i + 1
        while j < n and tokens[j] not in ("XXAA", "XXBB", "UZNT13", "UZPN13", "UZPA13"):
            j += 1
        body = tokens[i + 1 : j]
        i = j
        if len(body) < 4 or not body[1].startswith("99"):
            continue
        if not (body[0][:4].isdigit() and body[1][2:].isdigit() and body[2].isdigit()):
            continue  # garbled date or position header
        yygg = body[0]
        day = int(yygg[:2]) % 50
        gg = int(yygg[2:4])
        lat = int(body[1][2:]) / 10.0
        qc, lon_t = int(body[2][0]), int(body[2][1:])
        lon = lon_t / 10.0
        if qc in (3, 5):
            lat = -lat
        if qc in (5, 7):
            lon = -lon
        launch_hm = None
        for k, tok in enumerate(body):
            if tok == "31313" and k + 2 < len(body) and body[k + 2].startswith("8"):
                launch_hm = body[k + 2]
        if launch_hm and launch_hm[1:].isdigit():
            hh, mm = int(launch_hm[1:3]), int(launch_hm[3:5])
        else:
            hh, mm = gg, 0
        launch = _date_near(day, stamp) + pd.Timedelta(hours=hh, minutes=mm)
        if hh > gg + 12:
            launch -= pd.Timedelta(days=1)
        for k, tok in enumerate(body):
            if tok == "61616" and k + 1 < len(body):
                aircraft = body[k + 1]
        sonde = hash_aircraft_id(f"{aircraft}|{launch:%Y%m%d%H%M}", salt)
        base = {
            "time": launch,
            "latitude": lat,
            "longitude": lon,
            "sonde_id": sonde,
            "aircraft_hash": hash_aircraft_id(aircraft, salt),
        }

        def row(kind, pressure=np.nan, height=np.nan, t=np.nan, td=np.nan, wd=np.nan, ws=np.nan):
            rows.append(
                dict(base, level_type=kind, pressure=pressure, height=height,
                     temperature=t, dew_point=td, wind_direction=wd, wind_speed=ws)
            )  # fmt: skip

        if part == "XXAA":
            top = WIND_TOP.get(yygg[4], 0)
            p = 4
            if body[p].startswith("99") and len(body) > p + 2:  # surface
                ps = _sig_pressure(body[p][2:]) if body[p][2:].isdigit() else np.nan
                t, td = _temp(body[p + 1])
                wd, ws = _wind(body[p + 2])
                row("surface", ps, np.nan, t, td, wd, ws)
                p += 3
            while p + 1 < len(body):
                tag = body[p][:2]
                if tag not in STANDARD_LEVELS:
                    break
                level = STANDARD_LEVELS[tag]
                height = _std_height(level, body[p][2:])
                t, td = _temp(body[p + 1])
                wd = ws = np.nan
                step = 2
                if level >= top and p + 2 < len(body):
                    wd, ws = _wind(body[p + 2])
                    step = 3
                row("standard", level * HPA, height, t, td, wd, ws)
                p += step
        else:
            p = 4
            winds = False
            while p < len(body):
                tok = body[p]
                if tok == "21212":
                    winds = True
                    p += 1
                    continue
                if tok in ("31313", "41414", "51515", "61616", "62626"):
                    break
                if p + 1 >= len(body) or len(tok) != 5 or tok[0] != tok[1]:
                    break
                try:
                    ps = _sig_pressure(tok[2:])
                    if winds:
                        wd, ws = _wind(body[p + 1])
                        row("significant_wind", ps, np.nan, wd=wd, ws=ws)
                    else:
                        t, td = _temp(body[p + 1])
                        row("significant_temperature", ps, np.nan, t, td)
                except ValueError:
                    break
                p += 2
    return rows


class DropsondeProvider(NHCReconProvider):
    """Monthly dropsonde messages (TEMP DROP parts A and B)."""

    name = "nhc_recon_dropsonde"
    store_prefix = "bkr/obs/nhc_recon_dropsonde.icechunk"
    products = ("REPNT3", "REPPN3", "REPPA3")
    title = "NHC aircraft reconnaissance dropsonde profiles (TEMP DROP)"
    units = {
        "latitude": "degrees_north",
        "longitude": "degrees_east",
        "pressure": "Pa",
        "height": "m",
        "temperature": "K",
        "dew_point": "K",
        "wind_direction": "degree",
        "wind_speed": "m s-1",
    }

    def decode(self, text: str, stamp: pd.Timestamp, salt: bytes) -> list[dict]:
        return decode_dropsondes(text, stamp, salt)


# ------------------------------------------------------------------------------ reader

PROVIDERS = {"hdob": HDOBProvider, "vdm": VDMProvider, "dropsonde": DropsondeProvider}
#: First year each store holds data for; earlier timestamps are garbled headers.
VALID_FIRST_YEAR = {"hdob": 2018, "vdm": 2015, "dropsonde": 2015}


def filter_nhc_recon(
    ds: xr.Dataset,
    kind: str,
    start: str | pd.Timestamp | None = None,
    end: str | pd.Timestamp | None = None,
) -> xr.Dataset:
    """Clean a dataset read from an NHC recon store.

    Args:
        ds: dataset with a ``time`` dimension.
        kind: ``"hdob"``, ``"vdm"`` or ``"dropsonde"``; sets the default start.
        start, end: time bounds; default the store's first year to now.

    Returns:
        Rows time-sorted and inside the bounds (drops the 1899/2001 rows from garbled
        headers); rows at 0N 0E dropped; a latitude or longitude of exactly 0 set to NaN.
    """
    lo = np.datetime64(pd.Timestamp(start or f"{VALID_FIRST_YEAR[kind]}-01-01"), "ns")
    hi = np.datetime64(pd.Timestamp(end) if end else pd.Timestamp.now().tz_localize(None), "ns")
    t = np.asarray(ds["time"].values, dtype="datetime64[ns]")
    lat, lon = ds["latitude"].values, ds["longitude"].values
    keep = (t >= lo) & (t < hi) & ~((lat == 0) & (lon == 0))
    out = ds.isel(time=np.flatnonzero(keep))
    out = out.isel(time=np.argsort(out["time"].values, kind="stable"))
    for name in ("latitude", "longitude"):
        out[name] = out[name].where(out[name] != 0)
    return out


def open_nhc_recon(
    kind: str,
    start: str | pd.Timestamp | None = None,
    end: str | pd.Timestamp | None = None,
    repo=None,
) -> xr.Dataset:
    """Open ``bkr/obs/nhc_recon_<kind>.icechunk`` lazily, cleaned by :func:`filter_nhc_recon`.

    Args:
        kind: ``"hdob"``, ``"vdm"`` or ``"dropsonde"``.
        start, end: time bounds, see :func:`filter_nhc_recon`.
        repo: an open icechunk repository; default the provider's configured store.
    """
    repo = repo or PROVIDERS[kind]().get_icechunk_repo()
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    return filter_nhc_recon(ds, kind, start, end)

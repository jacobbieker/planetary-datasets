"""Pilot reports (PIREPs) and air reports (AIREPs).

Two point stores, both one row per report along a ragged ``time`` dimension:

``bkr/obs/pireps_iem.icechunk`` (:class:`IEMPirepProvider`)
    The Iowa Environmental Mesonet's archive of US PIREPs (``UA``) and urgent PIREPs
    (``UUA``) decoded from the NWS text feed, from late 2000 to the present, about
    3,000 reports a day. Fetched one month per request from
    ``https://mesonet.agron.iastate.edu/cgi-bin/request/gis/pireps.py``. Carries the
    aircraft type, the turbulence and icing groups as reported, the flight level, the
    ARTCC and the position IEM located the report at.

``bkr/obs/awc_aircraft_reports.icechunk`` (:class:`AWCAircraftReportProvider`)
    The Aviation Weather Center Data API (``https://aviationweather.gov/api/data/pirep``),
    worldwide PIREPs and AIREPs (oceanic position reports with wind and temperature,
    ~20,000 a day), fully decoded: cloud layers, two turbulence and two icing groups with
    base and top, temperature, wind, visibility, vertical gust. The API keeps 30 days and
    answers at most 400 reports per request, so each hourly partition is fetched as four
    15-minute windows over the globe, a window that hits the cap being split into
    quadrants. The store therefore starts 30 days before it was first written.

Aircraft identity
    PIREPs name the aircraft type only. AIREPs name the flight (``XXX01A``) and usually
    the registration. Neither is stored: both are replaced by a salted one-way hash
    (:mod:`planetary_datasets.common.aircraft_ids`, ``AIRCRAFT_ID_SALT``) in
    ``flight_id_hash`` and ``tail_hash``, and the AIREP text, which carries both, is not
    kept. PIREP text is kept without its free-text remarks (``/RM`` onwards), the one
    group a callsign could appear in; ``has_remarks`` records that there were some.

Units are SI: altitudes and layer bases/tops in metres above mean sea level (reported in
hundreds of feet), temperature in K, wind and gust in m s-1, visibility in m. Intensities
are also given as ordinal codes, the highest named in the group: turbulence 0 none/smooth,
1 light, 2 moderate, 3 severe, 4 extreme; icing 0 none, 1 trace, 2 light, 3 moderate,
4 severe; -1 when not reported.

Licence: PIREPs and AIREPs are US Government (FAA/NWS) products, in the public domain;
the IEM and AWC redistribute them without restriction. No credentials beyond the salt.
"""

from __future__ import annotations

import pathlib
import re
import time
from typing import List, Sequence

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.common.aircraft_ids import aircraft_id_salt, hash_aircraft_ids
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

IEM_SERVICE = "https://mesonet.agron.iastate.edu/cgi-bin/request/gis/pireps.py"
AWC_SERVICE = "https://aviationweather.gov/api/data/pirep"
USER_AGENT = "planetary-datasets (aviation reports)"

#: First month the IEM archive holds reports for.
IEM_START = pd.Timestamp("2000-11-01")
#: How far back the AWC Data API serves.
AWC_ARCHIVE_DAYS = 30
#: Most reports the AWC Data API returns for one request.
AWC_RESULT_CAP = 400
#: Window one AWC request covers.
AWC_WINDOW = pd.Timedelta(15, "min")
#: Quadrant splits allowed below the global box before giving up on the cap.
AWC_MAX_SPLITS = 4

FEET = 0.3048
KNOT = 0.514444
STATUTE_MILE = 1609.344

TURBULENCE_SCALE = {
    "NEG": 0, "NIL": 0, "NONE": 0, "SMTH": 0, "SMOOTH": 0,
    "LGT": 1, "LT": 1, "LIGHT": 1, "LGHT": 1,
    "MOD": 2, "MDT": 2, "MODERATE": 2,
    "SEV": 3, "SVR": 3, "SEVERE": 3,
    "EXTRM": 4, "EXTREME": 4,
}  # fmt: skip
ICING_SCALE = {
    "NEG": 0, "NIL": 0, "NONE": 0,
    "TRACE": 1, "TRC": 1, "TR": 1,
    "LGT": 2, "LT": 2, "LIGHT": 2, "LGHT": 2,
    "MOD": 3, "MDT": 3, "MODERATE": 3,
    "SEV": 4, "SVR": 4, "SEVERE": 4, "HVY": 4, "HEAVY": 4,
}  # fmt: skip

_REMARKS = re.compile(r"/\s*RM.*$", re.DOTALL)
_RANGE = re.compile(r"\b(\d{3})\s*-\s*(\d{3})\b")
_LEVEL = re.compile(r"\b(\d{3})\b")
_WORDS = re.compile(r"[A-Z]+")
#: The registration an AIREP carries after its wind group.
_REGISTRATION = re.compile(r"\bKT\s+([A-Z0-9]{4,7})\b")
#: Report types whose ``acType`` is the aircraft type, not the flight.
PIREP_TYPES = ("PIREP", "URGENT PIREP")


class AWCResultCapError(RuntimeError):
    """An AWC request still hit the result cap after the deepest quadrant split."""


def strip_remarks(text: str | None) -> tuple[str, bool]:
    """A PIREP without its ``/RM`` group, and whether it had one."""
    text = (text or "").strip()
    stripped = _REMARKS.sub("", text).rstrip(" /")
    return stripped, stripped != text


def intensity_code(text: str | None, scale: dict[str, int]) -> int:
    """Highest intensity named in a turbulence or icing group; -1 when none is."""
    if text is None or text.strip() in ("", "None"):
        return -1
    words = _WORDS.findall(text.upper())
    codes = [scale[w] for w in words if w in scale]
    return max(codes) if codes else -1


def layer_bounds(text: str | None) -> tuple[float, float]:
    """Base and top, in metres, of the first ``bbb-ttt`` (hundreds of feet) in a group.

    A single level is taken as the base; a group with no level gives NaN for both.
    """
    text = text or ""
    found = _RANGE.search(text)
    if found:
        return int(found.group(1)) * 100 * FEET, int(found.group(2)) * 100 * FEET
    found = _LEVEL.search(text)
    if found:
        return int(found.group(1)) * 100 * FEET, np.nan
    return np.nan, np.nan


def _strings(values: Sequence, name: str | None = None) -> np.ndarray:
    """Variable-length strings, missing as ``""``.

    Stored variable-length rather than fixed-width: a fixed width wide enough for the
    longest PIREP is mostly padding, four bytes a character, in every other row.
    """
    text = pd.Series(values, dtype=object).fillna("").astype(str).str.strip()
    text = text.mask(text.isin(["None", "nan"]), "")
    return text.to_numpy(dtype=object)


def _floats(values) -> np.ndarray:
    return pd.to_numeric(pd.Series(values), errors="coerce").to_numpy("float32")


def _point_dataset(times: pd.DatetimeIndex, data: dict, attrs: dict) -> xr.Dataset:
    order = np.argsort(times.to_numpy(), kind="stable")
    data_vars = {name: ("time", np.asarray(values)[order]) for name, values in data.items()}
    stamps = np.asarray(times.to_numpy(), dtype="datetime64[ns]")[order]
    return xr.Dataset(data_vars, coords={"time": ("time", stamps)}, attrs=attrs)


# --------------------------------------------------------------------------- IEM


def read_iem_csv(path: str | pathlib.Path) -> pd.DataFrame:
    """Read an IEM PIREP CSV; an empty frame for the "no results" answer."""
    text = pathlib.Path(path).read_text(errors="replace")
    if not text.strip() or text.startswith("ERROR"):
        return pd.DataFrame()
    # REPORT is unquoted and may hold commas or stray quotes, so split by position: three
    # fields before it, seven after it.
    lines = text.splitlines()
    header = lines[0].split(",")
    rows = []
    for line in lines[1:]:
        parts = line.split(",")
        if len(parts) < len(header):
            continue
        rows.append(parts[:3] + [",".join(parts[3:-7])] + parts[-7:])
    return pd.DataFrame(rows, columns=header, dtype=str)


def iem_to_dataset(df: pd.DataFrame) -> xr.Dataset:
    """Shape IEM PIREP rows into the store's layout."""
    df = df[df["VALID"].str.len() > 0]
    times = pd.DatetimeIndex(pd.to_datetime(df["VALID"], format="%Y%m%d%H%M"))
    stripped = [strip_remarks(r) for r in df["REPORT"]]
    turbulence = df["TURBULENCE"].tolist()
    icing = df["ICING"].tolist()
    tb = np.array([layer_bounds(t) for t in turbulence], dtype="float32").reshape(-1, 2)
    ic = np.array([layer_bounds(t) for t in icing], dtype="float32").reshape(-1, 2)
    data = {
        "latitude": _floats(df["LAT"]),
        "longitude": _floats(df["LON"]),
        "altitude": _floats(df["FL"]) * np.float32(FEET),
        "urgent": (df["URGENT"].str.upper() == "T").to_numpy(),
        "aircraft_type": _strings(df["AIRCRAFT"], "aircraft_type"),
        "artcc": _strings(df["ATRCC"], "artcc"),
        "report": _strings([s for s, _ in stripped], "report"),
        "has_remarks": np.array([r for _, r in stripped], dtype=bool),
        "turbulence": _strings(turbulence, "turbulence"),
        "turbulence_intensity": np.array(
            [intensity_code(t, TURBULENCE_SCALE) for t in turbulence], dtype="int8"
        ),
        "turbulence_base": tb[:, 0],
        "turbulence_top": tb[:, 1],
        "icing": _strings(icing, "icing"),
        "icing_intensity": np.array([intensity_code(t, ICING_SCALE) for t in icing], dtype="int8"),
        "icing_base": ic[:, 0],
        "icing_top": ic[:, 1],
    }
    ds = _point_dataset(
        times,
        data,
        {
            "source": "Iowa Environmental Mesonet PIREP archive (NWS/FAA PIREPs)",
            "source_url": IEM_SERVICE,
            "license": "Public domain (US Government data), redistributed by the IEM",
            "remarks": "PIREP text is stored without its /RM remarks group",
        },
    )
    for name in ("altitude", "turbulence_base", "turbulence_top", "icing_base", "icing_top"):
        ds[name].attrs["units"] = "m"
    ds["latitude"].attrs["units"] = "degrees_north"
    ds["longitude"].attrs["units"] = "degrees_east"
    return ds


class IEMPirepProvider(PointObservationProvider):
    """Monthly US PIREPs from the Iowa Environmental Mesonet archive."""

    name = "pireps_iem"
    append_dim = "time"
    store_prefix = "bkr/obs/pireps_iem.icechunk"
    partition_freq = "MS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the month; ``[]`` when the archive holds nothing for it."""
        start, end = self.partition_bounds(it)
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("pireps")
        dest = dest_dir / f"pireps_iem_{start:%Y%m}.csv"
        params = {
            "sts": f"{start:%Y-%m-%dT%H:%MZ}",
            "ets": f"{end:%Y-%m-%dT%H:%MZ}",
            "fmt": "csv",
            "artcc": "_ALL",
        }
        response = _get(IEM_SERVICE, params, timeout=600)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(response.content)
        if response.text.startswith("ERROR: no results"):
            logger.info(f"IEM holds no PIREPs for {start:%Y-%m}")
            return []
        if response.text.startswith("ERROR"):
            raise RuntimeError(f"IEM refused {start:%Y-%m}: {response.text[:200]}")
        return [str(dest)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Concatenate the month CSV(s), clipped to the partition window."""
        frames = [f for f in (read_iem_csv(path) for path in input_files) if not f.empty]
        if not frames:
            raise ValueError(f"{input_files} hold no PIREP rows")
        df = pd.concat(frames, ignore_index=True)
        start, end = self.partition_bounds(it)
        ds = clip_to_window(iem_to_dataset(df), start, end)
        return ds.chunk({"time": min(200_000, max(1, ds.sizes["time"]))})


# --------------------------------------------------------------------------- AWC


def _get(url: str, params: dict, timeout: float = 120, retries: int = 4) -> requests.Response:
    """GET with a generic User-Agent, retrying 5xx and transport errors."""
    for attempt in range(retries):
        try:
            response = requests.get(
                url, params=params, timeout=timeout, headers={"User-Agent": USER_AGENT}
            )
            if response.status_code < 500 and response.status_code != 429:
                return response
            reason = f"HTTP {response.status_code}"
        except requests.RequestException as exc:
            reason = f"{type(exc).__name__}: {exc}"
        if attempt + 1 < retries:
            logger.warning(f"{url} {params}: {reason}, retrying")
            time.sleep(5 * 2**attempt)
    raise RuntimeError(f"{url} {params} failed after {retries} attempts: {reason}")


def _quadrants(bbox: tuple[float, float, float, float]) -> list[tuple[float, float, float, float]]:
    south, west, north, east = bbox
    mid_lat, mid_lon = (south + north) / 2, (west + east) / 2
    return [
        (south, west, mid_lat, mid_lon),
        (south, mid_lon, mid_lat, east),
        (mid_lat, west, north, mid_lon),
        (mid_lat, mid_lon, north, east),
    ]


def awc_window(
    end: pd.Timestamp,
    bbox: tuple[float, float, float, float] = (-90.0, -180.0, 90.0, 180.0),
    depth: int = 0,
) -> list[dict]:
    """Every AWC report in the :data:`AWC_WINDOW` ending at ``end`` inside ``bbox``.

    Endpoints are inclusive upstream; the caller clips to its half-open window. A box
    whose answer reaches :data:`AWC_RESULT_CAP` is fetched again as four quadrants.
    """
    params = {
        "format": "json",
        "bbox": ",".join(f"{v:g}" for v in bbox),
        "date": f"{end:%Y-%m-%dT%H:%M:%SZ}",
        "age": f"{AWC_WINDOW.total_seconds() / 3600:g}",
    }
    response = _get(AWC_SERVICE, params)
    if response.status_code == 204 or not response.content.strip():
        return []
    if response.status_code != 200:
        raise RuntimeError(f"AWC {params}: HTTP {response.status_code} {response.text[:200]}")
    reports = response.json()
    if not isinstance(reports, list):
        raise RuntimeError(f"AWC {params}: unexpected answer {str(reports)[:200]}")
    if len(reports) < AWC_RESULT_CAP:
        return reports
    if depth >= AWC_MAX_SPLITS:
        raise AWCResultCapError(f"AWC {params} still capped at {AWC_RESULT_CAP} reports")
    found: dict[tuple, dict] = {}
    for quadrant in _quadrants(bbox):
        for report in awc_window(end, quadrant, depth + 1):
            # A report on a quadrant edge comes back from both sides.
            found[(report.get("obsTime"), report.get("rawOb"), report.get("lat"))] = report
    return list(found.values())


def awc_to_dataset(reports: Sequence[dict], salt: bytes) -> xr.Dataset:
    """Shape AWC Data API reports into the store's layout, hashing every identifier."""
    df = pd.DataFrame(list(reports))
    if df.empty:
        df = pd.DataFrame(columns=["obsTime"])
    df = df.dropna(subset=["obsTime"])
    times = pd.DatetimeIndex(pd.to_datetime(df["obsTime"].astype("int64"), unit="s"))
    col = lambda name: df[name] if name in df.columns else pd.Series([None] * len(df))  # noqa: E731
    kind = col("pirepType").fillna("").astype(str).str.upper()
    is_pirep = kind.isin(PIREP_TYPES).to_numpy()
    ac = col("acType").fillna("").astype(str)
    raw = col("rawOb").fillna("").astype(str)
    stripped = [strip_remarks(r) if p else ("", False) for r, p in zip(raw, is_pirep)]
    registration = [
        (m.group(1) if (m := _REGISTRATION.search(r)) and not p else "")
        for r, p in zip(raw, is_pirep)
    ]

    def clouds(index: int, key: str) -> list:
        out = []
        for layers in col("clouds"):
            layer = layers[index] if isinstance(layers, list) and len(layers) > index else {}
            out.append(layer.get(key) if isinstance(layer, dict) else None)
        return out

    hundreds = lambda name: _floats(col(name)) * np.float32(100 * FEET)  # noqa: E731
    data = {
        "latitude": _floats(col("lat")),
        "longitude": _floats(col("lon")),
        "altitude": hundreds("fltLvl"),
        "flight_level_type": _strings(col("fltLvlType"), "flight_level_type"),
        "report_type": _strings(col("pirepType"), "report_type"),
        "station": _strings(col("icaoId"), "station"),
        "aircraft_type": _strings(np.where(is_pirep, ac, ""), "aircraft_type"),
        "flight_id_hash": hash_aircraft_ids(np.where(is_pirep, "", ac), salt),
        "tail_hash": hash_aircraft_ids(registration, salt),
        "receipt_time": pd.to_datetime(col("receiptTime"), utc=True, errors="coerce")
        .dt.tz_localize(None)
        .to_numpy("datetime64[ns]"),
        "qc_field": pd.to_numeric(col("qcField"), errors="coerce").fillna(-1).to_numpy("int32"),
        "report": _strings([s for s, _ in stripped], "report"),
        "has_remarks": np.array([r for _, r in stripped], dtype=bool),
        "temperature": _floats(col("temp")) + np.float32(273.15),
        "wind_direction": _floats(col("wdir")),
        "wind_speed": _floats(col("wspd")) * np.float32(KNOT),
        "vertical_gust": _floats(col("vertGust")) * np.float32(KNOT),
        "visibility": _floats(col("visib")) * np.float32(STATUTE_MILE),
        "weather": _strings(col("wxString"), "weather"),
        "braking_action": _strings(col("brkAction"), "braking_action"),
    }
    for i in (1, 2):
        data[f"cloud_cover_{i}"] = _strings(clouds(i - 1, "cover"), "flight_level_type")
        data[f"cloud_base_{i}"] = _floats(clouds(i - 1, "base")) * np.float32(FEET)
        data[f"cloud_top_{i}"] = _floats(clouds(i - 1, "top")) * np.float32(FEET)
        for group, scale, keys in (
            ("turbulence", TURBULENCE_SCALE, ("tbInt", "tbType", "tbFreq", "tbBas", "tbTop")),
            ("icing", ICING_SCALE, ("icgInt", "icgType", None, "icgBas", "icgTop")),
        ):
            intensity, kind_key, freq_key, base_key, top_key = keys
            text = col(f"{intensity}{i}").fillna("").astype(str)
            data[f"{group}_intensity_{i}"] = np.array(
                [intensity_code(t, scale) for t in text], dtype="int8"
            )
            data[f"{group}_type_{i}"] = _strings(col(f"{kind_key}{i}"), "flight_level_type")
            if freq_key:
                data[f"{group}_frequency_{i}"] = _strings(
                    col(f"{freq_key}{i}"), "flight_level_type"
                )
            data[f"{group}_base_{i}"] = hundreds(f"{base_key}{i}")
            data[f"{group}_top_{i}"] = hundreds(f"{top_key}{i}")
    ds = _point_dataset(
        times,
        data,
        {
            "source": "NOAA Aviation Weather Center Data API (PIREPs and AIREPs)",
            "source_url": AWC_SERVICE,
            "license": "Public domain (US Government data)",
            "identifiers": "flight ids and registrations are salted one-way hashes; "
            "AIREP text is not stored; PIREP text is stored without /RM remarks",
        },
    )
    units = {
        "altitude": "m", "temperature": "K", "wind_direction": "degree",
        "wind_speed": "m s-1", "vertical_gust": "m s-1", "visibility": "m",
        "latitude": "degrees_north", "longitude": "degrees_east",
    }  # fmt: skip
    for name in ds.data_vars:
        if name.endswith(("_base_1", "_base_2", "_top_1", "_top_2")):
            units[name] = "m"
    for name, unit in units.items():
        ds[name].attrs["units"] = unit
    return ds


class AWCAircraftReportProvider(PointObservationProvider):
    """Hourly worldwide PIREPs and AIREPs from the AWC Data API (30-day archive)."""

    name = "awc_aircraft_reports"
    append_dim = "time"
    store_prefix = "bkr/obs/awc_aircraft_reports.icechunk"
    partition_freq = "h"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the hour as four windows; ``[]`` once it has aged out of the API."""
        start, end = self.partition_bounds(it)
        now = pd.Timestamp.now(tz="UTC").tz_localize(None)
        if start < now - pd.Timedelta(days=AWC_ARCHIVE_DAYS) + pd.Timedelta(hours=1):
            logger.warning(f"AWC no longer serves {start}; it keeps {AWC_ARCHIVE_DAYS} days")
            return []
        if end > now:
            raise RuntimeError(f"{start} is not over yet")
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("awc")
        dest_dir.mkdir(parents=True, exist_ok=True)
        paths = []
        for window_end in pd.date_range(start + AWC_WINDOW, end, freq=AWC_WINDOW):
            reports = awc_window(window_end)
            dest = dest_dir / f"awc_reports_{window_end:%Y%m%dT%H%M}.json"
            dest.write_text(pd.Series(reports, dtype=object).to_json(orient="values"))
            paths.append(str(dest))
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Merge the window JSON files, deduplicate, hash identifiers, clip to the hour."""
        import json

        salt = aircraft_id_salt(self.config)
        found: dict[tuple, dict] = {}
        for path in input_files:
            for report in json.loads(pathlib.Path(path).read_text()) or []:
                found[(report.get("obsTime"), report.get("rawOb"), report.get("lat"))] = report
        start, end = self.partition_bounds(it)
        ds = clip_to_window(awc_to_dataset(list(found.values()), salt), start, end)
        if ds.sizes["time"] == 0:
            raise ValueError(f"AWC answered no reports in {start} .. {end}")
        return ds.chunk({"time": max(1, ds.sizes["time"])})


__all__ = [
    "AWCAircraftReportProvider",
    "IEMPirepProvider",
    "awc_to_dataset",
    "iem_to_dataset",
    "intensity_code",
    "layer_bounds",
    "strip_remarks",
]

"""Aviation weather advisories: G-AIRMETs, SIGMETs and AIRMETs, as point stores.

Four stores, one row per advisory (G-AIRMET: per advisory and forecast hour), along a
repeating ``time`` coordinate (the time the product was received/issued):

* ``bkr/obs/awc_gairmets.icechunk`` — graphical AIRMETs (Sierra/Tango/Zulu: IFR, mountain
  obscuration, turbulence, low-level wind shear, surface wind, icing, freezing level) from
  the Aviation Weather Center (AWC) Data API, ``/api/data/gairmet``. Rows carry the
  forecast hour, valid time, base/top and freezing-level heights, and the polygon or line
  as WKT.
* ``bkr/obs/awc_international_sigmets.icechunk`` — international SIGMETs, ``/api/data/sigmet``.
* ``bkr/obs/awc_us_sigmets_airmets.icechunk`` — US domestic SIGMETs (convective and not)
  and AIRMETs, ``/api/data/airsigmet``.
* ``bkr/obs/iem_aviation_text.icechunk`` — the raw text archive of the NWS aviation
  products (text AIRMETs WA1S-WA6Z, area forecasts FA*W, convective SIGMETs SIGC/E/W,
  non-convective SIGMETs WS*, international SIGMETs SIGA*/SIGP*/WST*/WSV*, G-AIRMET
  text GMT*) from the Iowa Environmental Mesonet AFOS archive, which reaches back to 1992.

AWC serves 30 days of history, so the AWC stores are built hourly from 30 days before they
are created and kept current from then on. Each hourly partition ``[S, E)`` asks the API
what is valid at ``S`` and at ``E`` and keeps the products received in ``[S, E)``, so a
product lands in one partition only. A product superseded by a correction within the hour
it arrived in is not seen.

Sources are US government works: https://www.weather.gov/disclaimer says "The information
on National Weather Service Web servers and Web sites is in the public domain, unless
specifically annotated otherwise, and may be used freely by the public."; the IEM
(https://mesonet.agron.iastate.edu/disclaimer.php) says "The materials found on this
website are in the public domain". Heights are metres; the coded originals (``FZL``,
``SFC``) are kept as ``*_code`` strings.
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import re
import string
import time as _time
from typing import Any, Dict, Iterable, List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    naive_utc,
)

AWC_API = "https://aviationweather.gov/api/data"
IEM_AFOS = "https://mesonet.agron.iastate.edu/cgi-bin/afos/retrieve.py"
USER_AGENT = "planetary-datasets (aviation-advisories)"
FT_TO_M = 0.3048
#: AWC allows 100 requests a minute; stay well under.
AWC_MIN_INTERVAL = 0.8
#: AWC's ``date`` reaches back this far.
AWC_HISTORY = pd.Timedelta(days=30)
#: Wait after the end of an hour before asking for it, for products still arriving.
AWC_SETTLE = pd.Timedelta(minutes=10)

LICENSE = (
    "Public domain (US government work). NWS: https://www.weather.gov/disclaimer; "
    "IEM: https://mesonet.agron.iastate.edu/disclaimer.php"
)

_last_request = 0.0


def _get(url: str, params: Dict[str, str], pace: float, timeout: float = 120.0, tries: int = 4):
    """GET with a minimum interval between calls, retrying transient failures."""
    global _last_request
    for attempt in range(tries):
        wait = pace - (_time.monotonic() - _last_request)
        if wait > 0:
            _time.sleep(wait)
        _last_request = _time.monotonic()
        try:
            response = requests.get(
                url, params=params, headers={"User-Agent": USER_AGENT}, timeout=timeout
            )
        except requests.RequestException as exc:
            logger.warning(f"{url}: {exc}")
        else:
            if response.status_code == 200:
                return response
            if response.status_code == 204:
                return None
            if response.status_code < 500 and response.status_code != 429:
                raise RuntimeError(
                    f"{url} {params}: HTTP {response.status_code} {response.text[:200]}"
                )
            logger.warning(f"{url}: HTTP {response.status_code}")
        _time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"{url} {params}: gave up after {tries} tries")


def awc_json(endpoint: str, date: pd.Timestamp, **params: str) -> List[dict]:
    """The AWC Data API's JSON list for products valid at ``date`` (UTC)."""
    query = {"format": "json", "date": naive_utc(date).strftime("%Y-%m-%dT%H:%M:%SZ"), **params}
    response = _get(f"{AWC_API}/{endpoint}", query, AWC_MIN_INTERVAL)
    if response is None or not response.content.strip():
        return []
    data = response.json()
    if isinstance(data, dict):
        raise RuntimeError(f"AWC {endpoint} {query}: {data}")
    return data


def wkt(geom: str | None, coords: Any) -> str:
    """WKT for an AWC geometry: ``AREA`` polygon, ``AREAS`` multipolygon, ``LINE``, ``POINT``.

    Coordinates arrive as ``{"lat", "lon"}`` dicts, or a list of such lists for ``AREAS``.
    """
    if not coords:
        return ""

    def pairs(points) -> List[str]:
        return [f"{float(p['lon']):g} {float(p['lat']):g}" for p in points]

    def ring(points) -> str:
        out = pairs(points)
        if out[0] != out[-1]:
            out.append(out[0])
        return "(" + ", ".join(out) + ")"

    if isinstance(coords[0], list):
        return "MULTIPOLYGON(" + ", ".join(f"({ring(r)})" for r in coords) + ")"
    kind = (geom or "").upper()
    if kind == "POINT" or len(coords) == 1:
        return f"POINT({pairs(coords)[0]})"
    if kind == "LINE":
        return "LINESTRING(" + ", ".join(pairs(coords)) + ")"
    return f"POLYGON({ring(coords)})"


def bbox(coords: Any) -> tuple[float, float, float, float]:
    """``(lat_min, lat_max, lon_min, lon_max)`` of the coordinates, NaN when there are none."""
    if not coords:
        return (np.nan,) * 4
    flat = [p for r in coords for p in r] if isinstance(coords[0], list) else coords
    lat = [float(p["lat"]) for p in flat]
    lon = [float(p["lon"]) for p in flat]
    return min(lat), max(lat), min(lon), max(lon)


def level_m(value: Any, scale: float = 100.0) -> float:
    """Metres for a coded level: hundreds of feet (``'240'``), ``'SFC'`` as 0, else NaN."""
    if value is None:
        return np.nan
    text = str(value).strip().upper()
    if text in ("SFC", "SURFACE"):
        return 0.0
    try:
        return float(text) * scale * FT_TO_M
    except ValueError:
        return np.nan


def feet_m(value: Any) -> float:
    """Metres for a height in feet, NaN when absent."""
    return np.nan if value is None else float(value) * FT_TO_M


def _seconds(value: Any) -> np.datetime64:
    """A datetime64[s] from an epoch number or ISO string, NaT when absent."""
    if value is None or value == "":
        return np.datetime64("NaT", "s")
    if isinstance(value, (int, float)):
        return np.datetime64(int(value), "s")
    return np.datetime64(naive_utc(pd.Timestamp(value)).floor("s"), "s")


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _digest(*parts: Any) -> str:
    return hashlib.sha1("|".join(map(str, parts)).encode()).hexdigest()[:16]


def _table(rows: List[dict], strings: Iterable[str], times: Iterable[str]) -> xr.Dataset:
    """A dataset on ``time`` from row dicts; string columns as variable-length strings."""
    strings, times = list(strings), list(times)
    frame = pd.DataFrame(rows)
    frame = frame.sort_values("time", kind="stable").reset_index(drop=True)
    data: Dict[str, Any] = {}
    for name in frame.columns:
        if name == "time":
            continue
        col = frame[name]
        if name in strings:
            data[name] = ("time", col.astype(object).to_numpy())
        elif name in times:
            data[name] = ("time", col.to_numpy().astype("datetime64[s]").astype("datetime64[ns]"))
        elif name.endswith("_hour") or name in ("severity_code",):
            data[name] = ("time", col.astype("float32").to_numpy())
        else:
            data[name] = ("time", col.astype("float32").to_numpy())
    stamps = frame["time"].to_numpy().astype("datetime64[s]").astype("datetime64[ns]")
    return xr.Dataset(data, coords={"time": ("time", stamps)})


def _units(ds: xr.Dataset, **attrs: Dict[str, str]) -> xr.Dataset:
    for name in ds.data_vars:
        if name.endswith("_m"):
            ds[name].attrs["units"] = "m"
    for name, meta in attrs.items():
        ds[name].attrs.update(meta)
    return ds


class AWCAdvisoryProvider(PointObservationProvider):
    """Hourly AWC advisories. Subclasses name the endpoint and the row layout."""

    append_dim = "time"
    partition_freq = "h"
    endpoint: str
    #: String columns of the store, the rest are numbers or times.
    string_columns: tuple[str, ...]
    time_columns: tuple[str, ...] = ()
    description: str = ""

    def query_dates(self, start: pd.Timestamp, end: pd.Timestamp) -> List[pd.Timestamp]:
        """Dates at which the API is asked what is valid."""
        return [start + (end - start) / 2, end - pd.Timedelta(seconds=1)]

    def query(self, date: pd.Timestamp) -> List[dict]:
        return awc_json(self.endpoint, date)

    def row(self, item: dict) -> dict | None:
        """One store row (with ``time`` and ``key``) for an API item."""
        raise NotImplementedError

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Query the API for the hour and save the items received in it as JSON."""
        start, end = self.partition_bounds(it)
        now = pd.Timestamp.now("UTC").tz_localize(None)
        if end + AWC_SETTLE > now:
            logger.info(f"{self.name}: hour {start} not finished yet")
            return []
        if start < now - AWC_HISTORY + pd.Timedelta(hours=1):
            raise ValueError(f"{self.name}: {start} is beyond AWC's 30 days of history")
        rows: Dict[str, dict] = {}
        for date in self.query_dates(start, end):
            for item in self.query(date):
                row = self.row(item)
                if row is None or not (start <= pd.Timestamp(str(row["time"])) < end):
                    continue
                rows.setdefault(row.pop("key"), row)
        if not rows:
            return []
        path = pathlib.Path(temp_dir) / f"{self.name}.json"
        path.write_text(json.dumps(list(rows.values()), default=str))
        return [str(path)]

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        rows = json.loads(pathlib.Path(input_files[0]).read_text())
        for row in rows:
            row["time"] = np.datetime64(row["time"], "s")
            for name in self.time_columns:
                row[name] = np.datetime64(row[name], "s") if row[name] else np.datetime64("NaT")
        ds = _table(rows, self.string_columns, self.time_columns)
        ds = clip_to_window(ds, *self.partition_bounds(it))
        ds = _units(ds)
        ds.attrs.update(
            title=self.description,
            source="NWS Aviation Weather Center Data API",
            source_url=f"{AWC_API}/{self.endpoint}",
            license=LICENSE,
            attribution="NOAA / National Weather Service, Aviation Weather Center",
        )
        return ds.chunk({"time": max(1, min(50_000, ds.sizes["time"]))})


class AWCGAirmetProvider(AWCAdvisoryProvider):
    """G-AIRMETs: one row per advisory and forecast hour (0, 3, ..., 12), time = receipt."""

    name = "awc_gairmets"
    store_prefix = "bkr/obs/awc_gairmets.icechunk"
    endpoint = "gairmet"
    description = "NWS AWC G-AIRMET advisories, per forecast hour"
    string_columns = (
        "product", "tag", "hazard", "severity", "frequency", "due_to", "status",
        "geometry_type", "base_code", "top_code", "fzl_base_code", "fzl_top_code",
        "level_code", "wkt",
    )  # fmt: skip
    time_columns = ("valid_time", "issue_time", "expire_time")

    def query(self, date: pd.Timestamp) -> List[dict]:
        return awc_json(self.endpoint, date, fore="all")

    def row(self, item: dict) -> dict | None:
        if not item.get("receiptTime"):
            return None
        lat0, lat1, lon0, lon1 = bbox(item.get("coords"))
        row = {
            "time": _seconds(item["receiptTime"]),
            "product": _text(item.get("product")),
            "tag": _text(item.get("tag")),
            "hazard": _text(item.get("hazard")),
            "forecast_hour": item.get("forecastHour"),
            "valid_time": _seconds(item.get("validTime")),
            "issue_time": _seconds(item.get("issueTime")),
            "expire_time": _seconds(item.get("expireTime")),
            "severity": _text(item.get("severity")),
            "frequency": _text(item.get("frequency")),
            "due_to": _text(item.get("due_to")),
            "status": _text(item.get("status")),
            "geometry_type": _text(item.get("geometryType")),
            "base_m": level_m(item.get("base")),
            "top_m": level_m(item.get("top")),
            "fzl_base_m": level_m(item.get("fzlbase")),
            "fzl_top_m": level_m(item.get("fzltop")),
            "freezing_level_m": level_m(item.get("level")),
            "base_code": _text(item.get("base")),
            "top_code": _text(item.get("top")),
            "fzl_base_code": _text(item.get("fzlbase")),
            "fzl_top_code": _text(item.get("fzltop")),
            "level_code": _text(item.get("level")),
            "lat_min": lat0,
            "lat_max": lat1,
            "lon_min": lon0,
            "lon_max": lon1,
            "wkt": wkt(item.get("geometryType") or item.get("geom"), item.get("coords")),
        }
        row["key"] = _digest(
            row["product"], row["tag"], row["hazard"], row["forecast_hour"], row["time"],
            row["valid_time"], row["wkt"],
        )  # fmt: skip
        return row


class AWCInternationalSigmetProvider(AWCAdvisoryProvider):
    """International SIGMETs, time = AWC receipt time."""

    name = "awc_international_sigmets"
    store_prefix = "bkr/obs/awc_international_sigmets.icechunk"
    endpoint = "sigmet"
    description = "NWS AWC international SIGMETs"
    string_columns = (
        "icao_id", "fir_id", "fir_name", "sigmet_type", "series_id", "hazard", "qualifier",
        "direction", "speed", "change", "geometry_type", "wkt", "raw_text",
    )  # fmt: skip
    time_columns = ("issue_time", "valid_from", "valid_to")

    def row(self, item: dict) -> dict | None:
        if not item.get("receiptTime"):
            return None
        lat0, lat1, lon0, lon1 = bbox(item.get("coords"))
        row = {
            "time": _seconds(item["receiptTime"]),
            "icao_id": _text(item.get("icaoId")),
            "fir_id": _text(item.get("firId")),
            "fir_name": _text(item.get("firName")),
            "issue_time": _seconds(item.get("issueTime")),
            "valid_from": _seconds(item.get("validTimeFrom")),
            "valid_to": _seconds(item.get("validTimeTo")),
            "sigmet_type": _text(item.get("sigmetType")),
            "series_id": _text(item.get("seriesId")),
            "hazard": _text(item.get("hazard")),
            "qualifier": _text(item.get("qualifier")),
            "base_m": feet_m(item.get("base")),
            "top_m": feet_m(item.get("top")),
            "direction": _text(item.get("dir")),
            "speed": _text(item.get("spd")),
            "change": _text(item.get("chng")),
            "geometry_type": _text(item.get("geom")),
            "lat_min": lat0,
            "lat_max": lat1,
            "lon_min": lon0,
            "lon_max": lon1,
            "wkt": wkt(item.get("geom"), item.get("coords")),
            "raw_text": _text(item.get("rawSigmet")),
        }
        row["key"] = _digest(row["icao_id"], row["series_id"], row["time"], row["raw_text"])
        return row


class AWCUSSigmetAirmetProvider(AWCAdvisoryProvider):
    """US SIGMETs (convective and non-convective) and text AIRMETs, time = AWC receipt."""

    name = "awc_us_sigmets_airmets"
    store_prefix = "bkr/obs/awc_us_sigmets_airmets.icechunk"
    endpoint = "airsigmet"
    description = "NWS AWC US domestic SIGMETs and AIRMETs"
    string_columns = (
        "icao_id", "advisory_type", "alpha_char", "series_id", "hazard", "wkt", "raw_text",
    )  # fmt: skip
    time_columns = ("creation_time", "valid_from", "valid_to")

    def row(self, item: dict) -> dict | None:
        if not item.get("receiptTime"):
            return None
        lat0, lat1, lon0, lon1 = bbox(item.get("coords"))
        number = lambda v: np.nan if v is None else float(v)  # noqa: E731
        row = {
            "time": _seconds(item["receiptTime"]),
            "icao_id": _text(item.get("icaoId")),
            "advisory_type": _text(item.get("airSigmetType")),
            "alpha_char": _text(item.get("alphaChar")),
            "series_id": _text(item.get("seriesId")),
            "hazard": _text(item.get("hazard")),
            "creation_time": _seconds(item.get("creationTime")),
            "valid_from": _seconds(item.get("validTimeFrom")),
            "valid_to": _seconds(item.get("validTimeTo")),
            "severity_code": number(item.get("severity")),
            "altitude_low1_m": feet_m(item.get("altitudeLow1")),
            "altitude_low2_m": feet_m(item.get("altitudeLow2")),
            "altitude_hi1_m": feet_m(item.get("altitudeHi1")),
            "altitude_hi2_m": feet_m(item.get("altitudeHi2")),
            "movement_dir_deg": number(item.get("movementDir")),
            "movement_speed_kt": number(item.get("movementSpd")),
            "lat_min": lat0,
            "lat_max": lat1,
            "lon_min": lon0,
            "lon_max": lon1,
            "wkt": wkt("AREA", item.get("coords")),
            "raw_text": _text(item.get("rawAirSigmet")),
        }
        row["key"] = _digest(
            row["icao_id"], row["advisory_type"], row["series_id"], row["hazard"], row["time"],
            row["raw_text"],
        )  # fmt: skip
        return row


# ---------------------------------------------------------------------------
# IEM AFOS text archive
# ---------------------------------------------------------------------------
def _letters(prefix: str, suffix: str = "") -> List[str]:
    return [f"{prefix}{c}{suffix}" for c in string.ascii_uppercase]


#: Products of the NWS aviation centres in the AFOS archive, by AFOS pil.
IEM_PILS: List[str] = [
    *[f"WA{n}{k}" for n in range(1, 7) for k in "STZ"],  # text AIRMETs
    *[f"FA{n}W" for n in range(1, 7)],  # area forecasts
    "SIGC", "SIGE", "SIGW",  # convective SIGMETs
    *[f"WS{n}{c}" for n in range(1, 7) for c in string.ascii_uppercase],  # SIGMETs
    *_letters("WSTA0"), *_letters("WSTP0"), *_letters("WSVA0"),  # tropical, volcanic ash
    *_letters("SIGA0"), *_letters("SIGA1"), *_letters("SIGP0"), *_letters("SIGP1"),
    "GMTICE", "GMTIFR", "GMTTRB",  # G-AIRMET text
]  # fmt: skip
IEM_FIRST_MONTH = pd.Timestamp("1992-01-01")
#: Ready-made SIGMET (2005-) and G-AIRMET (2022-) polygon files with text already sit in
#: ``bkr/obs`` (``sigmets_*.parquet``, ``airmets_*.parquet``), so from this month the text
#: store keeps only the text AIRMETs and area forecasts those files do not carry.
IEM_TEXT_ONLY_FROM = pd.Timestamp("2005-01-01")
IEM_TEXT_PILS = [p for p in IEM_PILS if p.startswith(("WA", "FA")) and p[2].isdigit()]
IEM_LIMIT = 9999
#: Seconds between requests to IEM.
IEM_MIN_INTERVAL = 2.0
_HEADER = re.compile(r"^\s*([A-Z]{4}\d{1,2})\s+([A-Z]{4})\s+(\d{2})(\d{2})(\d{2})\b")
_PIL_SET = frozenset(IEM_PILS)


def split_products(text: str) -> List[str]:
    """The products of an IEM text response, each between SOH and ETX."""
    out = []
    for chunk in text.split("\x01")[1:]:
        body = chunk.split("\x03")[0].replace("\r\r\n", "\n").replace("\r\n", "\n").strip("\n")
        if body.strip():
            out.append(body)
    return out


def parse_product(
    body: str, start: pd.Timestamp, end: pd.Timestamp, anchor: pd.Timestamp | None = None
) -> dict | None:
    """Header fields of one product, with its time resolved against the window.

    The WMO header ``TTAAII CCCC DDHHMM`` carries no month, so the day is placed in the
    window's month or a neighbour, within ``[start - 12 h, end)``, nearest to ``anchor``
    (the previous product's time, or ``start``; products arrive in time order).
    """
    lines = body.split("\n")
    head = None
    for index, line in enumerate(lines[:3]):
        head = _HEADER.match(line)
        if head:
            break
    if head is None:
        return None
    ttaaii, cccc, day, hour, minute = head[1], head[2], int(head[3]), int(head[4]), int(head[5])
    pil = next((x.strip() for x in lines[index + 1 : index + 4] if x.strip() in _PIL_SET), "")
    anchor = start if anchor is None else anchor
    options = []
    for shift in (-1, 0, 1):
        month = start + pd.DateOffset(months=shift)
        try:
            cand = pd.Timestamp(month.year, month.month, day, hour, minute)
        except ValueError:
            continue
        if start - pd.Timedelta(hours=12) <= cand < end:
            options.append(cand)
    if not options:
        return None
    stamp = min(options, key=lambda c: abs(c - anchor))
    return {
        "time": np.datetime64(stamp, "s"),
        "pil": pil,
        "wmo_header": f"{ttaaii} {cccc} {head[3]}{head[4]}{head[5]}",
        "cccc": cccc,
        "text": body,
        "text_length": len(body),
    }


class IEMAviationTextProvider(PointObservationProvider):
    """Monthly raw text of the NWS aviation advisories from the IEM AFOS archive.

    Text AIRMETs and area forecasts from 1992, SIGMETs and G-AIRMET text before 2005.

    ``time`` is the product's WMO header time (to the minute, UTC).
    """

    name = "iem_aviation_text"
    append_dim = "time"
    partition_freq = "MS"
    store_prefix = "bkr/obs/iem_aviation_text.icechunk"

    def pils_for(self, start: pd.Timestamp) -> List[str]:
        """The pils kept for the month starting ``start``."""
        return IEM_PILS if start < IEM_TEXT_ONLY_FROM else IEM_TEXT_PILS

    def request(self, start: pd.Timestamp, end: pd.Timestamp, month=None) -> List[str]:
        """Products entered in ``[start, end)``, splitting the window if the cap is hit."""
        month = start if month is None else month
        params = {
            "pil": ",".join(self.pils_for(month)),
            "sdate": start.strftime("%Y-%m-%dT%H:%MZ"),
            "edate": end.strftime("%Y-%m-%dT%H:%MZ"),
            "fmt": "text",
            "limit": str(IEM_LIMIT),
            "order": "asc",
        }
        response = _get(IEM_AFOS, params, IEM_MIN_INTERVAL, timeout=300)
        products = [] if response is None else split_products(response.text)
        if len(products) >= IEM_LIMIT:
            mid = start + (end - start) / 2
            mid = mid.floor("min")
            return self.request(start, mid, month) + self.request(mid, end, month)
        return products

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        start, end = self.partition_bounds(it)
        if end > pd.Timestamp.now("UTC").tz_localize(None):
            end = pd.Timestamp.now("UTC").tz_localize(None).floor("min")
        products = self.request(start, end)
        if not products:
            return []
        path = pathlib.Path(temp_dir) / "iem_aviation_text.json"
        path.write_text(json.dumps(products))
        return [str(path)]

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        start, end = self.partition_bounds(it)
        seen, rows, dropped, anchor = set(), [], 0, None
        for body in json.loads(pathlib.Path(input_files[0]).read_text()):
            row = parse_product(body, start, end, anchor)
            if row is None:
                dropped += 1
                continue
            anchor = pd.Timestamp(row["time"])
            key = (row["time"], row["pil"], row["text"])
            if key not in seen:
                seen.add(key)
                rows.append(row)
        if dropped:
            logger.warning(f"{self.name}: {dropped} product(s) without a usable header in {start}")
        if not rows:
            raise ValueError(f"{self.name}: no parsable products in {start}")
        ds = _table(rows, ("pil", "wmo_header", "cccc", "text"), ())
        ds["text_length"].attrs["units"] = "characters"
        ds.attrs.update(
            title="NWS aviation advisory products, raw text (AFOS)",
            source="Iowa Environmental Mesonet AFOS archive",
            source_url=IEM_AFOS,
            license=LICENSE,
            attribution="NOAA / National Weather Service; archive by the Iowa Environmental Mesonet",
        )
        return ds.chunk({"time": max(1, min(50_000, ds.sizes["time"]))})

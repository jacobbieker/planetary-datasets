"""SkyLines glider flights: one row per flight, and the decimated tracks.

``bkr/obs/skylines_flights.icechunk`` (:class:`SkylinesFlightProvider`)
    One row per publicly listed flight in the SkyLines archive (skylines.aero), time = take-off.
    Aircraft model, take-off and landing airport, scored distances, speed and score.

``bkr/obs/skylines_tracks.icechunk`` (:class:`SkylinesTrackProvider`)
    The fixes of the same flights from the flight ``json`` endpoint (SkyLines' own simplified
    trace, up to 10,000 points): time, position, barometric altitude, one row per fix.

Privacy: pilot and co-pilot names, club names and the IGC file name (which embeds the
pilot's name) are never stored. Pilot id, registration and competition id are replaced by
keyed hashes under ``SKYLINES_ID_SALT`` (a salt dedicated to this archive, never committed);
one pilot or airframe still maps to one value. Flights flagged private are not listed by
the API and so are absent. Rows link to tracks through the public flight id.

Licence: "The SkyLines flight database is made available under the Open Data Commons
Attribution License (ODC-BY)" (https://skylines.aero/about). Attribution: SkyLines
(skylines.aero) and its contributing pilots.
"""

from __future__ import annotations

import itertools
import pathlib
import time
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.common.aircraft_ids import hash_aircraft_id
from planetary_datasets.config import Config, get_config
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

API = "https://skylines.aero/api"
USER_AGENT = "planetary-datasets (skylines)"
START = pd.Timestamp("2012-05-01")
#: Pause between requests, seconds; the site is a volunteer project.
REQUEST_GAP = 0.5

LICENSE = "ODC-BY 1.0 (Open Data Commons Attribution License)"
SOURCE_URL = "https://skylines.aero"
ATTRIBUTION = "SkyLines (skylines.aero) flight database and its contributing pilots, ODC-BY."
PRIVACY = (
    "No pilot, co-pilot or club names or IGC file names; pilot id, registration and "
    "competition id are keyed hashes under a dedicated salt."
)


def skylines_salt(config: Config | None = None) -> bytes:
    """The SkyLines salt; raises MissingCredential when ``SKYLINES_ID_SALT`` is unset."""
    (salt,) = (config or get_config()).credentials.require("skylines_id_salt")
    return salt.encode()


def _get(path: str, params: dict | None = None, retries: int = 4) -> dict | None:
    """GET a JSON endpoint politely; None on 404."""
    reason = ""
    for attempt in range(retries):
        time.sleep(REQUEST_GAP)
        try:
            response = requests.get(
                f"{API}/{path}", params=params, timeout=60, headers={"User-Agent": USER_AGENT}
            )
            if response.status_code == 404:
                return None
            if response.status_code < 500 and response.status_code != 429:
                response.raise_for_status()
                return response.json()
            reason = f"HTTP {response.status_code}"
        except requests.RequestException as exc:
            reason = f"{type(exc).__name__}: {exc}"
        if attempt + 1 < retries:
            logger.warning(f"{path}: {reason}, retrying")
            time.sleep(5 * 2**attempt)
    raise RuntimeError(f"{path} failed after {retries} attempts: {reason}")


def decode_signed(text: str) -> list[int]:
    """Decode a SkyLines/Google-polyline string of signed integers (not yet integrated)."""
    out: list[int] = []
    i, n = 0, len(text)
    while i < n:
        value, shift = 0, 0
        while True:
            chunk = ord(text[i]) - 63
            i += 1
            value |= (chunk & 31) << shift
            shift += 5
            if chunk < 32:
                break
        out.append(~(value >> 1) if value & 1 else value >> 1)
    return out


def decode_track(trace: dict, day: pd.Timestamp) -> pd.DataFrame:
    """Fixes of one flight: time, latitude, longitude, altitude (m).

    Positions are delta-encoded 1e-5 degrees, times delta-encoded seconds since 00:00 UTC of
    ``day`` (the take-off day), altitudes delta-encoded metres.
    """
    points = decode_signed(trace.get("points") or "")
    seconds = list(itertools.accumulate(decode_signed(trace.get("barogram_t") or "")))
    altitude = list(itertools.accumulate(decode_signed(trace.get("barogram_h") or "")))
    lat = np.cumsum(points[0::2]) / 1e5
    lon = np.cumsum(points[1::2]) / 1e5
    n = min(len(lat), len(seconds), len(altitude))
    base = np.datetime64(pd.Timestamp(day).normalize().tz_localize(None), "s")
    return pd.DataFrame(
        {
            "time": base + np.asarray(seconds[:n], dtype="timedelta64[s]"),
            "latitude": lat[:n].astype("float32"),
            "longitude": lon[:n].astype("float32"),
            "altitude": np.asarray(altitude[:n], dtype="float32"),
        }
    )


def _ts(value) -> pd.Timestamp:
    if not value:
        return pd.NaT
    return pd.Timestamp(value).tz_convert("UTC").tz_localize(None)


def flight_row_time(flight: dict) -> pd.Timestamp:
    """Take-off time, or the score date when take-off is missing or on another day."""
    score_date = pd.Timestamp(flight["scoreDate"])
    takeoff = _ts(flight.get("takeoffTime"))
    if pd.isna(takeoff) or takeoff.normalize() != score_date:
        return score_date
    return takeoff


def flights_to_dataset(flights: List[dict], salt: bytes) -> xr.Dataset:
    """Shape listed flights into the store's layout, with identities hashed."""
    flights = [f for f in flights if f.get("scoreDate")]
    times = pd.DatetimeIndex([flight_row_time(f) for f in flights])
    order = np.argsort(times.to_numpy(), kind="stable")

    def pick(fn, dtype):
        return np.array([fn(f) for f in flights], dtype=dtype)[order]

    def num(key):
        return pick(lambda f: np.nan if f.get(key) is None else f[key], "float32")

    def nested(key, sub):
        return pick(lambda f: (f.get(key) or {}).get(sub) or "", object)

    def stamp(key):
        return pick(
            lambda f: _ts(f.get(key)).to_datetime64() if f.get(key) else np.datetime64("NaT", "ns"),
            "datetime64[ns]",
        )

    data = {
        "flight_id": pick(lambda f: f["id"], "int64"),
        "pilot_hash": pick(
            lambda f: hash_aircraft_id(str((f.get("pilot") or {}).get("id", "")), salt), object
        ),
        "copilot_hash": pick(
            lambda f: hash_aircraft_id(str((f.get("copilot") or {}).get("id", "")), salt), object
        ),
        "registration_hash": pick(lambda f: hash_aircraft_id(f.get("registration"), salt), object),
        "competition_id_hash": pick(
            lambda f: hash_aircraft_id(f.get("competitionId"), salt), object
        ),
        "aircraft_model": nested("model", "name"),
        "aircraft_type": nested("model", "type"),
        "handicap_index": pick(lambda f: (f.get("model") or {}).get("index") or -1, "int16"),
        "takeoff_airport": nested("takeoffAirport", "name"),
        "takeoff_country": nested("takeoffAirport", "countryCode"),
        "landing_airport": nested("landingAirport", "name"),
        "landing_country": nested("landingAirport", "countryCode"),
        "landing_time": stamp("landingTime"),
        "score_start_time": stamp("scoreStartTime"),
        "score_end_time": stamp("scoreEndTime"),
        "distance": num("distance"),
        "triangle_distance": num("triangleDistance"),
        "raw_score": num("rawScore"),
        "score": num("score"),
        "speed": num("speed"),
    }
    ds = xr.Dataset(
        {k: ("time", v) for k, v in data.items()},
        coords={"time": ("time", times.to_numpy(dtype="datetime64[ns]")[order])},
        attrs={
            "source": "SkyLines flight database",
            "source_url": SOURCE_URL,
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "privacy": PRIVACY,
        },
    )
    for name in ("distance", "triangle_distance"):
        ds[name].attrs["units"] = "m"
    ds["speed"].attrs["units"] = "m s-1"
    return ds


class _SkylinesBase(PointObservationProvider):
    partition_freq = "MS"
    append_dim = "time"

    def __init__(self, config: Config | None = None, max_flights: int | None = None):
        super().__init__(config=config)
        self.max_flights = max_flights

    def list_flights(self, start: pd.Timestamp, end: pd.Timestamp) -> List[dict]:
        """Every listed flight with a score date in ``[start, end)``."""
        flights: List[dict] = []
        for day in pd.date_range(start, end, freq="D", inclusive="left"):
            page = 1
            while True:
                reply = _get(f"flights/date/{day:%Y-%m-%d}", {"page": page, "per_page": 100})
                batch = (reply or {}).get("flights", [])
                flights.extend(batch)
                if len(batch) < 100:
                    break
                page += 1
            if self.max_flights and len(flights) >= self.max_flights:
                return flights[: self.max_flights]
        return flights

    def _cache(self, it, temp_dir) -> pathlib.Path:
        start, _ = self.partition_bounds(it)
        base = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("skylines")
        base.mkdir(parents=True, exist_ok=True)
        return base / f"{self.name}_{start:%Y%m}.json"


class SkylinesFlightProvider(_SkylinesBase):
    """Monthly SkyLines flight metadata."""

    name = "skylines_flights"
    store_prefix = "bkr/obs/skylines_flights.icechunk"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """List the month and save the flights (and tracks) to a JSON file; [] if none."""
        import json

        start, end = self.partition_bounds(it)
        flights = self.list_flights(start, end)
        if not flights:
            return []
        path = self._cache(it, temp_dir)
        path.write_text(json.dumps(flights))
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        """Shape the saved month into the store layout, clipped to the window."""
        import json

        flights = json.loads(pathlib.Path(input_files[0]).read_text())
        start, end = self.partition_bounds(it)
        ds = clip_to_window(flights_to_dataset(flights, skylines_salt(self.config)), start, end)
        return ds.chunk({"time": min(200_000, max(1, ds.sizes["time"]))})


class SkylinesTrackProvider(_SkylinesBase):
    """Monthly SkyLines track fixes, one row per fix."""

    name = "skylines_tracks"
    store_prefix = "bkr/obs/skylines_tracks.icechunk"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """List the month and save the flights (and tracks) to a JSON file; [] if none."""
        import json

        start, end = self.partition_bounds(it)
        flights = self.list_flights(start, end)
        tracks = []
        for flight in flights:
            trace = _get(f"flights/{flight['id']}/json")
            if trace:
                tracks.append(
                    {"id": flight["id"], "time": str(flight_row_time(flight)), "trace": trace}
                )
        if not tracks:
            return []
        path = self._cache(it, temp_dir)
        path.write_text(json.dumps(tracks))
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        """Shape the saved month into the store layout, clipped to the window."""
        import json

        tracks = json.loads(pathlib.Path(input_files[0]).read_text())
        frames = []
        for track in tracks:
            fixes = decode_track(track["trace"], pd.Timestamp(track["time"]))
            fixes["flight_id"] = np.int64(track["id"])
            frames.append(fixes)
        df = pd.concat(frames, ignore_index=True).sort_values("time", kind="stable")
        ds = xr.Dataset(
            {
                "flight_id": ("time", df["flight_id"].to_numpy("int64")),
                "latitude": ("time", df["latitude"].to_numpy()),
                "longitude": ("time", df["longitude"].to_numpy()),
                "altitude": ("time", df["altitude"].to_numpy()),
            },
            coords={"time": ("time", df["time"].to_numpy(dtype="datetime64[ns]"))},
            attrs={
                "source": "SkyLines flight database (simplified traces)",
                "source_url": SOURCE_URL,
                "license": LICENSE,
                "attribution": ATTRIBUTION,
                "privacy": PRIVACY,
            },
        )
        ds["latitude"].attrs["units"] = "degrees_north"
        ds["longitude"].attrs["units"] = "degrees_east"
        ds["altitude"].attrs.update({"units": "m", "long_name": "barometric altitude"})
        start, end = self.partition_bounds(it)
        ds = clip_to_window(ds, start, end)
        return ds.chunk({"time": min(500_000, max(1, ds.sizes["time"]))})


__all__ = [
    "SkylinesFlightProvider",
    "SkylinesTrackProvider",
    "decode_signed",
    "decode_track",
    "flights_to_dataset",
]

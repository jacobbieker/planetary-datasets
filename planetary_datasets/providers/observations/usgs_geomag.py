"""USGS Geomagnetism Program observatories, one-minute geomagnetic field.

The USGS operates 14 magnetic observatories; its web service serves their one-minute
vector and total-field series::

    https://geomag.usgs.gov/ws/data/?id=BOU&starttime=...&endtime=...&elements=X,Y,Z,F,H,D
        &sampling_period=60&format=json&type=definitive

These are the series that drive geomagnetically induced current (GIC) work: the horizontal
field's time derivative at a site is the input to ground-electric-field and GIC models.

One partition is one calendar month of all stations as a dense ``(time, station)`` cube
of ``x`` (north), ``y`` (east), ``z`` (down), ``f`` (total field) and ``h`` (horizontal)
in nT plus ``d`` (declination, minutes of arc). The service derives each element only where
the observatory's record supports it: before about 2020 most definitive months carry only
``h`` and ``z`` (and ``z`` alone for some quasi-definitive periods), so ``x``/``y`` are
NaN there. Each
sample takes the best data type the service holds for it: ``definitive`` (3), else
``quasi-definitive`` (2), else ``adjusted`` (1), else ``variation`` (0, uncalibrated
baseline). The type used per sample is the ``data_type`` variable. Later requests only
fill the minutes the better types left empty, and are skipped when a type already covers
:data:`COVERED` of the month.

Only USGS-operated observatories are listed. Test ids, the Japanese Kakioka (JMA) entry
and anything INTERMAGNET-licensed are excluded.

Licence: "USGS-authored or produced data and information are considered to be in the
U.S. Public Domain"
(https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits).
The service's IAGA headers also cite the INTERMAGNET Conditions of Use (CC BY-NC); that
note is recorded in the store attrs.
"""

from __future__ import annotations

import pathlib
import time

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.observations.base import (
    Station,
    StationObservationProvider,
    partial_path,
)

API_URL = "https://geomag.usgs.gov/ws/data/"
USER_AGENT = "planetary-datasets (usgs-geomag)"
COPYRIGHT_URL = "https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits"

#: Best first. The value is the code stored in ``data_type``.
DATA_TYPES = (
    ("definitive", 3),
    ("quasi-definitive", 2),
    ("adjusted", 1),
    ("variation", 0),
)
ELEMENTS = ("X", "Y", "Z", "F", "H", "D")
VARIABLES = ("x", "y", "z", "f", "h", "d", "data_type")
#: Stop asking for worse data types once the better ones cover this share of the month.
COVERED = 0.99
FIRST_MONTH = "1985-01-01"

#: (id, name, latitude, longitude east -180..180, elevation m) from the observatory list.
OBSERVATORIES = (
    ("BOU", "Boulder", 40.137, -105.237, 1682.0),
    ("BRW", "Barrow", 71.322, -156.622, 10.0),
    ("BSL", "Stennis Space Center", 30.35, -89.635, 8.0),
    ("CMO", "College", 64.874, -147.86, 197.0),
    ("DED", "Deadhorse", 70.355, -148.793, 10.0),
    ("FRD", "Fredericksburg", 38.205, -77.373, 69.0),
    ("FRN", "Fresno", 37.091, -119.718, 331.0),
    ("GUA", "Guam", 13.588, 144.867, 140.0),
    ("HON", "Honolulu", 21.316, -158.0, 4.0),
    ("NEW", "Newport", 48.265, -117.122, 770.0),
    ("SHU", "Shumagin", 55.348, -160.462, 80.0),
    ("SIT", "Sitka", 57.058, -135.325, 24.0),
    ("SJG", "San Juan", 18.113, -66.151, 424.0),
    ("TUC", "Tucson", 32.174, -110.733, 946.0),
)


def month_end(it: pd.Timestamp) -> pd.Timestamp:
    """Last minute of the month starting at ``it``."""
    return pd.Timestamp(it) + pd.offsets.MonthBegin(1) - pd.Timedelta(1, "min")


def parse_timeseries(payload: dict) -> pd.DataFrame:
    """Turn one service JSON response into a frame of ``X``/``Y``/``Z``/``F``/``H``/``D`` by UTC time."""
    times = pd.DatetimeIndex(pd.to_datetime(payload.get("times", []), utc=True)).tz_localize(None)
    columns = {}
    for series in payload.get("values", []):
        values = [np.nan if v is None else v for v in series["values"]]
        columns[series["id"]] = np.asarray(values, dtype="float64")
    return pd.DataFrame(columns, index=times)


def merge_types(layers: list[tuple[int, pd.DataFrame]]) -> pd.DataFrame:
    """Combine per-type frames, best type first, into one frame with ``data_type``."""
    out: pd.DataFrame | None = None
    for code, frame in layers:
        frame = frame[[c for c in ELEMENTS if c in frame.columns]]
        frame = frame[frame.notna().any(axis=1)]
        if frame.empty:
            continue
        frame = frame.assign(data_type=float(code))
        if out is None:
            out = frame
        else:
            out = pd.concat([out, frame[~frame.index.isin(out.index)]]).sort_index()
    if out is None:
        return pd.DataFrame(columns=[*ELEMENTS, "data_type"])
    return out


class USGSGeomagProvider(StationObservationProvider):
    """USGS observatory one-minute magnetic field (X, Y, Z, F), one partition per month."""

    name = "usgs_geomag_1min"
    store_prefix = "bkr/obs/usgs_geomag_1min.icechunk"
    source_url = "https://geomag.usgs.gov/ws/"

    partition_freq = "MS"
    sample_freq = "1min"
    align_how = "exact"
    variables = VARIABLES
    max_workers = 2

    def all_stations(self) -> list[Station]:
        return [
            Station(id=i, name=n, latitude=la, longitude=lo, elevation=el)
            for i, n, la, lo, el in OBSERVATORIES
        ]

    def station_filename(self, station: Station, it: pd.Timestamp) -> str:
        return f"{station.safe_id}_{pd.Timestamp(it):%Y%m}.csv"

    def dataset_attrs(self) -> dict[str, str]:
        return {
            "title": "USGS Geomagnetism Program observatories, 1-minute geomagnetic field",
            "source": self.source_url,
            "source_url": self.source_url,
            "license": (
                "USGS-authored or produced data and information are considered to be in the "
                "U.S. Public Domain"
            ),
            "license_url": COPYRIGHT_URL,
            "attribution": "U.S. Geological Survey Geomagnetism Program, https://geomag.usgs.gov",
            "intermagnet_note": (
                "The service's IAGA headers say: CONDITIONS OF USE: The Conditions of Use for "
                "data provided through INTERMAGNET and acknowledgement templates can be found "
                "at www.intermagnet.org (CC BY-NC). USGS policy treats its data as public "
                "domain; this store keeps the USGS reading and records the INTERMAGNET note."
            ),
            "snapshot_date": f"{pd.Timestamp.utcnow():%Y-%m-%d}",
            "units": "nT (h, x, y, z, f); d in minutes of arc",
            "data_type": "per sample: 3 definitive, 2 quasi-definitive, 1 adjusted, 0 variation",
        }

    def request(self, station: str, start: pd.Timestamp, end: pd.Timestamp, kind: str) -> dict:
        """One service call, retried for transient failures."""
        import requests

        params = {
            "id": station,
            "starttime": f"{start:%Y-%m-%dT%H:%M:%SZ}",
            "endtime": f"{end:%Y-%m-%dT%H:%M:%SZ}",
            "elements": ",".join(ELEMENTS),
            "sampling_period": 60,
            "format": "json",
            "type": kind,
        }
        last: Exception | None = None
        for attempt in range(1, 5):
            try:
                response = requests.get(
                    API_URL, params=params, headers={"User-Agent": USER_AGENT}, timeout=180
                )
                response.raise_for_status()
                return response.json()
            except (requests.RequestException, ValueError) as exc:
                last = exc
                time.sleep(5 * attempt)
        raise RuntimeError(f"{station} {kind} {start:%Y-%m}: 4 attempts failed ({last})")

    def fetch_station(
        self,
        station: Station,
        it: pd.Timestamp,
        temp_dir: pathlib.Path,
    ) -> pathlib.Path | None:
        start = pd.Timestamp(it)
        end = month_end(start)
        # Minutes that can exist: the service is empty in the future.
        expected = len(
            pd.date_range(start, min(end, pd.Timestamp.utcnow().tz_localize(None)), freq="1min")
        )
        layers: list[tuple[int, pd.DataFrame]] = []
        have = 0
        for kind, code in DATA_TYPES:
            frame = parse_timeseries(self.request(station.id, start, end, kind))
            layers.append((code, frame))
            merged = merge_types(layers)
            have = len(merged)
            if have >= COVERED * expected:
                break
        if have == 0:
            return None
        dest = temp_dir / self.station_filename(station, it)
        part = partial_path(dest)
        merged.to_csv(part, index_label="time")
        part.replace(dest)
        return dest

    def read_station(
        self,
        path: pathlib.Path,
        station: Station,
        it: pd.Timestamp,
    ) -> pd.DataFrame | None:
        df = pd.read_csv(path, index_col="time", parse_dates=True)
        df = df.rename(columns=str.lower)
        logger.debug(f"{self.name}: {station.id} {len(df)} samples")
        return df

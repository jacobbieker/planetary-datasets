"""IMAGE magnetometer network (Fennoscandia), one-minute geomagnetic field, CC BY stations.

The IMAGE network (https://space.fmi.fi/image/) serves its data through
``data_download.php``; the ``text`` format has one column group per station
(``YYYY MM DD HH MM SS  NUR X  NUR Y  NUR Z ...``) and ``sample_rate=60`` gives one-minute
values, missing ones as ``99999.9``. A request covers at most 10 days.

Only stations whose operating institute publishes under CC BY 4.0 are included, per the
network's "rules of the road" table: FMI (ALT, KEV, MAS, KIL, KAU, IVA, MUO, PEL, RAN, OUJ,
MEK, HAN, NUR, TAR) and SGU (ABK, LYC, HAS, AAL, UPS, NRA, FKP, GOT, VXJ). Stations of TGO,
IG PAS, GFZ, PGI, DTU and the University of Iceland (CC BY-NC 4.0) and KIR and SOD
(licence undecided) are never requested or stored.

One partition is one calendar month: ``x`` (north), ``y`` (east), ``z`` (down) in nT on a
``(time, station)`` grid; the roster is fixed, stations that did not exist yet are NaN.
"""

from __future__ import annotations

import pathlib
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.observations.base import (
    NoStationDataError,
    Station,
    StationObservationProvider,
    frames_to_dataset,
    partial_path,
)

DOWNLOAD_URL = "https://space.fmi.fi/image/www/data_download.php"
USER_AGENT = "planetary-datasets (image-magnetometers)"
RULES_URL = "https://space.fmi.fi/image/www/index.php?page=rules_of_road"
FIRST_MONTH = "1992-01-01"
MISSING = 99999.9
CHUNK_DAYS = 10

#: (id, institute, latitude, longitude); coordinates from the service's ``text2`` header,
#: NaN for stations absent from the current network.
FMI = "Finnish Meteorological Institute"
SGU = "Geological Survey of Sweden"
STATIONS = (
    ("ALT", FMI, np.nan, np.nan),
    ("KEV", FMI, 69.76, 27.01),
    ("MAS", FMI, 69.46, 23.70),
    ("KIL", FMI, 69.02, 20.79),
    ("KAU", FMI, np.nan, np.nan),
    ("IVA", FMI, 68.56, 27.29),
    ("MUO", FMI, 68.02, 23.53),
    ("PEL", FMI, 66.90, 24.08),
    ("RAN", FMI, 65.90, 26.41),
    ("OUJ", FMI, 64.52, 27.23),
    ("MEK", FMI, 62.77, 30.97),
    ("HAN", FMI, 62.25, 26.60),
    ("NUR", FMI, 60.50, 24.65),
    ("TAR", FMI, 58.26, 26.46),
    ("ABK", SGU, 68.35, 18.82),
    ("LYC", SGU, 64.61, 18.75),
    ("HAS", SGU, np.nan, np.nan),
    ("AAL", SGU, 60.18, 19.99),
    ("UPS", SGU, 59.90, 17.35),
    ("NRA", SGU, np.nan, np.nan),
    ("FKP", SGU, 58.16, 13.72),
    ("GOT", SGU, 57.69, 18.57),
    ("VXJ", SGU, 56.92, 14.94),
)
VARIABLES = ("x", "y", "z")

ACKNOWLEDGEMENT = (
    "We thank the institutes who maintain the IMAGE Magnetometer Array: Finnish "
    "Meteorological Institute (Finland) and Geological Survey of Sweden (Sweden). The "
    "provisioning of data from AAL, GOT, HAS, NRA, VXJ and FKP is supported by the ESA "
    "contracts number 4000128139/19/D/CT as well as 4000138064/22/D/KS. Reference: "
    "Tanskanen, E.I. (2009), J. Geophys. Res., 114, A05204, doi:10.1029/2008JA013682."
)


def parse_text(text: str) -> dict[str, pd.DataFrame]:
    """Parse one ``format=text`` response into per-station ``x``/``y``/``z`` frames."""
    lines = text.splitlines()
    if len(lines) < 3 or not lines[0].startswith("YYYY"):
        return {}
    tokens = lines[0].split()[6:]
    names = [f"{tokens[i]}_{tokens[i + 1].lower()}" for i in range(0, len(tokens) - 1, 2)]
    rows = [line.split() for line in lines[2:] if line.strip()]
    arr = np.array([r for r in rows if len(r) == 6 + len(names)], dtype="float64")
    if arr.size == 0:
        return {}
    times = pd.to_datetime(
        pd.DataFrame(
            arr[:, :6].astype(int), columns=["year", "month", "day", "hour", "minute", "second"]
        )
    )
    values = np.where(arr[:, 6:] >= MISSING, np.nan, arr[:, 6:])
    frame = pd.DataFrame(values, columns=names, index=pd.DatetimeIndex(times))
    out: dict[str, pd.DataFrame] = {}
    for station in sorted({n.split("_")[0] for n in names}):
        sub = frame[[f"{station}_{c}" for c in VARIABLES if f"{station}_{c}" in frame.columns]]
        sub = sub.rename(columns=lambda c: c.split("_")[1])
        out[station] = sub
    return out


class ImageMagnetometerProvider(StationObservationProvider):
    """IMAGE (CC BY stations) one-minute X, Y, Z, one partition per month."""

    name = "image_magnetometers"
    store_prefix = "bkr/obs/image_magnetometers.icechunk"
    source_url = "https://space.fmi.fi/image/"

    partition_freq = "MS"
    sample_freq = "1min"
    align_how = "exact"
    variables = VARIABLES
    max_workers = 1

    def all_stations(self) -> list[Station]:
        return [
            Station(id=i, name=f"{i} ({inst})", latitude=la, longitude=lo)
            for i, inst, la, lo in STATIONS
        ]

    def dataset_attrs(self) -> dict[str, str]:
        return {
            "title": "IMAGE magnetometer network, 1-minute geomagnetic field (CC BY stations)",
            "source": self.source_url,
            "source_url": DOWNLOAD_URL,
            "license": "CC BY 4.0 (per-station; FMI and SGU stations only)",
            "license_url": "https://creativecommons.org/licenses/by/4.0/",
            "license_table": RULES_URL,
            "attribution": ACKNOWLEDGEMENT,
            "station_licences": "; ".join(f"{i}: CC BY 4.0, {inst}" for i, inst, _, _ in STATIONS),
            "units": "nT; x north, y east, z down",
        }

    def request(self, start: pd.Timestamp, minutes: int, attempts: int = 4) -> str:
        import requests

        params = {
            "starttime": f"{start:%Y%m%d}",
            "length": minutes,
            "format": "text",
            "sample_rate": 60,
            "stations": "_".join(s.id for s in self.station_list()),
        }
        last: Exception | None = None
        for attempt in range(1, attempts + 1):
            try:
                response = requests.get(
                    DOWNLOAD_URL, params=params, headers={"User-Agent": USER_AGENT}, timeout=300
                )
                response.raise_for_status()
                # The service sometimes answers 200 with a truncated or empty body, and
                # overlapping requests make it more likely: a complete answer is the header,
                # a rule and exactly one row per requested minute.
                if len(response.text.splitlines()) != minutes + 2:
                    raise ValueError(
                        f"incomplete response ({len(response.text.splitlines())} lines)"
                    )
                return response.text
            except (requests.RequestException, ValueError) as exc:
                last = exc
                time.sleep(5 * attempt)
        raise RuntimeError(f"IMAGE {start:%Y-%m-%d}: {attempts} attempts failed ({last})")

    def fetch_station(self, station, it, temp_dir):  # pragma: no cover - network level
        raise NotImplementedError("IMAGE is fetched for the whole network at once")

    def read_station(self, path, station, it):  # pragma: no cover - network level
        raise NotImplementedError("IMAGE is fetched for the whole network at once")

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.config.scratch_dir
        directory.mkdir(parents=True, exist_ok=True)
        start = pd.Timestamp(it)
        end = start + pd.offsets.MonthBegin(1)
        chunks = list(pd.date_range(start, end, freq=f"{CHUNK_DAYS}D", inclusive="left"))

        def pieces(start_: pd.Timestamp, minutes: int) -> list[tuple[pd.Timestamp, str]]:
            # A long window occasionally comes back empty however often it is asked for
            # while its days are available one by one, so it is halved, down to a day.
            try:
                return [
                    (start_, self.request(start_, minutes, attempts=2 if minutes > 1440 else 4))
                ]
            except RuntimeError:
                if minutes <= 1440:
                    raise
                half = (minutes // 1440 + 1) // 2 * 1440
                return pieces(start_, half) + pieces(
                    start_ + pd.Timedelta(half, "min"), minutes - half
                )

        def one(chunk: pd.Timestamp) -> list[str]:
            minutes = int(min(pd.Timedelta(CHUNK_DAYS, "D"), end - chunk) / pd.Timedelta(1, "min"))
            paths = []
            for piece_start, body in pieces(chunk, max(minutes, 60)):
                dest = directory / f"image_{piece_start:%Y%m%d}.txt"
                part = partial_path(dest)
                part.write_text(body)
                part.replace(dest)
                paths.append(str(dest))
            return paths

        with ThreadPoolExecutor(max_workers=1) as pool:
            return [path for group in pool.map(one, chunks) for path in group]

    def process(self, input_files, it, temp_dir=None, **kwargs):
        stations = self.station_list()
        known = {s.id for s in stations}
        parts: dict[str, list[pd.DataFrame]] = {}
        for path in input_files:
            for sid, frame in parse_text(pathlib.Path(path).read_text()).items():
                if sid in known:
                    parts.setdefault(sid, []).append(frame)
        frames = {}
        for sid, chunks in parts.items():
            frame = pd.concat(chunks)
            frame = frame[~frame.index.duplicated(keep="last")].sort_index()
            if frame.notna().any().any():
                frames[sid] = frame
        if not frames:
            raise NoStationDataError(f"{self.name}: no usable rows for {it}")
        logger.info(f"{self.name}: {len(frames)} station(s) with data for {it:%Y-%m}")
        ds = frames_to_dataset(
            frames,
            stations,
            self.partition_times(it),
            variables=VARIABLES,
            sample_freq=self.sample_freq,
            attrs=self.dataset_attrs(),
        )
        ds = ds.assign_coords(institute=("station", [inst for _, inst, _, _ in STATIONS]))
        return ds

"""ATCF fixes (f-decks): satellite, aircraft, radar and other tropical cyclone fixes.

One point store, ``bkr/obs/tc/atcf_fixes.icechunk`` (:class:`ATCFFixProvider`): every fix
in the National Hurricane Center's ATCF archive for the Atlantic, eastern Pacific and
central Pacific, one row per fix, 1989 to the present. A fix is an analyst's or
instrument's *estimate* of a storm's centre position and intensity at a time: Dvorak
(``DVTS``/``DVTO``), microwave and scatterometer (``AMSU``, ``SATC``, ``ASCT``), aircraft
(``AIRC``, ``DRPS``), radar (``RDRD``, ``RDRC``), and ``ANAL`` (analysis). They are
visually quality-controlled and the best track, not the fixes, is the authority on a
storm's position; see ``bkr/obs/tc/hurdat2_*`` and ``ibtracs_all``.

Source: ``https://ftp.nhc.noaa.gov/atcf/archive/<year>/f<basin><nn><year>.dat.gz``
(``basin`` al, ep, cp; ``nn`` 01-30 numbered storms and 90-99 invests). Training storms
80-89 are skipped. Lines are comma separated, one fix each. The first 16 fields are common
to every fix type and are decoded; the NRL specification of the rest (which differs per
fix type) is not reachable from NHC, so fields 17 onward are kept verbatim in ``detail``
(comma joined, fields stripped), with field 31, which holds the reporting site or agency
for every fix type present in the archive, also as ``fix_site``.

Decoded fields: ``basin``, ``cyclone_number``, ``time`` (UTC), ``fix_format`` (10, 20 ...),
``fix_type``, ``center_intensity`` (which of centre ``C``, intensity ``I``, pressure ``P``,
radii ``R`` the fix provides), ``flagged``, ``latitude``/``longitude`` (the file gives
hundredths of a degree and a hemisphere letter), ``height`` (m), ``position_confidence``,
``wind`` (kt), ``wind_confidence``, ``pressure`` (hPa), ``pressure_confidence`` and
``pressure_derivation``. ``atcf_id`` is the storm id of the file (``al092023``).

The aircraft reconnaissance observations themselves (HDOB, vortex data messages,
dropsondes) are in ``bkr/obs/nhc_recon_*.icechunk``; the ``AIRC``/``DRPS`` fixes here are
the centre fixes derived from them.

Licence: US Government work. NHC states "The information on government servers are in the
public domain, unless specifically annotated otherwise, and may be used freely by the
public." (https://www.nhc.noaa.gov/disclaimer.shtml). NHC's ATCF NOTICE
(https://ftp.nhc.noaa.gov/atcf/NOTICE) marks only ECMWF a-deck data as CC BY 4.0; f-decks
contain none.
"""

from __future__ import annotations

import gzip
import pathlib
import re
from typing import List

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

ARCHIVE_URL = "https://ftp.nhc.noaa.gov/atcf/archive"
FIRST_YEAR = 1989
USER_AGENT = "planetary-datasets (atcf-fixes)"
DETAIL_WIDTH = 512
LICENSE = (
    '"The information on government servers are in the public domain, unless specifically '
    'annotated otherwise, and may be used freely by the public." NHC, '
    "https://www.nhc.noaa.gov/disclaimer.shtml"
)
CITATION = "NOAA National Hurricane Center, ATCF archive f-decks, https://ftp.nhc.noaa.gov/atcf/"

TEXT_WIDTHS = {
    "basin": 4,
    "atcf_id": 12,
    "fix_type": 8,
    "center_intensity": 8,
    "flagged": 4,
    "pressure_derivation": 8,
    "fix_site": 16,
    "detail": DETAIL_WIDTH,
}
NUMBERS = (
    "cyclone_number",
    "fix_format",
    "height",
    "position_confidence",
    "wind",
    "wind_confidence",
    "pressure",
    "pressure_confidence",
)
UNITS = {
    "latitude": "degrees_north",
    "longitude": "degrees_east",
    "height": "m",
    "wind": "kt",
    "pressure": "hPa",
}
_FILE = re.compile(r"^f(al|ep|cp)(\d{2})(\d{4})\.dat\.gz$")


def _coordinate(text: str) -> float:
    """Hundredths of a degree and a hemisphere letter (``2410N``) as signed degrees."""
    text = text.strip()
    if len(text) < 2 or text[-1] not in "NSEW":
        return float("nan")
    try:
        value = int(text[:-1]) / 100.0
    except ValueError:
        return float("nan")
    return -value if text[-1] in "SW" else value


def _number(text: str) -> float:
    """A number, or NaN when blank or not numeric."""
    try:
        return float(text.strip())
    except ValueError:
        return float("nan")


def parse_fix_line(line: str, atcf_id: str = "") -> dict | None:
    """One f-deck line as a row, or None when it is not a fix with a valid time."""
    fields = [f.strip() for f in line.rstrip("\r\n").split(",")]
    if len(fields) < 16:
        return None
    stamp = fields[2]
    if len(stamp) == 10:
        stamp += "00"
    try:
        time = pd.to_datetime(stamp, format="%Y%m%d%H%M")
    except ValueError:
        return None
    return {
        "time": time,
        "basin": fields[0],
        "atcf_id": atcf_id,
        "cyclone_number": _number(fields[1]),
        "fix_format": _number(fields[3]),
        "fix_type": fields[4],
        "center_intensity": fields[5],
        "flagged": fields[6],
        "latitude": _coordinate(fields[7]),
        "longitude": _coordinate(fields[8]),
        "height": _number(fields[9]),
        "position_confidence": _number(fields[10]),
        "wind": _number(fields[11]),
        "wind_confidence": _number(fields[12]),
        "pressure": _number(fields[13]),
        "pressure_confidence": _number(fields[14]),
        "pressure_derivation": fields[15],
        "fix_site": fields[30] if len(fields) > 30 else "",
        "detail": ",".join(fields[16:]).rstrip(","),
    }


def read_fixes(path: str | pathlib.Path, atcf_id: str = "") -> List[dict]:
    """Rows of one (optionally gzipped) f-deck, exact duplicate lines dropped."""
    path = pathlib.Path(path)
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="latin-1") as handle:
        lines = handle.read().splitlines()
    rows, seen = [], set()
    for line in lines:
        if line in seen:
            continue
        seen.add(line)
        row = parse_fix_line(line, atcf_id)
        if row is None:
            if line.strip():
                logger.warning(f"atcf fixes: skipping unparseable line {line[:80]!r}")
            continue
        rows.append(row)
    return rows


def fixes_to_dataset(rows: List[dict], source: str = ARCHIVE_URL) -> xr.Dataset:
    """Point dataset on ``time`` from parsed rows, sorted by ``(time, atcf_id, fix_type)``."""
    frame = pd.DataFrame(rows).sort_values(["time", "atcf_id", "fix_type"], kind="stable")
    frame = frame.reset_index(drop=True)
    data = {}
    for name in frame.columns:
        if name == "time":
            continue
        values = frame[name].to_numpy()
        if name in TEXT_WIDTHS:
            width = TEXT_WIDTHS[name]
            longest = int(frame[name].str.len().max()) if len(frame) else 0
            if longest > width:
                raise ValueError(f"{name} has a value of {longest} chars, wider than {width}")
            values = values.astype(f"<U{width}")
        elif name in ("latitude", "longitude"):
            values = values.astype("float64")
        else:
            values = values.astype("float32")
        data[name] = ("time", values, {"units": UNITS[name]} if name in UNITS else {})
    return xr.Dataset(
        data,
        coords={"time": ("time", frame["time"].to_numpy().astype("datetime64[ns]"))},
        attrs={
            "title": "NHC ATCF fixes (f-decks)",
            "source": source,
            "source_url": source,
            "institution": "NOAA National Hurricane Center",
            "license": LICENSE,
            "attribution": CITATION,
        },
    )


def _get(url: str, retries: int = 3) -> requests.Response:
    """GET with a few retries; a 404 is returned for the caller to handle."""
    for attempt in range(retries):
        try:
            response = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=120)
            if response.status_code != 404:
                response.raise_for_status()
            return response
        except requests.RequestException:
            if attempt == retries - 1:
                raise
    raise RuntimeError("unreachable")


def list_year(year: int, base: str = ARCHIVE_URL) -> List[str]:
    """Names of a year's f-deck files for numbered storms and invests (not 80-89)."""
    response = _get(f"{base}/{year}/")
    if response.status_code == 404:
        return []
    names = set(re.findall(r'href="(f[a-z]{2}\d{6}\.dat\.gz)"', response.text))
    return sorted(n for n in names if (m := _FILE.match(n)) and not 80 <= int(m.group(2)) <= 89)


class ATCFFixProvider(PointObservationProvider):
    """One calendar year of ATCF fixes per partition, by the fix's own time.

    Files are listed under the year they are filed in, which is also the storm's season;
    a fix dated in the following January lands in that year's partition only if the files
    of both years are read, so the provider reads the files of ``year`` and ``year - 1``
    and keeps rows inside the window.
    """

    name = "atcf_fixes"
    append_dim = "time"
    store_prefix = "bkr/obs/tc/atcf_fixes.icechunk"
    partition_freq = "YS"
    guard_memory = False

    def __init__(self, base: str = ARCHIVE_URL, config=None):
        """Set the archive root (overridden in tests)."""
        super().__init__(config=config)
        self.base = base

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the f-decks of the year and the one before it."""
        year = naive_utc(it).year
        directory = pathlib.Path(temp_dir) if temp_dir else self.local_dir("atcf_fixes")
        paths = []
        for filed in (year - 1, year):
            for name in list_year(filed, self.base):
                response = _get(f"{self.base}/{filed}/{name}")
                if response.status_code != 200:
                    raise RuntimeError(f"could not download {name}: HTTP {response.status_code}")
                path = directory / str(filed) / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(response.content)
                paths.append(str(path))
        return paths

    def process(
        self, input_files: List[str], it, temp_dir: pathlib.Path | None = None, **kwargs
    ) -> xr.Dataset:
        """Parse the files and keep the fixes inside the partition's year."""
        start, end = self.partition_bounds(it)
        rows = []
        for path in input_files:
            rows += read_fixes(path, atcf_id=pathlib.Path(path).name.split(".")[0][1:])
        rows = [r for r in rows if start <= r["time"] < end]
        logger.info(f"{self.name}: {len(rows)} fixes in {start.year}")
        if not rows:
            return xr.Dataset(coords={"time": np.array([], dtype="datetime64[ns]")})
        return clip_to_window(fixes_to_dataset(rows, f"{self.base}/{start.year}/"), start, end)

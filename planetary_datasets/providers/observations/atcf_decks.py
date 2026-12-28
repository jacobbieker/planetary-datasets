"""ATCF a-decks (forecast aids) and b-decks (best tracks) from the National Hurricane Center.

Two point stores, one row per ATCF line:

``bkr/obs/tc/atcf_adecks_v2.icechunk`` (:class:`ATCFADeckProvider`)
    Every track and intensity forecast the NHC archives for a storm: the official forecast
    (``OFCL``), the consensus aids, dynamical and statistical models, and ``CARQ`` (the
    storm's own position and wind radii at the time each aid was run). ``time`` is the
    aid's initial time, ``tau`` the lead in hours, so valid time is ``time + tau``.
``bkr/obs/tc/atcf_bdecks_v2.icechunk`` (:class:`ATCFBDeckProvider`)
    The working best track of each storm, including 34/50/64 kt wind radii, radius of
    maximum wind, and the outer closed isobar. ``time`` is the best-track time.

Both cover the Atlantic (``al``), eastern Pacific (``ep``) and central Pacific (``cp``)
from 1954 (a-decks) and 1948 (b-decks) to the present. Training storms (numbers 80-89)
are skipped; invests (90-99) are kept. Archived years come from
``https://ftp.nhc.noaa.gov/atcf/archive/<year>/{a,b}<basin><nn><year>.dat.gz``; the
current season comes from ``atcf/aid_public/`` (a-decks) and ``atcf/btk/`` (b-decks).

Partitions are calendar months of ``time``. Month ``m`` is only offered once it is over, and
a month already in a store is never rewritten, so:

* b-decks of seasons after the last one the NHC has marked final (see the NHC ``NOTICE``)
  are operational best tracks, not the post-season analysis; the post-season HURDAT2 and
  ``ibtracs_all`` stores are the authority on a storm's history.
* a season written from ``btk``/``aid_public`` is not replaced when the NHC later moves it
  into the archive.

The first 8 ATCF fields and fields 9-35 are decoded under their ATCF names (see the
``NHC ATCF data format`` description of the a-deck/b-deck record); everything from field 36
on (user-defined fields, e.g. ``genesis-num``) is kept verbatim, comma joined, in
``extra``. Exact duplicate lines within a file are dropped. Some pre-1970 best-track lines are short
and carry the storm name in field 25; where field 28 is empty and field 25 is longer than
four characters it is moved to ``storm_name`` (b-deck lines written before this rule, 1948-1965,
keep such names in ``initials``). Lines are not otherwise
altered; an ``OFCL`` radius line and its position line are separate rows distinguished by
``rad``.

Licence: US Government work. NHC states "The information on government servers are in the
public domain, unless specifically annotated otherwise, and may be used freely by the
public." (https://www.nhc.noaa.gov/disclaimer.shtml). The NHC ``NOTICE``
(https://ftp.nhc.noaa.gov/atcf/NOTICE) marks ECMWF data and derivatives in the a-decks as
Copyright ECMWF, CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/): ECMWF does not
accept liability for errors or omissions, and the material has been modified from the
original. That attribution is carried in the store's ``license`` attribute.
"""

from __future__ import annotations

import csv
import gzip
import io
import pathlib
import re
from typing import Dict, List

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
CURRENT_URLS = {
    "a": "https://ftp.nhc.noaa.gov/atcf/aid_public",
    "b": "https://ftp.nhc.noaa.gov/atcf/btk",
}
FIRST_YEAR = {"a": 1954, "b": 1948}
USER_AGENT = "planetary-datasets (atcf-decks)"
EXTRA_WIDTH = 256
LICENSE = (
    '"The information on government servers are in the public domain, unless specifically '
    'annotated otherwise, and may be used freely by the public." NHC, '
    "https://www.nhc.noaa.gov/disclaimer.shtml. ECMWF data and derivatives in the a-decks: "
    'Copyright "(c) ECMWF", Source www.ecmwf.int, CC BY 4.0 '
    "(https://creativecommons.org/licenses/by/4.0/); ECMWF does not accept any liability "
    "for any error or omission in the data, their availability, or for any loss or damage "
    "arising from their use; this material has been modified from the original. "
    "See https://ftp.nhc.noaa.gov/atcf/NOTICE."
)
CITATION = (
    "NOAA National Hurricane Center, ATCF a-deck/b-deck archive, https://ftp.nhc.noaa.gov/atcf/"
)

#: ATCF field names in order (0-based index = field number - 1), after ``time``.
FIELDS = (
    "basin",
    "cyclone_number",
    "time",
    "tech_num",
    "tech",
    "tau",
    "latitude",
    "longitude",
    "wind",
    "pressure",
    "storm_type",
    "rad",
    "wind_code",
    "rad1",
    "rad2",
    "rad3",
    "rad4",
    "pouter",
    "router",
    "rmw",
    "gusts",
    "eye",
    "subregion",
    "max_seas",
    "initials",
    "direction",
    "speed",
    "storm_name",
    "depth",
    "seas",
    "seas_code",
    "seas1",
    "seas2",
    "seas3",
    "seas4",
)
TEXT_WIDTHS = {
    "basin": 4,
    "atcf_id": 12,
    "tech": 8,
    "storm_type": 4,
    "wind_code": 4,
    "subregion": 4,
    "initials": 8,
    "storm_name": 16,
    "depth": 4,
    "seas_code": 4,
    "extra": EXTRA_WIDTH,
}
SINGLES = ("latitude", "longitude")
UNITS = {
    "latitude": "degrees_north",
    "longitude": "degrees_east",
    "tau": "hours",
    "wind": "kt",
    "pressure": "hPa",
    "rad": "kt",
    "rad1": "nmi",
    "rad2": "nmi",
    "rad3": "nmi",
    "rad4": "nmi",
    "pouter": "hPa",
    "router": "nmi",
    "rmw": "nmi",
    "gusts": "kt",
    "max_seas": "ft",
    "direction": "degrees",
    "speed": "kt",
    "seas": "ft",
    "seas1": "nmi",
    "seas2": "nmi",
    "seas3": "nmi",
    "seas4": "nmi",
}
_FILE = re.compile(r"^([ab])(al|ep|cp)(\d{2})(\d{4})\.dat(\.gz)?$")


def _coordinates(text: pd.Series) -> np.ndarray:
    """Tenths of a degree and a hemisphere letter (``235N``) as signed degrees; NaN if bad."""
    text = text.fillna("").str.strip()
    digits = pd.to_numeric(text.str[:-1], errors="coerce") / 10.0
    sign = np.where(text.str[-1:].isin(["S", "W"]), -1.0, 1.0)
    valid = text.str[-1:].isin(["N", "S", "E", "W"])
    return np.where(valid, digits * sign, np.nan)


def parse_lines(lines: List[str], atcf_id: str = "") -> pd.DataFrame:
    """Rows of deck lines as a frame; lines without a valid time are dropped (and counted).

    The lines go through the C CSV reader, so a month of a busy season (millions of lines)
    stays columnar instead of becoming one Python object per field.
    """
    lines = [line.rstrip("\r\n") for line in lines if line.strip()]
    width = max((line.count(",") for line in lines), default=0) + 1
    frame = pd.read_csv(
        io.StringIO("\n".join(lines)),
        header=None,
        names=list(range(max(width, len(FIELDS)))),
        dtype=str,
        quoting=csv.QUOTE_NONE,
        keep_default_na=False,
        skipinitialspace=True,
        engine="c",
    ).fillna("")
    stamp = frame[2].str.strip()
    stamp = stamp.where(stamp.str.len() != 10, stamp + "00")
    time = pd.to_datetime(stamp, format="%Y%m%d%H%M", errors="coerce")
    bad = time.isna()
    if bad.any():
        logger.warning(f"atcf decks: skipping {int(bad.sum())} line(s) without a valid time")
    frame, time = frame[~bad], time[~bad]
    out = pd.DataFrame({"time": time.to_numpy(), "atcf_id": atcf_id}, index=frame.index)
    for index, name in enumerate(FIELDS):
        column = frame[index].str.strip()
        if name == "time":
            continue
        if name in ("latitude", "longitude"):
            out[name] = _coordinates(column)
        elif name in TEXT_WIDTHS:
            out[name] = column
        else:
            out[name] = pd.to_numeric(column, errors="coerce")
    extra = pd.Series("", index=frame.index)
    for index in range(len(FIELDS), frame.shape[1]):
        joined = extra + "," + frame[index].str.strip()
        extra = joined if index > len(FIELDS) else frame[index].str.strip()
    out["extra"] = extra.str.rstrip(",")
    legacy = (out["storm_name"] == "") & (out["initials"].str.len() > 4)
    out.loc[legacy, ["storm_name", "initials"]] = out.loc[
        legacy, ["initials", "storm_name"]
    ].to_numpy()
    return out.reset_index(drop=True)


def read_deck(
    path: str | pathlib.Path,
    atcf_id: str = "",
    start: pd.Timestamp | None = None,
    end: pd.Timestamp | None = None,
) -> pd.DataFrame:
    """Rows of one (optionally gzipped) deck, exact duplicate lines dropped.

    With ``start`` and ``end`` only lines timed inside ``[start, end)`` are parsed, which
    skips most of a year's lines when one month is wanted.
    """
    path = pathlib.Path(path)
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="latin-1") as handle:
        lines = handle.read().splitlines()
    if start is not None and end is not None:
        low, high = start.strftime("%Y%m%d%H"), end.strftime("%Y%m%d%H")
        kept = []
        for line in lines:
            parts = line.split(",", 3)
            stamp = parts[2].strip()[:10] if len(parts) > 2 else ""
            if not stamp.isdigit() or low <= stamp < high:
                kept.append(line)
        lines = kept
    return parse_lines(list(dict.fromkeys(lines)), atcf_id)


def decks_to_dataset(frame: pd.DataFrame, deck: str, source: str = ARCHIVE_URL) -> xr.Dataset:
    """Point dataset on ``time`` from parsed rows, sorted by ``(time, atcf_id, tech, tau, rad)``."""
    frame = frame.sort_values(["time", "atcf_id", "tech", "tau", "rad"], kind="stable")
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
        elif name in SINGLES:
            values = values.astype("float64")
        else:
            values = values.astype("float32")
        data[name] = ("time", values, {"units": UNITS[name]} if name in UNITS else {})
    title = {"a": "NHC ATCF a-decks (forecast aids)", "b": "NHC ATCF b-decks (best tracks)"}
    return xr.Dataset(
        data,
        coords={"time": ("time", frame["time"].to_numpy().astype("datetime64[ns]"))},
        attrs={
            "title": title[deck],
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


def list_files(url: str, deck: str, year: int, cache: Dict[str, str] | None = None) -> List[str]:
    """Names of a directory's ``deck`` files filed for ``year`` (not training storms 80-89).

    ``cache`` maps directory URLs to their listing text, so a run over many months lists
    each directory once.
    """
    if cache is not None and url in cache:
        text = cache[url]
    else:
        response = _get(f"{url}/")
        text = "" if response.status_code == 404 else response.text
        if cache is not None:
            cache[url] = text
    names = set(re.findall(r'href="([ab][a-z]{2}\d{6}\.dat(?:\.gz)?)"', text))
    keep = []
    for name in sorted(names):
        match = _FILE.match(name)
        if match and match.group(1) == deck and int(match.group(4)) == year:
            if not 80 <= int(match.group(3)) <= 89:
                keep.append(name)
    return keep


class _ATCFDeckProvider(PointObservationProvider):
    """One calendar month of ATCF deck lines per partition, by each line's own time.

    The files of the month's year are read (and those of the previous year, for January,
    since a storm filed under one year can run on into the next), and rows inside the
    window are kept. Downloaded files stay in the data directory, so a year's twelve
    months cost one download.
    """

    append_dim = "time"
    partition_freq = "MS"
    guard_memory = False
    chunk_rows = 32768
    deck = ""

    def __init__(self, base: str = ARCHIVE_URL, current: Dict[str, str] | None = None, config=None):
        """Set the archive and current-season roots (overridden in tests)."""
        super().__init__(config=config)
        self.base = base
        self.current = current or CURRENT_URLS
        self._listings: Dict[str, str] = {}

    def _year_files(self, year: int, directory: pathlib.Path) -> List[pathlib.Path]:
        """Download one year's files of this deck, from the archive else the live directory."""
        paths = []
        for url in (f"{self.base}/{year}", self.current[self.deck]):
            names = list_files(url, self.deck, year, self._listings)
            if not names:
                continue
            for name in names:
                path = directory / str(year) / name
                if not path.exists():
                    response = _get(f"{url}/{name}")
                    if response.status_code != 200:
                        raise RuntimeError(
                            f"could not download {name}: HTTP {response.status_code}"
                        )
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(response.content)
                paths.append(path)
            break
        return paths

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the deck files of the month's year, and of the year before for January."""
        start = naive_utc(it)
        directory = pathlib.Path(temp_dir) if temp_dir else self.local_dir(self.name)
        years = [start.year - 1, start.year] if start.month == 1 else [start.year]
        paths: List[pathlib.Path] = []
        for year in years:
            paths += self._year_files(year, directory)
        return [str(p) for p in paths]

    def process(
        self, input_files: List[str], it, temp_dir: pathlib.Path | None = None, **kwargs
    ) -> xr.Dataset:
        """Parse the files and keep the lines inside the partition's month."""
        start, end = self.partition_bounds(it)
        frames = []
        for path in input_files:
            name = pathlib.Path(path).name
            frame = read_deck(path, atcf_id=name.split(".")[0][1:], start=start, end=end)
            frames.append(frame[(frame["time"] >= start) & (frame["time"] < end)])
        frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        logger.info(f"{self.name}: {len(frame)} lines in {start:%Y-%m}")
        if frame.empty:
            return xr.Dataset(coords={"time": np.array([], dtype="datetime64[ns]")})
        source = f"{self.base}/{start.year}/"
        return clip_to_window(decks_to_dataset(frame, self.deck, source), start, end)


class ATCFADeckProvider(_ATCFDeckProvider):
    """ATCF a-decks (forecast aids): ``time`` is the aid's initial time."""

    name = "atcf_adecks"
    store_prefix = "bkr/obs/tc/atcf_adecks_v2.icechunk"
    deck = "a"


class ATCFBDeckProvider(_ATCFDeckProvider):
    """ATCF b-decks (best tracks): ``time`` is the best-track time."""

    name = "atcf_bdecks"
    store_prefix = "bkr/obs/tc/atcf_bdecks_v2.icechunk"
    deck = "b"

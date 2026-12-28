"""US severe-weather reports: SPC tornado, hail and wind reports and NWS Local Storm Reports.

Two point stores, one row per report along a ragged ``time`` dimension (UTC):

``bkr/obs/spc_reports.icechunk`` (:class:`SPCReportsProvider`)
    The Storm Prediction Center severe weather database (SVRGIS), tornado reports from 1950
    and hail and wind reports from 1955 to the last closed year, one calendar year per
    partition. Files are read from ``https://www.spc.noaa.gov/wcm/data/``: the all-years
    tornado file and, for hail and wind, the per-year or per-period files. Rows keep the
    source's fields (``om`` ... ``fc``): start and end points, length (mi), width (yd),
    magnitude, injuries, fatalities, property and crop loss, county FIPS, segment flags.
    ``om``: SPC's text ids of 2020 on (``2401081152-01``) become 2401081152.01.
    ``report_type`` is 0 tornado, 1 hail, 2 wind; ``magnitude`` is the (E)F scale (-9
    unknown), hail size in inches or wind speed in knots by type; ``property_loss`` is a
    1 to 9 dollar band before 1996 and millions of dollars from 1996 on (0 is not zero
    dollars). SPC converted times to CST (``tz`` 3) except GMT ones (``tz`` 9); ``time`` is
    UTC, ``tz`` 3 shifted by six hours. A tornado crossing states is several rows with the
    same ``om`` (see ``ns``, ``sn``, ``sg``; count tornadoes with ``sg`` 1 or -9 not
    counted). Field definitions: https://www.spc.noaa.gov/wcm/data/SPC_severe_database_description.pdf
    The current year's preliminary daily files are not ingested, and partitions of years
    SPC has not closed (no file yet) fail, so run only closed years. Missing end points are 0;
    ``tz`` other than 9 (GMT) is treated as CST, including the few 0 (unknown) and 6.
    GMT reports of 1 January 00:00 to 06:00 UTC fall in the previous year's window.

``bkr/obs/nws_lsr_iem.icechunk`` (:class:`IEMLocalStormReportProvider`)
    NWS Local Storm Reports (flood, hail, wind, tornado, snow, rain, lightning, ...) from
    the Iowa Environmental Mesonet archive, January 2004 on, one month per partition, from
    ``https://mesonet.agron.iastate.edu/cgi-bin/request/gis/lsr.py``. ``magnitude`` is in
    the report type's own unit (hail inches, wind mph, rain and snow inches, flood stage
    feet); NaN when none is given. ``qualifier`` is E estimated, M measured, U unknown.

Licence: SPC data is a NOAA/NWS product in the public domain. The IEM states its
materials "may be used freely by anyone for any lawful purpose" (https://mesonet.agron.iastate.edu/disclaimer.php)
and asks for attribution to the Iowa Environmental Mesonet of Iowa State University, without
warranty of accuracy. No credentials.
"""

from __future__ import annotations

import pathlib
import time
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

SPC_BASE = "https://www.spc.noaa.gov/wcm/data"
IEM_LSR = "https://mesonet.agron.iastate.edu/cgi-bin/request/gis/lsr.py"
#: Rows per zarr chunk along ``time`` (2 MB of float64), fixed when the store is created.
TIME_CHUNK = 262_144
USER_AGENT = "planetary-datasets (storm reports)"
SPC_DOC = f"{SPC_BASE}/SPC_severe_database_description.pdf"
IEM_TERMS = "https://mesonet.agron.iastate.edu/disclaimer.php"

#: First year of each SPC report type, and of the IEM Local Storm Report archive.
SPC_START = pd.Timestamp("1950-01-01")
LSR_START = pd.Timestamp("2004-01-01")

#: How far SPC's CST times lie behind UTC.
SPC_SHIFT = pd.Timedelta(hours=6)
SPC_KINDS = ("torn", "hail", "wind")
#: Column order of the SPC files; older files lack the header and trailing columns.
_SPC_HEAD = (
    "om yr mo dy date time tz st stf stn mag inj fat loss closs slat slon elat elon len wid "
    "ns sn sg f1 f2 f3 f4"
).split()
SPC_COLUMNS = {
    "torn": [*_SPC_HEAD, "fc", "edat", "etime"],
    "hail": [*_SPC_HEAD, "edat", "etime"],
    "wind": [*_SPC_HEAD, "mt", "edat", "etime"],
}
#: Fixed-width text kept per SPC row, and the rest are numbers.
SPC_TEXT = ("st", "mt")
SPC_NUMBERS = (
    "om stf stn mag inj fat loss closs slat slon elat elon len wid ns sn sg f1 f2 f3 f4 fc tz"
).split()
LSR_TEXT = ("WFO TYPECODE TYPETEXT CITY COUNTY STATE SOURCE REMARK UGC UGCNAME QUALIFIER").split()

SPC_NAMES = {
    "om": "om",
    "mag": "magnitude",
    "inj": "injuries",
    "fat": "fatalities",
    "loss": "property_loss",
    "closs": "crop_loss",
    "slat": "start_latitude",
    "slon": "start_longitude",
    "elat": "end_latitude",
    "elon": "end_longitude",
    "len": "length",
    "wid": "width",
    "st": "state",
    "stf": "state_fips",
    "stn": "state_number",
    "mt": "magnitude_type",
}


def _get(url: str, params: dict | None = None, timeout: float = 600, retries: int = 4):
    """GET with a generic User-Agent, retrying 5xx, 429 and transport errors."""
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


def _strings(values) -> np.ndarray:
    text = pd.Series(values, dtype=object).fillna("").astype(str).str.strip()
    return text.mask(text.isin(["None", "nan"]), "").to_numpy(dtype=object)


def _floats(values) -> np.ndarray:
    return pd.to_numeric(pd.Series(values), errors="coerce").to_numpy("float64")


def spc_tornado_file(today: pd.Timestamp | None = None) -> str:
    """Name of SPC's all-years tornado file, ``1950-<last closed year>_torn.csv``.

    The last year is found by asking for the file of each recent year, newest first.
    """
    last = (today or pd.Timestamp.now("UTC")).year
    for year in range(last, 2023, -1):
        name = f"1950-{year}_torn.csv"
        response = requests.head(
            f"{SPC_BASE}/{name}", headers={"User-Agent": USER_AGENT}, timeout=60
        )
        if response.status_code == 200 and "html" not in response.headers.get("content-type", ""):
            return name
    raise RuntimeError("no SPC all-years tornado file found")


def _event_numbers(values: pd.Series) -> pd.Series:
    """The ``om`` event number as a number.

    From about 2020 SPC's ids are text such as ``2401081152-01`` (``yymmddhhmm`` of the
    report and a two-digit sequence). They become ``2401081152.01``: ten digits, then the
    sequence as hundredths (at most 60 so far), exactly recoverable as
    ``f"{int(om)}-{round(om % 1 * 100):02d}"``.
    """
    parts = values.astype(str).str.extract(r"^\s*(\d+)-(\d+)\s*$")
    coded = (
        pd.to_numeric(parts[0], errors="coerce") + pd.to_numeric(parts[1], errors="coerce") / 100
    )
    return coded.where(coded.notna(), pd.to_numeric(values, errors="coerce"))


def spc_file(kind: str, year: int) -> str:
    """The SPC file name holding ``kind`` reports of ``year`` (tornadoes: one file)."""
    if kind == "torn":
        return spc_tornado_file()
    if year >= 2008:
        return f"{year}_{kind}.csv"
    if year >= 2005:
        return f"2005-2007_{kind}.csv"
    if year >= 2000:
        return f"2000-2004_{kind}.csv"
    if year >= 1960:
        decade = str(year)[2]
        return f"{decade}0-{decade}9_{kind}.csv"
    return f"55-59_{kind}.csv"


def read_spc_csv(path: str | pathlib.Path, kind: str) -> pd.DataFrame:
    """Read an SPC file, with or without its header line, as strings."""
    columns = SPC_COLUMNS[kind]
    frame = pd.read_csv(path, header=None, dtype=str, keep_default_na=False)
    if len(frame) and frame.iloc[0, 0].strip() == "om":
        frame = frame.iloc[1:]
    frame = frame.iloc[:, : len(columns)]
    frame.columns = columns[: frame.shape[1]]
    for name in columns:
        if name not in frame:
            frame[name] = ""
    return frame.reset_index(drop=True)


def spc_to_dataset(
    frames: dict[str, pd.DataFrame], year: int, window: tuple | None = None
) -> xr.Dataset:
    """Shape the year's tornado, hail and wind rows into the store's layout, in UTC.

    Without ``window`` the rows are those SPC dated ``year``. With a ``(start, end)`` UTC
    window every row of ``frames`` is converted and the ones falling inside it are kept,
    so GMT-stamped reports of the first hours of January (which SPC files under the new
    year) land in the previous year's partition, with the CST ones.
    """
    parts = []
    for code, kind in enumerate(SPC_KINDS):
        frame = frames.get(kind)
        if frame is None or frame.empty:
            continue
        if window is None:
            frame = frame[pd.to_numeric(frame["yr"], errors="coerce") == year]
        frame = frame.copy()
        frame["report_type"] = code
        parts.append(frame)
    if not parts:
        raise ValueError(f"no SPC reports for {year}")
    df = pd.concat(parts, ignore_index=True)
    for name in dict.fromkeys(c for cols in SPC_COLUMNS.values() for c in cols):
        if name not in df:
            df[name] = ""
    local = pd.to_datetime(df["date"] + " " + df["time"], errors="coerce")
    tz = pd.to_numeric(df["tz"], errors="coerce")
    utc = local + pd.to_timedelta(np.where(tz == 9, 0, SPC_SHIFT / pd.Timedelta(hours=1)), unit="h")
    ok = utc.notna()
    if (~ok).any():
        logger.warning(f"spc: {int((~ok).sum())} rows without a parsable date/time dropped")
    if window is not None:
        ok &= (utc >= window[0]) & (utc < window[1])
    df, utc = df[ok], utc[ok]
    if df.empty:
        raise ValueError(f"no SPC reports for {year}")
    order = np.argsort(utc.to_numpy("datetime64[ns]"), kind="stable")
    data = {"report_type": ("time", df["report_type"].to_numpy("int8")[order])}
    df["om"] = _event_numbers(df["om"])
    for name in SPC_NUMBERS:
        data[SPC_NAMES.get(name, name)] = ("time", _floats(df[name])[order])
    for name in SPC_TEXT:
        data[SPC_NAMES.get(name, name)] = ("time", _strings(df[name])[order])
    for name in ("edat", "etime"):
        data[name] = ("time", _strings(df[name])[order])
    ds = xr.Dataset(
        data,
        coords={"time": ("time", utc.to_numpy("datetime64[ns]")[order])},
        attrs={
            "source": "NOAA Storm Prediction Center severe weather database (SVRGIS)",
            "source_url": "https://www.spc.noaa.gov/wcm/",
            "documentation": SPC_DOC,
            "license": "Public domain (US Government, NOAA/NWS data)",
            "attribution": "NOAA/NWS Storm Prediction Center, https://www.spc.noaa.gov/wcm/",
            "licence_caveat": "Reports are revised after the season; not warranted by NOAA",
            "report_type": "0 tornado, 1 hail, 2 wind",
            "time_note": "UTC; SPC's tz 3 (CST) times shifted by 6 h",
        },
    )
    for name, unit in (("length", "mile"), ("width", "yard")):
        ds[name].attrs["units"] = unit
    for name in ("start", "end"):
        ds[f"{name}_latitude"].attrs["units"] = "degrees_north"
        ds[f"{name}_longitude"].attrs["units"] = "degrees_east"
    return ds


class SPCReportsProvider(PointObservationProvider):
    """SPC tornado, hail and wind reports, one SPC calendar year per partition."""

    name = "spc_reports"
    append_dim = "time"
    store_prefix = "bkr/obs/spc_reports.icechunk"
    partition_freq = "YS"
    chunk_rows = TIME_CHUNK
    align_chunks = True

    def partition_bounds(self, it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The window of a year's reports, shifted six hours later.

        SPC dates reports in CST, so a report of 31 December evening is stamped (UTC) in
        January of the next year; an unshifted window would find those and treat the next
        year as already ingested.
        """
        start, end = super().partition_bounds(it)
        return start + SPC_SHIFT, end + SPC_SHIFT

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the files holding the year's reports and its neighbours' (GMT spill-over).

        Reports of the first hours of January stamped GMT are filed by SPC under the new
        year but belong to this partition's window, so the neighbouring years' files are
        fetched too; a neighbour that is not published (the year after the current one)
        is skipped, the partition's own year must be there.
        """
        year = pd.Timestamp(it).year
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("spc")
        dest_dir.mkdir(parents=True, exist_ok=True)
        paths = []
        for kind in SPC_KINDS:
            names = {}
            for y in (year - 1, year, year + 1):
                if kind != "torn" and y < 1955:
                    continue
                names.setdefault(spc_file(kind, y), y)
            for name, y in names.items():
                dest = dest_dir / f"{kind}__{name}"
                response = _get(f"{SPC_BASE}/{name}")
                ok = response.status_code == 200 and not response.content.lstrip().startswith(b"<")
                if not ok:
                    if y == year or kind == "torn":
                        raise RuntimeError(
                            f"SPC file {name} not available (HTTP {response.status_code})"
                        )
                    continue
                dest.write_bytes(response.content)
                paths.append(str(dest))
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The year's reports across the three types, with times in UTC."""
        frames = {}
        for path in input_files:
            for kind in SPC_KINDS:
                if pathlib.Path(path).name.startswith(f"{kind}__"):
                    frames.setdefault(kind, []).append(read_spc_csv(path, kind))
        frames = {kind: pd.concat(parts, ignore_index=True) for kind, parts in frames.items()}
        ds = spc_to_dataset(frames, pd.Timestamp(it).year, self.partition_bounds(it))
        return ds.chunk({"time": min(200_000, max(1, ds.sizes["time"]))})


def read_lsr_csv(path: str | pathlib.Path) -> pd.DataFrame:
    """Read an IEM Local Storm Report CSV as strings; an empty frame for no rows."""
    text = pathlib.Path(path).read_text(errors="replace")
    if not text.strip() or text.startswith("ERROR"):
        return pd.DataFrame()
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def lsr_to_dataset(df: pd.DataFrame) -> xr.Dataset:
    """Shape IEM Local Storm Report rows into the store's layout."""
    df = df[df["VALID"].str.len() > 0]
    times = pd.to_datetime(df["VALID"], format="%Y%m%d%H%M")
    order = np.argsort(times.to_numpy("datetime64[ns]"), kind="stable")
    data = {
        "latitude": _floats(df["LAT"]).astype("float64"),
        "longitude": _floats(df["LON"]).astype("float64"),
        "magnitude": _floats(df["MAG"]).astype("float32"),
    }
    for name in LSR_TEXT:
        data[name.lower()] = _strings(df[name])
    ds = xr.Dataset(
        {k: ("time", v[order]) for k, v in data.items()},
        coords={"time": ("time", times.to_numpy("datetime64[ns]")[order])},
        attrs={
            "source": "Iowa Environmental Mesonet archive of NWS Local Storm Reports",
            "source_url": IEM_LSR,
            "license": (
                "Public domain (US Government NWS data), redistributed by the IEM, whose "
                "materials 'may be used freely by anyone for any lawful purpose'"
            ),
            "terms_url": IEM_TERMS,
            "attribution": "Iowa Environmental Mesonet of Iowa State University, NWS LSRs",
            "licence_caveat": "IEM disclaims any warranty of accuracy",
            "magnitude_note": "unit depends on type (hail in, wind mph, rain/snow in, flood ft)",
        },
    )
    ds["latitude"].attrs["units"] = "degrees_north"
    ds["longitude"].attrs["units"] = "degrees_east"
    return ds


class IEMLocalStormReportProvider(PointObservationProvider):
    """NWS Local Storm Reports from the IEM archive, one month per partition."""

    name = "nws_lsr_iem"
    append_dim = "time"
    store_prefix = "bkr/obs/nws_lsr_iem.icechunk"
    partition_freq = "MS"
    chunk_rows = TIME_CHUNK
    align_chunks = True

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the month; ``[]`` when the archive holds nothing for it."""
        start, end = self.partition_bounds(it)
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("lsr")
        dest = dest_dir / f"nws_lsr_iem_{start:%Y%m}.csv"
        lines: list[str] = []
        # One request per week: IEM drops long month-sized queries on its older years.
        for lo in pd.date_range(start, end, freq="7D", inclusive="left"):
            # IEM's ets is inclusive, so stop a minute short and keep the windows disjoint.
            hi = min(lo + pd.Timedelta(days=7), end) - pd.Timedelta(minutes=1)
            params = {"sts": f"{lo:%Y-%m-%dT%H:%MZ}", "ets": f"{hi:%Y-%m-%dT%H:%MZ}", "fmt": "csv"}
            response = _get(IEM_LSR, params)
            if response.status_code != 200 or response.text.startswith("ERROR"):
                raise RuntimeError(f"IEM refused {lo:%Y-%m-%d}: {response.text[:200]}")
            rows = response.text.splitlines()
            lines.extend(rows if not lines else rows[1:])
        text = "\n".join(lines) + "\n"
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(text)
        if len(lines) < 2:
            logger.info(f"IEM holds no Local Storm Reports for {start:%Y-%m}")
            return []
        return [str(dest)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The month's reports, clipped to the partition window."""
        frames = [f for f in (read_lsr_csv(path) for path in input_files) if not f.empty]
        if not frames:
            raise ValueError(f"{input_files} hold no Local Storm Reports")
        start, end = self.partition_bounds(it)
        ds = clip_to_window(lsr_to_dataset(pd.concat(frames, ignore_index=True)), start, end)
        return ds.chunk({"time": min(200_000, max(1, ds.sizes["time"]))})

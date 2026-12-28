"""California ISO (CAISO) system load and generation fuel mix.

Two stores, both free of any key or registration:

* ``bkr/obs/grid/caiso_load.icechunk``: hourly actual load per transmission access charge (TAC)
  area (``CA ISO-TAC`` is the whole ISO), from the OASIS ``SLD_FCST`` report with
  ``market_run_id=ACTUAL``. ``time`` is the UTC start of the hour. One partition per month.
* ``bkr/obs/grid/caiso_fuelmix.icechunk``: 5-minute generation by fuel from the "Today's
  Outlook" history files (``outlook/history/<YYYYMMDD>/fuelsource.csv``, from 2019-01-01).
  The files label rows with the Pacific wall clock on a fixed 288-row grid; labels that
  are nonexistent or repeated on the two clock-change days are dropped, not guessed.
  One partition per day.

Terms: https://www.caiso.com/privacy-terms-of-use ("may be used by you provided that you
keep intact all copyright, trademark and other proprietary notices and that you credit the
California ISO when using such materials and/or information").

Environment: none.
"""

from __future__ import annotations

import io
import pathlib
import time as _time
import zipfile

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider

OASIS_URL = "http://oasis.caiso.com/oasisapi/SingleZip"
OUTLOOK_URL = "https://www.caiso.com/outlook/history/{day:%Y%m%d}/fuelsource.csv"
SOURCE_URL = "https://www.caiso.com/"
TERMS_URL = "https://www.caiso.com/privacy-terms-of-use"
LICENSE_TEXT = (
    "Most of the materials and information contained on this Website and the California ISO "
    "mobile application were generated, compiled or assembled from materials and information "
    "that are freely available for public use consistent with the general policies of the "
    "Public Records Act (California Government Code section 6250, et seq.), as provided by "
    "California Public Utilities Code section 345.5, and may be used by you provided that you "
    "keep intact all copyright, trademark and other proprietary notices and that you credit "
    "the California ISO when using such materials and/or information."
)
ATTRIBUTION = "Source: California ISO (CAISO)"
USER_AGENT = "Mozilla/5.0 (compatible; planetary-datasets grid-caiso)"
LOAD_FIRST_MONTH = "2015-01-01"
FUEL_FIRST_DAY = "2019-01-01"
OASIS_PAUSE_S = 6.0  # OASIS answers 429 to more than one request per five seconds

#: TAC areas kept; ``CA ISO-TAC`` is the ISO total, the others are its utilities' areas.
ZONES = ("CA ISO-TAC", "PGE-TAC", "SCE-TAC", "SDGE-TAC", "VEA-TAC")
FUELS = (
    "solar", "wind", "geothermal", "biomass", "biogas", "small_hydro", "coal", "nuclear",
    "natural_gas", "large_hydro", "batteries", "imports", "other",
)  # fmt: skip


def attrs(title: str) -> dict:
    """Store attributes carrying the licence text and credit."""
    return {
        "title": title,
        "source": "California Independent System Operator",
        "source_url": SOURCE_URL,
        "license": LICENSE_TEXT,
        "license_url": TERMS_URL,
        "attribution": ATTRIBUTION,
        "citation": ATTRIBUTION,
    }


def get(url: str, params: dict | None = None, retries: int = 5, timeout: float = 120.0):
    """GET with retries; a 404 returns None, anything else that fails raises."""
    import requests

    last: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(
                url, params=params, timeout=timeout, headers={"User-Agent": USER_AGENT}
            )
            if r.status_code == 404:
                return None
            if r.status_code == 429:
                _time.sleep(OASIS_PAUSE_S * attempt)
                continue
            r.raise_for_status()
            return r
        except requests.RequestException as exc:
            last = exc
            _time.sleep(5 * attempt)
    raise RuntimeError(f"{retries} attempts failed for {url}: {last}")


def parse_load(text: str, start: pd.Timestamp, end: pd.Timestamp) -> xr.Dataset:
    """Pivot an OASIS ``SLD_FCST`` csv to ``time`` x ``zone`` on ``[start, end)`` hourly."""
    df = pd.read_csv(io.StringIO(text), usecols=["INTERVALSTARTTIME_GMT", "TAC_AREA_NAME", "MW"])
    df = df[df["TAC_AREA_NAME"].isin(ZONES)]
    df["time"] = pd.to_datetime(df["INTERVALSTARTTIME_GMT"], utc=True).dt.tz_localize(None)
    df = df.drop_duplicates(["TAC_AREA_NAME", "time"], keep="last")
    times = pd.date_range(start, end, freq="h", inclusive="left")
    ti = ((df["time"] - start) // pd.Timedelta(1, "h")).to_numpy()
    keep = (ti >= 0) & (ti < len(times))
    zi = df["TAC_AREA_NAME"].map({z: i for i, z in enumerate(ZONES)}).to_numpy()
    array = np.full((len(times), len(ZONES)), np.nan, dtype="float32")
    array[ti[keep], zi[keep]] = df["MW"].to_numpy(dtype="float32")[keep]
    return xr.Dataset(
        {
            "load": (
                ("time", "zone"),
                array,
                {"units": "MW", "long_name": "actual hourly integrated load"},
            )
        },
        coords={
            "time": times.to_numpy(dtype="datetime64[ns]"),
            "zone": np.array(ZONES, dtype="<U16"),
        },
        attrs=attrs("CAISO actual hourly load by TAC area (OASIS SLD_FCST ACTUAL)"),
    )


def parse_fuel(text: str, day: pd.Timestamp) -> xr.Dataset:
    """Pivot one outlook ``fuelsource.csv`` to ``time`` (UTC, 5 min) x ``fuel``."""
    df = pd.read_csv(io.StringIO(text))
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]
    local = day.normalize() + pd.to_timedelta(df["time"].str.strip() + ":00")
    stamps = local.dt.tz_localize("America/Los_Angeles", ambiguous="NaT", nonexistent="NaT")
    ok = stamps.notna().to_numpy()
    if not ok.all():
        logger.warning(
            f"caiso fuel mix {day:%Y-%m-%d}: dropped {int((~ok).sum())} clock-change labels"
        )
    df, stamps = df[ok], stamps[ok]
    # Unrecognised fuels would widen the axis and break appends; missing ones are NaN.
    extra = sorted(set(df.columns) - {"time", *FUELS})
    if extra:
        logger.warning(f"caiso fuel mix {day:%Y-%m-%d}: ignoring unknown column(s) {extra}")
    utc = stamps.dt.tz_convert("UTC").dt.tz_localize(None)
    array = np.full((len(df), len(FUELS)), np.nan, dtype="float32")
    for j, fuel in enumerate(FUELS):
        if fuel in df:
            array[:, j] = pd.to_numeric(df[fuel], errors="coerce").to_numpy(dtype="float32")
    ds = xr.Dataset(
        {"generation": (("time", "fuel"), array, {"units": "MW"})},
        coords={
            "time": utc.to_numpy(dtype="datetime64[ns]"),
            "fuel": np.array(FUELS, dtype="<U16"),
        },
        attrs=attrs("CAISO generation by fuel, 5-minute (Today's Outlook history)")
        | {"time_convention": "UTC, from the file's Pacific wall-clock label (interval start)"},
    )
    return ds.sortby("time")


class CaisoLoadProvider(BaseProvider):
    """CAISO hourly actual load by TAC area, one partition per month."""

    name = "grid-caiso-load"
    store_prefix = "bkr/obs/grid/caiso_load.icechunk"
    append_dim = "time"
    alignment_coords = ("zone",)

    @staticmethod
    def window(it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The month ``it`` falls in, as ``[start, end)``."""
        start = pd.Timestamp(it).tz_localize(None) if pd.Timestamp(it).tzinfo else pd.Timestamp(it)
        start = start.normalize().replace(day=1)
        return start, start + pd.offsets.MonthBegin(1)

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the month's report; [] when OASIS has nothing yet."""
        start, end = self.window(it)
        if end > pd.Timestamp.now("UTC").tz_localize(None):
            logger.info(f"{self.name}: {start:%Y-%m} not complete yet")
            return []
        # OASIS refuses a window of 31 days or more, so a month is fetched in two halves.
        middle = start + pd.Timedelta(15, "D")
        texts = []
        for lo, hi in ((start, middle), (middle, end)):
            params = {
                "queryname": "SLD_FCST",
                "market_run_id": "ACTUAL",
                "startdatetime": f"{lo:%Y%m%dT%H:%M}-0000",
                "enddatetime": f"{hi:%Y%m%dT%H:%M}-0000",
                "version": "1",
                "resultformat": "6",
            }
            _time.sleep(OASIS_PAUSE_S)
            response = get(OASIS_URL, params)
            if response is None:
                return []
            with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
                names = archive.namelist()
                if not names or not names[0].endswith(".csv"):
                    raise RuntimeError(f"{self.name}: OASIS returned {names} for {lo} .. {hi}")
                texts.append(archive.read(names[0]).decode("utf-8"))
        text = texts[0] + "".join(t.split("\n", 1)[1] for t in texts[1:])
        path = pathlib.Path(temp_dir) / f"load_{start:%Y%m}.csv"
        path.write_text(text)
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs):
        """Pivot the month's report to ``time`` x ``zone``."""
        start, end = self.window(it)
        ds = parse_load(pathlib.Path(input_files[0]).read_text(), start, end)
        if not np.isfinite(ds["load"].values).any():
            raise RuntimeError(f"{self.name}: no load rows for {start:%Y-%m}")
        return ds


class CaisoFuelMixProvider(BaseProvider):
    """CAISO 5-minute generation by fuel, one partition per day (UTC)."""

    name = "grid-caiso-fuelmix"
    store_prefix = "bkr/obs/grid/caiso_fuelmix.icechunk"
    append_dim = "time"
    alignment_coords = ("fuel",)

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the Pacific-date file(s) a UTC day needs; [] when not yet published."""
        day = pd.Timestamp(it).tz_localize(None) if pd.Timestamp(it).tzinfo else pd.Timestamp(it)
        day = day.normalize()
        # The Pacific-date file for this UTC day is only complete once that local day is over.
        if pd.Timestamp.now("UTC").tz_localize(None) < day + pd.Timedelta(1, "D") + pd.Timedelta(
            10, "h"
        ):
            logger.info(f"{self.name}: {day:%Y-%m-%d} not complete yet")
            return []
        paths = []
        for local_day in (day - pd.Timedelta(1, "D"), day):
            response = get(OUTLOOK_URL.format(day=local_day))
            if response is None or not response.text.startswith("Time,"):
                continue
            path = pathlib.Path(temp_dir) / f"fuel_{local_day:%Y%m%d}.csv"
            path.write_text(response.text)
            paths.append(str(path))
        if not any(p.endswith(f"fuel_{day:%Y%m%d}.csv") for p in paths):
            return []
        return paths

    def process(self, input_files, it, temp_dir=None, **kwargs):
        """Merge the files and clip to the UTC day ``it``."""
        day = pd.Timestamp(it).normalize()
        parts = []
        for p in input_files:
            local_day = pd.Timestamp(pathlib.Path(p).stem.split("_")[1])
            parts.append(parse_fuel(pathlib.Path(p).read_text(), local_day))
        ds = xr.concat(parts, "time").sortby("time")
        _, keep = np.unique(ds["time"].values, return_index=True)
        ds = ds.isel(time=keep)
        stamps = ds["time"].values
        lo, hi = np.datetime64(day, "ns"), np.datetime64(day + pd.Timedelta(1, "D"), "ns")
        ds = ds.isel(time=np.flatnonzero((stamps >= lo) & (stamps < hi)))
        if ds.sizes["time"] == 0:
            raise RuntimeError(f"{self.name}: no rows in {day:%Y-%m-%d}")
        return ds

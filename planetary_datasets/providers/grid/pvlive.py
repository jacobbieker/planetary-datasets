"""Sheffield Solar PV_Live: GB solar PV outturn estimates, national, DNO region and GSP.

Half-hourly estimates of grid-connected PV generation for Great Britain from the University of
Sheffield's public PV_Live API (no key): the national total (gsp 0), the 14 DNO licence areas
(PES regions) and ~334 grid supply points (GSPs). The service is research output, so this
store is an **opt-in research dataset**: it has no default schedule and is kept out of default
readers. Its licence is stated on the live pages as CC BY 4.0, next to the disclaimer "This is
live research ... the estimate may be inaccurate. This site may change, move or disappear
without notice.".

Store layout: ``time`` (start of the half hour, UTC) x ``region`` (``national``, ``pes_<id>``,
``gsp_<id>``). The API labels each value with the *end* of its half hour; one half hour is
subtracted. A partition is one calendar year (the API caps a request at 366 days); a year is
ingested only once it has ended, unless ``span_months`` is lowered for a manual top-up. Regions
that did not exist yet are NaN. PV_Live re-estimates past values; the store keeps what was
served when the year was ingested. About one request per region per year, spaced politely.

Environment: none.
"""

from __future__ import annotations

import json
import pathlib
import time as _time

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider

API = "https://api.pvlive.uk/pvlive/api/v4"
SOURCE_URL = "https://www.solar.sheffield.ac.uk/pvlive/"
LICENSE_URL = "https://api.pvlive.uk/tandc"
LICENSE_TEXT = (
    "PV_Live by Sheffield Solar is licensed under CC BY 4.0 "
    "(http://creativecommons.org/licenses/by/4.0/). Disclaimer: This is live research. "
    "Sheffield Solar is developing the live PV data feeds, methodology, software, presentation "
    "etc and as such the estimate may be inaccurate. This site may change, move or disappear "
    "without notice. (Sheffield Solar PV_Live Terms & Conditions, https://api.pvlive.uk/tandc)"
)
ATTRIBUTION = (
    "PV_Live by Sheffield Solar, University of Sheffield "
    "(https://www.solar.sheffield.ac.uk/pvlive/), CC BY 4.0; raw PV generation data from "
    "PassivSystems; developed in collaboration with NESO"
)
CAVEAT = (
    "Research opt-in dataset: the provider describes PV_Live as live research whose estimates may "
    "be inaccurate and whose service may change or disappear; not part of default readers "
    "or schedules."
)
USER_AGENT = "planetary-datasets (pvlive)"
FIRST_YEAR = "2010-01-01"
REQUEST_GAP = 1.0

PES_IDS = tuple(range(10, 24))
GSP_IDS = (
    1, 2, 3, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28,
    29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52,
    54, 55, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 76, 77, 78,
    79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100,
    101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115, 116, 117, 118,
    119, 120, 121, 123, 124, 125, 126, 127, 128, 129, 130, 131, 132, 133, 134, 135, 136, 137,
    138, 141, 142, 144, 145, 146, 147, 148, 149, 150, 151, 152, 153, 154, 155, 156, 159, 160,
    161, 162, 164, 165, 166, 167, 168, 169, 170, 171, 172, 173, 174, 175, 176, 177, 178, 179,
    180, 181, 182, 183, 184, 185, 186, 187, 188, 189, 190, 191, 192, 193, 194, 195, 196, 197,
    198, 199, 200, 201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 211, 212, 213, 214, 215,
    216, 217, 218, 219, 220, 221, 222, 223, 224, 226, 227, 228, 229, 230, 231, 232, 233, 234,
    235, 236, 237, 238, 239, 240, 241, 242, 243, 244, 245, 246, 247, 248, 249, 250, 251, 252,
    253, 254, 255, 256, 258, 259, 260, 261, 262, 263, 264, 265, 266, 267, 268, 269, 270, 271,
    272, 273, 274, 275, 276, 277, 278, 279, 280, 281, 282, 283, 284, 285, 286, 287, 288, 289,
    290, 291, 292, 293, 294, 295, 296, 297, 298, 299, 300, 301, 302, 303, 304, 305, 306, 307,
    308, 309, 311, 312, 313, 314, 315, 316, 317, 318, 319, 320, 321, 322, 323, 324, 325, 326,
    327, 328, 329, 330, 331, 332, 333, 334, 335, 336, 337, 338, 339, 340, 341, 342, 343, 344,
    345, 346, 347, 348, 349, 350, 351,
)  # fmt: skip
REGIONS = ("national", *(f"pes_{i}" for i in PES_IDS), *(f"gsp_{i}" for i in GSP_IDS))

#: API field -> stored variable.
FIELDS = {
    "generation_mw": "generation_mw",
    "installedcapacity_mwp": "installed_capacity_mwp",
    "capacity_mwp": "effective_capacity_mwp",
    "lcl_mw": "lcl_mw",
    "ucl_mw": "ucl_mw",
    "uncertainty_MW": "uncertainty_mw",
}
UNITS = {
    "generation_mw": "MW",
    "installed_capacity_mwp": "MWp",
    "effective_capacity_mwp": "MWp",
    "lcl_mw": "MW",
    "ucl_mw": "MW",
    "uncertainty_mw": "MW",
}
HALF_HOUR = pd.Timedelta(30, "min")


class IncompleteYearError(RuntimeError):
    """The year has not ended, or the national series stops short of it."""


def region_path(region: str) -> str:
    """API path for a region key: ``national`` -> gsp/0, ``pes_10`` -> pes/10."""
    if region == "national":
        return "gsp/0"
    level, ident = region.split("_")
    return f"{level}/{ident}"


def get_json(path: str, params: dict | None = None, retries: int = 5, timeout: float = 90.0):
    """GET an API path as JSON; 429 and 5xx back off, others raise."""
    import requests

    last: Exception | None = None
    for attempt in range(1, retries + 1):
        _time.sleep(REQUEST_GAP)
        try:
            response = requests.get(
                f"{API}/{path}",
                params=params,
                timeout=timeout,
                headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
            )
            if response.status_code in (429, 500, 502, 503, 504):
                last = RuntimeError(f"HTTP {response.status_code}")
                _time.sleep(30 * attempt)
                continue
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            last = exc
            _time.sleep(10 * attempt)
    raise RuntimeError(f"{retries} attempts failed for {path} {params}: {last}")


def rows_to_frame(payload: dict) -> pd.DataFrame:
    """One region's response as rows of ``time`` (half-hour start, UTC) and the stored variables."""
    meta, data = payload["meta"], payload["data"]
    if not data:
        return pd.DataFrame(columns=["time", *FIELDS.values()])
    df = pd.DataFrame(data, columns=meta)
    out = pd.DataFrame(
        {"time": pd.to_datetime(df["datetime_gmt"], utc=True).dt.tz_localize(None) - HALF_HOUR}
    )
    for field, name in FIELDS.items():
        out[name] = (
            pd.to_numeric(df[field], errors="coerce").astype("float32") if field in df else np.nan
        )
    return out


def to_dataset(
    frames: dict[str, pd.DataFrame], start: pd.Timestamp, end: pd.Timestamp, names: dict[str, str]
) -> xr.Dataset:
    """Place per-region frames on the ``time`` x ``region`` half-hourly axis ``[start, end)``."""
    times = pd.date_range(start, end, freq="30min", inclusive="left")
    arrays = {
        n: np.full((len(times), len(REGIONS)), np.nan, dtype="float32") for n in FIELDS.values()
    }
    for j, region in enumerate(REGIONS):
        df = frames.get(region)
        if df is None or df.empty:
            continue
        df = df[(df["time"] >= start) & (df["time"] < end)].drop_duplicates("time", keep="last")
        ti = ((df["time"] - start) // HALF_HOUR).to_numpy()
        for name, array in arrays.items():
            array[ti, j] = df[name].to_numpy(dtype="float32")
    return xr.Dataset(
        {n: (("time", "region"), a, {"units": UNITS[n]}) for n, a in arrays.items()},
        coords={
            "time": times.to_numpy(dtype="datetime64[ns]"),
            "region": np.array(REGIONS, dtype="<U12"),
            "level": ("region", np.array([r.split("_")[0] for r in REGIONS], dtype="<U8")),
            "region_name": ("region", np.array([names.get(r, "") for r in REGIONS], dtype="<U40")),
        },
        attrs={
            "title": (
                "Sheffield Solar PV_Live GB solar PV outturn estimates (national, DNO region, GSP)"
            ),
            "source": "University of Sheffield, Sheffield Solar PV_Live API",
            "source_url": SOURCE_URL,
            "license": LICENSE_TEXT,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION,
            "citation": ATTRIBUTION,
            "research_opt_in": "true",
            "caveat": CAVEAT,
            "time_convention": (
                "start of the half hour, UTC (the API labels the end of the half hour)"
            ),
            "revisions": (
                "PV_Live re-estimates past values; this store keeps the values as first ingested"
            ),
        },
    )


class PVLiveProvider(BaseProvider):
    """PV_Live half-hourly PV outturn per region, one partition per calendar year (opt-in)."""

    name = "grid-pvlive"
    store_prefix = "bkr/obs/grid/pvlive.icechunk"
    append_dim = "time"
    alignment_coords = ("region",)
    partition_freq = "YS"

    #: Months a partition spans from its start; lower it for a manual top-up of a young year.
    span_months = 12

    def window(self, it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The partition ``it`` opens, as ``[start, end)``."""
        t = pd.Timestamp(it)
        start = (t.tz_localize(None) if t.tzinfo else t).normalize()
        if self.span_months == 12:
            start = start.replace(month=1, day=1)
        return start, start + pd.DateOffset(months=self.span_months)

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download every region's series for the window into ``temp_dir``; [] if none exists."""
        start, end = self.window(it)
        if end > pd.Timestamp.now() or end <= pd.Timestamp(FIRST_YEAR):
            logger.info(f"{self.name}: window {start:%Y-%m-%d} not ended or before history")
            return []
        params = {
            "start": f"{start + HALF_HOUR:%Y-%m-%dT%H:%M:%SZ}",
            "end": f"{end:%Y-%m-%dT%H:%M:%SZ}",
            "extra_fields": ",".join(f for f in FIELDS if f != "generation_mw"),
        }
        temp = pathlib.Path(temp_dir)
        paths = []
        for region in REGIONS:
            payload = get_json(region_path(region), params)
            if region == "national" and not payload["data"]:
                return []
            dest = temp / f"{region}.json"
            dest.write_text(json.dumps(payload))
            paths.append(str(dest))
        for kind in ("gsp_list", "pes_list"):
            dest = temp / f"{kind}.json"
            dest.write_text(json.dumps(get_json(kind)))
            paths.append(str(dest))
        return paths

    def process(self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs):
        """Assemble the window; raise if the national series is not complete."""
        start, end = self.window(it)
        frames, names = {}, {}
        for p in map(pathlib.Path, input_files):
            payload = json.loads(p.read_text())
            if p.stem in ("gsp_list", "pes_list"):
                for row in payload["data"]:
                    if p.stem == "gsp_list":
                        names["national" if row[0] == 0 else f"gsp_{row[0]}"] = row[1]
                    else:
                        names[f"pes_{row[0]}"] = row[2]
            else:
                frames[p.stem] = rows_to_frame(payload)
        ds = to_dataset(frames, start, end, names)
        present = ds["generation_mw"].sel(region="national").notnull().values
        first = int(np.argmax(present)) if present.any() else len(present)
        if not present.any() or not present[first:].all():
            raise IncompleteYearError(
                f"{self.name}: national series has gaps or stops short in "
                f"{start:%Y-%m-%d}..{end:%Y-%m-%d}"
            )
        return ds

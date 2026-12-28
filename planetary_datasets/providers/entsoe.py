"""ENTSO-E Transparency Platform: European load, generation, prices and cross-border flows.

Source: the Transparency Platform REST API (``https://web-api.tp.entsoe.eu/api``), which
needs a free security token (see :func:`read_api_key`). Documents are XML
(``Publication_MarketDocument`` and friends); :func:`parse_document` turns one into rows.

Licence. The Terms of Use (https://transparencyplatform.zendesk.com/hc/en-us/articles/40921911218961,
clause 3.1) require the user to "mention the ENTSO-E Transparency Platform as the source of
publication of the data" and to "not cause prejudice to the copyright or related right on a
Transparency Platform Data, which may be owned by the concerned Primary Owner of Data";
"as a facilitation ... ENTSO-E publishes ... the list of the Transparency Platform Data
which can be freely re-used with no need to seek for the prior agreement of the respective
Primary Owner of Data". That list (``231018_List_of_Data_available_for_reuse.pdf``, last
modified 18 October 2023) states the listed data is published "under a Creative Commons
Attribution 4.0 International License (CC-BY 4.0). Data Users may freely copy,
redistribute, and adapt the listed data for any purpose, by giving appropriate credit
(attribution) to its source and indicating if they have made any changes", excluding data
from Moldova and Turkey, Ukraine and BritNed items 24, 26, 29, 30, 32, 33, 34 and 35 (balancing
items, not 6.1.B or 12.1.G), and
data provided by the interconnectors IFA and Nemo Link.

Of the datasets here only the day-ahead load forecast (6.1.B) and the physical flows
(12.1.G) are on that list. Actual load (6.1.A), actual generation per type (16.1.B&C),
wind and solar forecasts (14.1.D), installed capacity (14.1.A) and day-ahead prices (12.1.D)
are not, so reuse beyond the Terms of Use is not clearly allowed: those are research
opt-in. A provider for one of them refuses to run unless built with ``allow_research=True``
or ``ENTSOE_ALLOW_RESEARCH=1``. Moldova and Turkey are not in the zone table, Ukraine rows
are left out of the open datasets, and flows on the France-GB and Belgium-GB borders (IFA,
Nemo Link) are not fetched.

Store ``bkr/obs/grid/entsoe.icechunk``, one Zarr group per dataset, UTC naive ``time`` on a
15-minute grid (coarser upstream steps repeat across their slots; where a zone publishes
both 15 and 60 minute series the 15 minute one wins)::

    load_actual             6.1.A     (time, zone)
    load_forecast_da        6.1.B     (time, zone)
    generation_actual       16.1.B&C  (time, zone, psr_type)   generation, consumption
    generation_forecast_da  14.1.D    (time, zone, psr_type)   wind and solar
    installed_capacity      14.1.A    (time, zone, psr_type)   one step per year (Jan 1)
    flows                   12.1.G    (time, zone, to_zone)    zone -> to_zone
    prices_da               12.1.D    (time, zone)             per MWh, ISO currency per value in ``currency``

Values are MW (prices: currency per MWh), float32. Daily windows are written only once
complete upstream (see :meth:`EntsoeProvider.is_complete`).
"""

from __future__ import annotations

import io
import os
import pathlib
import re
import stat
import threading
import time
from concurrent.futures import ThreadPoolExecutor
import zipfile
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple
from xml.etree import ElementTree as ET

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.store import existing_times
from planetary_datasets.config import MissingCredential

API_URL = "https://web-api.tp.entsoe.eu/api"
USER_AGENT = "planetary-datasets (entsoe)"
KEY_ENV = "ENTSOE_API_KEY"
KEY_FILE = pathlib.Path("~/.config/pd-ingest/entsoe_api_key")
ALLOW_RESEARCH_ENV = "ENTSOE_ALLOW_RESEARCH"
TERMS_URL = "https://transparencyplatform.zendesk.com/hc/en-us/articles/40921911218961"
ATTRIBUTION = "ENTSO-E Transparency Platform (https://transparency.entsoe.eu)"
OPEN_LICENSE = (
    "Creative Commons Attribution 4.0 International License (CC-BY 4.0), per the ENTSO-E "
    "Transparency Platform 'List of data available for free re-use' (18 October 2023): "
    '"Data Users may freely copy, redistribute, and adapt the listed data for any purpose, '
    "by giving appropriate credit (attribution) to its source and indicating if they have "
    'made any changes". Excludes data from MD and TR and from the IFA and Nemo Link '
    "interconnectors."
)
RESEARCH_LICENSE = (
    "Not on the ENTSO-E 'List of data available for free re-use'; ENTSO-E Terms of Use "
    "clause 3.1 applies: mention the Transparency Platform as the source and do not cause "
    "prejudice to the copyright or related right of the Primary Owner of Data, whose prior "
    "agreement is needed where there is a risk of that. Research use only."
)

STEP = pd.Timedelta("15min")
MAX_WINDOW = pd.Timedelta(days=365)  # the API refuses longer requests
_MIN_INTERVAL_S = 0.2  # the platform allows 400 requests a minute per token
_ATTEMPTS = 8

# --- zones ------------------------------------------------------------------------------

#: code -> (EIC, bidding zone?). Control areas and countries have ``False``: they are asked
#: for load and generation, not prices. Cross-checked against the Transparency Platform's
#: published EIC list as mirrored by the entsoe-py package.
ZONES: Dict[str, Tuple[str, bool]] = {
    "AL": ("10YAL-KESH-----5", True),
    "AT": ("10YAT-APG------L", True),
    "BA": ("10YBA-JPCC-----D", True),
    "BE": ("10YBE----------2", True),
    "BG": ("10YCA-BULGARIA-R", True),
    "CH": ("10YCH-SWISSGRIDZ", True),
    "CY": ("10YCY-1001A0003J", True),
    "CZ": ("10YCZ-CEPS-----N", True),
    "DE_AT_LU": ("10Y1001A1001A63L", True),
    "DE_LU": ("10Y1001A1001A82H", True),
    "DE_50HZ": ("10YDE-VE-------2", False),
    "DE_AMPRION": ("10YDE-RWENET---I", False),
    "DE_TENNET": ("10YDE-EON------1", False),
    "DE_TRANSNET": ("10YDE-ENBW-----N", False),
    "DK": ("10Y1001A1001A65H", False),
    "DK_1": ("10YDK-1--------W", True),
    "DK_2": ("10YDK-2--------M", True),
    "EE": ("10Y1001A1001A39I", True),
    "ES": ("10YES-REE------0", True),
    "FI": ("10YFI-1--------U", True),
    "FR": ("10YFR-RTE------C", True),
    "GB": ("10YGB----------A", True),
    "GB_NIR": ("10Y1001A1001A016", False),
    "GR": ("10YGR-HTSO-----Y", True),
    "HR": ("10YHR-HEP------M", True),
    "HU": ("10YHU-MAVIR----U", True),
    "IE": ("10YIE-1001A00010", False),
    "IE_SEM": ("10Y1001A1001A59C", True),
    "IS": ("10Y1001A1001A958", False),
    "IT": ("10YIT-GRTN-----B", False),
    "IT_BRNN": ("10Y1001A1001A699", True),
    "IT_CALA": ("10Y1001C--00096J", True),
    "IT_CNOR": ("10Y1001A1001A70O", True),
    "IT_CSUD": ("10Y1001A1001A71M", True),
    "IT_FOGN": ("10Y1001A1001A72K", True),
    "IT_GR": ("10Y1001A1001A66F", True),
    "IT_MACRO_NORTH": ("10Y1001A1001A84D", False),
    "IT_MACRO_SOUTH": ("10Y1001A1001A85B", False),
    "IT_MALTA": ("10Y1001A1001A877", True),
    "IT_NORD": ("10Y1001A1001A73I", True),
    "IT_PRGP": ("10Y1001A1001A76C", True),
    "IT_ROSN": ("10Y1001A1001A77A", True),
    "IT_SARD": ("10Y1001A1001A74G", True),
    "IT_SICI": ("10Y1001A1001A75E", True),
    "IT_SUD": ("10Y1001A1001A788", True),
    "LT": ("10YLT-1001A0008Q", True),
    "LU": ("10YLU-CEGEDEL-NQ", False),
    "LV": ("10YLV-1001A00074", True),
    "ME": ("10YCS-CG-TSO---S", True),
    "MK": ("10YMK-MEPSO----8", True),
    "MT": ("10Y1001A1001A93C", True),
    "NL": ("10YNL----------L", True),
    "NO": ("10YNO-0--------C", False),
    "NO_1": ("10YNO-1--------2", True),
    "NO_2": ("10YNO-2--------T", True),
    "NO_3": ("10YNO-3--------J", True),
    "NO_4": ("10YNO-4--------9", True),
    "NO_5": ("10Y1001A1001A48H", True),
    "PL": ("10YPL-AREA-----S", True),
    "PT": ("10YPT-REN------W", True),
    "RO": ("10YRO-TEL------P", True),
    "RS": ("10YCS-SERBIATSOV", True),
    "SE": ("10YSE-1--------K", False),
    "SE_1": ("10Y1001A1001A44P", True),
    "SE_2": ("10Y1001A1001A45N", True),
    "SE_3": ("10Y1001A1001A46L", True),
    "SE_4": ("10Y1001A1001A47J", True),
    "SI": ("10YSI-ELES-----O", True),
    "SK": ("10YSK-SEPS-----K", True),
    "UA": ("10Y1001C--00003F", True),
    "XK": ("10Y1001C--00100H", True),
}
#: The zone axis of every group. Fixed once a group exists: a new zone needs a new group.
ZONE_CODES: List[str] = sorted(ZONES)
EIC_TO_ZONE: Dict[str, str] = {eic: code for code, (eic, _) in ZONES.items()}

#: Adjacent zone pairs; both directions are requested. A pair with no flow answers "no
#: matching data", so a superset is safe. FR-GB and BE-GB (IFA, Nemo Link) are left out:
#: their data is not CC-BY.
_BORDER_PAIRS = """
AL-GR AL-ME AL-MK AL-RS AL-XK AT-CH AT-CZ AT-DE_LU AT-DE_AT_LU AT-HU AT-IT_NORD AT-SI
BA-HR BA-ME BA-RS BE-DE_LU BE-FR BE-NL BG-GR BG-MK BG-RO BG-RS CH-DE_LU CH-FR CH-IT_NORD
CZ-DE_LU CZ-DE_AT_LU CZ-PL CZ-SK DE_AT_LU-DK_1 DE_AT_LU-DK_2 DE_AT_LU-FR DE_AT_LU-NL
DE_AT_LU-PL DE_AT_LU-SE_4 DE_LU-DK_1 DE_LU-DK_2 DE_LU-FR DE_LU-NL DE_LU-NO_2 DE_LU-PL
DE_LU-SE_4 DK_1-DK_2 DK_1-NL DK_1-NO_2 DK_1-SE_3 DK_1-GB DK_2-SE_4 EE-FI EE-LV ES-FR ES-PT
FI-NO_4 FI-SE_1 FI-SE_3 FR-IT_NORD GB-IE_SEM GB-NL GB-NO_2 GB-DK_1 GB-GB_NIR GB_NIR-IE
GR-IT_BRNN GR-IT_GR GR-MK GR-IT HR-HU HR-RS HR-SI HU-RO HU-RS HU-SI HU-SK HU-UA
IT_BRNN-IT_SUD IT_CALA-IT_SICI IT_CALA-IT_SUD IT_CNOR-IT_CSUD IT_CNOR-IT_NORD
IT_CNOR-IT_SARD IT_CSUD-IT_SARD IT_CSUD-IT_SUD IT_FOGN-IT_SUD IT_ROSN-IT_SICI
IT_ROSN-IT_SUD IT_SICI-IT_MALTA IT_NORD-SI IT-CH IT-FR IT-AT IT-SI IT-ME LT-LV LT-PL LT-SE_4
ME-RS MK-RS NO_1-NO_2 NO_1-NO_3 NO_1-NO_5 NO_1-SE_3 NO_2-NO_5 NO_3-NO_4 NO_3-NO_5 NO_3-SE_2
NO_4-SE_1 NO_4-SE_2 PL-SK PL-SE_4 PL-UA RO-RS RO-UA SE_1-SE_2 SE_2-SE_3 SE_3-SE_4 SK-UA
""".split()
BORDERS: List[Tuple[str, str]] = sorted(
    {pair for a, b in (p.split("-", 1) for p in _BORDER_PAIRS) for pair in ((a, b), (b, a))}
)
assert all(a in ZONES and b in ZONES for a, b in BORDERS)

#: psrType code -> name (Transparency Platform code list).
PSR_TYPES: Dict[str, str] = {
    "B01": "Biomass",
    "B02": "Fossil Brown coal/Lignite",
    "B03": "Fossil Coal-derived gas",
    "B04": "Fossil Gas",
    "B05": "Fossil Hard coal",
    "B06": "Fossil Oil",
    "B07": "Fossil Oil shale",
    "B08": "Fossil Peat",
    "B09": "Geothermal",
    "B10": "Hydro Pumped Storage",
    "B11": "Hydro Run-of-river and poundage",
    "B12": "Hydro Water Reservoir",
    "B13": "Marine",
    "B14": "Nuclear",
    "B15": "Other renewable",
    "B16": "Solar",
    "B17": "Waste",
    "B18": "Wind Offshore",
    "B19": "Wind Onshore",
    "B20": "Other",
    "B25": "Energy storage",
}
GEN_PSR = list(PSR_TYPES)
FORECAST_PSR = ["B16", "B18", "B19"]

# --- errors and credentials ---------------------------------------------------------------


class EntsoeError(RuntimeError):
    """A failed or refused ENTSO-E request. Its message never carries the token."""


class ResearchOptInRequired(RuntimeError):
    """The dataset is not on ENTSO-E's free re-use list and the caller did not opt in."""


def read_api_key(path: pathlib.Path | str | None = None) -> str:
    """The security token, from ``ENTSOE_API_KEY`` or else the key file.

    The key file (default ``~/.config/pd-ingest/entsoe_api_key``) must not be readable by
    group or others. The token is never logged or put in an exception.

    Args:
        path: Key file override.

    Returns:
        The token.

    Raises:
        MissingCredential: Neither source holds a token.
        EntsoeError: The key file is readable by others.
    """
    env = os.environ.get(KEY_ENV, "").strip()
    if env:
        return env
    file = pathlib.Path(path or KEY_FILE).expanduser()
    if not file.is_file():
        raise MissingCredential(
            f"ENTSO-E API key not found: set {KEY_ENV} or put the token in {KEY_FILE} "
            "(mode 600). Nothing was requested."
        )
    if file.stat().st_mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise EntsoeError(f"{file} must be mode 600 (not readable by group or others)")
    key = file.read_text(encoding="utf-8").strip()
    if not key:
        raise MissingCredential(f"{file} is empty")
    return key


# --- datasets -----------------------------------------------------------------------------


@dataclass(frozen=True)
class Spec:
    """One dataset: how to ask for it and where it goes."""

    group: str
    article: str
    title: str
    params: Dict[str, str]
    #: How a request is addressed: ``zone`` (one bidding zone), ``price`` (in and out
    #: domain are the zone) or ``border`` (an out/in pair).
    scope: str
    #: Variable name(s) -> how to tell them apart in a document.
    variables: Tuple[str, ...]
    psr: Optional[List[str]]
    open_reuse: bool
    first: str
    yearly: bool = False
    #: Lag after the window ends before it is expected to be final.
    lag: pd.Timedelta = pd.Timedelta(0)
    units: str = "MW"
    bz_only: bool = False


DATASETS: Dict[str, Spec] = {
    "load_actual": Spec(
        "load_actual",
        "6.1.A",
        "Actual total load",
        {"documentType": "A65", "processType": "A16"},
        "zone_out",
        ("load",),
        None,
        False,
        "2015-01-01",
        lag=pd.Timedelta(hours=24),
    ),
    "load_forecast_da": Spec(
        "load_forecast_da",
        "6.1.B",
        "Day-ahead total load forecast",
        {"documentType": "A65", "processType": "A01"},
        "zone_out",
        ("load_forecast",),
        None,
        True,
        "2015-01-01",
    ),
    "generation_actual": Spec(
        "generation_actual",
        "16.1.B&C",
        "Actual generation per production type",
        {"documentType": "A75", "processType": "A16"},
        "zone_in",
        ("generation", "consumption"),
        GEN_PSR,
        False,
        "2015-01-01",
        lag=pd.Timedelta(hours=24),
    ),
    "generation_forecast_da": Spec(
        "generation_forecast_da",
        "14.1.D",
        "Day-ahead wind and solar generation forecast",
        {"documentType": "A69", "processType": "A01"},
        "zone_in",
        ("generation_forecast",),
        FORECAST_PSR,
        False,
        "2015-01-01",
    ),
    "installed_capacity": Spec(
        "installed_capacity",
        "14.1.A",
        "Installed generation capacity per production type",
        {"documentType": "A68", "processType": "A33"},
        "zone_in",
        ("installed_capacity",),
        GEN_PSR,
        False,
        "2015-01-01",
        yearly=True,
        lag=pd.Timedelta(days=45),
    ),
    "flows": Spec(
        "flows",
        "12.1.G",
        "Cross-border physical flows",
        {"documentType": "A11"},
        "border",
        ("flow",),
        None,
        True,
        "2015-01-01",
        lag=pd.Timedelta(hours=24),
    ),
    "prices_da": Spec(
        "prices_da",
        "12.1.D",
        "Day-ahead prices",
        {"documentType": "A44"},
        "price",
        ("price",),
        None,
        False,
        "2015-01-01",
        units="currency/MWh",
        bz_only=True,
    ),
}

# --- parsing ------------------------------------------------------------------------------

_RES = re.compile(r"^P(?:(\d+)Y)?(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?)?$")


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _child(el: ET.Element, name: str) -> Optional[ET.Element]:
    for c in el:
        if _local(c.tag) == name:
            return c
    return None


def _text(el: ET.Element, name: str) -> Optional[str]:
    c = _child(el, name)
    return None if c is None or c.text is None else c.text.strip()


def _utc(text: str) -> pd.Timestamp:
    return pd.Timestamp(text).tz_convert("UTC").tz_localize(None)


def resolution_minutes(code: str) -> int:
    """Minutes in an ISO 8601 resolution such as ``PT15M``, ``PT60M``, ``P1D``.

    Raises:
        EntsoeError: The resolution is not one of the supported ones (15 minutes up to
            one day, or one year as 525600 so a yearly step can be told apart).
    """
    m = _RES.match(code)
    if not m or not any(m.groups()):
        raise EntsoeError(f"unsupported resolution {code!r}")
    y, d, h, mi = (int(g or 0) for g in m.groups())
    minutes = y * 525600 + d * 1440 + h * 60 + mi
    if minutes not in (15, 30, 60, 1440, 525600):
        raise EntsoeError(f"unsupported resolution {code!r}")
    return minutes


class EntsoeAck(EntsoeError):
    """An acknowledgement document refusing the request; ``code`` is its reason code."""

    def __init__(self, message: str, code: str | None):
        super().__init__(message)
        self.code = code


class NoData(Exception):
    """The platform answered "no matching data"."""


def parse_document(xml: bytes | str) -> pd.DataFrame:
    """Rows of one market document, at the native resolution of each series.

    Handles several ``TimeSeries`` per document, several ``Period`` per series, curve
    type A01 (every position present) and A03 (a position that is absent repeats the
    previous value to the end of the period).

    Args:
        xml: A document body.

    Returns:
        Frame with ``time`` (naive UTC start of the step), ``minutes`` (step length),
        ``value``, ``in_domain``, ``out_domain`` (EIC; the bidding zone fields are
        folded in), ``psr``, ``consumption`` (True for an ``outBiddingZone`` generation
        series), ``currency`` and ``series`` (index of the TimeSeries in the document).
        Empty when there are no points.

    Raises:
        NoData: The document is an acknowledgement saying nothing matched.
        EntsoeError: The document is any other acknowledgement or is not market XML.
    """
    try:
        root = ET.fromstring(xml)
    except ET.ParseError as exc:
        raise EntsoeError(f"response is not XML ({exc})") from None
    if _local(root.tag) == "Acknowledgement_MarketDocument":
        reason = _child(root, "Reason")
        code = _text(reason, "code") if reason is not None else None
        text = (_text(reason, "text") if reason is not None else None) or ""
        if code == "999" and "no matching data" in text.lower():
            raise NoData(text)
        raise EntsoeAck(f"ENTSO-E acknowledgement {code}: {text}", code)
    rows = []
    for si, ts in enumerate(c for c in root if _local(c.tag) == "TimeSeries"):
        in_bz, out_bz = (
            _text(ts, "inBiddingZone_Domain.mRID"),
            _text(ts, "outBiddingZone_Domain.mRID"),
        )
        in_d, out_d = _text(ts, "in_Domain.mRID"), _text(ts, "out_Domain.mRID")
        psr_el = _child(ts, "MktPSRType")
        psr = _text(psr_el, "psrType") if psr_el is not None else None
        curve = _text(ts, "curveType") or "A01"
        currency = _text(ts, "currency_Unit.name")
        # A series is the bidding zone's own, or a pair of domains.
        consumption = in_bz is None and out_bz is not None and psr is not None
        inn, out = in_d or in_bz, out_d or out_bz
        for period in (c for c in ts if _local(c.tag) == "Period"):
            ti = _child(period, "timeInterval")
            start, end = _utc(_text(ti, "start")), _utc(_text(ti, "end"))
            minutes = resolution_minutes(_text(period, "resolution"))
            n = int((end - start) / pd.Timedelta(minutes=minutes))
            vals = np.full(n, np.nan)
            for pt in (c for c in period if _local(c.tag) == "Point"):
                pos = int(_text(pt, "position")) - 1
                v = _text(pt, "quantity") or _text(pt, "price.amount")
                if 0 <= pos < n and v is not None:
                    vals[pos] = float(v)
            if curve == "A03":
                vals = pd.Series(vals).ffill().to_numpy()
            if n == 0:
                continue
            rows.append(
                pd.DataFrame(
                    {
                        "time": start + pd.to_timedelta(np.arange(n) * minutes, unit="min"),
                        "minutes": minutes,
                        "value": vals,
                        "in_domain": inn,
                        "out_domain": out,
                        "psr": psr,
                        "consumption": consumption,
                        "currency": currency,
                        "series": si,
                    }
                )
            )
    if not rows:
        return pd.DataFrame(
            columns=(
                "time minutes value in_domain out_domain psr consumption currency series"
            ).split()
        )
    return pd.concat(rows, ignore_index=True)


def parse_body(body: bytes) -> pd.DataFrame:
    """Rows of a response body: one XML document, or a zip of several.

    Raises:
        NoData: Every document said nothing matched.
    """
    if body[:2] == b"PK":
        with zipfile.ZipFile(io.BytesIO(body)) as zf:
            docs = [zf.read(n) for n in sorted(zf.namelist()) if n.lower().endswith(".xml")]
    else:
        docs = [body]
    frames = []
    for doc in docs:
        try:
            frames.append(parse_document(doc))
        except NoData:
            continue
    frames = [f for f in frames if len(f)]
    if not frames:
        raise NoData("no matching data found")
    return pd.concat(frames, ignore_index=True)


def to_slots(rows: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
    """Rows spread onto 15-minute slots inside ``[start, end)``.

    A step of ``m`` minutes covers ``m / 15`` slots. Where two series cover the same slot
    for the same key the finer one wins, then the later row.
    """
    if rows.empty:
        return rows.assign(time=pd.to_datetime(rows["time"]))
    rows = rows[(rows["minutes"] < 525600) & rows["value"].notnull()]
    reps = (rows["minutes"] // 15).to_numpy()
    out = rows.loc[rows.index.repeat(reps)].copy()
    offs = np.concatenate([np.arange(r) for r in reps]) if len(reps) else np.array([], int)
    out["time"] = pd.to_datetime(out["time"]).to_numpy() + offs * np.timedelta64(15, "m")
    out = out[(out["time"] >= start) & (out["time"] < end)]
    out = out.sort_values("minutes", kind="stable", ascending=False)
    keys = ["time", "in_domain", "out_domain", "psr", "consumption"]
    return out.drop_duplicates(keys, keep="last").sort_values("time").reset_index(drop=True)


def split_windows(
    start: pd.Timestamp, end: pd.Timestamp, max_span: pd.Timedelta = MAX_WINDOW
) -> List[Tuple[pd.Timestamp, pd.Timestamp]]:
    """``[start, end)`` cut into consecutive pieces of at most ``max_span``."""
    out, lo = [], pd.Timestamp(start)
    end = pd.Timestamp(end)
    while lo < end:
        hi = min(lo + max_span, end)
        out.append((lo, hi))
        lo = hi
    return out


# --- client -------------------------------------------------------------------------------


class EntsoeClient:
    """Rate-limited, retrying client for the REST API.

    The token is passed as the API's ``securityToken`` parameter. It is never logged, and
    errors carry the status and the platform's reason, not the URL.

    Args:
        key: Security token; read with :func:`read_api_key` when omitted.
        session: Optional ``requests.Session`` (tests pass a stub).
        sleep: Sleep function, replaceable in tests.
    """

    def __init__(self, key: str | None = None, session=None, sleep: Callable = time.sleep):
        self._key = key if key is not None else read_api_key()
        if session is None:
            session = requests.Session()
            adapter = requests.adapters.HTTPAdapter(pool_maxsize=64)
            session.mount("https://", adapter)
        self._session = session
        self._not_before = 0.0
        self._sleep = sleep
        self._last = 0.0
        self._lock = threading.Lock()

    def __repr__(self) -> str:
        return "EntsoeClient(key=<redacted>)"

    def get(self, params: Dict[str, str]) -> bytes:
        """One request, with backoff on 429 and 5xx.

        Returns:
            The response body.

        Raises:
            EntsoeError: Unauthorised, malformed, or still failing after retries.
        """
        query = {**params, "securityToken": self._key}
        for attempt in range(_ATTEMPTS):
            with self._lock:  # one pacing clock for all threads: <= 300 requests a minute
                wait = max(
                    _MIN_INTERVAL_S - (time.monotonic() - self._last),
                    self._not_before - time.monotonic(),
                )
                if wait > 0:
                    self._sleep(wait)
                self._last = time.monotonic()
            try:
                resp = self._session.get(
                    API_URL, params=query, headers={"User-Agent": USER_AGENT}, timeout=300
                )
            except requests.RequestException as exc:
                kind = type(exc).__name__  # the exception text embeds the URL, and the token
                exc.__context__ = exc.__cause__ = None
                if attempt == _ATTEMPTS - 1:
                    err = EntsoeError(f"request failed: {kind}")
                    err.__suppress_context__ = True
                    raise err from None
                self._sleep(min(5 * 2**attempt, 120))
                continue
            if resp.status_code == 429 or resp.status_code >= 500:
                retry = resp.headers.get("Retry-After", "")
                delay = float(retry) if retry.isdigit() else min(10 * 2**attempt, 120)
                logger.warning(f"entsoe: HTTP {resp.status_code}, retrying in {delay:.0f}s")
                if attempt == _ATTEMPTS - 1:
                    raise EntsoeError(f"HTTP {resp.status_code} after {_ATTEMPTS} attempts")
                if resp.status_code == 429:  # only an explicit rate limit pauses every thread
                    self._not_before = max(self._not_before, time.monotonic() + delay)
                self._sleep(delay)
                continue
            if resp.status_code == 401:
                raise EntsoeError("HTTP 401: the security token was refused")
            if resp.status_code >= 400 and not resp.content.lstrip().startswith(b"<"):
                raise EntsoeError(f"HTTP {resp.status_code}")
            return resp.content
        raise EntsoeError("unreachable")  # pragma: no cover

    def fetch_rows(self, params: Dict[str, str]) -> pd.DataFrame:
        """Rows for one request; empty when the platform has no matching data."""
        try:
            return parse_body(self.get(params))
        except NoData:
            return pd.DataFrame()


def _fmt(ts: pd.Timestamp) -> str:
    return pd.Timestamp(ts).strftime("%Y%m%d%H%M")


# --- provider -----------------------------------------------------------------------------


class EntsoeProvider(BaseProvider):
    """One UTC day (or year, for installed capacity) of an ENTSO-E dataset per partition.

    Args:
        dataset: Key of :data:`DATASETS`.
        config: Optional config override.
        client: Optional :class:`EntsoeClient`; built from the key file or environment on
            first use, so that constructing a provider never needs the key.
        allow_research: Opt in to a dataset that is not on the free re-use list. Also set
            by ``ENTSOE_ALLOW_RESEARCH=1``.
        chunk_days: Days fetched per request round (at most 365). Daily partitions in the
            same chunk share one fetch; Dagster uses 1, a backfill a month.
        zones: Zone codes to request; default all (bidding zones only for prices).
        workers: Concurrent requests (the client paces them all to the platform's limit).
    """

    name = "entsoe"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/entsoe.icechunk"
    alignment_coords = ("zone", "psr_type", "to_zone")
    guard_memory = False

    def __init__(
        self,
        dataset: str = "load_actual",
        config=None,
        client: EntsoeClient | None = None,
        allow_research: bool = False,
        chunk_days: int = 1,
        zones: List[str] | None = None,
        workers: int = 1,
    ):
        if dataset not in DATASETS:
            raise ValueError(f"unknown dataset {dataset!r}; one of {sorted(DATASETS)}")
        spec = DATASETS[dataset]
        if not spec.open_reuse and not (
            allow_research
            or os.environ.get(ALLOW_RESEARCH_ENV, "").strip().lower() in {"1", "true", "yes"}
        ):
            raise ResearchOptInRequired(
                f"{dataset} ({spec.article}) is not on the ENTSO-E free re-use list; pass "
                f"allow_research=True or set {ALLOW_RESEARCH_ENV}=1 to ingest it for research use"
            )
        if not 1 <= chunk_days <= 365:
            raise ValueError("chunk_days must be between 1 and 365")
        bad = [z for z in (zones or []) if z not in ZONES]
        if bad:
            raise ValueError(f"unknown zones {bad}")
        super().__init__(config=config)
        self.dataset, self.spec, self.group = dataset, spec, spec.group
        self.name = f"entsoe_{dataset}"
        self._client = client
        self.chunk_days = chunk_days
        self.workers = max(1, workers)
        self.zones = [z for z in (zones or ZONE_CODES) if not spec.bz_only or ZONES[z][1]]
        self._cache: Tuple[pd.Timestamp, pd.DataFrame] | None = None
        #: Current naive UTC time; replaceable in tests.
        self.clock: Callable[[], pd.Timestamp] = lambda: pd.Timestamp.now("UTC").tz_localize(None)

    @property
    def client(self) -> EntsoeClient:
        """The API client, built (and the token read) on first use."""
        if self._client is None:
            self._client = EntsoeClient()
        return self._client

    # -- windows

    def window(self, it) -> Tuple[pd.Timestamp, pd.Timestamp]:
        """``[start, end)`` of the partition holding ``it``: a UTC day, or a UTC year."""
        t = pd.Timestamp(it)
        t = t.tz_convert("UTC").tz_localize(None) if t.tzinfo else t
        if self.spec.yearly:
            lo = pd.Timestamp(year=t.year, month=1, day=1)
            return lo, pd.Timestamp(year=t.year + 1, month=1, day=1)
        lo = t.normalize()
        return lo, lo + pd.Timedelta(days=1)

    def partitions(self, start=None, end=None) -> pd.DatetimeIndex:
        """Partition starts from ``start`` (default the dataset's first) that are due."""
        end = pd.Timestamp(end) if end is not None else self.clock()
        lo = pd.Timestamp(start or self.spec.first)
        freq = "YS" if self.spec.yearly else "D"
        starts = pd.date_range(self.window(lo)[0], end, freq=freq)
        # The lag is enforced against the clock in is_complete, not against the caller's end.
        return starts[[self.window(s)[1] <= end for s in starts]]

    def _grid(self, it) -> pd.DatetimeIndex:
        lo, hi = self.window(it)
        if self.spec.yearly:
            return pd.DatetimeIndex([lo])
        return pd.date_range(lo, hi, freq="15min", inclusive="left")

    def _psr_axis(self) -> Optional[List[str]]:
        return self.spec.psr

    # -- requests

    def _requests(self, start: pd.Timestamp, end: pd.Timestamp) -> List[Dict[str, str]]:
        spec = self.spec
        base = {
            **spec.params,
            "periodStart": _fmt(start),
            "periodEnd": _fmt(end),
        }
        reqs = []
        if spec.scope == "zone_out":
            reqs = [{**base, "outBiddingZone_Domain": ZONES[z][0]} for z in self.zones]
        elif spec.scope == "zone_in":
            reqs = [{**base, "in_Domain": ZONES[z][0]} for z in self.zones]
        elif spec.scope == "price":
            reqs = [
                {**base, "in_Domain": ZONES[z][0], "out_Domain": ZONES[z][0]} for z in self.zones
            ]
        elif spec.scope == "border":
            zs = set(self.zones)
            reqs = [
                {**base, "in_Domain": ZONES[b][0], "out_Domain": ZONES[a][0]}
                for a, b in BORDERS
                if a in zs and b in zs
            ]
        return reqs

    def _fetch_chunk(self, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
        """Rows for every request over ``[start, end)``, split to the 1-year limit."""
        frames = []
        for lo, hi in split_windows(start, end):
            reqs = self._requests(lo, hi)
            refused = 0

            client = self.client  # built once, here, not racily from the pool threads

            def one(params):
                try:
                    return client.fetch_rows(params)
                except EntsoeAck as exc:
                    # A pair or zone the document type does not serve; not a failed window.
                    logger.warning(f"{self.name}: request refused ({exc.code}); skipping it")
                    return None

            pool = ThreadPoolExecutor(max_workers=self.workers)
            try:
                for rows in pool.map(one, reqs):
                    if rows is None:
                        refused += 1
                    elif len(rows):
                        frames.append(rows)
            except BaseException:
                pool.shutdown(wait=True, cancel_futures=True)  # a failing token is not retried x N
                raise
            pool.shutdown()
            if reqs and refused == len(reqs):
                raise EntsoeError(f"{self.name}: every request in {lo}..{hi} was refused")
        if not frames:
            return pd.DataFrame()
        rows = pd.concat(frames, ignore_index=True)
        if self.spec.yearly:
            return rows
        return to_slots(rows, start, end)

    def _rows_for(self, it) -> pd.DataFrame:
        lo, hi = self.window(it)
        if self.spec.yearly:
            # The API returns the period that covers the window's start, so start a day early.
            start = lo - pd.Timedelta(days=1)
            return self._fetch_chunk(start, start + pd.Timedelta(days=365))
        if self.chunk_days == 1:
            return self._fetch_chunk(lo, hi)
        chunk = pd.Timedelta(days=self.chunk_days)
        origin = pd.Timestamp(self.spec.first).normalize()
        c_lo = origin + ((lo - origin) // chunk) * chunk
        c_hi = c_lo + chunk
        if self._cache is None or self._cache[0] != c_lo:
            self._cache = (c_lo, self._fetch_chunk(c_lo, c_hi))
        rows = self._cache[1]
        return rows[(rows["time"] >= lo) & (rows["time"] < hi)] if len(rows) else rows

    # -- BaseProvider

    def missing_timesteps(self, desired):
        """Partitions in ``desired`` whose first step is not yet in this dataset's group."""
        desired = list(desired)
        stored = existing_times(self.get_icechunk_repo(), append_dim="time", group=self.group)
        if stored.size == 0:
            return desired
        return [t for t in desired if np.datetime64(self.window(t)[0], "ns") not in stored]

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        rows = self._rows_for(it)
        if rows is None or len(rows) == 0:
            return []
        path = pathlib.Path(temp_dir) / f"{self.dataset}_{self.window(it)[0]:%Y%m%dT%H%M}.pkl"
        rows.to_pickle(path)
        return [str(path)]

    def is_complete(self, ds: xr.Dataset, now: pd.Timestamp | None = None) -> bool:
        """True when the window can be written.

        The window must have ended (plus the dataset's lag), and every zone that has any
        data in it must have data in its final step. After seven days past the lag a window
        with holes is accepted as it is, so one zone that never publishes cannot block it.
        """
        now = now if now is not None else self.clock()
        hi = pd.Timestamp(ds.attrs["window_end"])
        if now < hi + self.spec.lag:
            return False
        var = ds[self.spec.variables[0]]
        other = [d for d in var.dims if d not in ("time", "zone")]
        if "zone" not in var.dims:
            return bool(var.notnull().any())
        has = var.notnull()
        for d in other:
            has = has.any(d)
        any_data = has.any("time")
        if not bool(any_data.any()):
            return False
        last = has.isel(time=-1)
        if bool((any_data & ~last).any()):
            return now >= hi + self.spec.lag + pd.Timedelta(days=7)
        return True

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        spec = self.spec
        rows = pd.read_pickle(input_files[0])
        grid = self._grid(it)
        lo, hi = self.window(it)
        if spec.yearly:
            # A period starts the evening (or, for some TSOs, two evenings) before the year.
            rows = rows.assign(time=pd.to_datetime(rows["time"]) + pd.Timedelta(hours=36))
            rows["time"] = pd.to_datetime(
                [pd.Timestamp(year=t.year, month=1, day=1) for t in rows["time"]]
            )  # a zone's capacity year starts in the previous UTC year
            rows = rows[rows["time"] == lo]
        rows = rows.copy()
        if spec.scope == "border":
            rows["zone"] = rows["out_domain"].map(EIC_TO_ZONE)
            rows["to_zone"] = rows["in_domain"].map(EIC_TO_ZONE)
        elif spec.scope == "zone_out":
            rows["zone"] = rows["out_domain"].map(EIC_TO_ZONE)
        else:
            rows["zone"] = rows["in_domain"].fillna(rows["out_domain"]).map(EIC_TO_ZONE)
        keep = rows["zone"].notnull() & (
            rows["to_zone"].notnull() if spec.scope == "border" else True
        )
        if spec.psr is not None:
            keep &= rows["psr"].isin(spec.psr)
        if not keep.all():
            logger.warning(
                f"{self.name}: dropping {int((~keep).sum())} rows outside the zone/type axes"
            )
        rows = rows[keep]
        if spec.open_reuse:
            # The CC-BY list excludes data from Ukraine, so its zone and borders are not
            # stored in the open datasets.
            ukraine = rows["zone"].eq("UA")
            if spec.scope == "border":
                ukraine |= rows["to_zone"].eq("UA")
            if ukraine.any():
                logger.info(f"{self.name}: leaving out {int(ukraine.sum())} Ukraine rows")
            rows = rows[~ukraine]
        if rows.empty:
            return xr.Dataset()
        dims = ["time", "zone"]
        if spec.psr is not None:
            dims.append("psr_type")
            rows["psr_type"] = rows["psr"]
        if spec.scope == "border":
            dims.append("to_zone")
        axes = {
            "time": grid,
            "zone": ZONE_CODES,
            "psr_type": spec.psr,
            "to_zone": ZONE_CODES,
        }
        data = {}
        for name in spec.variables:
            if name == "consumption":
                part = rows[rows["consumption"]]
            elif name == "generation":
                part = rows[~rows["consumption"]]
            else:
                part = rows
            part = part.drop_duplicates(dims, keep="last")
            ser = part.set_index(dims)["value"].astype("float32")
            da = xr.DataArray.from_series(ser) if len(ser) else None
            shape = [len(axes[d]) for d in dims]
            arr = np.full(shape, np.nan, dtype="float32")
            if da is not None:
                idx = [pd.Index(axes[d]).get_indexer(ser.index.get_level_values(d)) for d in dims]
                ok = np.all([i >= 0 for i in idx], axis=0)
                arr[tuple(i[ok] for i in idx)] = ser.to_numpy()[ok]
            data[name] = (dims, arr, {"units": spec.units})
        if spec.scope == "price":
            part = rows.drop_duplicates(dims, keep="last")
            labels = np.full((len(grid), len(ZONE_CODES)), "", dtype="<U3")
            idx = [pd.Index(axes[d]).get_indexer(part[d]) for d in dims]
            ok = np.all([i >= 0 for i in idx], axis=0)
            labels[tuple(i[ok] for i in idx)] = part["currency"].fillna("EUR").to_numpy()[ok]
            data["currency"] = (dims, labels, {"long_name": "ISO currency of the price"})
        ds = xr.Dataset(data, coords={d: np.asarray(axes[d]) for d in dims})
        ds["time"] = ds["time"].astype("datetime64[ns]")
        ds.attrs.update(self._attrs(lo, hi, rows))
        if not self.is_complete(ds):
            logger.info(f"{self.name}: window {lo} not complete upstream yet; skipping")
            return xr.Dataset()
        del ds.attrs["window_end"]
        return ds

    def _attrs(self, lo, hi, rows) -> Dict[str, str]:
        spec = self.spec
        attrs = {
            "title": f"ENTSO-E Transparency Platform {spec.article}: {spec.title}",
            "source": f"ENTSO-E Transparency Platform REST API, article {spec.article}",
            "source_url": "https://transparency.entsoe.eu",
            "terms_url": TERMS_URL,
            "attribution": ATTRIBUTION,
            "license": OPEN_LICENSE if spec.open_reuse else RESEARCH_LICENSE,
            "license_status": "CC-BY-4.0" if spec.open_reuse else "research-only",
            "time_convention": "UTC; start of the 15-minute slot; coarser upstream steps repeat",
            "window_end": str(hi),
        }
        if spec.yearly:
            attrs["time_convention"] = "UTC; January 1 of the capacity year"
        if spec.scope == "border":
            attrs["flow_direction"] = "zone -> to_zone"
        if spec.scope == "price":
            attrs["currency_note"] = "per-value currency is in the `currency` variable"
        return attrs

    def run_partition(self, it, check_present: bool = True) -> bool:
        """As the base, but an empty (incomplete) window is nothing to do."""
        repo = self.get_icechunk_repo()
        if check_present and not self.missing_timesteps(pd.DatetimeIndex([it])):
            return False
        with self.local_tempdir() as temp_dir:
            files = self.fetch(it, temp_dir=temp_dir)
            if not files:
                return False
            ds = self.process(files, it, temp_dir=temp_dir)
            if ds.sizes.get("time", 0) == 0:
                return False
            return self.write_to_icechunk(self.store_for(ds, repo), self.prepare_names(ds, repo))

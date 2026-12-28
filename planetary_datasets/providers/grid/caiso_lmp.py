"""CAISO locational marginal prices: day-ahead (hourly), RTPD/FMM (15 min) and RTM (5 min).

Three stores under ``bkr/obs/grid/``, all from the OASIS ``SingleZip`` API with no key or login:

* ``caiso_lmp_dam``: ``PRC_LMP`` ``market_run_id=DAM``, hourly, with GHG.
* ``caiso_lmp_rtpd``: ``PRC_RTPD_LMP``, the 15-minute real-time pre-dispatch (FMM) price.
* ``caiso_lmp_rtm``: ``PRC_INTVL_LMP`` ``market_run_id=RTM``, the 5-minute dispatch price.

Each is ``time`` (UTC start of the interval, from ``INTERVALSTARTTIME_GMT``) x ``node`` with
``lmp = energy + congestion + loss`` (+ ``ghg`` in the day-ahead report), USD/MWh. GMT stamps
make the 23/25-hour operating days of the clock changes ordinary. One partition per UTC day.

OASIS serves only about the last three years (DAM and RTM from 2023-09-10; earlier dates
answer "No data returned"), so ``FIRST_DAY`` is the start of that window, not 2019. The
service allows one request per ~5 s and answers excess traffic with HTTP 429, so requests are
serial with a 6 s floor and back off on throttling. A node name OASIS does not know is
silently absent from the reply; the node axis is fixed (:data:`NODES`) and missing nodes
stay NaN.

Terms: https://www.caiso.com/privacy-terms-of-use (credit CAISO; licence text in the attrs).

Environment: none.
"""

from __future__ import annotations

import io
import pathlib
import re
import time as _time
import zipfile

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.providers.grid.caiso import ATTRIBUTION, LICENSE_TEXT, SOURCE_URL, TERMS_URL

OASIS_URL = "https://oasis.caiso.com/oasisapi/SingleZip"
USER_AGENT = "planetary-datasets (caiso-lmp)"
OASIS_PAUSE_S = 6.0
FIRST_DAY = "2023-09-10"
#: Hours after a UTC day ends before it is fetched (RT prices are posted with a short lag).
SETTLE_HOURS = 3

#: Trading hubs plus 20 nodes. DLAP: default load aggregation points of the three IOUs and VEA;
#: SLAP: the larger sub-LAPs (load); PALOVRDE/MALIN/MEADN/BORDER: main 500 kV interties
#: (Southwest, Pacific Northwest, Hoover/Mead, Mexico); DIABLO/HELMS/ALAMITOS/DEVERS/LUGO/GATES/
#: ETIWND/ELKHRN: nuclear, pumped hydro, gas and 500 kV load-and-generation buses. Chosen for
#: being well-known aggregation points, not ranked by volume.
HUBS = ("TH_NP15_GEN-APND", "TH_SP15_GEN-APND", "TH_ZP26_GEN-APND")
NODES = HUBS + (
    "DLAP_PGAE-APND", "DLAP_SCE-APND", "DLAP_SDGE-APND", "DLAP_VEA-APND",
    "SLAP_PGEB-APND", "SLAP_PGF1-APND", "SLAP_SCEC-APND", "SLAP_SDG1-APND",
    "PALOVRDE_ASR-APND", "MALIN_5_N101", "MEADN_2_N501", "BORDER_6_N001",
    "DIABLO1_7_B1", "DIABLO2_7_B1", "HELMS1_7_B1", "ALAMITOS_2_B1",
    "DEVERS_1_B1", "LUGO_5_B1", "GATES_6_B1", "ETIWND_6_N026",
)  # fmt: skip
#: ``LMP_TYPE`` of an OASIS row -> variable.
COMPONENTS = {"LMP": "lmp", "MCE": "energy", "MCC": "congestion", "MCL": "loss", "MGHG": "ghg"}
LONG_NAMES = {
    "lmp": "locational marginal price",
    "energy": "marginal energy component",
    "congestion": "marginal congestion component",
    "loss": "marginal loss component",
    "ghg": "marginal greenhouse-gas component",
}


def attrs(title: str) -> dict:
    """Store attributes carrying the licence text and credit."""
    return {
        "title": title,
        "source": "California Independent System Operator (OASIS)",
        "source_url": SOURCE_URL,
        "license": LICENSE_TEXT,
        "license_url": TERMS_URL,
        "attribution": ATTRIBUTION,
        "citation": ATTRIBUTION,
        "time_convention": "UTC start of the interval (INTERVALSTARTTIME_GMT)",
        "nodes": ", ".join(NODES),
    }


_last_request = [0.0]


def oasis(params: dict, retries: int = 6, timeout: float = 180.0) -> str | None:
    """One OASIS csv report as text; None when OASIS reports no data for the selection.

    Serial and at least :data:`OASIS_PAUSE_S` apart; HTTP 429/5xx and any OASIS error other
    than "no data" (code 1000) are retried with a growing pause.
    """
    import requests

    last: object = None
    for attempt in range(1, retries + 1):
        _time.sleep(max(0.0, _last_request[0] + OASIS_PAUSE_S * attempt - _time.monotonic()))
        _last_request[0] = _time.monotonic()
        try:
            r = requests.get(
                OASIS_URL, params=params, timeout=timeout, headers={"User-Agent": USER_AGENT}
            )
        except requests.RequestException as exc:
            last = exc
            continue
        if r.status_code == 429 or r.status_code >= 500:
            last = f"HTTP {r.status_code}"
            continue
        r.raise_for_status()
        try:
            archive = zipfile.ZipFile(io.BytesIO(r.content))
        except zipfile.BadZipFile:
            last = f"not a zip: {r.content[:80]!r}"
            continue
        member = archive.namelist()[0]
        body = archive.read(member).decode("utf-8")
        if member.endswith(".csv"):
            return body
        code = re.search(r"<m:ERR_CODE>(\d+)<", body)
        if code and code.group(1) == "1000":
            return None
        last = f"OASIS error {code.group(1) if code else '?'}: {body[-300:]!r}"
    raise RuntimeError(f"OASIS request failed after {retries} attempts: {last}")


def parse_lmp(text: str, start: pd.Timestamp, end: pd.Timestamp, step: pd.Timedelta, variables):
    """Pivot an OASIS LMP csv to ``time`` x ``node`` on the grid ``[start, end)`` of ``step``.

    Args:
        text: Report csv (columns are read by name; the price column is ``MW`` in the
            day-ahead and 5-minute reports and ``PRC`` in the RTPD one).
        start: UTC start of the window, naive.
        end: UTC end of the window, naive.
        step: Interval length.
        variables: Variables the store carries; others in the report are ignored.
    """
    df = pd.read_csv(io.StringIO(text))
    price = "PRC" if "PRC" in df else "MW"
    df = df[df["NODE"].isin(NODES) & df["LMP_TYPE"].isin(COMPONENTS)]
    df = df[df["LMP_TYPE"].map(COMPONENTS).isin(variables)]
    stamp = pd.to_datetime(df["INTERVALSTARTTIME_GMT"], utc=True).dt.tz_localize(None)
    times = pd.date_range(start, end, freq=step, inclusive="left")
    ti = ((stamp - start) // step).to_numpy()
    ok = (ti >= 0) & (ti < len(times))
    ni = df["NODE"].map({n: i for i, n in enumerate(NODES)}).to_numpy()
    arrays = {v: np.full((len(times), len(NODES)), np.nan, dtype="float32") for v in variables}
    var = df["LMP_TYPE"].map(COMPONENTS).to_numpy()
    val = df[price].to_numpy(dtype="float32")
    for v in variables:
        m = ok & (var == v)
        arrays[v][ti[m], ni[m]] = val[m]  # a repeated (time, node) keeps the last row
    return xr.Dataset(
        {
            v: (("time", "node"), a, {"units": "USD/MWh", "long_name": LONG_NAMES[v]})
            for v, a in arrays.items()
        },
        coords={
            "time": times.to_numpy(dtype="datetime64[ns]"),
            "node": np.array(NODES, dtype="<U20"),
        },
    )


class CaisoLmpProvider(BaseProvider):
    """Base for the three LMP stores; one partition per UTC day. Subclasses set the report."""

    append_dim = "time"
    alignment_coords = ("node",)
    query = ""
    market = ""
    step = pd.Timedelta(1, "h")
    variables = ("lmp", "energy", "congestion", "loss")
    title = ""

    @staticmethod
    def window(it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The UTC day ``it`` falls in, naive, as ``[start, end)``."""
        t = pd.Timestamp(it)
        start = (t.tz_convert("UTC").tz_localize(None) if t.tzinfo else t).normalize()
        return start, start + pd.Timedelta(1, "D")

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the UTC day's report; [] when it is not complete yet or OASIS has none."""
        start, end = self.window(it)
        if end + pd.Timedelta(SETTLE_HOURS, "h") > pd.Timestamp.now("UTC").tz_localize(None):
            logger.info(f"{self.name}: {start:%Y-%m-%d} not complete yet")
            return []
        text = oasis(
            {
                "queryname": self.query,
                "market_run_id": self.market,
                "node": ",".join(NODES),
                "startdatetime": f"{start:%Y%m%dT%H:%M}-0000",
                "enddatetime": f"{end:%Y%m%dT%H:%M}-0000",
                "version": "1",
                "resultformat": "6",
            }
        )
        if text is None:
            logger.info(f"{self.name}: OASIS has no data for {start:%Y-%m-%d}")
            return []
        path = pathlib.Path(temp_dir) / f"lmp_{start:%Y%m%d}.csv"
        path.write_text(text)
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs):
        """Pivot the day's report to ``time`` x ``node``."""
        start, end = self.window(it)
        ds = parse_lmp(
            pathlib.Path(input_files[0]).read_text(), start, end, self.step, self.variables
        )
        if not np.isfinite(ds["lmp"].values).any():
            raise RuntimeError(f"{self.name}: no LMP rows for {start:%Y-%m-%d}")
        missing = [n for n, ok in zip(NODES, np.isfinite(ds["lmp"].values).any(axis=0)) if not ok]
        if missing:
            logger.warning(f"{self.name} {start:%Y-%m-%d}: no rows for {missing}")
        ds.attrs = attrs(self.title)
        return ds


class CaisoLmpDamProvider(CaisoLmpProvider):
    """CAISO day-ahead LMP, hourly, with the GHG component."""

    name = "grid-caiso-lmp-dam"
    store_prefix = "bkr/obs/grid/caiso_lmp_dam.icechunk"
    query = "PRC_LMP"
    market = "DAM"
    step = pd.Timedelta(1, "h")
    variables = ("lmp", "energy", "congestion", "loss", "ghg")
    title = "CAISO day-ahead market LMP at trading hubs and selected nodes (OASIS PRC_LMP DAM)"


class CaisoLmpRtpdProvider(CaisoLmpProvider):
    """CAISO real-time pre-dispatch (FMM) LMP, 15 minutes."""

    name = "grid-caiso-lmp-rtpd"
    store_prefix = "bkr/obs/grid/caiso_lmp_rtpd.icechunk"
    query = "PRC_RTPD_LMP"
    market = "RTPD"
    step = pd.Timedelta(15, "min")
    title = "CAISO 15-minute real-time pre-dispatch (FMM) LMP (OASIS PRC_RTPD_LMP RTPD)"


class CaisoLmpRtmProvider(CaisoLmpProvider):
    """CAISO real-time market dispatch LMP, 5 minutes."""

    name = "grid-caiso-lmp-rtm"
    store_prefix = "bkr/obs/grid/caiso_lmp_rtm.icechunk"
    query = "PRC_INTVL_LMP"
    market = "RTM"
    step = pd.Timedelta(5, "min")
    title = "CAISO 5-minute real-time market LMP (OASIS PRC_INTVL_LMP RTM)"

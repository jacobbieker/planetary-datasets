"""Elia Open Data (Belgium): imbalance prices, price components and the system-imbalance forecast.

Source: the Elia Open Data Portal (Opendatasoft), keyless bulk export ``/exports/csv``.

Licence, as stated on https://opendata.elia.be/pages/licence/ ("Elia Open Data License"):
"The data provided for are governed by Creative Commons Attribution 4.0 International
Public License ("Public License" or "CC BY 4.0"). This Public License is governed by
Belgian law." Attribution: Elia Transmission Belgium SA.

Store ``bkr/obs/grid/elia_imbalance.icechunk``, one Zarr group per dataset (UTC, naive ``time``)::

    price_pre2024  ods047, 15 min, 2014-12-31T23:00 to 2024-05-21T21:45  (dual price, old design)
    price          ods134, 15 min, 2024-05-21T22:00 on                    (single price, post MARI/PICASSO)
    components     ods166, 15 min, 2024-05-21T22:00 on                    (balancing-energy price components)
    si_forecast    ods136, ~1 min, prediction times from 2022-12-31T23:00 (system-imbalance forecast)

Seam. Belgian 2024-05-22 00:00 is 2024-05-21T22:00 UTC: ods047 ends the quarter before, ods134 starts
on it, with no overlap. The market design changed (single imbalance price; ``netregulationvolume``
replaced by ``ace``; ``alpha_prime`` added) so the two are kept as separate groups, each carrying
``source_dataset``. :func:`common_prices` maps both to one frame (``systemimbalance``, ``alpha``,
``marginalincrementalprice``, ``marginaldecrementalprice``, ``positiveimbalanceprice``,
``negativeimbalanceprice``, ``source_dataset``); after the seam both imbalance prices equal ``imbalanceprice``.

``ods168`` (components, near real time) is the same series as ``ods166`` with renamed columns
(``r2price*`` = ``afrrprice*``, ``intertso_e/_i`` = ``intertsoprice{export,import}``) but keeps only a
rolling window of hours; ``ods166`` is refreshed daily, so it is the one stored. Prices are written once the
portal has validated the month (after the 15th of the following month); values are those at ingest time.
Quality flags are int8 codes (see ``QUALITY``).
"""

from __future__ import annotations

import io
import pathlib
import time
from typing import List
from urllib.parse import urlencode

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.store import existing_times
from planetary_datasets.providers.elia_open_data import (
    ATTRIBUTION,
    BASE_URL,
    LICENSE,
    LICENSE_URL,
)

USER_AGENT = "planetary-datasets (elia-imbalance)"
QUALITY = {"NotValidated": 0, "Validated": 1, "DataIssue": 2, "Valid": 1, "Invalid": 2}
SEAM = pd.Timestamp("2024-05-21T22:00")  # 2024-05-22 00:00 Belgian time
VALIDATION_LAG = pd.Timedelta("16D")  # month M is validated after the 15th of M+1

_PRICE_COMMON = ["systemimbalance", "alpha", "marginalincrementalprice", "marginaldecrementalprice"]
_COMPONENT_VARS = (
    "systemimbalance ace marginalincrementalprice floorprice afrrpriceup upwardavailablemfrrprice "
    "mfrrdaup mfrrsaup marginaldecrementalprice cap afrrpricedown downwardavailablemfrrprice "
    "mfrrdadown mfrrsadown intertsopriceimport intertsopriceexport"
).split()

#: Per dataset: portal id, time field, variables, the column whose presence on the last step of a
#: window marks it complete, the instants it covers (naive UTC, end exclusive; None: open), the
#: first month, and the units of every variable (``EUR/MWh`` unless listed).
DATASETS = {
    "price_pre2024": dict(
        id="ods047",
        field="datetime",
        grid=True,
        variables=[
            "netregulationvolume",
            *_PRICE_COMMON,
            "strategicreserveprice",
            "positiveimbalanceprice",
            "negativeimbalanceprice",
        ],
        measured="systemimbalance",
        first="2014-12-01",
        span=("2014-12-31T23:00", "2024-05-21T22:00"),
        units={"netregulationvolume": "MW", "systemimbalance": "MW", "alpha": "EUR/MWh"},
    ),
    "price": dict(
        id="ods134",
        field="datetime",
        grid=True,
        variables=["ace", *_PRICE_COMMON, "alpha_prime", "imbalanceprice"],
        measured="systemimbalance",
        first="2024-05-01",
        span=("2024-05-21T22:00", None),
        units={"ace": "MW", "systemimbalance": "MW"},
    ),
    "components": dict(
        id="ods166",
        field="datetime",
        grid=True,
        variables=_COMPONENT_VARS,
        measured="systemimbalance",
        first="2024-05-01",
        span=("2024-05-21T22:00", None),
        units={"ace": "MW", "systemimbalance": "MW"},
    ),
    "si_forecast": dict(
        id="ods136",
        field="predictiontimeutc",
        grid=False,
        variables=[
            "predictionquality",
            "predictions_silinearregressionforecast",
            "predictions_categoricalsiprediction_from_minus_inf_to_minus_400",
            "predictions_categoricalsiprediction_from_minus_400_to_minus_200",
            "predictions_categoricalsiprediction_from_minus_200_to_0",
            "predictions_categoricalsiprediction_from_0_to_200",
            "predictions_categoricalsiprediction_from_200_to_400",
            "predictions_categoricalsiprediction_from_400_to_inf",
        ],
        measured=None,
        first="2022-12-01",
        span=("2022-12-31T23:00", None),
        units={"predictions_silinearregressionforecast": "MW", "predictionquality": "1"},
    ),
}
_SLEEP_S = 2.0
_PROB = "predictions_categoricalsiprediction_"


def _window(spec: dict, start: pd.Timestamp) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Month ``[start, next month)`` clipped to the dataset's span (naive UTC)."""
    lo, hi = spec["span"]
    a, b = start, start + pd.offsets.MonthBegin(1)
    if lo is not None:
        a = max(a, pd.Timestamp(lo))
    if hi is not None:
        b = min(b, pd.Timestamp(hi))
    return a, b


def _grid(spec: dict, start: pd.Timestamp) -> pd.DatetimeIndex:
    """The 15-minute grid of the monthly window at ``start``."""
    a, b = _window(spec, start)
    return pd.date_range(a, b, freq="15min", inclusive="left") if a < b else pd.DatetimeIndex([])


def export_csv(
    dataset_id: str, field: str, start: pd.Timestamp, end: pd.Timestamp, session=None
) -> str:
    """CSV text of rows with ``start <= field < end`` (naive UTC), keyless bulk export.

    Args:
        dataset_id: Elia portal dataset id.
        field: Datetime field to window on.
        start: Window start, naive UTC.
        end: Window end (exclusive), naive UTC.
        session: Optional ``requests.Session``.

    Returns:
        Semicolon-separated CSV text with a header row.
    """
    fmt = "%Y-%m-%dT%H:%M:%S"
    query = urlencode(
        {
            "where": f"{field}>=date'{start.strftime(fmt)}' and {field}<date'{end.strftime(fmt)}'",
            "order_by": field,
            "delimiter": ";",
        }
    )
    url = f"{BASE_URL}/{dataset_id}/exports/csv?{query}"
    getter = session or requests
    last: Exception | None = None
    for attempt in range(5):
        try:
            resp = getter.get(url, headers={"User-Agent": USER_AGENT}, timeout=600)
            if resp.status_code in (429, 503):
                time.sleep(30 * (attempt + 1))
                continue
            resp.raise_for_status()
            time.sleep(_SLEEP_S)
            return resp.content.decode("utf-8-sig")
        except requests.RequestException as exc:
            last = exc
            time.sleep(10 * (attempt + 1))
    raise RuntimeError(f"Elia export of {dataset_id} failed: {last}")


def _utc(col: pd.Series) -> pd.Series:
    return pd.to_datetime(col, utc=True).dt.tz_convert(None).astype("datetime64[ns]")


def parse_csv(text: str, spec: dict) -> xr.Dataset:
    """Turn an export into a dataset on ``time``, with no grid applied.

    Args:
        text: CSV text from :func:`export_csv`.
        spec: Entry of :data:`DATASETS`.

    Returns:
        Dataset on ``time`` (UTC) with float32 variables and an int8 ``quality`` code (-1
        unknown); absent columns are NaN. Duplicate times keep the last row. For the forecast,
        ``time`` is the prediction time and ``forecasted_time`` the quarter-hour predicted.
    """
    df = pd.read_csv(io.StringIO(text), sep=";", dtype=str)
    if df.empty:
        return xr.Dataset()
    frame = pd.DataFrame({"time": _utc(df[spec["field"]])})
    for name in spec["variables"]:
        col = df[name] if name in df else pd.Series(np.nan, index=df.index)
        frame[name] = pd.to_numeric(col, errors="coerce").astype("float32")
    qcol = "qualitystatus" if "qualitystatus" in df else "quality_status"
    quality = df[qcol] if qcol in df else pd.Series(np.nan, index=df.index)
    frame["quality"] = quality.map(QUALITY).fillna(-1).astype("int8")
    if not spec["grid"]:
        frame["forecasted_time"] = _utc(df["predictions_forecastedtimeutc"])
    frame = frame.drop_duplicates("time", keep="last").sort_values("time")
    return xr.Dataset.from_dataframe(frame.set_index("time"))


def common_prices(pre: xr.Dataset, post: xr.Dataset) -> xr.Dataset:
    """Both price groups on one ``time`` axis with a shared schema.

    Args:
        pre: ``price_pre2024`` group (ods047).
        post: ``price`` group (ods134).

    Returns:
        Dataset with ``systemimbalance``, ``alpha``, ``marginalincrementalprice``,
        ``marginaldecrementalprice``, ``positiveimbalanceprice``, ``negativeimbalanceprice``
        (the single ``imbalanceprice`` after the seam is both) and ``source_dataset``
        (``"ods047"`` / ``"ods134"``), sorted by time.
    """
    cols = [*_PRICE_COMMON, "positiveimbalanceprice", "negativeimbalanceprice"]
    post = post.assign(
        positiveimbalanceprice=post["imbalanceprice"], negativeimbalanceprice=post["imbalanceprice"]
    )
    parts = []
    for ds, src in ((pre, "ods047"), (post, "ods134")):
        part = ds[cols].load()
        part["source_dataset"] = ("time", np.full(part.sizes["time"], src))
        parts.append(part)
    return xr.concat(parts, "time").sortby("time")


class EliaImbalanceProvider(BaseProvider):
    """One month of an Elia imbalance dataset per partition, written once complete.

    Args:
        dataset: Key of :data:`DATASETS`.
    """

    name = "elia_imbalance"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/elia_imbalance.icechunk"
    guard_memory = False

    def __init__(self, dataset: str = "price", config=None):
        if dataset not in DATASETS:
            raise ValueError(f"unknown dataset {dataset!r}; one of {sorted(DATASETS)}")
        super().__init__(config=config)
        self.dataset = dataset
        self.spec = DATASETS[dataset]
        self.group = dataset
        self.name = f"elia_imbalance_{dataset}"

    def _complete_at(self, start: pd.Timestamp) -> pd.Timestamp:
        """When the month at ``start`` is final upstream (naive UTC)."""
        a, b = _window(self.spec, start)
        lag = VALIDATION_LAG if self.spec["grid"] else pd.Timedelta(0)
        return b + lag

    def partitions(self, start=None, end=None) -> pd.DatetimeIndex:
        """Month starts from ``start`` (default: the dataset's first) that are final upstream."""
        start = pd.Timestamp(start or self.spec["first"])
        end = pd.Timestamp(end) if end is not None else pd.Timestamp.now("UTC").tz_localize(None)
        out = []
        for s in pd.date_range(start, end, freq="MS"):
            a, b = _window(self.spec, s)
            if a < b and self._complete_at(s) <= end:
                out.append(s)
        return pd.DatetimeIndex(out)

    def missing_timesteps(self, desired):
        """Partitions in ``desired`` with no stored time inside their window."""
        desired = list(desired)
        stored = existing_times(self.get_icechunk_repo(), append_dim="time", group=self.group)
        if stored.size == 0:
            return desired
        out = []
        for t in desired:
            a, b = _window(self.spec, pd.Timestamp(t))
            if not ((stored >= np.datetime64(a, "ns")) & (stored < np.datetime64(b, "ns"))).any():
                out.append(t)
        return out

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        a, b = _window(self.spec, pd.Timestamp(it))
        if a >= b:
            return []
        text = export_csv(self.spec["id"], self.spec["field"], a, b)
        if text.count("\n") < 2:
            return []
        path = pathlib.Path(temp_dir) / f"{self.dataset}_{a:%Y%m%dT%H%M}.csv"
        path.write_text(text, encoding="utf-8")
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        spec = self.spec
        a, b = _window(spec, pd.Timestamp(it))
        ds = parse_csv(pathlib.Path(input_files[0]).read_text(encoding="utf-8"), spec)
        if ds.sizes.get("time", 0) == 0:
            return xr.Dataset()
        if spec["grid"]:
            grid = _grid(spec, pd.Timestamp(it))
            ds = ds.reindex(time=grid)
            ds["quality"] = ds["quality"].fillna(-1).astype("int8")
            if not bool(ds[spec["measured"]].notnull().values[-1]):
                logger.info(f"{self.name}: window {grid[0]} not complete upstream yet; skipping")
                return xr.Dataset()
        for name in spec["variables"]:
            ds[name].attrs["units"] = spec["units"].get(name, "EUR/MWh" if spec["grid"] else "1")
        if not spec["grid"]:
            for name in spec["variables"]:
                if name.startswith(_PROB):
                    ds[name].attrs["units"] = "1"
        ds["quality"].attrs.update(
            long_name="upstream quality status",
            flag_values=np.array([-1, 0, 1, 2], dtype="int8"),
            flag_meanings="unknown NotValidated Validated(Valid) DataIssue(Invalid)",
        )
        ds.attrs.update(
            title=f"Elia Open Data {spec['id']}",
            source=f"Elia Open Data Portal dataset {spec['id']}",
            source_dataset=spec["id"],
            source_url=f"https://opendata.elia.be/explore/dataset/{spec['id']}/",
            license=LICENSE,
            license_url=LICENSE_URL,
            attribution=ATTRIBUTION,
            time_convention=(
                "UTC; start of the 15-minute imbalance settlement period"
                if spec["grid"]
                else "UTC; time the forecast was made (predictiontimeutc)"
            ),
            seam="2024-05-21T22:00Z (2024-05-22 00:00 Belgian time): ods047 -> ods134",
        )
        return ds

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

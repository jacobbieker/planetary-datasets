"""Elia Open Data (Belgium): measured vs forecast load, wind and solar, 15 min.

Source: the Elia Open Data Portal (Opendatasoft), datasets ``ods001`` (total load),
``ods031`` (wind), ``ods032`` (solar, to 2026-10-25) and ``ods209`` (solar, from
2026-10-26), through the keyless bulk export endpoint ``/exports/csv``.

Licence, as stated on https://opendata.elia.be/pages/licence/ ("Elia Open Data License"):
"The data provided for are governed by Creative Commons Attribution 4.0 International
Public License ("Public License" or "CC BY 4.0"). This Public License is governed by
Belgian law." Attribution: Elia Transmission Belgium SA.

Store ``bkr/obs/grid/elia.icechunk``, one Zarr group per dataset (UTC, naive ``time``)::

    load        ods001, 2014-12-31T23:00 on                     (time)
    wind        ods031, 5 region/connection series        (time, series)
    solar_hist  ods032, 14 regions, 2020-10 to 2026-10-25 (time, series)
    solar       ods209, region x connection, 2026-10-26 on (time, series)

Open one with ``xr.open_zarr(store, group="wind", consolidated=False)``. Values are MW
(``loadfactor`` is a fraction). Monthly windows are written only once complete, so the
store trails the portal by up to a month; forecast columns extend past the measurements
within a window as published.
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

BASE_URL = "https://opendata.elia.be/api/explore/v2.1/catalog/datasets"
USER_AGENT = "planetary-datasets (elia-open-data)"
LICENSE = (
    "The data provided for are governed by Creative Commons Attribution 4.0 International "
    'Public License ("Public License" or "CC BY 4.0"). '
    "This Public License is governed by Belgian law."
)
LICENSE_URL = "https://opendata.elia.be/pages/licence/"
ATTRIBUTION = "Elia Transmission Belgium SA (Elia Open Data Portal), CC BY 4.0"

_FORECAST = (
    "mostrecentforecast mostrecentconfidence10 mostrecentconfidence90 dayaheadforecast "
    "dayaheadconfidence10 dayaheadconfidence90"
).split()
_DA11 = "dayahead11hforecast dayahead11hconfidence10 dayahead11hconfidence90".split()
_WEEK = "weekaheadforecast weekaheadconfidence10 weekaheadconfidence90".split()

_WIND_SERIES = [
    f"{r}|{o}|{g}"
    for r, o, g in [
        ("Federal", "Offshore", "Elia"),
        ("Flanders", "Onshore", "Dso"),
        ("Flanders", "Onshore", "Elia"),
        ("Wallonia", "Onshore", "Dso"),
        ("Wallonia", "Onshore", "Elia"),
    ]
]
_PV_HIST_SERIES = (
    "Antwerp Belgium Brussels East-Flanders Flanders Flemish-Brabant Hainaut Limburg Liège "
    "Luxembourg Namur Wallonia Walloon-Brabant West-Flanders"
).split()
_PV_SERIES = [
    f"{r}|{g}"
    for r in (
        "Antwerpen Belgium BrabantWallon Brussel Hainaut Liege Limburg Luxembourg Namur "
        "OostVlaanderen VlaamsBrabant WestVlaanderen"
    ).split()
    for g in ("DSO", "TSO", "Total")
]

#: Per dataset: portal id, series key columns (None: a single series), the fixed series list,
#: variables, the column whose presence at the end of a window marks it complete, and the
#: instants the dataset covers (naive UTC, end exclusive; None: open).
DATASETS = {
    "load": dict(
        id="ods001",
        keys=None,
        series=None,
        variables=["totalload", *_FORECAST, "weekaheadforecast"],
        measured="totalload",
        first="2014-12-01",
        span=("2014-12-31T23:00", None),
    ),
    "wind": dict(
        id="ods031",
        keys=["region", "offshoreonshore", "gridconnectiontype"],
        series=_WIND_SERIES,
        variables=[
            "measured",
            *_FORECAST[:3],
            *_DA11,
            *_FORECAST[3:],
            *_WEEK,
            "monitoredcapacity",
            "loadfactor",
        ],
        measured="measured",
        first="2014-12-01",
        span=("2014-12-31T23:00", None),
    ),
    "solar_hist": dict(
        id="ods032",
        keys=["region"],
        series=_PV_HIST_SERIES,
        variables=[
            "measured",
            *_FORECAST[:3],
            *_DA11,
            *_FORECAST[3:],
            *_WEEK,
            "monitoredcapacity",
            "loadfactor",
        ],
        measured="measured",
        first="2020-09-01",
        span=("2020-09-30T22:00", "2026-10-25T23:00"),
    ),
    "solar": dict(
        id="ods209",
        keys=["region", "gridconnectiontype"],
        series=_PV_SERIES,
        variables=[
            "measured_upscaled",
            *_FORECAST[:3],
            *_DA11,
            *_FORECAST[3:],
            "dayplustenforecast",
            "dayplustenforecastconfidence10",
            "dayplustenforecastconfidence90",
            "monitoredcapacity",
        ],
        measured="measured_upscaled",
        first="2026-10-01",
        span=("2026-10-25T23:00", None),
    ),
}
STEP = pd.Timedelta("15min")
_SLEEP_S = 2.0  # the portal has been seen refusing bursts ("too many simultaneous requests").


def _grid(spec: dict, start: pd.Timestamp) -> pd.DatetimeIndex:
    """The 15-minute grid of the monthly window at ``start``, clipped to the dataset's span."""
    grid = pd.date_range(start, start + pd.offsets.MonthBegin(1), freq="15min", inclusive="left")
    lo, hi = spec["span"]
    if lo is not None:
        grid = grid[grid >= pd.Timestamp(lo)]
    if hi is not None:
        grid = grid[grid < pd.Timestamp(hi)]
    return grid


def export_csv(dataset_id: str, start: pd.Timestamp, end: pd.Timestamp, session=None) -> str:
    """CSV text of one window ``[start, end)`` of a dataset, keyless bulk export.

    Args:
        dataset_id: Elia portal dataset id.
        start: Window start, naive UTC.
        end: Window end (exclusive), naive UTC.
        session: Optional ``requests.Session``.

    Returns:
        Semicolon-separated CSV text with a header row.
    """
    fmt = "%Y-%m-%dT%H:%M:%S"
    query = urlencode(
        {
            "where": f"datetime>=date'{start.strftime(fmt)}' and datetime<date'{end.strftime(fmt)}'",
            "order_by": "datetime",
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


def parse_csv(text: str, spec: dict) -> xr.Dataset:
    """Turn an export into a dataset on its own rows, with no grid applied.

    Args:
        text: CSV text from :func:`export_csv`.
        spec: Entry of :data:`DATASETS`.

    Returns:
        Dataset on ``time`` (and ``series`` for keyed datasets) with float32 variables;
        absent columns are NaN. Rows whose series is not in ``spec["series"]`` are dropped.
    """
    df = pd.read_csv(io.StringIO(text), sep=";", dtype=str)
    if df.empty:
        return xr.Dataset()
    frame = pd.DataFrame(
        {
            "time": pd.to_datetime(df["datetime"], utc=True)
            .dt.tz_convert(None)
            .astype("datetime64[ns]")
        }
    )
    for name in spec["variables"]:
        col = df[name] if name in df else pd.Series(np.nan, index=df.index)
        frame[name] = pd.to_numeric(col, errors="coerce").astype("float32")
    if spec["keys"] is None:
        return xr.Dataset.from_dataframe(
            frame.drop_duplicates("time", keep="last").set_index("time")
        )
    frame["series"] = df[spec["keys"]].astype(str).agg("|".join, axis=1)
    known = frame["series"].isin(spec["series"])
    if not known.all():
        logger.warning(
            f"dropping {int((~known).sum())} rows of unlisted series: {sorted(set(frame['series'][~known]))[:5]}"
        )
    frame = (
        frame[known].drop_duplicates(["time", "series"], keep="last").set_index(["time", "series"])
    )
    return xr.Dataset.from_dataframe(frame)


class EliaOpenDataProvider(BaseProvider):
    """One month of an Elia open dataset per partition, written once the month is complete.

    Args:
        dataset: Key of :data:`DATASETS`.
    """

    name = "elia_open_data"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/elia.icechunk"
    alignment_coords = ("series",)
    guard_memory = False

    def __init__(self, dataset: str = "load", config=None):
        if dataset not in DATASETS:
            raise ValueError(f"unknown dataset {dataset!r}; one of {sorted(DATASETS)}")
        super().__init__(config=config)
        self.dataset = dataset
        self.spec = DATASETS[dataset]
        self.group = dataset
        self.name = f"elia_{dataset}"

    def partitions(self, start=None, end=None) -> pd.DatetimeIndex:
        """Month starts from ``start`` (default: the dataset's first) whose window has ended."""
        start = pd.Timestamp(start or self.spec["first"])
        end = pd.Timestamp(end) if end is not None else pd.Timestamp.now("UTC").tz_localize(None)
        starts = pd.date_range(start, end, freq="MS")
        return starts[
            [len(g) > 0 and g[-1] + STEP <= end for g in (_grid(self.spec, s) for s in starts)]
        ]

    def _key(self, it) -> pd.Timestamp:
        grid = _grid(self.spec, pd.Timestamp(it))
        return grid[0] if len(grid) else pd.Timestamp(it)

    def missing_timesteps(self, desired):
        """Partitions in ``desired`` whose first step is not yet in this dataset's group."""
        desired = list(desired)
        stored = existing_times(self.get_icechunk_repo(), append_dim="time", group=self.group)
        if stored.size == 0:
            return desired
        return [t for t in desired if np.datetime64(self._key(t), "ns") not in stored]

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        grid = _grid(self.spec, pd.Timestamp(it))
        if len(grid) == 0:
            return []
        text = export_csv(self.spec["id"], grid[0], grid[-1] + STEP)
        if text.count("\n") < 2:
            return []
        path = pathlib.Path(temp_dir) / f"{self.dataset}_{grid[0]:%Y%m%dT%H%M}.csv"
        path.write_text(text, encoding="utf-8")
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        grid = _grid(self.spec, pd.Timestamp(it))
        ds = parse_csv(pathlib.Path(input_files[0]).read_text(encoding="utf-8"), self.spec)
        if ds.sizes.get("time", 0) == 0:
            return xr.Dataset()
        ds = ds.reindex(time=grid)
        if self.spec["series"] is not None:
            ds = ds.reindex(series=self.spec["series"])
        # Complete only once the final step is measured (upstream lags the month end by hours).
        measured = ds[self.spec["measured"]].notnull()
        measured = measured.any("series") if "series" in measured.dims else measured
        if not bool(measured.values[-1]):
            logger.info(f"{self.name}: window {grid[0]} not complete upstream yet; skipping")
            return xr.Dataset()
        for name in self.spec["variables"]:
            ds[name].attrs["units"] = "fraction" if name == "loadfactor" else "MW"
        ds.attrs.update(
            title=f"Elia Open Data {self.spec['id']}",
            source=f"Elia Open Data Portal dataset {self.spec['id']}",
            source_url=f"https://opendata.elia.be/explore/dataset/{self.spec['id']}/",
            license=LICENSE,
            license_url=LICENSE_URL,
            attribution=ATTRIBUTION,
            time_convention="UTC; the portal's datetime field, start of the 15-minute interval",
        )
        if self.spec["keys"]:
            ds.attrs["series_key"] = "|".join(self.spec["keys"])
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

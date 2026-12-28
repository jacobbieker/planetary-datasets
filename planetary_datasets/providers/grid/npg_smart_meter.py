"""Northern Powergrid aggregated smart-meter data, half-hourly, by LV feeder or substation.

Northern Powergrid (the North East, Yorkshire and North Lincolnshire DNO) publishes, from
November 2023, half-hourly smart-meter consumption summed over at least five meters per
secondary substation (``substation``) and per LV feeder (``feeder``), as one CSV zip per month
and level on its Opendatasoft portal (anonymous download of the dataset's exports).

Each month of each level is its own Zarr group, ``<level>/<YYYYMM>``, of one store. The group
has a ``time`` axis of the month's half-hours (UTC; the 30 March 2025 file holds the 01:00-02:00
hour, so the stamps are not local clock time) and a ``feeder`` (or ``substation``) axis holding
the units in that month's file. Values are blank where fewer than five meters responded (about
29% of the July 2025 feeder rows); they stay NaN, as do unit-times absent from the file.
Rows whose unit id and time repeat (the November 2023 substation file has 4,320 such pairs,
two units sharing one id) cannot be attributed and are dropped, counted in
``ambiguous_rows_dropped``.

Import only. The data are the active IMPORT register (Wh) and the reactive import register
(VArh) of the smart meters, summed. No export register is published, so behind-the-meter
generation is not netted: self-consumed generation only lowers the import, and exported
generation is not seen. Source: the dataset's methodology attachment (March 2025).

Licence: Northern Powergrid Open Data Licence v1.0
(https://northernpowergrid.opendatasoft.com/p/opendatalicence/): worldwide, royalty-free,
perpetual, non-exclusive; copy, adapt and exploit commercially and non-commercially; the
attribution statement "Supported by Northern Powergrid Open Data" must be displayed where the
Information is used, with a link to the Licence where possible; personal data and Northern
Powergrid's logos and other IP are excluded; no endorsement is implied. Approved for use by the
user on 2026-12-28.

The dataset page says it "does require a login to view" its records; the export files are
served by the portal's API without credentials, and nothing here logs in or registers.

Environment: none.
"""

from __future__ import annotations

import pathlib
import urllib.error
import urllib.request
import zipfile

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries
from planetary_datasets.common.store import holds_data

DATASET_URL = (
    "https://northernpowergrid.opendatasoft.com/api/explore/v2.1/catalog/datasets/"
    "aggregated-smart-metering-data"
)
PAGE_URL = (
    "https://northernpowergrid.opendatasoft.com/explore/dataset/aggregated-smart-metering-data/"
)
LICENSE_URL = "https://northernpowergrid.opendatasoft.com/p/opendatalicence/"
LICENSE_NAME = "Northern Powergrid Open Data Licence v1.0"
ATTRIBUTION = "Supported by Northern Powergrid Open Data"
STORE_PREFIX = "bkr/obs/grid/npg_smart_meter.icechunk"
USER_AGENT = "planetary-datasets (npg-smart-meter)"
FIRST_MONTH = pd.Timestamp("2023-11-01")
LEVELS = ("feeder", "substation")
VALUES = {
    "aggregated_device_count_active": ("device_count_active", "1"),
    "primary_consumption_active_import": ("primary_active_import_wh", "Wh"),
    "secondary_consumption_active_import": ("secondary_active_import_wh", "Wh"),
    "total_consumption_active_import": ("total_active_import_wh", "Wh"),
    "aggregated_device_count_reactive": ("device_count_reactive", "1"),
    "total_consumption_reactive_import": ("total_reactive_import_varh", "VArh"),
}
NA_VALUES = ["NA", ""]
MIN_METERS = 5
#: value variables hidden when the meter count behind them is below :data:`MIN_METERS`
MASKED_BY = {
    "device_count_active": (
        "primary_active_import_wh",
        "secondary_active_import_wh",
        "total_active_import_wh",
    ),
    "device_count_reactive": ("total_reactive_import_varh",),
}


VALUE_NAMES = tuple(name for name, _ in VALUES.values())


def filled_steps(ds: xr.Dataset) -> np.ndarray:
    """Boolean per half-hour: True when any unit holds any value at that step."""
    return np.logical_or.reduce(
        [ds[name].notnull().any(dim=ds[name].dims[1]).values for name in VALUE_NAMES]
    )


def export_url(level: str, month: pd.Timestamp) -> str:
    """The anonymous export URL of one level and month."""
    stamp = f"{pd.Timestamp(month):%B%Y}".lower()
    return f"{DATASET_URL}/alternative_exports/npg_{level}_{stamp}_zip"


def get_file(url: str, dest: pathlib.Path, timeout: float = 900.0) -> pathlib.Path:
    """Download ``url`` to ``dest``; a 4xx raises FileNotFoundError, others are retried."""

    def attempt() -> pathlib.Path:
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                with open(dest, "wb") as handle:
                    while chunk := response.read(1 << 20):
                        handle.write(chunk)
        except urllib.error.HTTPError as exc:
            if exc.code in (401, 403, 404, 410):
                raise FileNotFoundError(f"{url}: HTTP {exc.code}") from exc
            raise
        return dest

    errors: list[BaseException] = []

    def permanent(exc: BaseException) -> bool:
        if isinstance(exc, PERMANENT_ERRORS):
            errors.append(exc)
            return True
        return False

    result = with_retries(attempt, url, retries=4, backoff=5.0, is_permanent=permanent)
    if errors:
        raise errors[0]
    if result is None:  # pragma: no cover - permanent errors are re-raised above
        raise FileNotFoundError(url)
    return result


def parse_time(stamps: pd.Series) -> pd.Series:
    """UTC times from the stamp styles of the exports.

    ``dd/mm/YYYY`` (midnight) and ``dd/mm/YYYY HH:MM:SS`` in most months; the first month,
    November 2023, uses ISO ``YYYY-mm-dd HH:MM:SS[.fff]``. Anything else raises.
    """
    text = stamps.astype(str)
    iso = text.str.match(r"^\d{4}-\d{2}-\d{2}")
    out = pd.Series(pd.NaT, index=text.index, dtype="datetime64[ns]")
    day_first = text[~iso]
    day_first = day_first.where(day_first.str.contains(" "), day_first + " 00:00:00")
    out[~iso] = pd.to_datetime(day_first, format="%d/%m/%Y %H:%M:%S")
    out[iso] = pd.to_datetime(text[iso], format="ISO8601")
    return out


def read_csv(path: str | pathlib.Path, level: str) -> pd.DataFrame:
    """The month's CSV (from the zip) with typed columns."""
    keys = ["secondary_substation_id"] + (["lv_feeder_id"] if level == "feeder" else [])
    names = (
        keys
        + ["secondary_substation_name", "substation_geo_location", "data_collection_log_timestamp"]
        + (["lv_feeder_name"] if level == "feeder" else [])
        + list(VALUES)
    )
    with zipfile.ZipFile(path) as archive:
        member = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
        with archive.open(member) as handle:
            frame = pd.read_csv(
                handle,
                usecols=lambda column: column.lower() in names,
                dtype=str,
                na_values=NA_VALUES,
                keep_default_na=False,
            )
    frame.columns = [column.lower() for column in frame.columns]
    for column in VALUES:
        frame[column] = pd.to_numeric(frame[column])
    frame["time"] = parse_time(frame.pop("data_collection_log_timestamp"))
    return frame


def to_dataset(frame: pd.DataFrame, level: str, month: pd.Timestamp) -> xr.Dataset:
    """One month of one level as a dense (time, unit) dataset."""
    axis = level
    keys = ["secondary_substation_id"] + (["lv_feeder_id"] if level == "feeder" else [])
    month = pd.Timestamp(month).to_period("M").to_timestamp()
    repeated = frame.duplicated(keys + ["time"], keep=False)
    ambiguous = int(repeated.sum())
    frame = frame[~repeated]
    outside = (frame["time"] < month) | (frame["time"] >= month + pd.offsets.MonthBegin(1))
    if outside.any():
        raise ValueError(f"{int(outside.sum())} rows fall outside {month:%Y-%m}")
    units = frame.drop_duplicates(keys).sort_values(keys).reset_index(drop=True)
    unit_code = pd.MultiIndex.from_frame(units[keys])
    row_unit = unit_code.get_indexer(pd.MultiIndex.from_frame(frame[keys]))
    times = pd.date_range(month, month + pd.offsets.MonthBegin(1), freq="30min", inclusive="left")
    row_time = times.get_indexer(frame["time"])
    if (row_time < 0).any():
        raise ValueError("a timestamp is off the half-hour grid")
    data = {}
    for column, (name, units_label) in VALUES.items():
        array = np.full((len(times), len(units)), np.nan)
        array[row_time, row_unit] = frame[column].to_numpy(dtype="float64", na_value=np.nan)
        data[name] = (("time", axis), array, {"units": units_label})
    masked = 0
    for count_name, value_names in MASKED_BY.items():
        few = data[count_name][1] < MIN_METERS
        for name in value_names:
            values = data[name][1]
            masked += int((few & ~np.isnan(values)).sum())
            values[few] = np.nan
    coords = {"time": times.to_numpy(dtype="datetime64[ns]")}
    attrs_cols = {
        "substation_id": units["secondary_substation_id"].to_numpy(dtype=str),
        "substation_name": units["secondary_substation_name"].fillna("").to_numpy(dtype=str),
    }
    if level == "feeder":
        attrs_cols["feeder_id"] = units["lv_feeder_id"].to_numpy(dtype=str)
        attrs_cols["feeder_name"] = units["lv_feeder_name"].fillna("").to_numpy(dtype=str)
    geo = units["substation_geo_location"].str.split(",", expand=True)
    attrs_cols["latitude"] = pd.to_numeric(geo[0], errors="coerce").to_numpy("float64")
    attrs_cols["longitude"] = pd.to_numeric(geo[1], errors="coerce").to_numpy("float64")
    for name, values in attrs_cols.items():
        data[name] = (axis, values)
    ds = xr.Dataset(data, coords=coords)
    ds.attrs = {
        "title": f"Northern Powergrid aggregated smart-meter data by {level}, {month:%B %Y}",
        "source": "Northern Powergrid, Aggregated Smart Metering Data",
        "source_url": PAGE_URL,
        "license": LICENSE_NAME,
        "license_url": LICENSE_URL,
        "attribution": ATTRIBUTION,
        "citation": ATTRIBUTION,
        "license_note": (
            "Northern Powergrid Open Data Licence v1.0: use, adapt and exploit freely, "
            "commercially or not, with the attribution 'Supported by Northern Powergrid Open "
            "Data' displayed where used; personal data and logos are excluded. "
            "Approved for use by the user on 2026-12-28."
        ),
        "level": level,
        "month": f"{month:%Y-%m}",
        "time_convention": (
            "UTC; the stamp labels the START of the half-hour (a month runs 00:00 to 23:30 and a "
            "day holds 48 stamps from 00:00). The methodology says only 'half-hourly timestamp "
            "for which the aggregated consumption data collection represents'; start-of-period "
            "is inferred from that range"
        ),
        "registers": "active import (Wh) and reactive import (VArh) only",
        "generation_netting": (
            "not netted: import register only, no export register is published; "
            "behind-the-meter generation only reduces the import"
        ),
        "ambiguous_rows_dropped": ambiguous,
        "ambiguous_rows_note": (
            "rows whose unit id and time occur more than once, whether the repeated values are "
            "identical or differ (for example two units sharing an id), cannot be attributed and "
            "are all left out"
        ),
        "masked_below_five_meters": masked,
        "masked_note": (
            "values are set to NaN where the meter count behind them is below 5, as a "
            "disclosure guard; the counts themselves are kept"
        ),
        "minimum_meters": "values are published only where at least five meters responded",
    }
    return ds


class NpgSmartMeterProvider(BaseProvider):
    """One month of one level per partition; each is its own group of the store."""

    name = "grid-npg-smart-meter"
    store_prefix = STORE_PREFIX
    append_dim = "time"
    alignment_coords = ()
    guard_memory = False
    names_in_writer = True
    level = "feeder"

    def __init__(self, config=None, level: str = "feeder"):
        """Build the provider for one level (``feeder`` or ``substation``)."""
        super().__init__(config=config)
        if level not in LEVELS:
            raise ValueError(f"level must be one of {LEVELS}, not {level!r}")
        self.level = level
        self.name = f"grid-npg-smart-meter-{level}"

    def group_for(self, it) -> str:
        """Zarr group of the month containing ``it``."""
        return f"{self.level}/{pd.Timestamp(it):%Y%m}"

    def missing_timesteps(self, desired):
        """Months of ``desired`` absent from the store or holding half-hours with no data."""
        repo = self.get_icechunk_repo()
        session = repo.readonly_session("main")
        missing = []
        for t in desired:
            group = self.group_for(t)
            if not holds_data(repo, group, session=session):
                missing.append(t)
                continue
            stored = xr.open_zarr(session.store, group=group, consolidated=False)
            if not filled_steps(stored).all():
                missing.append(t)
        return missing

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the month's export; [] when Northern Powergrid has not published it."""
        month = pd.Timestamp(it).to_period("M").to_timestamp()
        if month < FIRST_MONTH:
            return []
        try:
            path = get_file(export_url(self.level, month), pathlib.Path(temp_dir) / "export.zip")
        except FileNotFoundError:
            logger.info(f"{self.name}: no export for {month:%Y-%m}")
            return []
        return [str(path)]

    def process(
        self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs
    ) -> xr.Dataset:
        """Build the month's dense dataset."""
        self.group = self.group_for(it)
        return to_dataset(read_csv(input_files[0], self.level), self.level, pd.Timestamp(it))

    def write_to_icechunk(self, repo, processed):
        """Write the month into its group (set by :meth:`process`), or repair its empty steps."""
        from planetary_datasets.common.store import write_to_icechunk

        if holds_data(repo, self.group):
            return self.fill_empty_steps(repo, processed)
        return write_to_icechunk(
            repo,
            processed,
            append_dim=self.append_dim,
            message=f"{self.name}: {pd.Timestamp(processed['time'].values[0]):%Y-%m}",
            alignment_coords=self.alignment_coords,
            group=self.group,
        )

    def fill_empty_steps(self, repo, processed) -> bool:
        """Region-write half-hours empty in the stored month and filled in ``processed``.

        The stored month keeps its dense half-hour axis, so ``time`` never changes and stored
        values are never touched. Units absent from the stored month are left out. Returns
        False when nothing is new.
        """
        session = repo.writable_session("main")
        old = xr.open_zarr(session.store, group=self.group, consolidated=False)
        if not np.array_equal(old["time"].values, processed["time"].values):
            raise ValueError(f"{self.group}: stored time axis is not the month's half-hour grid")
        todo = ~filled_steps(old) & filled_steps(processed)
        if not todo.any():
            return False
        keys = ["substation_id"] + (["feeder_id"] if self.level == "feeder" else [])
        index = pd.MultiIndex.from_arrays([processed[k].values for k in keys])
        position = index.get_indexer(pd.MultiIndex.from_arrays([old[k].values for k in keys]))
        if (position < 0).any() or len(index) > len(old[self.level]):
            logger.warning(
                f"{self.group}: units differ from the stored month; only stored units are filled"
            )
        known = position >= 0
        edges = np.flatnonzero(np.diff(np.concatenate([[0], todo.astype(int), [0]])))
        for start, stop in zip(edges[::2], edges[1::2]):
            part = {}
            for name in VALUE_NAMES:
                values = processed[name].values[start:stop][:, position.clip(0)]
                values[:, ~known] = np.nan
                part[name] = (("time", self.level), values)
            xr.Dataset(part).to_zarr(
                session.store,
                group=self.group,
                region={"time": slice(int(start), int(stop)), self.level: slice(None)},
                consolidated=False,
            )
        session.commit(f"{self.name}: fill {int(todo.sum())} half-hours of {self.group}")
        return True

"""SSEN and NGED aggregated smart-meter usage by LV feeder, from the SDR UK SENSE platform.

The Smart Energy Data Service (SENSE, https://data.sdr-sense.org.uk, run by Energy Systems
Catapult for UKRI Smart Data Research UK) republishes two DNO smart-meter datasets as monthly
parquet tables, ``ssen_aggregated_smart_meter_usage`` and ``nged_aggregated_smart_meter_usage``:
half-hourly active-import consumption per LV feeder, each value aggregated by the DNO over at
least five meters, joined to the feeder's secondary-substation location and output area (LSOA,
or DZ in Scotland). Import only: behind-the-meter generation only lowers the import and no
export register is published.

Access is the platform's documented API (OpenAPI at ``/openapi``): a download job is created
with ``POST /api/v1/jobs/downloads/{name}`` and polled with ``GET /api/v1/jobs/downloads`` until
it is complete, which yields a presigned link to a zip holding one stored parquet file. The API
key (``Authorization: Bearer``) is read at run time from the file named by the environment
variable ``SDR_SENSE_API_KEY_FILE``. The job list holds every user's jobs, so only the entry
with this run's own job id is ever read, and the key, job ids and download links are never
logged, raised or stored (see :func:`scrub`).

Layout, per DNO store ``bkr/obs/grid/sdr_<dno>.icechunk``: one group per UTC month ``YYYYMM``
with a dense ``(time, feeder)`` grid of 30-minute steps from the month's start (``time`` is
fixed and strictly increasing, whatever the source holds) and the variables
``device_count_active`` and ``total_active_import`` exactly as published (float64, NaN where the
source has no row), the ``ingested`` flag per step (True where any feeder has a value), and
per-feeder coordinates (``feeder_id`` from the source ``dataset_id``, substation and feeder ids,
latitude, longitude, output area code and name, region). Nothing is masked or rounded and the
source's unit (Wh per half hour, UTC stamps) is kept. The source repeats some feeder-times; the
value is stored once, the number of repeats is the ``repeated_rows`` attribute (months written
before it existed lack it) and differing repeats are counted in ``conflicting_repeats`` with the
last one kept. Rows whose stamp is off the half-hour grid are written as published to the
group ``YYYYMM/off_grid``. A month
whose full table is not yet published is read from its ``_partial`` table and marked
``source_partial``; when the full table appears it replaces the group in a new commit, which
keeps the earlier version in the repository history.

Licence: CC-BY-4.0 as shown on each dataset page ("Covered under terms of Open Govt. Licence");
the platform's terms make datasets subject to their own licence conditions. Attribution:
"Energy Systems Catapult / SENSE platform; source DNO <SSEN or NGED>".
"""

from __future__ import annotations

import json
import os
import pathlib
import re
import time
import urllib.error
import urllib.request
import zipfile

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import download_one
from planetary_datasets.common.store import holds_data

API_URL = "https://data.sdr-sense.org.uk"
KEY_FILE_ENV = "SDR_SENSE_API_KEY_FILE"
ORGANISATION = "energy_systems_catapult"
USER_AGENT = "planetary-datasets (sdr-sense reader)"
DATASETS = {
    "ssen": ("ssen_aggregated_smart_meter_usage", "SSEN"),
    "nged": ("nged_aggregated_smart_meter_usage", "NGED"),
}
LICENSE = "CC-BY-4.0"
LICENSE_URL = "https://creativecommons.org/licenses/by/4.0/"
TERMS_URL = "https://sdr-sense.org.uk/terms-and-conditions"
STEP = pd.Timedelta(minutes=30)
OFF_GRID = "off_grid"
UNIT_COLUMNS = {
    "dataset_id": "feeder_id",
    "secondary_substation_id": "substation_id",
    "lv_feeder_id": "lv_feeder_id",
    "secondary_substation_latitude": "latitude",
    "secondary_substation_longitude": "longitude",
    "output_area_code": "output_area_code",
    "output_area_name": "output_area_name",
    "region": "region",
}
VALUE_COLUMNS = {
    "aggregated_device_count_active": "device_count_active",
    "total_consumption_active_import": "total_active_import",
}
TIME_COLUMN = "data_collection_log_timestamp"
POLL_SECONDS = 10.0
JOB_TIMEOUT_SECONDS = 3600.0
JOB_PREFIX = "pd-sdr"
LINK_QUERY = re.compile(r"(https?://[^\s'\"?]+)\?[^\s'\"]*")


def store_prefix(dno: str) -> str:
    """Store path of one DNO."""
    return f"bkr/obs/grid/sdr_{dno}.icechunk"


def table_name(dno: str, month: pd.Timestamp, partial: bool = False) -> str:
    """The platform's table name for a month, such as ``ssen_august2026[_partial]``."""
    month = pd.Timestamp(month)
    return f"{dno}_{month:%B}{month:%Y}".lower() + ("_partial" if partial else "")


def api_key() -> str:
    """The API key from the file named by ``SDR_SENSE_API_KEY_FILE`` (read each time)."""
    path = os.environ.get(KEY_FILE_ENV)
    if not path:
        raise RuntimeError(f"set {KEY_FILE_ENV} to the file holding the SENSE API key")
    return pathlib.Path(path).read_text().strip()


def scrub(text: str, *secrets: str) -> str:
    """``text`` with the API key, any given secrets and presigned-link queries removed."""
    try:
        key = api_key()
    except (RuntimeError, OSError):
        key = ""
    for secret in (key, *secrets):
        if secret:
            text = text.replace(secret, "<redacted>")
    return LINK_QUERY.sub(r"\1<redacted>", text)


class SenseClient:
    """The few documented API calls this reader needs."""

    def __init__(self, base: str = API_URL):
        """Client for the platform at ``base``."""
        self.base = base

    def request(self, method: str, path: str, body: dict | None = None):
        """One API call; errors are raised without the key or link."""
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(
            self.base + path,
            data=data,
            method=method,
            headers={
                "Authorization": f"Bearer {api_key()}",
                "User-Agent": USER_AGENT,
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"SENSE API {method} {path} answered {exc.code}") from None
        except urllib.error.URLError as exc:
            reason = scrub(str(exc.reason))
            raise RuntimeError(f"SENSE API {method} {path} failed: {reason}") from None

    def submit(self, dno: str, table: str, name: str) -> str | None:
        """Create a parquet download job for ``table`` and return its id (None if unknown)."""
        body = {
            "organisationName": ORGANISATION,
            "datasetId": DATASETS[dno][0],
            "resourcesToDownload": [
                {
                    "resource_name": table,
                    "download_format": "parquet",
                    "compression_method": "zstandard",
                }
            ],
        }
        try:
            return self.request("POST", f"/api/v1/jobs/downloads/{name}", body)["job_id"]
        except RuntimeError as exc:
            if " 404" in str(exc):
                return None
            raise

    def wait(self, job_id: str, timeout: float = JOB_TIMEOUT_SECONDS) -> str | None:
        """The presigned link of this job once complete, or None if the job errored.

        The job list holds every user's jobs: only the entry with ``job_id`` is read.
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            jobs = self.request("GET", "/api/v1/jobs/downloads")
            own = [job for job in jobs if job["job_id"] == job_id]
            status = own[0]["job_status"] if own else "received"
            if status == "complete":
                return own[0]["download_link"]
            if status == "error":
                return None
            time.sleep(POLL_SECONDS)
        raise TimeoutError("SENSE download job did not finish in time")


class Section:
    """A read-only file-like view of ``length`` bytes of ``handle`` from ``start``."""

    def __init__(self, handle, start: int, length: int):
        """View ``length`` bytes of ``handle`` beginning at ``start``."""
        self.handle, self.start, self.length, self.pos = handle, start, length, 0
        self.closed = False

    def seek(self, offset: int, whence: int = 0) -> int:
        """Move within the section."""
        self.pos = {0: offset, 1: self.pos + offset, 2: self.length + offset}[whence]
        return self.pos

    def tell(self) -> int:
        """Current position in the section."""
        return self.pos

    def read(self, size: int = -1) -> bytes:
        """Read up to ``size`` bytes."""
        if size < 0 or self.pos + size > self.length:
            size = self.length - self.pos
        self.handle.seek(self.start + self.pos)
        data = self.handle.read(size)
        self.pos += len(data)
        return data

    def readable(self) -> bool:
        """Always True."""
        return True

    def seekable(self) -> bool:
        """Always True."""
        return True

    def close(self) -> None:
        """Nothing to close; the caller owns the handle."""


def parquet_in_zip(path: str | os.PathLike) -> tuple[pq.ParquetFile, object]:
    """The parquet file stored (uncompressed) inside the zip at ``path``, read in place.

    Returns the ``ParquetFile`` and the open handle, which the caller closes.
    """
    with zipfile.ZipFile(path) as archive:
        (info,) = archive.infolist()
        if info.compress_type != zipfile.ZIP_STORED:
            raise ValueError(f"{info.filename} is compressed inside the zip; expected stored")
        offset = info.header_offset
    handle = open(path, "rb")
    handle.seek(offset + 26)
    name_len = int.from_bytes(handle.read(2), "little")
    extra_len = int.from_bytes(handle.read(2), "little")
    start = offset + 30 + name_len + extra_len
    return pq.ParquetFile(Section(handle, start, info.file_size)), handle


def feeder_table(parquet: pq.ParquetFile) -> pd.DataFrame:
    """One row per feeder (first sighting of each ``dataset_id``) with its unit columns."""
    names = parquet.schema_arrow.names
    columns = [c for c in UNIT_COLUMNS if c in names]
    seen: dict[str, tuple] = {}
    for index in range(parquet.metadata.num_row_groups):
        group = parquet.read_row_group(index, columns=columns).to_pandas()
        group = group.drop_duplicates("dataset_id")
        for row in group[~group["dataset_id"].isin(seen)].itertuples(index=False):
            seen[row.dataset_id] = tuple(row)
    frame = pd.DataFrame(list(seen.values()), columns=columns)
    return frame.sort_values("dataset_id").reset_index(drop=True)


def stray_dataset(tables: list[pa.Table], units: pd.DataFrame) -> xr.Dataset:
    """Rows whose stamp is off the half-hour grid, exactly as published, one entry per row.

    ``feeder`` indexes the month's feeder axis; ``stamp`` is the exact UTC timestamp.
    """
    table = pa.concat_tables(tables) if tables else None
    index = pd.Index(units["dataset_id"])
    if table is None:
        keys, stamps, values = [], [], {name: [] for name in VALUE_COLUMNS.values()}
    else:
        keys = index.get_indexer(table["dataset_id"].to_pandas())
        stamps = table[TIME_COLUMN].to_pandas().dt.tz_convert("UTC").dt.tz_localize(None)
        values = {
            name: table[source].to_numpy(zero_copy_only=False).astype("float64")
            for source, name in VALUE_COLUMNS.items()
        }
    return xr.Dataset(
        {"feeder": (("row",), np.asarray(keys, dtype="int64"))}
        | {"stamp": (("row",), np.asarray(stamps, dtype="datetime64[us]"))}
        | {name: (("row",), np.asarray(array)) for name, array in values.items()},
        attrs={"description": f"rows of the month's table with a stamp off the {STEP} grid"},
    )


def to_dataset(
    parquet: pq.ParquetFile,
    month: pd.Timestamp,
    dno: str,
    table: str,
    partial: bool,
    stray: list | None = None,
) -> xr.Dataset:
    """The month as a dense ``(time, feeder)`` dataset, streaming the parquet row groups.

    Rows with a stamp off the half-hour grid cannot sit in the grid. They are appended, as
    published, to ``stray`` when it is given (see :func:`stray_dataset`) and counted in the
    ``off_grid_rows`` attribute.
    """
    month = pd.Timestamp(month).to_period("M").to_timestamp()
    times = pd.date_range(month, month + pd.offsets.MonthBegin(1), freq=STEP, inclusive="left")
    units = feeder_table(parquet)
    index = pd.Index(units["dataset_id"])
    shape = (len(times), len(units))
    data = {name: np.full(shape, np.nan) for name in VALUE_COLUMNS.values()}
    seen = np.zeros(shape, dtype=bool)
    conflicts = 0
    on_grid_rows = 0
    off_grid = 0
    columns = ["dataset_id", TIME_COLUMN, *VALUE_COLUMNS]
    for group_index in range(parquet.metadata.num_row_groups):
        group = parquet.read_row_group(group_index, columns=columns)
        stamps = group[TIME_COLUMN].to_pandas().dt.tz_convert("UTC").dt.tz_localize(None)
        steps = ((pd.DatetimeIndex(stamps) - month) / STEP).to_numpy()
        on_grid = steps == np.floor(steps)
        if not on_grid.all():
            off_grid += int((~on_grid).sum())
            if stray is not None:
                stray.append(group.filter(pa.array(~on_grid)))
            group = group.filter(pa.array(on_grid))
            steps = steps[on_grid]
        on_grid_rows += len(steps)
        row_time = steps.astype(np.int64)
        if ((row_time < 0) | (row_time >= len(times))).any():
            raise ValueError(f"rows fall outside {month:%Y-%m}")
        row_unit = index.get_indexer(group["dataset_id"].to_pandas())
        for source, name in VALUE_COLUMNS.items():
            values = group[source].to_numpy(zero_copy_only=False).astype("float64")
            target = data[name]
            before = target[row_time, row_unit]
            same = (before == values) | (np.isnan(before) & np.isnan(values))
            conflicts += int((seen[row_time, row_unit] & ~same).sum())
            target[row_time, row_unit] = values
        seen[row_time, row_unit] = True
    if conflicts:
        logger.warning(f"{table}: {conflicts} repeated feeder-times with differing values")
    if off_grid:
        logger.warning(f"{table}: {off_grid} rows at off-half-hour stamps kept in {OFF_GRID}")
    label = DATASETS[dno][1]
    ds = xr.Dataset(
        {
            name: (("time", "feeder"), array, {"source_column": source})
            for (source, name), array in zip(VALUE_COLUMNS.items(), data.values(), strict=True)
        }
        | {"ingested": (("time",), seen.any(axis=1))},
        coords={"time": times.to_numpy(dtype="datetime64[ns]")}
        | {UNIT_COLUMNS[c]: ("feeder", units[c].to_numpy()) for c in units.columns},
    )
    ds.attrs = {
        "title": f"{label} aggregated smart-meter usage by LV feeder, {month:%B %Y}",
        "license": LICENSE,
        "license_url": LICENSE_URL,
        "attribution": f"Energy Systems Catapult / SENSE platform; source DNO {label}",
        "source": "SDR UK Smart Energy Data Service (SENSE), https://data.sdr-sense.org.uk",
        "source_dataset_id": DATASETS[dno][0],
        "source_table": table,
        "source_partial": bool(partial),
        "source_rows": int(parquet.metadata.num_rows),
        "access": "SENSE platform API (documented download jobs, API key)",
        "terms_url": TERMS_URL,
        "time_convention": "UTC; the stamp is data_collection_log_timestamp as published",
        "registers": "active import only; each value aggregated by the DNO over at least 5 meters",
        "generation_netting": "not netted: import only, no export register is published",
        "conflicting_repeats": conflicts,
        "off_grid_rows": off_grid,
        "repeated_rows": on_grid_rows - int(seen.sum()),
        "month": f"{month:%Y-%m}",
    }
    return ds


class SdrSmartMeterProvider(BaseProvider):
    """One month of one DNO per partition; each month is its own group of the DNO's store."""

    name = "grid-sdr-smart-meter"
    store_prefix = store_prefix("ssen")
    append_dim = "time"
    alignment_coords = ()
    guard_memory = False
    names_in_writer = True
    dno = "ssen"

    def __init__(self, config=None, dno: str = "ssen", client: SenseClient | None = None):
        """Build the provider for one DNO (``ssen`` or ``nged``)."""
        if dno not in DATASETS:
            raise ValueError(f"dno must be one of {tuple(DATASETS)}, not {dno!r}")
        self.dno = dno
        self.store_prefix = store_prefix(dno)
        self.name = f"grid-sdr-smart-meter-{dno}"
        super().__init__(config=config)
        self.client = client or SenseClient()
        self.table = ""
        self.partial = False

    def group_for(self, it) -> str:
        """Zarr group of the month containing ``it``."""
        return f"{pd.Timestamp(it):%Y%m}"

    def missing_timesteps(self, desired):
        """Months absent from the store, or stored from a ``_partial`` table."""
        repo = self.get_icechunk_repo()
        session = repo.readonly_session("main")
        missing = []
        for t in desired:
            group = self.group_for(t)
            if not holds_data(repo, group, session=session):
                missing.append(t)
                continue
            stored = xr.open_zarr(session.store, group=group, consolidated=False)
            if stored.attrs.get("source_partial"):
                missing.append(t)
        return missing

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the month's table (the full one, else the partial); [] if neither exists."""
        month = pd.Timestamp(it).to_period("M").to_timestamp()
        for partial in (False, True):
            table = table_name(self.dno, month, partial)
            job = self.client.submit(self.dno, table, f"{JOB_PREFIX}-{table}")
            link = None if job is None else self.client.wait(job)
            if link is None:
                logger.info(f"{self.name}: no table {table}")
                continue
            dest = pathlib.Path(temp_dir) / f"{table}.zip"
            logger.disable("planetary_datasets.common.download")
            try:
                path = download_one(link, dest, retries=3, backoff=5.0, timeout=600.0)
            finally:
                logger.enable("planetary_datasets.common.download")
            if path is None:
                raise RuntimeError(f"download of table {table} failed")
            self.table, self.partial = table, partial
            return [str(path)]
        return []

    def process(
        self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs
    ) -> xr.Dataset:
        """Build the month's dense dataset from the downloaded zip."""
        self.group = self.group_for(it)
        parquet, handle = parquet_in_zip(input_files[0])
        try:
            self.stray = []
            ds = to_dataset(
                parquet, pd.Timestamp(it), self.dno, self.table, self.partial, self.stray
            )
            self.units = feeder_table(parquet)
            return ds
        finally:
            handle.close()

    def stray_dataset(self) -> xr.Dataset:
        """The off-grid rows of the month last processed."""
        return stray_dataset(self.stray, self.units)

    def write_to_icechunk(self, repo, processed):
        """Write the month's group; a full table replaces a stored partial one as a new commit."""
        from planetary_datasets.common.store import write_to_icechunk

        message = f"{self.name}: {self.group} from {processed.attrs['source_table']}"
        if not holds_data(repo, self.group):
            written = write_to_icechunk(
                repo,
                processed,
                append_dim=self.append_dim,
                message=message,
                alignment_coords=self.alignment_coords,
                group=self.group,
            )
            if written and processed.attrs["off_grid_rows"]:
                session = repo.writable_session("main")
                self.stray_dataset().to_zarr(
                    session.store, group=f"{self.group}/{OFF_GRID}", mode="w", consolidated=False
                )
                session.commit(f"{message} ({OFF_GRID} rows)")
            return written
        session = repo.writable_session("main")
        old = xr.open_zarr(session.store, group=self.group, consolidated=False)
        if not old.attrs.get("source_partial") or processed.attrs["source_partial"]:
            return False
        processed.to_zarr(session.store, group=self.group, mode="w", consolidated=False)
        if processed.attrs["off_grid_rows"]:
            self.stray_dataset().to_zarr(
                session.store, group=f"{self.group}/{OFF_GRID}", mode="w", consolidated=False
            )
        session.commit(f"{message} (revision: full month replaces the partial table)")
        return True


__all__ = ["SdrSmartMeterProvider", "SenseClient", "scrub", "table_name"]

"""QFED v2.6 daily biomass-burning emissions (NASA GMAO), referenced in place.

The Quick Fire Emissions Dataset (QFED) turns MODIS fire radiative power into daily emissions of
17 species on a 0.1 degree grid (1800 x 3600), from 2000-02-24. GMAO publishes one netCDF4 file
per species per day, anonymously over HTTPS at NASA NCCS. This store keeps every day as chunk
references into those files (nothing is copied)::

    bkr/geos/qfed_v2_6r1_0p1deg_daily.icechunk

Layout: ``time`` (12:00 UTC of the day) by ``lat`` (-89.95 to 89.95, 0.1 degree cells) by ``lon``
(-179.95 to 179.95). Every variable of every file is kept as published, named
``<species>_<variable>``: for each of ``acet``, ``ald2``, ``alk4``, ``bc``, ``c2h6``, ``c3h6``,
``c3h8``, ``ch2o``, ``ch4``, ``co``, ``co2``, ``mek``, ``nh3``, ``no``, ``oc``, ``pm25``,
``so2`` the total ``biomass`` and the grassland (``_gl``), savanna (``_sv``), tropical forest
(``_tf``) and extratropical forest (``_xf``) parts, in kg s-1 m-2. The fill value ``1e20`` is
untouched.

Rolling-directory days are stored as bytes, not references: NCCS rotates those files away after a
few weeks, so a reference would die and the days exist nowhere else. Each rolling file is copied
unchanged into a raw directory (``--raw-dir``, with a ``manifest.jsonl`` of names, sizes and
SHA-256), and the day's arrays are written into the same store as ordinary chunks (same grid and
codec as the references beside them). Archive days stay references. The archive is therefore
backfilled first and the rolling days follow in time order.

Sources: the archive ``portal.nccs.nasa.gov/datashare/iesa/aerosol/emissions/QFED/v2.6r1/0.1/QFED``
(2000-02-24 to 2025-12-31) and, for later days, the rolling
``portal.nccs.nasa.gov/datashare/gmao/qfed/0.1_deg``, which keeps only the last few weeks. The days
between the archive's end and the rolling directory's first day are not published anywhere: they
stay absent and are listed in the store attribute ``unpublished_ranges``. References append in
ascending time, with gaps; the time axis is strictly increasing and not dense.

NCCS is one public server: at most ``CONNECTIONS`` (12) connections are open in total, files of the
next days open while the current day commits, and transfer errors back off and retry.
``--rolling`` copies the new days of the rolling directory and appends them (idempotent; for a
daily timer).

Licence: NASA open data (QFED, GMAO): free to use with citation. Citation: Darmenov, A. and da
Silva, A., 2015: The Quick Fire Emissions Dataset (QFED): Documentation of versions 2.1, 2.2 and
2.4, NASA TM-2015-104606 Vol. 38.

    python -m planetary_datasets.providers.virtualized.qfed --start 2025-06-01 --end 2025-06-30
    python -m planetary_datasets.providers.virtualized.qfed --rolling
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import pathlib
import re
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, Sequence

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.providers.virtualized.earthdata_virtual import (
    EarthdataVirtualProvider,
    GranuleRefused,
)

SPECIES = (
    "acet",
    "ald2",
    "alk4",
    "bc",
    "c2h6",
    "c3h6",
    "c3h8",
    "ch2o",
    "ch4",
    "co",
    "co2",
    "mek",
    "nh3",
    "no",
    "oc",
    "pm25",
    "so2",
)
HOST = "https://portal.nccs.nasa.gov"
ARCHIVE = f"{HOST}/datashare/iesa/aerosol/emissions/QFED/v2.6r1/0.1/QFED"
ROLLING = f"{HOST}/datashare/gmao/qfed/0.1_deg"
ARCHIVE_END = dt.date(2025, 12, 31)
START = "2000-02-24"
#: Connections to NCCS in total (one public server): file opens run on one pool this size.
CONNECTIONS = 12
#: Days whose files are opened ahead of the one being committed.
LOOKAHEAD = 2
RETRIES = 4
UNPUBLISHED_ATTR = "unpublished_ranges"
TIME_ENCODING = {
    "units": "seconds since 1970-01-01",
    "calendar": "proleptic_gregorian",
    "dtype": "int64",
}
_NAME = re.compile(r"qfed2\.emis_(?P<species>[a-z0-9]+)\.061\.(?P<day>\d{8})\.nc4")


def file_url(species: str, day: dt.date) -> str:
    """The URL of one species' file for ``day`` (archive until 2025-12-31, rolling after)."""
    root = ARCHIVE if day <= ARCHIVE_END else ROLLING
    return f"{root}/Y{day:%Y}/M{day:%m}/qfed2.emis_{species}.061.{day:%Y%m%d}.nc4"


class QfedProvider(EarthdataVirtualProvider):
    """QFED v2.6 daily emissions; one day (17 files) per step."""

    name = "qfed_v2_6r1_0p1deg_daily"
    store_prefix = "bkr/geos/qfed_v2_6r1_0p1deg_daily.icechunk"
    short_name = "QFED"
    version = "061"
    start = START
    manifest_time_split = 366
    attrs = {
        "title": "QFED v2.6 daily biomass-burning emissions, 0.1 degree (references)",
        "source": "NASA GMAO QFED (NCCS datashare); references to the source files, no data copied",
        "source_url": "https://gmao.gsfc.nasa.gov/GMAO_products/NRT_products/qfed/",
        "license": "NASA open data (GMAO QFED): free to use with citation",
        "attribution": "Darmenov, A. and da Silva, A., 2015, The Quick Fire Emissions Dataset "
        "(QFED), NASA TM-2015-104606 Vol. 38; NASA GMAO",
        "time_axis": "strictly increasing, one step per day at 12:00 UTC, not dense: "
        "2026-01-01 to the first day of the rolling NCCS directory is not published anywhere "
        "(see unpublished_ranges)",
        "variables": "<species>_<variable>: total biomass and grassland (gl), savanna (sv), "
        "tropical forest (tf), extratropical forest (xf), kg s-1 m-2, fill 1e20",
    }

    def __init__(self, config=None, opener=None, lister=None, sleep=time.sleep):
        """Build the provider.

        Args:
            config: Override the process-wide configuration.
            opener: ``opener(url)`` returning one file's virtual dataset (tests).
            lister: ``lister(root, year, month)`` returning the month directory's file names
                (tests).
            sleep: Pause between retries (tests).
        """
        super().__init__(config=config)
        self._opener = opener or self.open_remote
        self._lister = lister or self.list_month
        self._sleep = sleep
        self._http = None
        self._manifest_lock = threading.Lock()
        self._listings: dict[tuple[str, int, int], dict[dt.date, set[str]]] = {}

    def repository_config(self) -> icechunk.RepositoryConfig:
        """The NCCS host as an anonymous HTTP virtual chunk container, split manifests."""
        config = self.manifest_config()
        config.set_virtual_chunk_container(
            icechunk.VirtualChunkContainer(f"{HOST}/", icechunk.http_store())
        )
        return config

    # ------------------------------------------------------------------ listing

    def list_month(self, root: str, year: int, month: int) -> list[str]:
        """File names in one month directory of ``root`` (empty if the directory is absent)."""
        import requests

        self._http = self._http or requests.Session()
        for attempt in range(1, RETRIES + 1):
            try:
                reply = self._http.get(f"{root}/Y{year}/M{month:02d}/", timeout=120)
                break
            except requests.RequestException as exc:
                if attempt == RETRIES:
                    raise
                pause = 5.0 * 2 ** (attempt - 1)
                logger.warning(f"qfed listing {year}-{month:02d}: {exc}; retry in {pause:.0f}s")
                self._sleep(pause)
        if reply.status_code == 404:
            return []
        reply.raise_for_status()
        return sorted(set(re.findall(r"qfed2\.emis_[a-z0-9]+\.061\.\d{8}\.nc4", reply.text)))

    def species_on(self, day: dt.date) -> set[str]:
        """The species whose file for ``day`` is listed in its source directory."""
        root = ARCHIVE if day <= ARCHIVE_END else ROLLING
        key = (root, day.year, day.month)
        if key not in self._listings:
            found: dict[dt.date, set[str]] = {}
            for name in self._lister(root, day.year, day.month):
                match = _NAME.fullmatch(name)
                if match:
                    when = dt.datetime.strptime(match["day"], "%Y%m%d").date()
                    found.setdefault(when, set()).add(match["species"])
            self._listings[key] = found
        return self._listings[key].get(day, set())

    def list_granules(self, day: pd.Timestamp) -> list[dict[str, Any]]:
        """One entry for ``day`` when all 17 files are listed, none when none are.

        Raises:
            RuntimeError: Only some species are listed for an archive day.
        """
        date = pd.Timestamp(day).date()
        if date < pd.Timestamp(START).date():
            return []
        have = self.species_on(date)
        if have >= set(SPECIES):
            stamp = f"{date:%Y-%m-%d}T12:00:00.000Z"
            return [{"time_start": stamp, "time_end": stamp, "day": date}]
        if have and date <= ARCHIVE_END:
            raise RuntimeError(f"{date}: only {len(have)} of {len(SPECIES)} species are listed")
        if have:
            logger.warning(f"qfed {date}: {len(have)} of {len(SPECIES)} files so far; not yet")
        return []

    # ------------------------------------------------------------------ reading

    def open_remote(self, url: str) -> xr.Dataset:
        """One file's virtual dataset, read by byte range anonymously, retried with backoff."""
        import virtualizarr as vz
        from obspec_utils.registry import ObjectStoreRegistry
        from obstore.store import HTTPStore

        registry = ObjectStoreRegistry({HOST: HTTPStore.from_url(HOST)})
        for attempt in range(1, RETRIES + 1):
            try:
                return vz.open_virtual_dataset(
                    url,
                    registry=registry,
                    parser=vz.parsers.HDFParser(),
                    loadable_variables=["lat", "lon", "time"],
                )
            except Exception as exc:  # noqa: BLE001 - back off on any transfer error
                if attempt == RETRIES:
                    raise
                pause = 5.0 * 2 ** (attempt - 1)
                logger.warning(f"qfed {url}: {type(exc).__name__}; retry in {pause:.0f}s")
                self._sleep(pause)
        raise AssertionError("unreachable")

    def submit_day(self, day: dt.date, pool: ThreadPoolExecutor) -> dict[str, Future]:
        """Start opening the day's 17 files on ``pool`` (the shared connection budget)."""
        return {s: pool.submit(self._opener, file_url(s, day)) for s in SPECIES}

    @staticmethod
    def assemble(opened: dict[str, xr.Dataset]) -> xr.Dataset:
        """The day's files as one dataset of ``<species>_<variable>`` references."""
        parts = [ds.rename({v: f"{s}_{v}" for v in ds.data_vars}) for s, ds in opened.items()]
        merged = xr.merge(parts, compat="equals", join="exact")
        merged["time"].encoding = dict(TIME_ENCODING)
        return merged

    def day_dataset(self, day: dt.date) -> xr.Dataset:
        """The day's 17 files as one dataset (opened on a pool of ``CONNECTIONS``)."""
        with ThreadPoolExecutor(CONNECTIONS) as pool:
            futures = self.submit_day(day, pool)
            return self.assemble({s: f.result() for s, f in futures.items()})

    # ------------------------------------------------------------------ writing

    def run_days(self, days: Sequence[pd.Timestamp]) -> int:
        """Reference ``days`` oldest first; returns days written.

        Files of the next ``LOOKAHEAD`` days open while the current day commits, on one pool of
        ``CONNECTIONS`` threads, so NCCS never sees more than that many connections. A day
        absent from the source is skipped and logged; any error stops the run.
        """
        written = 0
        todo: list[tuple[dt.date, dict]] = []
        for day in days:
            entries = self.list_granules(day)
            if not entries:
                logger.info(f"qfed {pd.Timestamp(day):%Y-%m-%d}: not published")
                continue
            if self.already_stored(entries[0]):
                continue
            todo.append((entries[0]["day"], entries[0]))
        with ThreadPoolExecutor(CONNECTIONS) as pool:
            started: dict[int, dict[str, Future]] = {}
            for index, (date, _) in enumerate(todo):
                for ahead in range(index, min(index + 1 + LOOKAHEAD, len(todo))):
                    if ahead not in started:
                        started[ahead] = self.submit_day(todo[ahead][0], pool)
                futures = started.pop(index)
                try:
                    ds = self.assemble({s: f.result() for s, f in futures.items()})
                except Exception as exc:  # noqa: BLE001 - one missing species refuses the day
                    for later in started.values():
                        for future in later.values():
                            future.cancel()
                    raise GranuleRefused(f"{date}", f"{date}: {type(exc).__name__}: {exc}") from exc
                written += self._commit(ds, f"{date}")
        return written

    def run_partition(self, it: pd.Timestamp, check_present: bool = True) -> bool:
        """Reference one day (see :meth:`run_days`)."""
        return self.run_days([pd.Timestamp(it)]) > 0

    def last_day(self) -> dt.date | None:
        """The store's newest day, or ``None`` when empty."""
        times = self.stored_times()
        return None if len(times) == 0 else pd.Timestamp(times.max()).date()

    def record_unpublished(self, first: dt.date, last: dt.date, why: str) -> bool:
        """Record a range of days the source does not hold, once, in the store attributes."""
        import json

        import zarr

        label = f"{first}..{last}"
        session = self.get_icechunk_repo().writable_session("main")
        root = zarr.open_group(session.store, mode="r+")
        known = json.loads(root.attrs.get(UNPUBLISHED_ATTR, "{}"))
        if label in known:
            return False
        root.attrs[UNPUBLISHED_ATTR] = json.dumps({**known, label: why}, sort_keys=True)
        session.commit(f"qfed: {label} not published ({why})")
        return True

    # ---------------------------------------------------------------- raw copies

    def fetch_raw(self, day: dt.date, raw_dir: pathlib.Path) -> list[pathlib.Path]:
        """Copy the day's 17 rolling-directory files unchanged into ``raw_dir``.

        Files already there with the listed size are kept. Every copy is recorded in
        ``raw_dir/manifest.jsonl`` (name, bytes, SHA-256, source URL). At most ``CONNECTIONS``
        transfers run at once, each retried with backoff.
        """
        import requests

        raw_dir.mkdir(parents=True, exist_ok=True)
        manifest = raw_dir / "manifest.jsonl"
        known = {}
        if manifest.exists():
            known = {row["name"]: row for row in map(json.loads, manifest.read_text().splitlines())}

        def get(species: str) -> pathlib.Path:
            url = file_url(species, day)
            dest = raw_dir / url.rsplit("/", 1)[1]
            if (
                dest.exists()
                and dest.name in known
                and dest.stat().st_size == known[dest.name]["bytes"]
            ):
                return dest
            for attempt in range(1, RETRIES + 1):
                try:
                    with requests.get(url, stream=True, timeout=300) as reply:
                        reply.raise_for_status()
                        expected = int(reply.headers["Content-Length"])
                        digest, size = hashlib.sha256(), 0
                        part = dest.with_suffix(".part")
                        with open(part, "wb") as out:
                            for block in reply.iter_content(1 << 20):
                                out.write(block)
                                digest.update(block)
                                size += len(block)
                    if size != expected:
                        raise OSError(f"{url}: got {size} of {expected} bytes")
                    part.replace(dest)
                    break
                except (requests.RequestException, OSError) as exc:
                    if attempt == RETRIES:
                        raise
                    pause = 5.0 * 2 ** (attempt - 1)
                    logger.warning(f"qfed {url}: {exc}; retry in {pause:.0f}s")
                    self._sleep(pause)
            row = {"name": dest.name, "bytes": size, "sha256": digest.hexdigest(), "url": url}
            with self._manifest_lock:
                with open(manifest, "a") as out:
                    out.write(json.dumps(row) + "\n")
            return dest

        with ThreadPoolExecutor(CONNECTIONS) as pool:
            return list(pool.map(get, SPECIES))

    def local_dataset(self, paths: Sequence[pathlib.Path]) -> xr.Dataset:
        """The day's 17 local files as one dataset of ``<species>_<variable>`` arrays, as published.

        Nothing is masked or scaled; ``time`` is decoded to the day at 12:00 UTC.
        """
        parts, time_value = [], None
        for path in paths:
            species = _NAME.fullmatch(path.name)["species"]
            with xr.open_dataset(
                path, mask_and_scale=False, decode_times=False, engine="h5netcdf"
            ) as ds:
                ds = ds.load()
            units = ds["time"].attrs["units"]
            origin = pd.Timestamp(units.split(" since ")[1])
            time_value = origin + pd.Timedelta(int(ds["time"].values[0]), unit="min")
            ds = (
                ds.drop_vars("time")
                .squeeze("time", drop=True)
                .rename({v: f"{species}_{v}" for v in ds.data_vars})
            )
            parts.append(ds)
        merged = xr.merge(parts, compat="equals", join="exact")
        merged = merged.expand_dims(time=[time_value.to_datetime64()]).transpose("time", ...)
        merged["time"].encoding = dict(TIME_ENCODING)
        for name in merged.data_vars:
            merged[name] = merged[name].transpose("time", "lat", "lon")
        return merged

    def commit_local(self, ds: xr.Dataset, day: dt.date) -> int:
        """Append a day's arrays as ordinary chunks. 1 if written, 0 if the day is stored.

        Raises:
            GranuleRefused: The day is older than the store's last (days go in time order).
        """
        stored = self.stored_times()
        stamp = ds["time"].values
        if len(stored) and np.isin(stamp, stored).all():
            return 0
        if len(stored) and stamp.min() <= stored.max():
            raise GranuleRefused(
                f"{day}",
                f"{day} is older than the store's last day; days go in oldest first",
            )
        session = self.get_icechunk_repo().writable_session("main")
        ds.attrs = dict(self.attrs)
        ds.to_zarr(session.store, append_dim="time", mode="a", consolidated=False)
        session.commit(f"{self.name} {day} (bytes)")
        return 1

    def run_rolling(self, raw_dir: pathlib.Path, today: dt.date | None = None) -> int:
        """Copy and append the new days of the rolling NCCS directory; the daily job.

        Idempotent: stored days are skipped before anything is copied. The raw files of every
        new day are copied first (kept in ``raw_dir``), then the day is written as bytes in
        the store. The archive must already be in the store. Days between the archive's end
        and the rolling directory's first are recorded as not published, never filled. A day
        with some files still missing waits. Errors propagate.

        Returns:
            Days written.
        """
        today = today or pd.Timestamp.now("UTC").date()
        last = self.last_day()
        if last is None or last < ARCHIVE_END:
            raise RuntimeError(
                "the archive (to 2025-12-31) must be in the store before rolling days: "
                "backfill it first so the axis stays in time order"
            )
        days = []
        for offset in range(0, 70):
            day = today - dt.timedelta(days=offset)
            if day <= ARCHIVE_END:
                break
            if self.species_on(day) >= set(SPECIES):
                days.append(day)
        days.sort()
        stored = {pd.Timestamp(t).date() for t in self.stored_times()}
        written = 0
        for day in days:
            if day in stored:
                continue
            paths = self.fetch_raw(day, raw_dir)
            written += self.commit_local(self.local_dataset(paths), day)
        self.record_gaps()
        return written

    def record_gaps(self) -> int:
        """Record every run of missing days after the archive's last day; returns new records.

        Days between the archive's end and the rolling directory's first are not published
        anywhere, so they are listed in the store attributes instead of being filled.
        """
        stored = sorted({pd.Timestamp(t).date() for t in self.stored_times()})
        recorded = 0
        for before, after in zip(stored, stored[1:]):
            if before >= ARCHIVE_END and (after - before).days > 1:
                first, last = before + dt.timedelta(days=1), after - dt.timedelta(days=1)
                recorded += self.record_unpublished(
                    first,
                    last,
                    "not published: after the archive (ends 2025-12-31) and before the rolling "
                    "NCCS directory's first retained day; left empty, not filled",
                )
        return recorded


PROVIDERS = {"qfed_v2_6r1_0p1deg_daily": QfedProvider}


def main(argv: Sequence[str] | None = None) -> None:
    """Reference ``--start`` to ``--end`` (inclusive, oldest first), or the rolling directory."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--rolling", action="store_true", help="copy and append new rolling days")
    parser.add_argument("--raw-dir", type=pathlib.Path, help="where rolling files are copied")
    args = parser.parse_args(argv)
    provider = QfedProvider()
    if args.rolling:
        if args.raw_dir is None:
            parser.error("--rolling needs --raw-dir")
        logger.info(f"qfed rolling: {provider.run_rolling(args.raw_dir)} day(s) written")
        return
    if not (args.start and args.end):
        parser.error("give --start and --end, or --rolling")
    days = list(pd.date_range(args.start, args.end, freq="D"))
    for index in range(0, len(days), 31):
        chunk = days[index : index + 31]
        logger.info(f"qfed {chunk[0]:%Y-%m-%d}..{chunk[-1]:%Y-%m-%d}: {provider.run_days(chunk)}")


if __name__ == "__main__":
    main()

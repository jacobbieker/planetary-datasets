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

Days that only the rolling directory holds are stored as bytes, not references: NCCS rotates
those files away after a few weeks, so a reference would die and the days would exist nowhere else.
Each rolling file is copied unchanged into a raw directory (``--raw-dir``, with a
``manifest.jsonl`` of names, sizes and SHA-256, re-checked before every write), and the day's
arrays are written into the same store as ordinary chunks. Archive days stay references.

Sources: the archive ``portal.nccs.nasa.gov/datashare/iesa/aerosol/emissions/QFED/v2.6r1/0.1/QFED``
(2000-02-24 to its last listed day, which grows) and the rolling
``portal.nccs.nasa.gov/datashare/gmao/qfed/0.1_deg``, which keeps only the last few weeks. Days
after the archive's end and before the rolling directory's first retained day are not published
anywhere. The time axis is dense and strictly increasing: such days are written, in order, as
explicit fill (``1e20``) with the per-day ``available`` array False, and are listed with the
evidence (the date the rolling directory's first day was observed) in the store attribute
``unpublished_ranges``. A missing day that is not backed by that evidence is an error.

NCCS is one public server: at most ``CONNECTIONS`` (12) connections are open in total, files of the
next days open while the current day commits, and transfer errors back off and retry.
``--rolling`` always copies the rolling directory's complete days into the raw directory, and
commits them only once the archive is in the store (idempotent; for a daily timer).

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
import random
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
START = "2000-02-24"
#: Connections to NCCS in total (one public server): file opens run on one pool this size.
CONNECTIONS = 12
#: Days whose files are opened ahead of the one being committed.
LOOKAHEAD = 2
RETRIES = 4
#: Per-request timeout of the archive fetches, and the largest archive file read into memory
#: (they are under 1 MB; anything near the cap is not a QFED file).
TIMEOUT = "60s"
MAX_FILE_BYTES = 64 * 1024 * 1024


class FileTooLarge(Exception):
    """An archive file is bigger than any QFED file should be; it is not read."""


UNPUBLISHED_ATTR = "unpublished_ranges"
REVISIONS_ATTR = "revisions"
#: Different days a partial rolling day may be seen before the run raises.
WAIT_DAYS = 3
TIME_ENCODING = {
    "units": "seconds since 1970-01-01",
    "calendar": "proleptic_gregorian",
    "dtype": "int64",
}
#: CF packing attributes: only the identity is accepted, so appends cannot rescale values.
_CF_SCALING = {"scale_factor": 1.0, "add_offset": 0.0}
_NAME = re.compile(r"qfed2\.emis_(?P<species>[a-z0-9]+)\.061\.(?P<day>\d{8})\.nc4")


def backoff(attempt: int, reply=None) -> float:
    """Seconds before retry ``attempt``: ``Retry-After`` if sent, else doubling, with jitter."""
    after = None if reply is None else reply.headers.get("Retry-After")
    base = float(after) if after and str(after).isdigit() else 5.0 * 2 ** (attempt - 1)
    return base * random.uniform(1.0, 1.5)


def file_url(species: str, day: dt.date, root: str = ARCHIVE) -> str:
    """The URL of one species' file for ``day`` in ``root`` (the archive or the rolling dir)."""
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
        "title": "QFED v2.6 daily biomass-burning emissions, 0.1 degree",
        "source": "NASA GMAO QFED (NCCS datashare); archive days are references to the source "
        "files, days only the rolling directory holds are stored bytes with raw copies kept",
        "source_url": "https://gmao.gsfc.nasa.gov/GMAO_products/NRT_products/qfed/",
        "license": "NASA open data (GMAO QFED): free to use with citation",
        "attribution": "Darmenov, A. and da Silva, A., 2015, The Quick Fire Emissions Dataset "
        "(QFED), NASA TM-2015-104606 Vol. 38; NASA GMAO",
        "time_axis": "strictly increasing and dense, one step per day at 12:00 UTC; "
        "available is False where no source holds the day (filled with 1e20, see "
        "unpublished_ranges)",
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
        """File names in one month directory of ``root``.

        Raises:
            FileNotFoundError: The directory is absent (404).
            RuntimeError: The reply is not a directory listing.
        """
        import requests

        self._http = self._http or requests.Session()
        url = f"{root}/Y{year}/M{month:02d}/"
        for attempt in range(1, RETRIES + 1):
            try:
                reply = self._http.get(url, timeout=120)
                if reply.status_code in (429, 503) and attempt < RETRIES:
                    pause = backoff(attempt, reply)
                    logger.warning(
                        f"qfed listing {url}: {reply.status_code}; retry in {pause:.0f}s"
                    )
                    self._sleep(pause)
                    continue
                break
            except requests.RequestException as exc:
                if attempt == RETRIES:
                    raise
                pause = backoff(attempt)
                logger.warning(f"qfed listing {url}: {exc}; retry in {pause:.0f}s")
                self._sleep(pause)
        if reply.status_code == 404:
            raise FileNotFoundError(url)
        reply.raise_for_status()
        if "?C=N" not in reply.text:
            raise RuntimeError(f"{url} is not a directory listing")
        return sorted(set(re.findall(r"qfed2\.emis_[a-z0-9]+\.061\.\d{8}\.nc4", reply.text)))

    def listing(self, root: str, year: int, month: int, missing_ok: bool = False):
        """The species listed per day in one month directory (cached for the run).

        Raises:
            FileNotFoundError: The directory is absent and ``missing_ok`` is False.
        """
        key = (root, year, month)
        if key not in self._listings:
            found: dict[dt.date, set[str]] = {}
            try:
                names = self._lister(root, year, month)
            except FileNotFoundError:
                if not missing_ok:
                    raise
                names = []
            for name in names:
                match = _NAME.fullmatch(name)
                if match:
                    when = dt.datetime.strptime(match["day"], "%Y%m%d").date()
                    found.setdefault(when, set()).add(match["species"])
            self._listings[key] = found
        return self._listings[key]

    def species_on(self, day: dt.date, root: str = ARCHIVE, missing_ok: bool = False) -> set[str]:
        """The species whose file for ``day`` is listed in ``root`` (archive unless told)."""
        found = self.listing(root, day.year, day.month, missing_ok)
        return found.get(day, set())

    def archive_last_day(self) -> dt.date:
        """The newest day the archive lists (it grows; looked up each run)."""
        month = pd.Timestamp.now("UTC").date().replace(day=1)
        while month >= pd.Timestamp(START).date():
            days = self.listing(ARCHIVE, month.year, month.month, missing_ok=True)
            if days:
                return max(days)
            month = (month - dt.timedelta(days=1)).replace(day=1)
        raise RuntimeError("the archive lists no days")

    def list_granules(self, day: pd.Timestamp) -> list[dict[str, Any]]:
        """One entry for an archive ``day`` with all 17 files listed; none beyond the archive.

        Raises:
            RuntimeError: A day inside the archive's range lists fewer than 17 species.
        """
        date = pd.Timestamp(day).date()
        if date < pd.Timestamp(START).date() or date > self.archive_last_day():
            return []
        have = self.species_on(date)
        if have >= set(SPECIES):
            stamp = f"{date:%Y-%m-%d}T12:00:00.000Z"
            return [{"time_start": stamp, "time_end": stamp, "day": date}]
        raise RuntimeError(f"{date}: the archive lists {len(have)} of {len(SPECIES)} species")

    # ------------------------------------------------------------------ reading

    def open_remote(self, url: str) -> xr.Dataset:
        """One file's virtual dataset, retried with backoff.

        An archive file is under a megabyte and the HDF parser reads all of it, in several round
        trips. The file is fetched whole in one request instead (``CONNECTIONS`` of those run in
        parallel, where the parser's own reads would not overlap) and parsed from memory, so the
        references still name the NCCS URL.
        """
        import virtualizarr as vz
        from obspec_utils.registry import ObjectStoreRegistry
        from obstore.store import HTTPStore, MemoryStore

        key = url.removeprefix(HOST).lstrip("/")
        for attempt in range(1, RETRIES + 1):
            try:
                reply = HTTPStore.from_url(HOST, client_options={"timeout": TIMEOUT}).get(key)
                size = reply.meta["size"]
                if size > MAX_FILE_BYTES:
                    raise FileTooLarge(f"{url} is {size} bytes, over the {MAX_FILE_BYTES} cap")
                memory = MemoryStore()
                memory.put(key, reply.bytes())
                return vz.open_virtual_dataset(
                    url,
                    registry=ObjectStoreRegistry({HOST: memory}),
                    parser=vz.parsers.HDFParser(),
                    loadable_variables=["lat", "lon", "time"],
                )
            except FileTooLarge:
                raise
            except Exception as exc:  # noqa: BLE001 - back off on any transfer error
                if attempt == RETRIES:
                    raise
                pause = backoff(attempt)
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
        merged["available"] = ("time", np.array([True]))
        merged["time"].encoding = dict(TIME_ENCODING)
        return merged

    def day_dataset(self, day: dt.date) -> xr.Dataset:
        """The day's 17 files as one dataset (opened on a pool of ``CONNECTIONS``)."""
        with ThreadPoolExecutor(CONNECTIONS) as pool:
            futures = self.submit_day(day, pool)
            return self.assemble({s: f.result() for s, f in futures.items()})

    # ------------------------------------------------------------------ writing

    def run_days(self, days: Sequence[pd.Timestamp]) -> int:
        """Reference archive ``days`` oldest first; returns days written.

        Files of the next ``LOOKAHEAD`` days open while the current day commits, on one pool of
        ``CONNECTIONS`` threads, so NCCS never sees more than that many connections. Days
        beyond the archive's end are left to :meth:`run_rolling`. Each day must follow the
        store's last, so the axis stays dense; any error stops the run.

        Raises:
            RuntimeError: A day inside the archive's range has no complete listing.
            GranuleRefused: A day would leave a hole, or its files cannot be read.
        """
        written = 0
        todo: list[tuple[dt.date, dict]] = []
        last = self.last_day()
        expected = None if last is None else last + dt.timedelta(days=1)
        for day in days:
            entries = self.list_granules(day)
            if not entries:
                logger.info(f"qfed {pd.Timestamp(day):%Y-%m-%d}: not in the archive")
                continue
            date = entries[0]["day"]
            if self.already_stored(entries[0]):
                continue
            if expected is not None and date != expected:
                raise GranuleRefused(
                    f"{date}", f"{date} would leave a hole: the store's next day is {expected}"
                )
            expected = date + dt.timedelta(days=1)
            todo.append((date, entries[0]))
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

    def group_attrs(self) -> dict:
        """The store's current global attributes (``unpublished_ranges`` among them)."""
        import zarr

        root = zarr.open_group(self.get_icechunk_repo().readonly_session("main").store, mode="r")
        return dict(root.attrs)

    # ---------------------------------------------------------------- raw copies

    @staticmethod
    def manifest_rows(raw_dir: pathlib.Path) -> dict[str, dict]:
        """The raw directory's manifest by file name (the latest row wins)."""
        manifest = raw_dir / "manifest.jsonl"
        if not manifest.exists():
            return {}
        return {row["name"]: row for row in map(json.loads, manifest.read_text().splitlines())}

    def raw_days(self, raw_dir: pathlib.Path) -> dict[dt.date, set[str]]:
        """The species with a manifest row and a file of the right size, per day."""
        found: dict[dt.date, set[str]] = {}
        for name, row in self.manifest_rows(raw_dir).items():
            match = _NAME.fullmatch(name)
            path = raw_dir / name
            if match and path.exists() and path.stat().st_size == row["bytes"]:
                day = dt.datetime.strptime(match["day"], "%Y%m%d").date()
                found.setdefault(day, set()).add(match["species"])
        return found

    def fetch_raw(
        self, day: dt.date, raw_dir: pathlib.Path, force: Sequence[str] = ()
    ) -> list[pathlib.Path]:
        """Copy the day's 17 rolling-directory files unchanged into ``raw_dir``.

        Files already there with the manifest's size are kept, except those named in ``force``.
        Every copy is recorded in ``raw_dir/manifest.jsonl`` (name, bytes, SHA-256, source URL).
        At most ``CONNECTIONS`` transfers run at once, each retried with jittered
        backoff (``Retry-After`` honoured).
        """
        import requests

        raw_dir.mkdir(parents=True, exist_ok=True)
        manifest = raw_dir / "manifest.jsonl"
        known = self.manifest_rows(raw_dir)

        def get(species: str) -> pathlib.Path:
            url = file_url(species, day, ROLLING)
            dest = raw_dir / url.rsplit("/", 1)[1]
            if (
                dest.name not in force
                and dest.exists()
                and dest.name in known
                and dest.stat().st_size == known[dest.name]["bytes"]
            ):
                return dest
            for attempt in range(1, RETRIES + 1):
                reply = None
                try:
                    with requests.get(url, stream=True, timeout=300) as reply:
                        if getattr(reply, "status_code", 200) in (429, 503) and attempt < RETRIES:
                            raise OSError(f"HTTP {reply.status_code}")
                        reply.raise_for_status()
                        if "Content-Length" not in reply.headers:
                            raise OSError(f"{url}: no Content-Length, cannot check the copy")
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
                    pause = backoff(attempt, reply)
                    logger.warning(f"qfed {url}: {exc}; retry in {pause:.0f}s")
                    self._sleep(pause)
            row = {"name": dest.name, "bytes": size, "sha256": digest.hexdigest(), "url": url}
            with self._manifest_lock:
                with open(manifest, "a") as out:
                    out.write(json.dumps(row) + "\n")
            return dest

        with ThreadPoolExecutor(CONNECTIONS) as pool:
            return list(pool.map(get, SPECIES))

    def verified_paths(self, day: dt.date, raw_dir: pathlib.Path) -> list[pathlib.Path]:
        """The day's 17 raw files, each re-checked against the manifest's size and SHA-256.

        A file that does not match is renamed ``<name>.corrupt-<time>`` (never deleted first),
        and fetched again. The quarantined copy is deleted only once the fresh one verifies and
        has the same SHA-256 as the old manifest row. If the new SHA-256 differs the source
        changed upstream: both are logged, the quarantined file is kept, and an entry is added
        to ``upstream_changed.jsonl``. If NCCS no longer has the file the error propagates and
        the quarantined copy stays.

        Raises:
            RuntimeError: A file is missing or still does not match after the refetch.
        """
        names = [file_url(s, day, ROLLING).rsplit("/", 1)[1] for s in SPECIES]

        def check() -> list[str]:
            rows, bad = self.manifest_rows(raw_dir), []
            for name in names:
                path, row = raw_dir / name, rows.get(name)
                ok = row is not None and path.exists() and path.stat().st_size == row["bytes"]
                if ok:
                    digest = hashlib.sha256()
                    with open(path, "rb") as handle:
                        for block in iter(lambda: handle.read(1 << 20), b""):
                            digest.update(block)
                    ok = digest.hexdigest() == row["sha256"]
                if not ok:
                    bad.append(name)
            return bad

        bad = check()
        if bad:
            logger.warning(f"qfed {day}: {len(bad)} raw file(s) fail the manifest; fetching again")
            old_rows = self.manifest_rows(raw_dir)
            stamp = f"{pd.Timestamp.now('UTC'):%Y%m%dT%H%M%S%f}"
            quarantined = {}
            for name in bad:
                path = raw_dir / name
                if path.exists():
                    held = path.with_name(f"{name}.corrupt-{stamp}")
                    counter = 0
                    while held.exists():
                        counter += 1
                        held = path.with_name(f"{name}.corrupt-{stamp}-{counter}")
                    quarantined[name] = path.rename(held)
            self.fetch_raw(day, raw_dir, force=bad)  # an error leaves the quarantined copies
            bad = check()
            if bad:
                raise RuntimeError(f"{day}: raw files do not match the manifest: {bad}")
            new_rows = self.manifest_rows(raw_dir)
            for name, held in quarantined.items():
                old, new = old_rows.get(name), new_rows[name]
                if old is not None and old["sha256"] != new["sha256"]:
                    logger.warning(
                        f"qfed {name}: upstream changed (manifest {old['sha256']}, now "
                        f"{new['sha256']}); keeping {held.name}"
                    )
                    with open(raw_dir / "upstream_changed.jsonl", "a") as out:
                        entry = {"name": name, "old_sha256": old["sha256"]}
                        entry |= {"new_sha256": new["sha256"], "kept": held.name, "noted": stamp}
                        out.write(json.dumps(entry) + "\n")
                elif old is not None:
                    held.unlink()  # the same bytes as the old manifest row came back
                else:
                    logger.warning(f"qfed {name}: no manifest row to match; keeping {held.name}")
        return [raw_dir / name for name in names]

    # ---------------------------------------------------------------- bytes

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
        merged = merged.expand_dims(time=[time_value.to_datetime64()])
        for name in list(merged.data_vars):
            merged[name] = merged[name].transpose("time", "lat", "lon")
            for key, identity in _CF_SCALING.items():
                if key in merged[name].attrs:
                    if merged[name].attrs[key] != identity:
                        raise RuntimeError(f"{name}: {key} is not {identity}; cannot append as is")
                    del merged[name].attrs[key]  # xarray restores it from the stored array
            fill = merged[name].attrs.pop("_FillValue", None)
            if fill is not None:
                merged[name].encoding["_FillValue"] = fill
        merged["available"] = ("time", np.array([True]))
        merged["time"].encoding = dict(TIME_ENCODING)
        return merged

    def _append(self, ds: xr.Dataset, message: str, attrs: dict | None = None) -> None:
        """Append ``ds`` along ``time`` in one commit, keeping the store's global attributes."""
        merged_attrs = {**self.group_attrs(), **self.attrs, **(attrs or {})}
        session = self.get_icechunk_repo().writable_session("main")
        ds.attrs = merged_attrs
        ds.to_zarr(session.store, append_dim="time", mode="a", consolidated=False)
        session.commit(message)

    def commit_local(self, ds: xr.Dataset, day: dt.date) -> int:
        """Append a day's arrays as ordinary chunks. 1 if written, 0 if the day is stored.

        Raises:
            GranuleRefused: The day does not follow the store's last (dense, oldest first).
        """
        last = self.last_day()
        if last is not None and day <= last:
            return 0
        if last is not None and day != last + dt.timedelta(days=1):
            raise GranuleRefused(f"{day}", f"{day} would leave a hole: the next day is {last}+1")
        self._append(ds, f"{self.name} {day} (bytes)")
        return 1

    def commit_gap(self, days: Sequence[dt.date], reason: str) -> int:
        """Append ``days`` as explicit fill with ``available`` False, and record why.

        The arrays come from the stored variables' own attributes, dtype, chunks and fill, so
        the days look like their neighbours; chunks equal to the fill are not stored.

        Returns:
            Days written.
        """
        import dask.array as da

        last = self.last_day()
        if last is None or days[0] != last + dt.timedelta(days=1):
            raise GranuleRefused(f"{days[0]}", f"gap days must start the day after {last}")
        if any(b - a != dt.timedelta(days=1) for a, b in zip(days, days[1:])):
            raise GranuleRefused(f"{days[0]}", "gap days must be consecutive")
        template = xr.open_zarr(
            self.get_icechunk_repo().readonly_session("main").store,
            consolidated=False,
            mask_and_scale=False,
        )

        def plain(axis):
            attrs = {k: v for k, v in axis.attrs.items() if k != "_FillValue"}
            return xr.Variable(axis.dims, axis.values, attrs=attrs)

        count, data = len(days), {}
        for name, var in template.data_vars.items():
            if name == "available":
                continue
            fill = var.encoding.get("_FillValue", var.attrs.get("_FillValue"))
            chunks = (1, *var.encoding["chunks"][1:])
            array = da.full((count, *var.shape[1:]), fill, dtype=var.dtype, chunks=chunks)
            attrs = {k: v for k, v in var.attrs.items() if k not in (*_CF_SCALING, "_FillValue")}
            encoding = {k: v for k, v in var.encoding.items() if k not in attrs}
            encoding["_FillValue"] = fill
            new = xr.Variable(var.dims, array, attrs=attrs, encoding=encoding)
            data[name] = new
        data["available"] = xr.Variable(("time",), np.zeros(count, dtype=bool))
        stamps = [np.datetime64(f"{day}T12:00:00", "ns") for day in days]
        ds = xr.Dataset(
            data,
            coords={"time": stamps, "lat": plain(template["lat"]), "lon": plain(template["lon"])},
        )
        ds["time"].encoding = dict(TIME_ENCODING)
        first, last = days[0], days[-1]
        known = json.loads(self.group_attrs().get(UNPUBLISHED_ATTR, "{}"))
        known[f"{first}..{last}"] = reason
        self._append(
            ds,
            f"{self.name} {first}..{last} not published (filled, available False)",
            {UNPUBLISHED_ATTR: json.dumps(known, sort_keys=True)},
        )
        return count

    # ---------------------------------------------------------------- rolling

    def rolling_days(self, today: dt.date) -> tuple[dict[dt.date, set[str]], dt.date | None]:
        """The rolling directory's listed species per day (last 70 days) and its first day."""
        found: dict[dt.date, set[str]] = {}
        month = today.replace(day=1)
        for _ in range(3):
            found |= self.listing(ROLLING, month.year, month.month, missing_ok=True)
            month = (month - dt.timedelta(days=1)).replace(day=1)
        found = {d: s for d, s in found.items() if s}
        return found, (min(found) if found else None)

    def copy_rolling(self, raw_dir: pathlib.Path, today: dt.date | None = None) -> list[dt.date]:
        """Copy every complete rolling day not yet in ``raw_dir``; never touches the store.

        Returns:
            The days copied now.
        """
        today = today or pd.Timestamp.now("UTC").date()
        listed, first = self.rolling_days(today)
        if first is None:
            raise RuntimeError("the rolling directory lists no files")
        have = self.raw_days(raw_dir)
        copied = []
        for day in sorted(listed):
            if listed[day] >= set(SPECIES) and not have.get(day, set()) >= set(SPECIES):
                self.fetch_raw(day, raw_dir)
                copied.append(day)
        raw_dir.mkdir(parents=True, exist_ok=True)
        with open(raw_dir / "observations.jsonl", "a") as out:
            out.write(json.dumps({"observed": f"{today}", "first_retained_day": f"{first}"}) + "\n")
        return copied

    def run_rolling(self, raw_dir: pathlib.Path, today: dt.date | None = None) -> int:
        """Copy the rolling days raw, then (once the archive is in) commit them in order.

        Copying always happens. Committing starts at the store's next day and stops at the
        first day that is not complete: a partial day waits and nothing after it is written.
        Days after the archive's end and before the rolling directory's first retained day
        (as observed now, in listing or raw copies) that neither source holds are written
        as explicit fill, with ``available`` False and the observation date as the reason.

        Returns:
            Days written.

        Raises:
            RuntimeError: A day inside the rolling range is missing (missed by ingest), a raw
                file fails the manifest, or the archive holds a day the store lacks.
        """
        today = today or pd.Timestamp.now("UTC").date()
        had_manifest = (raw_dir / "manifest.jsonl").exists()
        self.copy_rolling(raw_dir, today)
        last = self.last_day()
        archive_last = self.archive_last_day()
        if last is None or last < archive_last:
            logger.warning(
                f"qfed: archive is in the store to {last}, not yet to {archive_last}; rolling "
                "days are copied but not committed"
            )
            return 0
        self.revise_gaps(raw_dir, today)
        listed, first_listed = self.rolling_days(today)
        raw = self.raw_days(raw_dir)
        complete = {d for d in set(listed) | set(raw) if (raw.get(d, set()) >= set(SPECIES))}
        partial = {d for d in set(listed) | set(raw) if d not in complete}
        if not complete:
            return 0
        first_retained = min(set(listed) | set(raw))
        written, gap, day = 0, [], last + dt.timedelta(days=1)
        while day <= max(complete):
            if day in complete:
                if gap:
                    self._commit_gap_run(gap, today, first_retained)
                    gap = []
                paths = self.verified_paths(day, raw_dir)
                written += self.commit_local(self.local_dataset(paths), day)
            elif day in partial:
                self._wait_for(day, raw_dir, today, first_listed)
                return written
            elif day < first_retained:
                waiting = raw_dir / "waiting.json"
                if waiting.exists() and f"{day}" in json.loads(waiting.read_text()):
                    raise RuntimeError(
                        f"{day} was only partly published when last seen and has rolled off the "
                        f"rolling directory (first retained day {first_retained}): its missing "
                        "files are lost; not filling it as unpublished"
                    )
                if not had_manifest:
                    raise RuntimeError(
                        f"{day}: the raw manifest was missing before this run and the store is "
                        f"behind the first retained day {first_retained}; not filling gaps "
                        "without the raw history (copy first with --copy-only, check the raw dir)"
                    )
                gap.append(day)
            else:
                raise RuntimeError(
                    f"{day} is inside the rolling directory's range (from {first_retained}) "
                    "but missing: missed by ingest"
                )
            day += dt.timedelta(days=1)
        return written

    def _wait_for(
        self, day: dt.date, raw_dir: pathlib.Path, today: dt.date, first_listed: dt.date
    ) -> None:
        """Log that a partial ``day`` waits; raise once it has rolled off or waited 3 days.

        Raises:
            RuntimeError: The day is older than the rolling directory's first listed day (its
                missing files are gone), or has been seen partial on 3 different days.
        """
        if day < first_listed:
            raise RuntimeError(
                f"{day} is only partly copied and has rolled off the rolling directory "
                f"(first listed day {first_listed}): its missing files are lost; the store "
                "stops here until someone decides"
            )
        path = raw_dir / "waiting.json"
        state = json.loads(path.read_text()) if path.exists() else {}
        seen = set(state.get(f"{day}", [])) | {f"{today}"}
        scratch = path.with_suffix(".tmp")
        scratch.write_text(json.dumps({**state, f"{day}": sorted(seen)}))
        scratch.replace(path)
        if len(seen) >= WAIT_DAYS:
            raise RuntimeError(
                f"{day} has been incomplete on {len(seen)} different days "
                f"({', '.join(sorted(seen))}); nothing after it can be written until it is "
                "complete or someone decides"
            )
        logger.warning(f"qfed {day}: not all files yet; waiting, nothing after it is written")

    def revise_gaps(self, raw_dir: pathlib.Path, today: dt.date) -> int:
        """Rewrite gap days that have since been published, in a new commit each time.

        Days with ``available`` False are compared with the archive and rolling listings.
        A day now in the rolling directory is rewritten from its verified raw copy
        (``available`` True, the range removed from ``unpublished_ranges`` and a note added
        to ``revisions``). A day now in the archive cannot be rewritten as references here,
        so it raises.

        Returns:
            Days rewritten.

        Raises:
            RuntimeError: A gap day is now in the archive.
        """
        store = self.get_icechunk_repo().readonly_session("main").store
        flags = xr.open_zarr(store, consolidated=False)["available"].load()
        gaps = [pd.Timestamp(t).date() for t, ok in zip(flags.time.values, flags.values) if not ok]
        rewritten = 0
        for day in gaps:
            if self.species_on(day, ARCHIVE, missing_ok=True):
                raise RuntimeError(
                    f"gap day {day} is now published in the archive; its references must be "
                    "written as a revision (not supported here)"
                )
            if self.species_on(day, ROLLING, missing_ok=True) >= set(SPECIES):
                self.fetch_raw(day, raw_dir)
                ds = self.local_dataset(self.verified_paths(day, raw_dir))
                self._rewrite_day(ds, day, today)
                rewritten += 1
        return rewritten

    def _rewrite_day(self, ds: xr.Dataset, day: dt.date, today: dt.date) -> None:
        """Replace one filled day by real data in a new commit, updating the attributes."""
        import zarr

        index = int(
            np.flatnonzero(self.stored_times() == np.datetime64(f"{day}T12:00:00", "ns"))[0]
        )
        known = json.loads(self.group_attrs().get(UNPUBLISHED_ATTR, "{}"))
        revised = {}
        for label, why in known.items():
            first, last = (dt.date.fromisoformat(x) for x in label.split(".."))
            if first <= day <= last:
                if first < day:
                    revised[f"{first}..{day - dt.timedelta(days=1)}"] = why
                if day < last:
                    revised[f"{day + dt.timedelta(days=1)}..{last}"] = why
            else:
                revised[label] = why
        notes = json.loads(self.group_attrs().get(REVISIONS_ATTR, "[]"))
        notes.append(f"{day}: published after it was filled; rewritten as available on {today}")
        session = self.get_icechunk_repo().writable_session("main")
        ds.drop_vars(["lat", "lon"]).to_zarr(
            session.store, region={"time": slice(index, index + 1)}, mode="r+", consolidated=False
        )
        root = zarr.open_group(session.store, mode="r+")
        root.attrs[UNPUBLISHED_ATTR] = json.dumps(revised, sort_keys=True)
        root.attrs[REVISIONS_ATTR] = json.dumps(notes)
        session.commit(f"{self.name} {day} rewritten as available (published after the fill)")

    def _commit_gap_run(self, days: list[dt.date], today: dt.date, first_retained: dt.date) -> None:
        """Write a run of unpublished days, after checking neither source holds them."""
        for day in days:
            if self.species_on(day, ARCHIVE, missing_ok=True) or self.species_on(
                day, ROLLING, missing_ok=True
            ):
                raise RuntimeError(f"{day} is listed by a source: not a gap, run the archive first")
        reason = (
            f"not published: absent from the archive and from the rolling NCCS directory, whose "
            f"first retained day was {first_retained} when observed on {today}"
        )
        for index in range(0, len(days), 8):
            self.commit_gap(days[index : index + 8], reason)


PROVIDERS = {"qfed_v2_6r1_0p1deg_daily": QfedProvider}


def main(argv: Sequence[str] | None = None) -> None:
    """Reference ``--start`` to ``--end`` (inclusive, oldest first), or handle the rolling dir."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--rolling", action="store_true", help="copy rolling days, then commit")
    parser.add_argument("--raw-dir", type=pathlib.Path, help="where rolling files are copied")
    parser.add_argument("--copy-only", action="store_true", help="with --rolling: copy, no commit")
    args = parser.parse_args(argv)
    provider = QfedProvider()
    if args.rolling:
        if args.raw_dir is None:
            parser.error("--rolling needs --raw-dir")
        if args.copy_only:
            logger.info(f"qfed rolling: {len(provider.copy_rolling(args.raw_dir))} day(s) copied")
            return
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

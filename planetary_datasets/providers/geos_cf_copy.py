r"""Copies of the NASA GEOS-CF v2 forecast bytes that NCCS rotates away.

The NCCS portal keeps the v2 forecast files of every collection but ``aqc`` for about 16
days, so the virtual references of ``bkr/geos/geos_cf_v2_fcst.icechunk`` go dead. This copier
saves the part of each 09Z run that bridges to the next analysis, the first day of leads
(valid time after the run's start, up to 24 hours later), into real chunks::

    bkr/geos/geos_cf_v2_fcst_copy.icechunk    root attribute era = "copy"

Each collection is a group (``met_tavg_1hr_slv``...) of ``(init_time, step, [level],
latitude, longitude)`` arrays with a ``valid_time`` coordinate, named as the virtual store
names them (:mod:`.virtualized.geos_cf_names`). ``aqc`` and the analysis streams stay
references and are not copied. The store never shares an axis with the references: it is a
separate store with its own era marker.

Ledgers, all attributes, so nothing is silent:

* group attribute :data:`COPIED_ATTR`: per run, the files copied, the bytes, the leads the
  portal no longer had, and when;
* root attribute :data:`UNAVAILABLE_ATTR`: per collection, the runs that expired on the portal
  before they were copied (or only in part), with the number of leads lost.

The NCCS portal serves about 0.2 MB/s a stream, so a day of all nine collections cannot be
fetched in a day. Collections are ranked (:data:`TIERS`): the six small ones are always
copied, whatever it takes; the three large ones (``met_inst``, ``chm_inst``, ``sat_inst``, in
that order) only while the pass has time left (``--budget-minutes``), oldest run first, which
is the run that expires first.

    python -m planetary_datasets.providers.geos_cf_copy --budget-minutes 600
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import pathlib
import shutil
import subprocess
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from typing import Sequence

import pandas as pd
from loguru import logger

from planetary_datasets.config import get_config
from planetary_datasets.providers.virtualized.geos_cf import (
    PORTAL,
    STREAMS,
    Collection,
    Portal,
    SourceFile,
    day_dirs,
    day_files,
)
from planetary_datasets.providers.virtualized.geos_cf_names import variable_names

STORE_PREFIX = "bkr/geos/geos_cf_v2_fcst_copy.icechunk"
ERA = "copy"
COPIED_ATTR = "geos_cf_copied"
UNAVAILABLE_ATTR = "geos_cf_unavailable"
#: First day with every collection on the portal, the start of what the copier can save.
DEFAULT_SINCE = dt.date(2026, 12, 12)
#: Hours of leads copied from each run.
BRIDGE = pd.Timedelta(hours=24)
#: The run copied, as the hour its name states.
RUN_HOUR = 9
#: Collections by priority: tier 0 is always copied, higher tiers with the time left.
TIERS: dict[str, int] = {
    "met_tavg_1hr_glo_L1440x721_slv": 0,
    "chm_tavg_1hr_glo_L1440x721_slv": 0,
    "ems_tavg_1hr_glo_L1440x721_slv": 0,
    "xgc_tavg_1hr_glo_L1440x721_slv": 0,
    "htf_inst_15mn_glo_L1440x721_slv": 0,
    "ghg_inst_3hr_glo_L1440x721_v72": 0,
    "met_inst_1hr_glo_L1440x721_p23": 1,
    "chm_inst_1hr_glo_L1440x721_v72": 2,
    "sat_inst_1hr_glo_L1440x721_v72": 3,
}
#: Never copied: kept long-term on the portal, so the references stay good.
REFERENCED = ("aqc_",)
#: A pass waits while the machine's free memory is under this percentage.
MEMORY_FLOOR = 25
USER_AGENT = "planetary-datasets-geos-copier"
DOWNLOAD_RETRIES = 4
LEVEL_CHUNK = 4

STREAM = STREAMS["v2_fcst"]


@dataclasses.dataclass(frozen=True)
class Task:
    """One run of one collection to copy.

    Attributes:
        tier: Priority, from :data:`TIERS`.
        day: The run's day.
        collection: The collection, as the portal names it.
        files: The files of the bridge that the portal still has.
        expected: Files a complete bridge has.
    """

    tier: int
    day: dt.date
    collection: str
    files: tuple[SourceFile, ...]
    expected: int

    @property
    def key(self) -> str:
        """The run's key in the ledgers."""
        return f"{self.day:%Y%m%d}_{RUN_HOUR:02d}z"


def in_bridge(collection: Collection, f: SourceFile) -> bool:
    """Whether a file is a lead within :data:`BRIDGE` of its run."""
    return (
        f.init is not None
        and f.init.hour == RUN_HOUR
        and (pd.Timedelta(0) < f.valid - f.init <= BRIDGE)
    )


def expected_steps(collection: Collection) -> pd.TimedeltaIndex:
    """The leads a complete bridge has."""
    steps = collection.steps
    return steps[steps <= BRIDGE]


def wanted(name: str) -> bool:
    """Whether the collection is copied, rather than left as references."""
    return name in TIERS and not name.startswith(REFERENCED)


def plan(
    portal: Portal, since: dt.date, today: dt.date
) -> tuple[list[Task], dict[str, dict[str, dict]]]:
    """What to copy, and what has expired.

    Returns:
        The tasks, tier then oldest run first, and the runs gone from the portal, by
        collection and run key, with the number of leads lost. A run is gone when the
        portal lists none of its files, once two days have passed since its run; a run
        listed in part is copied as far as it goes, its lost leads recorded when copied.
    """
    listed = set(day_dirs(portal, STREAM))
    tasks: list[Task] = []
    gone: dict[str, dict[str, dict]] = {}
    day = since
    while day <= today:
        files = day_files(portal, STREAM, day) if day in listed else []
        for name, tier in TIERS.items():
            collection = Collection(STREAM, name)
            have = tuple(f for f in files if f.collection == name and in_bridge(collection, f))
            expected = len(expected_steps(collection))
            if have:
                tasks.append(Task(tier, day, name, have, expected))
            elif day <= today - dt.timedelta(days=2):
                gone.setdefault(name, {})[f"{day:%Y%m%d}_{RUN_HOUR:02d}z"] = {
                    "leads_lost": expected,
                    "reason": "no files on the portal before the run was copied",
                }
        day += dt.timedelta(days=1)
    tasks.sort(key=lambda t: (t.tier, t.day, t.collection))
    return tasks, gone


def memory_free_percent() -> int | None:
    """Free memory on macOS (``memory_pressure``), or None where it cannot be read."""
    if sys.platform != "darwin":
        return None
    try:
        out = subprocess.run(
            ["memory_pressure"], capture_output=True, text=True, timeout=30, check=True
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    for line in out.splitlines():
        if "free percentage" in line:
            return int(line.rsplit(":", 1)[1].strip().rstrip("%"))
    return None


def wait_for_memory(floor: int = MEMORY_FLOOR, patience: float = 600.0, pause: float = 30.0):
    """Wait until free memory is at least ``floor`` percent; False if ``patience`` runs out."""
    deadline = time.monotonic() + patience
    while True:
        free = memory_free_percent()
        if free is None or free >= floor:
            return True
        if time.monotonic() >= deadline:
            return False
        logger.info(f"free memory {free}% under {floor}%; waiting")
        time.sleep(pause)


def fetch(url: str, to: pathlib.Path) -> int:
    """Download ``url`` (or copy a ``file://`` one) to ``to``; returns its size in bytes."""
    to.parent.mkdir(parents=True, exist_ok=True)
    if url.startswith("file://"):
        shutil.copyfile(url.removeprefix("file://"), to)
        return to.stat().st_size
    import requests

    for attempt in range(DOWNLOAD_RETRIES):
        try:
            with requests.get(
                url, stream=True, timeout=(30, 300), headers={"User-Agent": USER_AGENT}
            ) as response:
                if response.status_code == 404:
                    raise FileNotFoundError(url)
                response.raise_for_status()
                with open(to, "wb") as out:
                    for block in response.iter_content(1 << 20):
                        out.write(block)
            return to.stat().st_size
        except FileNotFoundError:
            raise
        except requests.RequestException as exc:
            if attempt == DOWNLOAD_RETRIES - 1:
                raise
            logger.debug(f"{url}: {exc}; retrying")
            time.sleep(2**attempt * 10)
    raise AssertionError("unreachable")


def shape_file(path: pathlib.Path, collection: Collection, f: SourceFile, names=None):
    """One downloaded file in the store's layout, loaded: renamed, level squeezed, one step."""
    import xarray as xr

    with xr.open_dataset(path, engine="h5netcdf", decode_times=False) as raw:
        ds = raw.load()
    if "time" in ds.dims:
        ds = ds.isel(time=0)
    ds = ds.drop_vars([v for v in ("time",) if v in ds.variables])
    if "lev" in ds.dims and collection.single_level:
        ds = ds.isel(lev=0)
    renames = {"lat": "latitude", "lon": "longitude"}
    if "lev" in ds.variables:
        renames["lev"] = collection.level_dim or "model_level"
    ds = ds.rename({k: v for k, v in renames.items() if k in ds.variables or k in ds.dims})
    names = names or variable_names({c: ds[c].attrs for c in ds.data_vars})
    for code in names:
        if code in ds.data_vars:
            ds[code].attrs["source_name"] = code
    ds = ds.rename_vars({c: n for c, n in names.items() if c in ds.data_vars})
    step = pd.Timedelta(f.valid - f.init)
    return ds.expand_dims(step=[step.to_timedelta64()])


def build_run(task: Task, scratch: pathlib.Path, workers: int):
    """Download and combine a task's files into one ``(init_time, step, ...)`` dataset.

    Returns:
        The dataset on the full bridge's steps (a lead the portal lacks is NaN), the bytes
        downloaded, and the leads missing.
    """
    import xarray as xr

    collection = Collection(STREAM, task.collection)
    steps = expected_steps(collection)
    work = scratch / task.collection / task.key
    shutil.rmtree(work, ignore_errors=True)

    def one(f: SourceFile):
        path = work / urllib.parse.unquote(f.url.rsplit("/", 1)[1])
        try:
            size = fetch(f.url, path)
        except FileNotFoundError:
            return None, 0
        try:
            return shape_file(path, collection, f), size
        finally:
            path.unlink(missing_ok=True)

    try:
        with ThreadPoolExecutor(workers) as pool:
            results = list(pool.map(one, task.files))
    finally:
        shutil.rmtree(work, ignore_errors=True)
    parts = [r for r, _ in results if r is not None]
    if not parts:
        raise FileNotFoundError(f"{task.collection} {task.key}: every file is gone")
    total = sum(size for _, size in results)
    ds = xr.concat(
        parts,
        dim="step",
        data_vars="minimal",
        coords="minimal",
        compat="override",
        join="override",
        combine_attrs="drop_conflicts",
    ).sortby("step")
    missing = [str(s) for s in steps.difference(pd.TimedeltaIndex(ds["step"].values))]
    ds = ds.reindex(step=steps.values)
    init = pd.Timestamp(task.files[0].init)
    ds = ds.expand_dims(init_time=[init.to_datetime64()])
    valid = init.to_datetime64() + ds["step"].values[None]
    ds = ds.assign_coords(valid_time=(("init_time", "step"), valid))
    return ds, total, missing


def encoding(ds) -> dict:
    """Chunks (one lead, a few levels, the whole grid) and zstd for every data variable."""
    from zarr.codecs import ZstdCodec

    out = {}
    for name, var in ds.data_vars.items():
        chunks = []
        for dim, size in zip(var.dims, var.shape):
            if dim in ("init_time", "step"):
                chunks.append(1)
            elif dim in ("model_level", "pressure_level"):
                chunks.append(min(size, LEVEL_CHUNK))
            else:
                chunks.append(size)
        out[name] = {"chunks": tuple(chunks), "compressors": (ZstdCodec(level=3),)}
    return out


def open_repo(prefix: str = STORE_PREFIX):
    """The copy store, created with its root attributes (the era marker) on first use."""
    import icechunk
    import zarr

    repo = get_config().icechunk_repo(prefix)
    session = repo.readonly_session("main")
    try:
        zarr.open_group(session.store, mode="r")
    except Exception:  # noqa: BLE001 - no root group yet
        write = repo.writable_session("main")
        zarr.open_group(write.store, mode="a").attrs.update(
            {
                "model": "NASA GMAO GEOS-CF",
                "era": ERA,
                "source": f"{PORTAL}/v2/fcst/",
                "bridge_hours": BRIDGE / pd.Timedelta(hours=1),
                "run_hour": RUN_HOUR,
                "description": (
                    "Copied bytes of the first 24 h of leads of each 09Z v2 forecast run, "
                    "which bridge to the next analysis. aqc and the analyses stay references "
                    "in the geos_cf_v2_fcst and geos_cf_v2_ana stores."
                ),
            }
        )
        write.commit(f"{prefix}: create copy store", rebase_with=icechunk.ConflictDetector())
    return repo


def copied(repo, group: str) -> dict:
    """The runs a group has copied, from its ledger."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (GroupNotFoundError, FileNotFoundError):
        return {}
    return dict(node.attrs.get(COPIED_ATTR, {}))


def write_run(repo, collection: Collection, task: Task, ds, size: int, missing: list[str]):
    """Append one run to its collection's group, with its ledger entry, in one commit."""
    import icechunk
    import zarr

    group = collection.short
    session = repo.writable_session("main")
    first = not copied(repo, group)
    if first:
        ds.to_zarr(
            session.store,
            group=group,
            mode="w-",
            zarr_format=3,
            consolidated=False,
            encoding=encoding(ds),
        )
    else:
        ds.to_zarr(
            session.store, group=group, append_dim="init_time", zarr_format=3, consolidated=False
        )
    node = zarr.open_group(session.store, path=group, mode="a")
    ledger = dict(node.attrs.get(COPIED_ATTR, {}))
    ledger[task.key] = {
        "files": int(ds.sizes["step"]) - len(missing),
        "bytes": size,
        "missing_leads": missing,
        "copied_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
    }
    node.attrs.update(
        {COPIED_ATTR: ledger, "collection": collection.name, "source": f"{PORTAL}/v2/fcst/"}
    )
    session.commit(
        f"geos_cf_v2_fcst_copy/{group}: {task.key} ({ledger[task.key]['files']} files)",
        rebase_with=icechunk.ConflictDetector(),
    )


def record_unavailable(repo, gone: dict[str, dict[str, dict]]) -> int:
    """Add the runs that expired uncopied to the root ledger; returns how many are new."""
    import icechunk
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    ledger = {k: dict(v) for k, v in root.attrs.get(UNAVAILABLE_ATTR, {}).items()}
    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    new = 0
    for name, runs in gone.items():
        have = copied(repo, Collection(STREAM, name).short)
        for key, entry in runs.items():
            if key in have or key in ledger.get(name, {}):
                continue
            ledger.setdefault(name, {})[key] = {**entry, "recorded": now}
            new += 1
    if new:
        root.attrs[UNAVAILABLE_ATTR] = ledger
        session.commit(
            f"geos_cf_v2_fcst_copy: {new} run(s) expired uncopied",
            rebase_with=icechunk.ConflictDetector(),
        )
    return new


def run(
    portal: Portal,
    repo,
    scratch: pathlib.Path,
    since: dt.date = DEFAULT_SINCE,
    today: dt.date | None = None,
    budget: float | None = None,
    workers: int = 2,
    dry_run: bool = False,
) -> dict:
    """One pass: copy what is due, then record what expired.

    Args:
        portal: The NCCS portal (or a local mirror).
        repo: The copy store, from :func:`open_repo`.
        scratch: Where downloads wait before they are written.
        since: First run day to copy.
        today: The day the pass runs (UTC today by default).
        budget: Seconds after which no tier above 0 task is started; None for no limit.
        workers: Downloads at once within a run.
        dry_run: Plan only.

    Returns:
        Counts: ``copied`` runs, ``skipped`` (budget or memory), ``unavailable`` newly
        recorded, ``bytes``.
    """
    today = today or dt.datetime.now(dt.timezone.utc).date()
    tasks, gone = plan(portal, since, today)
    stats = {"copied": 0, "skipped": 0, "unavailable": 0, "bytes": 0, "failed": 0}
    started = time.monotonic()
    done = {name: set(copied(repo, Collection(STREAM, name).short)) for name in TIERS}
    for task in tasks:
        if task.key in done[task.collection]:
            continue
        if dry_run:
            logger.info(f"would copy {task.collection} {task.key}: {len(task.files)} files")
            continue
        if task.tier > 0 and budget is not None and time.monotonic() - started > budget:
            stats["skipped"] += 1
            continue
        if not wait_for_memory():
            logger.warning("memory stayed under the floor; pass ends")
            stats["skipped"] += 1
            break
        collection = Collection(STREAM, task.collection)
        try:
            ds, size, missing = build_run(task, scratch, workers)
            write_run(repo, collection, task, ds, size, missing)
        except Exception as exc:  # noqa: BLE001 - retried next pass
            logger.warning(f"{task.collection} {task.key}: {exc}")
            stats["failed"] += 1
            continue
        stats["copied"] += 1
        stats["bytes"] += size
        logger.info(f"{task.collection} {task.key}: {size / 1e6:.0f} MB, {len(missing)} missing")
    if not dry_run:
        stats["unavailable"] = record_unavailable(repo, gone)
    return stats


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: one pass."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--since", type=dt.date.fromisoformat, default=DEFAULT_SINCE)
    parser.add_argument("--budget-minutes", type=float, default=None)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--portal", default=PORTAL)
    parser.add_argument("--store-prefix", default=STORE_PREFIX)
    parser.add_argument("--scratch", type=pathlib.Path, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    scratch = args.scratch or pathlib.Path(get_config().scratch_dir) / "geos_cf_copy"
    repo = open_repo(args.store_prefix)
    budget = None if args.budget_minutes is None else args.budget_minutes * 60
    stats = run(
        Portal(args.portal),
        repo,
        scratch,
        args.since,
        budget=budget,
        workers=args.workers,
        dry_run=args.dry_run,
    )
    logger.info(f"pass done: {stats}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

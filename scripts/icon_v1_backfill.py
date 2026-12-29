"""Backfill an ICON v1 store from the Source Cooperative archive, oldest run first.

The Dagster assets ``icon_global``, ``icon_global_art`` and ``icon_eu_art`` write one run
per partition through :class:`~planetary_datasets.providers.icon_v1.ICONV1Provider`. This
walks the archive's runs with the same provider, in time order, one run at a time: the
provider already reads, decodes and writes in parallel inside a memory ceiling, and a
second writer would only race the first.

**Each run is written by a fresh process.** A worker is spawned for one partition and
exits when it is done (:func:`~planetary_datasets.providers.icon_v1.run_partition_child`),
so nothing a run leaves behind in the process can slow the next one. That was not
hypothetical: s3fs kept every directory listing it made, and a backfill left running for a
day slowed to a quarter of its starting speed as garbage collection walked millions of
cached entries. The listing cache is now off, and the fresh process guards against
whatever else accumulates; it costs a few seconds of imports per run, against minutes of
writing. Still one partition at a time, so still one writer per store. ``--in-process``
runs everything in this process instead, for debugging.

Runs already stored, in any generation of the store, are skipped, so the script resumes
where it stopped. A run that fails is logged and the walk goes on; run the script again to
retry it.

**Very incomplete runs are skipped, not written.** The archive mirror lacks whole
parameters of some runs. Each run's directories are listed first, and an archive run
holding less than ``--min-archive-completeness`` of its expected fields (50% by default) is
left out; a live run needs ``--min-completeness`` (95%), since DWD may still be publishing
it. Skipped runs are listed at the end and appended to ``--skipped-log`` (a TSV,
``logs/icon_v1_<variant>_skipped.tsv`` by default), with their fraction and the parameters
missing most. A run at or above its threshold is written with NaN where its fields are
missing. ``--not-skipped`` leaves logged runs out of later passes, but a run whose latest
row is ``--recheck-after-days`` old (7) is listed again, a few a pass: the mirror's
backfills can complete it, and a run logged with defective files is tried again.

**Order.** Missing runs are written oldest first, so ``init_time`` stays sorted, unless
the archive backlog older than a run only DWD's live server has is longer than
:data:`IN_ORDER_BACKLOG`; then the live-only runs go first so they do not expire.

**Lag.** Every pass logs how far the newest stored run is behind the newest run DWD
lists, as a ``LAGGING`` warning beyond :data:`LAG_WARNING` (12 h).

**Grid eras.** ICON-ART and ICON-ART-EU changed grids with the 2026-10-06T00 run. Walking
forward from the archive's start, the old-grid runs fill the base store
(``icon_global_art.icechunk``, ``icon_eu_art.icechunk``) and the first new-grid run starts
a generation named after its day (``..._06102026.icechunk``), because its grid, and so its
schema fingerprint, differs.

**Ensembles.** ``eps``, ``art_eps`` and ``art_eu_eps`` write ICON-EPS, ICON-ART-EPS and
ICON-ART-EU-EPS with a ``member`` dimension. Their schemas come from the runs since
2026-12-19; an archived run from before then is written only if it matches its schema
exactly (grid, variables and levels), and is otherwise skipped and recorded in
``--skipped-log`` with the reason, so ``--not-skipped`` leaves it out from then on. A run
is written a few members at a time (``--members-per-write``) into one commit.

Before running it:

* **Make it the only writer.** Pause the variant's Dagster asset (or its schedule and any
  backfill of it) for as long as this runs. Two writers on one store race their commits.
* **Run it before enabling the live schedule.** A new generation is named after the first
  run written to it, and appends are cheapest in time order. Backfilling first means the
  ICON-Global generation is named after its earliest written run and the live runs then
  append after it.
* **No empty generations.** An interrupted first write leaves a repository named for its
  day with nothing committed; the script refuses to start while one exists (see
  :meth:`~planetary_datasets.providers.icon_v1.ICONV1Provider.empty_generations`) and
  names it. Delete it by hand once sure nothing is writing to it.
* Runs written out of order (for example a gap filled after later runs were stored) leave
  ``init_time`` unsorted. Materialise the manual ``reorder_store`` asset
  (``dags/assets/maintenance.py``) with this store's prefix and ``append_dim: init_time``
  once nothing is writing to it.

Usage::

    python scripts/icon_v1_backfill.py global --limit 10 --dry-run   # completeness only
    python scripts/icon_v1_backfill.py eu_art --start 2025-09-30
    python scripts/icon_v1_backfill.py global --min-completeness 0.9
    python scripts/icon_v1_backfill.py global_art --params T_2M TOT_PREC  # a test subset

``--params`` writes a subset of the model, which has a different schema from the full
store and so goes to a generation of its own; it is for trying the pipeline out, not for
filling the production stores.
"""

from __future__ import annotations

import argparse
import pathlib
import sys
import time
from typing import Callable

import pandas as pd
from loguru import logger

from planetary_datasets.common.store import axis_is_sorted
from planetary_datasets.memory import process_tree_rss_gb
from planetary_datasets.providers.icon_v1 import (
    DEFAULT_MIN_ARCHIVE_COMPLETENESS,
    DEFAULT_MIN_COMPLETENESS,
    VARIANT_MODELS,
    ICONV1Provider,
    PartitionResult,
    RunCompleteness,
    run_in_child,
    run_partition_child,
)
from planetary_datasets.providers.icon_v1_catalog import list_runs

#: Least memory a child is given, whatever the parent holds, in GB.
MIN_CHILD_CEILING_GB = 1.0

#: Columns of the skipped-runs log.
SKIPPED_COLUMNS = (
    "logged_at",
    "init_time",
    "source",
    "fraction",
    "present",
    "expected",
    "most_missing",
)


#: Archived runs still to do, older than the newest live-only run, that may be written
#: before it. At most this many, the pass writes in time order; more, and the live-only
#: runs go first so DWD does not delete them while the backlog drains.
IN_ORDER_BACKLOG = 4

#: How far the newest stored run may fall behind the newest run DWD lists before every
#: pass logs a warning about it.
LAG_WARNING = pd.Timedelta(12, "h")


def plan(
    provider: ICONV1Provider,
    start: pd.Timestamp | None,
    end: pd.Timestamp | None,
    live: bool = True,
    in_order_backlog: int = IN_ORDER_BACKLOG,
) -> tuple[list[pd.Timestamp], list[pd.Timestamp]]:
    """The runs in ``[start, end]``, and those of them not stored yet, in the order to write.

    Runs come from the archive and, with ``live``, from DWD's live server too, which the
    provider reads a run from while it is under a day old. The missing runs are written
    oldest first, so appends keep ``init_time`` sorted, unless more than
    ``in_order_backlog`` archived runs older than a run only the live server has are still
    to do: then the live-only runs come first, newest last, as DWD deletes them after about
    a day and a long backlog walked first would let them expire. Writing out of order
    leaves ``init_time`` unsorted until the store's reorder asset runs.

    Args:
        provider: Provider of the variant to backfill.
        start: First run to consider, or None for the earliest available.
        end: Last run to consider, or None for the latest available.
        live: Also consider runs DWD's live server lists.
        in_order_backlog: Most older archived runs to write before the live-only ones.

    Returns:
        ``(available, missing)``: every run in range oldest first, and the missing ones in
        the order to write them.
    """
    archived = set(list_runs(provider.model, "archive"))
    listed = set(list_runs(provider.model, "live")) if live else set()
    runs = pd.DatetimeIndex(sorted(archived | listed))
    if start is not None:
        runs = runs[runs >= start]
    if end is not None:
        runs = runs[runs <= end]
    missing = set(provider.missing_timesteps(runs)) if len(runs) else set()
    live_only = sorted(run for run in missing if run not in archived)
    rest = sorted(missing - set(live_only))
    if live_only and sum(run < live_only[-1] for run in rest) > in_order_backlog:
        return list(runs), live_only + rest
    return list(runs), sorted(missing)


def report_lag(
    provider: ICONV1Provider,
    stored: set[pd.Timestamp] | None = None,
    now: pd.Timestamp | None = None,
    threshold: pd.Timedelta = LAG_WARNING,
) -> pd.Timedelta | None:
    """Warn when the newest stored run is more than ``threshold`` behind DWD's newest.

    The reference is the newest run DWD's live server lists. If it cannot be listed, it is
    the run DWD would have finished by ``now``: the latest six-hourly run at least six
    hours old, so a store a run behind is never reported.

    Args:
        provider: Provider of the variant.
        stored: Runs already stored, if known; read from the store otherwise.
        now: The current time (UTC, naive), for tests.
        threshold: Lag above which a warning is logged.

    Returns:
        The lag, or None if nothing is stored.
    """
    now = now if now is not None else pd.Timestamp.now("UTC").tz_localize(None)
    stored = provider.stored_times() if stored is None else stored
    try:
        newest_listed = max(list_runs(provider.model, "live"), default=None)
        reference = "the newest run DWD lists"
    except Exception as exc:  # noqa: BLE001 - the check must not stop the pass
        logger.warning(f"{provider.name}: could not list DWD's runs for the lag check: {exc}")
        newest_listed = None
    if newest_listed is None:
        newest_listed = (now - pd.Timedelta(6, "h")).floor("6h")
        reference = "the run DWD should have published by now"
    if not stored:
        logger.warning(
            f"{provider.name}: LAGGING: nothing stored yet; {reference} is {newest_listed}"
        )
        return None
    newest_stored = max(stored)
    lag = newest_listed - newest_stored
    if lag > threshold:
        logger.warning(
            f"{provider.name}: LAGGING: newest stored run {newest_stored:%Y-%m-%dT%H:%M} is "
            f"{lag / pd.Timedelta(1, 'h'):.0f} h behind {reference} "
            f"({newest_listed:%Y-%m-%dT%H:%M}); check the lane's log and skipped-run ledger"
        )
    else:
        logger.info(
            f"{provider.name}: newest stored run {newest_stored:%Y-%m-%dT%H:%M}, "
            f"{lag / pd.Timedelta(1, 'h'):.0f} h behind {reference}"
        )
    return lag


def skipped_archive_runs(path: pathlib.Path, threshold: float = 1.0) -> set[pd.Timestamp]:
    """Runs ``path`` (a skipped-run TSV) records as below ``threshold`` in the archive.

    Those are left out by ``--not-skipped``: the archive mirror rarely fills a run in later,
    so planning them again only puts the same skipped runs at the head of every pass. A run
    logged at or above ``threshold`` (skipped under a stricter one) is planned again, and a
    run ever logged with defective files (no counts) is always left out; otherwise a run
    logged more than once is judged by its latest row. A run skipped while
    being read live is not included; DWD may still be publishing it.
    """
    if not path.exists():
        return set()
    table = pd.read_csv(path, sep="\t", usecols=["init_time", "source", "present", "expected"])
    archive = table[table["source"] == "archive"]
    # A row without counts records defective files, which no later pass mends.
    defective = set(archive.loc[archive["present"].isna(), "init_time"])
    latest = archive.dropna(subset=["present"]).drop_duplicates("init_time", keep="last")
    # From the counts, as RunCompleteness.fraction does: the fraction column is rounded,
    # and 49,999 of 100,000 must not read as 0.5.
    present, expected = latest["present"], latest["expected"]
    fraction = (present / expected).where(expected > 0, 1.0)
    below = set(latest.loc[fraction < threshold, "init_time"])
    return {pd.Timestamp(t) for t in defective | below}


#: Days after which a run ``--not-skipped`` leaves out is checked against the archive
#: again; see :func:`runs_due_for_recheck`.
RECHECK_AFTER_DAYS = 7.0

#: Most ledgered runs checked again in one pass.
RECHECK_PER_PASS = 4


def runs_due_for_recheck(
    path: pathlib.Path,
    threshold: float,
    older_than: pd.Timedelta,
    now: pd.Timestamp | None = None,
) -> list[tuple[pd.Timestamp, bool]]:
    """Runs :func:`skipped_archive_runs` leaves out whose latest row is ``older_than``.

    The mirror's own backfills can fill an archived run in after it was logged, and the
    defective-file check can be relaxed (salvaging a message with junk after it), so a run
    left out for good would stay a gap for good. Each is offered again once its latest row
    is old enough; checking it appends a new row, so a run that is still short waits
    another ``older_than``. Runs logged as not matching their schema are never offered: an
    archived run's layout does not change.

    Args:
        path: The skipped-run TSV.
        threshold: The archive completeness threshold in force.
        older_than: Age of the latest row after which a run is offered again.
        now: The current time (UTC, naive), for tests.

    Returns:
        ``(init_time, defective)`` pairs, the longest-waiting first; ``defective`` is True
        for a run whose latest row records defective files rather than counts.
    """
    if not path.exists():
        return []
    now = now if now is not None else pd.Timestamp.now("UTC").tz_localize(None)
    table = pd.read_csv(path, sep="\t", dtype={"most_missing": str})
    table = table[table["source"] == "archive"]
    if table.empty:
        return []
    latest = table.drop_duplicates("init_time", keep="last")
    mismatched = latest["most_missing"].fillna("").str.startswith("schema mismatch")
    latest = latest[~mismatched]
    left_out = skipped_archive_runs(path, threshold)
    logged_at = pd.to_datetime(latest["logged_at"], utc=True).dt.tz_localize(None)
    due = latest[(logged_at <= now - older_than).to_numpy()]
    due = due.assign(_logged=logged_at[due.index]).sort_values("_logged", kind="stable")
    return [
        (pd.Timestamp(row.init_time), bool(pd.isna(row.present)))
        for row in due.itertuples()
        if pd.Timestamp(row.init_time) in left_out
    ]


def recheck_skipped(
    provider: ICONV1Provider,
    path: pathlib.Path,
    due: list[tuple[pd.Timestamp, bool]],
    to_do: set[pd.Timestamp],
    limit: int,
) -> list[pd.Timestamp]:
    """List up to ``limit`` of the runs ``due`` again; return those to write after all.

    A run already stored, or not planned this pass, is passed over without a listing. A
    run that was logged incomplete is listed in the archive: at or above the provider's
    archive threshold now, it is returned; still short, it is logged again (a new row,
    so it waits another period). A run logged with defective files is returned as it is,
    for the write to try again; if its files are still defective the write logs it anew.

    Args:
        provider: Provider of the variant.
        path: The skipped-run TSV.
        due: From :func:`runs_due_for_recheck`.
        to_do: Runs the pass found missing from the store.
        limit: Most runs to check.

    Returns:
        The runs to write, oldest first.
    """
    found: list[pd.Timestamp] = []
    checked = 0
    for it, defective in due:
        if checked >= limit:
            break
        if it not in to_do:
            continue
        checked += 1
        if defective:
            logger.info(f"{provider.name}: {it} logged with defective files; trying it again")
            found.append(it)
            continue
        try:
            _, listed = provider.list_run(it, "archive")
        except Exception as exc:  # noqa: BLE001 - one listing must not stop the pass
            logger.warning(f"{provider.name}: could not list {it} again: {exc}")
            continue
        threshold = provider.threshold_for("archive")
        if listed.fraction >= threshold:
            logger.info(
                f"{provider.name}: {it} now lists {listed.fraction:.1%} of its fields in the "
                f"archive, at or above {threshold:.0%}; writing it"
            )
            found.append(it)
        else:
            logger.info(
                f"{provider.name}: {it} still lists {listed.fraction:.1%} in the archive; "
                "logged again"
            )
            log_skipped(path, listed)
    return sorted(found)


#: Failures that come from the archived files themselves, so retrying cannot help.
PERMANENT_FAILURES = ("truncated GRIB2 message", "expected exactly one GRIB2 message")


def is_permanent_failure(error: BaseException) -> bool:
    """True when ``error`` reports a defect in the files, not a transient read failure."""
    return any(marker in str(error) for marker in PERMANENT_FAILURES)


def log_failed(path: pathlib.Path, init_time: pd.Timestamp, error: BaseException) -> None:
    """Record an archived run whose files are defective in the skipped-run TSV at ``path``.

    It is then left out by ``--not-skipped`` like an incomplete one; the error goes in the
    ``most_missing`` column and the counts are left empty.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    message = " ".join(str(error).split())[:300]
    with path.open("a", encoding="utf-8") as out:
        if new:
            out.write("\t".join(SKIPPED_COLUMNS) + "\n")
        row = (
            pd.Timestamp.now("UTC").strftime("%Y-%m-%dT%H:%M:%SZ"),
            pd.Timestamp(init_time).isoformat(),
            "archive",
            "",
            "",
            "",
            f"failed: {message}",
        )
        out.write("\t".join(row) + "\n")


def log_mismatch(path: pathlib.Path, completeness: RunCompleteness) -> None:
    """Record a run skipped for not matching its schema in the skipped-run TSV at ``path``.

    Logged like a run with defective files, without counts and with the reason in the
    ``most_missing`` column, so ``--not-skipped`` always leaves it out: an archived run's
    layout does not change.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    message = " ".join(str(completeness.mismatch).split())[:300]
    with path.open("a", encoding="utf-8") as out:
        if new:
            out.write("\t".join(SKIPPED_COLUMNS) + "\n")
        row = (
            pd.Timestamp.now("UTC").strftime("%Y-%m-%dT%H:%M:%SZ"),
            completeness.init_time.isoformat(),
            completeness.source,
            "",
            "",
            "",
            f"schema mismatch: {message}",
        )
        out.write("\t".join(row) + "\n")


def log_skipped(path: pathlib.Path, completeness: RunCompleteness) -> None:
    """Append one skipped run to the TSV at ``path``, writing a header for a new file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    with path.open("a", encoding="utf-8") as out:
        if new:
            out.write("\t".join(SKIPPED_COLUMNS) + "\n")
        row = (
            pd.Timestamp.now("UTC").strftime("%Y-%m-%dT%H:%M:%SZ"),
            completeness.init_time.isoformat(),
            completeness.source,
            f"{completeness.fraction:.4f}",
            str(completeness.present),
            str(completeness.expected),
            completeness.most_missing(),
        )
        out.write("\t".join(row) + "\n")


def report_completeness(provider: ICONV1Provider, runs: list[pd.Timestamp]) -> None:
    """List each run's directories and log how complete it is. Nothing is read or written.

    Each run is listed in the source the backfill itself would read it from.
    """
    for it in runs:
        source = provider.source_for(it)
        if source is None:
            logger.info(f"{provider.name}: {it:%Y-%m-%dT%H:%M} is in no source")
            continue
        present, listed = provider.list_run(it, source)
        verdict = "write" if listed.fraction >= provider.threshold_for(source) else "SKIP"
        mismatch = provider.schema_mismatch(it, source, present)
        if mismatch is not None:
            verdict = f"SKIP, schema mismatch: {mismatch}"
        era = provider.plan_for(it).era
        logger.info(
            f"{provider.name}: {it:%Y-%m-%dT%H:%M} grid {era.grid_number}, {source}: "
            f"{listed.present:,}/{listed.expected:,} fields ({listed.fraction:.1%}) "
            f"listed in {listed.seconds:.1f}s -> {verdict}"
            + (f"; most missing: {listed.most_missing(5)}" if listed.fraction < 1 else "")
        )


class PartitionRunner:
    """Runs one partition at a time, each in a freshly spawned process unless told not to.

    The child (:func:`~planetary_datasets.providers.icon_v1.run_in_child`) imports the
    library afresh, builds its provider, writes its run and exits. It lives no longer than
    this process: it ends itself if this one is killed, and an interrupt here terminates
    it, so a restarted backfill never finds a second writer still at work.

    The child's memory ceiling is the configured one less what this process holds, so the
    two together stay within ``--ceiling-gb``.
    """

    def __init__(
        self,
        variant: str,
        provider_kwargs: dict,
        isolated: bool = True,
        target: Callable[[str, pd.Timestamp, dict], PartitionResult] = run_partition_child,
    ) -> None:
        """Set up a runner.

        Args:
            variant: Provider variant.
            provider_kwargs: Keyword arguments for the provider each run builds.
            isolated: Run each partition in a fresh spawned process.
            target: What runs one partition; module-level so a child can import it.
        """
        self.variant = variant
        self.provider_kwargs = provider_kwargs
        self.isolated = isolated
        self.target = target

    def child_kwargs(self) -> dict:
        """The provider arguments for a child: its ceiling less this process's memory."""
        kwargs = dict(self.provider_kwargs)
        ceiling = kwargs.get("ceiling_gb")
        if ceiling is not None:
            kwargs["ceiling_gb"] = max(MIN_CHILD_CEILING_GB, ceiling - process_tree_rss_gb())
        return kwargs

    def __call__(self, it: pd.Timestamp) -> PartitionResult:
        """Write one run; raises whatever the run raised, or ChildDied."""
        if not self.isolated:
            return self.target(self.variant, it, self.provider_kwargs)
        return run_in_child(self.target, self.variant, it, self.child_kwargs())


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point. Returns the exit code."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("variant", choices=sorted(VARIANT_MODELS))
    parser.add_argument("--start", type=pd.Timestamp, help="first run, e.g. 2026-10-01T00:00")
    parser.add_argument("--end", type=pd.Timestamp, help="last run, inclusive")
    parser.add_argument("--limit", type=int, help="consider only the first N runs to do")
    parser.add_argument("--params", nargs="+", help="only these DWD parameters (a test subset)")
    parser.add_argument("--ceiling-gb", type=float, default=4.0, help="memory ceiling per run")
    parser.add_argument("--fetch-workers", type=int, default=8, help="reads per block")
    parser.add_argument(
        "--live-fetch-workers", type=int, default=4, help="reads per block from DWD's server"
    )
    parser.add_argument("--max-workers", type=int, default=4, help="blocks in flight")
    parser.add_argument(
        "--members-per-write",
        type=int,
        default=1,
        help="ensemble members per region write of a run; memory does not depend on it",
    )
    parser.add_argument(
        "--min-completeness",
        type=float,
        default=DEFAULT_MIN_COMPLETENESS,
        help="fraction of a live run's fields DWD must list for it to be written",
    )
    parser.add_argument(
        "--min-archive-completeness",
        type=float,
        default=DEFAULT_MIN_ARCHIVE_COMPLETENESS,
        help="fraction of an archive run's fields the mirror must list; NaN for the rest",
    )
    parser.add_argument(
        "--skipped-log",
        type=pathlib.Path,
        help="TSV skipped runs are appended to (default logs/icon_v1_<variant>_skipped.tsv)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="list each run and report its completeness; write nothing",
    )
    parser.add_argument(
        "--not-skipped",
        action="store_true",
        help="leave out runs --skipped-log already records as incomplete in the archive",
    )
    parser.add_argument(
        "--recheck-after-days",
        type=float,
        default=RECHECK_AFTER_DAYS,
        help="with --not-skipped, check a left-out run against the archive again once its "
        "latest row is this many days old; 0 never does",
    )
    parser.add_argument(
        "--recheck-per-pass",
        type=int,
        default=RECHECK_PER_PASS,
        help="most left-out runs checked again in one pass",
    )
    parser.add_argument(
        "--archive-only",
        action="store_true",
        help="consider only archived runs, and read them from the archive even while DWD's "
        "live server still lists them (once the mirror has every file DWD lists)",
    )
    parser.add_argument(
        "--in-process",
        action="store_true",
        help="write every run in this process rather than a fresh one per run",
    )
    args = parser.parse_args(argv)

    provider_kwargs = {
        "params": args.params,
        "ceiling_gb": args.ceiling_gb,
        "fetch_workers": args.fetch_workers,
        "live_fetch_workers": args.live_fetch_workers,
        "max_workers": args.max_workers,
        "min_completeness": args.min_completeness,
        "min_archive_completeness": args.min_archive_completeness,
        "prefer_archive": args.archive_only,
    }
    if VARIANT_MODELS[args.variant].endswith("-eps"):
        provider_kwargs["members_per_write"] = args.members_per_write
    provider = ICONV1Provider(args.variant, **provider_kwargs)
    skipped_log = args.skipped_log or pathlib.Path("logs") / f"icon_v1_{args.variant}_skipped.tsv"

    empty = provider.empty_generations()
    if empty:
        logger.error(
            f"{provider.name}: {len(empty)} generation(s) exist with nothing committed: "
            f"{', '.join(provider.config.store_path(p) for p in empty)}. An interrupted write "
            "left them; a run of the same day would be written into one. Delete them (and "
            "make sure nothing is writing to them) before backfilling."
        )
        return 2

    archived, missing = plan(provider, args.start, args.end, live=not args.archive_only)
    if args.not_skipped:
        before = skipped_archive_runs(skipped_log, args.min_archive_completeness)
        again: list[pd.Timestamp] = []
        if args.recheck_after_days > 0 and not args.dry_run:
            due = runs_due_for_recheck(
                skipped_log,
                args.min_archive_completeness,
                pd.Timedelta(args.recheck_after_days, "D"),
            )
            again = recheck_skipped(
                provider, skipped_log, due, set(missing) & before, args.recheck_per_pass
            )
        missing = [run for run in missing if run not in before or run in again]
    if args.limit is not None:
        missing = missing[: args.limit]
    logger.info(
        f"{provider.name}: {len(archived)} run(s) in range, {len(missing)} to do, "
        f"stores: {provider.describe_store()}"
    )
    if missing:
        logger.info(f"{provider.name}: first {missing[0]}, last {missing[-1]}")
    report_lag(provider)
    if args.dry_run:
        report_completeness(provider, missing)
        return 0

    written = failed = 0
    skipped: list[RunCompleteness] = []
    mismatched: list[RunCompleteness] = []
    started = time.monotonic()
    runner = PartitionRunner(
        args.variant, provider_kwargs, isolated=not args.in_process, target=run_partition_child
    )
    for number, it in enumerate(missing, 1):
        run_started = time.monotonic()
        try:
            result = runner(it)
        except Exception as exc:  # noqa: BLE001 - one bad run must not stop the backfill
            failed += 1
            logger.exception(f"{provider.name}: run {it} failed: {exc}")
            if is_permanent_failure(exc) and provider.source_for(it) == "archive":
                log_failed(skipped_log, it, exc)
                logger.warning(
                    f"{provider.name}: {it} recorded as skipped: its files are defective"
                )
            # A run that failed while starting a new generation leaves it empty, and
            # the next run of that day would be written into it; stop instead, as the
            # startup check would.
            empty = provider.empty_generations()
            if empty:
                logger.error(
                    f"{provider.name}: run {it} left {', '.join(empty)} with nothing "
                    "committed; stopping. Delete it before restarting the backfill."
                )
                break
            continue
        written += int(result.written)
        listed = result.completeness
        if not result.written and listed is not None and listed.mismatch is not None:
            mismatched.append(listed)
            log_mismatch(skipped_log, listed)
        elif (
            not result.written
            and listed is not None
            and listed.fraction < provider.threshold_for(listed.source)
        ):
            skipped.append(listed)
            log_skipped(skipped_log, listed)
        took = time.monotonic() - run_started
        elapsed = time.monotonic() - started
        logger.info(
            f"{provider.name}: [{number}/{len(missing)}] {it} "
            f"{'written' if result.written else 'skipped'} in {took / 60:.1f} min "
            f"({took - result.seconds:.1f}s of it starting the worker); "
            f"{elapsed / 3600:.1f} h so far, "
            f"~{elapsed / number * (len(missing) - number) / 3600:.1f} h to go"
        )
    nothing = len(missing) - written - failed - len(skipped) - len(mismatched)
    logger.info(
        f"{provider.name}: {written} run(s) written, {len(skipped)} skipped as incomplete, "
        + (f"{len(mismatched)} skipped as not matching the schema, " if mismatched else "")
        + f"{failed} failed, {nothing} with nothing to do, in "
        f"{(time.monotonic() - started) / 3600:.1f} h"
    )
    for listed in mismatched:
        logger.info(f"  skipped {listed.init_time:%Y-%m-%dT%H:%M}: {listed.mismatch}")
    for listed in skipped:
        logger.info(
            f"  skipped {listed.init_time:%Y-%m-%dT%H:%M}: {listed.fraction:.1%} "
            f"({listed.present:,}/{listed.expected:,}); most missing {listed.most_missing(5)}"
        )
    if skipped or mismatched:
        logger.info(f"{provider.name}: skipped runs appended to {skipped_log}")
    if written:
        for prefix in provider.generations():
            if not axis_is_sorted(provider.config.icechunk_repo(prefix), append_dim="init_time"):
                logger.warning(
                    f"{provider.name}: init_time in {prefix} is out of order; run the "
                    "reorder_store asset on it once nothing is writing to it"
                )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

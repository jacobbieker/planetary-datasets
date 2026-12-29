"""Mirror whole ICON runs from DWD's open data server into the Source Cooperative archive.

DWD keeps about a day of each model under ``https://opendata.dwd.de/weather/nwp/v1/m``.
The archive at :data:`~planetary_datasets.providers.icon_v1_catalog.ARCHIVE_ROOT` holds a
byte-for-byte copy going back further, in the same layout with the run directory's colon
decoded::

    <model>/p/<PARAM>/[lvt1/<type>/lv1/<level>/]r/<YYYY-MM-DDTHH:MM>/[e/<member>/]s/PT<HHH>H<MM>M.grib2

and :mod:`scripts.icon_v1_backfill` builds the ICON v1 stores from it. This keeps that copy
growing: every pass, for each model, every run the server lists has every step of every
field it lacks copied across, straight from the server to the archive. Fields and their
steps are discovered as in :mod:`~planetary_datasets.providers.icon_d2_ruc_mirror`; what a
run already has is read from one archive listing per field, so a pass over runs already
mirrored makes no downloads.

Sizes, measured 2026-10-22: ICON-ART-EU ~15,100 files and 12 GB a run, ICON-ART ~26,900
files and 33 GB, four runs a day each. ICON-Global (~151,000 files, ~400 GB a run) works
the same way; it is not in the default models, and runs as its own lane.

The ensembles (``icon-eps``, 40 members; ``icon-art-eps`` and ``icon-art-eu-eps``, 10 each)
add an ``e/<member>/`` level and are mirrored the same way, one lane per model. Estimated
from DWD's listings on 2026-12-20: about 98,000, 166,000 and 137,000 files a run, roughly
130, 260 and 165 GB, four runs a day each.

Every file is checked to be whole GRIB2 before it is written, and is written with one PUT,
so the archive never holds a truncated or appended copy. Runs are visited oldest first, the
order DWD deletes them in; a run still missing files when it is :data:`AT_RISK_AGE` old is
logged as at risk, and one that leaves the server unfinished as lost. Once a run has settled
(and before DWD starts deleting it) a small manifest,
``<model>/manifests/<YYYY-MM-DDTHH:MM>.json``, records what it should have
and what the archive lacks, so a restarted mirror (or a store writer) need not list it again.
The discovered fields are cached locally, so a restart does not walk the tree again either.

    python -m planetary_datasets.providers.icon_v1_mirror icon-art icon-art-eu [--once]
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import itertools
import json
import os
import pathlib
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Sequence, Tuple

import fsspec
import pandas as pd
from loguru import logger

from planetary_datasets.common.download import read_bytes
from planetary_datasets.config import get_config
from planetary_datasets.providers.icon_d2_ruc_mirror import Field, Mirror, run_url_name
from planetary_datasets.providers.icon_v1_catalog import ARCHIVE_ROOT, LIVE_ROOT, ListingError

#: Mirror every step: no lead time is beyond this.
ALL_STEPS = pd.Timedelta(10_000, "h")
DEFAULT_MODELS = ("icon-art", "icon-art-eu")
#: Log a run's progress every this many files.
PROGRESS_EVERY = 5000
_RUN_FORMAT = "%Y-%m-%dT%H:%M"
#: Time after a run's start by which DWD has published all of it. From then on a field is
#: expected to have only the steps the server lists for that run: the 06/18Z runs stop
#: earlier than the 00/12Z ones a field's steps are discovered from (ICON-EPS V_10M has
#: 21 steps at 06Z against 111 at 00Z), so asking for the rest only ever gets a 404.
SETTLED_AFTER = pd.Timedelta(12, "h")
#: A run this old that still lacks files is close to being deleted: DWD keeps about a day.
AT_RISK_AGE = pd.Timedelta(18, "h")
#: From this age DWD may be deleting a run (on 2026-12-29 a 27 h old ICON-ART-EU run had
#: 4,006 of its 15,049 files left), so its listing no longer says what it published and no
#: manifest is written for it.
MANIFEST_BEFORE = pd.Timedelta(22, "h")
#: Directory beside ``p/`` holding one manifest per settled run.
MANIFEST_DIR = "manifests"
#: Times a file that is not whole GRIB2 is fetched again before it is left for a later pass.
INVALID_RETRIES = 2
#: Passes in a row in which every model failed before the process exits for a restart.
FAILED_PASSES_BEFORE_EXIT = 3
DEFAULT_STATE_DIR = pathlib.Path(
    os.environ.get("ICON_V1_MIRROR_STATE", "~/.cache/planetary_datasets/icon_v1_mirror")
).expanduser()


class InvalidGrib(ValueError):
    """Downloaded bytes are not a sequence of whole GRIB2 messages."""


def grib2_messages(data: bytes) -> int:
    """Count the GRIB2 messages ``data`` consists of, end to end.

    Each message must start with ``GRIB``, be edition 2, end with ``7777`` exactly where its
    declared length says, and the last must end exactly at the end of ``data``: a truncated
    download, an HTML error page and a file with bytes appended all fail.

    Raises:
        InvalidGrib: ``data`` is empty or anything but whole GRIB2 messages.
    """
    offset = count = 0
    size = len(data)
    while offset < size:
        head = data[offset : offset + 16]
        if len(head) < 16 or head[:4] != b"GRIB" or head[7] != 2:
            raise InvalidGrib(f"no GRIB2 message at byte {offset} of {size}")
        end = offset + int.from_bytes(head[8:16], "big")
        if end > size:
            raise InvalidGrib(f"message at byte {offset} ends at {end}, past the {size} bytes")
        if end - offset < 20 or data[end - 4 : end] != b"7777":
            raise InvalidGrib(f"message at byte {offset} does not end in 7777")
        offset = end
        count += 1
    if not count:
        raise InvalidGrib("empty file")
    return count


class ArchiveMirror(Mirror):
    """Copies whole runs of one model from DWD into the archive bucket."""

    def __init__(self, model: str, fs, archive_root: str = ARCHIVE_ROOT, workers: int = 16):
        """Build a mirror for one model.

        Args:
            model: DWD model directory, e.g. ``icon-art``.
            fs: Writable filesystem of the archive bucket, with listings cache off.
            archive_root: ``s3://`` root holding one directory per model.
            workers: Concurrent listings and copies.
        """
        super().__init__(
            archive_root.removeprefix("s3://").rstrip("/") + f"/{model}/p",
            base_url=f"{LIVE_ROOT}/{model}/p",
            workers=workers,
            max_lead=ALL_STEPS,
        )
        self.model = model
        self.label = model
        self.fs = fs
        self.dest = str(self.root)
        self.manifest_root = f"{self.dest.removesuffix('/p')}/{MANIFEST_DIR}"
        #: Current time, naive UTC; replaceable in tests.
        self.now = lambda: pd.Timestamp.now("UTC").tz_localize(None)
        #: Files each unfinished run still lacked after its last visit.
        self.outstanding: Dict[pd.Timestamp, int] = {}
        #: Runs whose manifest has been looked for since this process started.
        self.manifest_checked: set[pd.Timestamp] = set()
        #: Digest of the manifest last written for each run, to skip unchanged rewrites.
        self.manifest_written: Dict[pd.Timestamp, str] = {}

    def key(self, field: Field, run: pd.Timestamp, step: str) -> str:
        """Archive key of one file."""
        return f"{self.dest}/{field.run_dir(run.strftime(_RUN_FORMAT))}/{step}"

    def present(self, field: Field, run: pd.Timestamp) -> set[str]:
        """Step files the archive already has for ``field`` in ``run``."""
        prefix = f"{self.dest}/{field.run_dir(run.strftime(_RUN_FORMAT))}"
        try:
            return {key.rsplit("/", 1)[-1] for key in self.fs.ls(prefix, detail=False)}
        except FileNotFoundError:
            return set()

    def expected(
        self, field: Field, run: pd.Timestamp, have: set[str] | None = None
    ) -> Tuple[str, ...]:
        """Steps of ``field`` that ``run`` should have.

        Until the run has settled these are the field's discovered steps, as some may not
        be published yet. Once it has, those the server lists for the run count, and those
        the archive already ``have``, which the server may since have deleted.
        """
        if not self.settled(run):
            return field.steps
        try:
            listed = set(self.list_dir(field.run_dir(run_url_name(run))))
        except ListingError as exc:
            # Trying every discovered step costs at most some 404s; skipping would leave
            # the field for a pass that may come after DWD has deleted the run.
            logger.debug(f"{self.model}: {exc}; trying every discovered step")
            return field.steps
        listed |= have or set()
        return tuple(step for step in field.steps if step in listed)

    def manifest_due(self, run: pd.Timestamp) -> bool:
        """Whether ``run`` has settled and DWD is not yet deleting it."""
        return SETTLED_AFTER <= self.now() - run < MANIFEST_BEFORE

    def settled(self, run: pd.Timestamp) -> bool:
        """Whether DWD has finished publishing ``run``."""
        return self.now() - run >= SETTLED_AFTER

    def lacking(self, run: pd.Timestamp) -> List[Tuple[Field, Tuple[str, ...], List[str]]]:
        """``(field, expected steps, steps the archive lacks)`` for every field of ``run``."""

        def one(field: Field) -> Tuple[Field, Tuple[str, ...], List[str]]:
            have = self.present(field, run)
            expected = self.expected(field, run, have)
            return field, expected, [step for step in expected if step not in have]

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            return list(pool.map(one, self.fields))

    def missing(self, run: pd.Timestamp) -> List[Tuple[str, str]]:
        """``(url, key)`` of every file of ``run`` the archive lacks."""
        return [
            (self.url(field, run, step), self.key(field, run, step))
            for field, _, steps in self.lacking(run)
            for step in steps
        ]

    def copy(self, url: str, key: str) -> bool:
        """Copy one file; False when the server does not have it (yet).

        The file is written only once it has been read whole and checked to be whole GRIB2
        messages, with a single PUT, so a reader never sees part of it.

        Raises:
            InvalidGrib: Every read gave something other than whole GRIB2 messages.
        """
        problem: InvalidGrib | None = None
        for _ in range(INVALID_RETRIES):
            data = read_bytes(url, retries=3, timeout=300)
            if data is None:
                return False
            try:
                messages = grib2_messages(data)
            except InvalidGrib as exc:
                problem = exc
                continue
            if messages > 1:
                logger.warning(f"{self.model}: {url} holds {messages} GRIB2 messages")
            self.fs.pipe_file(key, data)
            return True
        raise InvalidGrib(f"{url}: {problem}")

    def manifest_key(self, run: pd.Timestamp) -> str:
        """Archive key of ``run``'s manifest."""
        return f"{self.manifest_root}/{run.strftime(_RUN_FORMAT)}.json"

    def manifest_says_complete(self, run: pd.Timestamp) -> bool:
        """Whether an earlier pass recorded ``run`` as settled and complete."""
        try:
            manifest = json.loads(self.fs.cat_file(self.manifest_key(run)))
        except FileNotFoundError:
            return False
        except (OSError, ValueError) as exc:
            logger.warning(f"{self.model}: could not read the manifest of {run}: {exc!r}")
            return False
        return bool(manifest.get("complete"))

    def write_manifest(
        self, run: pd.Timestamp, fields: List[Tuple[Field, Tuple[str, ...], List[str]]]
    ) -> None:
        """Record what settled ``run`` should have and what the archive still lacks.

        Fields sharing a set of steps point at one entry of ``step_sets``, which keeps the
        manifest of an ICON-Global run to tens of kilobytes.
        """
        step_sets: List[List[str]] = []
        index: Dict[Tuple[str, ...], int] = {}
        expected: Dict[str, int] = {}
        missing: Dict[str, List[str]] = {}
        for field, steps, lacking in fields:
            if not steps:
                continue
            path = field.run_dir(run.strftime(_RUN_FORMAT))
            if steps not in index:
                index[steps] = len(step_sets)
                step_sets.append(list(steps))
            expected[path] = index[steps]
            if lacking:
                missing[path] = sorted(lacking)
        body = {
            "model": self.model,
            "run": run.strftime(_RUN_FORMAT),
            "complete": not missing,
            "expected_files": sum(len(steps) for _, steps, _ in fields),
            "missing_files": sum(len(steps) for steps in missing.values()),
            "step_sets": step_sets,
            "fields": expected,
            "missing": missing,
        }
        digest = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
        if self.manifest_written.get(run) == digest:
            return
        body["written"] = self.now().isoformat()
        try:
            self.fs.pipe_file(self.manifest_key(run), json.dumps(body).encode())
        except OSError as exc:
            logger.warning(f"{self.model}: could not write the manifest of {run}: {exc!r}")
            return
        self.manifest_written[run] = digest

    def mirror_run(self, run: pd.Timestamp) -> Tuple[int, int]:
        """Copy what ``run`` lacks. Returns ``(copied, still missing)``."""
        fields = self.lacking(run)
        todo = [
            (self.url(field, run, step), self.key(field, run, step))
            for field, _, steps in fields
            for step in steps
        ]
        if not todo:
            self.complete.add(run)
            if self.manifest_due(run):
                self.write_manifest(run, fields)
            return 0, 0

        done = itertools.count(1)

        def attempt(pair: Tuple[str, str]) -> bool:
            try:
                return self.copy(*pair)
            except Exception as exc:  # noqa: BLE001 - one file must not stop the run
                logger.warning(f"{self.model}: could not copy {pair[0]}: {exc!r}")
                return False
            finally:
                # An ICON-Global run takes hours; the box guard restarts a silent lane.
                number = next(done)
                if number % PROGRESS_EVERY == 0:
                    logger.info(f"{self.model}: {run}: {number:,}/{len(todo):,} files tried")

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            outcomes = list(pool.map(attempt, todo))
        copied = sum(outcomes)
        left = len(todo) - copied
        if not left:
            self.complete.add(run)
        if self.manifest_due(run):
            failed = {key for (_, key), ok in zip(todo, outcomes) if not ok}
            self.write_manifest(
                run,
                [
                    (field, steps, [s for s in lack if self.key(field, run, s) in failed])
                    for field, steps, lack in fields
                ],
            )
        return copied, left

    def run_pass(self) -> Dict[pd.Timestamp, Tuple[int, int]]:
        """Mirror every listed run not already complete, oldest (nearest deletion) first.

        A run that fails is logged and left for the next pass; the others still go ahead.
        """
        listed = self.runs()
        if listed:
            for run in sorted(self.outstanding):
                if run < listed[0]:
                    logger.error(
                        f"{self.model}: {run} LOST: deleted from the server with "
                        f"{self.outstanding.pop(run):,} file(s) never copied"
                    )
        self.complete &= set(listed)
        self.manifest_checked &= set(listed)
        results: Dict[pd.Timestamp, Tuple[int, int]] = {}
        for run in listed:
            if run in self.complete:
                continue
            if run not in self.manifest_checked:
                self.manifest_checked.add(run)
                if self.manifest_says_complete(run):
                    self.complete.add(run)
                    continue
            try:
                results[run] = self.mirror_run(run)
            except Exception as exc:  # noqa: BLE001 - one run must not stop the others
                logger.opt(exception=exc).error(f"{self.model}: {run}: visit failed: {exc!r}")
                continue
            copied, left = results[run]
            if left:
                self.outstanding[run] = left
            else:
                self.outstanding.pop(run, None)
            if copied or left:
                logger.info(f"{self.label}: {run}: {copied} copied, {left} missing")
            age = self.now() - run
            if left and age >= AT_RISK_AGE:
                logger.warning(
                    f"{self.model}: {run} AT RISK: {left:,} file(s) still missing at "
                    f"{age.total_seconds() / 3600:.0f} h old; DWD deletes runs after about a day"
                )
        return results

    def save_fields(self, path: pathlib.Path) -> None:
        """Cache the discovered fields at ``path``."""
        body = {"walked": time.time(), "fields": [dataclasses.asdict(f) for f in self.fields]}
        path.parent.mkdir(parents=True, exist_ok=True)
        part = path.with_name(path.name + ".part")
        part.write_text(json.dumps(body))
        os.replace(part, path)

    def load_fields(self, path: pathlib.Path, max_age: float) -> float | None:
        """Use fields cached at ``path`` no more than ``max_age`` seconds ago.

        Returns:
            When they were walked, or None if there is no usable cache.
        """
        try:
            body = json.loads(path.read_text())
            walked = float(body["walked"])
            fields = [
                Field(f["path"], tuple(f["steps"]), f.get("member", "")) for f in body["fields"]
            ]
        except (OSError, ValueError, KeyError, TypeError):
            return None
        if time.time() - walked > max_age or not fields:
            return None
        self.fields = fields
        logger.info(f"{self.model}: {len(fields)} field(s) from the cache walked at {walked:.0f}")
        return walked


def archive_filesystem_rw(workers: int = 16):
    """The archive bucket with write credentials and no listings cache.

    aiobotocore keeps only 10 connections unless told otherwise, which queued most of 32
    workers' PUTs: on pb, two connections per worker copied 30-40% more files a second.
    """
    options = get_config().fsspec_storage_options()
    options["config_kwargs"] = {
        **options.get("config_kwargs", {}),
        "max_pool_connections": max(10, 2 * workers),
    }
    return fsspec.filesystem("s3", **options, use_listings_cache=False, skip_instance_cache=True)


def main(argv: Sequence[str] | None = None) -> int:
    """Mirror the given models until interrupted, or once with ``--once``.

    Returns:
        0 after ``--once``; 2 once every model has failed
        :data:`FAILED_PASSES_BEFORE_EXIT` passes in a row, for the lane loop to restart.
    """
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("models", nargs="*", default=list(DEFAULT_MODELS))
    parser.add_argument("--workers", type=int, default=16, help="concurrent copies")
    parser.add_argument("--pause", type=int, default=10800, help="seconds between passes")
    parser.add_argument("--refresh-hours", type=float, default=6.0, help="re-walk the trees")
    parser.add_argument("--state-dir", type=pathlib.Path, default=DEFAULT_STATE_DIR)
    parser.add_argument("--log-level", default="INFO", help="DEBUG logs every 404")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)
    logger.remove()
    logger.add(sys.stderr, level=args.log_level.upper())

    fs = archive_filesystem_rw(args.workers)
    mirrors = [ArchiveMirror(model, fs, workers=args.workers) for model in args.models]
    refresh = args.refresh_hours * 3600
    cache = {m.model: args.state_dir / f"{m.model}.fields.json" for m in mirrors}
    walked = {m.model: m.load_fields(cache[m.model], refresh) or 0.0 for m in mirrors}
    failed_passes = 0
    while True:
        began = time.time()
        failures = 0
        for mirror in mirrors:
            try:
                if began - walked[mirror.model] > refresh or not mirror.fields:
                    mirror.discover()
                    walked[mirror.model] = began
                    try:
                        mirror.save_fields(cache[mirror.model])
                    except OSError as exc:
                        logger.warning(f"{mirror.model}: could not cache the fields: {exc!r}")
                results = mirror.run_pass()
            except ListingError as exc:
                failures += 1
                logger.warning(f"{mirror.model}: listing failed, retrying next pass: {exc}")
                continue
            except Exception as exc:  # noqa: BLE001 - one model must not stop the others
                failures += 1
                logger.opt(exception=exc).error(f"{mirror.model}: pass failed: {exc!r}")
                continue
            copied = sum(c for c, _ in results.values())
            left = sum(m for _, m in results.values())
            behind = ""
            if mirror.outstanding:
                oldest = min(mirror.outstanding)
                hours = (mirror.now() - oldest).total_seconds() / 3600
                behind = f"; oldest unfinished run {oldest} ({hours:.0f} h old)"
            logger.info(
                f"{mirror.model}: pass done, {len(results)} run(s) visited, "
                f"{copied} copied, {left} missing{behind}"
            )
        logger.info(f"icon v1 mirror: all models done in {time.time() - began:.0f}s")
        failed_passes = failed_passes + 1 if failures == len(mirrors) else 0
        if failed_passes >= FAILED_PASSES_BEFORE_EXIT:
            logger.error(f"icon v1 mirror: every model failed {failed_passes} passes in a row")
            return 2
        if args.once:
            return 0
        time.sleep(args.pause)


if __name__ == "__main__":
    sys.exit(main())

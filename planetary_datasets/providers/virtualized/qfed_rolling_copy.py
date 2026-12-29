"""Copy the QFED rolling-directory files unchanged into a scratch directory (no bucket writes).

The NCCS ``0.1_deg`` rolling directory keeps only the most recent days. A daily job copies every
file listed for the current and the previous month byte for byte, so a later archive run can
read them from scratch::

    python -m planetary_datasets.providers.virtualized.qfed_rolling_copy RAW_DIR

Idempotent: a file listed in ``manifest.jsonl`` with the right size is skipped. At most
``$QFED_COPY_CONN`` connections (default 4: the archive job holds up to 12 of the 12 to 16
connections NCCS allows), a whole-file retry with jittered backoff (a connection broken
mid-file is fetched again from the start), ``429``/``Retry-After`` honoured. A file that still
fails after its retries is reported and the other files carry on; the run then exits 1. Each
run appends the rolling directory's first retained day (as observed today) to
``observations.jsonl``.
"""

from __future__ import annotations

import datetime as dt
import fcntl
import hashlib
import json
import os
import pathlib
import random
import re
import sys
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import requests
from loguru import logger

ROOT = "https://portal.nccs.nasa.gov/datashare/gmao/qfed/0.1_deg"
NAME = re.compile(r"qfed2\.emis_[a-z0-9]+\.061\.(\d{8})\.nc4")
TRIES = 5
MAX_WAIT = 120.0
USAGE = "usage: python -m planetary_datasets.providers.virtualized.qfed_rolling_copy RAW_DIR"
Get = Callable[..., Any]


def pause(attempt: int, reply: Any = None, sleep: Callable[[float], None] = time.sleep) -> None:
    """Sleep before retry ``attempt``: ``Retry-After`` if sent, else 5 s doubling, with jitter."""
    after = reply.headers.get("Retry-After") if reply is not None else None
    wait = float(after) if after and after.isdigit() else 5.0 * 2 ** (attempt - 1)
    sleep(min(wait, MAX_WAIT) * random.uniform(1.0, 1.5))


def get(
    url: str, sleep: Callable[[float], None] = time.sleep, tries: int = TRIES, **kwargs: Any
) -> requests.Response:
    """GET with up to ``tries`` attempts on connection errors and 429/503."""
    for attempt in range(1, tries + 1):
        try:
            reply = requests.get(url, timeout=300, **kwargs)
            if reply.status_code in (429, 503) and attempt < tries:
                pause(attempt, reply, sleep)
                reply.close()
                continue
            return reply
        except requests.RequestException:
            if attempt == tries:
                raise
            pause(attempt, None, sleep)
    raise AssertionError("unreachable")


def retryable(error: Exception) -> bool:
    """False for a 4xx answer other than 429 (a retry cannot change it)."""
    status = getattr(getattr(error, "response", None), "status_code", None)
    return not (status is not None and 400 <= status < 500 and status != 429)


def read_manifest(path: pathlib.Path) -> dict[str, dict]:
    """Rows of ``manifest.jsonl`` by name; unparsable lines (a torn write) are skipped."""
    known: dict[str, dict] = {}
    bad = 0
    if path.exists():
        for line in path.read_text().splitlines():
            try:
                row = json.loads(line)
                known[row["name"]] = row
            except (ValueError, KeyError, TypeError):
                bad += 1
    if bad:
        logger.warning(f"{path}: skipped {bad} unparsable manifest line(s)")
    return known


def listed_names(today: dt.date, fetch: Get | None = None) -> set[str]:
    """Every file listed for the month of ``today`` and the month before."""
    names: set[str] = set()
    for back in range(2):
        month = today.replace(day=1)
        if back:
            month = (month - dt.timedelta(days=1)).replace(day=1)
        reply = (fetch or get)(f"{ROOT}/Y{month.year}/M{month.month:02d}/")
        if reply.status_code == 404:
            continue
        reply.raise_for_status()
        names |= set(re.findall(r"qfed2\.emis_[a-z0-9]+\.061\.\d{8}\.nc4", reply.text))
    if not names:
        raise SystemExit("rolling directory listing is empty: refusing to treat as no data")
    return names


def fetch_once(
    name: str,
    raw: pathlib.Path,
    known: dict[str, dict],
    lock: threading.Lock,
    fetch: Get | None = None,
) -> None:
    """Copy one file whole (skipped when already in the manifest with the right size)."""
    day = NAME.fullmatch(name)[1]
    url = f"{ROOT}/Y{day[:4]}/M{day[4:6]}/{name}"
    dest = raw / name
    if name in known and dest.exists() and dest.stat().st_size == known[name]["bytes"]:
        return
    fetch = fetch or (lambda url, **kw: get(url, tries=1, **kw))
    part = raw / f"{name}.{os.getpid()}.{threading.get_ident()}.part"
    try:
        with fetch(url, stream=True, headers={"Accept-Encoding": "identity"}) as reply:
            reply.raise_for_status()
            length = reply.headers.get("Content-Length")
            if length is None:
                raise OSError(f"{name}: no Content-Length")
            want = int(length)
            digest, size = hashlib.sha256(), 0
            with open(part, "wb") as handle:
                for block in reply.iter_content(1 << 20):
                    handle.write(block)
                    digest.update(block)
                    size += len(block)
                handle.flush()
                os.fsync(handle.fileno())
        if size != want:
            raise OSError(f"{name}: {size} of {want}")
        part.replace(dest)
    finally:
        part.unlink(missing_ok=True)
    row = {"name": name, "bytes": size, "sha256": digest.hexdigest(), "url": url}
    with lock, open(raw / "manifest.jsonl", "a") as manifest:
        manifest.write(json.dumps(row) + "\n")
        manifest.flush()
        os.fsync(manifest.fileno())


def copy_all(
    names: Iterable[str],
    once: Callable[[str], None],
    connections: int,
    sleep: Callable[[float], None] = time.sleep,
) -> list[str]:
    """Run ``once`` for every name, retrying each whole; the names that still failed."""

    def one(name: str) -> str | None:
        for attempt in range(1, TRIES + 1):
            try:
                once(name)
                return None
            except (requests.RequestException, OSError) as error:
                if attempt == TRIES or not retryable(error):
                    logger.error(f"FAILED {name}: {type(error).__name__}")
                    return name
                pause(attempt, None, sleep)
        return name

    with ThreadPoolExecutor(connections) as pool:
        return [name for name in pool.map(one, sorted(names)) if name]


def main(argv: list[str] | None = None) -> None:
    """Copy the rolling directory into ``argv[0]``; exits 1 if any file failed."""
    args = argv if argv is not None else sys.argv[1:]
    if len(args) != 1:
        raise SystemExit(USAGE)
    try:
        connections = int(os.environ.get("QFED_COPY_CONN", "4"))
    except ValueError:
        connections = 0
    if not 1 <= connections <= 16:
        raise SystemExit("QFED_COPY_CONN must be an integer from 1 to 16")
    raw = pathlib.Path(args[0])
    raw.mkdir(parents=True, exist_ok=True)
    with open(raw / ".lock", "w") as lockfile:
        try:
            fcntl.flock(lockfile, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("another copy run holds the lock; exiting")
            return
        for stale in raw.glob("*.part"):
            stale.unlink(missing_ok=True)
        manifest = raw / "manifest.jsonl"
        if manifest.exists() and manifest.stat().st_size:
            with open(manifest, "rb+") as handle:
                handle.seek(-1, os.SEEK_END)
                if handle.read(1) != b"\n":
                    handle.write(b"\n")
        known = read_manifest(manifest)
        today = dt.date.today()
        names = listed_names(today, get)
        first = min(NAME.fullmatch(n)[1] for n in names)
        with open(raw / "observations.jsonl", "a") as out:
            row = {"observed": today.isoformat(), "first_retained_day": first, "files": len(names)}
            out.write(json.dumps(row) + "\n")
        lock = threading.Lock()
        failed = copy_all(names, lambda n: fetch_once(n, raw, known, lock), connections)
        print("done", len(names), "files listed,", len(failed), "failed")
        if failed:
            raise SystemExit(1)


if __name__ == "__main__":
    main()

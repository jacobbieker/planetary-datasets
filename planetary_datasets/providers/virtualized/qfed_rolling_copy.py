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
Get = Callable[..., Any]


def pause(attempt: int, reply: Any = None, sleep: Callable[[float], None] = time.sleep) -> None:
    """Sleep before retry ``attempt``: ``Retry-After`` if sent, else 5 s doubling, with jitter."""
    after = reply.headers.get("Retry-After") if reply is not None else None
    wait = float(after) if after and after.isdigit() else 5.0 * 2 ** (attempt - 1)
    sleep(wait * random.uniform(1.0, 1.5))


def get(url: str, sleep: Callable[[float], None] = time.sleep, **kwargs: Any) -> requests.Response:
    """GET with retries on connection errors and 429/503."""
    for attempt in range(1, TRIES + 1):
        try:
            reply = requests.get(url, timeout=300, **kwargs)
            if reply.status_code in (429, 503) and attempt < TRIES:
                pause(attempt, reply, sleep)
                continue
            return reply
        except requests.RequestException:
            if attempt == TRIES:
                raise
            pause(attempt, None, sleep)
    raise AssertionError("unreachable")


def listed_names(today: dt.date, fetch: Get = get) -> set[str]:
    """Every file listed for the month of ``today`` and the month before."""
    names: set[str] = set()
    for back in range(2):
        month = (today.replace(day=1) - dt.timedelta(days=31 * back)).replace(day=1)
        reply = fetch(f"{ROOT}/Y{month.year}/M{month.month:02d}/")
        if reply.status_code == 404:
            continue
        reply.raise_for_status()
        names |= set(re.findall(r"qfed2\.emis_[a-z0-9]+\.061\.\d{8}\.nc4", reply.text))
    if not names:
        raise SystemExit("rolling directory listing is empty: refusing to treat as no data")
    return names


def fetch_once(
    name: str, raw: pathlib.Path, known: dict[str, dict], lock: threading.Lock, fetch: Get = get
) -> None:
    """Copy one file whole (skipped when already in the manifest with the right size)."""
    day = NAME.fullmatch(name)[1]
    url = f"{ROOT}/Y{day[:4]}/M{day[4:6]}/{name}"
    dest = raw / name
    if name in known and dest.exists() and dest.stat().st_size == known[name]["bytes"]:
        return
    part = dest.with_suffix(".part")
    with fetch(url, stream=True) as reply:
        reply.raise_for_status()
        want = int(reply.headers["Content-Length"])
        digest, size = hashlib.sha256(), 0
        with open(part, "wb") as handle:
            for block in reply.iter_content(1 << 20):
                handle.write(block)
                digest.update(block)
                size += len(block)
    if size != want:
        raise OSError(f"{name}: {size} of {want}")
    part.replace(dest)
    with lock, open(raw / "manifest.jsonl", "a") as manifest:
        row = {"name": name, "bytes": size, "sha256": digest.hexdigest(), "url": url}
        manifest.write(json.dumps(row) + "\n")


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
                if attempt == TRIES:
                    logger.error(f"FAILED {name}: {type(error).__name__}")
                    return name
                pause(attempt, None, sleep)
        return name

    with ThreadPoolExecutor(connections) as pool:
        return [name for name in pool.map(one, sorted(names)) if name]


def main(argv: list[str] | None = None) -> None:
    """Copy the rolling directory into ``argv[0]``."""
    raw = pathlib.Path((argv if argv is not None else sys.argv[1:])[0])
    raw.mkdir(parents=True, exist_ok=True)
    manifest = raw / "manifest.jsonl"
    known = {}
    if manifest.exists():
        known = {r["name"]: r for r in map(json.loads, manifest.read_text().splitlines())}
    today = dt.date.today()
    names = listed_names(today)
    first = min(NAME.fullmatch(n)[1] for n in names)
    with open(raw / "observations.jsonl", "a") as out:
        row = {"observed": today.isoformat(), "first_retained_day": first, "files": len(names)}
        out.write(json.dumps(row) + "\n")
    lock = threading.Lock()
    connections = int(os.environ.get("QFED_COPY_CONN", "4"))
    failed = copy_all(names, lambda n: fetch_once(n, raw, known, lock), connections)
    print("done", len(names), "files listed,", len(failed), "failed")
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

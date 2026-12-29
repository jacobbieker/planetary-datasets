"""Record which referenced GEOS-CF files NCCS has deleted, in the reference stores' root attrs.

    python scripts/mark_geos_unavailable.py [--apply] PREFIX ...    # bkr/geos/<store>.icechunk

Each store's virtual chunk references stay (nothing is deleted or rewritten). Per run day the
script compares the referenced file names with the portal's trusted listings (a month page
that lacks the day, or a day page that lacks the file; a 404, an empty page or an error is
"unknown" and stops the store). The result goes into the root attribute
``unavailable_from_source`` and a ``revisions`` entry, in one commit. Without ``--apply``
it only prints the plan.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
import urllib.parse
from collections import defaultdict

from planetary_datasets.common.store import record_revision
from planetary_datasets.providers.geos_cf_copy import listing
from planetary_datasets.providers.virtualized.geos_cf import CONTAINER, PORTAL, Portal
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

ATTR = "unavailable_from_source"
#: The attribute may not be bigger than this many bytes of JSON.
MAX_ATTR_BYTES = 1_000_000
_DAY = re.compile(r"/(v2/fcst/Y(\d{4})/M(\d{2})/D(\d{2}))/")


def group_by_run(urls) -> dict[str, list[str]]:
    """Distinct referenced file names by run day directory (``v2/fcst/Y2026/M10/D22``).

    A store lists a file once for every chunk that points into it, so URLs repeat.
    """
    runs: dict[str, set[str]] = defaultdict(set)
    for url in urls:
        match = _DAY.search(url)
        if match:
            runs[match.group(1)].add(urllib.parse.unquote(url.rsplit("/", 1)[1]))
    return {directory: sorted(names) for directory, names in runs.items()}


def _has_files(names) -> bool:
    """Whether a day page lists any ``.nc4`` file: a page that does not is not a listing."""
    return any(n.endswith(".nc4") for n in names)


def survey(runs: dict[str, list[str]], portal: Portal, **kwargs) -> tuple[dict, list[str]]:
    """Per run directory, how many referenced files the portal no longer has.

    A day is decided only by evidence of the day itself:

    * its page is a real 404 (``"missing"``) and its month page is either ``ok`` without the
      day or itself a real 404: every referenced file is dead;
    * its page is ``ok`` and lists at least one ``.nc4`` file: files not on it are dead;
    * anything else (an empty page, an error, a day that is on the month page but 404, an
      ``ok`` page with no ``.nc4``) is unknown.

    Returns:
        ``{directory: {"referenced": n, "dead": m}}`` for the days decided, and the
        directories left unknown.
    """
    months: dict[str, tuple[str, list[str]]] = {}
    ledger: dict[str, dict] = {}
    unknown: list[str] = []
    for directory, names in sorted(runs.items()):
        month_dir, day = directory.rsplit("/", 1)
        status, present = listing(portal, directory, **kwargs)
        if status == "ok" and _has_files(present):
            have = {urllib.parse.unquote(n) for n in present}
            dead = sum(n not in have for n in names)
        elif status == "missing":
            if month_dir not in months:
                months[month_dir] = listing(portal, month_dir, **kwargs)
            month_status, month_names = months[month_dir]
            gone = month_status == "missing" or (
                month_status == "ok" and f"{day}/" not in month_names
            )
            if not gone:
                unknown.append(directory)
                continue
            dead = len(names)
        else:
            unknown.append(directory)
            continue
        ledger[directory] = {"referenced": len(names), "dead": dead}
    return ledger, unknown


def attribute(ledger: dict, scan_date: dt.date) -> dict:
    """The root attribute value for a survey.

    Raises:
        ValueError: when it would still be over :data:`MAX_ATTR_BYTES` without the per-run
            ledger.
    """
    dead_runs = {k: v for k, v in ledger.items() if v["dead"]}
    days = sorted(re.search(r"Y(\d{4})/M(\d{2})/D(\d{2})", k).groups() for k in dead_runs)
    iso = ["-".join(d) for d in days]
    value = {
        "source_listing": f"{PORTAL}/",
        "scan_date": scan_date.isoformat(),
        "method": "referenced file names compared with trusted NCCS directory listings",
        "files_referenced": sum(v["referenced"] for v in ledger.values()),
        "files_dead": sum(v["dead"] for v in ledger.values()),
        "dead_run_first": iso[0] if iso else None,
        "dead_run_last": iso[-1] if iso else None,
        "runs": {k.split("/", 1)[1]: v for k, v in sorted(dead_runs.items()) if v},
        "note": "References are kept; the bytes are gone from NCCS. Copies of the bridging "
        "leads from 2026-12-12 on are in bkr/geos/geos_cf_v2_fcst_copy.icechunk.",
    }
    if len(json.dumps(value)) > MAX_ATTR_BYTES:
        value["runs"] = {}
        value["runs_omitted"] = "per-run ledger over the size cap; counts and range kept"
    if len(json.dumps(value)) > MAX_ATTR_BYTES:
        raise ValueError("the attribute is over the size cap even without the per-run ledger")
    return value


def same(stored: dict | None, value: dict) -> bool:
    """Whether the stored attribute equals ``value`` apart from its scan date."""
    if not stored:
        return False
    return {k: v for k, v in dict(stored).items() if k != "scan_date"} == {
        k: v for k, v in value.items() if k != "scan_date"
    }


def process_store(repo, urls, portal: Portal, apply: bool, today: dt.date) -> tuple[int, str]:
    """Survey one store's references; write the attribute when ``apply`` and it changed.

    Returns:
        An exit status (1 when any run directory stays unknown) and a one-line message.
    """
    import zarr

    ledger, unknown = survey(group_by_run(urls), portal)
    value = attribute(ledger, today)
    head = (
        f"referenced {value['files_referenced']} dead {value['files_dead']} "
        f"runs {value['dead_run_first']}..{value['dead_run_last']} unknown {len(unknown)}"
    )
    if unknown:
        return 1, f"{head}; skipped: {len(unknown)} run directories without a trusted listing"
    stored = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs.get(ATTR)
    if same(stored, value):
        return 0, f"{head}; unchanged"
    if not apply:
        return 0, f"{head}; would write"
    change = (
        f"mark {value['files_dead']} of {value['files_referenced']} referenced files "
        f"unavailable from source ({value['dead_run_first']}..{value['dead_run_last']})"
    )
    return 0, f"{head}; committed {record_revision(repo, change, {ATTR: value})}"


def main(argv=None) -> int:
    """Survey each store, and write the attribute with ``--apply``."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("prefixes", nargs="+")
    args = parser.parse_args(argv)
    portal = Portal(PORTAL)
    today = dt.datetime.now(dt.timezone.utc).date()
    status = 0
    for prefix in args.prefixes:
        try:
            repo = open_virtual_repo(prefix, virtual_buckets=[CONTAINER], create=False)
            session = repo.readonly_session("main")
            urls = [u for u in session.all_virtual_chunk_locations() if u.startswith("http")]
        except Exception as exc:  # noqa: BLE001 - a wrong prefix skips, the run goes on
            print(f"{prefix}: skipped: {exc!r}"[:300])
            status = 1
            continue
        code, message = process_store(repo, urls, portal, args.apply, today)
        print(f"{prefix}: snapshot {session.snapshot_id} {message}")
        status = max(status, code)
    return status


if __name__ == "__main__":
    sys.exit(main())

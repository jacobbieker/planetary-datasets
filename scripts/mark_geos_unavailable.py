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
import re
import sys
import urllib.parse
from collections import defaultdict

from planetary_datasets.common.store import record_revision
from planetary_datasets.providers.geos_cf_copy import listing
from planetary_datasets.providers.virtualized.geos_cf import CONTAINER, PORTAL, Portal
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

ATTR = "unavailable_from_source"
_DAY = re.compile(r"/(v2/fcst/Y(\d{4})/M(\d{2})/D(\d{2}))/")


def group_by_run(urls) -> dict[str, list[str]]:
    """Referenced file names by run day directory (``v2/fcst/Y2026/M10/D22``)."""
    runs: dict[str, list[str]] = defaultdict(list)
    for url in urls:
        match = _DAY.search(url)
        if match:
            runs[match.group(1)].append(urllib.parse.unquote(url.rsplit("/", 1)[1]))
    return runs


def survey(runs: dict[str, list[str]], portal: Portal, **kwargs) -> tuple[dict, list[str]]:
    """Per run directory, how many referenced files the portal no longer has.

    Returns:
        ``{directory: {"referenced": n, "dead": m}}`` for runs a trusted page decides, and
        the directories that stay unknown.
    """
    months: dict[str, tuple[str, list[str]]] = {}
    ledger: dict[str, dict] = {}
    unknown: list[str] = []
    for directory, names in sorted(runs.items()):
        month_dir, day = directory.rsplit("/", 1)
        if month_dir not in months:
            months[month_dir] = listing(portal, month_dir, **kwargs)
        month_status, month_names = months[month_dir]
        if month_status == "ok" and f"{day}/" not in month_names:
            dead = len(names)
        else:
            status, present = listing(portal, directory, **kwargs)
            if status != "ok":
                unknown.append(directory)
                continue
            have = {urllib.parse.unquote(n) for n in present}
            dead = sum(n not in have for n in names)
        ledger[directory] = {"referenced": len(names), "dead": dead}
    return ledger, unknown


def attribute(ledger: dict, scan_date: dt.date) -> dict:
    """The root attribute value for a survey."""
    dead_runs = {k: v for k, v in ledger.items() if v["dead"]}
    days = sorted(re.search(r"Y(\d{4})/M(\d{2})/D(\d{2})", k).groups() for k in dead_runs)
    iso = ["-".join(d) for d in days]
    return {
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


def main(argv=None) -> int:
    """Survey each store, and write the attribute with ``--apply``."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("prefixes", nargs="+")
    args = parser.parse_args(argv)
    portal = Portal(PORTAL)
    status = 0
    for prefix in args.prefixes:
        repo = open_virtual_repo(prefix, virtual_buckets=[CONTAINER], create=False)
        session = repo.readonly_session("main")
        urls = [u for u in session.all_virtual_chunk_locations() if u.startswith("http")]
        ledger, unknown = survey(group_by_run(urls), portal)
        value = attribute(ledger, dt.datetime.now(dt.timezone.utc).date())
        print(
            f"{prefix}: snapshot {session.snapshot_id} referenced {value['files_referenced']} "
            f"dead {value['files_dead']} runs {value['dead_run_first']}..{value['dead_run_last']} "
            f"unknown {len(unknown)}"
        )
        if unknown:
            print(f"  skipped: {len(unknown)} run directories without a trusted listing")
            status = 1
            continue
        if args.apply:
            change = (
                f"mark {value['files_dead']} of {value['files_referenced']} referenced files "
                f"unavailable from source ({value['dead_run_first']}..{value['dead_run_last']})"
            )
            print("  committed", record_revision(repo, change, {ATTR: value}))
    return status


if __name__ == "__main__":
    sys.exit(main())

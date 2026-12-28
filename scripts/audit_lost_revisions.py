"""Read-only audit: stores whose head root attributes lack a ``revisions`` note that an earlier
snapshot had.

An append used to rewrite the root attributes from the dataset and drop every attribute the
dataset did not carry (including ``revisions``). This lists the stores where that happened. It
never creates or writes anything: stores are opened only if they already exist. It is for
remote stores only: with a local store directory configured, ``icechunk_storage`` would create
the directory, so the script refuses to run.

Usage:
    python scripts/audit_lost_revisions.py [PREFIX ...] [--max-snapshots N]

Without prefixes, every ``*.icechunk`` prefix written in the package source is tried.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re

import icechunk
import zarr

from planetary_datasets.config import get_config


def source_prefixes() -> list[str]:
    """Store prefixes spelled out as string literals in the package and the DAG assets."""
    root = pathlib.Path(__file__).resolve().parent.parent
    found: set[str] = set()
    for folder in ("planetary_datasets", "dags"):
        for path in (root / folder).rglob("*.py"):
            text = path.read_text(errors="ignore")
            found.update(
                re.findall(r"[\"']((?:bkr|[a-z0-9_]+)/[A-Za-z0-9_/.\-]+\.icechunk)[\"']", text)
            )
    return sorted(found)


def revisions(repo, snapshot_id: str | None) -> list:
    """The ``revisions`` list of a snapshot's root attributes (empty if there is none)."""
    session = (
        repo.readonly_session(snapshot_id=snapshot_id)
        if snapshot_id
        else repo.readonly_session("main")
    )
    try:
        raw = zarr.open_group(session.store, mode="r").attrs.get("revisions", [])
    except zarr.errors.GroupNotFoundError:
        return []
    return json.loads(raw) if isinstance(raw, str) else list(raw)


def audit(prefix: str, max_snapshots: int) -> dict | None:
    """One store's result, or None when the store does not exist."""
    storage = get_config().icechunk_storage(prefix)
    if not icechunk.Repository.exists(storage):
        return None
    repo = icechunk.Repository.open(storage)
    head = revisions(repo, None)
    history = list(repo.ancestry(branch="main"))
    step = max(1, len(history) // max_snapshots)
    for position in range(0, len(history), step):
        older = revisions(repo, history[position].id)
        if len(older) > len(head):
            return {
                "prefix": prefix,
                "head_notes": len(head),
                "lost_notes": len(older) - len(head),
                "last_seen_in_snapshot": history[position].id,
                "commits_back": position,
                "last_lost_note": older[-1].get("change")
                if older and isinstance(older[-1], dict)
                else older[-1],
            }
    return {"prefix": prefix, "head_notes": len(head), "lost_notes": 0}


def main() -> None:
    """Print one line per existing store and a list of the stores that lost notes."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("prefixes", nargs="*")
    parser.add_argument("--max-snapshots", type=int, default=40)
    args = parser.parse_args()
    if get_config().use_local_store:
        raise SystemExit("remote stores only: a local store would be created by icechunk_storage")
    lost = []
    for prefix in args.prefixes or source_prefixes():
        try:
            result = audit(prefix, args.max_snapshots)
        except Exception as exc:  # noqa: BLE001 - an unreadable store is reported, not fatal
            print(f"{prefix}: unreadable ({type(exc).__name__})", flush=True)
            continue
        if result is None:
            continue
        print(json.dumps(result), flush=True)
        if result["lost_notes"]:
            lost.append(result)
    print(f"LOST in {len(lost)} store(s):")
    for result in lost:
        print(
            f"  {result['prefix']}: {result['lost_notes']} note(s), "
            f"last seen {result['commits_back']} commits back"
        )


if __name__ == "__main__":
    main()

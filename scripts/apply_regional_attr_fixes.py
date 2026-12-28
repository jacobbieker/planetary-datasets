"""Apply the licence, naming and unit fixes of ``common/regional_attrs.py`` to stores.

    python scripts/apply_regional_attr_fixes.py [--apply] PREFIX [PREFIX ...]

PREFIX is a store such as ``dmi/amps_d1`` (no ``bkr/``, no ``.icechunk``). Without ``--apply``
the plan is printed and nothing is written. With it, each store gets new commits and a
readback: the new attributes and names are present and the old names are gone.
"""

from __future__ import annotations

import argparse
import sys

import zarr

from planetary_datasets.common.regional_attrs import apply_fixes, plan_fixes
from planetary_datasets.config import get_config


def readback(repo, plan: dict) -> list[str]:
    """Everything the plan promised that the tip does not show."""
    root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    problems = []
    for old, new in plan["renames"].items():
        if old in root or new not in root:
            problems.append(f"rename {old} -> {new} not in place")
    for name, attrs in plan["array_attrs"].items():
        problems += [f"{name}.{k}" for k, v in attrs.items() if root[name].attrs.get(k) != v]
    problems += [k for k, v in plan["license"].items() if root.attrs.get(k) != v]
    if (
        plan["license"] or plan["renames"] or plan["array_attrs"]
    ) and "revisions" not in root.attrs:
        problems.append("revisions missing")
    return problems


def main() -> int:
    """Plan or apply the fixes to each store given."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("prefixes", nargs="+")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    failed = 0
    for prefix in args.prefixes:
        repo = get_config().icechunk_repo(prefix)
        if not args.apply:
            print(f"{prefix}: plan {plan_fixes(repo, prefix)}", flush=True)
            continue
        plan = apply_fixes(repo, prefix)
        if plan is None:
            print(f"{prefix}: nothing to do", flush=True)
            continue
        problems = readback(repo, plan)
        print(f"{prefix}: tip {plan['snapshot']} readback {problems or 'OK'}", flush=True)
        failed += bool(problems)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

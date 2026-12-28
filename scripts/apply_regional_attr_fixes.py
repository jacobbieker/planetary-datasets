"""Apply the licence, naming and unit fixes of ``common/regional_attrs.py`` to stores.

    python scripts/apply_regional_attr_fixes.py [--apply] PREFIX [PREFIX ...]

PREFIX is a store such as ``dmi/amps_d1`` (no ``bkr/``, no ``.icechunk``). Without ``--apply``
the plan is printed and nothing is written. With it, each store gets one new commit and a
readback against the snapshot it followed: planned attributes present, no node or chunk changed,
shape, dtype, chunks and sampled values unchanged.
"""

from __future__ import annotations

import argparse
import sys

from planetary_datasets.common.regional_attrs import apply_fixes, plan_fixes, verify_fix
from planetary_datasets.config import get_config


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
        problems = verify_fix(repo, plan)
        print(f"{prefix}: tip {plan['snapshot']} readback {problems or 'OK'}", flush=True)
        failed += bool(problems)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

"""RADOLAN forward service loop: copy the rotating DWD composites before they expire.

Every pass copies each rotating product (RW, RY, SF, YW) that is not stored yet, reads back
one stored composite per product against a fresh download, and appends one JSON line to
``stats.jsonl`` (and ``readback.jsonl`` for the readbacks). The server keeps about two days
and a pass runs hourly, so a failed pass has many retries before data is lost; a failed pass
is retried after 15 minutes.

Usage: ``python scripts/radolan_forward_loop.py <logs dir> [<byte mirror dir>]`` (AWS profile
with write access to the bkr bucket in ``AWS_PROFILE``). With a mirror directory the first
pass reads the mirror, which catches up whatever it holds.
"""

import json
import pathlib
import random
import sys
import time
import traceback

import pandas as pd
from loguru import logger

from planetary_datasets.providers.radolan import decode, store

PASS_EVERY = 3600
RETRY_AFTER = 900


def readback(spec: store.Spec, repo) -> dict:
    """One random stored composite of the newest group, compared word by word with the server."""
    out = {"spec": spec.name, "checked": 0, "mismatches": [], "error": None}
    try:
        names = store.rotating_names(spec.rotating)
        have = store.stored_files(repo)
        names = [n for n in names if n in have]
        if not names:
            return out
        name = random.choice(names)
        frame = decode.parse(store.http_get(f"{store.ROTATING}/{spec.rotating}/{name}"), name)
        for group in store._groups(repo):
            for g in (group, f"late/{group}"):
                if name in {str(n) for n in store.stored(repo, g, "source_file")}:
                    out["mismatches"] += store.check_frames(repo, g, [frame])
                    out["checked"] = 1
    except Exception as exc:  # noqa: BLE001 - reported in the log line
        out["error"] = f"{type(exc).__name__}: {exc}"[:300]
    return out


def one_pass(logs: pathlib.Path, mirror: str | None) -> bool:
    """Forward every rotating product once; True when everything went through."""
    ok = True
    for spec in [s for s in store.SPECS.values() if s.rotating]:
        started = time.time()
        try:
            repo = store.open_repo(spec)
            out = store.forward(spec, mirror, repo)
            check = readback(spec, repo) if mirror is None else None
        except store.WriteError:
            raise  # a failed verification or skipped write stops the service
        except Exception as exc:  # noqa: BLE001 - one product must not stop the others
            out, check = {"error": f"{type(exc).__name__}: {exc}"[:300]}, None
            logger.error(f"{spec.name}: {out['error']}\n{traceback.format_exc()[-2000:]}")
        line = {
            "at": pd.Timestamp.now(tz="UTC").isoformat(timespec="seconds"),
            "spec": spec.name,
            "wall_s": round(time.time() - started),
            **out,
        }
        # Files that fail to read are retried a capped number of passes (store.MAX_READ_FAILURES)
        # and then reported as gave_up; they do not keep the loop in retry or mirror mode.
        ok &= not (line.get("error") or line.get("mismatches"))
        with open(logs / "stats.jsonl", "a") as f:
            f.write(json.dumps(line, default=str) + "\n")
        if check is not None:
            with open(logs / "readback.jsonl", "a") as f:
                f.write(json.dumps({"at": line["at"], **check}) + "\n")
            ok &= not (check["mismatches"] or check["error"])
        logger.info(f"{spec.name}: {line}")
    return ok


def main() -> None:
    """Run passes forever."""
    logs = pathlib.Path(sys.argv[1])
    logs.mkdir(parents=True, exist_ok=True)
    mirror = sys.argv[2] if len(sys.argv) > 2 else None
    logger.add(logs / "forward.log", rotation="100 MB", retention=20)
    while True:
        try:
            ok = one_pass(logs, mirror)
        except store.WriteError:
            raise
        except Exception as exc:  # noqa: BLE001 - a network error must not end the service
            logger.error(f"pass: {type(exc).__name__}: {exc}\n{traceback.format_exc()[-2000:]}")
            ok = False
        if ok:
            mirror = None
        time.sleep(PASS_EVERY if ok else RETRY_AFTER)


if __name__ == "__main__":
    main()

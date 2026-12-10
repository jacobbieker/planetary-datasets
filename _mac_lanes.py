"""Run a set of backfill lanes on a Mac, restarting each one when it exits.

    pixi run python _mac_lanes.py run [--lanes a,b,...]   # foreground, Ctrl-C stops all
    pixi run python _mac_lanes.py install                 # start at login, keep running
    pixi run python _mac_lanes.py uninstall
    pixi run python _mac_lanes.py status
    pixi run python _mac_lanes.py list

These are the lanes moved off the Linux bulk box on 2026-12-09 to fit it on a 128 GB
instance: slow, server-bound backfills that use little memory and lose nothing if the Mac
is off for a day, because every lane skips partitions already in its store.

- Box lanes run ``_backfill_lanes.py``, which loops by itself and exits only on an outage
  (exit 2) or a source not yet published (exit 3).
- Observation lanes run ``_run_obs.py`` once over their range and exit 0; they are run
  again later to pick up new partitions.
- The three Met Office lanes peak at 10-33 GB each, too much at once on 64 GB, so they take
  turns: each runs one ``--once`` pass, then the next.

Each store has exactly one writer: a lane listed here must be stopped on every other host
before it starts here. Only one copy of this runner can run at a time (a lock in the log
directory). Credentials come from ``.env`` at the repository root, as for any other run.
Logs go to ``~/mac-lanes-logs/<lane>.log``.
"""

from __future__ import annotations

import argparse
import datetime as dt
import fcntl
import os
import pathlib
import plistlib
import shutil
import signal
import subprocess
import sys
import threading
from dataclasses import dataclass, field
from typing import Dict, List, Optional

REPO = pathlib.Path(__file__).resolve().parent
LOG_DIR = pathlib.Path.home() / "mac-lanes-logs"
LAUNCHD_LABEL = "com.planetary-datasets.mac-lanes"
PLIST = pathlib.Path.home() / "Library" / "LaunchAgents" / f"{LAUNCHD_LABEL}.plist"

#: Exit codes of ``_backfill_lanes.py``.
EXIT_FAILURE_STREAK = 2
EXIT_UNAVAILABLE = 3

#: Seconds to wait before running a lane again, by how it ended.
AFTER_PASS = 6 * 3600
AFTER_FAILURE_STREAK = 3600
AFTER_UNAVAILABLE = 24 * 3600
AFTER_CRASH = 600


@dataclass(frozen=True)
class Lane:
    """One store's writer.

    Attributes:
        args: Command line after the Python interpreter, run from the repository root.
        group: Lanes sharing a group run one at a time, one pass each in turn.
        env: Extra environment variables.
    """

    args: List[str]
    group: Optional[str] = None
    env: Dict[str, str] = field(default_factory=dict)


def box(name: str, threads: int, pause: Optional[int] = None, group: Optional[str] = None) -> Lane:
    """A ``_backfill_lanes.py`` lane."""
    args = ["_backfill_lanes.py", name, "--threads", str(threads)]
    if pause is not None:
        args += ["--pause", str(pause)]
    return Lane(args, group=group)


def obs(module: str, cls: str, start: str, freq: str, settle_hours: float) -> Lane:
    """A ``_run_obs.py`` lane over START to the present less SETTLE_HOURS."""
    return Lane(["_run_obs.py", module, cls, start, freq, str(settle_hours)])


LANES: Dict[str, Lane] = {
    # Met Office archive backfills. The two global lanes peak at 22.5 and 19 GB (pbox,
    # December 2026), so they take turns; the UK lane peaks at 5 GB and follows the live
    # edge hourly, so it runs on its own rather than wait out a global pass.
    "metoffice_global_deterministic_10km_6hourly_24hr": box(
        "metoffice_global_deterministic_10km_6hourly_24hr", 8, group="metoffice_global"
    ),
    "metoffice_global_deterministic_10km": box(
        "metoffice_global_deterministic_10km", 8, group="metoffice_global"
    ),
    "metoffice_uk_deterministic_2km": box("metoffice_uk_deterministic_2km", 8),
    # NCAR GDEX readers. GDEX resets a host's connections when too many lanes read it at
    # once, so these run gently: few threads, a long pause once caught up. ncep_upper_air
    # is not here: it decodes PREPBUFR with MET's pb2nc (Docker, x86 image), so it runs
    # on pbox.
    "amps_d2": box("amps_d2", 4, pause=21600),
    "ifs_analysis": box("ifs_analysis", 8),
    # Observation archives bound by their servers (KNMI allows 1000 downloads an hour).
    "knmi_10min": obs("knmi", "KNMI10MinProvider", "2012-01-01", "1D", 2),
    "coops": obs("coops", "COOPSProvider", "1853-07-01", "MS", 0),
    "mplnet": obs("mplnet", "MplnetProvider", "2001-01-01", "D", 96),
    "pandonia": obs("pandonia", "PandoniaProvider", "2015-07-15", "1D", 72),
}


def wait_after(returncode: int, once: bool) -> int:
    """Seconds to wait before running a lane again after it exited with ``returncode``.

    Args:
        returncode: The lane's exit status; negative for a signal.
        once: The lane ran a single pass (an observation lane, or a group member).
    """
    if returncode == 0:
        return AFTER_PASS if once else AFTER_CRASH
    if returncode == EXIT_FAILURE_STREAK:
        return AFTER_FAILURE_STREAK
    if returncode == EXIT_UNAVAILABLE:
        return AFTER_UNAVAILABLE
    return AFTER_CRASH


def command(lane: Lane, once: bool = False) -> List[str]:
    """The full command line of ``lane``."""
    args = list(lane.args)
    if once and args[0] == "_backfill_lanes.py":
        args.append("--once")
    return [sys.executable, "-u", *args]


def _stamp() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Runner:
    """Runs lanes on threads, each in its own process group, until stopped."""

    def __init__(self, names: List[str]) -> None:
        self.names = names
        self.stop = threading.Event()
        self.procs: Dict[str, subprocess.Popen] = {}
        self.lock = threading.Lock()

    def run_once(self, name: str, once: bool) -> Optional[int]:
        """Run ``name`` to its exit; None if the runner was stopped first."""
        lane = LANES[name]
        log = LOG_DIR / f"{name}.log"
        env = {**os.environ, "PYTHONPATH": str(REPO), **lane.env}
        with log.open("a") as out:
            out.write(f"=== {_stamp()} {name} start: {' '.join(lane.args)}\n")
            out.flush()
            with self.lock:
                if self.stop.is_set():
                    return None
                proc = subprocess.Popen(
                    command(lane, once),
                    cwd=REPO,
                    env=env,
                    stdout=out,
                    stderr=subprocess.STDOUT,
                    stdin=subprocess.DEVNULL,
                    start_new_session=True,
                )
                self.procs[name] = proc
            code = proc.wait()
            with self.lock:
                self.procs.pop(name, None)
            out.write(f"=== {_stamp()} {name} exit {code}\n")
        return None if self.stop.is_set() else code

    def solo(self, name: str) -> None:
        """Keep one lane running."""
        once = LANES[name].args[0] != "_backfill_lanes.py"
        while not self.stop.is_set():
            code = self.run_once(name, once)
            if code is None:
                return
            self.stop.wait(wait_after(code, once))

    def turns(self, members: List[str]) -> None:
        """Run a group's lanes one pass at a time, in turn."""
        while not self.stop.is_set():
            waits = []
            for name in members:
                code = self.run_once(name, once=True)
                if code is None:
                    return
                waits.append(wait_after(code, once=True))
            # A full round with nothing left to do: rest before the next.
            self.stop.wait(min(waits))

    def terminate(self, *_: object) -> None:
        """Stop every lane: SIGTERM to each process group, SIGKILL after a minute."""
        self.stop.set()
        with self.lock:
            procs = list(self.procs.values())
        for proc in procs:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        for proc in procs:
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass

    def run(self) -> None:
        """Start every lane and block until SIGINT or SIGTERM."""
        groups: Dict[str, List[str]] = {}
        threads = []
        for name in self.names:
            group = LANES[name].group
            if group:
                groups.setdefault(group, []).append(name)
            else:
                threads.append(threading.Thread(target=self.solo, args=(name,), name=name))
        for group, members in groups.items():
            threads.append(threading.Thread(target=self.turns, args=(members,), name=group))
        signal.signal(signal.SIGINT, self.terminate)
        signal.signal(signal.SIGTERM, self.terminate)
        for thread in threads:
            thread.daemon = True
            thread.start()
        print(f"{_stamp()} running {len(self.names)} lane(s); logs in {LOG_DIR}", flush=True)
        while any(t.is_alive() for t in threads):
            for thread in threads:
                thread.join(timeout=1)


def keep_awake() -> Optional[subprocess.Popen]:
    """Hold off idle sleep for as long as this process lives (macOS ``caffeinate``)."""
    caffeinate = shutil.which("caffeinate")
    if caffeinate is None:
        return None
    return subprocess.Popen([caffeinate, "-i", "-w", str(os.getpid())])


def cmd_run(args: argparse.Namespace) -> int:
    names = args.lanes.split(",") if args.lanes else list(LANES)
    unknown = [n for n in names if n not in LANES]
    if unknown:
        print(f"unknown lane(s): {', '.join(unknown)}; see `list`", file=sys.stderr)
        return 2
    if not (REPO / ".env").exists():
        print(f"warning: no {REPO / '.env'}; credentials must come from the environment")
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    lock = (LOG_DIR / ".runner.lock").open("w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("another _mac_lanes.py runner is already running", file=sys.stderr)
        return 1
    keep_awake()
    Runner(names).run()
    return 0


def cmd_install(args: argparse.Namespace) -> int:
    pixi = shutil.which("pixi") or str(pathlib.Path.home() / ".pixi" / "bin" / "pixi")
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    program = [pixi, "run", "--manifest-path", str(REPO / "pixi.toml"), "python", "-u"]
    program += [str(REPO / "_mac_lanes.py"), "run"]
    if args.lanes:
        program += ["--lanes", args.lanes]
    plist = {
        "Label": LAUNCHD_LABEL,
        "ProgramArguments": program,
        "WorkingDirectory": str(REPO),
        "RunAtLoad": True,
        "KeepAlive": True,
        "ThrottleInterval": 300,
        "ProcessType": "Background",
        "StandardOutPath": str(LOG_DIR / "runner.log"),
        "StandardErrorPath": str(LOG_DIR / "runner.log"),
        "EnvironmentVariables": {"PATH": "/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin"},
    }
    PLIST.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["launchctl", "unload", str(PLIST)], capture_output=True)
    with PLIST.open("wb") as f:
        plistlib.dump(plist, f)
    subprocess.run(["launchctl", "load", "-w", str(PLIST)], check=True)
    print(f"installed {PLIST}; the lanes start now and at every login (logs in {LOG_DIR})")
    return 0


def cmd_uninstall(args: argparse.Namespace) -> int:
    if PLIST.exists():
        subprocess.run(["launchctl", "unload", "-w", str(PLIST)], check=False)
        PLIST.unlink()
        print(f"removed {PLIST}; its lanes were stopped")
    else:
        print("not installed")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    for name in LANES:
        log = LOG_DIR / f"{name}.log"
        if not log.exists():
            print(f"{name:52s} not started")
            continue
        with log.open("rb") as f:
            f.seek(max(0, log.stat().st_size - 4096))
            lines = [ln for ln in f.read().decode(errors="replace").splitlines() if ln.strip()]
        print(f"{name:52s} {(lines[-1] if lines else '')[:120]}")
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    for name, lane in LANES.items():
        print(f"{name:52s} {' '.join(lane.args)}" + (f"  [{lane.group}]" if lane.group else ""))
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    """Parse the command line and run the chosen command."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name, func in [
        ("run", cmd_run),
        ("install", cmd_install),
        ("uninstall", cmd_uninstall),
        ("status", cmd_status),
        ("list", cmd_list),
    ]:
        p = sub.add_parser(name)
        p.set_defaults(func=func)
        if name in ("run", "install"):
            p.add_argument("--lanes", help="comma-separated subset (default: all)")
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())

"""``scripts/icon_v1_backfill.plan``: which runs to write, and in what order."""

# ruff: noqa: D101, D102, D103, D107 - test names say what they check, as elsewhere in tests/

from __future__ import annotations

import importlib.util
import pathlib

import pandas as pd

from planetary_datasets.providers.icon_v1 import RunCompleteness

SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "scripts" / "icon_v1_backfill.py"


def load_script():
    spec = importlib.util.spec_from_file_location("icon_v1_backfill", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Provider:
    model = "icon"

    def __init__(self, stored):
        self.stored = {pd.Timestamp(t) for t in stored}

    def missing_timesteps(self, runs):
        return [r for r in runs if r not in self.stored]


def runs(*times):
    return [pd.Timestamp(t) for t in times]


def test_runs_only_dwd_still_has_come_first_behind_a_long_backlog(monkeypatch):
    script = load_script()
    listings = {
        "archive": runs("2026-10-19T00:00", "2026-10-19T06:00", "2026-10-20T00:00"),
        "live": runs("2026-10-20T00:00", "2026-10-21T12:00", "2026-10-21T18:00"),
    }
    monkeypatch.setattr(script, "list_runs", lambda model, source: listings[source])
    available, missing = script.plan(Provider(["2026-10-19T06:00"]), None, None, in_order_backlog=1)
    assert len(available) == 5
    assert missing == runs(
        "2026-10-21T12:00", "2026-10-21T18:00", "2026-10-19T00:00", "2026-10-20T00:00"
    )


def test_archive_only_ignores_the_live_server(monkeypatch):
    script = load_script()
    listings = {"archive": runs("2026-10-19T00:00"), "live": runs("2026-10-21T12:00")}
    monkeypatch.setattr(script, "list_runs", lambda model, source: listings[source])
    _, missing = script.plan(Provider([]), None, None, live=False)
    assert missing == runs("2026-10-19T00:00")


def test_archive_runs_already_skipped_are_known(tmp_path):
    script = load_script()
    log = tmp_path / "skipped.tsv"
    log.write_text(
        "logged_at\tinit_time\tsource\tfraction\tpresent\texpected\tmost_missing\n"
        "2026-10-22T10:00:00Z\t2025-10-01T00:00:00\tarchive\t0.35\t1\t3\tT\n"
        "2026-10-22T10:00:00Z\t2026-10-22T06:00:00\tlive\t0.50\t1\t2\tT\n"
    )
    assert script.skipped_archive_runs(log) == {pd.Timestamp("2025-10-01T00:00")}
    assert script.skipped_archive_runs(tmp_path / "absent.tsv") == set()


def test_a_defective_archived_run_is_recorded_as_skipped(tmp_path):
    script = load_script()
    log = tmp_path / "skipped.tsv"
    error = ValueError("truncated GRIB2 message: header says 524830 bytes,\ngot 433851")
    assert script.is_permanent_failure(error)
    assert not script.is_permanent_failure(TimeoutError("read timed out"))
    assert script.is_permanent_failure(
        ValueError("expected exactly one GRIB2 message, but 70887 bytes follow the first")
    )
    script.log_failed(log, pd.Timestamp("2025-11-16T00:00"), error)
    assert script.skipped_archive_runs(log) == {pd.Timestamp("2025-11-16T00:00")}
    assert "failed: truncated GRIB2 message" in log.read_text().splitlines()[1]


def test_a_short_backlog_is_written_in_time_order(monkeypatch):
    script = load_script()
    listings = {
        "archive": runs("2026-10-20T12:00", "2026-10-20T18:00"),
        "live": runs("2026-10-20T18:00", "2026-10-21T00:00"),
    }
    monkeypatch.setattr(script, "list_runs", lambda model, source: listings[source])
    _, missing = script.plan(Provider([]), None, None)
    assert missing == runs("2026-10-20T12:00", "2026-10-20T18:00", "2026-10-21T00:00")
    # A longer backlog than in_order_backlog still lets the live-only run go first.
    _, missing = script.plan(Provider([]), None, None, in_order_backlog=1)
    assert missing == runs("2026-10-21T00:00", "2026-10-20T12:00", "2026-10-20T18:00")


class LagProvider(Provider):
    name = "icon_v1_global"

    def stored_times(self):
        return self.stored


def test_lag_is_measured_against_the_newest_run_dwd_lists(monkeypatch):
    script = load_script()
    warnings = []
    monkeypatch.setattr(script.logger, "warning", warnings.append)
    live = runs("2026-10-21T00:00", "2026-10-21T06:00")
    monkeypatch.setattr(script, "list_runs", lambda model, source: live)
    provider = LagProvider(["2026-10-20T12:00", "2026-10-20T18:00"])
    assert script.report_lag(provider) == pd.Timedelta(12, "h")
    assert not warnings, "a lag of exactly the threshold is not reported"
    provider = LagProvider(["2026-10-20T12:00"])
    assert script.report_lag(provider) == pd.Timedelta(18, "h")
    assert len(warnings) == 1 and "LAGGING" in warnings[0] and "18 h behind" in warnings[0]


def test_lag_falls_back_to_the_clock_when_dwd_cannot_be_listed(monkeypatch):
    script = load_script()
    warnings = []
    monkeypatch.setattr(script.logger, "warning", warnings.append)

    def unlistable(model, source):
        raise OSError("listing failed")

    monkeypatch.setattr(script, "list_runs", unlistable)
    provider = LagProvider(["2026-10-20T00:00"])
    now = pd.Timestamp("2026-10-21T13:00")
    # The run DWD should have finished by 13Z is the 06Z one: 30 h after the stored run.
    assert script.report_lag(provider, now=now) == pd.Timedelta(30, "h")
    assert any("LAGGING" in w for w in warnings)


LEDGER_HEAD = "logged_at\tinit_time\tsource\tfraction\tpresent\texpected\tmost_missing\n"


def test_left_out_runs_come_due_for_a_recheck(tmp_path):
    script = load_script()
    log = tmp_path / "skipped.tsv"
    log.write_text(
        LEDGER_HEAD
        + "2026-10-01T00:00:00Z\t2025-10-01T00:00:00\tarchive\t0.35\t35\t100\tT 65\n"
        + "2026-10-02T00:00:00Z\t2025-10-02T00:00:00\tarchive\t\t\t\tfailed: truncated GRIB2\n"
        + "2026-10-01T00:00:00Z\t2025-10-03T00:00:00\tarchive\t\t\t\tschema mismatch: grid\n"
        + "2026-10-20T00:00:00Z\t2025-10-04T00:00:00\tarchive\t0.10\t10\t100\tT 90\n"
        + "2026-10-01T00:00:00Z\t2025-10-05T00:00:00\tarchive\t0.90\t90\t100\tT 10\n"
    )
    now = pd.Timestamp("2026-10-21T00:00")
    due = script.runs_due_for_recheck(log, 0.5, pd.Timedelta(7, "D"), now=now)
    # Oldest row first; the mismatch is never offered, the recent row not yet, and the
    # run above the threshold is not left out in the first place.
    assert due == [(pd.Timestamp("2025-10-01T00:00"), False), (pd.Timestamp("2025-10-02"), True)]
    assert script.runs_due_for_recheck(tmp_path / "absent.tsv", 0.5, pd.Timedelta(7, "D")) == []


class RecheckProvider(Provider):
    name = "icon_v1_eu_art"

    def __init__(self, fractions):
        super().__init__([])
        self.fractions = fractions
        self.listed = []

    def threshold_for(self, source):
        return 0.5

    def list_run(self, it, source):
        self.listed.append(it)
        present = int(self.fractions[it] * 100)
        missing = {"T": 100 - present} if present < 100 else {}
        return [], RunCompleteness(it, source, 100, present, missing, seconds=0.0)


def test_a_rechecked_run_is_written_once_complete_and_logged_again_if_not(tmp_path):
    script = load_script()
    log = tmp_path / "skipped.tsv"
    log.write_text(LEDGER_HEAD)
    filled, short, defective, stored = runs(
        "2025-10-01T00:00", "2025-10-01T06:00", "2025-10-01T12:00", "2025-10-01T18:00"
    )
    provider = RecheckProvider({filled: 0.8, short: 0.3})
    due = [(stored, False), (filled, False), (short, False), (defective, True)]
    again = script.recheck_skipped(provider, log, due, {filled, short, defective}, limit=4)
    assert again == [filled, defective]
    assert provider.listed == [filled, short], "the stored run and the defective one unlisted"
    rows = log.read_text().splitlines()
    assert len(rows) == 2 and rows[1].split("\t")[1] == short.isoformat()
    # The limit counts the runs checked.
    provider.listed.clear()
    assert script.recheck_skipped(provider, log, due, {filled, short, defective}, limit=1) == [
        filled
    ]

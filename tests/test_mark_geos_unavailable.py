"""The GEOS-CF unavailable-from-source marker."""

import datetime as dt
import importlib.util
import json
import pathlib

import zarr

from planetary_datasets.providers.virtualized.geos_cf import Portal

SPEC = importlib.util.spec_from_file_location(
    "mark_geos_unavailable",
    pathlib.Path(__file__).parent.parent / "scripts" / "mark_geos_unavailable.py",
)
mark = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mark)

BASE = "https://portal.nccs.nasa.gov/datashare/gmao/geos-cf/v2/fcst"
TODAY = dt.date(2026, 12, 28)


def name(day, lead):
    """A file name of the run of 2026-10-``day``."""
    return f"GEOS.cf.fcst.x_tavg_1hr_glo_L1440x721_slv.202610{day:02d}_09z+{lead}.R0.nc4"


def url(day, lead):
    """A reference to a file of the run of 2026-10-``day``."""
    return f"{BASE}/Y2026/M10/D{day:02d}/{name(day, lead)}"


def portal_with(tmp_path, days=(), empty=(), month=True):
    """A local portal: ``days`` map to the file names on their page, ``empty`` are empty."""
    root = tmp_path / "geos-cf"
    fcst = root / "v2/fcst/Y2026/M10"
    if month:  # a month page with entries: one later day that is there
        (fcst / "D30").mkdir(parents=True, exist_ok=True)
        (fcst / "D30" / "other.nc4").write_bytes(b"")
    for day, files in dict(days).items():
        (fcst / f"D{day:02d}").mkdir(parents=True)
        for f in files:
            (fcst / f"D{day:02d}" / f).write_bytes(b"")
    for day in empty:
        (fcst / f"D{day:02d}").mkdir(parents=True)
    root.mkdir(exist_ok=True)
    return Portal(f"file://{root}")


def store(local_config, prefix="bkr/geos/x.icechunk"):
    """A local store with an era and one earlier revision."""
    repo = local_config.icechunk_repo(prefix)
    session = repo.writable_session("main")
    attrs = zarr.open_group(session.store, mode="a").attrs
    attrs.update({"era": "ref", "revisions": json.dumps([{"change": "first"}])})
    session.commit("init")
    return repo


def root_attrs(repo):
    """The store's root attributes."""
    return dict(zarr.open_group(repo.readonly_session("main").store, mode="r").attrs)


def test_runs_are_grouped_by_directory():
    """References group by run day directory."""
    runs = mark.group_by_run([url(22, "a"), url(22, "b"), url(23, "a")])
    assert {k: len(v) for k, v in runs.items()} == {
        "v2/fcst/Y2026/M10/D22": 2,
        "v2/fcst/Y2026/M10/D23": 1,
    }


def test_a_day_is_dead_only_on_its_own_404_with_a_consistent_month(tmp_path):
    """A real 404 day under a month page without it is dead; an ok page counts exactly."""
    portal = portal_with(tmp_path, days={23: [name(23, "a"), "other.nc4"]}, empty=(24,))
    runs = mark.group_by_run([url(22, "a"), url(22, "b"), url(23, "a"), url(23, "b"), url(24, "a")])
    ledger, unknown = mark.survey(runs, portal)
    assert ledger["v2/fcst/Y2026/M10/D22"] == {"referenced": 2, "dead": 2}
    assert ledger["v2/fcst/Y2026/M10/D23"] == {"referenced": 2, "dead": 1}
    assert unknown == ["v2/fcst/Y2026/M10/D24"]  # an empty day page


def test_a_day_on_the_month_page_that_404s_or_lacks_files_is_unknown(tmp_path):
    """An ok page without any .nc4 file is not a listing; neither is a 404 the month contradicts."""
    portal = portal_with(tmp_path, days={22: ["readme.txt"]})
    ledger, unknown = mark.survey(mark.group_by_run([url(22, "a")]), portal)
    assert not ledger and unknown == ["v2/fcst/Y2026/M10/D22"]


def test_the_month_page_404_falls_through_to_the_day_page(tmp_path):
    """With no month page at all, a day that 404s too is dead and an ok day is compared."""
    portal = portal_with(tmp_path, month=False)
    ledger, unknown = mark.survey(mark.group_by_run([url(22, "a")]), portal)
    assert ledger["v2/fcst/Y2026/M10/D22"]["dead"] == 1 and not unknown
    portal = portal_with(tmp_path / "again", days={22: [name(22, "a")]}, month=False)
    ledger, _ = mark.survey(mark.group_by_run([url(22, "a"), url(22, "b")]), portal)
    assert ledger["v2/fcst/Y2026/M10/D22"] == {"referenced": 2, "dead": 1}


def test_the_attribute_states_range_counts_and_scan_date():
    """The attribute has the dead range, exact counts, and the scan date."""
    ledger = {
        "v2/fcst/Y2026/M10/D22": {"referenced": 120, "dead": 120},
        "v2/fcst/Y2026/M11/D08": {"referenced": 120, "dead": 120},
        "v2/fcst/Y2026/M11/D09": {"referenced": 120, "dead": 0},
    }
    value = mark.attribute(ledger, TODAY)
    assert value["files_referenced"] == 360 and value["files_dead"] == 240
    assert (value["dead_run_first"], value["dead_run_last"]) == ("2026-10-22", "2026-11-08")
    assert value["scan_date"] == "2026-12-28" and len(value["runs"]) == 2


def test_an_oversized_attribute_drops_the_per_run_ledger(monkeypatch):
    """Over the cap the per-run ledger is dropped; still over, it refuses."""
    ledger = {f"v2/fcst/Y2026/M10/D{d:02d}": {"referenced": 9, "dead": 9} for d in range(1, 28)}
    monkeypatch.setattr(mark, "MAX_ATTR_BYTES", 900)
    value = mark.attribute(ledger, TODAY)
    assert value["runs"] == {} and "runs_omitted" in value
    monkeypatch.setattr(mark, "MAX_ATTR_BYTES", 10)
    try:
        mark.attribute(ledger, TODAY)
    except ValueError:
        return
    raise AssertionError("expected ValueError")


def test_a_dry_run_changes_nothing(local_config, tmp_path):
    """Without apply the snapshot does not move."""
    repo = store(local_config)
    before = repo.lookup_branch("main")
    portal = portal_with(tmp_path)
    code, message = mark.process_store(repo, [url(22, "a")], portal, False, TODAY)
    assert code == 0 and "would write" in message and repo.lookup_branch("main") == before


def test_an_unknown_listing_commits_nothing_and_fails(local_config, tmp_path):
    """A run directory without a trusted listing gives exit 1 and no commit."""
    repo = store(local_config)
    before = repo.lookup_branch("main")
    portal = portal_with(tmp_path, empty=(22,))
    code, message = mark.process_store(repo, [url(22, "a")], portal, True, TODAY)
    assert code == 1 and "skipped" in message and repo.lookup_branch("main") == before


def test_apply_keeps_era_and_revisions_and_adds_one_revision(local_config, tmp_path):
    """The commit keeps existing attributes and appends exactly one revision."""
    repo = store(local_config)
    portal = portal_with(tmp_path)
    code, message = mark.process_store(repo, [url(22, "a"), url(22, "b")], portal, True, TODAY)
    attrs = root_attrs(repo)
    assert code == 0 and "committed" in message and attrs["era"] == "ref"
    assert attrs[mark.ATTR]["files_dead"] == 2
    revisions = json.loads(attrs["revisions"])
    assert len(revisions) == 2 and revisions[0] == {"change": "first"}


def test_a_rerun_is_unchanged_and_writes_nothing(local_config, tmp_path):
    """A second apply with the same result (any scan date) prints unchanged, no commit."""
    repo = store(local_config)
    portal = portal_with(tmp_path)
    mark.process_store(repo, [url(22, "a")], portal, True, TODAY)
    tip = repo.lookup_branch("main")
    code, message = mark.process_store(
        repo, [url(22, "a")], portal, True, TODAY + dt.timedelta(days=3)
    )
    assert code == 0 and "unchanged" in message and repo.lookup_branch("main") == tip


def test_a_wrong_prefix_is_skipped_not_a_crash(local_config, capsys):
    """A prefix with no store prints a skip and exits 1."""
    assert mark.main(["bkr/geos/not-there.icechunk"]) == 1
    assert "skipped" in capsys.readouterr().out


def test_a_file_referenced_by_many_chunks_counts_once():
    """Repeated chunk references to one file are one file."""
    runs = mark.group_by_run([url(22, "a")] * 5 + [url(22, "b")] * 3)
    assert runs == {"v2/fcst/Y2026/M10/D22": [name(22, "a"), name(22, "b")]}

"""The GEOS-CF unavailable-from-source marker."""

import datetime as dt
import importlib.util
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


def url(day, lead):
    """A reference to a file of the run of 2026-10-``day``."""
    name = f"GEOS.cf.fcst.x_tavg_1hr_glo_L1440x721_slv.202610{day:02d}_09z+{lead}.R0.nc4"
    return f"{BASE}/Y2026/M10/D{day:02d}/{name}"


def test_runs_are_grouped_by_directory():
    """References group by run day directory."""
    runs = mark.group_by_run([url(22, "a"), url(22, "b"), url(23, "a")])
    assert {k: len(v) for k, v in runs.items()} == {
        "v2/fcst/Y2026/M10/D22": 2,
        "v2/fcst/Y2026/M10/D23": 1,
    }


def test_dead_files_come_from_trusted_listings_only(tmp_path):
    """A day missing from a trusted month page is dead; a partial day page counts exactly."""
    root = tmp_path / "geos-cf"
    day = root / "v2/fcst/Y2026/M10/D23"
    day.mkdir(parents=True)
    (day / "GEOS.cf.fcst.x_tavg_1hr_glo_L1440x721_slv.20261023_09z+a.R0.nc4").write_bytes(b"")
    (root / "v2/fcst/Y2026/M10/D24").mkdir()  # an empty day page: unknown
    runs = mark.group_by_run([url(22, "a"), url(22, "b"), url(23, "a"), url(23, "b"), url(24, "a")])
    ledger, unknown = mark.survey(runs, Portal(f"file://{root}"))
    assert ledger["v2/fcst/Y2026/M10/D22"] == {"referenced": 2, "dead": 2}
    assert ledger["v2/fcst/Y2026/M10/D23"] == {"referenced": 2, "dead": 1}
    assert unknown == ["v2/fcst/Y2026/M10/D24"]


def test_the_attribute_states_range_counts_and_scan_date():
    """The attribute has the dead range, exact counts, and the scan date."""
    ledger = {
        "v2/fcst/Y2026/M10/D22": {"referenced": 120, "dead": 120},
        "v2/fcst/Y2026/M11/D08": {"referenced": 120, "dead": 120},
        "v2/fcst/Y2026/M11/D09": {"referenced": 120, "dead": 0},
    }
    value = mark.attribute(ledger, dt.date(2026, 12, 28))
    assert value["files_referenced"] == 360 and value["files_dead"] == 240
    assert (value["dead_run_first"], value["dead_run_last"]) == ("2026-10-22", "2026-11-08")
    assert value["scan_date"] == "2026-12-28" and len(value["runs"]) == 2


def test_the_attribute_is_one_commit_with_a_revision(local_config):
    """record_revision puts the attribute and a revisions entry in one commit."""
    from planetary_datasets.common.store import record_revision

    repo = local_config.icechunk_repo("bkr/geos/x.icechunk")
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="a").attrs["era"] = "ref"
    session.commit("init")
    record_revision(repo, "mark", {mark.ATTR: {"files_dead": 3}})
    attrs = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs
    assert attrs[mark.ATTR]["files_dead"] == 3 and "mark" in attrs["revisions"]

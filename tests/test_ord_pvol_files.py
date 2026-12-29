"""Tests of the per-file ORD PVOL store, on synthetic files whose elevations change."""

import datetime as dt

import pandas as pd
import pytest
import zarr
from test_ord_pvol import _file, _key, _open, _rows
from test_odim_pvol import BASE, Fetcher, site_repo  # noqa: F401

from planetary_datasets.providers.odim import ord_pvol, ord_pvol_files, pvol


@pytest.fixture
def ingest(site_repo, monkeypatch):  # noqa: F811
    repo, root = site_repo
    monkeypatch.setattr(ord_pvol, "SOURCE", f"file://{root}/")

    def run(rows, **kw):
        return ord_pvol_files.ingest(
            rows, repo, None, Fetcher(root), start=pd.Timestamp(BASE), **kw
        )

    return repo, root, run


def _irregular(root):
    return [
        _file(root, 0, ("DBZH",), elevations=("0.3", "0.7"), seed=1),
        _file(root, 3, ("DBZH",), elevations=("0.31",), seed=2),
        _file(root, 5, ("DBZH", "TH"), elevations=("0.29", "0.71", "1.5"), seed=3),
    ]


def test_every_file_is_one_time_axis_entry_with_its_own_elevations(ingest):
    repo, root, run = ingest
    files = _irregular(root)
    rows = _rows(*files)
    out = run(rows)
    assert (out["volumes"], out["referenced"], out["sweeps"], out["late"]) == (3, 3, 6, 0)
    group = _open(repo)
    assert list(group["volumes/time"][:]) == sorted(group["volumes/time"][:])
    assert group["volumes/key"].shape == (3,)
    names = [k for k in group.group_keys() if k.startswith("sweep_shape_40x40_500m")]
    assert sorted(names) == [
        "sweep_shape_40x40_500m", "sweep_shape_40x40_500m_n1", "sweep_shape_40x40_500m_n2",
    ]
    found = sorted(round(float(e), 2) for n in names for e in group[n]["elangle"][:])
    assert found == [0.29, 0.3, 0.31, 0.7, 0.71, 1.5]
    assert not [k for k in group.group_keys() if k.startswith("sweep_00")]


def test_codes_read_back_bit_for_bit_and_a_rerun_adds_nothing(ingest):
    repo, root, run = ingest
    files = _irregular(root)
    rows = _rows(*files)
    run(rows)
    result = pvol.readback(repo, rows, None, Fetcher(root), by_shape=True)
    assert result["mismatches"] == [] and result["volumes"] == 3 and result["quantities"] == 9
    assert run(rows)["volumes"] == 0


def test_a_file_at_the_time_of_an_earlier_one_goes_to_late_with_its_reason(ingest):
    repo, root, run = ingest
    first = _file(root, 0, ("DBZH",), seed=1)
    second = _file(root, 0, ("TH",), seed=2)
    out = run(_rows(first, second))
    assert out["referenced"] == 1
    late = pvol.late_volumes(repo)
    assert list(late["key"]) == [second["row"]["key"]]
    assert list(late["reason"]) == [ord_pvol_files.SAME_TIME]
    assert run(_rows(first, second))["volumes"] == 0
    assert len(pvol.late_volumes(repo)) == 1


def test_forward_indexes_settled_days_and_releases_its_claim(ingest):
    repo, root, run = ingest
    files = _irregular(root)
    rows = _rows(files[0], files[1], files[2])
    now = dt.datetime(BASE.year, BASE.month, BASE.day, tzinfo=dt.timezone.utc) + dt.timedelta(
        days=1, hours=6
    )
    out = ord_pvol_files.forward(
        "HU", "hubud", repo=repo, now=now, store=object(),
        lister=lambda c, s, days, st: rows, fetcher=Fetcher(root), start=pd.Timestamp(BASE),
    )
    assert out["referenced"] == 3
    assert zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["writer"] == ""
    again = ord_pvol_files.forward(
        "HU", "hubud", repo=repo, now=now, store=object(),
        lister=lambda c, s, days, st: rows, fetcher=Fetcher(root), start=pd.Timestamp(BASE),
    )
    assert again["volumes"] == 0


def test_only_the_per_file_radars_are_accepted():
    with pytest.raises(ValueError):
        ord_pvol_files.check_site("BE", "behel")
    ord_pvol_files.check_site("HU", "hubud")


def test_a_same_time_file_arriving_later_goes_to_late_not_to_a_failed_write(ingest):
    repo, root, run = ingest
    first = _file(root, 0, ("DBZH",), seed=1)
    run(_rows(first))
    later = _file(root, 0, ("TH",), seed=2)
    out = run(_rows(first, later))
    assert out["volumes"] == 0 and out["problems"] == 0
    assert list(pvol.late_volumes(repo)["reason"]) == [ord_pvol_files.SAME_TIME]


def test_two_sweeps_of_one_shape_in_a_file_go_to_numbered_groups(ingest):
    repo, root, run = ingest
    files = [_file(root, m, ("DBZH",), seed=m) for m in (0, 5)]
    out = run(_rows(*files))
    assert out["problems"] == 0 and out["referenced"] == 2
    group = _open(repo)
    assert group["sweep_shape_40x40_500m/time"].shape == (2,)
    assert group["sweep_shape_40x40_500m_n1/time"].shape == (2,)


def test_a_file_with_a_sweep_not_after_its_group_goes_to_late_with_the_reason(ingest):
    """A later key whose sweeps start before the group's newest is late, not a problem."""
    repo, root, run = ingest
    first = _file(root, 5, ("DBZH",), seed=1)
    stale = _file(root, 0, ("DBZH",), seed=2)
    key = _key(8, ("DBZH",))
    (root / key).parent.mkdir(parents=True, exist_ok=True)
    (root / key).write_bytes((root / stale["row"]["key"]).read_bytes())
    row = {**stale["row"], "key": key, "time": ord_pvol.parse_key(key)[0]}
    out = run(_rows(first, {"row": row}))
    assert (out["referenced"], out["late"], out["problems"]) == (1, 1, 0)
    late = pvol.late_volumes(repo)
    assert list(late["key"]) == [key] and list(late["reason"]) == [ord_pvol_files.OVERLAP]
    assert run(_rows(first, {"row": row}))["volumes"] == 0
    assert len(pvol.late_volumes(repo)) == 1


def test_same_time_files_are_counted_in_the_late_total(ingest):
    repo, root, run = ingest
    out = run(_rows(_file(root, 0, ("DBZH",), seed=1), _file(root, 0, ("TH",), seed=2)))
    assert (out["referenced"], out["late"]) == (1, 1)


def test_an_overlapping_sweep_of_a_variant_group_goes_to_late(ingest):
    """A file whose layout needs the _v2 group is checked against that group's newest."""
    repo, root, run = ingest
    first = _file(root, 5, ("DBZH",), seed=1)
    run(_rows(first))
    session = repo.writable_session("main")
    top = zarr.open_group(session.store, mode="a")
    layout = dict(top["sweep_shape_40x40_500m"].attrs["layout"])
    layout["rstart"] = 123.0
    top["sweep_shape_40x40_500m"].attrs["layout"] = layout
    session.commit("make the base group incompatible")
    second = _file(root, 8, ("DBZH",), seed=2)
    run(_rows(second))
    assert "sweep_shape_40x40_500m_v2" in _open(repo)
    stale = _file(root, 0, ("DBZH",), seed=3)
    key = _key(12, ("DBZH",))
    (root / key).write_bytes((root / stale["row"]["key"]).read_bytes())
    row = {**stale["row"], "key": key, "time": ord_pvol.parse_key(key)[0]}
    out = run(_rows({"row": row}))
    assert (out["referenced"], out["late"], out["problems"]) == (0, 1, 0)

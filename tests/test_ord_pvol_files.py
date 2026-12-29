"""Tests of the per-file ORD PVOL store, on synthetic files whose elevations change."""

import datetime as dt

import pandas as pd
import pytest
import zarr
from test_ord_pvol import _file, _open, _rows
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
    shape = group["sweep_shape_40x40_500m"]
    assert shape["time"].shape == (6,)
    assert sorted(round(float(e), 2) for e in shape["elangle"][:]) == [
        0.29, 0.3, 0.31, 0.7, 0.71, 1.5,
    ]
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

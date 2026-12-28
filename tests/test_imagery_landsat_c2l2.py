"""Landsat C2 L2 index and in-place reader, offline, on tiny GeoTIFFs and fake STAC items."""

from __future__ import annotations

import datetime as dt

import numpy as np
import pandas as pd
import pystac
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin

from planetary_datasets.providers.imagery import landsat_c2l2 as ls

ZONE = "EPSG:32630"
WEST, NORTH = 500000.0, 5700000.0

SETTLED = pd.Timestamp("2027-02-01")


def write(path, dn):
    data = np.full((1, 40, 40), dn, dtype="uint16")
    data[0, 0, 0] = 0
    with rasterio.open(
        path, "w", driver="GTiff", width=40, height=40, count=1, dtype="uint16", crs=ZONE,
        transform=from_origin(WEST, NORTH, 30.0, 30.0), nodata=0,
    ) as dst:  # fmt: skip
        dst.write(data)


def make_item(tmp_path, name, when, cloud=10.0, st_dn=40000):
    ring = [[-0.5, 51.0], [0.5, 51.0], [0.5, 52.0], [-0.5, 52.0], [-0.5, 51.0]]
    item = pystac.Item(
        id=name,
        geometry={"type": "Polygon", "coordinates": [ring]},
        bbox=[-0.5, 51.0, 0.5, 52.0],
        datetime=when,
        properties={
            "proj:code": ZONE,
            "platform": "landsat-9",
            "eo:cloud_cover": cloud,
            "landsat:cloud_cover_land": cloud + 1,
            "landsat:wrs_path": "202",
            "landsat:wrs_row": "024",
            "landsat:collection_category": "T1",
            "view:sun_elevation": 14.0,
            "view:off_nadir": 0,
        },
    )
    for band, dn in (("lwir11", st_dn), ("red", 20000), ("qa_pixel", 21824)):
        path = tmp_path / f"{name}_{band}.tif"
        write(path, dn)
        item.add_asset(band, pystac.Asset(href=str(path)))
    return item


class FakeClient:
    """Lists the items inside the closed interval; ``matched`` is the service count.

    ``matched`` None means the service gives no count (as Planetary Computer): the month is
    then confirmed by the two-pass check. An int is returned as is.
    """

    def __init__(self, items):
        self.items, self.calls, self.matched = items, [], None

    def search(self, **kwargs):
        self.calls.append(kwargs)

        def naive(value):
            stamp = pd.Timestamp(value)
            return stamp.tz_convert(None) if stamp.tzinfo else stamp

        start, end = (naive(t) for t in kwargs["datetime"].split("/"))
        hit = [i for i in self.items if start <= naive(i.datetime) <= end + pd.Timedelta(days=1)]
        found = type("R", (), {})()
        found.items = lambda: iter(hit)
        found.matched = lambda: self.matched
        return found


def box():
    to_wgs = Transformer.from_crs(ZONE, "EPSG:4326", always_xy=True)
    lon, lat = to_wgs.transform([WEST + 100, WEST + 400], [NORTH - 400, NORTH - 100])
    return min(lon), min(lat), max(lon), max(lat)


def test_search_rows_are_unsigned_and_sorted(tmp_path):
    late = make_item(tmp_path, "LC09_B", dt.datetime(2026, 12, 11, 10, 58, 47, 7, tzinfo=dt.UTC))
    early = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC), 80.0)
    client = FakeClient([late, early])
    frame = ls.search(box(), "2026-12-01", "2026-12-27", max_cloud=90, client=client)
    assert frame["id"].tolist() == ["LC09_A", "LC09_B"]
    assert client.calls[0]["query"] == {"eo:cloud_cover": {"lte": 90}}
    assert frame.loc[0, "wrs_path"] == 202 and len(frame.loc[0, "corner_lon"]) == 4
    assert "?" not in frame.loc[0, "href_lwir11"]


def test_read_calibrates_st_reflectance_and_keeps_qa(tmp_path):
    item = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC))
    scene = ls.search(box(), "2026-12-01", "2026-12-27", client=FakeClient([item])).iloc[0]
    out = ls.read(box(), scene, ("lwir11", "red", "qa_pixel"), sign=False)
    st, red, qa = (
        out.sel(band="lwir11").values,
        out.sel(band="red").values,
        out.sel(band="qa_pixel"),
    )
    assert np.nanmax(st) == pytest.approx(40000 * 0.00341802 + 149.0, rel=1e-5)
    assert np.nanmax(red) == pytest.approx(20000 * 2.75e-05 - 0.2, rel=1e-5)
    assert float(qa.max()) == 21824.0
    assert out.attrs["license"].startswith("Public domain")
    with pytest.raises(ValueError):
        ls.read(box(), scene, ("swir16",), sign=False)


def test_month_index_appends_once_and_is_ascending(tmp_path, local_config):
    items = [
        make_item(tmp_path, "LC09_B", dt.datetime(2026, 12, 11, 10, 58, 47, 700, tzinfo=dt.UTC)),
        make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC), 80.0),
    ]
    repo = local_config.icechunk_repo("test/landsat_index.icechunk")
    assert ls.append_month(repo, 2026, 12, FakeClient(items), now=SETTLED) == 2
    assert ls.append_month(repo, 2026, 12, FakeClient(items), now=SETTLED) == 0
    import xarray as xr

    got = xr.open_zarr(repo.readonly_session("main").store, consolidated=False).load()
    assert got.scene_id.values.tolist() == ["LC09_A", "LC09_B"]
    assert (np.diff(got.time.values.astype("int64")) >= 0).all()
    assert got.corner_lat.shape == (2, 4) and got.cloud_cover.values.tolist() == [80.0, 10.0]
    assert pd.Timestamp(got.time.values[1]).second == 47


def test_an_unsettled_month_is_left_alone_and_a_settled_one_is_complete(tmp_path, local_config):
    from planetary_datasets.common.period_index import read_ledger

    item = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC))
    repo = local_config.icechunk_repo("test/landsat_partial.icechunk")
    assert ls.append_month(repo, 2026, 12, FakeClient([item]), now=pd.Timestamp("2027-01-10")) == 0
    assert ls.append_month(repo, 2026, 12, FakeClient([item]), now=SETTLED) == 1
    entry = read_ledger(repo)["2026-12"]
    assert entry["rows"] == 1 and entry["complete"] is True and entry["incomplete"] == 0
    naive = make_item(tmp_path, "LC09_C", dt.datetime(2026, 12, 20, 10, 0, 0))
    ds = ls.index_month(2026, 12, FakeClient([naive]))
    assert pd.Timestamp(ds.time.values[0]) == pd.Timestamp("2026-12-20 10:00:00")


def test_incomplete_scenes_are_kept_and_a_service_count_is_checked(tmp_path):
    good = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC))
    bare = make_item(tmp_path, "LC09_B", dt.datetime(2026, 12, 4, 10, 0, 0, tzinfo=dt.UTC))
    bare.properties.pop("proj:code")
    bare.geometry = None
    client = FakeClient([good, bare])
    ds = ls.index_month(2026, 12, client)
    assert ds.scene_id.values.tolist() == ["LC09_A", "LC09_B"] and ds.attrs["incomplete"] == 1
    assert np.isnan(ds.corner_lon.values[1]).all()
    assert ds.attrs["count_check"] == "two-pass" and ds.attrs["pass_counts"] == [2, 2]
    assert ds.attrs["matched"] is None
    client.matched = 5
    with pytest.raises(RuntimeError, match="service counts 5"):
        ls.index_month(2026, 12, client)
    with pytest.raises(RuntimeError, match="duplicate ids"):
        ls.index_month(2026, 12, FakeClient([good, bare, good]))


def test_over_width_values_abort_and_an_empty_month_is_skipped(tmp_path, local_config):
    repo = local_config.icechunk_repo("test/landsat_wide.icechunk")
    wide = make_item(tmp_path, "L" * 50, dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC))
    with pytest.raises(ValueError, match="longer than the 40 column"):
        ls.append_month(repo, 2026, 12, FakeClient([wide]), now=SETTLED)
    assert ls.append_month(repo, 2026, 12, FakeClient([]), now=SETTLED) == 0


def test_late_scenes_go_to_the_late_store_and_reconciles_in_one_second_agree(
    tmp_path, local_config
):
    from planetary_datasets.common.period_index import late_rows, read_ledger

    repo = local_config.icechunk_repo("test/landsat_main.icechunk")
    late = local_config.icechunk_repo("test/landsat_late.icechunk")
    a = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC))
    b = make_item(tmp_path, "LC09_B", dt.datetime(2026, 12, 11, 10, 0, 0, tzinfo=dt.UTC))
    c = make_item(tmp_path, "LC09_C", dt.datetime(2026, 12, 2, 10, 0, 0, tzinfo=dt.UTC))
    with pytest.raises(ValueError, match="not indexed"):
        ls.reconcile_month(repo, late, 2026, 12, FakeClient([a]), now=SETTLED)
    assert ls.append_month(repo, 2026, 12, FakeClient([a]), now=SETTLED) == 1
    assert ls.reconcile_month(repo, late, 2026, 12, FakeClient([a, b]), now=SETTLED) == 1
    assert ls.reconcile_month(repo, late, 2026, 12, FakeClient([a, b, c]), now=SETTLED) == 1
    assert ls.reconcile_month(repo, late, 2026, 12, FakeClient([a, b, c]), now=SETTLED) == 0
    entry = read_ledger(repo)["2026-12"]
    assert entry["rows"] == 1 and entry["revisions_total"] == 2
    assert entry["revisions"] == [{"at": "2027-02-01T00:00:00", "added": 2}]
    assert late_rows(late, "2026-12", "scene_id")[0] == ["LC09_B", "LC09_C"]


def test_a_reconcile_refuses_when_the_late_store_moves_under_it(
    tmp_path, local_config, monkeypatch
):
    from planetary_datasets.common import period_index as pi

    repo = local_config.icechunk_repo("test/landsat_main2.icechunk")
    late = local_config.icechunk_repo("test/landsat_late2.icechunk")
    a = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC))
    b = make_item(tmp_path, "LC09_B", dt.datetime(2026, 12, 11, 10, 0, 0, tzinfo=dt.UTC))
    ls.append_month(repo, 2026, 12, FakeClient([a]), now=SETTLED)
    tips = iter([(0, None), (5, None)])
    monkeypatch.setattr(pi, "_late_tip", lambda repo: next(tips))
    with pytest.raises(RuntimeError, match="changed during the call"):
        ls.reconcile_month(repo, late, 2026, 12, FakeClient([a, b]), now=SETTLED)


def test_an_empty_reconcile_still_catches_up_the_revision_note(tmp_path, local_config):
    from planetary_datasets.common.period_index import read_ledger, update_ledger

    repo = local_config.icechunk_repo("test/landsat_main3.icechunk")
    late = local_config.icechunk_repo("test/landsat_late3.icechunk")
    a = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC))
    b = make_item(tmp_path, "LC09_B", dt.datetime(2026, 12, 11, 10, 0, 0, tzinfo=dt.UTC))
    ls.append_month(repo, 2026, 12, FakeClient([a]), now=SETTLED)
    ls.reconcile_month(repo, late, 2026, 12, FakeClient([a, b]), now=SETTLED)
    update_ledger(repo, "2026-12", {"revisions_total": 0, "revisions": []}, "lose the note")
    assert ls.reconcile_month(repo, late, 2026, 12, FakeClient([]), now=SETTLED) == 0
    assert read_ledger(repo)["2026-12"]["revisions_total"] == 1


def test_a_month_left_by_an_earlier_writer_is_adopted_and_its_gaps_go_to_the_late_store(
    tmp_path, local_config
):
    from planetary_datasets.common import period_index as pi
    from planetary_datasets.providers.observations._points import append_point_observations

    repo = local_config.icechunk_repo("test/landsat_legacy.icechunk")
    late = local_config.icechunk_repo("test/landsat_legacy_late.icechunk")
    a = make_item(tmp_path, "LC09_A", dt.datetime(2026, 11, 3, 10, 0, 0, tzinfo=dt.UTC))
    b = make_item(tmp_path, "LC09_B", dt.datetime(2026, 11, 9, 10, 0, 0, tzinfo=dt.UTC))
    dec = make_item(tmp_path, "LC09_D", dt.datetime(2026, 12, 9, 10, 0, 0, tzinfo=dt.UTC))
    # the old writer indexed November with only scene A and kept no (current) ledger entry
    old = ls.index_month(2026, 11, FakeClient([a]))
    old.attrs.pop("incomplete")
    append_point_observations(repo, old, message="old writer")
    # and a December month newer than all of it is appended afresh, in order
    assert ls.append_month(repo, 2026, 11, FakeClient([a, b]), now=SETTLED, late_repo=late) == 1
    entry = pi.read_ledger(repo)["2026-11"]
    assert entry["adopted"] is True and entry["rows"] == 1 and entry["complete"] is True
    assert pi.late_rows(late, "2026-11", "scene_id")[0] == ["LC09_B"]
    assert ls.append_month(repo, 2026, 12, FakeClient([dec]), now=SETTLED, late_repo=late) == 1
    other = local_config.icechunk_repo("test/landsat_legacy2.icechunk")
    append_point_observations(other, old, message="old writer")
    with pytest.raises(ValueError, match="pass late_repo"):
        ls.append_month(other, 2026, 11, FakeClient([a, b]), now=SETTLED)
    # an old entry without the settle marker, marked incomplete, is adopted too
    third = local_config.icechunk_repo("test/landsat_legacy3.icechunk")
    third_late = local_config.icechunk_repo("test/landsat_legacy3_late.icechunk")
    end = pd.Timestamp("2026-12-01")
    pi.append_period(third, old, "2026-11", end, "scene_id", "old", now=pd.Timestamp("2026-11-20"))
    assert pi.read_ledger(third)["2026-11"]["complete"] is False  # as the old code left it
    assert ls.reconcile_month(third, third_late, 2026, 11, FakeClient([a, b]), now=SETTLED) == 1
    assert pi.read_ledger(third)["2026-11"]["complete"] is True


def test_an_empty_month_is_recorded_after_a_second_count_and_not_asked_again(local_config):
    from planetary_datasets.common.period_index import read_ledger

    repo = local_config.icechunk_repo("test/landsat_empty.icechunk")
    quiet = FakeClient([])
    assert ls.append_month(repo, 2026, 12, quiet, now=SETTLED) == 0
    assert read_ledger(repo)["2026-12"]["complete"] is True
    before = len(quiet.calls)
    ls.append_month(repo, 2026, 12, quiet, now=SETTLED)
    assert len(quiet.calls) == before
    liar = FakeClient([])

    def search(**kwargs):
        liar.calls.append(kwargs)
        found = type("R", (), {})()
        found.items = lambda: iter([])
        found.matched = lambda: 0 if len(liar.calls) == 1 else 9
        return found

    liar.search = search
    with pytest.raises(RuntimeError, match="second count says 9"):
        ls.append_month(repo, 2026, 11, liar, now=SETTLED)


def test_read_refuses_an_incomplete_row(tmp_path):
    row = pd.Series({"id": "X", "crs": "", "href_lwir11": ""})
    with pytest.raises(ValueError, match="no projection"):
        ls.read(box(), row)
    row = pd.Series({"id": "X", "crs": "EPSG:32630", "href_lwir11": ""})
    with pytest.raises(ValueError, match="no bands"):
        ls.read(box(), row)


def test_read_refuses_a_nan_crs(tmp_path):
    row = pd.Series({"id": "X", "crs": float("nan"), "href_lwir11": "x.tif"})
    with pytest.raises(ValueError, match="no projection"):
        ls.read(box(), row)


def test_the_ledger_records_a_two_pass_check_and_an_empty_month_is_two_pass_too(
    tmp_path, local_config
):
    from planetary_datasets.common.period_index import read_ledger

    repo = local_config.icechunk_repo("test/landsat_twopass.icechunk")
    item = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, tzinfo=dt.UTC))
    ls.append_month(repo, 2026, 12, FakeClient([item]), now=SETTLED)
    entry = read_ledger(repo)["2026-12"]
    assert entry["matched"] is None and entry["count_check"] == "two-pass"
    assert entry["pass_counts"] == [1, 1]
    empty = local_config.icechunk_repo("test/landsat_twopass_empty.icechunk")
    ls.append_month(empty, 2026, 12, FakeClient([]), now=SETTLED)
    entry = read_ledger(empty)["2026-12"]
    assert entry["count_check"] == "two-pass" and entry["pass_counts"] == [0, 0]
    assert entry["complete"] is True and entry["rows"] == 0


def test_a_gap_month_older_than_the_stores_newest_row_is_adopted_empty_and_filled_late(
    tmp_path, local_config
):
    from planetary_datasets.common import period_index as pi
    from planetary_datasets.providers.observations._points import append_point_observations

    repo = local_config.icechunk_repo("test/landsat_gap.icechunk")
    late = local_config.icechunk_repo("test/landsat_gap_late.icechunk")
    nov = make_item(tmp_path, "LC09_N", dt.datetime(2026, 11, 3, 10, tzinfo=dt.UTC))
    dec = make_item(tmp_path, "LC09_D", dt.datetime(2026, 12, 3, 10, tzinfo=dt.UTC))
    old = ls.index_month(2026, 12, FakeClient([dec]))
    old.attrs.pop("incomplete")
    for name in ("matched", "count_check", "pass_counts"):
        old.attrs.pop(name)
    append_point_observations(repo, old, message="old writer wrote December only")
    # November has no rows and no entry, but December is stored: a gap
    assert ls.reconcile_month(repo, late, 2026, 11, FakeClient([nov]), now=SETTLED) == 1
    entry = pi.read_ledger(repo)["2026-11"]
    assert entry["rows"] == 0 and entry["complete"] is True and entry["adopted"] is True
    assert pi.late_rows(late, "2026-11", "scene_id")[0] == ["LC09_N"]
    # a month newer than everything stored is not a gap and is still refused by reconcile
    with pytest.raises(ValueError, match="not indexed"):
        ls.reconcile_month(repo, late, 2027, 1, FakeClient([]), now=pd.Timestamp("2027-03-01"))


def _store_with_december(tmp_path, local_config, name):
    from planetary_datasets.providers.observations._points import append_point_observations

    repo = local_config.icechunk_repo(f"test/{name}.icechunk")
    late = local_config.icechunk_repo(f"test/{name}_late.icechunk")
    dec = make_item(tmp_path, "LC09_D", dt.datetime(2026, 12, 3, 10, tzinfo=dt.UTC))
    old = ls.index_month(2026, 12, FakeClient([dec]))
    for key in ("incomplete", "matched", "count_check", "pass_counts"):
        old.attrs.pop(key)
    append_point_observations(repo, old, message="old writer wrote December only")
    return repo, late


def test_a_crash_between_adopting_a_hole_and_filling_it_is_resumed(
    tmp_path, local_config, monkeypatch
):
    from planetary_datasets.common import period_index as pi

    repo, late = _store_with_december(tmp_path, local_config, "landsat_crash")
    nov = make_item(tmp_path, "LC09_N", dt.datetime(2026, 11, 3, 10, tzinfo=dt.UTC))
    client = FakeClient([nov])
    real = ls.append_late

    def crash(*args, **kwargs):
        raise OSError("down")

    monkeypatch.setattr(ls, "append_late", crash)
    with pytest.raises(OSError):
        ls.reconcile_month(repo, late, 2026, 11, client, now=SETTLED)
    entry = pi.read_ledger(repo)["2026-11"]
    assert entry["pending_late"] is True and pi.late_rows(late, "2026-11", "scene_id")[0] == []
    # the append run does not treat the pending month as done
    monkeypatch.setattr(ls, "append_late", real)
    assert ls.append_month(repo, 2026, 11, client, now=SETTLED, late_repo=late) == 1
    entry = pi.read_ledger(repo)["2026-11"]
    assert entry["pending_late"] is False and entry["count_check"] == "two-pass"
    assert entry["pass_counts"] == [1, 1]
    # a rerun adds nothing and does not duplicate
    assert ls.reconcile_month(repo, late, 2026, 11, client, now=SETTLED) == 0
    assert ls.append_month(repo, 2026, 11, client, now=SETTLED, late_repo=late) == 0
    assert pi.late_rows(late, "2026-11", "scene_id")[0] == ["LC09_N"]


def test_a_genuinely_empty_hole_and_consecutive_holes(tmp_path, local_config):
    from planetary_datasets.common import period_index as pi

    repo, late = _store_with_december(tmp_path, local_config, "landsat_holes")
    oct_item = make_item(tmp_path, "LC09_O", dt.datetime(2026, 10, 5, 10, tzinfo=dt.UTC))
    assert ls.reconcile_month(repo, late, 2026, 11, FakeClient([]), now=SETTLED) == 0
    assert ls.reconcile_month(repo, late, 2026, 10, FakeClient([oct_item]), now=SETTLED) == 1
    ledger = pi.read_ledger(repo)
    for key, counts in (("2026-11", [0, 0]), ("2026-10", [1, 1])):
        assert ledger[key]["rows"] == 0 and ledger[key]["pending_late"] is False
        assert ledger[key]["count_check"] == "two-pass" and ledger[key]["pass_counts"] == counts
    assert ls.append_month(repo, 2026, 11, FakeClient([]), now=SETTLED, late_repo=late) == 0
    assert pi.late_rows(late, "2026-10", "scene_id")[0] == ["LC09_O"]


def test_an_unsettled_hole_month_is_not_adopted(tmp_path, local_config):
    from planetary_datasets.common import period_index as pi

    repo, late = _store_with_december(tmp_path, local_config, "landsat_unsettled")
    soon = pd.Timestamp("2026-12-10")  # November ended nine days ago, SETTLE is 20
    with pytest.raises(ValueError, match="not indexed"):
        ls.reconcile_month(repo, late, 2026, 11, FakeClient([]), now=soon)
    assert "2026-11" not in pi.read_ledger(repo)
    assert ls.append_month(repo, 2026, 11, FakeClient([]), now=soon, late_repo=late) == 0
    assert "2026-11" not in pi.read_ledger(repo)

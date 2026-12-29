"""MODIS aerosol granule indexes: synthetic CMR entries and a tiny local HDF4 file."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr
from obstore.store import LocalStore

from planetary_datasets.common import earthdata
from planetary_datasets.providers.polar import modis_aerosol_index as m

DATA = pathlib.Path(__file__).parent / "data" / "hdf4"
HOST = "https://data.laadsdaac.earthdatacloud.nasa.gov/prod-lads"
NOW = pd.Timestamp("2024-07-01")


def entry(stamp: str, tile: str = "", polygons=None, name: str | None = None) -> dict:
    """A CMR entry as the collection's granules look."""
    t = pd.Timestamp(stamp)
    stem = name or f"MOD04_L2.A{t:%Y}{t.dayofyear:03d}.{t:%H%M}.061.2024154011610"
    if tile:
        stem = f"MCD19A2.A{t:%Y}{t.dayofyear:03d}.{tile}.061.2024156080737"
    end = pd.Timestamp(stamp) + pd.Timedelta(minutes=5)
    return {
        "producer_granule_id": stem if tile else f"{stem}.hdf",
        "time_start": f"{stamp}:00.000Z",
        "time_end": f"{end:%Y-%m-%dT%H:%M}:00.000Z",
        "granule_size": "1.2",
        "polygons": [["10 20 10 30 20 30 20 20 10 20"]] if polygons is None else polygons,
        "links": [
            {
                "href": f"{HOST}/MOD04_L2/{stem}.hdf",
                "rel": "http://esipfed.org/ns/fedsearch/1.1/data#",
            },
            {"href": f"s3://prod-lads/MOD04_L2/{stem}.hdf", "rel": "s3#"},
        ],
    }


@pytest.fixture
def fake_shapes(monkeypatch):
    """Reading a shape returns a fixed one and counts the reads."""
    calls = []

    def read(href, collection, store=None):
        calls.append(href)
        return (203, 135, -1)

    monkeypatch.setattr(m, "reference_shape", read)
    return calls


@pytest.fixture
def cmr(monkeypatch):
    """CMR as the second look sees it: no granules, zero hits, no pause."""
    state = {"granules": [], "hits": 0}
    monkeypatch.setattr(m, "RETRY_DELAY", 0.0)
    monkeypatch.setattr(m, "granules", lambda *args, **kwargs: iter(state["granules"]))
    monkeypatch.setattr(m, "_cmr_hits", lambda collection, day: state["hits"])
    return state


def test_index_rows_carry_name_box_link_and_unread_shapes():
    """One row per granule, ascending, footprint box, link, shapes -1 until read."""
    ds = m.index_day(
        "2024-06-01", "mod04", entries=[entry("2024-06-01T00:05"), entry("2024-06-01T00:00")]
    )
    assert list(ds.granule.values) == [
        "MOD04_L2.A2024153.0000.061.2024154011610",
        "MOD04_L2.A2024153.0005.061.2024154011610",
    ]
    assert ds.time.values[0] < ds.time.values[1]
    assert float(ds.west[0]) == 20.0 and float(ds.north[0]) == 20.0
    assert ds.href.values[0].startswith(HOST) and ds.href.values[0].endswith(".hdf")
    assert (ds.shape0.values == -1).all()
    assert ds.attrs["doi"] == "10.5067/MODIS/MOD04_L2.061"
    assert "6.1" in ds.attrs["collection_version"]


def test_cmr_query_uses_the_published_version_strings(monkeypatch):
    """CMR knows MOD04/MYD04 as version 6.1 and MCD19A2 as 061 (other spellings find nothing)."""
    seen = []

    class Reply:
        headers: dict = {}

        def json(self):
            return {"feed": {"entry": []}}

    def fake(http, params, headers, **kwargs):
        seen.append((params["short_name"], params["version"]))
        return Reply()

    monkeypatch.setattr(earthdata, "_get_with_retries", fake)
    for collection in ("mod04", "myd04", "mcd19a2"):
        with pytest.raises(m.NoGranules):
            m.index_day("2024-06-01", collection)
    assert seen == [("MOD04_L2", "6.1"), ("MYD04_L2", "6.1"), ("MCD19A2", "061")]


def test_tiles_share_a_start_and_are_keyed_by_time_and_granule(local_config, fake_shapes):
    """MCD19A2 tiles of one day have equal times; append, rerun and ordering all hold."""
    repo = local_config.icechunk_repo("test/mcd_index.icechunk")
    rows = [entry("2024-06-01T00:00", "h31v13"), entry("2024-06-01T00:00", "h01v11")]
    ds = m.index_day("2024-06-01", "mcd19a2", entries=rows)
    assert sorted(zip(ds.tile_h.values, ds.tile_v.values)) == [(1, 11), (31, 13)]
    assert "(time, granule)" in ds.attrs["time_axis"] and "non-decreasing" in ds.attrs["time_axis"]
    assert m.append_day(repo, "2024-06-01", "mcd19a2", entries=rows, now=NOW) == 2
    assert m.append_day(repo, "2024-06-01", "mcd19a2", entries=rows, now=NOW) == 0
    nxt = [entry("2024-06-02T00:00", "h01v11"), entry("2024-06-02T00:00", "h31v13")]
    assert m.append_day(repo, "2024-06-02", "mcd19a2", entries=nxt, now=NOW) == 2
    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    times = stored.time.values
    assert len(times) == 4 and bool((np.diff(times) >= np.timedelta64(0, "ns")).all())
    assert list(stored.granule.values[:2]) == sorted(stored.granule.values[:2])


def test_empty_day_is_recorded_once_both_looks_agree(local_config, fake_shapes, cmr):
    """A day with no granules is written to the ledger once and not asked about again."""
    repo = local_config.icechunk_repo("test/modis_empty.icechunk")
    assert m.append_day(repo, "2024-06-01", "mod04", entries=[], now=NOW) == 0
    assert m.read_ledger(repo)["2024-06-01"] == {"rows": 0, "complete": True, "late": 0}


def test_a_transient_empty_reply_is_not_recorded(local_config, fake_shapes, cmr):
    """If the second look lists granules, or the hits count is above zero, nothing is recorded."""
    repo = local_config.icechunk_repo("test/modis_transient.icechunk")
    cmr["granules"] = [entry("2024-06-01T00:00")]
    with pytest.raises(RuntimeError, match="not recording the day as empty"):
        m.append_day(repo, "2024-06-01", "mod04", entries=[], now=NOW)
    cmr["granules"], cmr["hits"] = [], 12
    with pytest.raises(RuntimeError, match="not recording the day as empty"):
        m.append_day(repo, "2024-06-01", "mod04", entries=[], now=NOW)
    assert m.read_ledger(repo) == {}


def test_other_errors_are_not_taken_for_an_empty_day(local_config, monkeypatch):
    """A parser failure (such as unsupported compression) propagates; nothing is recorded."""

    def boom(href, collection, store=None):
        raise ValueError("Cannot virtualize 'x': szip compression is not supported")

    monkeypatch.setattr(m, "reference_shape", boom)
    repo = local_config.icechunk_repo("test/modis_boom.icechunk")
    with pytest.raises(ValueError, match="szip"):
        m.append_day(repo, "2024-06-01", "mod04", entries=[entry("2024-06-01T00:00")], now=NOW)
    assert m.read_ledger(repo) == {}


def test_a_day_that_has_not_settled_is_not_written(local_config, fake_shapes):
    """Days are indexed once the source has listed everything, so no row is ever late."""
    repo = local_config.icechunk_repo("test/modis_early.icechunk")
    rows = [entry("2024-06-01T00:00")]
    assert (
        m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=pd.Timestamp("2024-06-02")) == 0
    )
    assert fake_shapes == [] and m.read_ledger(repo) == {}


def test_shapes_are_read_only_for_new_granules(local_config, fake_shapes):
    """A resume does not read headers of granules already stored; a complete day reads nothing."""
    repo = local_config.icechunk_repo("test/modis_resume.icechunk")
    first = [entry("2024-06-01T00:00")]
    assert m.append_day(repo, "2024-06-01", "mod04", entries=first, now=NOW) == 1
    assert len(fake_shapes) == 1
    assert m.append_day(repo, "2024-06-01", "mod04", entries=first, now=NOW) == 0
    assert len(fake_shapes) == 1
    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert int(stored.shape0[0]) == 203 and int(stored.shape1[0]) == 135


def test_late_granules_are_refused_before_anything_is_written(local_config, fake_shapes):
    """A granule older than the store's last row stops the day: no write, no ledger entry."""
    repo = local_config.icechunk_repo("test/modis_late.icechunk")
    late = [entry("2024-06-01T12:00"), entry("2024-06-01T06:00")]
    m.append_day(repo, "2024-06-01", "mod04", entries=late[:1], now=NOW)
    assert m.verify_day(repo, "2024-06-01", "mod04", late, now=NOW) == [
        "MOD04_L2.A2024153.0600.061.2024154011610"
    ]
    # a lost ledger (crash between the data and ledger commits) makes the day look unfinished
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+").attrs["periods"] = {}
    session.commit("simulate a lost ledger")
    with pytest.raises(RuntimeError, match="cannot be appended in order"):
        m.append_day(repo, "2024-06-01", "mod04", entries=late, now=NOW)
    assert m.read_ledger(repo) == {}
    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert stored.sizes["time"] == 1


def test_an_older_day_after_a_newer_one_is_refused(local_config, fake_shapes):
    """Days go in oldest first; an older day cannot join once a later one is indexed."""
    repo = local_config.icechunk_repo("test/modis_order.icechunk")
    m.append_day(repo, "2024-06-02", "mod04", entries=[entry("2024-06-02T00:00")], now=NOW)
    with pytest.raises(RuntimeError, match="oldest first"):
        m.append_day(repo, "2024-06-01", "mod04", entries=[entry("2024-06-01T00:00")], now=NOW)


def test_duplicate_cmr_entries_become_one_row(local_config, fake_shapes):
    """The same granule listed twice is stored once."""
    ds = m.index_day(
        "2024-06-01", "mod04", entries=[entry("2024-06-01T00:00"), entry("2024-06-01T00:00")]
    )
    assert ds.sizes["time"] == 1


def test_verify_refuses_an_unsettled_day(local_config):
    """A missing granule on a day that has not settled may just not be listed yet."""
    repo = local_config.icechunk_repo("test/modis_verify.icechunk")
    with pytest.raises(ValueError, match="has not settled"):
        m.verify_day(repo, "2024-06-01", "mod04", [], now=pd.Timestamp("2024-06-02"))


def test_long_names_are_refused_not_truncated():
    """Fixed-width columns never cut a name or link."""
    long = "MOD04_L2." + "x" * 90
    with pytest.raises(ValueError, match="longer than"):
        m.index_day("2024-06-01", "mod04", entries=[entry("2024-06-01T00:00", name=long)])


@pytest.mark.parametrize(
    "polygons,expected",
    [
        ([["10 20 10 30 20 30 20 20 10 20"]], (20.0, 10.0, 30.0, 20.0)),
        # across the antimeridian: western longitudes gain 360
        ([["0 170 0 -170 10 -170 10 170 0 170"]], (170.0, 0.0, 190.0, 10.0)),
        # a ring around the north pole, 181-350 degrees wide in longitude
        (
            [["70 0 70 90 70 180 70 -90 70 0"]],
            (-180.0, 70.0, 180.0, 90.0),
        ),
        # a ring around the south pole: counter-clockwise from outside, longitude decreasing
        ([["-70 0 -70 -100 -70 160 -70 60 -70 0"]], (-180.0, -90.0, 180.0, -70.0)),
        # the same ring order near the equator decides the pole by its turn, not its latitude
        ([["10 0 10 -100 10 160 10 60 10 0"]], (-180.0, -90.0, 180.0, 10.0)),
        # opposite rings keep both poles
        (
            [["70 0 70 90 70 180 70 -90 70 0"], ["-70 0 -70 -100 -70 160 -70 60 -70 0"]],
            (-180.0, -90.0, 180.0, 90.0),
        ),
        # several rings: the union, in one frame
        (
            [["0 170 0 -170 10 -170 10 170 0 170"], ["20 -175 20 -165 30 -165 30 -175 20 -175"]],
            (170.0, 0.0, 195.0, 30.0),
        ),
    ],
)
def test_footprint_box(polygons, expected):
    """Antimeridian, polar and multi-ring footprints get boxes that cover them."""
    assert m.footprint_box(polygons) == pytest.approx(expected)


def test_no_polygon_keeps_nan():
    """A granule without a footprint has NaN, not a made-up box."""
    assert np.isnan(m.footprint_box(None)).all() and np.isnan(m.footprint_box([])).all()


def test_open_granule_returns_arrays_and_attrs_as_published():
    """Every array and attribute equals the manifest's; nothing decoded; link kept aside."""
    href = "https://example.test/hdf4/tiny.hdf"
    store = LocalStore(str(DATA.parent))
    ds = m.open_granule(href, store=store)
    _, group = m._manifest_group(href, store)
    assert set(ds.data_vars) == set(group.array_keys())
    for name, array in group.arrays():
        np.testing.assert_array_equal(ds[name].values, array[...])
        assert ds[name].attrs == dict(array.attrs)
    assert ds.encoding["source"] == href and "source" not in ds.attrs
    np.testing.assert_array_equal(
        ds["Longitude"].values, np.arange(48, dtype="float32").reshape(6, 8) * 0.25 + 100
    )


def test_reference_shape_reads_the_first_axes():
    """Shapes come from the file; unused axes are -1."""
    href = "https://example.test/hdf4/tiny.hdf"
    assert m.reference_shape(href, "mod04", LocalStore(str(DATA.parent))) == (6, 8, -1)


def test_zarr_group_api_is_public():
    """The reader uses zarr's own opening of the manifest store (no private attributes)."""
    _, group = m._manifest_group("https://example.test/hdf4/tiny.hdf", LocalStore(str(DATA.parent)))
    assert isinstance(group, zarr.Group)


def refusing(monkeypatch, refused: dict[str, int | Exception]):
    """Reading a shape fails for hrefs containing a key of ``refused``; others read fine."""
    calls = []

    def read(href, collection, store=None):
        calls.append(href)
        for key, outcome in refused.items():
            if key in href:
                if isinstance(outcome, Exception):
                    raise outcome
                raise earthdata.EarthdataHTTPError(outcome, href)
        return (203, 135, -1)

    monkeypatch.setattr(m, "reference_shape", read)
    monkeypatch.setattr(m, "RETRY_DELAY", 0.0)
    return calls


def many(count: int, bad: str | None = None) -> list[dict]:
    """``count`` granules on 2024-06-01, five minutes apart."""
    start = pd.Timestamp("2024-06-01")
    return [entry(f"{start + pd.Timedelta(minutes=5 * i):%Y-%m-%dT%H:%M}") for i in range(count)]


def test_an_unreadable_granule_is_ledgered_and_the_day_completes(local_config, monkeypatch):
    """403 three times: recorded with status and attempts, left out, the day is complete."""
    rows = many(120)
    bad = rows[7]["producer_granule_id"].removesuffix(".hdf")
    calls = refusing(monkeypatch, {bad: 403})
    repo = local_config.icechunk_repo("test/modis_unreadable.icechunk")
    assert m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW) == 119
    assert sum(bad in c for c in calls) == m.UNREADABLE_ATTEMPTS
    ledger = m.ledgered_granules(repo, "2024-06-01")
    assert list(ledger) == [bad]
    info = ledger[bad]
    assert info["status"] == 403 and info["attempts"] == 3 and info["day"] == "2024-06-01"
    assert info["href"].endswith(f"{bad}.hdf") and info["first_seen"] == info["last_seen"]
    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert stored.sizes["time"] == 119 and bad not in stored["granule"].values
    assert m.read_ledger(repo)["2024-06-01"]["complete"] is True
    # verify reports the ledgered granule separately from missing ones
    assert m.verify_day(repo, "2024-06-01", "mod04", rows, now=NOW) == []
    assert m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW) == 0


def test_too_many_unreadable_granules_or_a_server_error_stop_the_day(local_config, monkeypatch):
    """More than 1% unreadable raises; so does any 5xx (a transient error); nothing is written."""
    rows = many(20)
    ids = [r["producer_granule_id"].removesuffix(".hdf") for r in rows]
    refusing(monkeypatch, {ids[3]: 404})  # 1 of 20 is 5%
    repo = local_config.icechunk_repo("test/modis_toomany.icechunk")
    with pytest.raises(RuntimeError, match="unreadable"):
        m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW)
    assert m.read_ledger(repo) == {} and m.ledgered_granules(repo) == {}
    refusing(monkeypatch, {ids[3]: earthdata.EarthdataTransientError("503 for x")})
    with pytest.raises(earthdata.EarthdataTransientError):
        m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW)
    assert m.read_ledger(repo) == {}


def test_a_ledgered_granule_that_turns_readable_goes_to_the_late_store(local_config, monkeypatch):
    """Still refused: attempts grow. Readable: late store row, revisions note, main untouched."""
    rows = many(120)
    bad = rows[7]["producer_granule_id"].removesuffix(".hdf")
    refusing(monkeypatch, {bad: 410})
    repo = local_config.icechunk_repo("test/modis_retry.icechunk")
    late = local_config.icechunk_repo("test/modis_retry_late.icechunk")
    m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW)
    first = m.ledgered_granules(repo)[bad]
    later = NOW + pd.Timedelta(days=1)
    assert m.retry_unreadable(repo, "mod04", late, entries_for=lambda d: rows, now=later) == 0
    second = m.ledgered_granules(repo)[bad]
    assert second["attempts"] == 6 and second["last_seen"] > first["last_seen"]
    assert second["first_seen"] == first["first_seen"]
    refusing(monkeypatch, {})  # now it serves
    assert m.retry_unreadable(repo, "mod04", late, entries_for=lambda d: rows, now=later) == 1
    assert m.ledgered_granules(repo) == {}  # resolved entries are no longer ledgered
    main = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert main.sizes["time"] == 119 and bad not in main["granule"].values
    extra = xr.open_zarr(late.readonly_session("main").store, consolidated=False)
    assert extra["granule"].values.tolist() == [bad] and int(extra["shape0"][0]) == 203
    note = m.read_ledger(repo)["2024-06-01"]
    assert note["revisions_total"] == 1 and note["revisions"][0]["added"] == 1
    assert m.retry_unreadable(repo, "mod04", late, entries_for=lambda d: rows, now=later) == 0


def ids_of(rows: list[dict]) -> list[str]:
    """Granule ids of CMR entries, as the index stores them."""
    return [r["producer_granule_id"].removesuffix(".hdf") for r in rows]


def test_the_ledger_entry_and_the_rows_land_in_one_commit(local_config, monkeypatch):
    """A failure after the rows are staged and before the commit leaves neither."""
    from planetary_datasets.providers.observations import _points

    rows = many(120)
    bad = ids_of(rows)[7]
    refusing(monkeypatch, {bad: 403})
    repo = local_config.icechunk_repo("test/modis_atomic.icechunk")

    def boom(*args, **kwargs):
        raise RuntimeError("crash between staging and commit")

    monkeypatch.setattr(_points, "write_time_markers", boom)
    with pytest.raises(RuntimeError, match="crash"):
        m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW)
    assert m.ledgered_granules(repo) == {} and m.read_ledger(repo) == {}
    assert m._last_time(repo) is None
    monkeypatch.undo()
    refusing(monkeypatch, {bad: 403})
    assert m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW) == 119
    assert list(m.ledgered_granules(repo)) == [bad]


def test_a_commit_conflict_merges_the_other_writers_entries(local_config):
    """Another writer's ledger entry committed first is kept when this write retries."""
    repo = local_config.icechunk_repo("test/modis_conflict.icechunk")
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="a").attrs["x"] = 1
    session.commit("init")

    class Racing:
        def __init__(self):
            self.raced = False

        def writable_session(self, branch):
            session = repo.writable_session(branch)
            if not self.raced:
                self.raced = True
                other = repo.writable_session(branch)
                group = zarr.open_group(other.store, mode="a")
                group.attrs[m.UNREADABLE_ATTR] = {"theirs": {"status": 403, "attempts": 3}}
                other.commit("another writer")
            return session

    info = {"href": "h", "status": 404, "attempts": 3}
    known = m._update_unreadable(
        Racing(), lambda k: m._merged(k, {"mine": info}, NOW, "2024-06-01"), "mine"
    )
    assert set(known) == {"mine", "theirs"}
    assert set(m.ledgered_granules(repo)) == {"mine", "theirs"}


def test_429_and_timeouts_are_not_ledgered_and_stop_a_new_day(local_config, monkeypatch):
    """Only 401/403/404/410 are unreadable; anything else raises as before."""
    import requests

    rows = many(5)
    bad = ids_of(rows)[1]
    for outcome in (429, requests.Timeout("slow")):
        refusing(monkeypatch, {bad: outcome})
        repo = local_config.icechunk_repo(f"test/modis_noledger_{type(outcome).__name__}.icechunk")
        with pytest.raises((earthdata.EarthdataHTTPError, requests.Timeout)):
            m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW)
        assert m.ledgered_granules(repo) == {} and m.read_ledger(repo) == {}


def test_the_one_percent_limit_counts_all_the_days_granules(local_config, monkeypatch):
    """1 of 150 passes (0.7%); 2 of 150 stops the day (1.3%); the limit is strict."""
    rows = many(150)
    ids = ids_of(rows)
    refusing(monkeypatch, {ids[3]: 403, ids[90]: 403})
    repo = local_config.icechunk_repo("test/modis_limit.icechunk")
    with pytest.raises(RuntimeError, match="unreadable"):
        m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW)
    refusing(monkeypatch, {ids[3]: 403})
    assert m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW) == 149
    href = m.ledgered_granules(repo)[ids[3]]["href"]
    assert "?" not in href and "token" not in href.lower() and href.endswith(".hdf")


def test_retry_survives_transient_errors_and_lists_each_day_once(local_config, monkeypatch):
    """A 503 on a ledgered granule keeps its entry; recovery lists the day once for all."""
    rows = many(150)
    ids = ids_of(rows)
    repo = local_config.icechunk_repo("test/modis_pass.icechunk")
    late = local_config.icechunk_repo("test/modis_pass_late.icechunk")
    # two of 150 is over the limit, so ledger them over two days' worth of runs instead
    refusing(monkeypatch, {ids[3]: 403})
    m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW)
    refusing(monkeypatch, {ids[3]: earthdata.EarthdataTransientError("503 for x")})
    later = NOW + pd.Timedelta(days=1)
    assert m.retry_unreadable(repo, "mod04", late, entries_for=lambda d: rows, now=later) == 0
    kept = m.ledgered_granules(repo)[ids[3]]
    assert kept["attempts"] == 4 and kept["last_error"] == "EarthdataTransientError"
    assert kept["status"] == 403
    listings = []
    real = m.index_day
    monkeypatch.setattr(
        m,
        "index_day",
        lambda day, collection, entries=None: listings.append(day)
        or real(day, collection, entries),
    )
    refusing(monkeypatch, {})
    assert m.retry_unreadable(repo, "mod04", late, entries_for=lambda d: rows, now=later) == 1
    assert len(listings) == 1
    changes = json_revisions(repo)
    assert any("readable again" in c for c in changes)


def json_revisions(repo) -> list[str]:
    """The ``change`` text of the store's root ``revisions``."""
    import json

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    raw = root.attrs.get("revisions", "[]")
    return [r["change"] for r in (json.loads(raw) if isinstance(raw, str) else raw)]


def test_verify_does_not_call_a_late_store_granule_missing(local_config, monkeypatch):
    """A resolved granule lives in the late store; it is neither missing nor ledgered."""
    rows = many(120)
    bad = ids_of(rows)[7]
    refusing(monkeypatch, {bad: 403})
    repo = local_config.icechunk_repo("test/modis_verify_late.icechunk")
    late = local_config.icechunk_repo("test/modis_verify_late_late.icechunk")
    m.append_day(repo, "2024-06-01", "mod04", entries=rows, now=NOW)
    assert m.verify_day(repo, "2024-06-01", "mod04", rows, now=NOW, late_repo=late) == []
    refusing(monkeypatch, {})
    later = NOW + pd.Timedelta(days=1)
    assert m.retry_unreadable(repo, "mod04", late, entries_for=lambda d: rows, now=later) == 1
    assert m.ledgered_granules(repo) == {}
    assert m.verify_day(repo, "2024-06-01", "mod04", rows, now=later, late_repo=late) == []


def period_rows(ids: list[str], start: str, extra: bool = False) -> xr.Dataset:
    """A tiny period of index rows, optionally with a variable the store lacks."""
    times = pd.date_range(start, periods=len(ids), freq="5min")
    data = {"granule": ("time", np.array(ids, dtype="<U20")), "v": ("time", np.arange(len(ids)))}
    if extra:
        data["extra"] = ("time", np.arange(len(ids)))
    return xr.Dataset(data, coords={"time": times.to_numpy("datetime64[ns]")})


def test_an_append_that_writes_nothing_is_not_recorded(local_config):
    """A variable mismatch makes the append return False: the period must not be marked done."""
    from planetary_datasets.common import period_index as pi

    repo = local_config.icechunk_repo("test/period_mismatch.icechunk")
    pi.append_period(
        repo,
        period_rows(["a", "b"], "2024-06-01"),
        "2024-06-01",
        NOW,
        "granule",
        "x",
        period_start=pd.Timestamp("2024-06-01"),
        now=NOW,
    )
    before = pi.read_ledger(repo)
    with pytest.raises(RuntimeError, match="2024-06-02.*wrote nothing"):
        pi.append_period(
            repo,
            period_rows(["c", "d"], "2024-06-02", extra=True),
            "2024-06-02",
            NOW,
            "granule",
            "x",
            period_start=pd.Timestamp("2024-06-02"),
            now=NOW,
        )
    assert pi.read_ledger(repo) == before


def test_a_raising_session_hook_commits_nothing(local_config):
    """The hook runs just before the commit: if it raises, rows and ledger stay out."""
    from planetary_datasets.common import period_index as pi

    repo = local_config.icechunk_repo("test/period_hook.icechunk")

    def hook(session):
        raise RuntimeError("hook failed")

    with pytest.raises(RuntimeError, match="hook failed"):
        pi.append_period(
            repo,
            period_rows(["a", "b"], "2024-06-01"),
            "2024-06-01",
            NOW,
            "granule",
            "x",
            period_start=pd.Timestamp("2024-06-01"),
            now=NOW,
            session_hook=hook,
        )
    assert pi.read_ledger(repo) == {} and m._last_time(repo) is None


def test_append_day_retries_a_commit_conflict_three_times(local_config, fake_shapes, monkeypatch):
    """Two conflicts are retried and the third attempt lands; a third conflict raises."""

    class Conflict(Exception):
        pass

    monkeypatch.setattr(m, "CONFLICTS", (Conflict,))
    real = m.append_period
    calls = []

    def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) <= 2:
            raise Conflict("raced")
        return real(*args, **kwargs)

    monkeypatch.setattr(m, "append_period", flaky)
    repo = local_config.icechunk_repo("test/modis_retry3.icechunk")
    assert (
        m.append_day(repo, "2024-06-01", "mod04", entries=[entry("2024-06-01T00:00")], now=NOW) == 1
    )
    assert len(calls) == 3
    calls.clear()
    monkeypatch.setattr(
        m, "append_period", lambda *a, **k: calls.append(1) or (_ for _ in ()).throw(Conflict("x"))
    )
    repo2 = local_config.icechunk_repo("test/modis_retry3b.icechunk")
    with pytest.raises(Conflict):
        m.append_day(repo2, "2024-06-01", "mod04", entries=[entry("2024-06-01T00:00")], now=NOW)
    assert len(calls) == 3


def write_viirs(directory: pathlib.Path) -> pathlib.Path:
    """A tiny VIIRS-style netCDF4 granule: ``Latitude`` at the root and the AERDT groups."""
    import h5py

    directory.mkdir()
    path = directory / "tiny.nc"
    latitude = np.arange(24, dtype="float32").reshape(4, 6) * 0.5
    with h5py.File(path, "w") as f:
        f.create_dataset("Latitude", data=latitude, chunks=(2, 3))
        f.create_dataset("geolocation_data/latitude", data=latitude, chunks=(2, 3))
        f.create_dataset("geophysical_data/aod", data=latitude + 1, chunks=(2, 3))
    return path


def test_viirs_collections_are_indexed_like_modis():
    """Each platform of AERDB and AERDT has its own index store, link suffix and reference."""
    for product, reference in (("aerdb", "Latitude"), ("aerdt", "geolocation_data/latitude")):
        for platform in ("snpp", "noaa20", "noaa21"):
            key = f"{product}_{platform}"
            short, version, prefix, first, ref = m.COLLECTIONS[key]
            assert short == f"{product.upper()}_L2_VIIRS_{platform.upper()}" and version == "2.1"
            assert prefix == f"bkr/polar/viirs_{key}_index.icechunk"
            assert ref == reference and m.SUFFIXES[key] == ".nc" and pd.Timestamp(first)
            assert m.attrs_for(key)["doi"] == f"10.5067/VIIRS/{short}.021"
    assert "mod04" not in m.SUFFIXES


def test_deep_blue_version_2_is_its_own_store_and_snpp_21_starts_when_cmr_does():
    """v2 and v2.1 are separate stores and cross-referenced; v2.1 SNPP starts 2026-06-12."""
    assert m.COLLECTIONS["aerdb_snpp"][3] == "2026-06-12"
    assert m.COLLECTIONS["aerdb_noaa20"][3] == "2018-01-05"
    for platform, first in (("snpp", "2012-03-04"), ("noaa20", "2018-02-17")):
        short, version, prefix, day, ref = m.COLLECTIONS[f"aerdb_{platform}_v2"]
        assert version == "2" and day == first and ref == "Latitude"
        assert prefix == f"bkr/polar/viirs_aerdb_{platform}_v2_index.icechunk"
        assert prefix != m.COLLECTIONS[f"aerdb_{platform}"][2]
        assert m.SUFFIXES[f"aerdb_{platform}_v2"] == ".nc"
        v2, v21 = m.attrs_for(f"aerdb_{platform}_v2"), m.attrs_for(f"aerdb_{platform}")
        assert v2["doi"] == f"10.5067/VIIRS/{short}.002" and v21["doi"].endswith(".021")
        assert v2["collection"].endswith("v2") and v21["collection"].endswith("v2.1")
        assert m.COLLECTIONS[f"aerdb_{platform}"][2] in v2["other_version"]
        assert prefix in v21["other_version"]
    assert "other_version" not in m.attrs_for("aerdt_snpp")
    assert "other_version" not in m.attrs_for("mod04")


def test_viirs_index_rows_use_the_nc_suffix():
    """The granule name drops ``.nc`` and the href is the https ``.nc`` link."""
    stem = "AERDB_L2_VIIRS_SNPP.A2024153.0000.021.2024153123456"
    cmr_entry = {
        "producer_granule_id": f"{stem}.nc",
        "time_start": "2024-06-01T00:00:00.000Z",
        "time_end": "2024-06-01T00:06:00.000Z",
        "granule_size": "30",
        "polygons": [["10 20 10 30 20 30 20 20 10 20"]],
        "links": [
            {"href": f"{HOST}/AERDB_L2_VIIRS_SNPP/{stem}.nc", "rel": "x/data#"},
            {"href": f"{HOST}/AERDB_L2_VIIRS_SNPP/{stem}.nc.md5", "rel": "x/data#"},
        ],
    }
    ds = m.index_day(pd.Timestamp("2024-06-01"), "aerdb_snpp", entries=[cmr_entry])
    assert ds.granule.values[0] == stem
    assert ds.href.values[0] == f"{HOST}/AERDB_L2_VIIRS_SNPP/{stem}.nc"


@pytest.mark.parametrize(
    ("collection", "group"),
    [("aerdb_snpp", None), ("aerdt_noaa20", "geolocation_data")],
)
def test_viirs_shape_and_reader(tmp_path, collection, group):
    """Shapes and arrays of a netCDF4 granule come through the HDF5 parser by byte range."""
    write_viirs(tmp_path / "nc")
    href = "https://example.test/nc/tiny.nc"
    store = LocalStore(str(tmp_path))
    assert m.reference_shape(href, collection, store) == (4, 6, -1)
    ds = m.open_granule(href, store=store, group=group)
    name = "latitude" if group else "Latitude"
    np.testing.assert_array_equal(
        ds[name].values, np.arange(24, dtype="float32").reshape(4, 6) * 0.5
    )


def test_a_conflict_retry_recomputes_revisions(local_config, fake_shapes, monkeypatch):
    """After a commit conflict the retry passes the revisions stored by the winning writer."""
    import icechunk

    repo = local_config.icechunk_repo("test/mod_rev.icechunk")
    m.append_day(repo, "2024-06-01", "mod04", entries=[entry("2024-06-01T00:00")], now=NOW)
    seen: list = []
    real = m.append_period
    state = {"calls": 0}

    def fake(repo_, ds, *args, **kwargs):
        seen.append(list(ds.attrs.get("revisions", [])))
        state["calls"] += 1
        if state["calls"] == 1:
            monkeypatch.setattr(
                m,
                "_stored_group",
                lambda r: type(
                    "G",
                    (),
                    {
                        "attrs": {"revisions": [{"note": "winner"}]},
                        "__contains__": lambda s, n: False,
                    },
                )(),
            )
            raise icechunk.ConflictError("conflict")
        return real(repo_, ds, *args, **kwargs)

    monkeypatch.setattr(m, "append_period", fake)
    m.append_day(repo, "2024-06-02", "mod04", entries=[entry("2024-06-02T00:00")], now=NOW)
    assert seen[0] != seen[1] and seen[1] == [{"note": "winner"}]

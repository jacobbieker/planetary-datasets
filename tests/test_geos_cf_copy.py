"""The GEOS-CF v2 forecast copier, against a local tree laid out like the NCCS portal."""

import datetime as dt

import numpy as np
import pandas as pd
import pytest
import requests
import xarray as xr
import zarr

from planetary_datasets.providers import geos_cf_copy as c
from planetary_datasets.providers.virtualized.geos_cf import Collection, Portal

LAT = np.linspace(-90, 90, 4)
LON = np.linspace(-180, 135, 6)
MET = "met_tavg_1hr_glo_L1440x721_slv"
GHG = "ghg_inst_3hr_glo_L1440x721_v72"
SAT = "sat_inst_1hr_glo_L1440x721_v72"
AQC = "aqc_tavg_1hr_glo_L1440x721_slv"
FIRST = dt.date(2026, 12, 20)
NOW = dt.datetime(2026, 12, 26, 12)


def write(root, collection, day, lead_minutes, seed, levels=None, packed=False):
    """One forecast file of the 09Z run of ``day``, ``lead_minutes`` after its start.

    ``packed`` stores the variable as int16 with a scale, an offset and a fill value, one
    cell being the fill value.
    """
    init = pd.Timestamp(day) + pd.Timedelta(hours=9)
    valid = init + pd.Timedelta(minutes=lead_minutes)
    directory = root / "v2/fcst" / f"Y{day:%Y}/M{day:%m}/D{day:%d}"
    directory.mkdir(parents=True, exist_ok=True)
    name = f"GEOS.cf.fcst.{collection}.{init:%Y%m%d_%H}z+{valid:%Y%m%d_%H%M}z.R0.nc4"
    if levels is None:
        levels = 1 if collection.endswith("slv") else 3
    shape = (1, levels, LAT.size, LON.size)
    values = np.full(shape, 250.0 + seed, np.float32)
    encoding = {"T": {"_FillValue": np.float32(1e15)}}
    if packed:
        values[0, 0, 0, 0] = np.nan
        encoding = {
            "T": {
                "dtype": "int16",
                "scale_factor": 0.01,
                "add_offset": 200.0,
                "_FillValue": np.int16(-32767),
            }
        }
    ds = xr.Dataset(
        {"T": (("time", "lev", "lat", "lon"), values)},
        coords={
            "time": ("time", [0.0], {"units": f"minutes since {valid:%Y-%m-%d %H:%M:%S}"}),
            "lev": ("lev", np.arange(levels, 0, -1, dtype="float64")),
            "lat": ("lat", LAT),
            "lon": ("lon", LON),
        },
    )
    ds["T"].attrs.update(long_name="air_temperature", units="K")
    ds.to_netcdf(directory / name, engine="netcdf4", encoding=encoding)


def bridge(root, collection, day, interval, offset=None, **kwargs):
    """The full bridge of a run (leads up to 24 h), plus one lead beyond it."""
    leads = list(range(offset or interval, 24 * 60 + 1, interval))
    for i, lead in enumerate(leads):
        write(root, collection, day, lead, float(i), **kwargs)
    write(root, collection, day, 24 * 60 + interval, -1.0, **kwargs)
    return len(leads)


@pytest.fixture
def portal(tmp_path):
    """A local directory laid out like the portal, and a Portal over it."""
    root = tmp_path / "geos-cf"
    root.mkdir()
    return root, Portal(f"file://{root}")


@pytest.fixture
def repo(local_config):
    """A copy store whose dense axis starts on FIRST."""
    return c.open_repo(first_day=FIRST)


def group_of(repo, name="met_tavg_1hr_slv"):
    """A group of the copy store, read-only."""
    return zarr.open_group(repo.readonly_session("main").store, path=name, mode="r")


def test_a_bridge_is_leads_after_the_run_up_to_24_hours():
    """A bridge is leads after the run up to 24 hours."""
    assert len(c.expected_steps(Collection(c.STREAM, MET))) == 24
    assert len(c.expected_steps(Collection(c.STREAM, GHG))) == 8
    assert len(c.expected_steps(Collection(c.STREAM, "htf_inst_15mn_glo_L1440x721_slv"))) == 96


def test_aqc_stays_a_reference():
    """The aqc collection is not copied."""
    assert not c.wanted(AQC) and c.wanted(MET) and c.wanted(SAT)


def test_a_run_is_copied_once_with_ledger_attrs_and_a_verified_readback(portal, repo, tmp_path):
    """A run is copied within the bridge, verified, described, and not copied again."""
    root, p = portal
    bridge(root, MET, FIRST, 60, offset=30)
    today = dt.date(2026, 12, 21)
    stats = c.run(p, repo, tmp_path / "s", today=today, now=NOW)
    assert stats["copied"] == 1 and stats["failed"] == 0
    group = group_of(repo)
    ds = xr.open_zarr(
        repo.readonly_session("main").store, group="met_tavg_1hr_slv", consolidated=False
    )
    assert ds.sizes["step"] == 24 and ds.sizes["init_time"] == 2
    assert ds["temperature"].attrs["source_name"] == "T"
    assert ds["temperature"].isel(init_time=0, step=3).values.mean() == 253.0
    assert ds["valid_time"].isel(init_time=0, step=0).values == np.datetime64("2026-12-20T09:30")
    entry = group.attrs[c.COPIED_ATTR]["20261220_09z"]
    assert entry["complete"] and len(entry["leads"]) == 24
    assert all(lead["verified"] and lead["bytes"] > 0 for lead in entry["leads"].values())
    assert "GEOS-CF v1.0" in group.attrs["citation"] and "GMAO" in group.attrs["license"]
    assert (
        group.attrs["copy_date_first"]
        and "GEOS.cf.fcst.met_tavg" in group.attrs["source_url_pattern"]
    )
    rootattrs = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs
    assert rootattrs["era"] == "copy" and rootattrs["citation"]
    assert c.run(p, repo, tmp_path / "s", today=today, now=NOW)["copied"] == 0


def test_catch_up_out_of_order_and_an_expired_day_keep_a_dense_monotonic_axis(
    portal, repo, tmp_path
):
    """Days copied out of order land in their own rows; an expired day stays fill."""
    root, p = portal
    for day in (FIRST + dt.timedelta(days=2), FIRST + dt.timedelta(days=3)):
        bridge(root, MET, day, 60, offset=30)
    c.run(p, repo, tmp_path / "s", today=FIRST + dt.timedelta(days=3), now=NOW)
    # The older day appears later (a catch-up); day 1 never does.
    bridge(root, MET, FIRST, 60, offset=30)
    c.run(p, repo, tmp_path / "s", today=FIRST + dt.timedelta(days=5), now=NOW)
    group = group_of(repo)
    init = group["init_time"][:]
    assert len(init) == 6 and (np.diff(init) == 86400).all()
    ledger = group.attrs[c.COPIED_ATTR]
    assert set(ledger) == {"20261220_09z", "20261222_09z", "20261223_09z"}
    temp = group["temperature"]
    fill = temp.fill_value
    for row, written in enumerate([True, False, True, True, False, False]):
        got = (temp[row, 0] != fill).any()
        assert bool(got) == written, row
    assert temp[0, 5, 0, 0] == 255.0 and temp[2, 5, 0, 0] == 255.0


def test_a_run_is_written_a_few_files_and_levels_at_a_time(portal, repo, tmp_path, monkeypatch):
    """No write is bigger than LEVEL_CHUNK levels of one field, and a batch is bounded."""
    root, p = portal
    bridge(root, SAT, FIRST, 60, levels=9)
    sizes = []
    real = c.write_field
    monkeypatch.setattr(c, "write_field", lambda a, i, v: (sizes.append(v.size), real(a, i, v)))
    on_disk = []
    real_write = c._write_file

    def spy(group, collection, path, *args):
        on_disk.append(len(list(path.parent.iterdir())))
        return real_write(group, collection, path, *args)

    monkeypatch.setattr(c, "_write_file", spy)
    c.run(p, repo, tmp_path / "s", today=FIRST, now=NOW)
    assert max(sizes) <= c.LEVEL_CHUNK * LAT.size * LON.size
    assert len(sizes) > 24  # 9 levels in 3 pieces per lead, not a whole run in one
    assert max(on_disk) <= c.BATCH_FILES
    assert group_of(repo, "sat_inst_1hr_v72").attrs[c.COPIED_ATTR]["20261220_09z"]["complete"]


def test_packed_integers_and_fill_values_are_stored_as_they_are(portal, repo, tmp_path):
    """int16 stays int16 with its scale, offset and fill; a missing lead reads as the fill."""
    root, p = portal
    leads = list(range(30, 24 * 60 + 1, 60))
    for i, lead in enumerate(leads):
        if lead != 90:
            write(root, MET, FIRST, lead, float(i), packed=True)
    c.run(p, repo, tmp_path / "s", today=FIRST, now=NOW)
    group = group_of(repo)
    temp = group["temperature"]
    assert temp.dtype == np.int16 and temp.fill_value == -32767
    assert temp.attrs["scale_factor"] == 0.01 and temp.attrs["add_offset"] == 200.0
    assert temp[0, 0, 0, 0] == -32767  # the source's own fill cell, unmasked
    assert temp[0, 0, 0, 1] == int(round((250.0 - 200.0) / 0.01))
    assert (temp[0, 1] == -32767).all()  # the lead the portal lacks
    entry = group.attrs[c.COPIED_ATTR]["20261220_09z"]
    assert entry["lost_leads"] == [90] and entry["complete"]
    assert all(lead["verified"] for lead in entry["leads"].values())


def test_a_run_is_unavailable_only_after_two_separate_passes(portal, repo, tmp_path):
    """Two passes at least 6 hours apart on a trusted page; 404s and empty pages are unknown."""
    root, p = portal
    day = FIRST
    # The day page lists another collection only: a trusted page without the run.
    write(root, AQC, day, 30, 0.0)
    today = day + dt.timedelta(days=3)
    t0 = dt.datetime(2026, 12, 23, 6)

    def ledger():
        attrs = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs
        return attrs.get(c.UNAVAILABLE_ATTR, {}), attrs.get(c.SIGHTINGS_ATTR, {})

    c.run(p, repo, tmp_path / "s", today=today, now=t0)
    unavailable, sightings = ledger()
    assert MET not in unavailable and "20261220_09z" in sightings[MET]
    c.run(p, repo, tmp_path / "s", today=today, now=t0 + dt.timedelta(hours=2))
    assert MET not in ledger()[0]
    c.run(p, repo, tmp_path / "s", today=today, now=t0 + dt.timedelta(hours=7))
    unavailable, _ = ledger()
    entry = unavailable[MET]["20261220_09z"]
    assert entry["leads_lost"] == 24 and len(entry["sightings"]) == 2


def test_missing_pages_and_empty_pages_are_unknown_not_absent(portal, repo, tmp_path):
    """No directory, or an empty one, never makes a run absent."""
    root, p = portal
    today = FIRST + dt.timedelta(days=3)
    for hours in (0, 7, 14):  # no month page at all: a 404
        c.run(p, repo, tmp_path / "s", today=today, now=NOW + dt.timedelta(hours=hours))
    attrs = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs
    assert not attrs.get(c.UNAVAILABLE_ATTR) and not attrs.get(c.SIGHTINGS_ATTR)
    (root / "v2/fcst/Y2026/M12/D20").mkdir(parents=True)  # an empty day index
    for hours in (21, 28):
        c.run(p, repo, tmp_path / "s", today=today, now=NOW + dt.timedelta(hours=hours))
    attrs = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs
    assert "20261220_09z" not in str(attrs.get(c.SIGHTINGS_ATTR, {}))


def test_a_run_that_reappears_is_retracted_with_a_revision(portal, repo, tmp_path):
    """A run recorded unavailable that the portal lists again is taken out and logged."""
    root, p = portal
    write(root, AQC, FIRST, 30, 0.0)
    today = FIRST + dt.timedelta(days=3)
    t0 = dt.datetime(2026, 12, 23, 6)
    for hours in (0, 7):
        c.run(p, repo, tmp_path / "s", today=today, now=t0 + dt.timedelta(hours=hours))
    rootgroup = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert "20261220_09z" in rootgroup.attrs[c.UNAVAILABLE_ATTR][MET]
    bridge(root, MET, FIRST, 60, offset=30)
    stats = c.run(p, repo, tmp_path / "s", today=today, now=t0 + dt.timedelta(hours=9))
    assert stats["expiry"]["retracted"] == 1
    rootgroup = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert "20261220_09z" not in rootgroup.attrs[c.UNAVAILABLE_ATTR].get(MET, {})
    assert "retracted" in rootgroup.attrs["revisions"]
    assert group_of(repo).attrs[c.COPIED_ATTR]["20261220_09z"]["complete"]


def test_large_collections_wait_for_the_budget_but_small_ones_never_do(portal, repo, tmp_path):
    """With no time left, tier 0 is copied and the large collections are skipped."""
    root, p = portal
    bridge(root, MET, FIRST, 60, offset=30)
    bridge(root, SAT, FIRST, 60)
    stats = c.run(p, repo, tmp_path / "s", today=FIRST, now=NOW, budget=-1)
    assert stats["copied"] == 1 and stats["skipped"] == 1
    assert c.copied(repo, "sat_inst_1hr_v72") == {}
    assert c.run(p, repo, tmp_path / "s", today=FIRST, now=NOW)["copied"] == 1


def test_tiers_rank_small_collections_first():
    """Small collections first, then met_inst, chm_inst and sat_inst."""
    assert (
        c.TIERS[SAT]
        > c.TIERS["chm_inst_1hr_glo_L1440x721_v72"]
        > c.TIERS["met_inst_1hr_glo_L1440x721_p23"]
        > c.TIERS[MET]
        == 0
    )


class Reply:
    """A scripted HTTP reply."""

    def __init__(self, status=200, body=b"", headers=None, declared=None):
        """A reply with ``status``; ``declared`` overrides the Content-Length."""
        self.status_code = status
        self.body = body
        self.headers = dict(headers or {})
        if status == 200:
            self.headers.setdefault(
                "Content-Length", str(len(body) if declared is None else declared)
            )
        self.ok = status < 400
        self.text = ""

    def iter_content(self, size):
        """The body in one block."""
        yield self.body

    def close(self):
        """Nothing to release."""
        pass

    def __enter__(self):
        """Context entry."""
        return self

    def __exit__(self, *exc):
        """Context exit."""
        return False


class Session:
    """A scripted requests session: replies in order, an exception is raised."""

    def __init__(self, replies, head=None):
        """Replies for GET in order, and the reply to HEAD."""
        self.replies = list(replies)
        self.head_reply = head
        self.headers = {}
        self.gets = 0

    def head(self, url, **kwargs):
        """The HEAD reply."""
        return self.head_reply or Reply(200, headers={"Content-Length": "4"})

    def get(self, url, **kwargs):
        """The next scripted reply, or raise it."""
        self.gets += 1
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


def test_downloads_retry_with_backoff_and_honour_retry_after(tmp_path):
    """429, 5xx and timeouts retry; Retry-After sets the pause; the body is checked."""
    slept = []
    session = Session(
        [
            Reply(503),
            Reply(429, headers={"Retry-After": "120"}),
            requests.ConnectionError("no status"),
            Reply(200, b"abcd"),
        ]
    )
    size = c.fetch("https://x/f.nc4", tmp_path / "f", session=session, sleep=slept.append)
    assert size == 4 and len(slept) == 3 and slept[1] >= 120
    assert all(s <= c.BACKOFF_CAP for s in slept)


def test_a_truncated_body_is_retried_and_tries_are_limited(tmp_path):
    """A short body is retried; after MAX_TRIES the download fails."""
    slept = []
    session = Session([Reply(200, b"ab", declared=4), Reply(200, b"abcd")])
    assert c.fetch("https://x/f", tmp_path / "f", session=session, sleep=slept.append) == 4
    always = Session([Reply(503) for _ in range(40)])
    with pytest.raises(OSError):
        c.fetch("https://x/g", tmp_path / "g", session=always, sleep=slept.append)
    assert always.gets <= c.MAX_TRIES * c.MAX_TRIES
    with pytest.raises(FileNotFoundError):
        c.fetch("https://x/h", tmp_path / "h", session=Session([Reply(404)]), sleep=slept.append)


def test_a_size_that_differs_from_head_is_a_truncation(tmp_path):
    """The body must match the size a HEAD reports."""
    session = Session(
        [Reply(200, b"abc", declared=3), Reply(200, b"abcd")],
        head=Reply(200, headers={"Content-Length": "4"}),
    )
    assert c.fetch("https://x/f", tmp_path / "f", session=session, sleep=lambda s: None) == 4

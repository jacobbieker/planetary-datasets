"""The GEOS-CF v2 forecast copier, against a local tree laid out like the NCCS portal."""

import datetime as dt
import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers import geos_cf_copy as c
from planetary_datasets.providers.virtualized.geos_cf import Collection, Portal

LAT = np.linspace(-90, 90, 4)
LON = np.linspace(-180, 135, 6)
MET = "met_tavg_1hr_glo_L1440x721_slv"
GHG = "ghg_inst_3hr_glo_L1440x721_v72"
SAT = "sat_inst_1hr_glo_L1440x721_v72"


def write(root: pathlib.Path, collection: str, day: dt.date, lead_minutes: int, seed: float):
    """One forecast file of the 09Z run of ``day``, ``lead_minutes`` after its start."""
    init = pd.Timestamp(day) + pd.Timedelta(hours=9)
    valid = init + pd.Timedelta(minutes=lead_minutes)
    directory = root / "v2/fcst" / f"Y{day:%Y}/M{day:%m}/D{day:%d}"
    directory.mkdir(parents=True, exist_ok=True)
    name = f"GEOS.cf.fcst.{collection}.{init:%Y%m%d_%H}z+{valid:%Y%m%d_%H%M}z.R0.nc4"
    levels = 1 if collection.endswith("slv") else 3
    shape = (1, levels, LAT.size, LON.size)
    ds = xr.Dataset(
        {"T": (("time", "lev", "lat", "lon"), np.full(shape, seed, np.float32))},
        coords={
            "time": ("time", [0.0], {"units": f"minutes since {valid:%Y-%m-%d %H:%M:%S}"}),
            "lev": ("lev", np.arange(levels, 0, -1, dtype="float64")),
            "lat": ("lat", LAT),
            "lon": ("lon", LON),
        },
    )
    ds["T"].attrs.update(long_name="air_temperature", units="K")
    ds.to_netcdf(directory / name, engine="netcdf4")


def bridge(root, collection, day, interval, offset=0):
    """The full bridge of a run: leads within 24 h, ``interval`` minutes apart."""
    leads = range(offset or interval, 24 * 60 + 1, interval)
    for i, lead in enumerate(leads):
        write(root, collection, day, lead, float(i))
    # A lead beyond the bridge, which must not be copied.
    write(root, collection, day, 24 * 60 + interval, -1.0)
    return len(list(leads))


@pytest.fixture
def portal(tmp_path):
    """A local directory laid out like the portal, and a Portal over it."""
    root = tmp_path / "geos-cf"
    root.mkdir()
    return root, Portal(f"file://{root}")


def test_a_bridge_is_leads_after_the_run_up_to_24_hours():
    """A bridge is leads after the run up to 24 hours."""
    met = Collection(c.STREAM, MET)
    assert len(c.expected_steps(met)) == 24
    assert len(c.expected_steps(Collection(c.STREAM, GHG))) == 8
    assert len(c.expected_steps(Collection(c.STREAM, "htf_inst_15mn_glo_L1440x721_slv"))) == 96


def test_aqc_and_unknown_collections_are_not_copied():
    """Aqc stays a reference."""
    assert not c.wanted("aqc_tavg_1hr_glo_L1440x721_slv")
    assert c.wanted(MET) and c.wanted(SAT)


def test_a_run_is_copied_once_with_its_ledger_and_renamed_variables(portal, local_config, tmp_path):
    """A run is copied whole, within the bridge, and not again."""
    root, p = portal
    day = dt.date(2026, 12, 20)
    bridge(root, MET, day, 60, offset=30)
    repo = c.open_repo()
    scratch = tmp_path / "scratch"
    today = dt.date(2026, 12, 21)
    stats = c.run(p, repo, scratch, since=day, today=today)
    assert stats["copied"] == 1 and stats["failed"] == 0
    store = repo.readonly_session("main").store
    ds = xr.open_zarr(store, group="met_tavg_1hr_slv", consolidated=False)
    assert ds.sizes["step"] == 24 and ds.sizes["init_time"] == 1
    assert "temperature" in ds and ds["temperature"].attrs["source_name"] == "T"
    assert ds["temperature"].isel(init_time=0, step=3).values.mean() == 3.0
    assert not np.isnan(ds["temperature"].values).any()
    assert ds["valid_time"].isel(init_time=0, step=0).values == np.datetime64("2026-12-20T09:30")
    root_attrs = zarr.open_group(store, mode="r").attrs
    assert root_attrs["era"] == "copy"
    ledger = zarr.open_group(store, path="met_tavg_1hr_slv", mode="r").attrs[c.COPIED_ATTR]
    assert ledger["20261220_09z"]["files"] == 24 and ledger["20261220_09z"]["bytes"] > 0
    assert c.run(p, repo, scratch, since=day, today=today)["copied"] == 0


def test_a_second_run_appends_on_init_time(portal, local_config, tmp_path):
    """A second run appends along init_time."""
    root, p = portal
    for d in (20, 21):
        bridge(root, MET, dt.date(2026, 12, d), 60, offset=30)
    repo = c.open_repo()
    c.run(p, repo, tmp_path / "s", since=dt.date(2026, 12, 20), today=dt.date(2026, 12, 22))
    ds = xr.open_zarr(
        repo.readonly_session("main").store, group="met_tavg_1hr_slv", consolidated=False
    )
    assert list(ds["init_time"].values) == [
        np.datetime64("2026-12-20T09:00"),
        np.datetime64("2026-12-21T09:00"),
    ]


def test_a_partial_run_is_copied_with_its_missing_leads_logged(portal, local_config, tmp_path):
    """A run the portal has deleted in part is copied as far as it goes, losses recorded."""
    root, p = portal
    day = dt.date(2026, 12, 20)
    bridge(root, MET, day, 60, offset=30)
    for f in sorted((root / "v2/fcst/Y2026/M12/D20").glob("*0930z*"))[:0]:
        f.unlink()
    victims = [f for f in (root / "v2/fcst/Y2026/M12/D20").iterdir() if "+20261220_1030z" in f.name]
    for f in victims:
        f.unlink()
    repo = c.open_repo()
    c.run(p, repo, tmp_path / "s", since=day, today=dt.date(2026, 12, 21))
    store = repo.readonly_session("main").store
    ledger = zarr.open_group(store, path="met_tavg_1hr_slv", mode="r").attrs[c.COPIED_ATTR]
    entry = ledger["20261220_09z"]
    assert entry["files"] == 23 and entry["missing_leads"] == ["0 days 01:30:00"]
    ds = xr.open_zarr(store, group="met_tavg_1hr_slv", consolidated=False)
    assert np.isnan(ds["temperature"].isel(init_time=0, step=1).values).all()


def test_runs_gone_before_copying_go_to_the_unavailable_ledger(portal, local_config, tmp_path):
    """Runs the portal no longer lists are recorded, not silently dropped."""
    root, p = portal
    bridge(root, MET, dt.date(2026, 12, 14), 60, offset=30)
    repo = c.open_repo()
    c.run(p, repo, tmp_path / "s", since=dt.date(2026, 12, 12), today=dt.date(2026, 12, 20))
    ledger = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs[
        c.UNAVAILABLE_ATTR
    ]
    gone = ledger[MET]
    assert "20261212_09z" in gone and "20261213_09z" in gone and "20261214_09z" not in gone
    assert gone["20261212_09z"]["leads_lost"] == 24
    # The same pass again records nothing new.
    again = c.plan(p, dt.date(2026, 12, 12), dt.date(2026, 12, 20))[1]
    assert c.record_unavailable(repo, again) == 0


def test_large_collections_wait_for_the_budget_but_small_ones_never_do(
    portal, local_config, tmp_path
):
    """With no time left, tier 0 is copied and the large collections are skipped."""
    root, p = portal
    day = dt.date(2026, 12, 20)
    bridge(root, MET, day, 60, offset=30)
    bridge(root, SAT, day, 60)
    repo = c.open_repo()
    stats = c.run(p, repo, tmp_path / "s", since=day, today=dt.date(2026, 12, 21), budget=-1)
    assert stats["copied"] == 1 and stats["skipped"] == 1
    assert c.copied(repo, "sat_inst_1hr_v72") == {}
    assert c.run(p, repo, tmp_path / "s", since=day, today=dt.date(2026, 12, 21))["copied"] == 1
    assert len(c.copied(repo, "sat_inst_1hr_v72")) == 1


def test_tasks_go_by_tier_then_oldest_run():
    """Tasks go small collections first, then oldest runs first."""
    tiers = sorted(c.TIERS.items(), key=lambda kv: kv[1])
    assert [t for _, t in tiers] == sorted(t for _, t in tiers)
    assert (
        c.TIERS[SAT]
        > c.TIERS["chm_inst_1hr_glo_L1440x721_v72"]
        > c.TIERS["met_inst_1hr_glo_L1440x721_p23"]
        > c.TIERS[MET]
        == 0
    )

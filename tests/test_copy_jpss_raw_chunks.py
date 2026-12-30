"""Copying JPSS granules into their group as stored chunk bytes.

The old VIIRS stores are rebuilt as the old rolling providers wrote them (see
``test_copy_jpss_history``), the group is started by the lane's own writer, and the copy
must give the same rows the decoding copy would. Every store is local.
"""

from __future__ import annotations

import importlib.util
import pathlib
import sys

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr
from test_copy_jpss_history import HOUR, old_overrides, stored, to_old_layout
from test_jpss_rolling import small_granules, write_granule  # noqa: F401 - fixture

from planetary_datasets.common.store import write_to_icechunk
from planetary_datasets.providers.polar.jpss_viirs import JpssViirsMbandProvider

spec = importlib.util.spec_from_file_location(
    "copy_jpss_raw_chunks",
    pathlib.Path(__file__).resolve().parents[1] / "scripts/copy_jpss_raw_chunks.py",
)
tool = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = tool
spec.loader.exec_module(tool)


@pytest.fixture(autouse=True)
def _dirs(tmp_path):
    for name in ("n20", "n21", "lane"):
        (tmp_path / name).mkdir()


@pytest.fixture
def old_viirs(local_config, small_granules, tmp_path):  # noqa: F811
    """Old n20/n21 stores with two granules each, and a group holding one lane granule."""
    provider = JpssViirsMbandProvider(config=local_config)
    for sat, code in (("n20", "j01"), ("n21", "j02")):
        repo = local_config.icechunk_repo(f"bkr/polar/jpss_viirs_mband_{sat}.icechunk")
        for minutes in (10, 70):
            start = HOUR + pd.Timedelta(minutes, "min")
            files = write_granule(tmp_path / sat, start, sat=code)
            ds = provider.process(files, start.floor("h"))
            # Rounded as the old rolling providers' writer rounded it, like the group.
            rounded = provider.prepare_for_write(ds)
            overrides = old_overrides(provider, ds)
            # Chunked unlike the group, as in the real old stores: copied by value.
            overrides["orbit_number"] = {**overrides.get("orbit_number", {}), "chunks": (3,)}
            assert write_to_icechunk(repo, to_old_layout(rounded), encoding_overrides=overrides)
    lane_start = HOUR + pd.Timedelta(5, "h")
    lane = provider.process(write_granule(tmp_path / "lane", lane_start, sat="j01"), lane_start)
    assert provider.write_to_icechunk(provider.get_icechunk_repo(), lane)
    return local_config


def test_rows_are_copied_as_chunk_bytes_with_rebuilt_granule_fields(old_viirs):
    """Old rows land after the lane's, sorted by id, with identical values."""
    copier = tool.RawCopier("viirs_mband", HOUR, HOUR + pd.Timedelta(3, "h"), slice_hours=1)
    source = copier.sources[0]
    assert "M15_brightness_temperature" in source.plan.raw
    assert "orbit_number" in source.plan.values

    totals = copier.run()
    assert totals.copied == 4
    assert totals.chunks == 4 * len(source.plan.raw) - totals.empty_chunks

    out = stored(JpssViirsMbandProvider())
    ids = [str(g) for g in out["granule"].values]
    assert ids == [
        "2026-07-20T17:00:00.0_n20",
        "2026-07-20T12:10:00.0_n20",
        "2026-07-20T12:10:00.0_n21",
        "2026-07-20T13:10:00.0_n20",
        "2026-07-20T13:10:00.0_n21",
    ]
    assert list(out["platform_name"].values[1:3]) == ["NOAA-20", "NOAA-21"]
    # The granule axis keeps the chunking it was created with.
    assert out["granule"].encoding["chunks"] == (32768,)

    config = old_viirs
    old = xr.open_zarr(
        config.icechunk_repo("bkr/polar/jpss_viirs_mband_n21.icechunk")
        .readonly_session("main")
        .store,
        consolidated=False,
    )
    got = out.sel(granule="2026-07-20T13:10:00.0_n21")
    want = old.isel(time=1)
    for name in ("M15_brightness_temperature", "latitude", "orbit_number"):
        np.testing.assert_array_equal(got[name].values, want[name].values)
    assert got["start_time"].values == want["start_time"].values
    mid = want["start_time"].values + (want["end_time"].values - want["start_time"].values) / 2
    assert abs(got["time"].values - mid) < np.timedelta64(1, "us")

    # Raw packed counts are byte-for-byte the old ones.
    new_group = zarr.open_group(
        JpssViirsMbandProvider().get_icechunk_repo().readonly_session("main").store, mode="r"
    )
    old_group = zarr.open_group(
        config.icechunk_repo("bkr/polar/jpss_viirs_mband_n21.icechunk")
        .readonly_session("main")
        .store,
        mode="r",
    )
    np.testing.assert_array_equal(
        new_group["viirs_mband/M15_brightness_temperature"][4],
        old_group["M15_brightness_temperature"][1],
    )


def test_rerun_copies_nothing(old_viirs):
    """A second run finds every id already present."""
    end = HOUR + pd.Timedelta(3, "h")
    assert tool.RawCopier("viirs_mband", HOUR, end).run().copied == 4
    again = tool.RawCopier("viirs_mband", HOUR, end).run()
    assert again.copied == 0
    assert again.present == 4
    assert stored(JpssViirsMbandProvider()).sizes["granule"] == 5


def test_dry_run_writes_nothing(old_viirs):
    """A dry run counts the rows and leaves the group alone."""
    totals = tool.RawCopier("viirs_mband", HOUR, HOUR + pd.Timedelta(3, "h")).run(dry_run=True)
    assert totals.copied == 4
    assert stored(JpssViirsMbandProvider()).sizes["granule"] == 1


def test_a_differently_packed_array_is_refused(old_viirs):
    """Bytes packed with other attributes would decode wrongly, so nothing runs."""
    repo = old_viirs.icechunk_repo("bkr/polar/jpss_viirs_mband_n20.icechunk")
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+")["M15_brightness_temperature"].attrs[
        "scale_factor"
    ] = 0.5
    session.commit("change packing")
    with pytest.raises(tool.MigrationError, match="M15_brightness_temperature"):
        tool.RawCopier("viirs_mband", HOUR, HOUR + pd.Timedelta(3, "h"))


def test_level_free_codecs_compare_equal():
    """Compression levels are ignored, other codec settings are not."""
    a = [{"name": "blosc", "configuration": {"cname": "zstd", "clevel": 9}}]
    b = [{"name": "blosc", "configuration": {"cname": "zstd", "clevel": 7}}]
    c = [{"name": "blosc", "configuration": {"cname": "lz4", "clevel": 7}}]
    assert tool._without_levels(a) == tool._without_levels(b)
    assert tool._without_levels(a) != tool._without_levels(c)

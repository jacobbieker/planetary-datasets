"""VIIRS Deep Blue aerosol references: synthetic granules, no network."""

from __future__ import annotations

import pathlib
import shutil

import h5py
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import earthdata_virtual as ev
from planetary_datasets.providers.virtualized import viirs_aerdb

ROWS, COLS = 4, 6
SHORT = "AERDB_L2_VIIRS_NOAA20"


def url_for(stamp: str) -> str:
    """The LAADS download link of a granule starting at ``YYYY-MM-DDTHH:MM``."""
    t = pd.Timestamp(stamp)
    name = f"{SHORT}.A{t:%Y}{t.dayofyear:03d}.{t:%H%M}.021.2025000000000.nc"
    return f"https://data.laadsdaac.earthdatacloud.nasa.gov/prod-lads/{SHORT}/{name}"


def write_granule(path: pathlib.Path, offset: float, rows: int = ROWS) -> None:
    """A tiny file shaped like AERDB: whole-array chunks, anonymous dims, static 1-D axes."""
    with h5py.File(path, "w") as f:
        for name in ("Aerosol_Optical_Thickness_550_Land", "Latitude", "Longitude"):
            values = np.arange(rows * COLS, dtype="float32").reshape(rows, COLS) + offset
            values[0, 0] = -999.0  # a source fill stays as published
            ds = f.create_dataset(name, data=values, chunks=(rows, COLS), compression="gzip")
            ds.attrs["_FillValue"] = np.float32(-999.0)
            ds.attrs["scale_factor"] = np.float32(0.5)
        f.create_dataset(
            "Spectral_Aerosol_Optical_Thickness_Land",
            data=np.full((3, rows, COLS), offset, dtype="float32"),
            chunks=(3, rows, COLS),
            compression="gzip",
        )
        f.create_dataset("Land_Bands", data=np.array([412.0, 488.0, 670.0], dtype="float32"))


def make_provider(local_config, tmp_path, monkeypatch, stamps):
    """The NOAA-20 provider on a local store with one synthetic granule per stamp."""
    files = {}
    for i, stamp in enumerate(stamps):
        path = tmp_path / f"{i}.nc"
        write_granule(path, float(i))
        files[url_for(stamp)] = path

    def fetch(url: str, directory: pathlib.Path) -> pathlib.Path:
        dest = directory / url.rsplit("/", 1)[1]
        shutil.copy(files[url], dest)
        return dest

    p = viirs_aerdb.PROVIDERS["noaa20"](config=local_config, fetcher=fetch)
    entries = [
        {"links": [{"href": url_for(s)}], "time_start": f"{s}:00.000Z", "time_end": f"{s}:59Z"}
        for s in stamps
    ]
    monkeypatch.setattr(p, "list_granules", lambda day: entries)
    p._fetcher_files = [files[url_for(s)] for s in stamps]
    return p


@pytest.fixture
def provider(local_config, tmp_path, monkeypatch):
    """The NOAA-20 provider on a local store with two synthetic granules in one day."""
    return make_provider(
        local_config, tmp_path, monkeypatch, ["2024-06-01T00:00", "2024-06-01T00:06"]
    )


def test_granules_become_time_steps_with_fills_untouched(provider):
    """Each granule is a time step; dimensions are named by length; static axes written once."""
    assert provider.run_partition(pd.Timestamp("2024-06-01"))
    assert not provider.run_partition(pd.Timestamp("2024-06-01"))  # nothing newer
    repo = provider.get_icechunk_repo()
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False, mask_and_scale=False)
    assert list(ds.time.values) == [
        np.datetime64("2024-06-01T00:00", "ns"),
        np.datetime64("2024-06-01T00:06", "ns"),
    ]
    assert ds.Aerosol_Optical_Thickness_550_Land.dims == ("time", f"d{ROWS}", f"d{COLS}")
    assert ds.Spectral_Aerosol_Optical_Thickness_Land.dims[1] == "d3"
    assert ds.Land_Bands.shape == (3,) and "time" not in ds.Land_Bands.dims
    assert provider.attrs["doi"] == "10.5067/VIIRS/AERDB_L2_VIIRS_NOAA20.021"
    assert ds.attrs["doi"] == provider.attrs["doi"]


def test_references_point_at_laads_bucket(provider):
    """Chunk references are the prod-lads objects, with no credentials in them."""
    provider.run_partition(pd.Timestamp("2024-06-01"))
    session = provider.get_icechunk_repo().readonly_session("main")
    locations = set(session.all_virtual_chunk_locations())
    assert locations and all(loc.startswith(f"s3://prod-lads/{SHORT}/") for loc in locations)


def test_laads_links():
    """LAADS links map to the prod-lads bucket and are picked from CMR links."""
    bucket, key, s3 = ev.https_to_s3(url_for("2024-06-01T00:00"))
    assert bucket == "prod-lads" and s3 == f"s3://prod-lads/{key}"
    entry = {
        "links": [
            {"href": "https://data.laadsdaac.earthdatacloud.nasa.gov/s3credentials"},
            {"href": url_for("2024-06-01T00:00")},
            {"href": s3},
        ]
    }
    assert ev.data_link(entry) == url_for("2024-06-01T00:00")


def test_source_attrs_are_kept(provider):
    """_FillValue and scale_factor stay as attributes (nothing is masked or scaled)."""
    provider.run_partition(pd.Timestamp("2024-06-01"))
    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        consolidated=False,
        mask_and_scale=False,
    )
    attrs = ds.Aerosol_Optical_Thickness_550_Land.attrs
    assert float(attrs["_FillValue"]) == -999.0 and float(attrs["scale_factor"]) == 0.5
    assert "not dense" in ds.attrs["time_axis"]


def _entries(*stamps):
    return [
        {"links": [{"href": url_for(s)}], "time_start": f"{s}:00.000Z", "time_end": f"{s}:59Z"}
        for s in stamps
    ]


def test_out_of_order_granule_fails_loudly(provider, monkeypatch, tmp_path):
    """A late, absent granule older than the store's last is refused, recorded and raised."""
    provider.run_partition(pd.Timestamp("2024-06-01"))
    late = tmp_path / "late.nc"
    write_granule(late, 9.0)
    fetch = provider._fetcher

    def fetch_late(url, directory):
        if url == url_for("2024-06-01T00:03"):
            dest = directory / "late.nc"
            shutil.copy(late, dest)
            return dest
        return fetch(url, directory)

    provider._fetcher = fetch_late
    monkeypatch.setattr(
        provider, "list_granules", lambda day: _entries("2024-06-01T00:00", "2024-06-01T00:03")
    )
    with pytest.raises(ev.GranulesRefused, match="oldest first"):
        provider.run_partition(pd.Timestamp("2024-06-01"))
    root = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert url_for("2024-06-01T00:03") in root.attrs["refused_granules"]
    assert root.sizes["time"] == 2


def test_truncated_granule_is_refused_and_the_day_continues(local_config, tmp_path, monkeypatch):
    """A granule with another along-track length is refused; later granules still go in."""
    stamps = ["2024-06-01T00:00", "2024-06-01T00:06", "2024-06-01T00:12"]
    files = {}
    for i, stamp in enumerate(stamps):
        path = tmp_path / f"{i}.nc"
        write_granule(path, float(i), rows=ROWS + 1 if i == 1 else ROWS)
        files[url_for(stamp)] = path

    def fetch(url, directory):
        dest = directory / url.rsplit("/", 1)[1]
        shutil.copy(files[url], dest)
        return dest

    p = viirs_aerdb.PROVIDERS["noaa20"](config=local_config, fetcher=fetch)
    monkeypatch.setattr(p, "list_granules", lambda day: _entries(*stamps))
    with pytest.raises(ev.GranulesRefused, match="shape"):
        p.run_partition(pd.Timestamp("2024-06-01"))
    ds = xr.open_zarr(p.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    assert ds.sizes["time"] == 2
    assert url_for("2024-06-01T00:06") in ds.attrs["refused_granules"]


def test_stored_granule_is_not_fetched(provider):
    """The stored check happens before the download."""
    provider.run_partition(pd.Timestamp("2024-06-01"))
    provider._fetcher = lambda url, directory: pytest.fail("fetched a stored granule")
    assert not provider.run_partition(pd.Timestamp("2024-06-01"))


def test_run_range_raises_after_refusals(provider, monkeypatch, tmp_path):
    """A range backfill finishes, then fails loudly when a partition refused granules."""
    provider.run_partition(pd.Timestamp("2024-06-01"))
    late = tmp_path / "late.nc"
    write_granule(late, 9.0)
    fetch = provider._fetcher

    def fetch_late(url, directory):
        if url == url_for("2024-06-01T00:03"):
            shutil.copy(late, directory / "late.nc")
            return directory / "late.nc"
        return fetch(url, directory)

    provider._fetcher = fetch_late
    monkeypatch.setattr(
        provider, "list_granules", lambda day: _entries("2024-06-01T00:03", "2024-06-01T00:00")
    )
    monkeypatch.setattr(provider, "missing_timesteps", lambda ts: list(ts))
    with pytest.raises(ev.GranulesRefused):
        provider.run_range(pd.DatetimeIndex([pd.Timestamp("2024-06-01")]))


def test_granules_are_fetched_in_parallel_and_committed_in_order(provider):
    """A slow first granule does not reorder the commits; fetches overlap."""
    import threading
    import time

    inner = provider._fetcher
    running, peak, lock = 0, 0, threading.Lock()

    def fetch(url, directory):
        nonlocal running, peak
        with lock:
            running += 1
            peak = max(peak, running)
        if url.endswith("0000.021.2025000000000.nc"):
            time.sleep(0.5)
        try:
            return inner(url, directory)
        finally:
            with lock:
                running -= 1

    provider._fetcher = fetch
    assert provider.run_partition(pd.Timestamp("2024-06-01"))
    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert bool((ds.time.values[1:] > ds.time.values[:-1]).all()) and ds.sizes["time"] == 2
    assert peak == 2


def test_a_failing_fetch_raises_and_commits_nothing_after_it(local_config, tmp_path, monkeypatch):
    """The middle fetch fails while a later one finishes first: nothing after it is written."""
    import threading
    import time

    stamps = [f"2024-06-01T00:{m:02d}" for m in (0, 6, 12, 18)]
    p = make_provider(local_config, tmp_path, monkeypatch, stamps)
    inner = p._fetcher
    later_done = threading.Event()

    def fetch(url, directory):
        if url.endswith("0006.021.2025000000000.nc"):
            later_done.wait(5)
            raise OSError("boom")
        out = inner(url, directory)
        if url.endswith(("0012.021.2025000000000.nc", "0018.021.2025000000000.nc")):
            later_done.set()
            time.sleep(0.05)
        return out

    p._fetcher = fetch
    with pytest.raises(OSError, match="boom"):
        p.run_partition(pd.Timestamp("2024-06-01"))
    assert later_done.is_set()
    root = xr.open_zarr(p.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    assert root.sizes["time"] == 1
    assert "refused_granules" not in root.attrs


def test_fetching_is_a_sliding_window_not_submit_all(local_config, tmp_path, monkeypatch):
    """No more than ``prefetch`` granules are in flight or waiting to be committed."""
    import threading
    import time

    stamps = [f"2024-06-01T{h:02d}:00" for h in range(8)]
    p = make_provider(local_config, tmp_path, monkeypatch, stamps)
    p.prefetch = 2
    inner, started, lock = p._fetcher, [], threading.Lock()

    def fetch(url, directory):
        with lock:
            started.append(url)
        time.sleep(0.02)
        return inner(url, directory)

    commits = []
    real_commit = p._commit

    def commit(vds, url):
        with lock:
            commits.append(len(started))
        time.sleep(0.05)
        return real_commit(vds, url)

    p._fetcher = fetch
    monkeypatch.setattr(p, "_commit", commit)
    p.run_partition(pd.Timestamp("2024-06-01"))
    # when commit k+1 (1-based) begins, at most k + prefetch granules have started
    assert all(n <= k + 1 + 2 for k, n in enumerate(commits))


def test_flat_aerdb_file_gets_no_group_attribute(provider):
    """A flat AERDB v2.1 file keeps its names and gains no hdf_group attribute."""
    provider.run_partition(pd.Timestamp("2024-06-01"))
    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        consolidated=False,
        mask_and_scale=False,
    )
    own = pathlib.Path(provider._fetcher_files[0])
    with h5py.File(own) as f:
        names = set(f)
    assert (set(ds.data_vars) | set(ds.coords)) - {"time"} == names
    assert all("hdf_group" not in ds[name].attrs for name in ds.data_vars)

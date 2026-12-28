"""MERRA-2 aerosol references: synthetic granules, no network."""

from __future__ import annotations

import pathlib
import shutil

import h5py
import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import earthdata_virtual as ev
from planetary_datasets.providers.virtualized import merra2

LEV, LAT, LON = 3, 4, 6
KEY = "MERRA2/M2I3NVAER.5.12.4/{y}/{m}/MERRA2_400.inst3_3d_aer_Nv.{d}.nc4"


def url_for(day: str) -> str:
    """GES DISC download link of a day's file."""
    y, m, _ = day.split("-")
    return ev.GESDISC_DATA + KEY.format(y=y, m=m, d=day.replace("-", ""))


def write_granule(path: pathlib.Path, day: str, offset: float = 0.0) -> None:
    """A small file shaped like M2I3NVAER: netCDF4-style chunked gzip, minutes-since time."""
    with h5py.File(path, "w") as f:
        t = f.create_dataset("time", data=np.arange(0, 1440, 180, dtype="int32"))
        t.attrs["units"] = f"minutes since {day} 00:00:00"
        f.create_dataset("lev", data=np.arange(1, LEV + 1, dtype="float64"))
        f.create_dataset("lat", data=np.linspace(-90, 90, LAT))
        f.create_dataset("lon", data=np.linspace(-180, 179, LON))
        for name in ("time", "lev", "lat", "lon"):
            f[name].make_scale(name)
        for name in ("DU001", "SO4"):
            values = (
                np.full((8, LEV, LAT, LON), offset, dtype="float32")
                + np.arange(8)[:, None, None, None]
            )
            values[0, 0, 0, 0] = 9.96921e36  # source fill stays as published
            dset = f.create_dataset(name, data=values, chunks=(1, 1, LAT, LON), compression="gzip")
            for axis, scale in enumerate(("time", "lev", "lat", "lon")):
                dset.dims[axis].attach_scale(f[scale])


@pytest.fixture
def provider(local_config, tmp_path, monkeypatch):
    """The M2I3NVAER provider on a local store, listing two synthetic days."""
    src = tmp_path / "src"
    src.mkdir()
    files = {}
    for i, day in enumerate(["2024-06-01", "2024-06-02"]):
        write_granule(src / f"{day}.nc4", day, offset=float(i))
        files[url_for(day)] = src / f"{day}.nc4"

    def fetch(url: str, directory: pathlib.Path) -> pathlib.Path:
        dest = directory / url.rsplit("/", 1)[1]
        shutil.copy(files[url], dest)
        return dest

    p = merra2.M2I3NVAER(config=local_config, fetcher=fetch)
    monkeypatch.setattr(
        p,
        "list_granules",
        lambda day: [{"links": [{"href": url_for(f"{day:%Y-%m-%d}")}]}]
        if url_for(f"{day:%Y-%m-%d}") in files
        else [],
    )
    return p


def test_file_times_decode_minutes(tmp_path):
    """The time axis is the file's minutes since its base date, in UTC."""
    path = tmp_path / "g.nc4"
    write_granule(path, "2024-06-01")
    times = merra2.file_times(path)
    assert times[0] == np.datetime64("2024-06-01T00:00", "ns")
    assert times[-1] == np.datetime64("2024-06-01T21:00", "ns")
    assert len(times) == 8


def test_references_point_at_gesdisc_bucket_and_append(provider):
    """References are the GES DISC bucket's, days append in order, repeats write nothing."""
    assert provider.run_partition(pd.Timestamp("2024-06-01"))
    assert provider.run_partition(pd.Timestamp("2024-06-02"))
    assert not provider.run_partition(pd.Timestamp("2024-06-02"))
    assert not provider.run_partition(pd.Timestamp("2024-06-03"))
    repo = provider.get_icechunk_repo()
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    times = ds.time.values
    assert len(times) == 16 and (np.diff(times.astype("int64")) > 0).all()
    assert ds.DU001.shape == (16, LEV, LAT, LON)
    assert set(ds.data_vars) == {"DU001", "SO4"}
    assert ds.attrs["doi"] == "10.5067/LTVB4GPCOTK2"
    assert "restrictions" in ds.attrs["license"]
    locations = set(repo.readonly_session("main").all_virtual_chunk_locations())
    assert locations and all(
        loc.startswith("s3://gesdisc-cumulus-prod-protected/MERRA2/M2I3NVAER.5.12.4/2024/06/")
        for loc in locations
    )


def test_gesdisc_links():
    """GES DISC ``/data/`` links map to the protected bucket and are picked from CMR links."""
    bucket, key, s3 = ev.https_to_s3(url_for("2024-06-01"))
    assert bucket == "gesdisc-cumulus-prod-protected"
    assert s3 == f"s3://{bucket}/{key}" and key.startswith("MERRA2/M2I3NVAER.5.12.4/2024/06/")
    entry = {
        "links": [
            {"href": "https://data.gesdisc.earthdata.nasa.gov/s3credentials"},
            {"href": url_for("2024-06-01")},
            {"href": f"s3://{bucket}/{key}"},
        ]
    }
    assert ev.data_link(entry) == url_for("2024-06-01")


def test_collections_have_distinct_stores_and_dois():
    """Each collection has its own store under bkr/geos and a DOI."""
    prefixes = {merra2.store_prefix(s) for s in merra2.COLLECTIONS}
    assert len(prefixes) == len(merra2.COLLECTIONS)
    assert all(p.startswith("bkr/geos/merra2_") for p in prefixes)
    assert all(merra2.attrs(s)["doi"].startswith("10.5067/") for s in merra2.COLLECTIONS)


def test_granule_already_stored_is_skipped_before_fetching(provider, monkeypatch):
    """The stored check precedes any fetch, so a stored day costs no download."""
    day = "2024-06-01"
    entry = {
        "links": [{"href": url_for(day)}],
        "time_start": f"{day}T00:00:00.000Z",
        "time_end": f"{day}T21:00:00.000Z",
    }
    monkeypatch.setattr(provider, "list_granules", lambda d: [entry])
    assert provider.run_partition(pd.Timestamp(day))
    calls = []
    real = provider._fetcher
    provider._fetcher = lambda url, directory: calls.append(url) or real(url, directory)
    assert not provider.run_partition(pd.Timestamp(day))
    assert calls == []


def test_monthly_partition_days_start_at_the_month():
    """A mid-month start still references that month's file."""
    days = merra2.partition_days("M2IMNXGAS", "2024-06-15", "2024-08-20")
    assert [f"{d:%Y-%m-%d}" for d in days] == ["2024-06-01", "2024-07-01", "2024-08-01"]
    assert len(merra2.partition_days("M2I3NVAER", "2024-06-15", "2024-06-17")) == 3


def test_monthly_collection_lists_its_month(local_config, monkeypatch):
    """Any day of a month asks CMR for the whole month, so the file is found once."""
    seen = []
    monkeypatch.setattr(
        merra2,
        "granules",
        lambda name, version, start, end, session=None: seen.append((start, end)) or iter(()),
    )
    merra2.M2TMNXAER(config=local_config).list_granules(pd.Timestamp("2024-06-17"))
    assert seen == [(pd.Timestamp("2024-06-01"), pd.Timestamp("2024-07-01"))]


def test_access_is_validated(local_config):
    """Only http, s3 and download are accepted."""
    with pytest.raises(ValueError):
        merra2.M2I3NVAER(config=local_config, access="ftp")


def _remote_provider(local_config, path: pathlib.Path):
    """A provider whose range reads come from the local file standing in for the GES DISC one."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    p = merra2.M2I3NVAER(config=local_config, access="http")
    p._registry = lambda url: (ObjectStoreRegistry({"file://": LocalStore()}), f"file://{path}")
    return p


def test_open_remote_matches_download_references(local_config, tmp_path):
    """Range-read references equal download-built ones: same time, paths and stored encoding."""
    import icechunk

    day = "2024-06-01"
    path = tmp_path / "g.nc4"
    write_granule(path, day)
    url = url_for(day)
    s3 = ev.https_to_s3(url)[2]

    remote = _remote_provider(local_config, path).open_remote(url)
    local = ev.to_s3_paths(merra2.M2I3NVAER(config=local_config).open_granule(path, {}), path, s3)

    assert np.issubdtype(remote.time.dtype, np.datetime64)
    np.testing.assert_array_equal(remote.time.values, local.time.values)
    for name in ("DU001", "SO4"):
        assert remote[name].data.manifest.dict() == local[name].data.manifest.dict()
    assert {
        c["path"] for n in remote.data_vars for c in remote[n].data.manifest.dict().values()
    } == {s3}

    # the same granule written either way gives the same stored time encoding, so modes can
    # append to each other's stores
    stored = {}
    for label, ds in (("remote", remote), ("local", local)):
        repo = icechunk.Repository.create(
            icechunk.local_filesystem_storage(str(tmp_path / label)),
            config=merra2.M2I3NVAER(config=local_config).repository_config(),
        )
        session = repo.writable_session("main")
        ds.vz.to_icechunk(session.store)
        session.commit("x")
        group = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
        stored[label] = [
            (name, group[name].dtype, dict(group[name].attrs), group[name][:].tolist())
            for name in ("time", "lev", "lat", "lon")
        ]
    assert stored["remote"] == stored["local"]


def monthly_provider(local_config, tmp_path, monkeypatch, month: str):
    """The era provider holding ``month`` for M2IMNXGAS, reading a synthetic file."""
    day = f"{month}-01"
    src = tmp_path / f"{month}.nc4"
    write_granule(src, day, offset=float(month.endswith("07")))
    key = f"MERRA2_MONTHLY/M2IMNXGAS.5.12.4/{month[:4]}/MERRA2_400.instM_2d_gas_Nx.{month}.nc4"
    link = ev.GESDISC_DATA + key

    def fetch(url: str, directory: pathlib.Path) -> pathlib.Path:
        dest = directory / url.rsplit("/", 1)[1]
        shutil.copy(src, dest)
        return dest

    p = merra2.era_provider("M2IMNXGAS", day, config=local_config, fetcher=fetch)
    monkeypatch.setattr(
        p,
        "list_granules",
        lambda d: [{"links": [{"href": link}], "time_start": f"{day}T00:00:00.000Z"}],
    )
    return p, day


def test_codec_eras_have_their_own_stores_and_route_by_month(local_config):
    """2015-07 on goes to the _2015on store; earlier months stay in the original."""
    early = merra2.era_provider("M2IMNXGAS", "2015-06-01", config=local_config)
    late = merra2.era_provider("M2IMNXGAS", "2015-07-01", config=local_config)
    assert early.store_prefix == "bkr/geos/merra2_instM_2d_gas_nx.icechunk"
    assert late.store_prefix == "bkr/geos/merra2_instM_2d_gas_nx_2015on.icechunk"
    assert late.start == "2015-07-01" and early.until == "2015-06-01"
    assert early.attrs["series_continues_in"] == late.store_prefix
    assert late.attrs["series_continues_from"] == early.store_prefix
    assert "shuffle" in late.attrs["series_split_reason"]
    # a collection without a split is untouched
    whole = merra2.era_provider("M2TMNXAER", "2015-07-01", config=local_config)
    assert whole.store_prefix.endswith("merra2_tavgM_2d_aer_nx.icechunk")
    assert "series_continues_in" not in whole.attrs


def test_the_first_era_refuses_months_after_its_end(local_config):
    """Writing 2015-07 into the original store would hit the codec mismatch: refuse early."""
    early = merra2.era_provider("M2IMNXGAS", "2015-06-01", config=local_config)
    with pytest.raises(ValueError, match="codec era ends"):
        early.list_granules(pd.Timestamp("2015-07-01"))


def test_series_links_and_the_reader_concatenates_on_time(local_config, tmp_path, monkeypatch):
    """Both stores are linked in their attributes and open_series joins them on time."""
    for month in ("2015-06", "2015-07"):
        p, day = monthly_provider(local_config, tmp_path, monkeypatch, month)
        assert p.run_partition(pd.Timestamp(day))
    assert merra2.link_eras("M2IMNXGAS", config=local_config) == 0  # new stores are born linked
    # a store written before the split was known lacks the pointer
    legacy = merra2.PROVIDERS["M2IMNXGAS"](config=local_config)
    session = legacy.get_icechunk_repo().writable_session("main")
    root = zarr.open_group(session.store, mode="r+")
    for key in merra2.era_attrs("M2IMNXGAS", ""):
        del root.attrs[key]
    session.commit("simulate an unlinked legacy store")
    assert merra2.link_eras("M2IMNXGAS", config=local_config) == 1
    assert merra2.link_eras("M2IMNXGAS", config=local_config) == 0  # idempotent
    for era, key in (("", "series_continues_in"), ("2015on", "series_continues_from")):
        cls = merra2.PROVIDERS["M2IMNXGAS"] if not era else merra2.ERA_PROVIDERS[("M2IMNXGAS", era)]
        session = cls(config=local_config).get_icechunk_repo().readonly_session("main")
        assert key in dict(zarr.open_group(session.store, mode="r").attrs)
    series = merra2.open_series("M2IMNXGAS", config=local_config)
    days = pd.to_datetime(series.time.values).normalize().unique()
    assert days.tolist() == [pd.Timestamp("2015-06-01"), pd.Timestamp("2015-07-01")]
    assert bool((np.diff(series.time.values) > np.timedelta64(0, "ns")).all())
    assert set(series.data_vars) == {"DU001", "SO4"}

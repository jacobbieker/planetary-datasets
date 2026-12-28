"""The GlobColour L3 reference builder, against small NetCDF4 files laid out like Copernicus's."""

from __future__ import annotations

import os

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from helpers import read_store

from planetary_datasets.providers.virtualized import globcolour_l3 as mod

NY, NX = 8, 12
RELEASE = "rel/"
STAMP = 1_700_000_000


def day_field(day: str, offset: float = 0.0) -> np.ndarray:
    """A field that differs by day, so a read of the wrong file shows."""
    base = pd.Timestamp(day).dayofyear * 10.0 + offset
    return (base + np.arange(NY * NX, dtype="f4").reshape(1, NY, NX)).astype("f4")


def day_name(stamp: pd.Timestamp) -> str:
    """The file name Copernicus gives a day's file."""
    return f"{stamp:%Y%m%d}_cmems_obs-oc_glo_bgc-plankton_my_l3-multi-4km_P1D.nc"


def write_day(root, day: str, offset: float = 0.0, time_day: str | None = None) -> str:
    """Write one day's file as Copernicus lays them out and return its path."""
    stamp = pd.Timestamp(day)
    path = root / RELEASE / f"{stamp:%Y}/{stamp:%m}" / day_name(stamp)
    path.parent.mkdir(parents=True, exist_ok=True)
    ds = xr.Dataset(
        {
            "CHL": (("time", "lat", "lon"), day_field(day, offset), {"units": "milligram m-3"}),
            "flags": (("time", "lat", "lon"), np.zeros((1, NY, NX), "i1")),
        },
        coords={
            "time": [pd.Timestamp(time_day or day)],
            "lat": np.linspace(10, 11, NY, dtype="f4"),
            "lon": np.linspace(20, 22, NX, dtype="f4"),
        },
        attrs={"title": "per-file title", "date_created": str(offset)},
    )
    encoding = {
        "CHL": {"chunksizes": (1, 4, 6), "zlib": True, "_FillValue": -999.0},
        "flags": {"chunksizes": (1, 4, 6), "zlib": True},
        "time": {"units": "days since 1900-01-01", "dtype": "float32"},
    }
    ds.to_netcdf(path, engine="netcdf4", encoding=encoding)
    os.utime(path, (STAMP, STAMP))
    return str(path)


@pytest.fixture
def source(tmp_path):
    """Four days of files, and a stray file that is not a day."""
    root = tmp_path / "src"
    for day in ("1997-09-04", "1997-09-06", "1997-09-09", "1997-10-01"):
        write_day(root, day)
    (root / f"{RELEASE}1997/09").mkdir(parents=True, exist_ok=True)
    (root / f"{RELEASE}1997/09/README.txt").write_text("not a day")
    return mod.Source.local(str(root), RELEASE)


@pytest.fixture
def provider(local_config, source):
    """A provider writing to a local store from the local files."""
    return mod.GlobColourL3Provider(config=local_config, source=source)


def test_list_files_is_ordered_and_bounded(source):
    """Files come back by day, only inside the range, with size and modification time."""
    everything = mod.list_files(source, pd.Timestamp("1997-09-01"), pd.Timestamp("1997-10-31"))
    assert [e.day for e in everything] == [
        pd.Timestamp(d) for d in ("1997-09-04", "1997-09-06", "1997-09-09", "1997-10-01")
    ]
    assert all(e.url.startswith(source.base_url) and e.size > 0 for e in everything)
    assert everything[0].last_modified.timestamp() == STAMP
    window = mod.list_files(source, pd.Timestamp("1997-09-05"), pd.Timestamp("1997-09-09"))
    assert [e.day.day for e in window] == [6, 9]


def test_run_days_writes_the_referenced_bytes(provider):
    """The store reads back exactly the source files' values, day by day."""
    assert provider.run_days("1997-09-01", "1997-10-31", workers=2, batch=3) == 4
    ds = read_store(provider)
    assert list(ds["time"].values.astype("datetime64[D]").astype(str)) == [
        "1997-09-04",
        "1997-09-06",
        "1997-09-09",
        "1997-10-01",
    ]
    for i, day in enumerate(("1997-09-04", "1997-09-06", "1997-09-09", "1997-10-01")):
        np.testing.assert_array_equal(ds["CHL"].isel(time=i).values, day_field(day)[0])
    assert ds["CHL"].encoding["chunks"] == (1, 4, 6)
    assert ds["flags"].dtype == np.int8
    assert ds.attrs["license"] == "other"
    assert ds.attrs["doi"] == "10.48670/moi-00280"
    assert ds.attrs["attribution"].startswith("E.U. Copernicus Marine Service Information")
    assert ds.attrs["source_release"] == "202611"
    assert ds.attrs["title"].startswith("Copernicus GlobColour L3 plankton")  # not a file's title
    assert len(list(provider.get_icechunk_repo().ancestry(branch="main"))) == 3  # 2 batches + init


def test_a_replaced_file_fails_loudly_and_others_still_read(provider, tmp_path):
    """References are bound to the time the files were listed: a file replaced later raises."""
    import time

    import icechunk

    provider.run_days("1997-09-01", "1997-10-31", workers=1, batch=4)
    write_day(tmp_path / "src", "1997-09-06", offset=500.0)
    os.utime(
        tmp_path
        / "src"
        / RELEASE
        / "1997/09/19970906_cmems_obs-oc_glo_bgc-plankton_my_l3-multi-4km_P1D.nc",
        (time.time() + 3600, time.time() + 3600),
    )
    ds = read_store(provider)
    with pytest.raises(icechunk.StorageError, match="checksum"):
        ds["CHL"].isel(time=1).values
    np.testing.assert_array_equal(ds["CHL"].isel(time=0).values, day_field("1997-09-04")[0])
    np.testing.assert_array_equal(ds["CHL"].isel(time=2).values, day_field("1997-09-09")[0])


def test_rerun_resumes_and_appends_only_newer_days(provider, source, tmp_path):
    """A second run writes nothing; a later file is appended after the last day."""
    assert provider.run_days("1997-09-01", "1997-09-30", batch=2) == 3
    assert provider.run_days("1997-09-01", "1997-09-30", batch=2) == 0
    assert provider.run_days("1997-09-01", "1997-10-31", batch=2) == 1
    write_day(tmp_path / "src", "1997-11-02")
    assert provider.run_days("1997-09-01", "1997-11-30") == 1
    assert len(read_store(provider)["time"]) == 5


def test_a_file_whose_time_is_not_its_day_is_refused(local_config, tmp_path):
    """A file named for one day but holding another is an error, not silently stored."""
    root = tmp_path / "bad"
    write_day(root, "1997-09-04", time_day="1997-09-05")
    provider = mod.GlobColourL3Provider(
        config=local_config, source=mod.Source.local(str(root), RELEASE)
    )
    with pytest.raises(ValueError, match="not the day 1997-09-04"):
        provider.run_days("1997-09-01", "1997-09-30")
    assert len(provider.stored_days()) == 0


def test_the_unused_provider_hooks_say_so(provider):
    """Fetch and process are not part of this provider's path."""
    with pytest.raises(NotImplementedError, match="run_days"):
        provider.fetch(pd.Timestamp("1997-09-04"))
    with pytest.raises(NotImplementedError, match="run_days"):
        provider.process([], pd.Timestamp("1997-09-04"))


def test_a_transient_header_error_is_retried(source, monkeypatch):
    """One failed read of a file's header does not abort the run."""
    import virtualizarr as vz

    real = vz.open_virtual_dataset
    calls = []

    def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise ConnectionError("reset by peer")
        return real(*args, **kwargs)

    monkeypatch.setattr(vz, "open_virtual_dataset", flaky)
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    entry = mod.list_files(source, pd.Timestamp("1997-09-04"), pd.Timestamp("1997-09-04"))[0]
    ds = mod.virtual_day(source, entry)
    assert len(calls) == 2 and ds["CHL"].shape[0] == 1


def test_a_transient_listing_error_is_retried(source, monkeypatch):
    """One failed month listing is retried and the files are still found."""
    import obstore

    real = obstore.list
    calls = []

    def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise ConnectionError("reset by peer")
        return real(*args, **kwargs)

    monkeypatch.setattr(obstore, "list", flaky)
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    found = mod.list_files(source, pd.Timestamp("1997-09-01"), pd.Timestamp("1997-09-30"))
    assert [entry.day for entry in found] == [
        pd.Timestamp("1997-09-04"),
        pd.Timestamp("1997-09-06"),
        pd.Timestamp("1997-09-09"),
    ]
    assert len(calls) == 2

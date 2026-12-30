"""Offline tests for the BARRA2 virtual stores, on tiny files shaped like BoM's."""

from __future__ import annotations

import icechunk
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import barra2 as b2

VAR = "tas"


def fake_month(path, month: str, seed: int, ntime=6, ny=4, nx=6):
    """One monthly file: packed int32 data chunked over time, plus scalar height and crs."""
    rng = np.random.default_rng(seed)
    times = pd.Timestamp(month) + pd.to_timedelta(np.arange(ntime) * 6, unit="h")
    ds = xr.Dataset(
        {
            VAR: (("time", "lat", "lon"), rng.integers(0, 5000, (ntime, ny, nx)).astype("int32")),
            "crs": ((), np.int32(0)),
        },
        coords={
            "time": times.values,
            "lat": np.linspace(-40, -10, ny),
            "lon": np.linspace(110, 150, nx),
            "height": 1.5,
        },
        attrs={"Conventions": "CF-1.10"},
    )
    ds[VAR].attrs.update({"scale_factor": 0.01, "add_offset": 250.0 + seed, "units": "K"})
    enc = {
        VAR: {"zlib": True, "chunksizes": (2, ny, nx)},
        "time": {"units": "hours since 1970-01-01", "dtype": "int64"},
    }
    ds.to_netcdf(path, encoding=enc)


@pytest.fixture
def archive(tmp_path):
    """A local source directory, its registry and a repository config authorising it."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    src = tmp_path / "src"
    src.mkdir()
    registry = ObjectStoreRegistry({f"file://{src}": LocalStore(str(src))})
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(f"file://{src}/", icechunk.local_filesystem_store(str(src)))
    )
    return src, registry, config


def make_months(src, months, version="v20250528", **kwargs):
    """Write one file per month and return their :class:`Month` entries."""
    out = []
    for i, month in enumerate(months):
        path = src / f"{VAR}_{month[:4]}{month[5:7]}-{month[:4]}{month[5:7]}.nc"
        fake_month(path, month, i, **kwargs)
        out.append(b2.Month(VAR, pd.Timestamp(month), f"file://{path}", version))
    return out


def open_repo(local_config, config, src, name="test/barra2.icechunk"):
    """The store opened for writing and authorised to read its source files."""
    return icechunk.Repository.open_or_create(
        local_config.icechunk_storage(name),
        config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {f"file://{src}/": icechunk.credentials.LocalFileSystemAccess}
        ),
    )


def local_open(month):
    """The source file opened directly."""
    return xr.open_dataset(month.url.removeprefix("file://"))


def test_store_prefix_and_listing():
    """Prefixes follow product and frequency, and listing takes the newest version's months."""
    assert b2.store_prefix("c2", "1hr") == "ifs/virtualized/barra2_c2_1hr.icechunk"
    base = f"{b2.BUCKET}/{b2.source_dir('c2', '1hr')}/{VAR}"
    stem = f"{VAR}_AUST-04_ERA5_historical_hres_BOM_BARRA-C2_v1_1hr"

    class FS:
        def ls(self, path, detail=False):
            if path == base:
                return [f"{base}/v20240101", f"{base}/v20250528"]
            assert path == f"{base}/v20250528"
            return [
                f"{path}/{stem}_202001-202001.nc",
                f"{path}/{stem}_202002-202002.nc",
                f"{path}/{stem}_202001-202012.nc",
                f"{path}/{stem}_202105-202105.nc",
                f"{path}/readme.txt",
            ]

    got = b2.list_months(
        "c2", "1hr", VAR, pd.Timestamp("2020-01-01"), pd.Timestamp("2020-12-01"), FS()
    )
    assert [m.month for m in got] == [pd.Timestamp("2020-01-01"), pd.Timestamp("2020-02-01")]
    assert {m.version for m in got} == {"v20250528"}


def test_append_orders_late_and_values_match(archive, local_config):
    """Months append in order, an older month lands in late/, and values match the files."""
    src, registry, config = archive
    months = make_months(src, ["2020-01-01", "2020-02-01", "2020-03-01", "2020-04-01"])
    repo = open_repo(local_config, config, src)
    from planetary_datasets.providers.odim.pvol import writer_claim

    with writer_claim(repo, "t"):
        first = b2._append(repo, "c2", "1hr", [months[0], months[2]], registry, 1, 0)
        got = b2._append(repo, "c2", "1hr", months, registry, 1, 0)
        again = b2._append(repo, "c2", "1hr", months, registry, 1, 0)
    assert first["appended"] == 12 and got["appended"] == 6 and got["late"] == 6
    assert again == {"appended": 0, "late": 0}
    session = repo.readonly_session("main")
    main = xr.open_zarr(session.store, group=VAR, consolidated=False)
    late = xr.open_zarr(session.store, group=f"late/{VAR}", consolidated=False)
    assert main.indexes["time"].is_monotonic_increasing and main.indexes["time"].is_unique
    assert pd.Timestamp("2020-02-01") in late.indexes["time"]
    assert main.attrs["domain"] == "AUST-04" and "CC BY 4.0" in main.attrs["license"]
    assert "no data copied" in main.attrs["virtual_source"]
    want = local_open(months[3])[VAR].values
    got = b2.decode(main.sel(time=slice("2020-04-01", "2020-04-30")), VAR).values
    print(
        "DBG",
        [main[k].values[::6] for k in ("add_offset", "scale_factor")],
        main[VAR].isel(time=slice(12, 14)).values[0, 0],
        local_open(months[3])[VAR].attrs,
        xr.open_dataset(months[3].url.removeprefix("file://"), mask_and_scale=False)[VAR].values[
            0, 0
        ],
    )
    np.testing.assert_allclose(got, want, rtol=1e-12)
    assert not {"scale_factor", "add_offset"} & set(main[VAR].attrs)
    assert main["add_offset"].sizes["time"] == 18


def test_version_change_is_refused(archive, local_config):
    """A variable stored from one version is not mixed with another version's files."""
    src, registry, config = archive
    old = make_months(src, ["2020-01-01"], version="v20240101")
    new = make_months(src, ["2020-02-01"], version="v20250528")
    repo = open_repo(local_config, config, src)
    from planetary_datasets.providers.odim.pvol import writer_claim

    with writer_claim(repo, "t"):
        b2._append(repo, "c2", "1hr", old, registry, 1, 0)
        with pytest.raises(b2.VersionChanged):
            b2._append(repo, "c2", "1hr", new, registry, 1, 0)


def test_transient_open_failure_retried_persistent_one_writes_nothing(
    archive, local_config, monkeypatch
):
    """A failing open is retried; one that keeps failing raises with nothing written."""
    from planetary_datasets.providers.odim.pvol import writer_claim

    src, registry, config = archive
    months = make_months(src, ["2020-01-01", "2020-02-01"])
    real = b2.open_one
    calls = {"n": 0}

    def flaky(month, reg):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("reset")
        return real(month, reg)

    monkeypatch.setattr(b2, "open_one", flaky)
    repo = open_repo(local_config, config, src)
    with writer_claim(repo, "t"):
        assert b2._append(repo, "c2", "1hr", months, registry, 1, 0)["appended"] == 12

    def down(month, reg):
        raise OSError("down")

    monkeypatch.setattr(b2, "open_one", down)
    repo2 = open_repo(local_config, config, src, "test/other.icechunk")
    with writer_claim(repo2, "t"), pytest.raises(OSError):
        b2._append(repo2, "c2", "1hr", months, registry, 1, 0)
    assert b2._stored_group(repo2.readonly_session("main"), VAR) is None


def test_run_holds_one_claim_reads_back_and_detects_wrong_values(
    archive, local_config, monkeypatch
):
    """One claim spans all batches, the readback runs, and a wrong value fails it."""
    import zarr

    src, registry, config = archive
    months = make_months(src, ["2020-01-01", "2020-02-01", "2020-03-01"])
    repo = open_repo(local_config, config, src)
    seen = []
    real = b2._append

    def spy(repo_, *args):
        root = zarr.open_group(repo_.readonly_session("main").store, mode="r")
        seen.append(root.attrs.get("writer"))
        return real(repo_, *args)

    monkeypatch.setattr(b2, "_append", spy)
    total = b2.run(
        repo, "c2", "1hr", {VAR: months}, registry, local_open, batch=1, workers=1, pause=0
    )
    assert total["appended"] == 18 and total["checked"] == 3
    assert len(seen) == 3 and seen[1] == seen[2] and seen[1]
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["writer"] == ""

    def tampered(month):
        ds = local_open(month).load()
        ds[VAR] = ds[VAR] + 1
        return ds

    with pytest.raises(AssertionError):
        b2.readback(repo, "c2", "1hr", {VAR: months}, tampered)

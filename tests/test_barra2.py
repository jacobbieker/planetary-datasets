"""Offline tests for the BARRA2 virtual stores, on tiny files shaped like BoM's."""

from __future__ import annotations

import icechunk
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import barra2 as b2

VAR = "tas"
FILL = -999


def fake_month(
    path,
    month: str,
    seed: int,
    ntime=6,
    ny=4,
    nx=6,
    raw="int32",
    factor="f8",
    packed=True,
    marker=None,
):
    """One monthly file: packed data chunked over time, plus scalar height and crs.

    ``raw`` is the stored integer dtype, ``factor`` the dtype of the factors, ``packed`` False
    writes the integers with no packing attributes.
    """
    rng = np.random.default_rng(seed)
    times = pd.Timestamp(month) + pd.to_timedelta(np.arange(ntime) * 6, unit="h")
    ds = xr.Dataset(
        {
            VAR: (
                ("time", "lat", "lon"),
                rng.integers(0, 5000, (ntime, ny, nx)).astype(raw),
            ),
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
    ds[VAR].attrs["units"] = "K"
    if packed:
        ds[VAR].attrs.update(
            {
                "scale_factor": np.dtype(factor).type(0.01),
                "add_offset": np.dtype(factor).type(250.0 + seed),
            }
        )
    enc = {
        VAR: {"zlib": True, "chunksizes": (2, ny, nx)},
        "time": {"units": "hours since 1970-01-01", "dtype": "int64"},
    }
    if marker:
        ds[VAR].values[1, 0, :2] = FILL
        ds[VAR].values[3, 2, 4] = FILL
        if marker == "missing_value":
            ds[VAR].attrs["missing_value"] = np.int32(FILL)
        else:
            enc[VAR]["_FillValue"] = np.int32(FILL)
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


def make_months(src, months, version="v20250528", kinds=None, **kwargs):
    """Write one file per month and return their :class:`Month` entries."""
    out = []
    for i, month in enumerate(months):
        path = src / f"{VAR}_{month[:4]}{month[5:7]}-{month[:4]}{month[5:7]}.nc"
        fake_month(path, month, i, **{**kwargs, **(kinds[i] if kinds else {})})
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
    assert b2.store_prefix("c2", "1hr") == "bkr/ifs/virtualized/barra2_c2_1hr.icechunk"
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
    assert b2.stored_group(repo2.readonly_session("main"), VAR) is None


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


def run_all(repo, months, registry, **kwargs):
    """Run the whole append and readback for one variable."""
    return b2.run(
        repo, "c2", "1hr", {VAR: months}, registry, local_open, workers=1, pause=0, **kwargs
    )


def test_int16_float32_packing_reads_back(archive, local_config):
    """16-bit data with float32 factors, which xarray decodes in float32, passes the readback."""
    src, registry, config = archive
    months = make_months(src, ["2020-01-01", "2020-02-01"], raw="int16", factor="f4")
    repo = open_repo(local_config, config, src)
    assert run_all(repo, months, registry)["checked"] == 2
    main = xr.open_zarr(repo.readonly_session("main").store, group=VAR, consolidated=False)
    assert main[VAR].dtype.kind in "iuf"
    want = local_open(months[1])[VAR]
    got = b2.decode(main.sel(time=slice("2020-02-01", "2020-02-28")), VAR)
    np.testing.assert_allclose(got.values, want.values, rtol=1e-6)


def test_mixed_packed_and_plain_months_stack_and_decode(archive, local_config):
    """A month without packing stacks with packed ones, and decode works on the whole group."""
    src, registry, config = archive
    months = make_months(
        src, ["2020-01-01", "2020-02-01", "2020-03-01"], kinds=[{}, {"packed": False}, {}]
    )
    repo = open_repo(local_config, config, src)
    assert run_all(repo, months, registry)["checked"] == 3
    main = xr.open_zarr(repo.readonly_session("main").store, group=VAR, consolidated=False)
    plain = b2.decode(main.sel(time=slice("2020-02-01", "2020-02-28")), VAR)
    np.testing.assert_allclose(plain.values, local_open(months[1])[VAR].values)


@pytest.mark.parametrize("marker", ["_FillValue", "missing_value"])
def test_fill_markers_mask_exactly_the_filled_cells(archive, local_config, marker):
    """NaN exactly where the file holds the marker, the exact decoded value everywhere else."""
    src, registry, config = archive
    months = make_months(src, ["2020-01-01"], marker=marker)
    repo = open_repo(local_config, config, src)
    run_all(repo, months, registry)
    main = xr.open_zarr(repo.readonly_session("main").store, group=VAR, consolidated=False)
    got = b2.decode(main, VAR).values
    raw = xr.open_dataset(months[0].url.removeprefix("file://"), mask_and_scale=False)[VAR]
    filled = raw.values == FILL
    assert filled.sum() == 3
    np.testing.assert_array_equal(np.isnan(got), filled)
    expect = raw.values[~filled] * 0.01 + 250.0
    np.testing.assert_allclose(got[~filled], expect, rtol=1e-12, atol=0)
    np.testing.assert_allclose(got, local_open(months[0])[VAR].values, rtol=1e-12, atol=0)


def test_decode_masks_a_marker_set_on_the_group_itself():
    """A dataset whose variable carries the marker as an attribute masks the same cells."""
    raw = np.array([[[1, FILL], [3, 4]]], dtype="int32")
    for key in ("_FillValue", "missing_value"):
        ds = xr.Dataset(
            {
                VAR: (("time", "lat", "lon"), raw, {key: np.int32(FILL)}),
                "scale_factor": ("time", np.array([0.5])),
                "add_offset": ("time", np.array([10.0])),
            }
        )
        got = b2.decode(ds, VAR).values
        np.testing.assert_array_equal(got, [[[10.5, np.nan], [11.5, 12.0]]])


def test_generic_open_does_not_apply_scale_or_offset(archive, local_config):
    """Plain xarray gives the raw integers: decode() is the only way to unpack."""
    src, registry, config = archive
    months = make_months(src, ["2020-01-01"])
    repo = open_repo(local_config, config, src)
    run_all(repo, months, registry)
    main = xr.open_zarr(repo.readonly_session("main").store, group=VAR, consolidated=False)
    raw = xr.open_dataset(months[0].url.removeprefix("file://"), mask_and_scale=False)[VAR]
    np.testing.assert_array_equal(main[VAR].values, raw.values)
    assert not np.allclose(main[VAR].values, local_open(months[0])[VAR].values)


def test_late_group_is_read_back(archive, local_config):
    """A month stored in late/ is compared with its file, and a wrong value there fails."""
    src, registry, config = archive
    months = make_months(src, ["2020-01-01", "2020-02-01", "2020-03-01"])
    repo = open_repo(local_config, config, src)
    run_all(repo, [months[0], months[2]], registry)
    assert run_all(repo, months, registry)["late"] == 6
    session = repo.readonly_session("main")
    assert (
        pd.Timestamp("2020-02-01")
        in xr.open_zarr(session.store, group=f"late/{VAR}", consolidated=False).indexes["time"]
    )

    def tampered(month):
        ds = local_open(month).load()
        ds[VAR] = ds[VAR] + (1 if month.month.month == 2 else 0)
        return ds

    with pytest.raises(AssertionError):
        b2.readback(repo, "c2", "1hr", {VAR: months[1:2]}, tampered)


def test_readback_counts_per_variable(archive, local_config):
    """A variable with nothing stored fails even when another variable was checked."""
    src, registry, config = archive
    months = make_months(src, ["2020-01-01"])
    repo = open_repo(local_config, config, src)
    run_all(repo, months, registry)
    ghost = [b2.Month("pr", pd.Timestamp("2020-01-01"), months[0].url, "v1")]
    with pytest.raises(AssertionError, match="none of the files"):
        b2.readback(repo, "c2", "1hr", {VAR: months, "pr": ghost}, local_open)


def test_odd_names_and_missing_months_are_reported():
    """An unexpected file name and a gap between months are returned as problems."""
    base = f"{b2.BUCKET}/{b2.source_dir('c2', '1hr')}/{VAR}"
    stem = f"{VAR}_AUST-04_ERA5_historical_hres_BOM_BARRA-C2_v1_1hr"

    class FS:
        def ls(self, path, detail=False):
            if path == base:
                return [f"{base}/v20250528"]
            return [
                f"{path}/{stem}_202001-202001.nc",
                f"{path}/{stem}_202003-202003.nc",
                f"{path}/{stem}_2020-04.nc",
            ]

    problems: list[str] = []
    got = b2.list_months(
        "c2", "1hr", VAR, pd.Timestamp("2020-01-01"), pd.Timestamp("2020-12-01"), FS(), problems
    )
    assert len(got) == 2
    assert any("unexpected file name" in p for p in problems)
    assert any("missing months" in p and "2020-02" in p for p in problems)


def test_main_exits_nonzero_on_listing_problems(monkeypatch):
    """A run that listed problems still runs but exits 1."""
    from planetary_datasets.providers.virtualized import virtual_repo

    monkeypatch.setattr(b2, "_filesystem", lambda: None)
    monkeypatch.setattr(b2, "make_registry", lambda: None)
    monkeypatch.setattr(virtual_repo, "open_virtual_repo", lambda *a, **k: None)
    monkeypatch.setattr(b2, "run", lambda *a, **k: {})

    def listing(product, freq, variable, start, end, fs, problems):
        problems.append("tas: missing months ['2020-02']")
        return []

    monkeypatch.setattr(b2, "list_months", listing)
    argv = ["--variables", VAR, "--start", "2020-01", "--end", "2020-03"]
    assert b2.main(argv) == 1
    monkeypatch.setattr(b2, "list_months", lambda *a, **k: [])
    assert b2.main(argv) == 0


@pytest.mark.parametrize("batch", [1, 2])
def test_unopenable_file_stops_the_run_before_newer_months_are_committed(
    archive, local_config, monkeypatch, batch
):
    """After retries a file that will not open raises, and the stored times do not change."""
    src, registry, config = archive
    months = make_months(src, ["2020-01-01", "2020-02-01", "2020-03-01"])
    repo = open_repo(local_config, config, src)
    run_all(repo, months[:1], registry)
    before = xr.open_zarr(
        repo.readonly_session("main").store, group=VAR, consolidated=False
    ).time.values.copy()
    real = b2.open_one
    attempts = []

    def down(month, reg):
        if month.month == months[1].month:
            attempts.append(month.url)
            raise OSError("connection reset")
        return real(month, reg)

    monkeypatch.setattr(b2, "open_one", down)
    with pytest.raises(OSError):
        run_all(repo, months, registry, batch=batch)
    assert len(attempts) == 4
    after = xr.open_zarr(
        repo.readonly_session("main").store, group=VAR, consolidated=False
    ).time.values
    np.testing.assert_array_equal(after, before)
    assert b2.stored_group(repo.readonly_session("main"), f"late/{VAR}") is None

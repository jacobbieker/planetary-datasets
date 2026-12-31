"""Offline tests for the CaSR v3.2 virtual store, on tiny files shaped like ECCC's."""

from __future__ import annotations

import icechunk
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import casr_v32 as cs

VAR = "CaSR_v3.2_A_TT_1.5m"
VAR2 = "CaSR_v3.2_P_P0_SFC"
REAL_VARIABLES = list(cs.EXPECTED_VARIABLES)


def fake_day(path, day: str, seed: int, ntime=4, ny=3, nx=5, raw="f4", packed=False):
    """One daily file: two variables chunked per time step, 2-D lat/lon and a grid mapping.

    ``raw`` is the stored dtype; ``packed`` stores int16 with scale_factor/add_offset.
    """
    rng = np.random.default_rng(seed)
    times = pd.Timestamp(day) + pd.Timedelta(hours=13) + pd.to_timedelta(np.arange(ntime), "h")
    ds = xr.Dataset(coords={"time": times.values, "rlat": np.arange(ny, dtype="f4")})
    ds = ds.assign_coords(rlon=("rlon", np.arange(nx, dtype="f4")))
    ds = ds.assign_coords(
        lat=(("rlat", "rlon"), rng.uniform(40, 60, (ny, nx)).astype("f4")),
        lon=(("rlat", "rlon"), rng.uniform(-120, -60, (ny, nx)).astype("f4")),
    )
    for name in (VAR, VAR2):
        if packed:
            data = rng.integers(0, 5000, (ntime, ny, nx)).astype("i2")
        else:
            data = rng.uniform(-30, 30, (ntime, ny, nx)).astype(raw)
            data[0, 0, 0] = 1e30
        ds[name] = (("time", "rlat", "rlon"), data)
        ds[name].attrs.update({"units": "deg_C", "missing_value": 1e30})
        if packed:
            ds[name].attrs.update({"scale_factor": np.float32(0.01), "add_offset": 250.0 + seed})
    ds["rotated_pole"] = ((), np.int32(0))
    ds.attrs.update(
        {"Conventions": "CF-1.6", "licence": f"Produced by ECCC. License: {cs.LICENCE_URL}"}
    )
    enc = {
        name: {"zlib": True, "chunksizes": (1, ny, nx), **({} if packed else {"_FillValue": 1e30})}
        for name in (VAR, VAR2)
    }
    enc["time"] = {"units": f"hours since {times[0]:%Y-%m-%dT%H:%M:%S}", "dtype": "float64"}
    ds.to_netcdf(path, encoding=enc)


@pytest.fixture(autouse=True)
def two_variables(monkeypatch):
    """The fake files hold two of the 38 variables."""
    monkeypatch.setattr(cs, "EXPECTED_VARIABLES", [VAR, VAR2])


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


def make_days(src, days, kinds=None, **kwargs):
    """Write one file per day and return their :class:`Day` entries."""
    out = []
    for i, day in enumerate(days):
        path = src / f"{day.replace('-', '')}12.nc"
        fake_day(path, day, i, **{**kwargs, **(kinds[i] if kinds else {})})
        out.append(cs.Day(pd.Timestamp(day), f"file://{path}"))
    return out


def open_repo(local_config, config, src, name="test/casr.icechunk"):
    """The store opened for writing and authorised to read its source files."""
    return icechunk.Repository.open_or_create(
        local_config.icechunk_storage(name),
        config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {f"file://{src}/": icechunk.credentials.LocalFileSystemAccess}
        ),
    )


def local_open(day):
    """The source file opened directly."""
    return xr.open_dataset(day.url.removeprefix("file://"))


def stored(repo, path=cs.GROUP):
    """A group of the store, read back."""
    return xr.open_zarr(repo.readonly_session("main").store, group=path, consolidated=False)


def claim(repo):
    """The writer claim context."""
    from planetary_datasets.providers.odim.pvol import writer_claim

    return writer_claim(repo, "t")


def test_store_prefix_is_under_bkr():
    """The store lives under the bkr/ product folder."""
    assert cs.STORE_PREFIX == "bkr/ifs/virtualized/casr_v32_1hr.icechunk"


def test_names_and_listing():
    """Listing takes the daily files in range and reports odd names and missing days."""
    page = "".join(
        f'<a href="{n}">{n}</a>'
        for n in ["1968010112.nc", "1968010312.nc", "1968010400.nc", "readme.txt", "1968010512.nc"]
    )
    problems: list[str] = []
    got = cs.list_days(
        pd.Timestamp("1968-01-01"), pd.Timestamp("1968-01-04"), lambda url: page, problems, "u/"
    )
    assert [d.day for d in got] == [pd.Timestamp("1968-01-01"), pd.Timestamp("1968-01-03")]
    assert got[0].url == "u/1968010112.nc" and got[0].start == pd.Timestamp("1968-01-01 13:00")
    assert any("unexpected file name 1968010400.nc" in p for p in problems)
    assert any("missing days" in p and "1968-01-02" in p for p in problems)
    assert cs.parse_name("19680132.nc") is None


def test_listing_is_retried(monkeypatch):
    """A transient failure of the index fetch is retried."""
    calls = {"n": 0}

    def fetch(url):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("reset")
        return '<a href="1968010112.nc">x</a>'

    monkeypatch.setattr(cs, "with_retries", lambda f, w, pause=None: _retry(f))
    got = cs.list_days(pd.Timestamp("1968-01-01"), pd.Timestamp("1968-01-02"), fetch)
    assert len(got) == 1 and calls["n"] == 2


def _retry(call):
    try:
        return call()
    except OSError:
        return call()


def test_append_orders_late_and_values_match(archive, local_config):
    """Days append in order, an older day lands in late/, and values match the files."""
    src, registry, config = archive
    days = make_days(src, ["2020-01-01", "2020-01-02", "2020-01-03", "2020-01-04"])
    repo = open_repo(local_config, config, src)
    with claim(repo):
        first = cs._append(repo, [days[0], days[2]], registry, 1, 0)
        got = cs._append(repo, days, registry, 1, 0)
        again = cs._append(repo, days, registry, 1, 0)
    assert first["appended"] == 8 and got["appended"] == 4 and got["late"] == 4
    assert again == {"appended": 0, "late": 0}
    main, late = stored(repo), stored(repo, "late/casr")
    assert main.indexes["time"].is_monotonic_increasing and main.indexes["time"].is_unique
    assert pd.Timestamp("2020-01-02 13:00") in late.indexes["time"]
    assert "Open Government Licence - Canada" in main.attrs["license"]
    assert "doi:10.5194/hess-25-4917-2021" in main.attrs["attribution"]
    assert "no data copied" in main.attrs["virtual_source"]
    assert cs.LICENCE_URL in main.attrs["source_licence"]
    assert main.lat.shape == (3, 5)
    import zarr

    attrs = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs
    assert "Open Government Licence" in attrs["license"] and attrs["version"] == "CaSR v3.2"
    for name in (VAR, VAR2):
        want = local_open(days[3])[name].values
        sel = main.sel(time=slice("2020-01-04 13:00", "2020-01-04 23:00"))
        np.testing.assert_allclose(cs.decode(sel, name).values, want, rtol=1e-12)
    assert main["scale_factor"].dims == ("time", "variable") and main.sizes["time"] == 12
    assert (main["scale_factor"] == 1).all() and (main["add_offset"] == 0).all()


def test_fill_value_is_masked_exactly(archive, local_config):
    """Only the fill value becomes NaN, from both _FillValue and missing_value."""
    src, registry, config = archive
    days = make_days(src, ["2020-01-01"])
    repo = open_repo(local_config, config, src)
    cs.run(repo, days, registry, local_open, workers=1, pause=0)
    main = stored(repo)
    nan = np.isnan(cs.decode(main, VAR).values)
    assert nan.sum() == 1 and nan[0, 0, 0]
    raw = xr.open_zarr(
        repo.readonly_session("main").store,
        group=cs.GROUP,
        consolidated=False,
        mask_and_scale=False,
    )
    assert raw[VAR].values[0, 0, 0] == np.float32(1e30)
    for attrs in ({"missing_value": 1e30}, {"_FillValue": 1e30}):
        plain = raw[VAR].copy(deep=True).load()
        plain.attrs, plain.encoding = attrs, {}
        plain.values[1, 1, 1] = np.float32(1e30)
        plain.values[2, 2, 2] = np.float32(1e29)
        out = cs.decode(raw.assign({VAR: plain}), VAR).values
        assert np.isnan(out).sum() == 2 and np.isnan(out[1, 1, 1]) and not np.isnan(out[2, 2, 2])
        np.testing.assert_allclose(out[2, 2, 2], 1e29, rtol=1e-6)


def test_base64_fill_value_is_a_number():
    """The HDF parser's base64 double _FillValue becomes a float."""
    import base64

    attrs = {"_FillValue": base64.b64encode(np.float64(1e30).tobytes()).decode()}
    cs._clean_fill(attrs)
    assert attrs["_FillValue"] == 1e30


def test_packing_differs_per_day_and_decodes(archive, local_config):
    """Packed days keep integers with per-day offsets, and decode to the files' values."""
    src, registry, config = archive
    days = make_days(src, ["2020-01-01", "2020-01-02", "2020-01-03"], kinds=[{"packed": True}] * 3)
    repo = open_repo(local_config, config, src)
    assert cs.run(repo, days, registry, local_open, workers=1, pause=0)["checked"] == 3
    main = stored(repo)
    assert set(np.unique(main["scale_factor"].values)) == {np.float32(0.01).item()}
    assert main["add_offset"].values[0, 0] == 250.0 and main["add_offset"].values[8, 0] == 252.0
    for i in (0, 1, 2):
        sel = main.sel(time=slice(days[i].start, days[i].start + pd.Timedelta(hours=3)))
        np.testing.assert_allclose(
            cs.decode(sel, VAR).values, local_open(days[i])[VAR].values, rtol=1e-6
        )
    # Generic xarray gives raw integers: decode() is the only way to unpack.
    assert main[VAR].isel(time=0).dtype.kind in "iuf"


def test_transient_open_failure_retried_persistent_one_stops_before_newer_commit(
    archive, local_config, monkeypatch
):
    """A failing open is retried; one that keeps failing raises and leaves stored times as were."""
    src, registry, config = archive
    days = make_days(src, ["2020-01-01", "2020-01-02", "2020-01-03"])
    real = cs.open_one
    calls = {"n": 0}

    def flaky(day, reg):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("reset")
        return real(day, reg)

    monkeypatch.setattr(cs, "open_one", flaky)
    repo = open_repo(local_config, config, src)
    with claim(repo):
        assert cs._append(repo, days[:1], registry, 1, 0)["appended"] == 4
    times = stored(repo).time.values.copy()

    def down(day, reg):
        if day.day == days[1].day:
            raise OSError("down")
        return real(day, reg)

    monkeypatch.setattr(cs, "open_one", down)
    with claim(repo), pytest.raises(OSError):
        cs._append(repo, days[1:], registry, 1, 0)
    np.testing.assert_array_equal(stored(repo).time.values, times)


def test_file_not_found_is_not_retried(archive, monkeypatch):
    """A missing file fails at once."""
    src, registry, _ = archive
    calls = {"n": 0}

    def gone(day, reg):
        calls["n"] += 1
        raise FileNotFoundError(day.url)

    monkeypatch.setattr(cs, "open_one", gone)
    day = cs.Day(pd.Timestamp("2020-01-01"), "file:///nope")
    with pytest.raises(FileNotFoundError):
        cs.build_virtual_dataset([day], registry, 1, 0)
    assert calls["n"] == 1


def test_first_time_must_match_the_name(archive, local_config):
    """A file whose first step is not 13:00 of its named day is refused."""
    src, registry, config = archive
    days = make_days(src, ["2020-01-01"])
    wrong = cs.Day(pd.Timestamp("2020-01-02"), days[0].url)
    with pytest.raises(ValueError, match="expected"):
        cs.open_one(wrong, registry)


def test_run_holds_one_claim_reads_back_and_detects_wrong_values(
    archive, local_config, monkeypatch
):
    """One claim spans all batches, the readback runs, and a wrong value fails it."""
    import zarr

    src, registry, config = archive
    days = make_days(src, ["2020-01-01", "2020-01-02", "2020-01-03"])
    repo = open_repo(local_config, config, src)
    seen = []
    real = cs._append

    def spy(repo_, *args):
        root = zarr.open_group(repo_.readonly_session("main").store, mode="r")
        seen.append(root.attrs.get("writer"))
        return real(repo_, *args)

    monkeypatch.setattr(cs, "_append", spy)
    total = cs.run(repo, days, registry, local_open, batch=1, workers=1, pause=0)
    assert total["appended"] == 12 and total["checked"] == 3
    assert len(seen) == 3 and seen[1] == seen[2] and seen[1]
    assert zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["writer"] == ""

    def tampered(day):
        ds = local_open(day).load()
        ds[VAR2] = ds[VAR2] + 1
        return ds

    with pytest.raises(AssertionError):
        cs.readback(repo, days, tampered)

    def tampered_last_step(day):
        ds = local_open(day).load()
        ds[VAR].values[-1, 1, 1] += 1
        return ds

    with pytest.raises(AssertionError):
        cs.readback(repo, days, tampered_last_step)


def test_late_group_is_read_back(archive, local_config):
    """A day stored in late/ is compared with its file."""
    src, registry, config = archive
    days = make_days(src, ["2020-01-01", "2020-01-02", "2020-01-03"])
    repo = open_repo(local_config, config, src)
    cs.run(repo, [days[0], days[2]], registry, local_open, workers=1, pause=0)
    got = cs.run(repo, days, registry, local_open, workers=1, pause=0)
    assert got["late"] == 4 and got["checked"] == 3

    def tampered(day):
        ds = local_open(day).load()
        ds[VAR] = ds[VAR] + (1 if day.day.day == 2 else 0)
        return ds

    with pytest.raises(AssertionError):
        cs.readback(repo, days[1:2], tampered)


def test_readback_fails_when_nothing_is_stored(archive, local_config):
    """Days that are not in the store fail the readback."""
    src, registry, config = archive
    days = make_days(src, ["2020-01-01"])
    repo = open_repo(local_config, config, src)
    with pytest.raises(AssertionError, match="none of the files"):
        cs.readback(repo, days, local_open)


def test_main_exits_nonzero_on_listing_problems(monkeypatch):
    """A run that listed problems still runs but exits 1."""
    from planetary_datasets.providers.virtualized import virtual_repo

    monkeypatch.setattr(cs, "make_registry", lambda: None)
    monkeypatch.setattr(virtual_repo, "open_virtual_repo", lambda *a, **k: None)
    monkeypatch.setattr(cs, "run", lambda *a, **k: {})

    def listing(start, end, problems=None, **kwargs):
        problems.append("missing days ['2020-01-02']")
        return []

    monkeypatch.setattr(cs, "list_days", listing)
    argv = ["--start", "2020-01-01", "--end", "2020-01-03"]
    assert cs.main(argv) == 1
    monkeypatch.setattr(cs, "list_days", lambda *a, **k: [])
    assert cs.main(argv) == 0


def test_expected_variables_are_the_38():
    """The pinned list is the 38 distinct CaSR variables."""
    real = REAL_VARIABLES
    assert len(real) == 38 and len(set(real)) == 38
    assert all(v.startswith("CaSR_v3.2_") for v in real)


@pytest.mark.parametrize("licence", [None, "All rights reserved", "https://example.com/other"])
def test_missing_or_different_licence_fails_the_run(archive, local_config, licence):
    """A file whose own licence is absent or not OGL-Canada stops the run, nothing is stored."""
    src, registry, config = archive
    days = make_days(src, ["2020-01-01"])
    ds = xr.load_dataset(days[0].url.removeprefix("file://"))
    path = days[0].url.removeprefix("file://")
    if licence is None:
        del ds.attrs["licence"]
    else:
        ds.attrs["licence"] = licence
    enc = {n: {"chunksizes": (1, 3, 5)} for n in (VAR, VAR2)}
    ds.to_netcdf(path + ".new", encoding=enc)
    import os

    os.replace(path + ".new", path)
    repo = open_repo(local_config, config, src)
    with claim(repo), pytest.raises(cs.SourceChanged, match="licence"):
        cs._append(repo, days, registry, 1, 0)
    assert cs.stored_group(repo.readonly_session("main"), cs.GROUP) is None


def test_dropped_variable_fails_the_run(archive, local_config, monkeypatch):
    """A file without one of the expected variables stops the run."""
    src, registry, config = archive
    days = make_days(src, ["2020-01-01"])
    monkeypatch.setattr(cs, "EXPECTED_VARIABLES", [VAR, VAR2, "CaSR_v3.2_P_TT_1.5m"])
    repo = open_repo(local_config, config, src)
    with claim(repo), pytest.raises(cs.SourceChanged, match="missing variables"):
        cs._append(repo, days, registry, 1, 0)


def test_listing_failure_is_retried_boundedly(monkeypatch):
    """A listing that keeps failing raises after the bounded retries."""
    calls = {"n": 0}

    def fetch(url):
        calls["n"] += 1
        raise OSError("down")

    import time

    monkeypatch.setattr(time, "sleep", lambda s: None)
    with pytest.raises(OSError):
        cs.list_days(pd.Timestamp("1968-01-01"), pd.Timestamp("1968-01-02"), fetch)
    assert calls["n"] == 4

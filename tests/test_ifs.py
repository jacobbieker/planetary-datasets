"""Offline tests for the IFS HRES analysis provider. Nothing here touches the network."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import requests
import xarray as xr

from helpers import read_store
from planetary_datasets.providers import ifs
from planetary_datasets.providers.ifs import (
    ATMOSPHERE_VAR_CODES,
    SURFACE_VAR_CODES,
    IFSAnalysisProvider,
    IFSRegriddedAnalysisProvider,
    _analysis_stamp,
    _regridded_path,
    atmosphere_url,
    merge_surface_and_atmosphere,
    surface_url,
    to_float16_except,
    url_is_absent,
)

DAY = pd.Timestamp("2026-01-02")


def _grid(long_name: str, times, values, level: bool = False):
    lat = np.linspace(-10, 10, 4)
    lon = np.linspace(0, 350, 5)
    if level:
        levels = np.array([1000.0, 500.0])
        data = np.full((len(times), len(levels), lat.size, lon.size), values, dtype="float32")
        da = xr.DataArray(
            data,
            dims=("time", "level", "latitude", "longitude"),
            coords={"time": times, "level": levels, "latitude": lat, "longitude": lon},
        )
    else:
        data = np.full((len(times), lat.size, lon.size), values, dtype="float32")
        da = xr.DataArray(
            data,
            dims=("time", "latitude", "longitude"),
            coords={"time": times, "latitude": lat, "longitude": lon},
        )
    da.attrs["long_name"] = long_name
    return da


@pytest.fixture
def analysis_pair():
    """A tiny stand-in for the merged surface and pressure-level analyses."""
    times = pd.date_range(DAY, periods=4, freq="6h")
    surface = xr.Dataset(
        {
            "2t": _grid("2 metre temperature", times, 280.0),
            "sp": _grid("Surface pressure", times, 101325.0),
            "lsm": _grid("Land-sea mask", times, 1.0),
            "utc_date": _grid("UTC date", times, 0.0),
        }
    )
    atmos = xr.Dataset(
        {
            "t": _grid("Temperature", times, 250.0, level=True),
            "q": _grid("Specific humidity", times, 0.004, level=True),
            "d": _grid("Divergence", times, 0.0, level=True),
        }
    )
    return surface, atmos


@pytest.fixture
def merged(analysis_pair):
    return merge_surface_and_atmosphere(*analysis_pair)


@pytest.mark.parametrize(
    ("url", "fragment"),
    [
        # 100 m winds live in table 228, not 128.
        (surface_url(DAY, "246", "100u"), "ec.oper.an.sfc/202601/ec.oper.an.sfc.228_246_100u.regn1280sc.20260102.nc"),
        (surface_url(DAY, "167", "2t"), "128_167_2t"),
        # Winds are on the vector grid, everything else on the scalar one.
        (
            atmosphere_url(DAY, "12", "131", "u", suffix="grb"),
            "ec.oper.an.pl/202601/ec.oper.an.pl.128_131_u.regn1280uv.2026010212.grb",
        ),
        (atmosphere_url(DAY, "00", "130", "t"), "regn1280sc"),
    ],
    ids=["surface-100m-wind", "surface-2t", "atmosphere-wind", "atmosphere-scalar"],
)
def test_urls_match_the_archive_layout(url, fragment):
    assert fragment in url


def test_urls_cover_every_variable_and_hour():
    provider = IFSAnalysisProvider()
    urls = provider.urls(DAY)
    assert len(urls) == len(SURFACE_VAR_CODES) + 4 * len(ATMOSPHERE_VAR_CODES)
    assert len(set(urls)) == len(urls)


def test_analysis_stamp_survives_the_regrid_suffix():
    raw = "ec.oper.an.pl.128_130_t.regn1280sc.2026010218.grb"
    assert _analysis_stamp(raw) == "2026010218"
    regridded = _regridded_path(pathlib.Path(raw), [1.0, 1.0])
    assert regridded.name.endswith(".2026010218.regrid_1.0_1.0.grb")
    assert _analysis_stamp(regridded) == "2026010218"


def test_regridded_path_distinguishes_anisotropic_grids():
    raw = pathlib.Path("ec.oper.an.pl.128_130_t.regn1280sc.2026010218.grb")
    assert _regridded_path(raw, [1.0, 0.5]) != _regridded_path(raw, [1.0, 1.0])


def test_to_float16_except_keeps_the_named_variables(analysis_pair):
    surface, _ = analysis_pair
    out = to_float16_except(surface, keep={"sp"})
    assert out["sp"].dtype == np.float32
    assert out["2t"].dtype == np.float16


def test_merge_renames_by_long_name_and_drops_static_and_metadata(merged):
    assert "2_metre_temperature" in merged.data_vars
    assert "temperature" in merged.data_vars
    # land-sea mask is static, divergence is dropped, utc_date is bookkeeping.
    assert "land-sea_mask" not in merged.data_vars
    assert "divergence" not in merged.data_vars
    assert not any("utc_date" in v for v in merged.data_vars)


def test_merge_applies_the_precision_policy(merged, analysis_pair):
    assert merged["specific_humidity"].dtype == np.float32
    assert merged["surface_pressure"].dtype == np.float32
    assert merged["temperature"].dtype == np.float16

    ds32 = merge_surface_and_atmosphere(*analysis_pair, float16=False)
    assert ds32["temperature"].dtype == np.float32


def test_merge_normalises_longitudes(merged):
    assert float(merged.longitude.min()) >= -180
    assert float(merged.longitude.max()) <= 180
    assert (merged.longitude.diff("longitude") > 0).all()


def test_surface_suffix_disambiguates_colliding_long_names():
    times = pd.date_range(DAY, periods=1, freq="6h")
    surface = xr.Dataset({"z": _grid("Geopotential", times, 1.0)})
    atmos = xr.Dataset({"z": _grid("Geopotential", times, 2.0, level=True)})
    ds = merge_surface_and_atmosphere(surface, atmos, surface_suffix="_sfc")
    assert "geopotential_sfc" in ds.data_vars
    assert "geopotential" in ds.data_vars
    # Both are on the keep list, so neither is downcast.
    assert ds["geopotential_sfc"].dtype == np.float32
    assert ds["geopotential"].dtype == np.float32


def test_static_and_dropped_vars_go_even_with_a_surface_suffix(analysis_pair):
    surface, atmos = analysis_pair
    ds = merge_surface_and_atmosphere(surface, atmos, surface_suffix="_sfc")
    assert "land-sea_mask_sfc" not in ds.data_vars
    assert "2_metre_temperature_sfc" in ds.data_vars


def test_levels_are_sorted_descending(analysis_pair):
    surface, atmos = analysis_pair
    ds = merge_surface_and_atmosphere(surface, atmos.sortby("level"))
    assert list(ds.level.values) == [1000.0, 500.0]


def test_process_splits_inputs_by_archive_marker(tmp_path, analysis_pair, local_config):
    surface, atmos = analysis_pair
    sfc_path = tmp_path / "ec.oper.an.sfc.128_167_2t.regn1280sc.20260102.nc"
    pl_path = tmp_path / "ec.oper.an.pl.128_130_t.regn1280sc.2026010200.nc"
    surface[["2t"]].to_netcdf(sfc_path)
    atmos[["t"]].to_netcdf(pl_path)

    provider = IFSAnalysisProvider(config=local_config)
    ds = provider.process([str(sfc_path), str(pl_path)], DAY)
    assert "2_metre_temperature" in ds.data_vars
    assert "temperature" in ds.data_vars


def test_process_rejects_a_partial_day(local_config):
    provider = IFSAnalysisProvider(config=local_config)
    with pytest.raises(ValueError, match="surface and pressure-level"):
        provider.process(["ec.oper.an.sfc.128_167_2t.regn1280sc.20260102.nc"], DAY)


def _fail_downloads(monkeypatch, absent: bool):
    """Make every download fail, with the archive probe reporting the file ``absent`` or not."""
    monkeypatch.setattr(ifs, "download_one", lambda url, dest, **kw: None)
    monkeypatch.setattr(ifs, "url_is_absent", lambda url: absent)


def test_fetch_skips_a_day_the_archive_does_not_have(monkeypatch, tmp_path, local_config):
    _fail_downloads(monkeypatch, absent=True)
    assert IFSAnalysisProvider(config=local_config).fetch(DAY, temp_dir=tmp_path) == []


def test_fetch_raises_when_a_download_fails_but_the_file_exists(monkeypatch, tmp_path, local_config):
    _fail_downloads(monkeypatch, absent=False)
    with pytest.raises(RuntimeError, match="failed to download"):
        IFSAnalysisProvider(config=local_config).fetch(DAY, temp_dir=tmp_path)


def test_url_is_absent_treats_a_failed_probe_as_present(monkeypatch):
    def boom(*args, **kwargs):
        raise requests.ConnectionError("no route to host")

    monkeypatch.setattr(requests, "head", boom)
    assert url_is_absent("https://example.invalid/file.nc") is False


def test_fetch_returns_every_downloaded_file(monkeypatch, tmp_path, local_config):
    provider = IFSAnalysisProvider(config=local_config)

    def fake_download(url, dest, **kwargs):
        dest.write_bytes(b"x")
        return dest

    monkeypatch.setattr(ifs, "download_one", fake_download)
    paths = provider.fetch(DAY, temp_dir=tmp_path)
    assert len(paths) == len(provider.urls(DAY))


def test_run_partition_round_trips_through_a_local_store(monkeypatch, merged, local_config):
    provider = IFSAnalysisProvider(config=local_config)
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: ["sfc", "pl"])
    monkeypatch.setattr(provider, "process", lambda files, it, temp_dir=None, **kw: merged)
    assert provider.run_partition(DAY) is True

    stored = read_store(provider)
    assert DAY.to_numpy() in stored.time.values
    assert "temperature" in stored.data_vars
    # Second run is a no-op, the timestep is already there.
    assert provider.run_partition(DAY) is False


def test_appends_follow_the_axis_order_of_the_old_scripts_store(merged, local_config):
    """The public store runs 0..180,-180..0 in longitude and ascending in level."""
    provider = IFSAnalysisProvider(config=local_config)
    old = merged.isel(level=slice(None, None, -1))
    old = old.isel(longitude=np.argsort(old.longitude.values % 360))
    assert provider.write_to_icechunk(provider.get_icechunk_repo(), old)

    later = merged.assign_coords(time=merged.time + pd.Timedelta(1, "D"))
    assert provider.write_to_icechunk(provider.get_icechunk_repo(), later)

    stored = read_store(provider)
    np.testing.assert_array_equal(stored.longitude.values, old.longitude.values)
    np.testing.assert_array_equal(stored.level.values, old.level.values)
    expected = later.temperature.sel(level=old.level.values, longitude=old.longitude.values)
    xr.testing.assert_equal(stored.temperature.sel(time=later.time.values).load(), expected.load())


def test_regrid_provider_bucket_can_be_overridden(local_config):
    provider = IFSRegriddedAnalysisProvider(
        config=local_config, bucket="some-other-bucket", region="eu-west-1"
    )
    assert provider.config.bucket == "some-other-bucket"
    assert provider.config.region == "eu-west-1"
    assert provider.suffix == "grb"
    assert provider.grid == [1.0, 1.0]
    assert provider.surface_suffix == "_sfc"
    assert provider.float16 is False
    assert provider.store_prefix == "bkr/ifs/hres_analysis_1deg.icechunk"
    assert provider.drop_unused is False


def test_regrid_provider_store_follows_the_grid(local_config):
    quarter = IFSRegriddedAnalysisProvider(config=local_config, grid=(0.25, 0.25))
    assert quarter.store_prefix == "bkr/ifs/hres_analysis_025deg.icechunk"
    with pytest.raises(ValueError, match="no store for grid"):
        IFSRegriddedAnalysisProvider(config=local_config, grid=(0.5, 0.5))
    odd = IFSRegriddedAnalysisProvider(
        config=local_config, grid=(0.5, 0.5), store_prefix="x/y.icechunk"
    )
    assert odd.store_prefix == "x/y.icechunk"


def test_regrid_provider_refuses_float16(local_config):
    with pytest.raises(ValueError, match="float32"):
        IFSRegriddedAnalysisProvider(config=local_config, float16=True)


def test_unused_fields_are_kept_when_asked():
    t = pd.date_range("2026-01-02", periods=1)
    surface = xr.Dataset({"chnk": _grid("Charnock", t, 1.0)})
    atmos = xr.Dataset({"t": _grid("Temperature", t, 2.0, level=True)})
    kept = merge_surface_and_atmosphere(surface, atmos, surface_suffix="", drop_unused=False)
    assert "charnock" in kept
    assert "charnock" not in merge_surface_and_atmosphere(surface, atmos, surface_suffix="")


def test_regrid_provider_falls_back_to_the_configured_bucket(local_config):
    provider = IFSRegriddedAnalysisProvider(config=local_config)
    assert provider.config.bucket == local_config.bucket


def test_provider_rejects_regridding_netcdf():
    with pytest.raises(ValueError, match="only supported for the 'grb'"):
        IFSAnalysisProvider(suffix="nc", grid=(1.0, 1.0))


def test_provider_rejects_an_unknown_suffix():
    with pytest.raises(ValueError, match="must be 'nc' or 'grb'"):
        IFSAnalysisProvider(suffix="zarr")


class _Window:
    def __init__(self, start):
        self.start = start


class _Context:
    def __init__(self, start):
        self.partition_time_window = _Window(pd.Timestamp(start))


class _FakeProvider:
    name = "fake"
    store_path = "fake.icechunk"

    def __init__(self, repo):
        self.repo = repo
        self.ran = []

    def get_icechunk_repo(self):
        return self.repo

    def missing_timesteps(self, partition):
        return list(partition)

    def run_partition(self, it):
        self.ran.append(it)
        return True


def _store_with_tip(tmp_path, tip):
    import icechunk

    from planetary_datasets.common.store import write_to_icechunk

    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path)))
    ds = xr.Dataset({"v": (("time",), [1.0])}, coords={"time": [np.datetime64(tip)]})
    write_to_icechunk(repo, ds)
    return repo


def test_a_partition_one_day_past_the_tip_runs(tmp_path):
    from dags.assets.ifs import _materialize

    provider = _FakeProvider(_store_with_tip(tmp_path, "2026-12-24T18:00"))
    _materialize(_Context("2026-12-25"), provider)
    assert provider.ran == [pd.Timestamp("2026-12-25")]


def test_a_partition_far_past_the_tip_fails_loudly(tmp_path):
    from dags.assets.ifs import _materialize

    provider = _FakeProvider(_store_with_tip(tmp_path, "2016-05-29T18:00"))
    with pytest.raises(RuntimeError, match="backfill the gap in order first"):
        _materialize(_Context("2026-12-26"), provider)
    assert provider.ran == []

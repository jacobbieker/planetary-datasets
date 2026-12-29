"""Offline tests for the DWD ICON providers. Nothing here touches the network."""

from __future__ import annotations

import dataclasses
import datetime as dt
import os
import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets import config as config_module
from planetary_datasets.common.codec_level import WRITE_CLEVEL_ENV
from planetary_datasets.common.store import split_manifests_along
from planetary_datasets.config import MissingCredential
from planetary_datasets.providers import icon


@pytest.fixture
def eu_subset():
    """A tiny ICON-EU variant, small enough to enumerate its URLs in a test."""
    return dataclasses.replace(
        icon.EUROPE_CONFIG,
        store_prefix="bkr/icon/test_eu.icechunk",
        vars_2d=["t_2m"],
        vars_3d=["t@500", "t@850"],
        f_steps=[0, 1],
    )


@pytest.fixture
def art_subset():
    """A tiny ICON-ART variant, which uses the newer path-based layout."""
    return dataclasses.replace(
        icon.GLOBAL_ART_ANALYSIS_CONFIG,
        store_prefix="bkr/icon/test_art.icechunk",
        vars_2d=["T_2M"],
        vars_3d=["FI@50000"],
        vars_model=["T@120"],
        vars_soil=["T_SO@0.0"],
        vars_wavelength=["CEIL_BSC_DUST@532@120"],
        vars_invariant=["clat"],
        f_steps=[0],
    )


# -- configuration ----------------------------------------------------------------------


def test_every_variant_has_its_own_valid_store():
    for name, config in icon.VARIANTS.items():
        assert config.store_prefix.startswith("bkr/icon/"), name
        assert config.store_prefix.endswith(".icechunk"), name
        assert config.url_style in ("filename", "path"), name
    prefixes = [c.store_prefix for c in icon.VARIANTS.values()]
    assert len(prefixes) == len(set(prefixes))


@pytest.mark.parametrize(
    ("changes", "match"),
    [
        ({"url_style": "ftp"}, "url_style"),
        ({"vars_2d": [], "vars_3d": []}, "at least one"),
    ],
    ids=["unknown_url_style", "empty_variable_lists"],
)
def test_config_rejects_invalid_settings(changes, match):
    with pytest.raises(ValueError, match=match):
        dataclasses.replace(icon.EUROPE_CONFIG, **changes)


def test_case_follows_the_variant():
    assert icon.GLOBAL_CONFIG.case("t_2m") == "T_2M"
    assert icon.GLOBAL_ENSEMBLE_CONFIG.case("t_2m") == "t_2m"


# -- URL construction -------------------------------------------------------------------


def test_filename_urls(eu_subset):
    urls = icon.build_urls(eu_subset, "00", dt.date(2026, 9, 27))
    # 1 single-level and 2 pressure-level variables over 2 steps, no invariants for EU.
    assert len(urls) == 6
    assert urls[0] == (
        "https://opendata.dwd.de/weather/nwp/icon-eu/grib/00/t_2m/"
        "icon-eu_europe_regular-lat-lon_single-level_2026092700_000_T_2M.grib2.bz2",
        "icon-eu_europe_regular-lat-lon_single-level_2026092700_000_T_2M.grib2",
    )


def test_filename_urls_include_one_invariant_per_variable_not_per_step():
    urls = icon.build_urls(
        dataclasses.replace(icon.GLOBAL_CONFIG, vars_2d=["t_2m"], vars_3d=[], f_steps=[0, 1, 2]),
        "12",
        dt.date(2026, 1, 2),
    )
    invariant = [name for _, name in urls if "time-invariant" in name]
    assert sorted(invariant) == [
        "icon_global_icosahedral_time-invariant_2026010212_CLAT.grib2",
        "icon_global_icosahedral_time-invariant_2026010212_CLON.grib2",
    ]


def test_ensemble_urls_use_lowercase_variable_names():
    urls = icon.build_urls(
        dataclasses.replace(icon.GLOBAL_ENSEMBLE_CONFIG, vars_2d=["t_2m"], vars_invariant=[]),
        "00",
        dt.date(2026, 9, 27),
    )
    assert urls[0][1].endswith("_000_t_2m.grib2")


def test_path_urls(art_subset):
    urls = dict(
        (name, url) for url, name in icon.build_urls(art_subset, "00", dt.date(2026, 9, 27))
    )
    assert urls["T_2M__single__step-000.grib2"].endswith(
        "/icon-art/p/T_2M/r/2026-09-27T00:00/s/PT000H00M.grib2"
    )
    assert "/lvt1/100/lv1/50000/" in urls["FI__pressure-50000__step-000.grib2"]
    assert "/lvt1/150/lv1/120/" in urls["T__model-120__step-000.grib2"]
    assert "/lvt1/106/lv1/0.0/" in urls["T_SO__soil-0.0__step-000.grib2"]
    assert "/wvl1/532/lvt1/150/lv1/120/" in urls[
        "CEIL_BSC_DUST__wavelength-532-120__step-000.grib2"
    ]


def test_half_height_urls_cover_every_level():
    urls = icon.model_level_half_height_urls(dt.date(2026, 9, 27), levels=[1, 2, 121])
    assert [name for _, name in urls] == [
        "icon_global_icosahedral_time-invariant_2026092700_1_HHL.grib2",
        "icon_global_icosahedral_time-invariant_2026092700_2_HHL.grib2",
        "icon_global_icosahedral_time-invariant_2026092700_121_HHL.grib2",
    ]
    assert urls[0][0].endswith("/icon/grib/00/hhl/" + urls[0][1] + ".bz2")


# -- filename parsing -------------------------------------------------------------------


@pytest.mark.parametrize("variant", ["eu", "global", "global_model", "global_ensemble"])
def test_every_built_filename_parses_back(variant):
    config = dataclasses.replace(icon.VARIANTS[variant], f_steps=[0, 78])
    urls = icon.build_urls(config, "00", dt.date(2026, 9, 27))
    for _, name in urls:
        assert icon._parse_name(config, name) is not None, name


def test_parse_name_keeps_underscores_in_variable_names():
    name = "icon-eu_europe_regular-lat-lon_single-level_2026092700_000_T_2M.grib2"
    assert icon._parse_name(icon.EUROPE_CONFIG, name) == (icon.KIND_SINGLE, "t_2m")


def test_parse_name_separates_level_from_variable():
    name = "icon_global_icosahedral_model-level_2026092700_012_121_QV.grib2"
    assert icon._parse_name(icon.GLOBAL_CONFIG, name) == (icon.KIND_MODEL, "qv")


def test_parse_name_handles_leveled_invariants():
    name = "icon_global_icosahedral_time-invariant_2026092700_121_HHL.grib2"
    assert icon._parse_name(icon.GLOBAL_CONFIG, name) == (icon.KIND_INVARIANT, "hhl")


def test_parse_name_rejects_files_from_another_variant():
    name = "icon-eu_europe_regular-lat-lon_single-level_2026092700_000_T_2M.grib2"
    assert icon._parse_name(icon.GLOBAL_CONFIG, name) is None


def test_step_extraction():
    assert icon._step_of("x/icon_global_icosahedral_single-level_2026092700_078_T_2M.grib2") == 78
    assert icon._step_of("x/icon_global_icosahedral_model-level_2026092712_006_121_T.grib2") == 6
    assert icon._step_of("x/T__model-120__step-042.grib2") == 42
    assert icon._step_of("x/icon_global_icosahedral_time-invariant_2026092700_CLAT.grib2") == 0


def test_index_files_groups_by_kind_and_variable(eu_subset):
    names = [name for _, name in icon.build_urls(eu_subset, "00", dt.date(2026, 9, 27))]
    grouped = icon.index_files(eu_subset, names)
    assert set(grouped) == {(icon.KIND_SINGLE, "t_2m"), (icon.KIND_PRESSURE, "t")}
    assert len(grouped[(icon.KIND_PRESSURE, "t")]) == 4


def test_index_files_ignores_unrecognised_names(eu_subset):
    assert icon.index_files(eu_subset, ["README.txt"]) == {}


def test_index_files_splits_wavelengths_but_not_levels(art_subset):
    names = [
        "CEIL_BSC_DUST__wavelength-532-119__step-000.grib2",
        "CEIL_BSC_DUST__wavelength-532-120__step-000.grib2",
        "CEIL_BSC_DUST__wavelength-1064-120__step-000.grib2",
    ]
    grouped = icon.index_files(art_subset, names)
    assert set(grouped) == {
        (icon.KIND_WAVELENGTH, "ceil_bsc_dust@532"),
        (icon.KIND_WAVELENGTH, "ceil_bsc_dust@1064"),
    }
    assert len(grouped[(icon.KIND_WAVELENGTH, "ceil_bsc_dust@532")]) == 2


# -- dataset shaping --------------------------------------------------------------------


def _leveled_dataset(level_values):
    """A dataset shaped like a level-concatenated open_mfdataset result."""
    n = len(level_values)
    ds = xr.Dataset(
        {"t": (("level", "values"), np.zeros((n, 3), dtype="float32"))},
    )
    if n == 1:
        # open_mfdataset leaves the coordinate scalar when only one file is concatenated.
        return ds.assign_coords(isobaricInhPa=level_values[0])
    return ds.assign_coords(isobaricInhPa=("level", np.array(level_values)))


def test_promote_to_dim_handles_a_scalar_coordinate():
    ds = icon._promote_to_dim(_leveled_dataset([500.0]), "isobaricInhPa", "level")
    assert ds.sizes["isobaricInhPa"] == 1
    assert "level" not in ds.dims
    assert ds.isobaricInhPa.values.tolist() == [500.0]


def test_promote_to_dim_handles_an_already_promoted_coordinate():
    ds = icon._promote_to_dim(_leveled_dataset([500.0, 850.0]), "isobaricInhPa", "level")
    assert ds.isobaricInhPa.values.tolist() == [500.0, 850.0]


def test_promote_to_dim_can_rename_the_dimension():
    ds = icon._promote_to_dim(
        _leveled_dataset([60.0, 61.0]), "isobaricInhPa", "level", rename_to="model_level"
    )
    assert "model_level" in ds.dims
    assert "isobaricInhPa" not in ds.coords


def test_promote_to_dim_leaves_a_mismatched_coordinate_alone():
    # Three levels' worth of coordinate values against a dimension of two: refuse rather
    # than write a mislabelled axis.
    ds = _leveled_dataset([500.0, 850.0])
    ds = ds.drop_vars("isobaricInhPa").assign_coords(
        isobaricInhPa=("other", np.array([500.0, 850.0, 1000.0]))
    )
    out = icon._promote_to_dim(ds, "isobaricInhPa", "level")
    assert "level" in out.dims
    assert out.isobaricInhPa.dims == ("other",)


def test_drop_scalar_coords_keeps_time_and_dimensions():
    ds = xr.Dataset(
        {"t": (("step",), np.zeros(2, dtype="float32"))},
        coords={
            "step": np.arange(2),
            "time": pd.Timestamp("2026-09-27"),
            "surface": 0.0,
        },
    )
    out = icon._drop_scalar_coords(ds)
    assert "surface" not in out.coords
    assert "time" in out.coords
    assert "step" in out.coords


@pytest.mark.parametrize("ascending", [True, False])
def test_sort_along_matches_sortby_without_copying_other_variables(ascending):
    big = np.arange(12, dtype="float32").reshape(3, 4)
    ds = xr.Dataset(
        {
            "big": (("model_level", "values"), big),
            "small": (("level", "values"), np.arange(8, dtype="float32").reshape(2, 4)),
        },
        coords={"level": [700.0, 500.0], "model_level": [1.0, 2.0, 3.0]},
    )
    out = icon._sort_along(ds, "level", ascending=ascending)
    xr.testing.assert_identical(out, ds.sortby("level", ascending=ascending))
    assert np.shares_memory(out["big"].values, big)


def test_clean_ruc_dataset_renames_valid_time():
    ds = xr.Dataset(
        {"unknown": (("valid_time", "values"), np.zeros((2, 3), dtype="float32"))},
        coords={
            "valid_time": pd.to_datetime(["2026-09-27T14:00", "2026-09-27T14:15"]),
            "time": pd.Timestamp("2026-09-27T14:00"),
            "surface": 0.0,
        },
    )
    out = icon._clean_ruc_dataset(ds)
    assert "time" in out.dims
    assert out.sizes["time"] == 2
    # The GRIB init time and the per-file scalar coordinates are gone, so variables from
    # different files can be merged.
    assert "surface" not in out.coords
    assert "valid_time" not in out.coords


# -- providers --------------------------------------------------------------------------


def test_provider_names_and_stores_come_from_the_variant(local_config):
    provider = icon.ICONProvider("eu", config=local_config)
    assert provider.name == "icon_eu"
    assert provider.store_prefix == icon.EUROPE_CONFIG.store_prefix
    assert provider.append_dim == "init_time"
    assert provider.store_path.startswith(str(local_config.icechunk_local_path))


def test_provider_rejects_an_unknown_variant():
    with pytest.raises(ValueError, match="unknown ICON variant"):
        icon.ICONProvider("mars")


def test_store_prefix_follows_an_explicit_config_or_override(eu_subset, local_config):
    explicit = icon.ICONProvider("eu", config=local_config, icon_config=eu_subset)
    assert explicit.store_prefix == "bkr/icon/test_eu.icechunk"
    override = icon.ICONProvider("eu", config=local_config, store_prefix="bkr/icon/other.icechunk")
    assert override.store_prefix == "bkr/icon/other.icechunk"


def test_download_dir_is_per_variant_and_run(tmp_path, local_config):
    provider = icon.ICONProvider("eu", config=local_config)
    path = provider._download_dir(pd.Timestamp("2026-09-27T12:00"), tmp_path)
    assert path == tmp_path / "eu" / "20260927" / "12"


def test_hf_repo_id_defaults_to_the_variant(local_config):
    assert icon.ICONProvider("global", config=local_config).hf_repo_id == (
        "openclimatefix/dwd-icon-global"
    )
    assert icon.ICONProvider("eu", config=local_config).hf_repo_id == "openclimatefix/dwd-icon-eu"


def test_hf_repo_id_honours_the_environment(local_config, monkeypatch):
    monkeypatch.setenv("HF_REPO_ID", "someone/else")
    cfg = config_module.load_config()
    assert icon.ICONProvider("global", config=cfg).hf_repo_id == "someone/else"


def test_hf_repo_id_raises_when_unconfigured(local_config, eu_subset):
    provider = icon.ICONProvider(
        "eu", config=local_config, icon_config=dataclasses.replace(eu_subset, hf_repo_id=None)
    )
    with pytest.raises(ValueError, match="HF_REPO_ID"):
        _ = provider.hf_repo_id


@pytest.fixture
def global_provider(local_config):
    return icon.ICONProvider("global", config=local_config)


@pytest.fixture
def store_dir(tmp_path):
    """An existing local directory to publish."""
    folder = tmp_path / "store"
    folder.mkdir()
    return folder


def test_publish_dry_run_does_not_need_a_token(global_provider, store_dir):
    assert global_provider.publish(store_dir, dry_run=True) == "openclimatefix/dwd-icon-global"


def test_publish_requires_a_token(global_provider, store_dir):
    with pytest.raises(MissingCredential, match="HF_TOKEN"):
        global_provider.publish(store_dir)


def test_publish_rejects_a_missing_directory(global_provider, tmp_path):
    with pytest.raises(FileNotFoundError):
        global_provider.publish(tmp_path / "nope")


def test_publish_rejects_an_object_store_uri(global_provider):
    with pytest.raises(ValueError, match="local directory"):
        global_provider.publish("s3://us-west-2.opendata.source.coop/bkr/icon/icon_global.icechunk")


def test_process_refuses_an_empty_run(eu_subset, local_config):
    provider = icon.ICONProvider("eu", config=local_config, icon_config=eu_subset)
    with pytest.raises(ValueError, match="no usable GRIB files"):
        provider.process([], pd.Timestamp("2026-09-27T00:00"))


# -- ICON-D2-RUC ------------------------------------------------------------------------


def test_ruc_provider_has_one_store_per_cadence(local_config):
    prefixes = {
        ts: icon.ICOND2RUCProvider(ts, config=local_config).store_prefix
        for ts in icon.ICOND2RUCProvider.TIMESTEPS
    }
    assert prefixes == {
        "60min": "bkr/icon/icon_d2_ruc_60min.icechunk",
        "15min": "bkr/icon/icon_d2_ruc_15min.icechunk",
        "5min": "bkr/icon/icon_d2_ruc_5min.icechunk",
    }


@pytest.mark.parametrize("cadence, chunks", [("60min", 720), ("15min", 2880), ("5min", 8640)])
def test_ruc_stores_split_manifests_every_30_days(local_config, cadence, chunks):
    provider = icon.ICOND2RUCProvider(cadence, config=local_config)
    repo = provider.get_icechunk_repo()
    assert repr(repo.config.manifest.splitting.split_sizes) == repr(
        split_manifests_along("time", chunks).manifest.splitting.split_sizes
    )


def test_ruc_appends_keep_level_3_whatever_the_variable(local_config, monkeypatch):
    monkeypatch.setenv(WRITE_CLEVEL_ENV, "7")
    provider = icon.ICOND2RUCProvider("60min", config=local_config)
    assert provider.zstd_level == 3
    repo = provider.get_icechunk_repo()
    for hour in range(2):
        ds = xr.Dataset(
            {"t_2m": (("time", "values"), np.ones((1, 4), dtype="float32"))},
            coords={"time": [np.datetime64("2026-12-01T00") + np.timedelta64(hour, "h")]},
        )
        assert provider.write_to_icechunk(repo, ds)
    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert stored.sizes["time"] == 2
    assert stored["t_2m"].encoding["compressors"][0].clevel == 3


def test_ruc_store_suffix(local_config):
    provider = icon.ICOND2RUCProvider("5min", config=local_config, store_suffix="_2")
    assert provider.store_prefix == "bkr/icon/icon_d2_ruc_5min_2.icechunk"


def test_ruc_provider_rejects_an_unknown_cadence():
    with pytest.raises(ValueError, match="unknown timescale"):
        icon.ICOND2RUCProvider("30min")


def test_ruc_grib_dir_precedence(tmp_path, local_config, monkeypatch):
    explicit = icon.ICOND2RUCProvider("60min", config=local_config, grib_dir=tmp_path / "a")
    assert explicit.grib_dir == tmp_path / "a"

    monkeypatch.setenv("ICON_D2_RUC_GRIB_DIR", str(tmp_path / "b"))
    from_env = icon.ICOND2RUCProvider("60min", config=local_config)
    assert from_env.grib_dir == tmp_path / "b"

    monkeypatch.delenv("ICON_D2_RUC_GRIB_DIR")
    default = icon.ICOND2RUCProvider("60min", config=local_config)
    assert default.grib_dir == local_config.data_dir / "dwd-ruc" / default.MIRROR_SUBPATH


def test_ruc_fetch_returns_nothing_when_the_mirror_is_absent(tmp_path, local_config):
    provider = icon.ICOND2RUCProvider("60min", config=local_config, grib_dir=tmp_path / "missing")
    assert provider.fetch(pd.Timestamp("2026-09-27T14:00")) == []


def test_ruc_fetch_finds_analysis_files_in_the_mirror(tmp_path, local_config):
    mirror = tmp_path / "mirror"
    runs = mirror / "T_2M" / "r"
    wanted = runs / "2026-09-27T14:00" / "s" / "PT000H00M.grib2"
    other_run = runs / "2026-09-27T15:00" / "s" / "PT000H00M.grib2"
    forecast = runs / "2026-09-27T14:00" / "s" / "PT003H00M.grib2"
    for path in (wanted, other_run, forecast):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"")

    provider = icon.ICOND2RUCProvider("60min", config=local_config, grib_dir=mirror)
    assert provider.fetch(pd.Timestamp("2026-09-27T14:00")) == [str(wanted)]


def test_ruc_fetch_finds_files_under_level_directories(tmp_path, local_config):
    mirror = tmp_path / "mirror"
    wanted = [
        mirror / "T" / "lvt1" / lvt / "lv1" / lv / "r" / "2026-09-27T14:00" / "s" / name
        for lvt, lv, name in [
            ("100", "50000", "PT000H00M.grib2"),
            ("100", "50000", "PT000H15M.grib2"),
            ("150", "30", "PT000H00M.grib2"),
        ]
    ]
    for path in wanted:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"")

    provider = icon.ICOND2RUCProvider("60min", config=local_config, grib_dir=mirror)
    assert provider.fetch(pd.Timestamp("2026-09-27T14:00")) == sorted(str(p) for p in wanted)


@pytest.mark.parametrize(
    "timestep, expected",
    [("60min", ["_model_level", "_pressure_level"]), ("15min", []), ("5min", [])],
)
def test_ruc_level_groups_skips_other_cadences_unopened(
    local_config, monkeypatch, timestep, expected
):
    # T on pressure levels: every level hourly, two of them again every 15 minutes. Only
    # the hourly time has the full set of levels, so this is an hourly field.
    pressure = [
        f"/m/T/lvt1/100/lv1/{lv}/r/x/s/PT000H{m:02d}M.grib2"
        for lv in (50000, 70000, 85000)
        for m in ((0, 15, 30, 45) if lv != 85000 else (0,))
    ]
    model = [f"/m/T/lvt1/150/lv1/{lv}/r/x/s/PT000H00M.grib2" for lv in (1, 2)]
    opened = []
    monkeypatch.setattr(icon, "_open_and_merge_by_valid_time", opened.append)

    provider = icon.ICOND2RUCProvider(timestep, config=local_config)
    suffixes = [suffix for _, suffix in provider._level_groups(pressure + model)]
    assert suffixes == expected
    assert len(opened) == len(expected)


def _ruc_dataset(minutes):
    times = pd.Timestamp("2026-09-27T14:00") + pd.to_timedelta(minutes, unit="m")
    return xr.Dataset(
        {"cape_ml": (("time", "values"), np.zeros((len(times), 2), dtype="float32"))},
        coords={"time": times},
    )


@pytest.mark.parametrize(
    ("timestep", "minutes", "variable", "expected"),
    [
        ("15min", [0, 15, 30, 45], "CAPE_ML", True),
        # Four valid times, but five minutes apart: this is a half-mirrored 5-minute
        # variable, not a 15-minute one.
        ("15min", [0, 5, 10, 15], "TOT_PREC", False),
        ("5min", [0, 5], "TOT_PREC", False),
        ("60min", [0], "PMSL", True),
    ],
    ids=[
        "accepts_correctly_spaced_times",
        "rejects_a_partially_mirrored_five_minute_variable",
        "rejects_the_wrong_number_of_times",
        "accepts_a_single_hourly_time",
    ],
)
def test_ruc_cadence(local_config, timestep, minutes, variable, expected):
    provider = icon.ICOND2RUCProvider(timestep, config=local_config)
    assert provider._matches_cadence(_ruc_dataset(minutes), variable) is expected


def test_ruc_append_keeps_the_stores_static_coordinates(local_config):
    def hour(h):
        return xr.Dataset(
            {"tot_prec": (("time", "values"), np.full((1, 3), h, dtype="float32"))},
            coords={"time": [pd.Timestamp("2026-07-12") + pd.Timedelta(hours=h)]},
        )

    provider = icon.ICOND2RUCProvider("5min", config=local_config)
    repo = provider.get_icechunk_repo()
    latitude = xr.Variable("values", np.array([47.0, 48.0, 49.0], dtype="float32"))
    first = hour(0).assign_coords(latitude=latitude)
    # As in the published stores: the variable names other coordinates itself, so
    # latitude is recorded only in the group's "coordinates" attribute.
    first["tot_prec"].encoding["coordinates"] = "time"
    assert provider.write_to_icechunk(repo, first)
    assert provider.write_to_icechunk(repo, hour(1))
    assert provider.write_to_icechunk(repo, hour(2))

    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert "latitude" in stored.coords and set(stored.data_vars) == {"tot_prec"}
    assert stored.sizes["time"] == 3


def test_ruc_process_refuses_an_empty_run(local_config):
    provider = icon.ICOND2RUCProvider("60min", config=local_config)
    with pytest.raises(ValueError, match="no 60min variables"):
        provider.process([], pd.Timestamp("2026-09-27T14:00"))


@pytest.fixture
def ruc_mirror():
    """An empty mirror root, outside ``tmp_path``.

    The provider tells variables apart by ``/<VAR>/`` in the path, and macOS temporary
    directories contain ``/T/``.
    """
    import tempfile

    with tempfile.TemporaryDirectory(dir="/tmp" if os.path.isdir("/tmp") else None) as root:
        yield pathlib.Path(root)


def _ruc_mirror_files(root) -> list[str]:
    """An hourly run in the mirror layout: CLC on two model levels, and PMSL."""
    from helpers import write_grib

    run = pathlib.Path("r", "2026-11-26T00:00", "s")
    files = []
    for level in (1, 2):
        directory = root / "CLC" / "lvt1" / "150" / "lv1" / str(level) / run
        directory.mkdir(parents=True)
        files.append(write_grib(directory / "PT000H00M.grib2", [("ccl", "hybrid", level, 0)]))
    directory = root / "PMSL" / run
    directory.mkdir(parents=True)
    files.append(write_grib(directory / "PT000H00M.grib2", [("prmsl", "meanSea", None, 0)]))
    return [str(f) for f in files]


def test_ruc_process_decodes_no_field(ruc_mirror, local_config, monkeypatch):
    """Regression: an hourly run was decoded whole before the write, 8.7 GB at peak.

    The level and valid-time concats, the merge and the sorts loaded every field cfgrib
    opened. They stay lazy now and the write decodes the fields a few at a time (60min:
    8.7 -> 1.7 GB). A chunk check alone would pass on loaded-then-rechunked fields, so
    this watches every read cfgrib makes while the run is assembled. Reads of one value
    are the scalar time and level coordinates, which cfgrib holds in memory.
    """
    from cfgrib.xarray_plugin import CfGribArrayWrapper

    sizes = []
    real = CfGribArrayWrapper._getitem

    def watch(self, key):
        values = real(self, key)
        sizes.append(np.size(values))
        return values

    monkeypatch.setattr(CfGribArrayWrapper, "_getitem", watch)
    provider = icon.ICOND2RUCProvider("60min", config=local_config)
    ds = provider.process(_ruc_mirror_files(ruc_mirror), pd.Timestamp("2026-11-26"))

    fields = [size for size in sizes if size > 1]
    assert fields == [], f"process decoded fields of {fields} values"
    assert all(var.chunks is not None for var in ds.data_vars.values())
    np.testing.assert_array_equal(ds["clc"].values[0, :, 0, 0], [1.0, 2.0])
    assert ds["pmsl"].values[0, 0, 0] == 0.0


def test_ruc_write_runs_on_a_bounded_dask_pool(ruc_mirror, local_config, monkeypatch):
    """Regression: the lazy fields are decoded by the write on at most write_threads."""
    import dask

    from planetary_datasets import base

    seen = []
    real = base._write_to_icechunk

    def spy(*args, **kwargs):
        seen.append(dask.config.get("num_workers", None))
        return real(*args, **kwargs)

    monkeypatch.setattr(base, "_write_to_icechunk", spy)
    provider = icon.ICOND2RUCProvider("60min", config=local_config, grib_dir=ruc_mirror)
    _ruc_mirror_files(ruc_mirror)
    before = dask.config.get("num_workers", None)

    assert provider.run_partition(pd.Timestamp("2026-11-26T00:00")) is True
    assert seen == [provider.write_threads]
    assert dask.config.get("num_workers", None) == before


# -- completeness -----------------------------------------------------------------------


def _icon_run(init: pd.Timestamp, variables: list[str], steps: int = 3) -> xr.Dataset:
    """A minimal ICON run: one init time, ``steps`` lead times, the named variables."""
    return xr.Dataset(
        {
            name: (("init_time", "step", "values"), np.zeros((1, steps, 4), dtype="float32"))
            for name in variables
        },
        coords={
            "init_time": pd.DatetimeIndex([init]),
            "step": pd.to_timedelta(np.arange(steps), unit="h"),
        },
    )


def _hours_ago(hours: int) -> pd.Timestamp:
    return pd.Timestamp.utcnow().tz_localize(None).floor("h") - pd.Timedelta(hours, "h")


@pytest.fixture
def eu_provider(local_config):
    return icon.ICONProvider("eu", config=local_config, store_prefix="bkr/icon/test.icechunk")


def test_a_fresh_run_does_not_create_the_store(eu_provider):
    """Regression: a half-uploaded run is indistinguishable from a sparse one.

    A truncated first run fixed the store's schema and locked every complete run out afterwards,
    while the asset went on reporting success.
    """
    with pytest.raises(icon.IncompleteRun, match="possibly still uploading"):
        eu_provider.write_to_icechunk(
            eu_provider.get_icechunk_repo(), _icon_run(_hours_ago(0), ["t_2m", "u_10m"])
        )


def test_a_settled_run_creates_the_store(eu_provider):
    run = _icon_run(_hours_ago(24), ["t_2m", "u_10m"])
    assert eu_provider.write_to_icechunk(eu_provider.get_icechunk_repo(), run) is True


@pytest.mark.parametrize(
    ("stored", "incoming", "match"),
    [
        ((["t_2m", "u_10m"], 3), (["t_2m"], 3), "1 variable"),
        ((["t_2m"], 4), (["t_2m"], 2), "2 of 4 step"),
    ],
    ids=["short_of_the_stores_variables", "short_step_axis"],
)
def test_an_incomplete_run_is_refused(eu_provider, stored, incoming, match):
    repo = eu_provider.get_icechunk_repo()
    first = _hours_ago(48)
    eu_provider.write_to_icechunk(repo, _icon_run(first, stored[0], steps=stored[1]))

    with pytest.raises(icon.IncompleteRun, match=match):
        eu_provider.write_to_icechunk(
            repo, _icon_run(first + pd.Timedelta(6, "h"), incoming[0], steps=incoming[1])
        )


# -- static heights ---------------------------------------------------------------------


def test_static_heights_write_is_skipped_when_already_stored(local_config):
    from icechunk.xarray import to_icechunk

    repo = local_config.icechunk_repo(icon.STATIC_HEIGHTS_PREFIX)
    ds = xr.Dataset(
        {"HHL": (("model_level_half", "values"), np.zeros((2, 3), dtype="float32"))},
        coords={"model_level_half": [1, 2]},
    )
    session = repo.writable_session("main")
    to_icechunk(ds, session)
    session.commit("test")

    # Returns False without downloading anything.
    assert icon.write_model_level_half_heights(config=local_config) is False


def test_open_model_level_half_heights_rejects_an_empty_list():
    with pytest.raises(ValueError, match="no HHL files"):
        icon.open_model_level_half_heights([])


@pytest.mark.parametrize(
    ("downloaded", "levels"),
    [
        # Only two of the three requested levels came back; writing that would cache an
        # incomplete field forever.
        (["a.grib2", "b.grib2"], [1, 2, 3]),
        ([], [1]),
    ],
    ids=["partial_field", "no_data"],
)
def test_static_heights_refuses_an_incomplete_download(
    local_config, monkeypatch, downloaded, levels
):
    monkeypatch.setattr(icon, "download_run", lambda urls, dest, **kw: downloaded)
    written = icon.write_model_level_half_heights(
        date=dt.date(2026, 9, 27), config=local_config, levels=levels
    )
    assert written is False


# -- Dagster ----------------------------------------------------------------------------


def test_dagster_assets_load():
    import dagster as dg

    from dags.assets import icon as icon_assets

    dg.Definitions(assets=icon_assets.icon_assets)
    keys = {a.key.to_user_string() for a in icon_assets.icon_assets}
    assert {"icon_global", "icon_d2_ruc_5min", "icon_global_model_level_half_heights"} <= keys


def test_ruc_append_fills_a_field_dwd_stopped_publishing(local_config, monkeypatch):
    """Regression: DWD dropped VIS on 2026-12-08, and the 15-minute store, which holds it
    as ``visible``, refused every append as a variable mismatch for ten days."""
    def hour(h, with_vis):
        data = {"tot_prec": (("time", "values"), np.full((1, 3), h, dtype="float32"))}
        if with_vis:
            data["visible"] = (("time", "values"), np.full((1, 3), 1000.0, dtype="float32"))
        when = pd.Timestamp("2026-12-08") + pd.Timedelta(hours=h)
        return xr.Dataset(data, coords={"time": [when]})

    provider = icon.ICOND2RUCProvider("15min", config=local_config)
    monkeypatch.setattr(icon.naming, "store_names", lambda prefix, group=None: {"vis": "visible"})
    repo = provider.get_icechunk_repo()
    assert provider.write_to_icechunk(repo, hour(0, with_vis=True))
    assert provider.write_to_icechunk(repo, hour(1, with_vis=False))

    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert stored.sizes["time"] == 2
    assert np.all(stored["visible"].isel(time=0).values == 1000.0)
    assert np.isnan(stored["visible"].isel(time=1).values).all()
    assert np.all(stored["tot_prec"].isel(time=1).values == 1.0)


def test_ruc_append_still_refuses_a_missing_field_that_is_not_retired(local_config):
    def hour(h, fields):
        when = pd.Timestamp("2026-12-08") + pd.Timedelta(hours=h)
        data = {f: (("time", "values"), np.full((1, 3), h, dtype="float32")) for f in fields}
        return xr.Dataset(data, coords={"time": [when]})

    provider = icon.ICOND2RUCProvider("15min", config=local_config)
    repo = provider.get_icechunk_repo()
    assert provider.write_to_icechunk(repo, hour(0, ["tot_prec", "t_2m"]))
    assert not provider.write_to_icechunk(repo, hour(1, ["tot_prec"]))

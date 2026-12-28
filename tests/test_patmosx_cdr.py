"""Offline tests for the PATMOS-x virtual store, on tiny files shaped like NCEI's."""

from __future__ import annotations

from datetime import date

import icechunk
import numpy as np
import xarray as xr

from planetary_datasets.providers.virtualized import patmosx_cdr as pm

GROUP = ("v06r00", "NOAA-19", "asc")


def fake_day(path, day: str, seed: int, ny=6, nx=8):
    """One daily file: packed int16 cloud fraction, an int8 mask and a contiguous variable."""
    rng = np.random.default_rng(seed)
    dims = ("time", "latitude", "longitude")
    ds = xr.Dataset(
        {
            "cloud_fraction": (dims, rng.integers(0, 1000, (1, ny, nx)).astype("int16")),
            "cloud_mask": (dims, rng.integers(0, 4, (1, ny, nx)).astype("int8")),
            "tpw": (dims, rng.integers(0, 6000, (1, ny, nx)).astype("int16")),
        },
        coords={
            "time": [np.datetime64(day)],
            "latitude": np.arange(ny, dtype="int16"),
            "longitude": np.arange(nx, dtype="int16"),
        },
    )
    enc = {
        "cloud_fraction": {"zlib": True, "chunksizes": (1, ny, nx)},
        "cloud_mask": {"zlib": True, "chunksizes": (1, ny, nx)},
        "time": {"units": "seconds since 1970-01-01 00:00:00"},
    }
    ds.to_netcdf(path, encoding=enc)


def test_groups_append_days_in_order_and_match_source(tmp_path, local_config):
    """Appends are incremental and idempotent; values through the references match the files."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    src = tmp_path / "src"
    src.mkdir()
    days = ["2020-01-01", "2020-01-02", "2020-01-03"]
    urls = []
    for i, d in enumerate(days):
        path = src / f"patmosx_v06r00_NOAA-19_asc_d{d.replace('-', '')}_c20221117.nc"
        fake_day(path, d, i)
        urls.append(f"file://{path}")
    items = [(date.fromisoformat(d), u) for d, u in zip(days, urls)]
    registry = ObjectStoreRegistry({f"file://{src}": LocalStore(str(src))})
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(f"file://{src}/", icechunk.local_filesystem_store(str(src)))
    )
    repo = local_config.icechunk_repo("test/patmosx.icechunk", config=config)

    assert pm.append_days(repo, GROUP, items[:2], registry, workers=1) == 2
    assert pm.append_days(repo, GROUP, items, registry, workers=1) == 1
    assert pm.append_days(repo, GROUP, items, registry, workers=1) == 0

    reader = icechunk.Repository.open(
        local_config.icechunk_storage("test/patmosx.icechunk"),
        config=config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {f"file://{src}/": icechunk.credentials.LocalFileSystemAccess}
        ),
    )
    got = xr.open_zarr(
        reader.readonly_session("main").store, group=pm.group_path(GROUP), consolidated=False
    )
    assert list(got.time.values.astype("datetime64[D]").astype(str)) == days
    assert "no data copied" in got.attrs["virtual_source"]
    for i, url in enumerate(urls):
        want = xr.open_dataset(url.removeprefix("file://"), mask_and_scale=False)
        for var in ("cloud_fraction", "cloud_mask", "tpw"):
            np.testing.assert_array_equal(
                got[var].isel(time=i).values, want[var].isel(time=0).values
            )


def test_list_files_groups_by_version_platform_node_and_keeps_newest():
    """Versions, platforms and nodes are separate groups; a repeated day keeps the newest file."""

    class FS:
        def ls(self, path, detail=False):
            if path.endswith("/v07r00/2020"):
                return [f"{pm.BUCKET}/data/v07r00/2020/patmosx_v07r00_NOAA-19_asc_d20200101_c9.nc"]
            if path.endswith("/data/2020"):
                return [
                    f"{pm.BUCKET}/data/2020/patmosx_v06r00_NOAA-19_asc_d20200101_c1.nc",
                    f"{pm.BUCKET}/data/2020/patmosx_v06r00_NOAA-19_asc_d20200101_c2.nc",
                    f"{pm.BUCKET}/data/2020/patmosx_v06r00_NOAA-19_des_d20200101_c1.nc",
                    f"{pm.BUCKET}/data/2020/patmosx_v06r00-preliminary_METOP-B_asc_d20200102_c1.nc",
                    f"{pm.BUCKET}/data/2020/patmosx_v06r00_NOAA-19_asc_d20200201_c1.nc",
                    f"{pm.BUCKET}/data/2020/index.html",
                ]
            raise FileNotFoundError(path)

    out = pm.list_files(date(2020, 1, 1), date(2020, 1, 31), fs=FS())
    assert out[GROUP] == [
        (date(2020, 1, 1), f"s3://{pm.BUCKET}/data/2020/patmosx_v06r00_NOAA-19_asc_d20200101_c2.nc")
    ]
    assert set(out) == {
        GROUP,
        ("v06r00", "NOAA-19", "des"),
        ("v06r00-preliminary", "METOP-B", "asc"),
        ("v07r00", "NOAA-19", "asc"),
    }


def test_non_finite_attributes_survive_the_write_and_masking_attrs_are_dropped(
    tmp_path, local_config
):
    """A NaN attribute no longer breaks the write; NaN fill and bounds are dropped, not strings."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    src = tmp_path / "src"
    src.mkdir()
    path = src / "patmosx_v06r00_NOAA-19_asc_d20200101_c20221117.nc"
    fake_day(path, "2020-01-01", 0)
    import netCDF4

    with netCDF4.Dataset(path, "a") as nc:
        nc.setncattr("bad_global", np.float32("nan"))
        nc["tpw"].setncattr("valid_range", np.array([np.nan, 6000.0], dtype="f4"))
        nc["tpw"].setncattr("note_inf", np.float32("inf"))
        nc["tpw"].setncattr("scale_factor", np.float32(0.01))
    registry = ObjectStoreRegistry({f"file://{src}": LocalStore(str(src))})
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(f"file://{src}/", icechunk.local_filesystem_store(str(src)))
    )
    repo = local_config.icechunk_repo("test/patmosx_nan.icechunk", config=config)
    items = [(date(2020, 1, 1), f"file://{path}")]
    assert pm.append_days(repo, GROUP, items, registry, workers=1) == 1
    got = xr.open_zarr(
        repo.readonly_session("main").store, group=pm.group_path(GROUP), consolidated=False
    )
    assert got.attrs["bad_global"] == "nan"
    assert "valid_range" not in got["tpw"].attrs and got["tpw"].attrs["note_inf"] == "inf"


def test_non_finite_values_helper():
    import numpy as np

    from planetary_datasets.providers.virtualized import patmosx_cdr as mod

    assert mod._json_safe(float("nan")) == "nan"
    assert mod._json_safe(np.float32("-inf")) == "-inf"
    assert mod._json_safe(np.array([1.0, np.nan])) == [1.0, "nan"]
    assert mod._safe_attrs({"_FillValue": np.nan, "valid_min": 0.0, "x": np.nan}) == {
        "valid_min": 0.0,
        "x": "nan",
    }


def test_encoded_string_masking_attributes_are_kept():
    from planetary_datasets.providers.virtualized import patmosx_cdr as mod

    assert mod._safe_attrs({"_FillValue": "AAAAAAA4j8A=", "valid_range": [0.0, 1.0]}) == {
        "_FillValue": "AAAAAAA4j8A=",
        "valid_range": [0.0, 1.0],
    }

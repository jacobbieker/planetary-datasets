"""Offline tests for the NOAA CDR LAI/FAPAR virtual store, on tiny NCEI-shaped files."""

from __future__ import annotations

from datetime import date

import icechunk
import numpy as np
import xarray as xr

from planetary_datasets.providers import noaa_cdr_lai_fapar as lai


def fake_day(path, day: str, seed: int, ny=8, nx=12):
    """Write one daily file: packed int16 ``LAI``/``FAPAR`` and uint16 ``QA``."""
    rng = np.random.default_rng(seed)
    ds = xr.Dataset(
        {
            "LAI": (("time", "latitude", "longitude"), rng.uniform(0, 6, (1, ny, nx))),
            "FAPAR": (("time", "latitude", "longitude"), rng.uniform(0, 1, (1, ny, nx))),
            "QA": (
                ("time", "latitude", "longitude"),
                rng.integers(0, 60000, (1, ny, nx)).astype("uint16"),
            ),
        },
        coords={
            "time": [np.datetime64(day)],
            "latitude": np.linspace(89.9, -89.9, ny, dtype="float32"),
            "longitude": np.linspace(-179, 179, nx, dtype="float32"),
        },
    )
    enc = {
        v: {
            "dtype": "int16",
            "scale_factor": 0.001,
            "_FillValue": np.int16(-100),
            "zlib": True,
            "chunksizes": (1, ny, nx),
        }
        for v in ("LAI", "FAPAR")
    }
    enc["QA"] = {"zlib": True, "chunksizes": (1, ny, nx)}
    enc["time"] = {"units": "days since 1970-01-01"}
    ds.to_netcdf(path, encoding=enc)


def test_virtual_store_appends_days_and_matches_source(tmp_path, local_config):
    """Appends are incremental and idempotent, and values read through the refs match the files."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    from planetary_datasets.config import get_config

    src = tmp_path / "src"
    src.mkdir()
    days = ["2020-01-01", "2020-01-02", "2020-01-03"]
    urls = []
    for i, d in enumerate(days):
        p = src / f"VIIRS-Land_v001_NPP15C1_S-NPP_{d.replace('-', '')}_c20240101000000.nc"
        fake_day(p, d, i)
        urls.append(f"file://{p}")
    registry = ObjectStoreRegistry({f"file://{src}": LocalStore(str(src))})
    config = lai.virtual_config(f"file://{src}/", icechunk.local_filesystem_store(str(src)))
    repo = get_config().icechunk_repo("test/lai.icechunk", config=config)

    assert lai.append_days(repo, "viirs", urls[:2], registry, workers=1) == 2
    assert lai.append_days(repo, "viirs", urls, registry, workers=1) == 1
    assert lai.append_days(repo, "viirs", urls, registry, workers=1) == 0

    reader = icechunk.Repository.open(
        get_config().icechunk_storage("test/lai.icechunk"),
        config=config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {f"file://{src}/": icechunk.credentials.LocalFileSystemAccess}
        ),
    )
    got = xr.open_zarr(reader.readonly_session("main").store, group="viirs", consolidated=False)
    assert list(got.time.values.astype("datetime64[D]").astype(str)) == days
    assert "no data copied" in got.attrs["virtual_source"]
    for i, u in enumerate(urls):
        want = xr.open_dataset(u.removeprefix("file://"))
        np.testing.assert_allclose(got.LAI.isel(time=i).values, want.LAI.isel(time=0).values)
        np.testing.assert_array_equal(got.QA.isel(time=i).values, want.QA.isel(time=0).values)


def test_list_files_filters_product_and_dedupes_dates():
    """Only the product's files in range, one per date."""

    class FS:
        def ls(self, path, detail=False):
            return [
                f"{lai.BUCKET}/data/2020/VIIRS-Land_v001_NPP15C1_S-NPP_20200101_c1.nc",
                f"{lai.BUCKET}/data/2020/VIIRS-Land_v001_JP115C1_NOAA-20_20200101_c2.nc",
                f"{lai.BUCKET}/data/2020/VIIRS-Land_v001_NPP15C1_S-NPP_20200102_c3.nc",
                f"{lai.BUCKET}/data/2020/AVHRR-Land_v005_AVH15C1_NOAA-19_20200101_c4.nc",
                f"{lai.BUCKET}/data/2020/index.html",
            ]

    out = lai.list_files("viirs", date(2020, 1, 1), date(2020, 1, 1), fs=FS())
    assert out == {
        date(
            2020, 1, 1
        ): f"s3://{lai.BUCKET}/data/2020/VIIRS-Land_v001_JP115C1_NOAA-20_20200101_c2.nc"
    }

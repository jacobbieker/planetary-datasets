"""CERES SYN1deg and SSF: synthetic HDF4 files, no network."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.polar import ceres

pytest.importorskip("pyhdf")
from pyhdf.SD import SD, SDC  # noqa: E402

FILL = np.float32(3.4028234663852886e38)


def put(sd, name: str, values: np.ndarray, kind=SDC.FLOAT32) -> None:
    """One SDS written to the HDF4 file."""
    sds = sd.create(name, kind, values.shape)
    sds[:] = values
    sds.endaccess()


def write_syn(path: pathlib.Path) -> None:
    """A 4 x 6 grid with one 2-D, one cloud-layer, one level and one band field."""
    sd = SD(str(path), SDC.WRITE | SDC.CREATE)
    put(sd, "latitude", np.array([1.5, 0.5, -0.5, -1.5], "float32"))
    put(sd, "longitude", np.arange(-2.5, 3.5, dtype="float32"))
    for axis, n in (("cloud_layer", 5), ("level", 6), ("sw_band", 4), ("lw_band", 5)):
        put(sd, axis, np.arange(1, n + 1, dtype="int32"), SDC.INT32)
    flux = np.full((4, 6), 100.0, "float32")
    flux[0, 0] = FILL
    put(sd, "obs_all_toa_sw", flux)
    put(sd, "obs_cld_amount", np.full((5, 4, 6), 50.0, "float32"))
    put(sd, "adj_clr_sw_up", np.full((6, 4, 6), 7.0, "float32"))
    put(sd, "adj_all_toa_spec_sw_dn", np.full((4, 4, 6), 3.0, "float32"))
    sd.end()


def write_ssf(path: pathlib.Path, jd0: float, n: int) -> None:
    """``n`` footprints from Julian day ``jd0`` with every field the reader takes."""
    sd = SD(str(path), SDC.WRITE | SDC.CREATE)
    for published, name in ceres.SSF_PROFILE.items():
        wide = ceres.SSF_DIMS.get(name)
        shape = (n,) if wide is None else (n, 8 if wide == "surface_type" else 4)
        if name == "time_jd":
            put(sd, published, jd0 + np.arange(n) / 86400.0, SDC.FLOAT64)
        elif name == "colatitude":
            put(sd, published, np.linspace(10, 170, n, dtype="float32"))
        elif name == "longitude":
            put(sd, published, np.linspace(0, 359, n, dtype="float32"))
        elif name == "sw_toa_flux_up":
            f = np.full(n, 90.0, "float32")
            f[0] = FILL
            put(sd, published, f)
        elif name in ("surface_type_index", "surface_type_percent", "sw_adm_type"):
            put(sd, published, np.ones(shape, "int16"), SDC.INT16)
        else:
            put(sd, published, np.ones(shape, "float32"))
    for published in ceres.SSF_LAYER:
        put(sd, published, np.full((n, 2), 5.0, "float32"))
    sd.end()


def test_syn1deg_reads_planes_and_fills(tmp_path):
    """Fields land on their own dimensions, fills are NaN, time is the day."""
    write_syn(tmp_path / "s")
    ds = ceres.read_syn1deg(tmp_path / "s", np.datetime64("2010-06-01"))
    assert ds.obs_all_toa_sw.dims == ("time", "latitude", "longitude")
    assert np.isnan(ds.obs_all_toa_sw.values[0, 0, 0]) and ds.obs_all_toa_sw.values[0, 1, 1] == 100
    assert ds.obs_cld_amount.dims[1] == "cloud_layer" and ds.adj_clr_sw_up.dims[1] == "level"
    assert ds.adj_all_toa_spec_sw_dn.dims[1] == "sw_band"
    assert ds.time.values[0] == np.datetime64("2010-06-01")


def test_ssf_time_position_and_layers(tmp_path):
    """Julian day becomes UTC, colatitude latitude, longitude -180..180."""
    jd = 2455348.5 + 0.25
    write_ssf(tmp_path / "f", jd, 5)
    ds = ceres.read_ssf(tmp_path / "f")
    assert ds.time.values[0] == np.datetime64("2010-06-01T06:00:00")
    assert abs(float(ds.latitude[0]) - 80.0) < 1e-4
    assert float(ds.longitude.max()) <= 180 and float(ds.longitude.min()) >= -180
    assert dict(ds.cloud_top_pressure.sizes) == {"time": 5, "layer": 2}
    assert np.isnan(ds.sw_toa_flux_up.values[0])


def test_asdc_link_takes_extensionless_data_file():
    """The data link is the protected-bucket file, not its .met or the s3 credentials."""
    base = "https://data.asdc.earthdata.nasa.gov/asdc-prod-protected/CERES/X/2010.06.01/X.20100601"
    entry = {
        "links": [
            {"href": "https://doi.org/10.5067/x"},
            {"href": base},
            {"href": base + ".met"},
            {"href": "https://data.asdc.earthdata.nasa.gov/s3credentials"},
        ]
    }
    assert ceres.asdc_link(entry) == base
    with pytest.raises(ValueError):
        ceres.asdc_link({"links": [{"href": base + ".met"}]})


def test_providers_write_a_day(local_config, tmp_path, monkeypatch):
    """A SYN1deg day and an SSF day (two hours across midnight) are written once."""
    write_syn(tmp_path / "syn")
    write_ssf(tmp_path / "h1", 2455347.5 + 23.99 / 24, 120)  # 23:59:24 +120 s
    write_ssf(tmp_path / "h2", 2455348.5 + 0.5 / 24, 120)
    monkeypatch.setattr(ceres, "granules", lambda *a, **k: [{"links": [{"href": "u"}]}] * 2)
    monkeypatch.setattr(ceres, "asdc_link", lambda e: "u")
    files = iter([tmp_path / "h1", tmp_path / "h2"])
    monkeypatch.setattr(ceres, "download_file", lambda u, d, c=None: next(files))
    ssf = ceres.CeresSsfProvider(config=local_config)
    day = pd.Timestamp("2010-06-01")
    assert ssf.run_partition(day)
    out = xr.open_zarr(ssf.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    t = out.time.values
    assert t.min() >= np.datetime64("2010-06-01") and (np.diff(t) > np.timedelta64(0, "ns")).all()
    assert not ssf.missing_timesteps(pd.DatetimeIndex([day]))
    syn = ceres.CeresSyn1degDayProvider(config=local_config)
    monkeypatch.setattr(ceres, "granules", lambda *a, **k: [{"links": [{"href": "u"}]}])
    monkeypatch.setattr(ceres, "download_file", lambda u, d, c=None: tmp_path / "syn")
    assert syn.run_partition(day)
    grid = xr.open_zarr(syn.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    assert grid.obs_all_toa_sw.shape == (1, 4, 6) and grid.attrs["doi"].startswith("10.5067/")

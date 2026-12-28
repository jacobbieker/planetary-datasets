"""Offline tests for the EULP state-aggregate store: tiny CSVs shaped like the OEDI files."""

from __future__ import annotations

import numpy as np
import pandas as pd

from planetary_datasets.config import get_config
from planetary_datasets.providers import nrel_eulp as eulp

REL = eulp.RELEASES["comstock_amy2018_2025r2"]


def fake_csv(path, state, bt, scale, n=6):
    t = pd.date_range("2018-01-01 00:15", periods=n, freq="15min")
    df = pd.DataFrame(
        {
            "upgrade": 0,
            "in.state": state,
            "in.comstock_building_type": bt,
            "timestamp": t,
            "models_used": 3,
            "floor_area_represented": 1000.0 * scale,
            "out.electricity.cooling.energy_consumption.kwh": np.arange(n) * scale,
            "out.electricity.total.energy_consumption.kwh": np.arange(n) * scale + 1,
        }
    )
    df.to_csv(path, index=False)
    return path


def frames_for(tmp_path, state, scale):
    out = {}
    for k, bt in enumerate(["hospital", "warehouse"]):
        p = fake_csv(tmp_path / f"{state}-{bt}.csv", state, bt, scale * (k + 1))
        out[bt] = eulp.read_aggregate(p)
    return out


def test_state_dataset_shape_and_nan_for_missing_types(tmp_path):
    ds = eulp.state_dataset(REL, "WY", frames_for(tmp_path, "WY", 1.0))
    v = ds["out.electricity.total.energy_consumption.kwh"]
    assert v.dims == ("state", "building_type", "time") and v.dtype == np.float32
    assert ds.sizes["building_type"] == 15
    hosp = list(ds.building_type.values).index("hospital")
    assert float(v[0, hosp, 2]) == 3.0
    assert np.isnan(v[0, 0]).all()


def test_write_is_append_only_and_resumable(tmp_path, local_config):
    repo = get_config().icechunk_repo("bkr/obs/grid/eulp_test.icechunk")
    for state, scale in (("WY", 1.0), ("CO", 2.0)):
        ds = eulp.state_dataset(REL, state, frames_for(tmp_path, state, scale))
        assert eulp.write_state(repo, REL, ds)
        assert not eulp.write_state(repo, REL, ds)
    out = read_store_group(repo)
    assert list(out.state.values) == ["WY", "CO"]
    hosp = list(out.building_type.values).index("hospital")
    got = (
        out["out.electricity.cooling.energy_consumption.kwh"]
        .sel(state="CO")
        .isel(building_type=hosp)
    )
    np.testing.assert_allclose(got.values, np.arange(6) * 2.0)
    assert "CC BY 4.0" in out.attrs["license"] and "CAVEAT" in out.attrs["license"]
    assert out.attrs["doi"] == eulp.DOI


def read_store_group(repo):
    import xarray as xr

    return xr.open_zarr(repo.readonly_session("main").store, group=REL.group, consolidated=False)


def test_urls_match_oedi_layout():
    assert (
        eulp.RELEASES["resstock_amy2018_2025r1"]
        .url("AK", "mobile_home")
        .endswith(
            "2025/resstock_amy2018_release_1/timeseries_aggregates/by_state/upgrade=0/state=AK/"
            "up00-ak-mobile_home.csv"
        )
    )
    assert REL.url("WY", "warehouse").endswith("state=WY/up0-wy-warehouse.csv")


def test_fetch_state_skips_404_but_raises_on_other_failures(tmp_path, monkeypatch):
    from planetary_datasets.common import download

    source = fake_csv(tmp_path / "src.csv", "CA", "hospital", 1.0)

    class Response:
        content = source.read_bytes()

    def only_hospital(url, **kwargs):
        assert kwargs["none_on_404"]
        return Response() if "hospital" in url else None

    monkeypatch.setattr(download, "get_with_retries", only_hospital)
    frames = eulp.fetch_state(REL, "CA", tmp_path / "dl")
    assert list(frames) == ["hospital"]

    def failing(url, **kwargs):
        raise RuntimeError("all attempts failed")

    monkeypatch.setattr(download, "get_with_retries", failing)
    import pytest

    with pytest.raises(RuntimeError):
        eulp.fetch_state(REL, "CA", tmp_path / "dl")

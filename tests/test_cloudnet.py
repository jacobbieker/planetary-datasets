"""Offline tests for the Cloudnet classification store: the API and downloads are faked."""

from __future__ import annotations

import json
import pathlib

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.observations import cloudnet
from planetary_datasets.providers.observations.cloudnet import (
    N_BINS,
    N_CLASSES,
    CloudnetProvider,
    hourly_profile,
    month_files,
    month_table,
)

ALT = 100.0


def classification_file(path: pathlib.Path, hours=(0, 1)) -> pathlib.Path:
    times = np.concatenate([h + np.arange(0, 1, 0.25) for h in hours])
    height = ALT + np.arange(80) * 125.0
    cls = np.zeros((len(times), len(height)))
    cls[:, 4] = 1  # liquid cloud at 500 m above ground for every profile
    cls[: len(times) // 2, 10:12] = 4  # ice in the first half
    ds = xr.Dataset(
        {"target_classification": (("time", "height"), cls)},
        coords={"time": times, "height": height},
    )
    ds.to_netcdf(path)
    return path


def meta(day="2024-01-03"):
    return {
        "uuid": "u-" + day,
        "filename": f"{day.replace('-', '')}_hyytiala_classification.nc",
        "measurementDate": day,
        "pid": "https://hdl.handle.net/x",
        "checksum": "abc",
        "version": "",
        "errorLevel": "pass",
        "downloadUrl": "https://example.invalid/f.nc",
        "site": {
            "id": "hyytiala",
            "latitude": 61.8,
            "longitude": 24.3,
            "altitude": ALT,
            "type": ["cloudnet"],
        },
    }


def test_hourly_profile(tmp_path):
    path = classification_file(tmp_path / "c.nc")
    with xr.open_dataset(path, decode_times=False) as ds:
        red = hourly_profile(ds, ALT, pd.Timestamp("2024-01-03"))
    assert list(red["hour"]) == [
        np.datetime64("2024-01-03T00", "ns"),
        np.datetime64("2024-01-03T01", "ns"),
    ]
    frac = red["class_fraction"]
    assert frac.shape == (2, N_CLASSES, N_BINS)
    # 125 m cells, 250 m bins: bin 2 holds cells 4 (liquid) and 5 (clear), so 50/50
    assert frac[0, 1, 2] == 50 and frac[0, 0, 2] == 50
    assert frac[:, :, 2].sum(axis=1).tolist() == [100, 100]
    assert (red["cloud_fraction"] == 100).all()
    assert np.allclose(red["cloud_base"], 500.0)
    assert red["n_profiles"].tolist() == [4, 4]


def test_month_table_orders_and_labels(tmp_path):
    rows = []
    for day in ("2024-01-04", "2024-01-03"):
        with xr.open_dataset(classification_file(tmp_path / f"{day}.nc"), decode_times=False) as ds:
            r = hourly_profile(ds, ALT, pd.Timestamp(day))
        r["meta"] = meta(day)
        rows.append(r)
    ds = month_table(rows)
    assert ds.sizes["time"] == 4
    assert ds.time.values[0] == np.datetime64("2024-01-03T00", "ns")
    assert ds.attrs["license"] == "CC BY 4.0"
    assert ds["file_uuid"].values[0] == "u-2024-01-03"
    assert ds["class_fraction"].dtype == np.uint8


class FakeResp:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self.payload


class FakeSession:
    def get(self, url, params=None, **kw):
        if url.endswith("/sites"):
            return FakeResp(
                [
                    {"id": "hyytiala", "type": ["cloudnet"]},
                    {"id": "arm-site", "type": ["arm"]},
                ]
            )
        good, bad, arm = meta(), meta("2024-01-04"), meta("2024-01-05")
        bad["errorLevel"] = "error"
        arm["site"] = {**arm["site"], "id": "arm-site"}
        return FakeResp([arm, bad, good])


def test_month_files_filters_sites_and_errors():
    out = month_files(pd.Timestamp("2024-01-15"), session=FakeSession())
    assert [f["uuid"] for f in out] == ["u-2024-01-03"]


def test_provider_roundtrip(local_config, tmp_path, monkeypatch):
    monkeypatch.setattr(cloudnet, "month_files", lambda month, session=None: [meta()])

    def fake_download(url, dest, **kw):
        return classification_file(pathlib.Path(dest))

    monkeypatch.setattr(cloudnet, "download_one", fake_download)
    provider = CloudnetProvider(config=local_config)
    it = pd.Timestamp("2024-01-01")
    assert provider.run_partition(it) is True
    assert provider.missing_timesteps([it]) == []
    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert ds.sizes["time"] == 2
    assert ds.attrs["license"] == "CC BY 4.0"
    assert str(ds["site_id"].values[0]) == "hyytiala"

"""SENSE smart-meter reader: grid layout, stored-zip parquet, own-job polling, secrets, offline."""

from __future__ import annotations

import io
import json
import shutil
import urllib.error
import zipfile

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import xarray as xr

from planetary_datasets.providers.grid import sdr_smart_meter as sdr

KEY = "sense_TESTKEY123"
LINK = "https://bucket.s3.eu-west-2.amazonaws.com/x.zip?X-Amz-Signature=SIGSECRET&X-Amz-Date=1"


@pytest.fixture(autouse=True)
def key_file(tmp_path, monkeypatch):
    path = tmp_path / "key"
    path.write_text(KEY + "\n")
    monkeypatch.setenv(sdr.KEY_FILE_ENV, str(path))


def rows(entries):
    """entries: (feeder, stamp, count, total)."""
    return pa.table(
        {
            "dataset_id": [e[0] for e in entries],
            "dno_alias": ["SSEN"] * len(entries),
            "secondary_substation_id": [f"s{e[0]}" for e in entries],
            "lv_feeder_id": ["1"] * len(entries),
            "secondary_substation_latitude": [56.5] * len(entries),
            "secondary_substation_longitude": [-3.0] * len(entries),
            "output_area_code": ["S0100"] * len(entries),
            "output_area_name": ["Somewhere"] * len(entries),
            "region": ["North Scotland"] * len(entries),
            "aggregated_device_count_active": [float(e[2]) for e in entries],
            "total_consumption_active_import": [float(e[3]) for e in entries],
            "data_collection_log_timestamp": pa.array(
                [pd.Timestamp(e[1], tz="UTC") for e in entries], pa.timestamp("us", tz="Etc/UTC")
            ),
        }
    )


def make_zip(path, table, row_group_size=2):
    buffer = io.BytesIO()
    pq.write_table(table, buffer, row_group_size=row_group_size)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_STORED) as archive:
        archive.writestr(
            "energy_systems_catapult.ssen_aggregated_smart_meter_usage.t.parquet", buffer.getvalue()
        )
    return path


BASE = [
    ("100", "2026-08-01 00:00", 25, 2789.5),
    ("100", "2026-08-01 00:30", 24, 2700.0),
    ("200", "2026-08-01 00:30", 7, 100.25),
    ("200", "2026-08-31 23:30", 9, 5.0),
    ("100", "2026-08-15 12:00", 11, 1.0),
]


def test_table_names():
    assert sdr.table_name("ssen", pd.Timestamp("2026-08-15")) == "ssen_august2026"
    assert (
        sdr.table_name("nged", pd.Timestamp("2025-01-01"), partial=True)
        == "nged_january2025_partial"
    )


def test_dense_grid_from_a_stored_zip(tmp_path):
    parquet, handle = sdr.parquet_in_zip(make_zip(tmp_path / "t.zip", rows(BASE)))
    try:
        ds = sdr.to_dataset(parquet, pd.Timestamp("2026-08-20"), "ssen", "ssen_august2026", False)
    finally:
        handle.close()
    assert ds.sizes == {"time": 1488, "feeder": 2}
    assert list(ds["feeder_id"].values) == ["100", "200"]
    assert pd.DatetimeIndex(ds.time.values).is_monotonic_increasing
    total = ds["total_active_import"]
    assert float(total.isel(time=0, feeder=0)) == 2789.5
    assert float(total.isel(time=1, feeder=1)) == 100.25
    assert float(total.isel(time=-1, feeder=1)) == 5.0
    assert float(ds["device_count_active"].isel(time=1, feeder=0)) == 24.0
    assert np.isnan(float(total.isel(time=5, feeder=0)))
    assert ds["ingested"].values.sum() == 4 and ds["ingested"].values[0]
    assert ds.attrs["attribution"] == "Energy Systems Catapult / SENSE platform; source DNO SSEN"
    assert ds.attrs["license"] == "CC-BY-4.0" and ds.attrs["source_rows"] == len(BASE)
    assert KEY not in json.dumps(ds.attrs, default=str)


def test_nothing_is_masked_even_below_five_meters(tmp_path):
    table = rows([("100", "2026-08-01 00:00", 1, 3.0)])
    parquet, handle = sdr.parquet_in_zip(make_zip(tmp_path / "t.zip", table))
    ds = sdr.to_dataset(parquet, pd.Timestamp("2026-08-01"), "ssen", "t", False)
    handle.close()
    assert float(ds["total_active_import"].isel(time=0, feeder=0)) == 3.0


def test_bad_rows_are_refused_and_conflicts_counted(tmp_path):
    parquet, handle = sdr.parquet_in_zip(
        make_zip(tmp_path / "b.zip", rows([("100", "2026-09-01 00:00", 5, 1.0)]))
    )
    with pytest.raises(ValueError, match="outside"):
        sdr.to_dataset(parquet, pd.Timestamp("2026-08-01"), "ssen", "t", False)
    handle.close()
    stray = rows([("100", "2026-08-01 00:00", 5, 1.0), ("100", "2026-08-01 00:10", 5, 9.0)])
    parquet, handle = sdr.parquet_in_zip(make_zip(tmp_path / "s.zip", stray))
    kept = []
    ds = sdr.to_dataset(parquet, pd.Timestamp("2026-08-01"), "ssen", "t", False, kept)
    units = sdr.feeder_table(parquet)
    handle.close()
    assert ds.attrs["off_grid_rows"] == 1 and ds["ingested"].values.sum() == 1
    off = sdr.stray_dataset(kept, units)
    assert off["stamp"].values[0] == np.datetime64("2026-08-01T00:10:00")
    assert off["feeder"].values[0] == 0 and float(off["total_active_import"][0]) == 9.0
    twice = rows([("100", "2026-08-01 00:00", 5, 1.0), ("100", "2026-08-01 00:00", 5, 2.0)])
    parquet, handle = sdr.parquet_in_zip(make_zip(tmp_path / "c.zip", twice, row_group_size=1))
    ds = sdr.to_dataset(parquet, pd.Timestamp("2026-08-01"), "ssen", "t", False)
    handle.close()
    assert ds.attrs["conflicting_repeats"] == 1 and ds.attrs["repeated_rows"] == 1


class FakeClient:
    def __init__(self, tables):
        self.tables, self.submitted = tables, []

    def submit(self, dno, table, name):
        self.submitted.append(table)
        return table

    def wait(self, job_id):
        return job_id if job_id in self.tables else None


def run_provider(provider, tmp_path, monkeypatch, tables):
    client = FakeClient(tables)
    provider.client = client

    def fake_download(link, dest, **kwargs):
        shutil.copy(tables[link], dest)
        return dest

    monkeypatch.setattr(sdr, "download_one", fake_download)
    return provider.run_partition(pd.Timestamp("2026-08-01")), client


def stored(provider):
    return xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        group="202608",
        consolidated=False,
    ).load()


def test_partial_month_is_replaced_by_the_full_table_in_a_new_commit(
    tmp_path, local_config, monkeypatch
):
    partial = make_zip(tmp_path / "p.zip", rows(BASE[:2]))
    full = make_zip(tmp_path / "f.zip", rows(BASE))
    provider = sdr.SdrSmartMeterProvider(dno="ssen")
    wrote, client = run_provider(
        provider, tmp_path, monkeypatch, {"ssen_august2026_partial": partial}
    )
    assert wrote is True and client.submitted == ["ssen_august2026", "ssen_august2026_partial"]
    first = stored(provider)
    assert first.attrs["source_partial"] is True and first.sizes["feeder"] == 1
    assert provider.missing_timesteps([pd.Timestamp("2026-08-01")]) == [pd.Timestamp("2026-08-01")]
    wrote, _ = run_provider(
        provider,
        tmp_path,
        monkeypatch,
        {"ssen_august2026": full, "ssen_august2026_partial": partial},
    )
    assert wrote is True
    second = stored(provider)
    assert second.attrs["source_partial"] is False and second.sizes["feeder"] == 2
    assert float(second["total_active_import"].isel(time=0, feeder=0)) == 2789.5
    assert provider.missing_timesteps([pd.Timestamp("2026-08-01")]) == []
    wrote, _ = run_provider(provider, tmp_path, monkeypatch, {"ssen_august2026": full})
    assert wrote is False
    history = list(provider.get_icechunk_repo().ancestry(branch="main"))
    assert len(history) >= 3 and "revision" in history[0].message
    with pytest.raises(ValueError):
        sdr.SdrSmartMeterProvider(dno="ukpn")


def test_off_grid_rows_are_stored_in_their_own_group(tmp_path, local_config, monkeypatch):
    table = rows(BASE[:2] + [("100", "2026-08-01 00:10", 6, 9.5)])
    provider = sdr.SdrSmartMeterProvider(dno="ssen")
    run_provider(
        provider, tmp_path, monkeypatch, {"ssen_august2026": make_zip(tmp_path / "o.zip", table)}
    )
    store = provider.get_icechunk_repo().readonly_session("main").store
    off = xr.open_zarr(store, group=f"202608/{sdr.OFF_GRID}", consolidated=False).load()
    assert off.sizes["row"] == 1 and float(off["total_active_import"][0]) == 9.5
    assert off["stamp"].values[0] == np.datetime64("2026-08-01T00:10:00")
    assert stored(provider).attrs["off_grid_rows"] == 1


def test_only_own_job_is_read_and_secrets_never_surface(monkeypatch):
    others = {
        "job_id": "OTHERJOB",
        "job_status": "complete",
        "download_link": "https://x/y?sig=OTHERSECRET",
    }
    mine = {"job_id": "MYJOB", "job_status": "complete", "download_link": LINK}
    calls = []

    def fake_open(request, timeout=0):
        calls.append((request.method, request.full_url, request.headers.get("Authorization")))
        return io.BytesIO(json.dumps([others, mine]).encode())

    monkeypatch.setattr(sdr.urllib.request, "urlopen", fake_open)
    assert sdr.SenseClient().wait("MYJOB") == LINK
    assert calls[0][2] == f"Bearer {KEY}"

    def refuse(request, timeout=0):
        raise urllib.error.HTTPError(request.full_url, 401, "no", {}, None)

    monkeypatch.setattr(sdr.urllib.request, "urlopen", refuse)
    with pytest.raises(RuntimeError) as caught:
        sdr.SenseClient().request("GET", "/api/v1/jobs/downloads")
    assert KEY not in str(caught.value) and "401" in str(caught.value)
    out = sdr.scrub(f"failed {LINK} with {KEY}")
    assert "SIGSECRET" not in out and KEY not in out


def test_a_job_that_errors_returns_none(monkeypatch):
    job = {"job_id": "J", "job_status": "error", "download_link": None}
    monkeypatch.setattr(
        sdr.urllib.request,
        "urlopen",
        lambda request, timeout=0: io.BytesIO(json.dumps([job]).encode()),
    )
    assert sdr.SenseClient().wait("J") is None


def test_missing_key_configuration_is_a_clear_error(monkeypatch):
    monkeypatch.delenv(sdr.KEY_FILE_ENV)
    with pytest.raises(RuntimeError, match=sdr.KEY_FILE_ENV):
        sdr.api_key()


def test_unknown_table_is_skipped_on_a_404(monkeypatch):
    def refuse(request, timeout=0):
        raise urllib.error.HTTPError(request.full_url, 404, "no", {}, None)

    monkeypatch.setattr(sdr.urllib.request, "urlopen", refuse)
    assert sdr.SenseClient().submit("ssen", "ssen_march2020", "n") is None

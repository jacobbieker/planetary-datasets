"""SENSE smart-meter reader: grid layout, stored-zip parquet, own-job polling, secrets, offline."""

from __future__ import annotations

import io
import json
import shutil
import urllib.error
import urllib.request
import zipfile

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import xarray as xr
import zarr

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
        return table if table in self.tables else None

    def wait(self, job_id):
        return job_id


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


REPEATING = [
    ("100", "2026-08-01 00:00", 5, 1.0),
    ("200", "2026-08-01 00:00", 5, 7.0),
    ("100", "2026-08-01 00:00", 5, 2.0),
    ("100", "2026-08-01 00:30", 5, 3.0),
    ("100", "2026-08-01 00:30", 5, 3.0),
    ("100", "2026-08-01 00:00", 5, 4.0),
]


def test_all_rows_of_differing_repeats_are_kept(tmp_path, local_config, monkeypatch):
    table = rows(REPEATING)
    provider = sdr.SdrSmartMeterProvider(dno="ssen")
    run_provider(
        provider, tmp_path, monkeypatch, {"ssen_august2026": make_zip(tmp_path / "r.zip", table)}
    )
    store = provider.get_icechunk_repo().readonly_session("main").store
    kept = xr.open_zarr(store, group=f"202608/{sdr.REPEATS}", consolidated=False).load()
    assert list(kept["source_row"].values) == [0, 2, 5]
    assert list(kept["total_active_import"].values) == [1.0, 2.0, 4.0]
    grid = stored(provider)
    assert float(grid["total_active_import"].isel(time=0, feeder=0)) == 4.0
    attrs = grid.attrs
    assert attrs["conflicting_repeats"] == 2 and attrs["conflicting_feeder_times"] == 1
    assert attrs["repeats_rows"] == 3 and attrs["repeats_group"] == sdr.REPEATS
    assert attrs["repeated_rows"] == 3


def test_repeats_inside_one_row_group_are_found(tmp_path):
    parquet, handle = sdr.parquet_in_zip(
        make_zip(tmp_path / "g.zip", rows(REPEATING), row_group_size=100)
    )
    kept = []
    ds = sdr.to_dataset(parquet, pd.Timestamp("2026-08-01"), "ssen", "t", False, [], kept)
    handle.close()
    assert parquet.metadata.num_row_groups == 1
    assert ds.attrs["conflicting_repeats"] == 2 and ds.attrs["repeats_rows"] == 3
    assert sum(part.num_rows for part in kept) == 3


def test_repeats_are_added_to_a_stored_month_in_a_new_commit(tmp_path, local_config, monkeypatch):
    zipped = make_zip(tmp_path / "r.zip", rows(REPEATING))
    provider = sdr.SdrSmartMeterProvider(dno="ssen")
    run_provider(provider, tmp_path, monkeypatch, {"ssen_august2026": zipped})
    repo = provider.get_icechunk_repo()
    assert provider.add_repeats(pd.Timestamp("2026-08-01")) is False
    session = repo.writable_session("main")
    attrs = zarr.open_group(session.store, path="202608", mode="r+").attrs
    for name in ("repeats_group", "repeats_rows"):
        del attrs[name]
    attrs["conflicting_repeats"] = 1
    session.commit("simulate a month written before the repeats group")
    before = len(list(repo.ancestry(branch="main")))
    provider.client = FakeClient({"ssen_august2026": zipped})
    assert provider.add_repeats(pd.Timestamp("2026-08-01")) is True
    assert len(list(repo.ancestry(branch="main"))) == before + 1
    grid = stored(provider)
    assert grid.attrs["repeats_rows"] == 3 and grid.attrs["conflicting_repeats"] == 2
    log = json.loads(grid.attrs["revisions"])
    assert log[-1]["previous_conflicting_repeats"] == 1 and log[-1]["repeats_rows"] == 3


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

    monkeypatch.setattr(sdr.OPENER, "open", fake_open)
    assert sdr.SenseClient().wait("MYJOB") == LINK
    assert calls[0][2] == f"Bearer {KEY}"

    def refuse(request, timeout=0):
        raise urllib.error.HTTPError(request.full_url, 401, "no", {}, None)

    monkeypatch.setattr(sdr.OPENER, "open", refuse)
    with pytest.raises(RuntimeError) as caught:
        sdr.SenseClient().request("GET", "/api/v1/jobs/downloads")
    assert KEY not in str(caught.value) and "401" in str(caught.value)
    out = sdr.scrub(f"failed {LINK} with {KEY}")
    assert "SIGSECRET" not in out and KEY not in out


def test_a_job_that_errors_raises(monkeypatch):
    job = {"job_id": "J", "job_status": "error", "download_link": None}
    monkeypatch.setattr(
        sdr.OPENER, "open", lambda request, timeout=0: io.BytesIO(json.dumps([job]).encode())
    )
    with pytest.raises(RuntimeError, match="ended in error"):
        sdr.SenseClient().wait("J")


def test_an_errored_job_is_retried_then_raised_never_read_as_absent(tmp_path, monkeypatch):
    class Failing:
        submitted = 0

        def submit(self, dno, table, name):
            self.submitted += 1
            return f"job{self.submitted}"

        def wait(self, job_id):
            raise RuntimeError("SENSE download job ended in error")

    provider = sdr.SdrSmartMeterProvider(dno="ssen")
    provider.client = Failing()
    with pytest.raises(RuntimeError, match="kept failing"):
        provider.fetch(pd.Timestamp("2026-08-01"), tmp_path)
    assert provider.client.submitted == 3


def test_redirects_are_refused_so_the_key_is_not_forwarded():
    request = urllib.request.Request("https://data.sdr-sense.org.uk/x")
    with pytest.raises(urllib.error.HTTPError, match="redirect refused"):
        sdr.NoRedirect().redirect_request(request, None, 302, "Found", {}, "https://evil.example/")


def test_missing_key_configuration_is_a_clear_error(monkeypatch):
    monkeypatch.delenv(sdr.KEY_FILE_ENV)
    with pytest.raises(RuntimeError, match=sdr.KEY_FILE_ENV):
        sdr.api_key()


def test_unknown_table_is_skipped_on_a_404(monkeypatch):
    def refuse(request, timeout=0):
        raise urllib.error.HTTPError(request.full_url, 404, "no", {}, None)

    monkeypatch.setattr(sdr.OPENER, "open", refuse)
    assert sdr.SenseClient().submit("ssen", "ssen_march2020", "n") is None


def test_scrub_catches_signed_queries_whole_and_case_insensitively():
    out = sdr.scrub("GET /x.zip?a=1&x-amz-signature=SIG&b=PLAIN failed; /y?sig=SECRET2&c=1")
    assert "SIG" not in out and "PLAIN" not in out and "SECRET2" not in out
    assert sdr.scrub("https://h/p?q=1") == "https://h/p<redacted>"
    assert sdr.scrub(f"downloaded {LINK}") == "downloaded <redacted>"
    assert sdr.scrub("got https://b.s3.eu-west-2.amazonaws.com/uuid.zip ok") == "got <redacted> ok"


def test_a_fresh_sink_sees_only_scrubbed_messages_and_exception_text():
    lines = []
    sink = sdr.logger.add(lines.append, format="{message}\n{exception}", level="DEBUG")
    try:
        sdr.logger.info(f"fetching {LINK}")
        try:
            raise RuntimeError(f"bad {LINK} {KEY}")
        except RuntimeError:
            sdr.logger.exception("download failed")
    finally:
        sdr.logger.remove(sink)
    text = "".join(lines)
    assert "<redacted>" in text and "SIGSECRET" not in text and KEY not in text
    assert "RuntimeError" in text and "Traceback" in text


@pytest.mark.parametrize(
    "change",
    [
        {"repeats_rows": 3},
        {"source_partial": True},
        {"source_table": "ssen_august2026_other"},
    ],
)
def test_add_repeats_refuses_when_the_month_changed_during_the_fetch(
    tmp_path, local_config, monkeypatch, change
):
    zipped = make_zip(tmp_path / "r.zip", rows(REPEATING))
    provider = sdr.SdrSmartMeterProvider(dno="ssen")
    run_provider(provider, tmp_path, monkeypatch, {"ssen_august2026": zipped})
    repo = provider.get_icechunk_repo()
    session = repo.writable_session("main")
    attrs = zarr.open_group(session.store, path="202608", mode="r+").attrs
    for name in ("repeats_group", "repeats_rows"):
        del attrs[name]
    session.commit("month written before the repeats group")
    provider.client = FakeClient({"ssen_august2026": zipped})
    process = provider.process

    def process_then_race(*args, **kwargs):
        done = process(*args, **kwargs)
        other = repo.writable_session("main")
        zarr.open_group(other.store, path="202608", mode="r+").attrs.update(change)
        other.commit("another writer got there first")
        return done

    monkeypatch.setattr(provider, "process", process_then_race)
    assert provider.add_repeats(pd.Timestamp("2026-08-01")) is False

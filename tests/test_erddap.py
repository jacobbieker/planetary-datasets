"""Offline tests for the generic ERDDAP tabledap provider: responses are synthetic files."""

from __future__ import annotations

import shutil

import numpy as np
import pandas as pd
import pytest
import requests
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import erddap
from planetary_datasets.providers.observations.erddap import (
    ErddapDataset,
    ErddapProfileProvider,
    ErddapRequestError,
    ErddapTabledapProvider,
    bucket_of,
    dataset_id_of,
    open_points,
    open_profiles,
    parse_catalogue,
    select_datasets,
    tabledap_url,
    to_long,
    to_profiles,
)

SERVER = "https://erddap.example.org/erddap"

CATALOGUE = """datasetID,title,institution,cdm_data_type,minTime,maxTime
,,,,UTC,UTC
allDatasets,* The List of All Active Datasets in this ERDDAP *,Set-me,Other,,
buoy_a,Buoy A,RA one,TimeSeries,2020-01-01T00:00:00Z,2026-11-30T23:00:00Z
buoy_b,Buoy B,RA two,TimeSeries,2024-03-15T00:00:00Z,
ship_c,Ship C,RA one,Trajectory,2024-02-01T00:00:00Z,2024-02-10T00:00:00Z
meta_d,Metadata,RA one,Other,,
"""


def station(
    times,
    temperature,
    qc=None,
    station_fill=True,
    lat=33.99,
    lon=-77.36,
    extra: dict | None = None,
) -> xr.Dataset:
    """A response shaped like the IOOS sensor catalogue's: a QARTOD flag per variable."""
    n = len(times)
    t = np.array(pd.to_datetime(times), dtype="datetime64[ns]")
    data = {
        "time": ("row", t, {"standard_name": "time", "axis": "T"}),
        "latitude": ("row", np.full(n, lat), {"standard_name": "latitude", "axis": "Y"}),
        "longitude": ("row", np.full(n, lon), {"standard_name": "longitude", "axis": "X"}),
        "z": (
            "row",
            np.zeros(n),
            {"standard_name": "altitude", "axis": "Z", "units": "m", "positive": "up"},
        ),  # fmt: skip
        "sea_water_temperature": (
            "row",
            np.asarray(temperature, dtype="float64"),
            {
                "standard_name": "sea_water_temperature",
                "units": "degree_Celsius",
                "long_name": "Water Temperature",
                "ancillary_variables": (
                    "sea_water_temperature_qc_agg sea_water_temperature_qc_tests"
                ),
            },
        ),
        "sea_water_temperature_qc_agg": (
            "row",
            np.asarray(qc if qc is not None else np.ones(n), dtype="float32"),
            {"standard_name": "aggregate_quality_flag"},
        ),
        "sea_water_temperature_qc_tests": ("row", np.full(n, 12345.0)),
        "station": (
            "row",
            np.full(n, np.nan if station_fill else 7.0),
            {"cf_role": "timeseries_id"},
        ),
    }
    for name, values in (extra or {}).items():
        data[name] = ("row", np.asarray(values, dtype="float64"), {"units": "1"})
    ds = xr.Dataset({k: xr.Variable(*v) for k, v in data.items()})
    ds.attrs = {
        "title": "Buoy",
        "institution": "RA",
        "license": "CC0",
        "cdm_data_type": "TimeSeries",
    }
    return ds


def glider(profile_times, levels=3, dataset_id="g1") -> xr.Dataset:
    """A response shaped like the glider DAC's: profile variables repeated on each row."""
    rows = []
    for k, when in enumerate(profile_times):
        for j in range(levels):
            rows.append((k + 100, pd.Timestamp(when), 30.0 + k, -60.0 - k, 5.0 * (j + 1),
                         20.0 - j, j % 2))  # fmt: skip
    pid, t, lat, lon, depth, temp, qc = (np.array(c) for c in zip(*rows))
    ds = xr.Dataset(
        {
            "trajectory": (
                "row",
                np.array([dataset_id] * len(rows), dtype=object),
                {"cf_role": "trajectory_id"},
            ),  # fmt: skip
            "profile_id": ("row", pid.astype("int32"), {"cf_role": "profile_id"}),
            "time": ("row", t.astype("datetime64[ns]")),
            "latitude": ("row", lat),
            "longitude": ("row", lon),
            "depth": ("row", depth.astype("float32"), {"axis": "Z", "positive": "down"}),
            "temperature": ("row", temp.astype("float32")),
            "temperature_qc": ("row", qc.astype("int8")),
        }
    )
    ds.attrs = {"title": dataset_id, "license": "CC0", "cdm_data_type": "TrajectoryProfile"}
    return ds


class FakeServer:
    """Serves prepared responses by dataset id; anything else is "no matching results"."""

    def __init__(self, tmp_path, responses: dict[str, xr.Dataset], failing=()):
        self.files = {}
        self.failing = set(failing)
        self.requests: list[str] = []
        for dataset_id, ds in responses.items():
            path = tmp_path / f"src_{dataset_id}.nc"
            ds.to_netcdf(path)
            self.files[dataset_id] = path

    def get(self, url, dest=None, timeout=None, **kwargs):
        self.requests.append(url)
        dataset_id = dataset_id_of(url)
        if dataset_id in self.failing:
            raise ErddapRequestError(f"{url}: HTTP 500")
        if dataset_id not in self.files:
            return None
        shutil.copy(self.files[dataset_id], dest)
        return dest


class Points(ErddapTabledapProvider):
    name = "erddap_test"
    store_prefix = "bkr/obs/erddap_test.icechunk"
    server = SERVER
    license = "test licence"
    cdm_data_types = ("TimeSeries", "Trajectory")


class Profiles(ErddapProfileProvider):
    name = "erddap_profiles_test"
    store_prefix = "bkr/obs/erddap_profiles_test.icechunk"
    server = SERVER
    level_variables = ("depth", "temperature", "temperature_qc", "salinity", "precise_time")


def catalogue(*ids, start="2024-01-01", end=None):
    return [
        ErddapDataset(
            d,
            cdm_data_type="TimeSeries",
            min_time=pd.Timestamp(start),
            max_time=pd.Timestamp(end) if end else None,
        )  # fmt: skip
        for d in ids
    ]


# ---------------------------------------------------------------------- discovery


def test_catalogue_is_parsed_and_filtered_by_time_type_and_name():
    found = parse_catalogue(CATALOGUE)
    assert [d.dataset_id for d in found] == ["buoy_a", "buoy_b", "ship_c", "meta_d"]
    assert found[1].max_time is None
    feb = (pd.Timestamp("2024-02-01"), pd.Timestamp("2024-03-01"))
    assert [d.dataset_id for d in select_datasets(found, *feb)] == ["buoy_a", "ship_c"]
    april = (pd.Timestamp("2024-04-01"), pd.Timestamp("2024-05-01"))
    assert [d.dataset_id for d in select_datasets(found, *april)] == ["buoy_a", "buoy_b"]
    assert [d.dataset_id for d in select_datasets(found, *feb, ("Trajectory",))] == ["ship_c"]
    assert [d.dataset_id for d in select_datasets(found, *april, exclude="_b$")] == ["buoy_a"]
    assert [d.dataset_id for d in select_datasets(found, *april, include="^buoy_b")] == ["buoy_b"]


def test_a_request_url_names_its_dataset_and_window():
    url = tabledap_url(SERVER, "ism-aoos_x", pd.Timestamp("2024-02-01"), pd.Timestamp("2024-03-01"))
    assert url == (
        f"{SERVER}/tabledap/ism-aoos_x.nc?&time%3E=2024-02-01T00%3A00%3A00Z"
        f"&time%3C2024-03-01T00%3A00%3A00Z"
    )
    assert dataset_id_of(url) == "ism-aoos_x"
    assert bucket_of("ism-aoos_x", 16) == bucket_of("ism-aoos_x", 16) < 16


# ---------------------------------------------------------------------- requests


class Response:
    def __init__(self, status, body=b"", headers=None):
        self.status_code = status
        self.content = body
        self.text = body.decode()
        self.headers = headers or {}

    def iter_content(self, chunk_size):
        yield self.content

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class Session:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = 0

    def get(self, url, timeout=None, stream=False):
        self.calls += 1
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


@pytest.fixture
def no_sleep(monkeypatch):
    slept = []
    monkeypatch.setattr(erddap.time, "sleep", slept.append)
    return slept


def test_no_matching_results_is_an_empty_answer(no_sleep):
    body = b'Error {\n code=404;\n message="Not Found: Your query produced no matching results."\n}'
    assert erddap.erddap_get(SERVER + "/x", session=Session([Response(404, body)])) is None
    assert no_sleep == []


def test_a_proxied_servers_404_is_an_empty_answer(no_sleep):
    body = (
        b'Error {\n    code=500;\n    message="Internal Server Error: HTTP status code=404 '
        b"java.io.FileNotFoundException: https://erddap.sensors.axds.co/erddap/tabledap/"
        b'ism-aoos-backyardbuoys-dease-inl.nccsv?&time%3E=2001-01-01T00%3A00%3A00Z";\n}'
    )
    session = Session([Response(500, body)])
    assert erddap.erddap_get(SERVER + "/x", session=session) is None
    assert session.calls == 1
    assert no_sleep == []


def test_any_other_500_is_still_retried(no_sleep):
    session = Session([Response(500, b"Internal Server Error: java.lang.OutOfMemoryError")] * 2)
    with pytest.raises(ErddapRequestError, match="after 2 attempts"):
        erddap.erddap_get(SERVER + "/x", session=session, attempts=2)
    assert session.calls == 2


def test_rate_limits_and_outages_are_retried_after_retry_after(tmp_path, no_sleep):
    session = Session(
        [
            Response(429, b"slow down", {"Retry-After": "42"}),
            requests.ConnectionError("reset"),
            Response(503, b"busy"),
            Response(200, b"payload"),
        ]
    )
    dest = tmp_path / "out.nc"
    assert erddap.erddap_get(SERVER + "/x", dest, session=session, backoff=1.0) == dest
    assert dest.read_bytes() == b"payload"
    assert no_sleep == [42.0, 2.0, 4.0]
    assert not (tmp_path / "out.nc.part").exists()


def test_a_refused_request_raises_without_retrying(no_sleep):
    session = Session([Response(400, b"Query error: bad variable")])
    with pytest.raises(ErddapRequestError, match="400"):
        erddap.erddap_get(SERVER + "/x", session=session)
    assert session.calls == 1


def test_a_request_failing_every_attempt_raises(no_sleep):
    session = Session([Response(502, b"bad gateway")] * 3)
    with pytest.raises(ErddapRequestError, match="after 3 attempts"):
        erddap.erddap_get(SERVER + "/x", session=session, attempts=3)


# ---------------------------------------------------------------------- reading


def test_long_rows_keep_the_aggregate_flag_and_drop_missing_values():
    ds = station(
        ["2024-02-01T00:00", "2024-02-01T01:00", "2024-02-01T02:00"],
        [10.0, np.nan, 10.25],
        qc=[1, 9, 3],
        extra={"wind_speed": [3.0, 4.0, np.nan]},
    )
    rows, series = to_long(ds, "buoy_a")
    assert list(series["variable"]) == ["sea_water_temperature", "wind_speed"]
    assert list(series["qc_variable"]) == ["sea_water_temperature_qc_agg", ""]
    # The station id is only fill, so the dataset id names the platform.
    assert set(series["platform_code"]) == {"buoy_a"}
    temp = rows[rows["series_key"] == 0]
    assert temp["value"].tolist() == [10.0, 10.25]
    assert temp["qc"].tolist() == [1.0, 3.0]
    assert rows[rows["series_key"] == 1]["qc"].isna().all()
    assert len(rows) == 4


def test_a_platform_id_variable_splits_series():
    ds = station(["2024-02-01", "2024-02-02"], [1.0, 2.0], station_fill=False)
    # One constant numeric id says nothing the dataset id does not.
    assert set(to_long(ds, "buoy_a")[1]["platform_code"]) == {"buoy_a"}
    ds["station"] = ("row", np.array([7.0, 8.0]), {"cf_role": "timeseries_id"})
    rows, series = to_long(ds, "multi")
    assert list(series["platform_code"]) == ["7", "8"]
    assert rows["series_key"].tolist() == [0, 1]
    ds["station"] = ("row", np.array(["A1", "A1"], dtype=object), {"cf_role": "timeseries_id"})
    assert list(to_long(ds, "multi")[1]["platform_code"]) == ["A1"]


def test_profiles_are_runs_of_rows_with_their_levels():
    ds = glider(["2024-02-01T00:00", "2024-02-01T03:00"], levels=3)
    profiles, levels = to_profiles(
        ds, ("profile_id", "time", "latitude"), ("depth", "temperature", "oxygen")
    )
    assert profiles["profile_id"].tolist() == [100.0, 101.0]
    assert profiles["src_start"].tolist() == [0, 3]
    assert profiles["src_count"].tolist() == [3, 3]
    assert levels["depth"].tolist() == [5.0, 10.0, 15.0] * 2
    assert np.isnan(levels["oxygen"]).all()


# ---------------------------------------------------------------------- provider


@pytest.fixture
def now_settled(monkeypatch):
    monkeypatch.setattr(ErddapTabledapProvider, "settled", lambda self, it, now=None: True)


def month_of(day: str, hours: int = 48, start: float = 10.0) -> list:
    return [pd.Timestamp(day) + pd.Timedelta(h, "h") for h in range(hours)]


def install(monkeypatch, tmp_path, provider, responses, ids=None, failing=()):
    server = FakeServer(tmp_path, responses, failing)
    monkeypatch.setattr(erddap, "erddap_get", server.get)
    ids = ids or list(responses)
    provider._catalogue = (float("inf"), catalogue(*ids, *failing))
    return server


def test_a_month_is_written_in_batches_and_read_back(
    local_config, tmp_path, monkeypatch, now_settled
):
    feb = month_of("2024-02-29")  # runs into March: those rows belong to March
    responses = {
        f"buoy_{i}": station(
            feb, np.arange(len(feb)) + i / 4, extra={"wind_speed": np.ones(len(feb))}
        )
        for i in range(5)
    }
    provider = Points()
    provider.batches = 3
    server = install(monkeypatch, tmp_path, provider, responses)
    assert provider.run_partition(pd.Timestamp("2024-02-01"))
    repo = provider.get_icechunk_repo()
    done = multidim.ledger(repo)
    assert "2024-02" in done
    assert {f"2024-02/b{b:02d}" for b in {bucket_of(f"buoy_{i}", 3) for i in range(5)}} <= done
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes["dataset"] == 5
    assert store.sizes["series"] == 10
    assert store.sizes["observation"] == 5 * 2 * 24
    assert store.attrs["license"] == "test licence"
    assert set(store["license"].values) == {"CC0"}

    out = open_points(provider.store_prefix, "2024-02-28", "2024-03-01", repo=repo)
    assert out.sizes["observation"] == 5 * 2 * 24
    assert (np.diff(out["time"].values.astype("int64")) >= 0).all()
    one = out.isel(observation=np.flatnonzero(
        (out["dataset_id"].values == "buoy_2") & (out["variable"].values == "sea_water_temperature")
    ))  # fmt: skip
    assert one["value"].values.tolist() == (np.arange(24) + 0.5).tolist()
    assert one["units"].values[0] == "degree_Celsius"
    temps = open_points(
        provider.store_prefix, "2024-02-01", "2024-03-01", standard_name="sea_water_temperature",
        bbox=(-80, 30, -70, 40), repo=repo,
    )  # fmt: skip
    assert temps.sizes["observation"] == 5 * 24

    # Done months are skipped without a request.
    before = len(server.requests)
    assert not provider.run_partition(pd.Timestamp("2024-02-01"))
    assert len(server.requests) == before


def test_a_second_month_reuses_series_and_adds_new_datasets(
    local_config, tmp_path, monkeypatch, now_settled
):
    feb, mar = month_of("2024-02-01"), month_of("2024-03-01")
    provider = Points()
    install(monkeypatch, tmp_path, provider, {"buoy_a": station(feb, np.ones(48))})
    provider.run_partition(pd.Timestamp("2024-02-01"))
    install(
        monkeypatch, tmp_path, provider,
        {"buoy_a": station(mar, np.ones(48) * 2), "buoy_b": station(mar, np.ones(48) * 3)},
    )  # fmt: skip
    provider.run_partition(pd.Timestamp("2024-03-01"))
    repo = provider.get_icechunk_repo()
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store["dataset_id"].values.tolist() == ["buoy_a", "buoy_b"]
    assert store.sizes["series"] == 2
    out = open_points(provider.store_prefix, "2024-03-01", "2024-04-01", repo=repo)
    by = {d: set(out["value"].values[out["dataset_id"].values == d]) for d in ("buoy_a", "buoy_b")}
    assert by == {"buoy_a": {2.0}, "buoy_b": {3.0}}
    assert set(store["day_date"].values.astype("datetime64[D]").astype(str)) == {
        "2024-02-01", "2024-02-02", "2024-03-01", "2024-03-02",
    }  # fmt: skip


def test_a_few_failed_datasets_are_skipped_but_an_outage_raises(
    local_config, tmp_path, monkeypatch, now_settled
):
    feb = month_of("2024-02-01")
    responses = {f"buoy_{i:02d}": station(feb, np.ones(48)) for i in range(10)}
    provider = Points()
    install(monkeypatch, tmp_path, provider, responses, failing=["buoy_bad"])
    assert provider.run_partition(pd.Timestamp("2024-02-01"))
    store = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    assert store.sizes["dataset"] == 10

    provider = Points()
    install(monkeypatch, tmp_path, provider, {"buoy_00": station(feb, np.ones(48))},
            failing=["down_1", "down_2"])  # fmt: skip
    with pytest.raises(ErddapRequestError, match="2 of 3"):
        provider.run_partition(pd.Timestamp("2024-03-01"))
    assert "2024-03" not in multidim.ledger(provider.get_icechunk_repo())


def test_an_unsettled_month_is_not_requested(local_config):
    provider = Points()
    now = pd.Timestamp("2024-03-05")
    assert not provider.settled(pd.Timestamp("2024-02-01"), now=now)
    assert provider.settled(pd.Timestamp("2024-02-01"), now=pd.Timestamp("2024-03-08"))
    provider._catalogue = (float("inf"), catalogue("buoy_a"))
    assert provider.fetch(pd.Timestamp("2099-01-01")) == []


def test_an_empty_month_is_ledgered_once_the_store_exists(
    local_config, tmp_path, monkeypatch, now_settled
):
    provider = Points()
    install(
        monkeypatch, tmp_path, provider, {"buoy_a": station(month_of("2024-02-01"), np.ones(48))}
    )
    provider.run_partition(pd.Timestamp("2024-02-01"))
    provider._catalogue = (float("inf"), [])
    assert provider.fetch(pd.Timestamp("2024-05-01")) == [erddap.EMPTY_SOURCE]
    assert not provider.run_partition(pd.Timestamp("2024-05-01"))
    assert "2024-05" in multidim.ledger(provider.get_icechunk_repo())
    assert provider.missing_timesteps(
        pd.DatetimeIndex(["2024-02-01", "2024-05-01", "2024-06-01"])
    ) == [pd.Timestamp("2024-06-01")]


def test_profiles_are_written_as_contiguous_ragged_arrays(
    local_config, tmp_path, monkeypatch, now_settled
):
    responses = {
        "g1": glider(["2024-02-01T06:00", "2024-02-02T06:00", "2024-03-01T01:00"], levels=3),
        "g2-delayed": glider(["2024-02-01T12:00"], levels=4, dataset_id="g2"),
    }
    # Only one dataset has a per-level time; the other's levels get NaT.
    responses["g1"]["precise_time"] = responses["g1"]["time"] + np.timedelta64(1, "s")
    provider = Profiles()
    install(monkeypatch, tmp_path, provider, responses)
    assert provider.run_partition(pd.Timestamp("2024-02-01"))
    repo = provider.get_icechunk_repo()
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    # The March profile came back in the response but belongs to March.
    assert store.sizes["profile"] == 3
    assert store.sizes["level"] == 3 + 4 + 3
    assert store["profile_level_start"].values.tolist() == [0, 3, 7]

    out = open_profiles(provider.store_prefix, "2024-02-01T10:00", "2024-03-01", repo=repo)
    assert out["dataset_id"].values.tolist() == ["g2-delayed", "g1"]
    assert out["profile_level_start"].values.tolist() == [0, 4]
    assert out["depth"].values.tolist() == [5.0, 10.0, 15.0, 20.0, 5.0, 10.0, 15.0]
    assert out["temperature_qc"].values.tolist() == [0, 1, 0, 1, 0, 1, 0]
    assert np.isnan(out["salinity"].values).all()
    assert np.isnat(out["precise_time"].values[:4]).all()
    assert out["precise_time"].values[4] == np.datetime64("2024-02-02T06:00:01", "ns")


def test_empty_batches_before_the_store_exists_are_ledgered_with_the_month(
    local_config, tmp_path, monkeypatch, now_settled
):
    provider = Points()
    provider.batches = 8
    responses = {"buoy_a": station(month_of("2024-02-01"), np.ones(48))}
    install(monkeypatch, tmp_path, provider, responses)
    assert provider.run_partition(pd.Timestamp("2024-02-01"))
    done = multidim.ledger(provider.get_icechunk_repo())
    assert done == {"2024-02", *(f"2024-02/b{b:02d}" for b in range(8))}


# ---------------------------------------------------------------------- too-large requests


class WindowServer:
    """Answers with the rows of the requested window; refuses windows over ``max_window``."""

    def __init__(self, responses: dict[str, xr.Dataset], max_window=None):
        self.responses = responses
        self.max_window = max_window
        self.windows: list[tuple[pd.Timestamp, pd.Timestamp]] = []

    def get(self, url, dest=None, timeout=None, **kwargs):
        lo, hi = erddap.window_of(url)
        self.windows.append((lo, hi))
        if self.max_window is not None and hi - lo > self.max_window:
            raise erddap.ErddapTooLargeError(f"{url}: HTTP 413: Payload Too Large")
        ds = self.responses[dataset_id_of(url)]
        times = ds["time"].values
        inside = (times >= np.datetime64(lo, "ns")) & (times < np.datetime64(hi, "ns"))
        if not inside.any():
            return None
        ds.isel(row=np.flatnonzero(inside)).to_netcdf(dest)
        return dest


class WholeProfiles(Profiles):
    store_prefix = "bkr/obs/erddap_profiles_whole.icechunk"


def test_a_too_large_answer_raises_without_retrying(no_sleep):
    body = b'Error {\n code=413;\n message="Payload Too Large: Your query produced too much."\n}'
    session = Session([Response(413, body)])
    with pytest.raises(erddap.ErddapTooLargeError, match="413"):
        erddap.erddap_get(SERVER + "/x", session=session)
    assert session.calls == 1


def test_a_window_survives_a_round_trip_through_its_url():
    feb, mar = pd.Timestamp("2024-02-01"), pd.Timestamp("2024-03-01")
    url = tabledap_url(SERVER, "g1", feb, mar, ["time", "depth"])
    assert erddap.window_of(url) == (feb, mar)
    mid = pd.Timestamp("2024-02-15T12:00")
    assert erddap.with_window(url, mid, mar) == tabledap_url(
        SERVER, "g1", mid, mar, ["time", "depth"]
    )


def test_a_month_too_large_to_request_is_split_into_half_open_pieces(
    local_config, monkeypatch, now_settled
):
    # February 2024 halves at 15 Feb 12:00 and quarters at 8 Feb 06:00 and 22 Feb 18:00:
    # profiles on those instants must land in exactly one piece.
    responses = {
        "g1": glider(["2024-02-01T00:00", "2024-02-08T06:00", "2024-02-15T12:00",
                      "2024-02-22T18:00", "2024-02-29T23:59:59"], levels=3),
        "g2": glider(["2024-02-15T11:59:59", "2024-02-15T12:00:01"], levels=2, dataset_id="g2"),
    }  # fmt: skip
    whole = WholeProfiles()
    whole._catalogue = (float("inf"), catalogue(*responses))
    monkeypatch.setattr(erddap, "erddap_get", WindowServer(responses).get)
    assert whole.run_partition(pd.Timestamp("2024-02-01"))

    split = Profiles()
    split._catalogue = (float("inf"), catalogue(*responses))
    server = WindowServer(responses, max_window=pd.Timedelta(8, "D"))
    monkeypatch.setattr(erddap, "erddap_get", server.get)
    assert split.run_partition(pd.Timestamp("2024-02-01"))
    answered = sorted({w for w in server.windows if w[1] - w[0] <= pd.Timedelta(8, "D")})
    assert answered == [
        (pd.Timestamp("2024-02-01T00:00"), pd.Timestamp("2024-02-08T06:00")),
        (pd.Timestamp("2024-02-08T06:00"), pd.Timestamp("2024-02-15T12:00")),
        (pd.Timestamp("2024-02-15T12:00"), pd.Timestamp("2024-02-22T18:00")),
        (pd.Timestamp("2024-02-22T18:00"), pd.Timestamp("2024-03-01T00:00")),
    ]
    assert "2024-02" in multidim.ledger(split.get_icechunk_repo())

    got = open_profiles(
        split.store_prefix, "2024-02-01", "2024-03-01", repo=split.get_icechunk_repo()
    )
    want = open_profiles(
        whole.store_prefix, "2024-02-01", "2024-03-01", repo=whole.get_icechunk_repo()
    )
    assert got.sizes["profile"] == 7
    assert sorted(got["profile_level_count"].values.tolist()) == [2, 2, 3, 3, 3, 3, 3]
    xr.testing.assert_equal(got, want)


def test_a_request_still_too_large_at_the_shortest_window_fails_the_month(
    local_config, monkeypatch, now_settled
):
    provider = Profiles()
    provider._catalogue = (float("inf"), catalogue("g1"))
    server = WindowServer({"g1": glider(["2024-02-01T06:00"])}, pd.Timedelta(10, "min"))
    monkeypatch.setattr(erddap, "erddap_get", server.get)
    with pytest.raises(ErddapRequestError, match="1 of 1"):
        provider.run_partition(pd.Timestamp("2024-02-01"))
    lo, hi = server.windows[-1]
    assert erddap.MIN_SPLIT / 2 <= hi - lo <= erddap.MIN_SPLIT
    assert len(server.windows) < 15
    assert "2024-02" not in multidim.ledger(provider.get_icechunk_repo())

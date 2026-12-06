"""Offline tests for the KNMI 10-minute store: the open-data API is replaced by fakes."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.config import MissingCredential
from planetary_datasets.providers.observations import knmi

STATIONS = {
    "06260": ("0-20000-0-06260", "De Bilt", 52.098, 5.18, 1.9),
    "06240": ("0-20000-0-06240", "Schiphol", 52.318, 4.79, -3.3),
    "78990": ("0-20000-0-78990", "Bonaire Airport", 12.131, -68.28, 2.11),
}


def write_file(folder: pathlib.Path, when, values: dict, stations=None, meta=None) -> pathlib.Path:
    """A 10-minute file laid out like KNMI's: (station, time) doubles, string station ids.

    Args:
        folder: Where to write it.
        when: Its time.
        values: KNMI variable name -> one value per station (NaN for none).
        stations: Station ids, in order; every one in ``meta`` by default.
        meta: Station id -> (wsi, name, lat, lon, height); :data:`STATIONS` by default.
    """
    meta = meta or STATIONS
    stations = list(stations or meta)
    meta = [meta[s] for s in stations]
    ds = xr.Dataset(
        {
            **{
                name: (
                    ("station", "time"),
                    np.asarray(vals, "float64")[:, None],
                    {"units": "1", "long_name": f"KNMI {name}"},
                )
                for name, vals in values.items()
            },
            "wsi": ("station", np.array([m[0] for m in meta], object)),
            "stationname": ("station", np.array([m[1] for m in meta], object)),
            "lat": ("station", np.array([m[2] for m in meta])),
            "lon": ("station", np.array([m[3] for m in meta])),
            "height": ("station", np.array([m[4] for m in meta])),
            "product": ((), "", {"long_name": "ADAGUC Data Products Standard"}),
        },
        coords={
            "station": ("station", np.array(stations, object)),
            "time": ("time", [np.datetime64(pd.Timestamp(when), "ns")]),
        },
    )
    if "ta" in ds:
        ds["ta"].attrs.update(units="°C", standard_name="air_temperature")
    path = folder / knmi.file_name(pd.Timestamp(when))
    ds.to_netcdf(
        path,
        encoding={"time": {"units": "seconds since 1950-01-01", "dtype": "float64"}},
    )
    return path


class FakeClient:
    """Stands in for :class:`knmi.KNMIClient`: lists and serves local files."""

    def __init__(self, folder: pathlib.Path):
        """Serve the files in ``folder``."""
        self.folder = folder
        self.url_requests = 0
        self.remaining, self.limit = 1000, 1000

    def list_files(self, begin, end):
        """The files named from ``begin`` to ``end``."""
        names = sorted(p.name for p in self.folder.glob("*.nc"))
        return [
            {"filename": n, "size": (self.folder / n).stat().st_size}
            for n in names
            if begin <= n <= end
        ]

    def download_url(self, filename):
        """The local path, counting the request."""
        self.url_requests += 1
        return str(self.folder / filename)


@pytest.fixture
def source(tmp_path):
    """A folder standing in for the KNMI dataset."""
    folder = tmp_path / "source"
    folder.mkdir()
    return folder


def test_file_names_and_settling():
    """Names round-trip to times, and a day settles two hours after it ends."""
    when = pd.Timestamp("2026-12-04T23:50")
    name = knmi.file_name(when)
    assert name == "KMDS__OPER_P___10M_OBS_L2_202612042350.nc"
    assert knmi.file_time(name) == when
    with pytest.raises(ValueError):
        knmi.file_time("something.nc")
    day = pd.Timestamp("2026-12-04")
    assert not knmi.settled(day, pd.Timestamp("2026-12-05T01:59"))
    assert knmi.settled(day, pd.Timestamp("2026-12-05T02:00", tz="UTC"))


def test_read_file(source):
    """Station rows with any value are kept; '-' in names becomes '_'; attrs survive."""
    path = write_file(
        source,
        "2026-12-04T12:00",
        {"ta": [9.4, np.nan, 27.5], "ww-10": [10.0, np.nan, np.nan]},
    )
    frame, attrs = knmi.read_file(path)
    assert frame["station_id"].tolist() == ["06260", "78990"]
    assert frame["ta"].tolist() == [9.4, 27.5]
    assert np.isnan(frame["ww_10"].iloc[1])
    assert frame["time"].iloc[0] == pd.Timestamp("2026-12-04T12:00")
    assert frame["station_name"].tolist() == ["De Bilt", "Bonaire Airport"]
    assert attrs["ww_10"]["knmi_name"] == "ww-10"
    assert attrs["ta"]["units"] == "°C"
    assert frame["ta"].dtype == np.float64


def test_partition_round_trip(local_config, source):
    """Two days write rows, stations and days; reruns are no-ops; the reader filters."""
    client = FakeClient(source)
    provider = knmi.KNMI10MinProvider(client=client)
    times = pd.date_range("2026-12-03", periods=3, freq="10min")
    for i, when in enumerate(times):
        write_file(source, when, {"ta": [1.0 + i, 2.0, np.nan], "pp": [1013.25, np.nan, 1010.1]})
    # A file of the next day must not be read into this one.
    write_file(source, "2026-12-04T00:00", {"ta": [5.0, 5.0, 5.0], "pp": [1.0, 1.0, 1.0]})

    assert provider.run_partition(pd.Timestamp("2026-12-03"))
    assert client.url_requests == 3
    assert not provider.run_partition(pd.Timestamp("2026-12-03"))

    # The next day: a station has moved and a variable is new.
    moved = {**STATIONS, "06240": ("0-20000-0-06240", "Schiphol", 52.3, 4.77, -3.3)}
    for path in source.glob("*.nc"):
        path.unlink()
    for when in ("2026-12-04T00:00", "2026-12-04T00:10"):
        write_file(
            source, when, {"ta": [3.0, 4.0, np.nan], "qg": [100.5, np.nan, 900.0]}, meta=moved
        )
    assert provider.run_partition(pd.Timestamp("2026-12-04"))

    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2026-12-03", "2026-12-04"}
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes["station"] == 4  # De Bilt, Schiphol, Bonaire, moved Schiphol
    assert store["day_count"].values.tolist() == [9, 6]
    assert store["day_start"].values.tolist() == [0, 9]
    assert store.attrs["license"].startswith("CC BY 4.0")
    assert store["ta"].dtype == np.float64
    assert store["pp"].dtype == np.float64

    ds = knmi.open_knmi_10min("2026-12-03", "2026-12-05", repo=repo)
    assert ds.sizes["observation"] == 15
    assert np.isnan(ds["qg"].values[:9]).all()
    assert np.isnan(ds["pp"].values[9:]).all()
    assert ds["pp"].values[ds["station_id"].values == "06260"][0] == 1013.25
    assert ds["ta"].attrs["units"] == "°C"
    assert ds["ta"].attrs["knmi_name"] == "ta"
    later = ds.isel(observation=ds["time"].values >= np.datetime64("2026-12-04"))
    assert set(later["latitude"].values.round(3)) == {52.098, 52.3, 12.131}

    one = knmi.open_knmi_10min("2026-12-04T00:10", "2026-12-04T00:20", repo=repo)
    assert one.sizes["observation"] == 3
    europe = knmi.open_knmi_10min("2026-12-03", "2026-12-05", bbox=(3, 50, 8, 54), repo=repo)
    assert set(europe["station_id"].values) == {"06260", "06240"}
    assert europe["time"].values.tolist() == sorted(europe["time"].values.tolist())


def test_unsettled_and_empty_days(local_config, source):
    """A day not yet settled, or one KNMI has no files for, fetches nothing."""
    provider = knmi.KNMI10MinProvider(client=FakeClient(source))
    today = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    assert provider.fetch(today) == []
    assert provider.fetch(pd.Timestamp("2026-01-01")) == []
    assert not provider.run_partition(pd.Timestamp("2026-01-01"))


def test_missing_key(local_config):
    """Without KNMI_API_KEY the provider says which credential is missing."""
    with pytest.raises(MissingCredential, match="KNMI_API_KEY"):
        knmi.KNMI10MinProvider().client


class FakeResponse:
    """A ``requests`` response."""

    def __init__(self, status, body=None, headers=None):
        """A response with ``status``, a JSON ``body`` and ``headers``."""
        self.status_code = status
        self._body = body or {}
        self.headers = headers or {}
        self.text = str(body)

    def json(self):
        """The body."""
        return self._body


class FakeSession:
    """A ``requests`` session answering with canned responses."""

    def __init__(self, responses):
        """Answer with ``responses``, in order."""
        self.responses = list(responses)
        self.calls = []

    def get(self, url, headers=None, params=None, timeout=None):
        """Record the call and answer it."""
        self.calls.append((url, dict(params or {}), dict(headers or {})))
        return self.responses.pop(0)


def limits(remaining, reset=1_000_003_600):
    """Rate-limit headers like KNMI's."""
    return {
        "X-Ratelimit-Limit": "1000",
        "X-Ratelimit-Remaining": str(remaining),
        "X-Ratelimit-Reset": str(reset),
    }


class Clock:
    """A fake clock whose sleeps advance it."""

    def __init__(self, now=1_000_000_000.0):
        """Start at ``now``, Unix seconds."""
        self.now = now
        self.slept = []

    def __call__(self):
        """The current time."""
        return self.now

    def sleep(self, seconds):
        """Note the sleep and advance."""
        self.slept.append(seconds)
        self.now += seconds


def test_client_waits_for_the_allowance():
    """A spent allowance waits for the reset; a 429 waits and retries; the key is a header."""
    clock = Clock()
    reset = clock.now + 600
    session = FakeSession(
        [
            FakeResponse(200, {"temporaryDownloadUrl": "https://s3/a"}, limits(0, reset)),
            FakeResponse(429, {}, {"Retry-After": "30"}),
            FakeResponse(200, {"temporaryDownloadUrl": "https://s3/b"}, limits(999, reset + 3600)),
        ]
    )
    client = knmi.KNMIClient("secret", session=session, sleep=clock.sleep, clock=clock)
    assert client.download_url("a.nc") == "https://s3/a"
    assert client.remaining == 0
    assert client.download_url("b.nc") == "https://s3/b"
    # Waited for the reset (600 s) before asking, then 30 s after the 429.
    assert clock.slept[0] == pytest.approx(601)
    assert clock.slept[1] == pytest.approx(31)
    assert all(call[2] == {"Authorization": "secret"} for call in session.calls)
    assert session.calls[0][0].endswith("/files/a.nc/url")
    assert client.remaining == 999 and client.limit == 1000


def test_client_waits_out_a_spent_quota():
    """A 403 "Quota exceeded" with no headers waits and retries; it gives up eventually."""
    quota = {"error": "Quota exceeded"}
    clock = Clock()
    session = FakeSession(
        [
            FakeResponse(403, quota),
            FakeResponse(403, quota),
            FakeResponse(200, {"temporaryDownloadUrl": "https://s3/a"}, limits(999)),
        ]
    )
    client = knmi.KNMIClient("k", session=session, sleep=clock.sleep, clock=clock)
    assert client.download_url("a.nc") == "https://s3/a"
    assert clock.slept == [pytest.approx(knmi.QUOTA_WAIT + 1)] * 2

    stuck = knmi.KNMIClient(
        "k",
        session=FakeSession([FakeResponse(403, quota)] * 3),
        max_quota_waits=2,
        sleep=clock.sleep,
        clock=clock,
    )
    with pytest.raises(knmi.KNMIError, match="quota"):
        stuck.download_url("a.nc")


def test_client_errors_and_pages():
    """A refused key fails at once; 5xx is retried; listings follow nextPageToken."""
    clock = Clock()
    refused = knmi.KNMIClient(
        "bad", session=FakeSession([FakeResponse(401)]), sleep=clock.sleep, clock=clock
    )
    with pytest.raises(knmi.KNMIError, match="refused"):
        refused.download_url("a.nc")

    session = FakeSession(
        [
            FakeResponse(503),
            FakeResponse(
                200,
                {"files": [{"filename": "a"}], "isTruncated": True, "nextPageToken": "t"},
                limits(10),
            ),
            FakeResponse(200, {"files": [{"filename": "b"}], "isTruncated": False}, limits(9)),
        ]
    )
    client = knmi.KNMIClient("k", session=session, sleep=clock.sleep, clock=clock)
    assert [f["filename"] for f in client.list_files("x", "y")] == ["a", "b"]
    assert session.calls[-1][1]["nextPageToken"] == "t"
    assert session.calls[0][1]["begin"] == "x" and session.calls[0][1]["end"] == "y"

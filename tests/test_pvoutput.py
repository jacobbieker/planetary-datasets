"""Offline tests for the PVOutput provider: the API is replaced by a fake session.

The response bodies mirror the examples in PVOutput's API specification
(https://pvoutput.org/help/api_specification.html): comma-separated fields, ``;`` between
records, ``NaN`` for missing numbers.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.config import MissingCredential, load_config
from planetary_datasets.providers.observations import pvoutput
from planetary_datasets.providers.observations.pvoutput import (
    EMPTY_SOURCE,
    PublicStoreRefused,
    PVOutputClient,
    PVOutputError,
    PVOutputProvider,
    localise,
    open_pvoutput,
    parse_status_history,
    parse_system,
    settled,
)

#: The history example from the specification (newest first, as without ``asc``).
SPEC_HISTORY = (
    "20200228,10:40,359,0.080,731,732,0.164,92,130,NaN,NaN;"
    "20200228,10:35,298,0.067,710,708,0.159,81,130,NaN,NaN;"
    "20200228,10:30,239,0.054,710,708,0.159,70,130,NaN,NaN"
)
SPEC_SYSTEM = (
    "PVOutput Demo,3200,2162,10,320,Enertech,1,5000,Fronius,N,20.0,No,20120228,"
    "-33.868135,151.133423,5,Australia/Sydney;;0"
)
OWN = 35
OTHER = 1234

SYSTEMS = {
    OWN: SPEC_SYSTEM,
    OTHER: (
        "Shed, south roof,4000,SW1A 1AA,16,250,Longi,1,3600,SMA,S,35.0,Low,20150601,"
        "51.501,-0.1416,5,Europe/London;;0"
    ),
}


def history(day: str, times: list[str], temp: bool = False) -> str:
    records = []
    for i, hhmm in enumerate(times):
        t = f"{15.5 + i}" if temp else "NaN"
        records.append(
            f"{day},{hhmm},{100 * (i + 1)},0.031,{500 + i},{480 + i},0.156,NaN,NaN,{t},240.1"
        )
    return ";".join(records)


class Response:
    def __init__(self, status: int, text: str, headers: dict | None = None):
        self.status_code = status
        self.text = text
        self.headers = headers or {}


class FakeSession:
    """Answers getsystem/getstatus from tables, recording each request."""

    def __init__(self, statuses: dict[tuple[int, str], str], remaining: int = 50):
        self.statuses = statuses
        self.remaining = remaining
        self.calls: list[tuple[str, dict, dict]] = []

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append((url, dict(params), dict(headers)))
        sid = int(params.get("sid1", headers["X-Pvoutput-SystemId"]))
        self.remaining -= 1
        limits = {
            "X-Rate-Limit-Remaining": str(self.remaining),
            "X-Rate-Limit-Limit": "60",
            "X-Rate-Limit-Reset": "1700000000",
        }
        if url.endswith("getsystem.jsp"):
            return Response(200, SYSTEMS[sid], limits)
        text = self.statuses.get((sid, params["d"]))
        if text is None:
            return Response(400, "Bad request 400: No status found", limits)
        return Response(200, text, limits)


def client_for(session, sleeps=None, now=1_699_999_000.0) -> PVOutputClient:
    sleeps = [] if sleeps is None else sleeps
    return PVOutputClient("key", str(OWN), session=session, sleep=sleeps.append, clock=lambda: now)


def test_the_specification_history_is_parsed():
    frame = parse_status_history(SPEC_HISTORY)
    assert frame["local_time"].tolist() == [
        pd.Timestamp("2020-02-28T10:40"),
        pd.Timestamp("2020-02-28T10:35"),
        pd.Timestamp("2020-02-28T10:30"),
    ]
    assert frame["energy_generation"].tolist() == [359.0, 298.0, 239.0]
    assert frame["energy_efficiency"].tolist() == [0.080, 0.067, 0.054]
    assert frame["instantaneous_power"].tolist() == [731.0, 710.0, 710.0]
    assert frame["average_power"].tolist() == [732.0, 708.0, 708.0]
    assert frame["energy_consumption"].tolist() == [92.0, 81.0, 70.0]
    assert frame["temperature"].isna().all() and frame["voltage"].isna().all()


def test_a_short_record_is_padded_and_a_bad_time_dropped():
    frame = parse_status_history("20200228,10:40,359;20200228,xx:yy,1,2", extended=True)
    assert len(frame) == 1
    assert frame["energy_generation"].iloc[0] == 359.0
    assert np.isnan(frame["extended_v12"].iloc[0])


def test_the_specification_system_is_parsed():
    system = parse_system(SPEC_SYSTEM, OWN)
    assert system["system_name"] == "PVOutput Demo"
    assert system["system_size"] == 3200.0
    assert system["postcode"] == "2162"
    assert system["inverter_brand"] == "Fronius"
    assert system["orientation"] == "N"
    assert system["tilt"] == 20.0
    assert system["install_date"] == pd.Timestamp("2012-02-28")
    assert (system["latitude"], system["longitude"]) == (-33.868135, 151.133423)
    assert system["status_interval"] == 5.0
    assert system["timezone"] == "Australia/Sydney"


def test_a_name_with_commas_is_put_back_together():
    system = parse_system(SYSTEMS[OTHER], OTHER)
    assert system["system_name"] == "Shed, south roof"
    assert system["postcode"] == "SW1A 1AA"
    assert system["timezone"] == "Europe/London"


def test_a_system_without_time_zone_field_has_an_empty_one():
    system = parse_system(SPEC_SYSTEM.replace(",Australia/Sydney", ""), OWN)
    assert system["timezone"] == ""
    assert system["status_interval"] == 5.0


def test_local_times_become_utc_with_offsets():
    local = pd.Series(pd.to_datetime(["2024-01-15 12:00", "2024-07-15 12:00"]))
    utc, offset = localise(local, "Australia/Sydney")
    assert utc.tolist() == [
        pd.Timestamp("2024-01-15 01:00").value,
        pd.Timestamp("2024-07-15 02:00").value,
    ]
    assert offset.tolist() == [660, 600]
    utc, offset = localise(local, "")
    assert offset.tolist() == [0, 0]
    utc, offset = localise(local, "Not/AZone")
    assert offset.tolist() == [0, 0]


def test_a_day_settles_two_days_on():
    assert settled(pd.Timestamp("2024-01-01"), now=pd.Timestamp("2024-01-03"))
    assert not settled(pd.Timestamp("2024-01-02"), now=pd.Timestamp("2024-01-03T23:00"))


def test_the_client_waits_for_the_reset_when_the_hour_is_spent():
    sleeps: list[float] = []
    session = FakeSession({}, remaining=2)
    client = client_for(session, sleeps)
    client.get("getsystem.jsp", {"tz": 1})
    assert client.remaining == 1 and sleeps == []
    assert session.calls[0][2]["X-Rate-Limit"] == "1"
    assert session.calls[0][2]["X-Pvoutput-Apikey"] == "key"
    client.get("getsystem.jsp", {"tz": 1})
    # Reset at 1_700_000_000, now 1_699_999_000: a thousand seconds, plus one.
    assert sleeps == [1001.0]


def test_the_client_retries_after_an_exceeded_limit():
    sleeps: list[float] = []
    answers = [
        Response(
            403,
            "Forbidden 403: Exceeded number requests per hour",
            {"X-Rate-Limit-Reset": "1700000000"},
        ),
        Response(200, "ok", {"X-Rate-Limit-Remaining": "59"}),
    ]

    class Session:
        def get(self, *a, **k):
            return answers.pop(0)

    client = client_for(Session(), sleeps)
    assert client.get("getstatus.jsp", {}) == "ok"
    assert sleeps == [1001.0]
    assert client.remaining == 59


def test_the_client_retries_server_errors_and_fails_on_refusals():
    sleeps: list[float] = []
    answers = [Response(503, "busy"), Response(200, "ok")]

    class Session:
        def get(self, *a, **k):
            return answers.pop(0)

    assert client_for(Session(), sleeps).get("getstatus.jsp", {}) == "ok"
    assert sleeps == [2.0]

    class Refusing:
        def get(self, *a, **k):
            return Response(401, "Unauthorized 401: Invalid API Key")

    with pytest.raises(PVOutputError, match="Invalid API Key"):
        client_for(Refusing()).get("getstatus.jsp", {})

    class NoDonation:
        def get(self, *a, **k):
            return Response(403, "Forbidden 403: Donation Mode")

    with pytest.raises(PVOutputError, match="Donation"):
        client_for(NoDonation()).get("getstatus.jsp", {})


def test_no_status_is_none():
    assert client_for(FakeSession({})).get("getstatus.jsp", {"d": "20240101"}) is None


def test_credentials_are_required(local_config):
    provider = PVOutputProvider()
    with pytest.raises(MissingCredential, match="PVOUTPUT_API_KEY"):
        provider.fetch(pd.Timestamp("2024-01-01"))


def test_credentials_come_from_the_environment(load_env_config):
    cfg = load_env_config(PVOUTPUT_API_KEY="abc", PVOUTPUT_SYSTEM_ID="35")
    provider = PVOutputProvider(config=cfg)
    assert provider.client.headers["X-Pvoutput-Apikey"] == "abc"
    assert provider.system_ids == [35]


def test_the_public_bucket_is_refused(tmp_path):
    cfg = load_config(env_file=tmp_path / "absent.env")
    assert not cfg.use_local_store
    provider = PVOutputProvider(config=cfg, client=client_for(FakeSession({})))
    with pytest.raises(PublicStoreRefused):
        provider.check_destination()
    PVOutputProvider(config=cfg, allow_public_bucket=True).check_destination()


def test_an_unsettled_day_is_not_fetched(local_config):
    session = FakeSession({})
    provider = PVOutputProvider(client=client_for(session))
    assert provider.fetch(pd.Timestamp.now().normalize()) == []
    assert session.calls == []


@pytest.fixture
def two_systems():
    statuses = {
        (OWN, "20240101"): history("20240101", ["06:00", "06:05", "06:10"], temp=True),
        (OTHER, "20240101"): history("20240101", ["08:00", "08:05"]),
        (OWN, "20240102"): history("20240102", ["06:00", "06:05"]),
    }
    return FakeSession(statuses)


def test_days_are_written_with_systems_and_index(local_config, two_systems):
    provider = PVOutputProvider(system_ids=[OWN, OTHER], client=client_for(two_systems))
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert provider.run_partition(pd.Timestamp("2024-01-02"))
    calls = len(two_systems.calls)
    assert not provider.run_partition(pd.Timestamp("2024-01-02"))
    assert len(two_systems.calls) == calls
    # A settled day nobody reported on is ledgered without rows.
    assert not provider.run_partition(pd.Timestamp("2024-01-03"))

    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2024-01-01", "2024-01-02", "2024-01-03"}
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes == {"observation": 7, "system": 2, "day": 2}
    assert store["system_id"].values.tolist() == [OWN, OTHER]
    assert store["system_name"].values.tolist() == ["PVOutput Demo", "Shed, south roof"]
    assert store["day_start"].values.tolist() == [0, 5]
    assert store["day_count"].values.tolist() == [5, 2]
    assert store.attrs["terms_flags"] == "non-commercial, registration-required, no-redistribution"
    # Sydney is UTC+11 in January; London UTC+0.
    assert store["time"].values[0] == np.datetime64("2023-12-31T19:00")
    assert store["utc_offset_minutes"].values.tolist()[:5] == [660, 660, 660, 0, 0]
    assert store["time"].values[3] == np.datetime64("2024-01-01T08:00")
    assert store["temperature"].values[:3].tolist() == [15.5, 16.5, 17.5]
    assert np.isnan(store["temperature"].values[3])

    # The own system is asked for without sid1, the other with it; getsystem once each.
    params = [c[1] for c in two_systems.calls]
    assert sum(1 for c in two_systems.calls if c[0].endswith("getsystem.jsp")) == 2
    status = [p for c, p in zip(two_systems.calls, params) if c[0].endswith("getstatus.jsp")]
    assert {"d": "20240101", "h": 1, "asc": 1, "limit": 288} == status[0]
    assert status[1]["sid1"] == OTHER


def test_open_reads_a_window_with_system_attributes(local_config, two_systems):
    provider = PVOutputProvider(system_ids=[OWN, OTHER], client=client_for(two_systems))
    provider.run_partition(pd.Timestamp("2024-01-01"))
    provider.run_partition(pd.Timestamp("2024-01-02"))
    repo = provider.get_icechunk_repo()

    out = open_pvoutput("2024-01-01", "2024-01-02", repo=repo)
    assert out["system_id"].values.tolist() == [OTHER, OTHER, OWN, OWN]
    assert out["time"].values[0] == np.datetime64("2024-01-01T08:00")
    assert out["system_name"].values[0] == "Shed, south roof"

    london = open_pvoutput("2023-12-31", "2024-01-03", bbox=(-1, 50, 1, 52), repo=repo)
    assert set(london["system_id"].values.tolist()) == {OTHER}
    own = open_pvoutput("2023-12-31", "2024-01-03", system_ids=[OWN], repo=repo)
    assert own.sizes["observation"] == 5


def test_a_system_is_not_asked_for_days_before_its_install(local_config):
    session = FakeSession({})
    provider = PVOutputProvider(system_ids=[OWN], client=client_for(session))
    assert provider.fetch(pd.Timestamp("2011-01-01")) == [EMPTY_SOURCE]
    assert [c[0].rsplit("/", 1)[1] for c in session.calls] == ["getsystem.jsp"]


def test_the_asset_is_manual():
    from dags.assets import pvoutput as asset_module
    from dags.factory import SCHEDULE_TAG

    asset = asset_module.pvoutput
    assert asset.tags_by_key[asset.key][SCHEDULE_TAG] == "manual"
    assert pvoutput.STORE_PREFIX == "bkr/obs/pvoutput.icechunk"

"""ENTSO-E provider, offline: synthetic documents in the published schema, local store."""

import io
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.config import MissingCredential
from planetary_datasets.providers import entsoe as m

DE = m.ZONES["DE_LU"][0]
FR = m.ZONES["FR"][0]
NS = "urn:iec62325.351:tc57wg16:451-6:generationloaddocument:3:0"


def _ts(zone_tag, zone, periods, curve="A01", psr=None, extra=""):
    body = f"<mRID>1</mRID><businessType>A04</businessType><curveType>{curve}</curveType>"
    if psr:
        body += f"<MktPSRType><psrType>{psr}</psrType></MktPSRType>"
    body += f'<{zone_tag}><mRID codingScheme="A01">{zone}</mRID></{zone_tag}>'.replace(
        f"<{zone_tag}>", f'<{zone_tag}.mRID codingScheme="A01">'
    ).replace(f'<mRID codingScheme="A01">{zone}</mRID></{zone_tag}>', f"{zone}</{zone_tag}.mRID>")
    body += extra
    for start, end, res, points in periods:
        pts = "".join(
            f"<Point><position>{p}</position><quantity>{v}</quantity></Point>" for p, v in points
        )
        body += (
            f"<Period><timeInterval><start>{start}</start><end>{end}</end></timeInterval>"
            f"<resolution>{res}</resolution>{pts}</Period>"
        )
    return f"<TimeSeries>{body}</TimeSeries>"


def _doc(*series, root="GL_MarketDocument"):
    return f'<?xml version="1.0"?><{root} xmlns="{NS}">{"".join(series)}</{root}>'.encode()


def _ack(code, text):
    return (
        '<Acknowledgement_MarketDocument xmlns="urn:iec62325.351:tc57wg16:451-1:'
        'acknowledgementdocument:7:0">'
        f"<Reason><code>{code}</code><text>{text}</text></Reason></Acknowledgement_MarketDocument>"
    ).encode()


def _day(start="2023-06-01T00:00Z", end="2023-06-02T00:00Z"):
    return start, end


def _full_day(zone, value, res="PT60M", tag="outBiddingZone_Domain", day="2023-06-01", **kw):
    n = {"PT15M": 96, "PT30M": 48, "PT60M": 24}[res]
    nxt = (pd.Timestamp(day) + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    return _ts(
        tag,
        zone,
        [(f"{day}T00:00Z", f"{nxt}T00:00Z", res, [(i + 1, value + i) for i in range(n)])],
        **kw,
    )


# --- parsing -----------------------------------------------------------------------------


def test_resolutions_mix_on_the_15_minute_grid():
    body = _doc(
        _full_day(DE, 100, "PT60M"),
        _full_day(FR, 200, "PT30M"),
        _full_day(m.ZONES["BE"][0], 300, "PT15M"),
    )
    rows = m.to_slots(
        m.parse_document(body), pd.Timestamp("2023-06-01"), pd.Timestamp("2023-06-02")
    )
    for eic, n in [(DE, 100), (FR, 200), (m.ZONES["BE"][0], 300)]:
        r = rows[rows["out_domain"] == eic].set_index("time")["value"]
        assert len(r) == 96 and r.index.is_unique
    de = rows[rows["out_domain"] == DE].set_index("time")["value"]
    assert de.iloc[:4].tolist() == [100] * 4 and de.iloc[4] == 101  # hour repeats over 4 slots
    fr = rows[rows["out_domain"] == FR].set_index("time")["value"]
    assert fr.iloc[:2].tolist() == [200, 200] and fr.iloc[2] == 201


def test_a03_fills_forward_and_a01_leaves_gaps():
    pts = [(1, 10), (3, 30), (6, 60)]
    per = [("2023-06-01T00:00Z", "2023-06-01T08:00Z", "PT60M", pts)]
    a03 = m.parse_document(_doc(_ts("outBiddingZone_Domain", DE, per, curve="A03")))
    assert a03["value"].tolist() == [10, 10, 30, 30, 30, 60, 60, 60]
    a01 = m.parse_document(_doc(_ts("outBiddingZone_Domain", DE, per, curve="A01")))
    assert a01["value"].isna().sum() == 5 and a01["value"].dropna().tolist() == [10, 30, 60]


def test_several_timeseries_and_periods_in_one_document():
    two = _ts(
        "outBiddingZone_Domain",
        DE,
        [
            ("2023-06-01T00:00Z", "2023-06-01T02:00Z", "PT60M", [(1, 1), (2, 2)]),
            ("2023-06-01T02:00Z", "2023-06-01T04:00Z", "PT60M", [(1, 3), (2, 4)]),
        ],
    )
    other = _ts(
        "outBiddingZone_Domain", FR, [("2023-06-01T00:00Z", "2023-06-01T01:00Z", "PT60M", [(1, 9)])]
    )
    rows = m.parse_document(_doc(two, other))
    assert rows[rows["out_domain"] == DE]["value"].tolist() == [1, 2, 3, 4]
    assert rows[rows["out_domain"] == FR]["value"].tolist() == [9]
    assert set(rows["series"]) == {0, 1}


def test_finer_resolution_wins_on_overlap():
    hourly = _ts(
        "in_Domain",
        DE,
        [("2023-06-01T00:00Z", "2023-06-01T01:00Z", "PT60M", [(1, 50)])],
        extra=f"<out_Domain.mRID>{DE}</out_Domain.mRID>",
    )
    quarter = _ts(
        "in_Domain",
        DE,
        [("2023-06-01T00:00Z", "2023-06-01T01:00Z", "PT15M", [(1, 1), (2, 2), (3, 3), (4, 4)])],
        extra=f"<out_Domain.mRID>{DE}</out_Domain.mRID>",
    )
    rows = m.to_slots(
        m.parse_document(_doc(hourly, quarter)),
        pd.Timestamp("2023-06-01"),
        pd.Timestamp("2023-06-02"),
    )
    assert rows["value"].tolist() == [1, 2, 3, 4]


@pytest.mark.parametrize(
    "day,hours,start,end",
    [
        ("2023-03-26", 23, "2023-03-25T23:00Z", "2023-03-26T22:00Z"),  # CET -> CEST
        ("2023-10-29", 25, "2023-10-28T22:00Z", "2023-10-29T23:00Z"),  # CEST -> CET
    ],
)
def test_dst_local_days_land_on_unique_utc_slots(day, hours, start, end):
    body = _doc(
        _ts(
            "outBiddingZone_Domain", DE, [(start, end, "PT60M", [(i + 1, i) for i in range(hours)])]
        )
    )
    rows = m.parse_document(body)
    assert len(rows) == hours and rows["time"].is_unique
    assert rows["time"].iloc[0] == pd.Timestamp(start[:-1]) and rows["time"].iloc[
        -1
    ] == pd.Timestamp(end[:-1]) - pd.Timedelta(hours=1)
    slots = m.to_slots(rows, pd.Timestamp(start[:-1]), pd.Timestamp(end[:-1]))
    assert len(slots) == hours * 4 and slots["time"].is_unique


def test_acknowledgements():
    with pytest.raises(m.NoData):
        m.parse_document(_ack("999", "No matching data found for Data item ..."))
    with pytest.raises(m.EntsoeError, match="acknowledgement 400"):
        m.parse_document(_ack("400", "Bad parameter"))
    with pytest.raises(m.EntsoeError):
        m.parse_document(b"<html>")
    with pytest.raises(m.NoData):
        m.parse_body(_ack("999", "No matching data found"))


def test_zip_response():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("a.xml", _doc(_full_day(DE, 1)))
        zf.writestr("b.xml", _ack("999", "No matching data found"))
        zf.writestr("c.xml", _doc(_full_day(FR, 1)))
    rows = m.parse_body(buf.getvalue())
    assert set(rows["out_domain"]) == {DE, FR}


def test_resolution_codes():
    assert [m.resolution_minutes(c) for c in ("PT15M", "PT30M", "PT60M", "P1D", "P1Y")] == [
        15,
        30,
        60,
        1440,
        525600,
    ]
    with pytest.raises(m.EntsoeError):
        m.resolution_minutes("PT7M")


def test_window_splitting_to_the_year_limit():
    wins = m.split_windows(pd.Timestamp("2020-01-01"), pd.Timestamp("2022-06-01"))
    assert all(hi - lo <= m.MAX_WINDOW for lo, hi in wins)
    assert wins[0][0] == pd.Timestamp("2020-01-01") and wins[-1][1] == pd.Timestamp("2022-06-01")
    assert all(a[1] == b[0] for a, b in zip(wins, wins[1:]))
    assert len(wins) == 3
    assert m.split_windows(pd.Timestamp("2023-01-01"), pd.Timestamp("2023-01-01")) == []


# --- zones and credentials ----------------------------------------------------------------


def test_zone_table():
    eics = [e for e, _ in m.ZONES.values()]
    assert len(set(eics)) == len(eics) and all(len(e) == 16 for e in eics)
    assert m.EIC_TO_ZONE["10Y1001A1001A82H"] == "DE_LU" and m.ZONES["GB"][0] == "10YGB----------A"
    assert "MD" not in m.ZONES and "TR" not in m.ZONES
    assert all(a != b for a, b in m.BORDERS) and ("FR", "GB") not in m.BORDERS
    assert ("DE_LU", "FR") in m.BORDERS and ("FR", "DE_LU") in m.BORDERS


def test_refuses_without_key(tmp_path, monkeypatch):
    monkeypatch.delenv("ENTSOE_API_KEY", raising=False)
    with pytest.raises(MissingCredential, match="ENTSOE_API_KEY"):
        m.read_api_key(tmp_path / "absent")
    monkeypatch.setattr(m, "KEY_FILE", tmp_path / "absent")
    with pytest.raises(MissingCredential):
        m.EntsoeClient()


def test_key_file_must_be_private_and_is_never_in_errors(tmp_path, monkeypatch):
    monkeypatch.delenv("ENTSOE_API_KEY", raising=False)
    f = tmp_path / "key"
    f.write_text("SECRET-TOKEN\n")
    f.chmod(0o644)
    with pytest.raises(m.EntsoeError, match="mode 600") as e:
        m.read_api_key(f)
    assert "SECRET" not in str(e.value)
    f.chmod(0o600)
    assert m.read_api_key(f) == "SECRET-TOKEN"
    monkeypatch.setenv("ENTSOE_API_KEY", "FROM-ENV")
    assert m.read_api_key(f) == "FROM-ENV"
    assert "FROM-ENV" not in repr(m.EntsoeClient(key="FROM-ENV"))


class _Resp:
    def __init__(self, status=200, content=b"", headers=None):
        self.status_code, self.content, self.headers = status, content, headers or {}


class _Session:
    def __init__(self, *resps):
        self.resps, self.calls = list(resps), []

    def get(self, url, params=None, **kw):
        self.calls.append(dict(params))
        r = self.resps.pop(0) if len(self.resps) > 1 else self.resps[0]
        return r(params) if callable(r) else r


def test_client_backs_off_on_429_and_hides_the_key():
    sleeps = []
    s = _Session(
        _Resp(429, headers={"Retry-After": "7"}), _Resp(503), _Resp(200, _doc(_full_day(DE, 1)))
    )
    c = m.EntsoeClient(key="SECRET", session=s, sleep=sleeps.append)
    assert c.get({"documentType": "A65"})
    assert 7.0 in sleeps and len(s.calls) == 3
    s = _Session(_Resp(429))
    c = m.EntsoeClient(key="SECRET", session=s, sleep=lambda d: None)
    with pytest.raises(m.EntsoeError) as e:
        c.get({})
    assert "SECRET" not in str(e.value)
    with pytest.raises(m.EntsoeError, match="refused") as e:
        m.EntsoeClient(key="SECRET", session=_Session(_Resp(401, b"")), sleep=lambda d: None).get(
            {}
        )
    assert "SECRET" not in str(e.value)


def test_client_no_matching_data_is_empty():
    c = m.EntsoeClient(
        key="K",
        session=_Session(_Resp(200, _ack("999", "No matching data found"))),
        sleep=lambda d: None,
    )
    assert c.fetch_rows({}).empty


# --- licence gate -------------------------------------------------------------------------


def test_research_datasets_need_opt_in(monkeypatch):
    monkeypatch.delenv("ENTSOE_ALLOW_RESEARCH", raising=False)
    assert {k for k, v in m.DATASETS.items() if v.open_reuse} == {"load_forecast_da", "flows"}
    m.EntsoeProvider("flows")
    with pytest.raises(m.ResearchOptInRequired):
        m.EntsoeProvider("load_actual")
    m.EntsoeProvider("load_actual", allow_research=True)
    monkeypatch.setenv("ENTSOE_ALLOW_RESEARCH", "1")
    m.EntsoeProvider("prices_da")


def test_provider_construction_needs_no_key(monkeypatch, tmp_path):
    monkeypatch.delenv("ENTSOE_API_KEY", raising=False)
    monkeypatch.setattr(m, "KEY_FILE", tmp_path / "none")
    p = m.EntsoeProvider("flows")
    with pytest.raises(MissingCredential):
        p.client


# --- end to end ----------------------------------------------------------------------------

DAY = pd.Timestamp("2023-06-01")


class _Client:
    """Answers by request, from a table of (documentType, zone EIC) -> body."""

    def __init__(self, table, default=None):
        self.table, self.calls = table, []
        self.default = default or _ack("999", "No matching data found")

    def fetch_rows(self, params):
        self.calls.append(params)
        zone = params.get("outBiddingZone_Domain") or params.get("in_Domain")
        body = self.table.get(
            (params["documentType"], zone, params.get("out_Domain")), self.default
        )
        try:
            return m.parse_body(body)
        except m.NoData:
            return pd.DataFrame()


def _open(p):
    return xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group=p.group, consolidated=False
    )


def _provider(name, client, local_config, **kw):
    return m.EntsoeProvider(name, config=local_config, client=client, allow_research=True, **kw)


def test_load_day_is_written_once_and_idempotent(local_config):
    client = _Client(
        {
            ("A65", DE, None): _doc(_full_day(DE, 1000)),
            ("A65", FR, None): _doc(_full_day(FR, 2000, "PT30M")),
        }
    )
    p = _provider("load_actual", client, local_config, zones=["DE_LU", "FR", "ES"])
    p.clock = lambda: pd.Timestamp("2023-06-05")
    assert p.run_partition(DAY) is True
    n = len(client.calls)
    assert p.run_partition(DAY) is False and len(client.calls) == n  # skipped before any request
    ds = _open(p)
    assert ds.sizes["time"] == 96 and list(ds["zone"].values) == m.ZONE_CODES
    assert float(ds["load"].sel(zone="DE_LU").isel(time=4)) == 1001.0
    assert float(ds["load"].sel(zone="FR").isel(time=2)) == 2001.0
    assert bool(ds["load"].sel(zone="ES").isnull().all())
    assert ds["load"].attrs["units"] == "MW" and ds.attrs["license_status"] == "research-only"
    assert "window_end" not in ds.attrs and ds.attrs["attribution"].startswith("ENTSO-E")


def test_out_of_order_append(local_config):
    d1, d2 = pd.Timestamp("2023-06-02"), pd.Timestamp("2023-06-01")
    docs = {
        d: _doc(_full_day(DE, 10 * i, day=d.strftime("%Y-%m-%d"))) for i, d in ((1, d2), (2, d1))
    }

    class C(_Client):
        def fetch_rows(self, params):
            day = pd.Timestamp(params["periodStart"][:8])
            self.calls.append(params)
            return m.to_slots(m.parse_body(docs[day]), day, day + pd.Timedelta(days=1))

    p = _provider("load_forecast_da", C({}), local_config, zones=["DE_LU"])
    p.clock = lambda: pd.Timestamp("2023-06-05")
    assert p.run_partition(d1) and p.run_partition(d2)  # later day first
    ds = _open(p).sortby("time")
    assert ds.sizes["time"] == 192
    assert float(ds["load_forecast"].sel(zone="DE_LU").isel(time=0)) == 10.0
    assert float(ds["load_forecast"].sel(zone="DE_LU").isel(time=96)) == 20.0
    assert p.missing_timesteps(pd.DatetimeIndex([d1, d2, pd.Timestamp("2023-06-03")])) == [
        pd.Timestamp("2023-06-03")
    ]


def test_incomplete_window_is_not_written(local_config):
    pts = [(i + 1, 5) for i in range(12)]  # only the first 12 hours
    body = _doc(
        _ts(
            "outBiddingZone_Domain", DE, [("2023-06-01T00:00Z", "2023-06-02T00:00Z", "PT60M", pts)]
        ),
        _full_day(FR, 7),
    )
    p = _provider(
        "load_forecast_da",
        _Client({("A65", DE, None): body, ("A65", FR, None): body}),
        local_config,
        zones=["DE_LU", "FR"],
    )
    p.clock = lambda: pd.Timestamp("2023-06-03")
    assert p.run_partition(DAY) is False
    assert p.missing_timesteps(pd.DatetimeIndex([DAY])) == [DAY]  # still to do, so Dagster retries
    ds = xr.Dataset(
        {"load": (("time", "zone"), np.array([[1.0, 1.0], [1.0, np.nan]]))},
        coords={"time": [0, 1], "zone": ["a", "b"]},
    )
    ds.attrs["window_end"] = "2023-06-02"
    p.spec = m.Spec(**{**p.spec.__dict__, "variables": ("load",)})
    assert not p.is_complete(ds, now=pd.Timestamp("2023-06-05"))
    assert p.is_complete(ds, now=pd.Timestamp("2023-06-10"))  # a week on, accept the hole
    assert not p.is_complete(ds, now=pd.Timestamp("2023-06-01"))  # window not over yet


def test_actual_data_waits_for_its_lag(local_config):
    p = _provider("load_actual", _Client({}), local_config)
    p.clock = lambda: pd.Timestamp("2023-06-02T12:00")
    ds = xr.Dataset(
        {"load": (("time", "zone"), np.ones((2, 1)))}, coords={"time": [0, 1], "zone": ["a"]}
    )
    ds.attrs["window_end"] = "2023-06-02"
    assert not p.is_complete(ds)  # window ended 12h ago, lag is 24h
    p.clock = lambda: pd.Timestamp("2023-06-03T01:00")
    assert p.is_complete(ds)

    due = p.partitions("2023-06-01", "2023-06-03T12:00")
    assert list(p.partitions("2023-06-01", "2023-06-03")) == list(
        pd.date_range("2023-06-01", periods=2)
    )
    assert list(due) == list(pd.date_range("2023-06-01", periods=2))  # lag is the clock's job


def test_generation_psr_and_consumption(local_config):
    wind = _full_day(DE, 5, tag="inBiddingZone_Domain", psr="B19")
    gas = _full_day(DE, 50, tag="inBiddingZone_Domain", psr="B04")
    pump = _full_day(DE, 3, tag="outBiddingZone_Domain", psr="B10")
    p = _provider(
        "generation_actual",
        _Client({("A75", DE, None): _doc(wind, gas, pump)}),
        local_config,
        zones=["DE_LU"],
    )
    assert p.run_partition(DAY)
    ds = _open(p)
    assert list(ds["psr_type"].values) == m.GEN_PSR
    assert float(ds["generation"].sel(zone="DE_LU", psr_type="B19").isel(time=0)) == 5
    assert float(ds["generation"].sel(zone="DE_LU", psr_type="B04").isel(time=4)) == 51
    assert float(ds["consumption"].sel(zone="DE_LU", psr_type="B10").isel(time=0)) == 3
    assert bool(ds["generation"].sel(zone="DE_LU", psr_type="B10").isnull().all())


def test_flows_prices_and_capacity(local_config):
    flow = _ts(
        "in_Domain",
        FR,
        [
            (
                "2023-06-01T00:00Z",
                "2023-06-02T00:00Z",
                "PT60M",
                [(i + 1, 100 + i) for i in range(24)],
            )
        ],
        extra=f"<out_Domain.mRID>{DE}</out_Domain.mRID>",
    )
    p = _provider(
        "flows", _Client({("A11", FR, DE): _doc(flow)}), local_config, zones=["DE_LU", "FR"]
    )
    assert p.run_partition(DAY)
    ds = _open(p)
    assert float(ds["flow"].sel(zone="DE_LU", to_zone="FR").isel(time=4)) == 101
    assert bool(ds["flow"].sel(zone="FR", to_zone="DE_LU").isnull().all())
    assert ds.attrs["license_status"] == "CC-BY-4.0"

    price = _ts(
        "in_Domain",
        DE,
        [("2023-06-01T00:00Z", "2023-06-02T00:00Z", "PT60M", [(i + 1, 80 + i) for i in range(24)])],
        extra=f"<out_Domain.mRID>{DE}</out_Domain.mRID><currency_Unit.name>EUR</currency_Unit.name>",
    )
    p = _provider(
        "prices_da",
        _Client({("A44", DE, DE): _doc(price, root="Publication_MarketDocument")}),
        local_config,
    )
    assert "DE_50HZ" not in p.zones and "DE_LU" in p.zones  # bidding zones only
    p.zones = ["DE_LU"]
    assert p.run_partition(DAY)
    ds = _open(p)
    assert float(ds["price"].sel(zone="DE_LU").isel(time=8)) == 82
    assert str(ds["currency"].sel(zone="DE_LU").isel(time=8).values) == "EUR"

    cap = _ts(
        "inBiddingZone_Domain",
        DE,
        [("2022-12-31T23:00Z", "2023-12-31T23:00Z", "P1Y", [(1, 1234)])],
        psr="B16",
    )
    p = _provider(
        "installed_capacity", _Client({("A68", DE, None): _doc(cap)}), local_config, zones=["DE_LU"]
    )
    assert p.run_partition(pd.Timestamp("2023-01-01"))
    ds = _open(p)
    assert pd.Timestamp(ds["time"].values[0]) == pd.Timestamp("2023-01-01")
    assert float(ds["installed_capacity"].sel(zone="DE_LU", psr_type="B16").isel(time=0)) == 1234


def test_chunked_backfill_fetches_once_per_chunk(local_config):
    class C(_Client):
        def fetch_rows(self, params):
            self.calls.append(params)
            lo, hi = pd.Timestamp(params["periodStart"][:8]), pd.Timestamp(params["periodEnd"][:8])
            vals = [(i + 1, i) for i in range(int((hi - lo) / pd.Timedelta(hours=1)))]
            doc = _doc(
                _ts(
                    "outBiddingZone_Domain",
                    DE,
                    [(f"{lo:%Y-%m-%dT%H:%M}Z", f"{hi:%Y-%m-%dT%H:%M}Z", "PT60M", vals)],
                )
            )
            return m.to_slots(m.parse_body(doc), lo, hi)

    c = C({})
    p = _provider("load_forecast_da", c, local_config, zones=["DE_LU"], chunk_days=7)
    origin = pd.Timestamp("2015-01-01")
    start = origin + pd.Timedelta(days=700)  # inside a chunk
    c_lo = origin + ((start - origin) // pd.Timedelta(days=7)) * pd.Timedelta(days=7)
    days = pd.date_range(c_lo, periods=7)
    assert sum(p.run_partition(d) for d in days) == 7
    assert len(c.calls) == 1
    assert _open(p).sizes["time"] == 7 * 96


def test_unknown_dataset_and_zone():
    with pytest.raises(ValueError):
        m.EntsoeProvider("nope")
    with pytest.raises(ValueError):
        m.EntsoeProvider("flows", zones=["XX"])


def test_request_parameters_carry_no_token():
    p = m.EntsoeProvider("flows", zones=["DE_LU", "FR"])
    reqs = p._requests(pd.Timestamp("2023-06-01"), pd.Timestamp("2023-06-02"))
    assert len(reqs) == 2 and all("securityToken" not in r for r in reqs)
    assert reqs[0]["periodStart"] == "202306010000" and reqs[0]["documentType"] == "A11"


def test_backfill_script_refuses_without_key_and_is_resumable(tmp_path, monkeypatch, local_config):
    import importlib.util
    import pathlib

    spec = importlib.util.spec_from_file_location(
        "entsoe_backfill", pathlib.Path(__file__).parent.parent / "scripts" / "entsoe_backfill.py"
    )
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    monkeypatch.delenv("ENTSOE_API_KEY", raising=False)
    monkeypatch.setattr(m, "KEY_FILE", tmp_path / "absent")
    monkeypatch.setattr(script, "read_api_key", m.read_api_key)
    with pytest.raises(MissingCredential):
        script.main(["--start", "2023-06-01", "--end", "2023-06-03", "--datasets", "flows"])

    f = tmp_path / "key"
    f.write_text("K")
    f.chmod(0o600)
    monkeypatch.setattr(m, "KEY_FILE", f)
    seen = []

    def fake(self, params):
        seen.append(params)
        return pd.DataFrame()

    monkeypatch.setattr(m.EntsoeClient, "fetch_rows", fake)
    assert (
        script.main(
            [
                "--start",
                "2023-06-01",
                "--end",
                "2023-06-03",
                "--datasets",
                "flows",
                "--zones",
                "DE_LU,FR",
                "--partial-ok",
            ]
        )
        == 0
    )
    assert seen and all(r["documentType"] == "A11" for r in seen)
    with pytest.raises(SystemExit):
        script.main(["--start", "2023-06-01", "--end", "2023-06-03", "--datasets", "nope"])


def test_refused_request_is_skipped_but_all_refused_fails(local_config):
    class C(_Client):
        def fetch_rows(self, params):
            if params["in_Domain"] == FR:
                raise m.EntsoeAck("ack 999: not a border", "999")
            return pd.DataFrame()

    p = _provider("flows", C({}), local_config, zones=["DE_LU", "FR"])
    p._fetch_chunk(DAY, DAY + pd.Timedelta(days=1))  # FR-bound request refused, DE_LU-bound is not

    class All(_Client):
        def fetch_rows(self, params):
            raise m.EntsoeAck("ack 999", "999")

    with pytest.raises(m.EntsoeError, match="refused"):
        _provider("flows", All({}), local_config, zones=["DE_LU", "FR"])._fetch_chunk(
            DAY, DAY + pd.Timedelta(days=1)
        )


def test_non_eur_prices_are_kept_with_their_currency(local_config):
    pl = m.ZONES["PL"][0]
    mk = lambda z, cur: _ts(
        "in_Domain",
        z,
        [("2023-06-01T00:00Z", "2023-06-02T00:00Z", "PT60M", [(i + 1, 5) for i in range(24)])],
        extra=f"<out_Domain.mRID>{z}</out_Domain.mRID><currency_Unit.name>{cur}</currency_Unit.name>",
    )
    p = _provider(
        "prices_da",
        _Client({("A44", DE, DE): _doc(mk(DE, "EUR")), ("A44", pl, pl): _doc(mk(pl, "PLN"))}),
        local_config,
    )
    p.zones = ["DE_LU", "PL"]
    assert p.run_partition(DAY)
    ds = _open(p)
    assert not bool(ds["price"].sel(zone="PL").isnull().all())
    assert str(ds["currency"].sel(zone="PL").isel(time=0).values) == "PLN"
    assert str(ds["currency"].sel(zone="DE_LU").isel(time=0).values) == "EUR"


def test_ukraine_is_left_out_of_the_open_datasets(local_config):
    ua = m.ZONES["UA"][0]
    flow = _ts(
        "in_Domain",
        ua,
        [("2023-06-01T00:00Z", "2023-06-02T00:00Z", "PT60M", [(i + 1, 7) for i in range(24)])],
        extra=f"<out_Domain.mRID>{m.ZONES["PL"][0]}</out_Domain.mRID>",
    )
    p = _provider(
        "flows", _Client({("A11", ua, m.ZONES["PL"][0]): _doc(flow)}), local_config, zones=["PL", "UA"]
    )
    assert not p.run_partition(DAY)  # every row involves Ukraine: nothing to store


def test_backfill_zones_need_partial_ok():
    import importlib.util
    import pathlib

    spec = importlib.util.spec_from_file_location(
        "eb", pathlib.Path(__file__).parent.parent / "scripts" / "entsoe_backfill.py"
    )
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    with pytest.raises(SystemExit):
        script.main(["--start", "2023-06-01", "--end", "2023-06-03", "--zones", "FR"])


def test_capacity_year_label_and_storage_type(local_config):
    # Live shape: two yearly periods, the second starting two evenings before its year.
    cap = _ts(
        "inBiddingZone_Domain",
        DE,
        [
            ("2023-12-31T23:00Z", "2024-12-30T23:00Z", "P1Y", [(1, 100)]),
            ("2024-12-30T23:00Z", "2025-12-30T23:00Z", "P1Y", [(1, 200)]),
        ],
        psr="B25",
    )
    p = _provider(
        "installed_capacity", _Client({("A68", DE, None): _doc(cap)}), local_config, zones=["DE_LU"]
    )
    p.clock = lambda: pd.Timestamp("2026-06-01")
    assert "B25" in m.GEN_PSR
    assert p.run_partition(pd.Timestamp("2025-01-01"))
    ds = _open(p)
    assert pd.Timestamp(ds["time"].values[0]) == pd.Timestamp("2025-01-01")
    assert float(ds["installed_capacity"].sel(zone="DE_LU", psr_type="B25").isel(time=0)) == 200


def test_parallel_fetch_matches_serial_and_builds_one_client(local_config, monkeypatch):
    class C(_Client):
        def fetch_rows(self, params):
            z = params["outBiddingZone_Domain"]
            return pd.DataFrame(
                {
                    "time": [DAY],
                    "minutes": [15],
                    "value": [float(ord(z[4]))],
                    "in_domain": [None],
                    "out_domain": [z],
                    "psr": [None],
                    "consumption": [False],
                    "currency": [None],
                    "series": [0],
                }
            )

    zs = ["DE_LU", "FR", "BE", "NL"]
    one = _provider("load_forecast_da", C({}), local_config, zones=zs, workers=1)._fetch_chunk(
        DAY, DAY + pd.Timedelta(days=1)
    )
    four = _provider("load_forecast_da", C({}), local_config, zones=zs, workers=4)._fetch_chunk(
        DAY, DAY + pd.Timedelta(days=1)
    )
    assert one["out_domain"].tolist() == four["out_domain"].tolist() and len(one) == 4

    built = []
    monkeypatch.setattr(m, "EntsoeClient", lambda: built.append(1) or C({}))
    p = m.EntsoeProvider("load_forecast_da", config=local_config, zones=zs, workers=4)
    p._fetch_chunk(DAY, DAY + pd.Timedelta(days=1))
    assert len(built) == 1

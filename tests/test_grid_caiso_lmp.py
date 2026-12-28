"""CAISO LMP parsing, clock-change days and partitions, offline on synthetic reports."""

from __future__ import annotations

import io
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.grid import caiso_lmp
from planetary_datasets.providers.grid.caiso_lmp import (
    HUBS,
    NODES,
    CaisoLmpDamProvider,
    CaisoLmpRtmProvider,
    CaisoLmpRtpdProvider,
    oasis,
    parse_lmp,
)

TYPES = {"LMP": 10.0, "MCE": 8.0, "MCC": 1.0, "MCL": 1.0, "MGHG": 0.5}


def report(starts, nodes=HUBS[:2], types=TYPES, col="MW", step_min=60):
    """A synthetic OASIS csv (columns in the DAM order, or the RTPD order when col == PRC)."""
    rows = [f"INTERVALSTARTTIME_GMT,INTERVALENDTIME_GMT,NODE,LMP_TYPE,{col}"]
    for i, t in enumerate(starts):
        end = t + pd.Timedelta(step_min, "min")
        for n, node in enumerate(nodes):
            for k, v in types.items():
                rows.append(
                    f"{t:%Y-%m-%dT%H:%M:%S}-00:00,{end:%Y-%m-%dT%H:%M:%S}-00:00,{node},{k},"
                    f"{v + 100 * n + i}"
                )
    return "\n".join(rows) + "\n"


def hours(start, n, freq="h"):
    return list(pd.date_range(start, periods=n, freq=freq))


def test_parse_dam_components_and_node_axis():
    day = pd.Timestamp("2024-06-01")
    ds = parse_lmp(
        report(hours(day, 24)), day, day + pd.Timedelta(1, "D"), pd.Timedelta(1, "h"),
        CaisoLmpDamProvider.variables,
    )  # fmt: skip
    assert ds.sizes == {"time": 24, "node": len(NODES)}
    assert set(ds.data_vars) == {"lmp", "energy", "congestion", "loss", "ghg"}
    assert ds["lmp"].sel(node=HUBS[1]).values[:2].tolist() == [110.0, 111.0]
    assert ds["ghg"].sel(node=HUBS[0]).values[0] == 0.5
    assert np.isnan(ds["lmp"].sel(node="DLAP_SCE-APND").values).all()  # absent node stays NaN


def test_rtpd_uses_the_prc_column_and_has_no_ghg():
    day = pd.Timestamp("2024-06-01")
    types = {k: v for k, v in TYPES.items() if k != "MGHG"}
    ds = parse_lmp(
        report(hours(day, 96, "15min"), types=types, col="PRC", step_min=15),
        day, day + pd.Timedelta(1, "D"), CaisoLmpRtpdProvider.step, CaisoLmpRtpdProvider.variables,
    )  # fmt: skip
    assert ds.sizes["time"] == 96
    assert "ghg" not in ds
    assert ds["lmp"].sel(node=HUBS[0]).values[95] == 105.0


def test_dam_operating_days_with_23_and_25_hours_split_across_utc_days():
    # Spring forward 2024-03-10: operating day = 08:00Z Mar 10 .. 07:00Z Mar 11 (23 h, PST/PDT).
    spring = hours("2024-03-10 08:00", 23)
    # Fall back 2024-11-03: 07:00Z Nov 3 .. 08:00Z Nov 4 (25 h).
    fall = hours("2024-11-03 07:00", 25)
    for stamps, first, last in (
        (spring, "2024-03-10", "2024-03-11"),
        (fall, "2024-11-03", "2024-11-04"),
    ):
        n = 0
        seen = set()
        for day in pd.date_range(first, last):
            ds = parse_lmp(
                report(stamps), day, day + pd.Timedelta(1, "D"), pd.Timedelta(1, "h"),
                CaisoLmpDamProvider.variables,
            )  # fmt: skip
            ok = np.isfinite(ds["lmp"].sel(node=HUBS[0]).values)
            n += int(ok.sum())
            seen |= set(ds["time"].values[ok])
        assert n == len(stamps) == len(seen)  # no hour lost or counted twice, 23 and 25 rows


def test_rows_outside_the_window_are_dropped():
    day = pd.Timestamp("2024-06-01")
    ds = parse_lmp(
        report(hours(day - pd.Timedelta(2, "h"), 5)), day, day + pd.Timedelta(1, "D"),
        pd.Timedelta(1, "h"), ("lmp",),
    )  # fmt: skip
    assert np.isfinite(ds["lmp"].sel(node=HUBS[0]).values).sum() == 3


class Resp:
    def __init__(self, member, body, status=200):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr(member, body)
        self.content, self.status_code = buf.getvalue(), status

    def raise_for_status(self):
        pass


def err_xml(code):
    return f"<m:ERROR><m:ERR_CODE>{code}</m:ERR_CODE></m:ERROR>"


@pytest.fixture
def fast(monkeypatch):
    monkeypatch.setattr(caiso_lmp, "OASIS_PAUSE_S", 0.0)
    monkeypatch.setattr(caiso_lmp, "_last_request", [0.0])


def test_oasis_no_data_is_none_and_throttling_is_retried(fast, monkeypatch):
    import requests

    replies = [Resp("x.xml", err_xml(1001)), Resp("x.csv", "a,b\n1,2\n", 200)]
    monkeypatch.setattr(requests, "get", lambda *a, **k: replies.pop(0))
    assert oasis({}) == "a,b\n1,2\n"
    monkeypatch.setattr(requests, "get", lambda *a, **k: Resp("x.xml", err_xml(1000)))
    assert oasis({}) is None
    calls = []
    monkeypatch.setattr(requests, "get", lambda *a, **k: calls.append(1) or Resp("x", "", 429))
    with pytest.raises(RuntimeError):
        oasis({}, retries=3)
    assert len(calls) == 3


@pytest.mark.parametrize(
    ("cls", "n"),
    [(CaisoLmpDamProvider, 24), (CaisoLmpRtpdProvider, 96), (CaisoLmpRtmProvider, 288)],
)
def test_partition_writes_a_day_and_skips_a_second_run(local_config, monkeypatch, cls, n):
    day = pd.Timestamp("2024-01-15")
    freq = {24: "h", 96: "15min", 288: "5min"}[n]
    text = report(hours(day, n, freq), step_min=int(cls.step / pd.Timedelta(1, "min")))
    monkeypatch.setattr(caiso_lmp, "oasis", lambda params: text)
    provider = cls()
    assert provider.run_partition(day)
    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert ds.sizes == {"time": n, "node": len(NODES)}
    assert "California ISO" in ds.attrs["license"]
    assert ds.attrs["license_url"].startswith("https://www.caiso.com/")
    assert not provider.run_partition(day)


def test_fetch_waits_for_a_finished_day_and_handles_no_data(monkeypatch):
    assert CaisoLmpRtmProvider().fetch(pd.Timestamp("2099-01-01")) == []
    monkeypatch.setattr(caiso_lmp, "oasis", lambda params: None)
    assert CaisoLmpDamProvider().fetch(pd.Timestamp("2020-01-01")) == []

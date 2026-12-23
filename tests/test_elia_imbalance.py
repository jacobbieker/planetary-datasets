"""Elia imbalance provider, offline: synthetic portal CSV exports, local store."""

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers import elia_imbalance as m


def _pre_csv(grid):
    lines = [
        "datetime;qualitystatus;resolutioncode;netregulationvolume;systemimbalance;alpha;"
        "marginalincrementalprice;marginaldecrementalprice;strategicreserveprice;"
        "positiveimbalanceprice;negativeimbalanceprice"
    ]
    for i, t in enumerate(grid):
        lines.append(f"{t:%Y-%m-%dT%H:%M:%S}+00:00;Validated;PT15M;1;{i};0.5;100;50;;100;120")
    return "\n".join(lines) + "\n"


def _post_csv(grid, last_blank=False):
    lines = [
        "datetime;resolutioncode;qualitystatus;ace;systemimbalance;alpha;alpha_prime;"
        "marginalincrementalprice;marginaldecrementalprice;imbalanceprice"
    ]
    for i, t in enumerate(grid):
        si = "" if last_blank and t == grid[-1] else str(i)
        lines.append(f"{t:%Y-%m-%dT%H:%M:%S}+00:00;PT15M;DataIssue;2;{si};0;;90;40;77")
    return "\n".join(lines) + "\n"


def _fc_csv(times):
    cols = [f"predictions_categoricalsiprediction_{s}" for s in "abcdef"]
    names = ",".join(m.DATASETS["si_forecast"]["variables"][2:])
    head = (
        "predictiontimeutc;resolutioncode;quality_status;predictions_forecastedtimeutc;"
        "predictionquality;predictions_silinearregressionforecast;" + names.replace(",", ";")
    )
    del cols
    lines = [head]
    for t in times:
        fq = t.floor("15min")
        lines.append(
            f"{t:%Y-%m-%dT%H:%M:%S}+00:00;PT1M;Valid;{fq:%Y-%m-%dT%H:%M:%S}+00:00;90;5;"
            + ";".join(["0.1"] * 6)
        )
    return "\n".join(lines) + "\n"


def _open(p, group):
    return xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group=group, consolidated=False
    )


def test_seam_groups_are_adjacent_and_map_to_common_schema(local_config, monkeypatch):
    pre = m.EliaImbalanceProvider("price_pre2024", config=local_config)
    post = m.EliaImbalanceProvider("price", config=local_config)
    monkeypatch.setattr(
        m,
        "export_csv",
        lambda i, f, a, b, **k: _pre_csv(pd.date_range(a, b, freq="15min", inclusive="left")),
    )
    assert pre.run_partition(pd.Timestamp("2024-05-01")) is True
    monkeypatch.setattr(
        m,
        "export_csv",
        lambda i, f, a, b, **k: _post_csv(pd.date_range(a, b, freq="15min", inclusive="left")),
    )
    assert post.run_partition(pd.Timestamp("2024-05-01")) is True
    a, b = _open(pre, "price_pre2024"), _open(post, "price")
    assert a.time[-1].values == np.datetime64("2024-05-21T21:45")
    assert b.time[0].values == np.datetime64("2024-05-21T22:00")
    assert b.time[-1].values == np.datetime64("2024-05-31T23:45")
    assert a.attrs["source_dataset"] == "ods047" and "CC BY 4.0" in b.attrs["license"]
    c = m.common_prices(a, b)
    step = np.diff(c.time.values)
    assert (step == np.timedelta64(15, "m")).all()
    assert list(c.source_dataset.values[[0, -1]]) == ["ods047", "ods134"]
    assert float(c.positiveimbalanceprice.sel(time="2024-05-21T21:45")) == 100.0
    assert float(c.negativeimbalanceprice.sel(time="2024-05-21T21:45")) == 120.0
    assert float(c.negativeimbalanceprice.sel(time="2024-05-21T22:00")) == 77.0
    assert int(b.quality[0]) == 2


def test_spans_split_the_seam_month():
    pre = m._grid(m.DATASETS["price_pre2024"], pd.Timestamp("2024-05-01"))
    post = m._grid(m.DATASETS["price"], pd.Timestamp("2024-05-01"))
    assert pre[-1] + pd.Timedelta("15min") == post[0] == m.SEAM
    assert len(pre) + len(post) == 31 * 96


def test_clock_change_days_are_regular_utc():
    for key, month in (("price_pre2024", "2024-03-01"), ("price", "2024-10-01")):
        g = m._grid(m.DATASETS[key], pd.Timestamp(month))
        assert (np.diff(g.values) == np.timedelta64(15, "m")).all()
        assert len(g) == pd.Timestamp(month).days_in_month * 96


def test_incomplete_or_unvalidated_month_is_not_written(local_config, monkeypatch):
    p = m.EliaImbalanceProvider("price", config=local_config)
    start = pd.Timestamp("2025-03-01")
    grid = pd.date_range(start, "2025-04-01", freq="15min", inclusive="left")
    monkeypatch.setattr(m, "export_csv", lambda *a, **k: _post_csv(grid, last_blank=True))
    assert p.run_partition(start) is False
    assert list(p.partitions("2025-03-01", "2025-04-10")) == []
    assert list(p.partitions("2025-03-01", "2025-04-17")) == [start]


def test_forecast_irregular_times_dedup_and_idempotent(local_config, monkeypatch):
    p = m.EliaImbalanceProvider("si_forecast", config=local_config)
    start = pd.Timestamp("2023-01-01")
    times = pd.DatetimeIndex(["2023-01-01T00:00:40", "2023-01-01T00:01:39", "2023-01-01T00:01:39"])
    monkeypatch.setattr(m, "export_csv", lambda *a, **k: _fc_csv(times))
    assert p.run_partition(start) is True
    assert p.run_partition(start) is False
    ds = _open(p, "si_forecast")
    assert ds.sizes["time"] == 2
    assert ds["forecasted_time"].values[0] == np.datetime64("2023-01-01T00:00")
    assert float(ds["predictions_silinearregressionforecast"][0]) == 5.0

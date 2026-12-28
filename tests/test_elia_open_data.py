"""Elia Open Data provider, offline: synthetic portal CSV exports, local store."""

import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers import elia_open_data as m


def _load_csv(grid, measured_until=None):
    lines = ["datetime;resolutioncode;totalload;dayaheadforecast"]
    for i, t in enumerate(grid):
        v = "" if measured_until is not None and t > measured_until else str(1000 + i)
        lines.append(f"{t:%Y-%m-%dT%H:%M:%S}+00:00;PT15M;{v};900")
    return "\n".join(lines) + "\n"


def _wind_csv(grid, series):
    lines = ["datetime;region;offshoreonshore;gridconnectiontype;measured;dayaheadforecast"]
    for t in grid:
        for s in series:
            r, o, g = s.split("|")
            lines.append(f"{t:%Y-%m-%dT%H:%M:%S}+00:00;{r};{o};{g};7;8")
    return "\n".join(lines) + "\n"


def _open(p, group):
    return xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group=group, consolidated=False
    )


def test_load_waits_for_measurements(local_config, monkeypatch):
    start = pd.Timestamp("2023-03-01")
    grid = pd.date_range(start, "2023-04-01", freq="15min", inclusive="left")
    p = m.EliaOpenDataProvider("load", config=local_config)
    monkeypatch.setattr(m, "export_csv", lambda *a, **k: _load_csv(grid, measured_until=grid[100]))
    assert p.run_partition(start) is False  # forecasts only past step 100
    monkeypatch.setattr(m, "export_csv", lambda *a, **k: _load_csv(grid, measured_until=grid[-2]))
    assert p.run_partition(start) is False  # final step still unmeasured
    monkeypatch.setattr(m, "export_csv", lambda *a, **k: _load_csv(grid))
    assert p.run_partition(start) is True
    assert p.run_partition(start) is False
    ds = _open(p, "load")
    assert ds.sizes["time"] == len(grid)
    assert float(ds["totalload"][1]) == 1001.0
    assert ds.attrs["license_url"] == m.LICENSE_URL and "CC BY 4.0" in ds.attrs["license"]


def test_wind_series_axis_is_fixed(local_config, monkeypatch):
    start = pd.Timestamp("2023-03-01")
    grid = pd.date_range(start, "2023-04-01", freq="15min", inclusive="left")
    p = m.EliaOpenDataProvider("wind", config=local_config)
    monkeypatch.setattr(
        m, "export_csv", lambda *a, **k: _wind_csv(grid, m._WIND_SERIES[:2] + ["X|Y|Z"])
    )
    assert p.run_partition(start) is True
    ds = _open(p, "wind")
    assert ds.sizes["series"] == 5
    assert float(ds["measured"].sel(series=m._WIND_SERIES[0]).isel(time=0)) == 7.0
    assert bool(ds["measured"].sel(series=m._WIND_SERIES[4]).isnull().all())


def test_solar_spans_clip_the_window():
    hist = m._grid(m.DATASETS["solar_hist"], pd.Timestamp("2026-10-01"))
    new = m._grid(m.DATASETS["solar"], pd.Timestamp("2026-10-01"))
    assert hist[-1] == pd.Timestamp("2026-10-25T22:45") and new[0] == pd.Timestamp(
        "2026-10-25T23:00"
    )
    assert len(hist) + len(new) == 31 * 96


def test_partitions_whole_months_only():
    p = m.EliaOpenDataProvider("load")
    assert list(p.partitions("2026-09-01", "2026-11-15")) == [
        pd.Timestamp("2026-09-01"),
        pd.Timestamp("2026-10-01"),
    ]


def test_unknown_dataset():
    with pytest.raises(ValueError):
        m.EliaOpenDataProvider("nope")

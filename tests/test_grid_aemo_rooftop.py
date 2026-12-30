"""AEMO rooftop PV: market-time conversion, source axis, revisions, group write, offline."""

from __future__ import annotations

import json
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.grid import aemo_rooftop as rooftop

START = pd.Timestamp("2024-02-01")
END = pd.Timestamp("2024-03-01")


def archive(path, rows):
    lines = [
        "C,SETP.WORLD,DVD_ROOFTOP_PV_ACTUAL,AEMO,PUBLIC,2024/03/09,15:40:56,1,MONTHLY_ARCHIVE,1"
    ]
    lines.append("I,ROOFTOP,ACTUAL,2,INTERVAL_DATETIME,REGIONID,POWER,LASTCHANGED,TYPE,QI")
    for t, region, power, changed, kind, qi in rows:
        lines.append(
            f'D,ROOFTOP,ACTUAL,2,"{t:%Y/%m/%d %H:%M:%S}",{region},{power},"{changed}",{kind},{qi}'
        )
    lines.append('C,"END OF REPORT",9')
    with zipfile.ZipFile(path, "w") as z:
        z.writestr(
            "PUBLIC_ARCHIVE#ROOFTOP_PV_ACTUAL#FILE01#202402010000.CSV", "\n".join(lines) + "\n"
        )
    index = path.parent / "files.json"
    index.write_text(json.dumps({"rooftop": [str(path)]}))
    return str(index)


def all_rows(power=1.0):
    stamps = pd.date_range(START + pd.Timedelta(30, "min"), END, freq="30min")
    return [
        (t, r, power, "2024/03/01 00:00:00", kind, 1)
        for t in stamps
        for r in rooftop.REGIONS
        for kind in ("MEASUREMENT", "SATELLITE")
    ]


def test_axis_is_interval_end_utc_and_covers_leap_february():
    times = rooftop.half_hour_axis(START, END)
    assert len(times) == 29 * 48
    assert times[0] == pd.Timestamp("2024-01-31 14:30") and times[-1] == pd.Timestamp(
        "2024-02-29 14:00"
    )


def test_dataset_cube_sources_and_latest_revision(tmp_path):
    rows = all_rows(2.0)
    first = pd.Timestamp("2024-02-01 00:30")
    rows.append((first, "NSW1", 9.0, "2024/03/05 00:00:00", "MEASUREMENT", 0.7))
    rows.append((first, "NSW1", 8.0, "2024/03/02 00:00:00", "MEASUREMENT", 0.6))
    frame = rooftop.AemoRooftopProvider.load(
        [archive(tmp_path / "a.zip", rows)],
        "rooftop",
        ["INTERVAL_DATETIME", "REGIONID", "POWER", "LASTCHANGED", "TYPE", "QI"],
    )
    ds = rooftop.rooftop_dataset(START, END, frame)
    assert ds["power_mw"].dims == ("time_30min", "region", "source")
    assert list(ds["source"].values) == ["measurement", "satellite"]
    assert float(ds["power_mw"].sel(region="NSW1", source="measurement").isel(time_30min=0)) == 9.0
    assert float(
        ds["quality_indicator"].sel(region="NSW1", source="measurement").isel(time_30min=0)
    ) == pytest.approx(0.7)
    assert float(ds["power_mw"].sel(region="SA1", source="satellite").isel(time_30min=5)) == 2.0


def test_short_month_refused_and_group_written_beside_root(tmp_path, local_config):
    provider = rooftop.AemoRooftopProvider()
    short = archive(tmp_path / "s.zip", all_rows()[:100])
    with pytest.raises(rooftop.IncompleteMonthError):
        provider.process([short], START)
    full = archive(tmp_path / "f.zip", all_rows())
    ds = provider.process([full], START)
    repo = provider.get_icechunk_repo()
    assert provider.missing_timesteps([START]) == [START]
    assert provider.write_to_icechunk(repo, ds) is True
    assert provider.missing_timesteps([START]) == []
    stored = xr.open_zarr(
        repo.readonly_session("main").store, group="rooftop_pv", consolidated=False
    )
    assert stored.sizes["time_30min"] == 29 * 48
    assert np.isfinite(stored["power_mw"].values).all()


def test_store_with_dispatch_root_opens_as_one_datatree(tmp_path, local_config):
    """The 5-minute root ``time`` and the group's ``time_30min`` coexist in a datatree."""
    provider = rooftop.AemoRooftopProvider()
    repo = provider.get_icechunk_repo()
    root = xr.Dataset(
        {"rrp": (("time", "region"), np.ones((12, len(rooftop.REGIONS)), dtype="float32"))},
        coords={
            "time": pd.date_range(START, periods=12, freq="5min").to_numpy("datetime64[ns]"),
            "region": np.array(rooftop.REGIONS, dtype="<U8"),
        },
    )
    session = repo.writable_session("main")
    root.to_zarr(session.store, mode="w", consolidated=False)
    session.commit("dispatch")
    assert provider.write_to_icechunk(
        repo, provider.process([archive(tmp_path / "f.zip", all_rows())], START)
    )
    tree = xr.open_datatree(repo.readonly_session("main").store, engine="zarr", consolidated=False)
    assert tree.sizes["time"] == 12
    group = tree[rooftop.GROUP].to_dataset()
    assert group.sizes[rooftop.TIME] == 29 * 48
    assert group.indexes[rooftop.TIME][0] == rooftop.half_hour_axis(START, END)[0]
    assert np.isfinite(group["power_mw"].values).all()


def test_thin_measurement_in_one_region_refused_but_thin_satellite_only_warns(tmp_path):
    provider = rooftop.AemoRooftopProvider()
    rows = all_rows()
    thin_satellite = [r for r in rows if not (r[1] == "TAS1" and r[4] == "SATELLITE")]
    assert provider.process([archive(tmp_path / "a.zip", thin_satellite)], START) is not None
    thin_measurement = [r for r in rows if not (r[1] == "TAS1" and r[4] == "MEASUREMENT")]
    with pytest.raises(rooftop.IncompleteMonthError, match="TAS1 measurement"):
        provider.process([archive(tmp_path / "b.zip", thin_measurement)], START)


def test_unknown_region_and_type_rows_dropped_with_a_warning(tmp_path):
    from loguru import logger

    messages = []
    sink = logger.add(messages.append, level="WARNING")
    stamp = START + pd.Timedelta(30, "min")
    rows = all_rows() + [
        (stamp, "XX1", 1.0, "2024/03/01", "OTHER", 1),
        (stamp, "", 1.0, "2024/03/01", "MEASUREMENT", 1),
        (stamp, "NSW1", 1.0, "2024/03/01", "", 1),
    ]
    frame = rooftop.AemoRooftopProvider.load(
        [archive(tmp_path / "u.zip", rows)],
        "rooftop",
        ["INTERVAL_DATETIME", "REGIONID", "POWER", "LASTCHANGED", "TYPE", "QI"],
    )
    ds = rooftop.rooftop_dataset(START, END, frame)
    logger.remove(sink)
    assert ds.sizes["region"] == 5
    assert any("unknown region or type" in str(m) for m in messages)


def test_rerun_returns_false_and_pre_2019_months_are_skipped(tmp_path, local_config, monkeypatch):
    provider = rooftop.AemoRooftopProvider()
    assert provider.fetch(pd.Timestamp("2018-12-01"), temp_dir=tmp_path) == []
    full = archive(tmp_path / "f.zip", all_rows())
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: [full])
    assert provider.run_partition(START) is True
    assert provider.run_partition(START) is False


def test_months_written_out_of_order_are_sorted_within_the_group(tmp_path, local_config):
    provider = rooftop.AemoRooftopProvider()
    repo = provider.get_icechunk_repo()
    february = provider.process([archive(tmp_path / "feb.zip", all_rows(2.0))], START)
    march_start, march_end = pd.Timestamp("2024-03-01"), pd.Timestamp("2024-04-01")
    stamps = pd.date_range(march_start + pd.Timedelta(30, "min"), march_end, freq="30min")
    march_rows = [
        (t, r, 5.0, "2024/04/01 00:00:00", kind, 1)
        for t in stamps
        for r in rooftop.REGIONS
        for kind in ("MEASUREMENT", "SATELLITE")
    ]
    path = tmp_path / "mar.zip"
    march = rooftop.rooftop_dataset(
        march_start,
        march_end,
        rooftop.AemoRooftopProvider.load(
            [archive(path, march_rows)],
            "rooftop",
            ["INTERVAL_DATETIME", "REGIONID", "POWER", "LASTCHANGED", "TYPE", "QI"],
        ),
    )
    assert provider.write_to_icechunk(repo, march)
    assert provider.write_to_icechunk(repo, february)
    assert provider.axis_sorted() is False
    assert provider.sort_axis() is True
    assert provider.axis_sorted() is True
    stored = xr.open_zarr(
        repo.readonly_session("main").store, group="rooftop_pv", consolidated=False
    )
    assert stored.indexes["time_30min"].is_monotonic_increasing
    first, last = stored.isel(time_30min=0), stored.isel(time_30min=-1)
    assert float(first["power_mw"].sel(region="NSW1", source="measurement")) == 2.0
    assert float(last["power_mw"].sel(region="NSW1", source="measurement")) == 5.0
    assert provider.sort_axis() is False


def test_nan_region_or_type_cell_does_not_break_the_warning():
    stamp = f"{START + pd.Timedelta(30, 'min'):%Y/%m/%d %H:%M:%S}"
    frame = pd.DataFrame(
        {
            "INTERVAL_DATETIME": [stamp, stamp],
            "REGIONID": [np.nan, "NSW1"],
            "POWER": ["1", "2"],
            "LASTCHANGED": ["2024/03/01", "2024/03/01"],
            "TYPE": ["MEASUREMENT", np.nan],
            "QI": ["1", "1"],
        }
    )
    ds = rooftop.rooftop_dataset(START, END, frame)
    assert np.isnan(ds["power_mw"].values).all()

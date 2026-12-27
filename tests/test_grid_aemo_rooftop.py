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
    assert ds["power_mw"].dims == ("time", "region", "source")
    assert list(ds["source"].values) == ["measurement", "satellite"]
    assert float(ds["power_mw"].sel(region="NSW1", source="measurement").isel(time=0)) == 9.0
    assert float(
        ds["quality_indicator"].sel(region="NSW1", source="measurement").isel(time=0)
    ) == pytest.approx(0.7)
    assert float(ds["power_mw"].sel(region="SA1", source="satellite").isel(time=5)) == 2.0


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
    assert stored.sizes["time"] == 29 * 48
    assert np.isfinite(stored["power_mw"].values).all()

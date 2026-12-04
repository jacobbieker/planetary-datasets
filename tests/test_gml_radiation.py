"""Offline tests for the GML baseline radiation provider: downloads are faked."""

from __future__ import annotations

import io
import pathlib
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.observations import gml_radiation
from planetary_datasets.providers.observations.gml_radiation import (
    FLAGS,
    SITES,
    VALUES,
    GMLRadiationProvider,
    daily_url,
    monthly_columns,
    monthly_url,
    read_daily,
    read_monthly,
)

#: Index in the 20 (value, flag) pairs of a daily row, as in the SURFRAD format.
DW_SOLAR, UW_SOLAR, DIRECT_N, DIFFUSE, DW_IR = 0, 1, 2, 3, 4
TEMP = 15


def daily_text(day: str, step_minutes: int = 1, name: str = "Mauna Loa") -> str:
    """A daily baseline file: SURFRAD layout, header ending in the elevation unit."""
    day = pd.Timestamp(day)
    lines = [f" {name}", "   19.536 -155.576  3397 m"]
    for i, stamp in enumerate(
        pd.date_range(day, periods=1440 // step_minutes, freq=f"{step_minutes}min")
    ):
        pairs = [(-9999.9, 1)] * 20
        pairs[DW_SOLAR] = (100.0 + i % 50 / 10, 0)
        pairs[DIRECT_N] = (200.5, 2)
        pairs[DIFFUSE] = (50.1, 0)
        pairs[DW_IR] = (300.2, 3)
        pairs[TEMP] = (-12.5, 0)
        row = (
            f" {stamp.year:4d} {stamp.dayofyear:3d} {stamp.month:2d} {stamp.day:2d} "
            f"{stamp.hour:2d} {stamp.minute:2d} {stamp.hour + stamp.minute / 60:6.3f} "
            f"{45.25:6.2f}"
        )
        row += "".join(f" {value:7.1f} {flag:1d}" for value, flag in pairs)
        lines.append(row)
    return "\n".join(lines) + "\n"


MONTHLY_HEADER = [
    "                    ALT_RAD                                                ",
    "                                                   ALT_RAD2                ",
    "                     DIRECT        D_GLOBAL        U_GLOBAL          Zenith",
    "   Year Mn Dy Hr Mi        DIFFUSE2            D_IR            U_IR        ",
]


def monthly_zip(month: str) -> bytes:
    """A monthly zip like Alert's: rows from 00:01 on the 1st to 00:00 on the next 1st."""
    start = pd.Timestamp(month)
    end = start + pd.offsets.MonthBegin(1)
    lines = list(MONTHLY_HEADER)
    for stamp in pd.date_range(start + pd.Timedelta("1min"), end, freq="1min"):
        direct = -999.0 if stamp.hour < 6 else 1.04
        lines.append(
            f"   {stamp.year:4d} {stamp.month:2d} {stamp.day:2d} {stamp.hour:2d} "
            f"{stamp.minute:2d} {direct:7.2f} {79.40:7.2f} {78.67:7.2f} {303.58:7.2f} "
            f"{61.06:7.2f} {310.95:7.2f} {85.142:7.3f}"
        )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(f"alt_{start:%Y_%m}.dat", "\n".join(lines) + "\n")
    return buffer.getvalue()


def test_urls_follow_the_archive_layout():
    assert daily_url("mlo", pd.Timestamp("1995-05-30")).endswith("mlo/1995/mlo95150.dat")
    assert monthly_url("alt", pd.Timestamp("2010-06-01")).endswith("alt/alt_2010_06.zip")


def test_value_names_match_the_surfrad_store():
    from pvlib.iotools.surfrad import SURFRAD_COLUMNS, VARIABLE_MAP

    from planetary_datasets.providers.observations.surfrad import VARIABLES

    assert VALUES == VARIABLES
    produced = {VARIABLE_MAP.get(c, c) for c in SURFRAD_COLUMNS}
    assert set(VALUES) | set(FLAGS) <= produced


def test_read_daily_handles_the_baseline_header_and_keeps_flags(tmp_path):
    path = tmp_path / "mlo25150.dat"
    path.write_text(daily_text("2025-05-30"))
    frame = read_daily(path)
    assert len(frame) == 1440
    assert frame.index[0] == pd.Timestamp("2025-05-30T00:00")
    assert frame.index.tz is None
    first = frame.iloc[0]
    assert first["ghi"] == 100.0 and first["ghi_flag"] == 0
    assert first["dni"] == 200.5 and first["dni_flag"] == 2
    assert first["dw_ir_flag"] == 3
    assert first["temp_air"] == -12.5
    assert first["solar_zenith"] == 45.25
    # Missing values become NaN; their flag is kept as published.
    assert np.isnan(first["uw_solar"]) and first["uw_solar_flag"] == 1


def test_read_daily_three_minute_rows(tmp_path):
    path = tmp_path / "mlo95150.dat"
    path.write_text(daily_text("1995-05-30", step_minutes=3))
    frame = read_daily(path)
    assert len(frame) == 480
    assert frame.index[1] - frame.index[0] == pd.Timedelta("3min")


def test_monthly_heads_are_ordered_by_column():
    assert monthly_columns(MONTHLY_HEADER[2:]) == [
        "year", "month", "day", "hour", "minute",
        "DIRECT", "DIFFUSE2", "D_GLOBAL", "D_IR", "U_GLOBAL", "U_IR", "ZENITH",
    ]  # fmt: skip


def test_read_monthly_maps_columns_and_masks_missing():
    frame = read_monthly(monthly_zip("2010-06-01"))
    assert frame.index[0] == pd.Timestamp("2010-06-01T00:01")
    assert frame.index[-1] == pd.Timestamp("2010-07-01T00:00")
    assert set(frame.columns) == {"dni", "dhi", "ghi", "dw_ir", "uw_solar", "uw_ir", "solar_zenith"}
    assert np.isnan(frame.loc["2010-06-01T00:01", "dni"])
    assert frame.loc["2010-06-01T07:00", "dni"] == 1.04
    assert frame.loc["2010-06-01T07:00", "dhi"] == 79.40
    assert frame.loc["2010-06-01T07:00", "uw_ir"] == 310.95


@pytest.fixture
def archive(monkeypatch):
    """Mauna Loa and South Pole daily files, Alert monthly zips; everything else 404."""
    day = pd.Timestamp("2010-06-01")
    files = {
        daily_url("mlo", day): daily_text("2010-06-01").encode(),
        daily_url("spo", day): daily_text("2010-06-01", name="South Pole").encode(),
        daily_url("mlo", day + pd.Timedelta(days=1)): daily_text("2010-06-02").encode(),
        monthly_url("alt", pd.Timestamp("2010-05-01")): monthly_zip("2010-05-01"),
        monthly_url("alt", day): monthly_zip("2010-06-01"),
    }
    requested: list[str] = []

    def fake_download(url: str, dest: pathlib.Path, **kwargs):
        requested.append(url)
        if url not in files:
            return None
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(files[url])
        return dest

    monkeypatch.setattr(gml_radiation, "download_or_none", fake_download)
    return requested


def _open(provider: GMLRadiationProvider) -> xr.Dataset:
    repo = provider.get_icechunk_repo()
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)


def test_a_day_is_written_once_on_a_fixed_station_axis(local_config, archive):
    provider = GMLRadiationProvider(config=local_config)
    assert provider.run_partition(pd.Timestamp("2010-06-01"))
    assert not provider.run_partition(pd.Timestamp("2010-06-01"))
    assert provider.run_partition(pd.Timestamp("2010-06-02"))

    ds = _open(provider)
    assert list(ds["station"].values) == list(SITES)
    assert ds.sizes["time"] == 2 * 1440
    assert set(ds.data_vars) == set(VALUES) | set(FLAGS)
    assert ds.attrs["license"].startswith("Public domain")

    mlo = ds.sel(station="mlo", time="2010-06-01T00:05")
    assert float(mlo["ghi"]) == pytest.approx(100.5)
    assert float(mlo["dni_flag"]) == 2

    # Alert's first day needs May's zip for 00:00; its 1st-of-June rows all land.
    alt = ds.sel(station="alt").sel(time=slice("2010-06-01", "2010-06-01T23:59"))
    assert int(alt["ghi"].count()) == 1440
    assert np.isnan(float(alt["ghi_flag"][0]))
    assert monthly_url("alt", pd.Timestamp("2010-05-01")) in archive

    # A site with no file that day is on the axis, empty.
    assert int(ds.sel(station="thd")["ghi"].count()) == 0
    # South Pole reported the first day only.
    spo = ds.sel(station="spo")["ghi"]
    assert int(spo.sel(time="2010-06-01").count()) == 1440
    assert int(spo.sel(time="2010-06-02").count()) == 0


def test_monthly_zips_are_downloaded_once_for_their_days(local_config, archive):
    provider = GMLRadiationProvider(config=local_config, stations=["alt"])
    provider.run_partition(pd.Timestamp("2010-06-02"))
    provider.run_partition(pd.Timestamp("2010-06-03"))
    june = monthly_url("alt", pd.Timestamp("2010-06-01"))
    assert archive.count(june) == 1


def test_a_day_with_no_files_writes_nothing(local_config, archive):
    provider = GMLRadiationProvider(config=local_config)
    assert not provider.run_partition(pd.Timestamp("2011-01-01"))


def test_the_asset_loads():
    import dagster as dg

    from dags.assets import gml_radiation as module

    assets = dg.load_assets_from_modules([module])
    assert {key.path[-1] for asset in assets for key in asset.keys} == {"gml_radiation"}
    dg.Definitions(assets=assets)

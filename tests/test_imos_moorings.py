"""IMOS mooring files read and written to a local store.

The files are synthetic, in the IMOS toolbox's FV01 layout: a ``TIME`` axis in days since
1950, scalar ``LATITUDE``/``LONGITUDE``/``NOMINAL_DEPTH``, parameters with
``_quality_control`` flags (fill 99), and the global attributes AODN files carry. They are
laid out in a directory the way the ``imos-data`` bucket is.
"""

from __future__ import annotations

import pathlib

import netCDF4
import numpy as np
import pandas as pd
import pytest
import zarr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import imos_moorings
from planetary_datasets.providers.observations.imos_moorings import (
    ImosMooringsProvider,
    decode_time,
    mooring_files,
    open_imos_moorings,
    parse_name,
    product_of,
    read_mooring_file,
)

EPOCH = pd.Timestamp("1950-01-01")
TEMP_NAME = (
    "IMOS_ANMN-NSW_TZ_{start}T000000Z_ORS065_FV01_ORS065-{tag}-Aqualogger-520T-28"
    "_END-{end}T000000Z_C-{created}T000000Z.nc"
)


def _days(times: pd.DatetimeIndex) -> np.ndarray:
    return ((times - EPOCH) / pd.Timedelta(1, "D")).to_numpy("float64")


def write_file(
    path: pathlib.Path,
    times: pd.DatetimeIndex,
    variables: dict[str, np.ndarray],
    *,
    lat: float = -33.89,
    lon: float = 151.31,
    site: str = "ORS065",
    lat_lon_axes: bool = False,
    profile: bool = False,
    flags: dict[str, np.ndarray] | None = None,
) -> pathlib.Path:
    """An FV01 file at ``path`` with ``variables`` on ``TIME`` (NaN written as fill)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with netCDF4.Dataset(path, "w") as nc:
        nc.createDimension("TIME", len(times))
        nc.setncatts(
            {
                "site_code": site,
                "platform_code": site,
                "deployment_code": f"{site}-1303",
                "instrument": "Aquatec Aqualogger 520T",
                "instrument_serial_number": "023-312",
                "instrument_nominal_depth": 28.0,
                "site_nominal_depth": 67.0,
                "license": "http://creativecommons.org/licenses/by/4.0/",
                "acknowledgement": "Any users of IMOS data are required to acknowledge IMOS.",
                "citation": "IMOS [year-of-data-download], [Title], [data-access-URL].",
                "time_coverage_start": f"{times[0]:%Y-%m-%dT%H:%M:%SZ}",
                "time_coverage_end": f"{times[-1]:%Y-%m-%dT%H:%M:%SZ}",
                "time_deployment_start": f"{times[0]:%Y-%m-%dT%H:%M:%SZ}",
                "date_created": "2024-08-05T01:39:57Z",
                "featureType": "timeSeries",
            }
        )
        time = nc.createVariable("TIME", "f8", ("TIME",))
        time.units = "days since 1950-01-01 00:00:00 UTC"
        time[:] = _days(times)
        axes: tuple[str, ...] = ("TIME",)
        if lat_lon_axes:
            nc.createDimension("LATITUDE", 1)
            nc.createDimension("LONGITUDE", 1)
            nc.createVariable("LATITUDE", "f8", ("LATITUDE",))[:] = [lat]
            nc.createVariable("LONGITUDE", "f8", ("LONGITUDE",))[:] = [lon]
            axes = ("TIME", "LATITUDE", "LONGITUDE")
        else:
            nc.createVariable("LATITUDE", "f8", ())[:] = lat
            nc.createVariable("LONGITUDE", "f8", ())[:] = lon
        nc.createVariable("NOMINAL_DEPTH", "f4", ())[:] = 28.0
        nc.createVariable("TIMESERIES", "i4", ())[:] = 1
        for name, values in variables.items():
            var = nc.createVariable(name, "f4", axes, fill_value=np.float32(999999.0))
            var.units = "degrees_Celsius"
            var.long_name = name.lower()
            shaped = np.asarray(values, dtype="float32").reshape(
                (len(times),) + (1,) * (len(axes) - 1)
            )
            var[:] = np.ma.masked_invalid(shaped)
            qc = nc.createVariable(f"{name}_quality_control", "i1", axes, fill_value=np.int8(99))
            qc.flag_values = np.arange(10, dtype="int8")
            qc.flag_meanings = "No_QC_performed Good_data Probably_good_data"
            given = (flags or {}).get(name, np.ones(len(times), dtype="int8"))
            qc[:] = np.asarray(given, dtype="int8").reshape(shaped.shape)
        if profile:
            nc.createDimension("HEIGHT_ABOVE_SENSOR", 3)
            vcur = nc.createVariable("VCUR", "f4", ("TIME", "HEIGHT_ABOVE_SENSOR"))
            vcur[:] = np.ones((len(times), 3), dtype="float32")
            nc.createVariable("VCUR_quality_control", "i1", ("TIME", "HEIGHT_ABOVE_SENSOR"))
    return path


def temp_file(
    root: pathlib.Path,
    start: str,
    periods: int,
    *,
    created: str = "20240805",
    tag: str = "1303",
    freq: str = "6h",
    site: str = "ORS065",
    lat: float = -33.89,
    lon: float = 151.31,
    base: float = 20.0,
) -> pathlib.Path:
    """A Temperature file of ``periods`` samples from ``start`` under ``root``."""
    times = pd.date_range(start, periods=periods, freq=freq)
    name = TEMP_NAME.format(
        start=f"{times[0]:%Y%m%d}", end=f"{times[-1]:%Y%m%d}", created=created, tag=tag
    ).replace("ORS065", site)
    key = f"IMOS/ANMN/NSW/{site}/Temperature/{name}"
    temps = base + np.arange(periods, dtype="float32") / 100
    return write_file(root / key, times, {"TEMP": temps}, site=site, lat=lat, lon=lon)


# ---------------------------------------------------------------------------------------
# Names and listings.


def test_parse_name_reads_stamps_and_drops_the_creation_stamp():
    """File names give the facility, the deployment start and end, and the key."""
    name = TEMP_NAME.format(start="20130305", end="20130326", created="20240805", tag="1303")
    parts = parse_name(name)
    assert parts["facility"] == "ANMN-NSW"
    assert parts["start"] == pd.Timestamp("2013-03-05")
    assert parts["end"] == pd.Timestamp("2013-03-26")
    assert "_C-" not in parts["file_key"] and parts["file_key"].endswith(".nc")
    sots = (
        "IMOS_DWM-SOTS_T_20130428_SOFS_FV01_SOFS-4-2013-Minilog-II-T-353264-10m"
        "_END-20131027_C-20220122.nc"
    )
    assert parse_name(sots)["start"] == pd.Timestamp("2013-04-28")
    # A start stamp that is not a date (seen on the bucket) is not a file to place.
    bad = (
        "IMOS_ANMN-SA_TZ_10241015T214500Z_VBM100_FV01_VBM100-2410-x"
        "_END-20250113T221000Z_C-20250428T062259Z.nc"
    )
    assert parse_name(bad) is None
    assert parse_name("IMOS_ANMN-NSW_TZ_20130305T000000Z_ORS065_FV00_x.nc") is None


@pytest.mark.parametrize(
    "key, product",
    [
        ("IMOS/ANMN/NSW/ORS065/Temperature/IMOS_x_FV01_y.nc", "Temperature"),
        ("IMOS/ANMN/NRS/NRSROT/Velocity/IMOS_x_FV01_y.nc", "Velocity"),
        ("IMOS/DWM/DA/EAC4800/CTD_timeseries/IMOS_x_FV01_y.nc", "CTD_timeseries"),
        ("IMOS/DWM/SOTS/2013/IMOS_x_FV01_y.nc", "SOTS"),
        ("IMOS/DWM/DA/EAC4800/CTD_timeseries/non-QC/IMOS_x_FV01_y.nc", None),
        ("IMOS/ANMN/NSW/ORS065/Temperature/IMOS_x_FV00_y.nc", None),
        ("IMOS/ANMN/NRS/NRSDAR/Biogeochem_profiles/IMOS_x_FV01_y.nc", None),
        ("IMOS/ANMN/NRS/NRSDAR/aggregated_timeseries/IMOS_x_FV01_y.nc", None),
        ("IMOS/DWM/SOTS/derived_products/IMOS_x_FV01_y.nc", None),
        ("IMOS/ANMN/NSW/ORS065/Temperature/IMOS_x_FV01_y.png", None),
    ],
)
def test_product_of_keeps_only_qc_time_series(key, product):
    """Only FV01 files of the copied product folders are mooring files."""
    assert product_of(key) == product


def test_mooring_files_assigns_months_by_deployment_start():
    """A file's month is that of its deployment start."""
    names = [
        TEMP_NAME.format(start="20130305", end="20130926", created="20240805", tag="a"),
        TEMP_NAME.format(start="20130401", end="20130926", created="20240805", tag="b"),
    ]
    objects = pd.DataFrame(
        {
            "key": [f"IMOS/ANMN/NSW/ORS065/Temperature/{n}" for n in names]
            + ["IMOS/ANMN/NSW/ORS065/Temperature/README.txt"],
            "size": [10, 20, 5],
        }
    )
    files = mooring_files(objects)
    assert files["month"].tolist() == ["2013-03", "2013-04"]
    assert files["product"].tolist() == ["Temperature", "Temperature"]


# ---------------------------------------------------------------------------------------
# Reading a file.


def test_decode_time_rounds_to_the_millisecond_and_drops_fill():
    """CF times decode to the millisecond; fill values become NaT."""
    out = decode_time(
        np.array([0.0, 1.5, 0.5 / 86400 / 1000 * 0.4, 999999.0, np.nan]),
        "days since 1950-01-01 00:00:00 UTC",
    )
    assert out[0] == np.datetime64("1950-01-01T00:00:00", "ns")
    assert out[1] == np.datetime64("1950-01-02T12:00:00", "ns")
    assert out[2] == np.datetime64("1950-01-01T00:00:00", "ns")
    assert np.isnat(out[3]) and np.isnat(out[4])
    seconds = decode_time(np.array([60.0]), "seconds since 2000-01-01T00:00:00Z")
    assert seconds[0] == np.datetime64("2000-01-01T00:01:00", "ns")
    with pytest.raises(ValueError):
        decode_time(np.array([1.0]), "months since 2000-01-01")


def test_read_mooring_file_squeezes_axes_skips_profiles_and_keeps_flags(tmp_path):
    """Length-one axes are squeezed, 2-D variables skipped, flags kept as int8."""
    times = pd.date_range("2012-02-06", periods=4, freq="10min")
    path = write_file(
        tmp_path / "adcp.nc",
        times,
        {"TEMP": np.array([15.0, np.nan, 15.2, 15.3]), "PRES_REL": np.array([40.0] * 4)},
        lat_lon_axes=True,
        profile=True,
        flags={"TEMP": np.array([1, 99, 4, 0])},
    )
    series, columns = read_mooring_file(path)
    assert series["latitude"] == pytest.approx(-33.89)
    assert series["longitude"] == pytest.approx(151.31)
    assert series["nominal_depth"] == 28.0
    assert series["skipped_variables"] == "VCUR"
    assert series["site_code"] == "ORS065"
    assert series["acknowledgement"].startswith("Any users of IMOS data")
    assert series["license"].endswith("by/4.0/")
    assert series["time_coverage_start"] == np.datetime64("2012-02-06T00:00:00", "ns")
    assert set(columns) == {
        "time", "temp", "temp_quality_control", "pres_rel", "pres_rel_quality_control"
    }  # fmt: skip
    temp = columns["temp"][0]
    assert temp.dtype == np.float32 and np.isnan(temp[1]) and temp[2] == np.float32(15.2)
    flags, attrs = columns["temp_quality_control"]
    assert flags.dtype == np.int8 and flags.tolist() == [1, 99, 4, 0]
    assert attrs["_FillValue"] == 99
    assert columns["temp"][1]["units"] == "degrees_Celsius"
    assert columns["time"][0][0] == np.datetime64("2012-02-06T00:00:00", "ns")


# ---------------------------------------------------------------------------------------
# The store.


def _provider(root: pathlib.Path) -> ImosMooringsProvider:
    return ImosMooringsProvider(root=str(root))


def test_months_are_written_skipped_and_read_back(local_config, tmp_path):
    """Settled months go in once; the reader filters by window and box."""
    root = tmp_path / "bucket"
    temp_file(root, "2013-03-05", 40)  # 10 days, spilling into nothing else
    temp_file(root, "2013-03-28", 40, site="ORS100", tag="1304", lat=-34.5, lon=151.0, base=18)
    write_file(
        root / "IMOS/DWM/SOTS/2013/IMOS_DWM-SOTS_T_20130428_SOFS_FV01_SOFS-4-2013-x-10m"
        "_END-20131027_C-20220122.nc",
        pd.date_range("2013-04-28", periods=8, freq="1D"),
        {"TEMP": np.arange(8, dtype="float32"), "PSAL": np.full(8, 34.5)},
        lat=-46.9,
        lon=142.0,
        site="SOTS",
    )
    provider = _provider(root)
    assert provider.run_partition(pd.Timestamp("2013-03-01"))
    assert provider.run_partition(pd.Timestamp("2013-04-01"))
    # Settled months are in the ledger and are not read again.
    assert not provider.run_partition(pd.Timestamp("2013-03-01"))
    repo = provider.get_icechunk_repo()
    assert {"2013-03", "2013-04"} <= multidim.ledger(repo)

    ds = open_imos_moorings("2013-03-01", "2013-06-01", repo=repo)
    assert ds.sizes["observation"] == 88
    assert np.all(np.diff(ds["time"].values.astype("int64")) >= 0)
    assert set(ds["site_code"].values.tolist()) == {"ORS065", "ORS100", "SOTS"}
    assert ds["temp_quality_control"].dtype == np.int8
    sots = ds.isel(observation=np.flatnonzero(ds["site_code"].values == "SOTS"))
    assert np.allclose(sots["psal"].values, 34.5)
    others = ds.isel(observation=np.flatnonzero(ds["site_code"].values != "SOTS"))
    assert np.isnan(others["psal"].values).all()
    assert (others["psal_quality_control"].values == 99).all()

    window = open_imos_moorings("2013-03-06", "2013-03-07", repo=repo)
    assert window.sizes["observation"] == 4
    assert (window["site_code"].values == "ORS065").all()
    boxed = open_imos_moorings("2013-03-01", "2013-06-01", bbox=(140, -50, 145, -40), repo=repo)
    assert set(boxed["site_code"].values.tolist()) == {"SOTS"}

    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert group["temp"].dtype == np.float32
    assert group["file"].shape == (3,)
    assert "acknowledgement" in group and "license" in group
    assert group.attrs["license"].startswith("CC BY 4.0")


def test_batches_commit_separately_with_a_consistent_day_index(local_config, tmp_path, monkeypatch):
    """Each batch is its own commit, and the day index points at its rows."""
    monkeypatch.setattr(imos_moorings, "BATCH_ROWS", 30)
    root = tmp_path / "bucket"
    for i in range(3):
        temp_file(root, f"2014-05-0{i + 1}", 40, site=f"SITE{i}", tag=f"14{i}", base=10 * i)
    provider = _provider(root)
    assert provider.run_partition(pd.Timestamp("2014-05-01"))
    repo = provider.get_icechunk_repo()
    commits = [s.message for s in repo.ancestry(branch="main")]
    assert sum("imos_moorings 2014-05" in m for m in commits) == 3
    ds = open_imos_moorings("2014-04-01", "2014-07-01", repo=repo)
    assert ds.sizes["observation"] == 120
    for i in range(3):
        rows = ds.isel(observation=np.flatnonzero(ds["site_code"].values == f"SITE{i}"))
        assert np.allclose(rows["temp"].values, 10 * i + np.arange(40) / 100, atol=1e-5)
    # Every day row points at rows of that day.
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    times = np.asarray(group["time"][:]).astype("datetime64[ns]")
    dates = np.asarray(group["day_date"][:]).astype("datetime64[ns]")
    for date, start, count in zip(dates, group["day_start"][:], group["day_count"][:]):
        assert (times[start : start + count].astype("datetime64[D]") == date).all()


def test_an_unsettled_month_takes_new_and_reprocessed_files(local_config, tmp_path):
    """A recent month stays open: late files and reprocessed versions are added."""
    root = tmp_path / "bucket"
    month = (pd.Timestamp.now() - pd.DateOffset(months=2)).strftime("%Y-%m")
    first = temp_file(root, f"{month}-02", 8, created="20260101")
    provider = _provider(root)
    assert provider.run_partition(pd.Timestamp(f"{month}-01"))
    repo = provider.get_icechunk_repo()
    assert month not in multidim.ledger(repo)
    # Nothing new: a no-op.
    assert not _provider(root).run_partition(pd.Timestamp(f"{month}-01"))

    # A late file, and the first one reprocessed under a new creation stamp.
    temp_file(root, f"{month}-03", 8, site="ORS100", tag="late")
    first.unlink()
    temp_file(root, f"{month}-02", 8, created="20260601", base=21.0)
    assert _provider(root).run_partition(pd.Timestamp(f"{month}-01"))
    start, end = pd.Timestamp(f"{month}-01"), pd.Timestamp(f"{month}-01") + pd.DateOffset(months=1)
    latest = open_imos_moorings(start, end, repo=repo)
    assert latest.sizes["observation"] == 16
    ors065 = latest.isel(observation=np.flatnonzero(latest["site_code"].values == "ORS065"))
    assert np.allclose(ors065["temp"].values, 21.0 + np.arange(8) / 100, atol=1e-5)
    every = open_imos_moorings(start, end, latest_only=False, repo=repo)
    assert every.sizes["observation"] == 24


def test_an_empty_month_writes_nothing(local_config, tmp_path):
    """A month without files writes nothing, and is recorded once the store exists."""
    root = tmp_path / "bucket"
    temp_file(root, "2013-03-05", 4)
    provider = _provider(root)
    assert not provider.run_partition(pd.Timestamp("2013-02-01"))
    assert provider.run_partition(pd.Timestamp("2013-03-01"))
    # Now that the store exists, an empty settled month is recorded as done.
    assert not provider.run_partition(pd.Timestamp("2013-02-01"))
    assert "2013-02" in multidim.ledger(provider.get_icechunk_repo())


def test_month_settled():
    """A month settles SETTLE_MONTHS after it starts."""
    now = pd.Timestamp("2026-12-05")
    assert imos_moorings.month_settled("2024-12", now=now)
    assert not imos_moorings.month_settled("2025-01", now=now)

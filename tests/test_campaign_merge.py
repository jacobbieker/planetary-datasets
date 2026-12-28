"""NASA campaign merge files: synthetic NetCDF and ICARTT, no network."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.observations import campaign_merge as cm

ICARTT = """\
{nlhead}, 1001
Investigator
Org
Merged Flight, on the HU25 platform.
ACTIVATE
1,1
2020,02,14, 2023, 5, 23
0
Time_Start, seconds, start time of the merge period
3
1, 1, 1
-999999, -999999, -999999
Time_Stop, seconds, stop time of the merge period
Latitude_X,  deg,  Platform_Latitude
Temp_X,  degC,  Temperature
0
1
Comment line
Time_Start, Time_Stop, Latitude_X, Temp_X
0, 1, 40.0, -999999
1, 2, 40.1, 5.5
2, 3, 40.2, 5.6
"""


def write_ict(path: pathlib.Path) -> None:
    body = ICARTT.format(nlhead=19)
    path.write_text(body)


def write_nc(path: pathlib.Path, date: str, with_extra: bool) -> None:
    ds = xr.Dataset(
        {
            "lat": ("time", np.array([10.0, 10.1], "float32")),
            "Temp": ("time", np.array([280.0, np.nan], "float32")),
            "SMPS": (("time", "SMPS_Bin"), np.ones((2, 3), "float32")),
        },
        coords={"time": [0.5, 1.5], "SMPS_Bin": np.array([10.0, 20.0, 30.0], "float32")},
    )
    if with_extra:
        ds["Extra"] = ("time", np.array([1.0, 2.0], "float32"))
    ds["time"].attrs["units"] = f"seconds since {date} 00:00:00"
    ds["Temp"].attrs.update({"units": "K", "_FillValue": np.float32(-9999)})
    ds.to_netcdf(path)


def test_icartt_parser_names_columns_and_masks_fill(tmp_path):
    path = tmp_path / "a.ict"
    write_ict(path)
    ds = cm.read_icartt(path)
    assert list(ds.data_vars) == ["Latitude_X", "Temp_X"]
    assert ds["time"].values[0] == np.datetime64("2020-02-14T00:00:00", "ns")
    assert np.isnan(ds["Temp_X"].values[0]) and ds["Temp_X"].values[1] == 5.5
    assert ds["Temp_X"].attrs["units"] == "degC"


def test_netcdf_keeps_bin_axes_and_decodes_time(tmp_path):
    path = tmp_path / "a.nc"
    write_nc(path, "2019-08-24", with_extra=False)
    ds = cm.read_netcdf(path)
    assert ds.sizes == {"time": 2, "SMPS_Bin": 3}
    assert ds["time"].values[0] == np.datetime64("2019-08-24T00:00:00.5", "ns")
    assert float(ds["SMPS_Bin"][1]) == 20.0


def test_flights_stack_with_nan_for_missing_instruments(tmp_path):
    first, second = tmp_path / "f1.nc", tmp_path / "f2.nc"
    write_nc(first, "2019-08-24", with_extra=True)
    write_nc(second, "2019-08-26", with_extra=False)
    stacked = cm.union_concat([cm.read_netcdf(first), cm.read_netcdf(second)])
    assert stacked.sizes["time"] == 4
    assert stacked["Extra"].values[:2].tolist() == [1.0, 2.0]
    assert np.isnan(stacked["Extra"].values[2:]).all()


def test_latest_revision_per_flight_is_chosen():
    provider = cm.Camp2exP3bProvider()
    entries = [
        {"title": "CAMP2Ex-mrg01-P3B-NC_merge_20190824_R2.nc"},
        {"title": "CAMP2Ex-mrg01-P3B-NC_merge_20190824_R3.nc"},
        {"title": "CAMP2Ex-mrg01-P3B-NC_merge_20190826_R1.nc"},
        {"title": "CAMP2Ex-mrg10-P3B-NC_merge_20190826_R9.nc"},
    ]
    chosen = [(d, r) for d, r, _ in provider.latest_flights(entries)]
    assert chosen == [("20190824", 3), ("20190826", 1)]


def test_campaign_is_one_partition_written_in_time_order(tmp_path, local_config):
    provider = cm.Camp2exP3bProvider()
    files = []
    for date, extra in (("20190826", False), ("20190824", True)):
        path = tmp_path / f"CAMP2Ex-mrg01-P3B-NC_merge_{date}_R3.nc"
        write_nc(path, f"{date[:4]}-{date[4:6]}-{date[6:]}", extra)
        files.append(str(path))
    ds = provider.process(files, pd.Timestamp(provider.first_day))
    assert (np.diff(ds["time"].values.astype("int64")) >= 0).all()
    assert list(ds["flight_date"].values[[0, -1]]) == ["20190824", "20190826"]
    assert ds.attrs["doi"] == "10.5067/Airborne/CAMP2Ex_Merge_Data_1"
    assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)


def test_bin_axes_of_different_lengths_are_padded(tmp_path):
    parts = []
    for bins in (3, 5):
        ds = xr.Dataset(
            {"Size": (("time", "Bin"), np.ones((2, bins), "float32"))},
            coords={"time": pd.date_range("2019-08-24", periods=2, freq="s"), "Bin": np.arange(bins)},
        )
        parts.append(ds)
    stacked = cm.union_concat(parts)
    assert stacked["Size"].shape == (4, 5)
    assert np.isnan(stacked["Size"].values[:2, 3:]).all()
    assert "Bin" not in stacked.coords


def test_bin_axes_with_different_values_are_refused():
    parts = [
        xr.Dataset(
            {"Size": (("time", "Bin"), np.ones((2, 3), "float32"))},
            coords={"time": pd.date_range("2019-08-24", periods=2, freq="s"), "Bin": values},
        )
        for values in (np.array([1.0, 2.0, 3.0]), np.array([1.0, 2.0, 4.0]))
    ]
    with pytest.raises(ValueError, match="different values"):
        cm.union_concat(parts)


def test_netcdf_masks_default_fill_and_missing_value_codes(tmp_path):
    path = tmp_path / "a.nc"
    ds = xr.Dataset(
        {"T": ("time", np.array([280.0, 9.969209968386869e36, -9999.0, -999.0, -7777.0, 5.0]))},
        coords={"time": np.arange(6.0)},
    )
    ds["time"].attrs["units"] = "seconds since 2019-08-24 00:00:00"
    ds["T"].attrs["missing_value"] = np.array([-9999.0, -7777.0, -8888.0])
    ds["T"].encoding["_FillValue"] = None
    ds.to_netcdf(path)
    out = cm.read_netcdf(path)["T"].values
    assert np.isnan(out).tolist() == [False, True, True, True, True, False]


def test_icartt_applies_scale_factors_and_times_past_a_day(tmp_path):
    text = ICARTT.format(nlhead=19).replace("1, 1, 1\n", "1, 1, 0.5\n", 1)
    text = text.replace("0, 1, 40.0, -999999", "86400, 86401, 40.0, -999").replace(
        "1, 2, 40.1, 5.5", "86401, 86402, 40.1, 5.5"
    )
    path = tmp_path / "a.ict"
    path.write_text(text)
    ds = cm.read_icartt(path)
    assert ds["time"].values[0] == np.datetime64("2020-02-15T00:00:00", "ns")
    assert np.isnan(ds["Temp_X"].values[0])
    assert ds["Temp_X"].values[1] == 2.75


def test_the_data_link_is_the_one_named_like_the_granule():
    entry = {
        "title": "a_R1.nc",
        "links": [
            {"href": f"{cm.HOST}/asdc-prod-protected/x/readme.pdf"},
            {"href": f"{cm.HOST}/asdc-prod-protected/x/a_R1.nc"},
        ],
    }
    assert cm.data_link(entry).endswith("/a_R1.nc")
    with pytest.raises(ValueError):
        cm.data_link({"title": "b.nc", "links": entry["links"]})


def test_limit_of_detection_flags_are_masked_and_counted(tmp_path):
    text = ICARTT.format(nlhead=19).replace("0, 1, 40.0, -999999", "0, 1, 40.0, -7777").replace(
        "1, 2, 40.1, 5.5", "1, 2, 40.1, -8888"
    )
    path = tmp_path / "a.ict"
    path.write_text(text)
    ds = cm.read_icartt(path)
    assert np.isnan(ds["Temp_X"].values[:2]).all() and ds["Temp_X"].values[2] == 5.6
    assert ds["Temp_X"].attrs["n_above_ulod"] == 1 and ds["Temp_X"].attrs["n_below_lod"] == 1
    assert "n_above_ulod" not in ds["Latitude_X"].attrs


def test_netcdf_flags_are_masked_even_if_undeclared_and_counts_add_up(tmp_path):
    provider = cm.Camp2exP3bProvider()
    files = []
    for date in ("20190824", "20190826"):
        path = tmp_path / f"CAMP2Ex-mrg01-P3B-NC_merge_{date}_R1.nc"
        ds = xr.Dataset(
            {"T": ("time", np.array([1.0, -7777.0, -8888.0, 2.0]))}, coords={"time": np.arange(4.0)}
        )
        ds["time"].attrs["units"] = f"seconds since {date[:4]}-{date[4:6]}-{date[6:]} 00:00:00"
        ds.to_netcdf(path)
        files.append(str(path))
    out = provider.process(files, pd.Timestamp(provider.first_day))
    assert int(np.isnan(out["T"].values).sum()) == 4
    assert out["T"].attrs["n_above_ulod"] == 2 and out["T"].attrs["n_below_lod"] == 2


def test_rows_carry_the_flight_id_and_revision(tmp_path):
    provider = cm.Camp2exP3bProvider()
    path = tmp_path / "CAMP2Ex-mrg01-P3B-NC_merge_20190824_R3.nc"
    write_nc(path, "2019-08-24", with_extra=False)
    out = provider.process([str(path)], pd.Timestamp(provider.first_day))
    assert set(out["flight_id"].values) == {"CAMP2Ex-mrg01-P3B-NC_merge_20190824"}
    assert set(out["revision"].values) == {3}


def test_latest_revision_is_by_file_stem_not_by_date():
    class Loose(cm.Camp2exP3bProvider):
        pattern = cm.re.compile(r"(?:CAMP2Ex-mrg01-P3B-NC_merge_|OTHER_)(?P<date>\d{8})_R(?P<revision>\d+)\.nc$")

    entries = [
        {"title": "CAMP2Ex-mrg01-P3B-NC_merge_20190824_R1.nc"},
        {"title": "CAMP2Ex-mrg01-P3B-NC_merge_20190824_R2.nc"},
        {"title": "OTHER_20190824_R5.nc"},
    ]
    chosen = {e["title"] for _, _, e in Loose().latest_flights(entries)}
    assert chosen == {"CAMP2Ex-mrg01-P3B-NC_merge_20190824_R2.nc", "OTHER_20190824_R5.nc"}

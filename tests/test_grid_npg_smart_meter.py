"""Northern Powergrid smart-meter exports: parsing, dense layout, month groups, offline."""

from __future__ import annotations

import io
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.grid import npg_smart_meter as npg

FEEDER_HEADER = (
    '"dataset_id","dno_name","dno_alias","secondary_substation_id","secondary_substation_name",'
    '"lv_feeder_id","lv_feeder_name","substation_geo_location","aggregated_device_count_active",'
    '"primary_consumption_active_import","secondary_consumption_active_import",'
    '"total_consumption_active_import","aggregated_device_count_reactive",'
    '"total_consumption_reactive_import","data_collection_log_timestamp","insert_time",'
    '"last_modified_time"\n'
)
SUBSTATION_HEADER = (
    '"dataset_id","dno_name","dno_alias","secondary_substation_id","secondary_substation_name",'
    '"substation_geo_location","aggregated_device_count_active",'
    '"primary_consumption_active_import","secondary_consumption_active_import",'
    '"total_consumption_active_import","aggregated_device_count_reactive",'
    '"total_consumption_reactive_import","data_collection_log_timestamp","insert_time",'
    '"last_modified_time"\n'
)


def feeder_row(sub, feeder, stamp, count="12", total="4168", reactive="92"):
    return (
        f'"X","Northern Powergrid","NPg","{sub}","ABBEY","{feeder}","{feeder}","55.0222,-1.42855",'
        f'"{count}","{total}","NA","{total}","21","{reactive}","{stamp}","t","t"\n'
    )


def make_zip(text: str, name: str = "NPg_Feeder_July2025.csv") -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name, text)
    return buffer.getvalue()


def feeder_zip() -> bytes:
    rows = [
        feeder_row("1", "A", "01/07/2025"),
        feeder_row("1", "A", "01/07/2025 00:30:00", total="2518"),
        feeder_row("1", "B", "01/07/2025 00:30:00", count="", total=""),
        feeder_row("2", "A", "31/07/2025 23:30:00", total="7"),
    ]
    return make_zip(FEEDER_HEADER + "".join(rows))


def test_urls_and_time_parsing():
    assert npg.export_url("feeder", pd.Timestamp("2025-07-15")).endswith(
        "/alternative_exports/npg_feeder_july2025_zip"
    )
    times = npg.parse_time(pd.Series(["01/07/2025", "01/07/2025 00:30:00"]))
    assert list(times) == [pd.Timestamp("2025-07-01 00:00"), pd.Timestamp("2025-07-01 00:30")]
    mixed = npg.parse_time(pd.Series(["2023-11-01 00:00:00.000", "2023-11-01 00:30:00"]))
    assert list(mixed) == [pd.Timestamp("2023-11-01 00:00"), pd.Timestamp("2023-11-01 00:30")]
    with pytest.raises(ValueError):
        npg.parse_time(pd.Series(["yesterday"]))


def test_dense_layout_na_and_attrs(tmp_path):
    path = tmp_path / "f.zip"
    path.write_bytes(feeder_zip())
    ds = npg.to_dataset(npg.read_csv(path, "feeder"), "feeder", pd.Timestamp("2025-07-01"))
    assert ds.sizes == {"time": 1488, "feeder": 3}
    assert list(ds["feeder_id"].values) == ["A", "B", "A"]
    assert list(ds["substation_id"].values) == ["1", "1", "2"]
    total = ds["total_active_import_wh"]
    assert float(total.isel(time=0, feeder=0)) == 4168.0
    assert float(total.isel(time=1, feeder=0)) == 2518.0
    assert np.isnan(float(total.isel(time=1, feeder=1)))  # fewer than five meters
    assert np.isnan(float(total.isel(time=5, feeder=0)))  # absent from the file
    assert float(total.isel(time=-1, feeder=2)) == 7.0
    assert np.isnan(ds["secondary_active_import_wh"].values).all()
    assert float(ds["latitude"].values[0]) == pytest.approx(55.0222)
    assert ds.attrs["license"] == "Northern Powergrid Open Data Licence v1.0"
    assert ds.attrs["attribution"] == "Supported by Northern Powergrid Open Data"
    assert "not netted" in ds.attrs["generation_netting"]
    assert "2026-12-28" in ds.attrs["license_note"]


def test_repeated_unit_times_are_dropped_and_out_of_month_rows_raise(tmp_path):
    dup = tmp_path / "d.zip"
    rows = feeder_row("1", "A", "01/07/2025") * 2 + feeder_row("1", "B", "01/07/2025")
    dup.write_bytes(make_zip(FEEDER_HEADER + rows))
    ds = npg.to_dataset(npg.read_csv(dup, "feeder"), "feeder", pd.Timestamp("2025-07-01"))
    assert ds.attrs["ambiguous_rows_dropped"] == 2
    assert ds.sizes["feeder"] == 1 and list(ds["feeder_id"].values) == ["B"]
    out = tmp_path / "o.zip"
    out.write_bytes(make_zip(FEEDER_HEADER + feeder_row("1", "A", "01/08/2025")))
    with pytest.raises(ValueError, match="outside"):
        npg.to_dataset(npg.read_csv(out, "feeder"), "feeder", pd.Timestamp("2025-07-01"))


def test_substation_level(tmp_path):
    row = (
        '"X","Northern Powergrid","NPg","9","ABBEY","55.0,-1.4","","","NA","","18","30",'
        '"01/07/2025","t","t"\n'
    )
    path = tmp_path / "s.zip"
    path.write_bytes(make_zip(SUBSTATION_HEADER + row, "NPg_Substation_July2025.csv"))
    ds = npg.to_dataset(npg.read_csv(path, "substation"), "substation", pd.Timestamp("2025-07-01"))
    assert ds.sizes == {"time": 1488, "substation": 1}
    assert float(ds["total_reactive_import_varh"].isel(time=0, substation=0)) == 30.0
    assert np.isnan(float(ds["total_active_import_wh"].isel(time=0, substation=0)))


def test_month_groups_round_trip_and_unpublished(local_config, monkeypatch):
    served = {npg.export_url("feeder", pd.Timestamp("2025-07-01")): feeder_zip()}

    def get_file(url, dest, timeout=0):
        if url not in served:
            raise FileNotFoundError(url)
        dest.write_bytes(served[url])
        return dest

    monkeypatch.setattr(npg, "get_file", get_file)
    provider = npg.NpgSmartMeterProvider(level="feeder")
    assert provider.run_partition(pd.Timestamp("2025-07-01")) is True
    assert provider.run_partition(pd.Timestamp("2025-07-01")) is False
    assert provider.run_partition(pd.Timestamp("2025-08-01")) is False
    assert provider.run_partition(pd.Timestamp("2023-10-01")) is False
    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        group="feeder/202507",
        consolidated=False,
    )
    assert ds.sizes["time"] == 1488 and ds.attrs["level"] == "feeder"
    assert pd.Timestamp("2025-08-01") in provider.missing_timesteps([pd.Timestamp("2025-08-01")])
    with pytest.raises(ValueError):
        npg.NpgSmartMeterProvider(level="gsp")


def test_header_case_differs_between_months(tmp_path):
    header = FEEDER_HEADER.replace("data_collection_log_timestamp", "data_Collection_Log_timestamp")
    path = tmp_path / "c.zip"
    path.write_bytes(
        make_zip(header.replace("insert_time", "Insert_time") + feeder_row("1", "A", "01/07/2025"))
    )
    ds = npg.to_dataset(npg.read_csv(path, "feeder"), "feeder", pd.Timestamp("2025-07-01"))
    assert float(ds["total_active_import_wh"].isel(time=0, feeder=0)) == 4168.0


def month_zip(stamps, count="12", total="4168"):
    rows = [feeder_row("1", "A", stamp, count=count, total=total) for stamp in stamps]
    return make_zip(FEEDER_HEADER + "".join(rows))


def stored_month(provider):
    return xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        group="feeder/202507",
        consolidated=False,
    ).load()


def run_with(provider, monkeypatch, payload):
    def get_file(url, dest, timeout=0):
        dest.write_bytes(payload)
        return dest

    monkeypatch.setattr(npg, "get_file", get_file)
    return provider.run_partition(pd.Timestamp("2025-07-01"))


def test_masks_values_below_five_meters(tmp_path):
    path = tmp_path / "m.zip"
    path.write_bytes(make_zip(FEEDER_HEADER + feeder_row("1", "A", "01/07/2025", count="4")))
    ds = npg.to_dataset(npg.read_csv(path, "feeder"), "feeder", pd.Timestamp("2025-07-01"))
    assert float(ds["device_count_active"].isel(time=0, feeder=0)) == 4.0
    assert np.isnan(float(ds["total_active_import_wh"].isel(time=0, feeder=0)))
    assert ds.attrs["masked_below_five_meters"] == 2


def test_gaps_are_filled_in_place_with_time_unchanged(local_config, monkeypatch):
    start = "01/07/2025"
    provider = npg.NpgSmartMeterProvider(level="feeder")
    first = ["01/07/2025 00:30:00", "01/07/2025 01:00:00", "31/07/2025 23:30:00"]
    assert run_with(provider, monkeypatch, month_zip(first, total="100")) is True
    before = stored_month(provider)
    times = before["time"].values
    assert len(times) == 1488
    assert provider.missing_timesteps([pd.Timestamp("2025-07-01")]) != []
    # the start gap (step 0) and a mid gap (step 10) arrive; stored steps now carry other values
    later = [start, "01/07/2025 05:00:00", *first]
    assert run_with(provider, monkeypatch, month_zip(later, total="999")) is True
    after = stored_month(provider)
    assert np.array_equal(after["time"].values, times)
    assert (np.diff(after["time"].values.astype("int64")) > 0).all()
    total = after["total_active_import_wh"].isel(feeder=0).values
    assert total[0] == 999.0 and total[10] == 999.0
    assert total[1] == 100.0 and total[2] == 100.0 and total[-1] == 100.0
    assert int(np.isfinite(total).sum()) == 5
    assert run_with(provider, monkeypatch, month_zip(later, total="999")) is False

"""Offline tests for the uk_pv reader: a tiny synthetic tree laid out like the Hub repo."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.observations import uk_pv


def write_month(root, resolution, year, month, rows):
    """Write one month's Parquet file in the layout and dtypes of the Hub repo."""
    d = root / resolution / f"year={year}" / f"month={month:02d}"
    d.mkdir(parents=True)
    frame = pd.DataFrame(rows, columns=["ss_id", "datetime_GMT", "generation_Wh"])
    frame["ss_id"] = frame["ss_id"].astype("int32")
    frame["datetime_GMT"] = pd.to_datetime(frame["datetime_GMT"], utc=True).astype(
        "datetime64[ns, UTC]"
    )
    frame["generation_Wh"] = frame["generation_Wh"].astype("float32")
    frame.to_parquet(d / "data.parquet")


@pytest.fixture
def tree(tmp_path):
    """A synthetic repo with two months of 30-minute data, one of 5-minute, and the CSVs."""
    t = pd.date_range("2020-06-01 00:30", periods=6, freq="30min")
    rows = [(sid, ti, 100.0 * sid + k) for sid in (1, 2) for k, ti in enumerate(t)]
    write_month(tmp_path, "30_minutely", 2020, 6, rows)
    write_month(tmp_path, "30_minutely", 2020, 7, [(1, "2020-07-01 00:30", 7.0)])
    write_month(tmp_path, "5_minutely", 2020, 6, [(1, "2020-06-01 00:05", 5.0)])
    pd.DataFrame(
        {
            "ss_id": [1, 2],
            "start_datetime_GMT": ["2020-06-01T00:30:00Z"] * 2,
            "end_datetime_GMT": ["2020-07-01T00:30:00Z"] * 2,
            "latitude_rounded": [51.5, 53.0],
            "longitude_rounded": [-1.0, -2.5],
            "orientation": [180.0, 90.0],
            "tilt": [30.0, 40.0],
            "kWp": [3.5, 2.0],
        }
    ).to_csv(tmp_path / "metadata.csv", index=False)
    (tmp_path / "bad_data.csv").write_text(
        "ss_id,start_datetime_GMT,end_datetime_GMT,reason\n"
        "1,2020-06-01T01:00:00Z,2020-06-01T01:30:00Z,\n"
        "2,2020-06-01T02:00:00Z,,drops to zero\n"
    )
    return str(tmp_path)


def test_bad_data_parsed_with_open_end(tree):
    """Bad data parsed with open end."""
    bad = uk_pv.bad_data(root=tree)
    assert list(bad["ss_id"]) == [1, 2]
    assert bad["end"].isna().tolist() == [False, True]
    assert bad["start"].iloc[0] == pd.Timestamp("2020-06-01 01:00")


def test_read_masks_bad_periods_inclusive_and_open_ended(tree):
    """Read masks bad periods inclusive and open ended."""
    df = uk_pv.read("30_minutely", "2020-06-01", "2020-06-02", root=tree)
    one = df[df.ss_id == 1]["datetime_GMT"]
    assert pd.Timestamp("2020-06-01 01:00") not in set(one)
    assert pd.Timestamp("2020-06-01 01:30") not in set(one)
    assert pd.Timestamp("2020-06-01 00:30") in set(one)
    assert pd.Timestamp("2020-06-01 02:00") in set(one)
    two = df[df.ss_id == 2]["datetime_GMT"]
    assert two.max() == pd.Timestamp("2020-06-01 01:30")
    raw = uk_pv.read("30_minutely", "2020-06-01", "2020-06-02", mask_bad=False, root=tree)
    assert len(raw) == 12 and len(df) == 12 - 2 - 3


def test_read_prunes_months_and_filters_ids_and_time(tree):
    """Read prunes months and filters ids and time."""
    assert len(uk_pv.partitions("30_minutely", "2020-06-15", "2020-06-20", root=tree)) == 1
    assert len(uk_pv.partitions("30_minutely", root=tree)) == 2
    df = uk_pv.read(
        "30_minutely", "2020-06-01 01:00", "2020-07-02", ss_ids=[1], mask_bad=False, root=tree
    )
    assert set(df.ss_id) == {1}
    assert df["datetime_GMT"].min() == pd.Timestamp("2020-06-01 01:00")
    assert df["datetime_GMT"].max() == pd.Timestamp("2020-07-01 00:30")
    assert df["datetime_GMT"].dt.tz is None
    assert df["generation_Wh"].dtype == np.float32


def test_read_empty_and_bad_resolution(tree):
    """Read empty and bad resolution."""
    assert uk_pv.read("30_minutely", "2019-01-01", "2019-02-01", root=tree).empty
    assert uk_pv.read("30_minutely", "2020-06-01", "2020-06-02", ss_ids=[99], root=tree).empty
    with pytest.raises(ValueError):
        uk_pv.read("hourly", root=tree)


def test_to_dataset_units_power_and_metadata(tree):
    """To dataset units power and metadata."""
    df = uk_pv.read("30_minutely", "2020-06-01", "2020-06-02", mask_bad=False, root=tree)
    ds = uk_pv.to_dataset(df, uk_pv.metadata(root=tree))
    assert ds.generation_Wh.dims == ("time", "ss_id")
    assert ds.generation_Wh.sel(ss_id=2, time="2020-06-01 01:00").item() == 201.0
    assert ds.power_W.sel(ss_id=2, time="2020-06-01 01:00").item() == 402.0
    assert ds.kWp.sel(ss_id=1).item() == 3.5
    assert ds.latitude.sel(ss_id=2).item() == 53.0
    assert ds.attrs["license"] == "CC BY 4.0" and "10.57967/hf/0878" in ds.attrs["citation"]
    five = uk_pv.read("5_minutely", root=tree)
    assert uk_pv.to_dataset(five, resolution="5_minutely").power_W.item() == 60.0
    assert ds.generation_Wh.attrs["units"] == "Wh"


def test_metadata_times_are_naive_utc(tree):
    """Metadata times are naive utc."""
    meta = uk_pv.metadata(root=tree)
    assert meta.loc[1, "kWp"] == 3.5
    assert meta["start_datetime_GMT"].dt.tz is None

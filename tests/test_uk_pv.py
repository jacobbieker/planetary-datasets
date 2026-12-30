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
    ds = uk_pv.to_dataset(df, uk_pv.metadata(root=tree), resolution="30_minutely")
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


class FakeFs:
    """Minimal fsspec-like filesystem for the non-local branch."""

    def __init__(self, listing=(), error=None):
        """Create with a fixed listing, or an error to raise on every call."""
        self.listing = list(listing)
        self.error = error

    def find(self, path):
        """Return the fixed listing, or raise."""
        if self.error:
            raise self.error
        return self.listing

    def cat_file(self, path):
        """Raise the configured error."""
        raise self.error


def test_empty_listing_raises_with_guidance():
    """An empty Hub listing means no access, not no data."""
    with pytest.raises(uk_pv.HubAccessError, match="hf auth login"):
        uk_pv.partitions("30_minutely", fs=FakeFs())


def test_gated_and_forbidden_errors_are_translated():
    """GatedRepoError and 401/403 become guidance; other errors pass through."""
    import httpx
    from huggingface_hub.errors import GatedRepoError, HfHubHTTPError

    request = httpx.Request("GET", "https://huggingface.co/x")
    for status in (401, 403):
        err = HfHubHTTPError("denied", response=httpx.Response(status, request=request))
        with pytest.raises(uk_pv.HubAccessError, match="terms"):
            uk_pv.partitions("30_minutely", fs=FakeFs(error=err))
    gated = GatedRepoError("gated", response=httpx.Response(403, request=request))
    with pytest.raises(uk_pv.HubAccessError):
        uk_pv.metadata(fs=FakeFs(error=gated))
    with pytest.raises(RuntimeError):
        uk_pv.partitions("30_minutely", fs=FakeFs(error=RuntimeError("boom")))


def test_fake_fs_listing_prunes_months():
    """The fsspec ``find`` branch filters by month path."""
    names = [f"r/30_minutely/year=2020/month={m:02d}/data.parquet" for m in (4, 5, 6, 7)]
    got = uk_pv.partitions("30_minutely", "2020-06-10", "2020-06-20", root="r", fs=FakeFs(names))
    assert [g.split("/")[-2] for g in got] == ["month=05", "month=06"]


def test_midnight_on_the_first_is_found_in_previous_month_file(tmp_path):
    """A 00:00 stamp on the 1st stored in the previous month's file is not missed."""
    write_month(
        tmp_path,
        "30_minutely",
        2020,
        5,
        [(1, "2020-05-31 23:30", 1.0), (1, "2020-06-01 00:00", 2.0)],
    )
    write_month(tmp_path, "30_minutely", 2020, 6, [(1, "2020-06-01 00:30", 3.0)])
    (tmp_path / "bad_data.csv").write_text("ss_id,start_datetime_GMT,end_datetime_GMT,reason\n")
    df = uk_pv.read("30_minutely", "2020-06-01", "2020-06-01 00:30", root=str(tmp_path))
    assert df["generation_Wh"].tolist() == [2.0, 3.0]


def test_naive_timestamp_files_are_handled(tmp_path):
    """Files with tz-naive datetime_GMT filter and come back as naive UTC."""
    d = tmp_path / "30_minutely" / "year=2020" / "month=06"
    d.mkdir(parents=True)
    pd.DataFrame(
        {
            "ss_id": np.array([1, 1], dtype="int32"),
            "datetime_GMT": pd.to_datetime(["2020-06-01 00:30", "2020-06-01 01:00"]),
            "generation_Wh": np.array([1.0, 2.0], dtype="float32"),
        }
    ).to_parquet(d / "data.parquet")
    (tmp_path / "bad_data.csv").write_text("ss_id,start_datetime_GMT,end_datetime_GMT,reason\n")
    df = uk_pv.read("30_minutely", "2020-06-01 01:00", root=str(tmp_path))
    assert df["generation_Wh"].tolist() == [2.0]


def test_five_minute_caveat_and_resolution_check(tree):
    """5-minute power carries the caveat and no period-mean claim; resolution is validated."""
    five = uk_pv.to_dataset(uk_pv.read("5_minutely", root=tree), resolution="5_minutely")
    assert "instantaneous" in five.power_W.attrs["comment"]
    assert "instantaneous" in five.attrs["caveat"]
    assert "cell_methods" not in five.generation_Wh.attrs
    thirty = uk_pv.to_dataset(
        uk_pv.read("30_minutely", "2020-06-01", "2020-06-02", mask_bad=False, root=tree),
        resolution="30_minutely",
    )
    assert thirty.generation_Wh.attrs["cell_methods"] == "time: sum (interval: end of period)"
    assert thirty.power_W.attrs["long_name"] == "mean AC power over the period ending at time"
    thirty = uk_pv.read("30_minutely", "2020-06-01", "2020-06-02", mask_bad=False, root=tree)
    with pytest.raises(ValueError, match="spacing"):
        uk_pv.to_dataset(thirty, resolution="5_minutely")
    with pytest.raises(TypeError):
        uk_pv.to_dataset(thirty)


def test_duplicates_keep_last(tree):
    """Duplicate (ss_id, time) rows do not break the pivot; the last one wins."""
    df = uk_pv.read(
        "30_minutely", "2020-06-01", "2020-06-02", ss_ids=[1], mask_bad=False, root=tree
    )
    dup = pd.concat([df, df.assign(generation_Wh=-5.0).iloc[:1]])
    ds = uk_pv.to_dataset(dup, resolution="30_minutely")
    assert ds.generation_Wh.sel(ss_id=1, time=df["datetime_GMT"].iloc[0]).item() == -5.0


def test_apply_bad_data_inclusive_bounds_and_requested_systems_only():
    """Start and end are inclusive, an open end runs on, other systems are untouched."""
    t = pd.date_range("2020-01-01", periods=5, freq="30min")
    frame = pd.DataFrame(
        {
            "ss_id": np.repeat([1, 2], 5).astype("int32"),
            "datetime_GMT": list(t) * 2,
            "generation_Wh": np.arange(10, dtype="float32"),
        }
    )
    bad = pd.DataFrame(
        {
            "ss_id": [1, 2, 3],
            "start": [t[1], t[3], t[0]],
            "end": [t[2], pd.NaT, t[4]],
            "reason": ["", "", ""],
        }
    )
    out = uk_pv.apply_bad_data(frame, bad)
    assert out[out.ss_id == 1]["datetime_GMT"].tolist() == [t[0], t[3], t[4]]
    assert out[out.ss_id == 2]["datetime_GMT"].tolist() == list(t[:3])
    only_one = uk_pv.apply_bad_data(frame[frame.ss_id == 1], bad)
    assert len(only_one) == 3
    assert len(uk_pv.apply_bad_data(frame, bad.iloc[:0])) == 10


def test_local_empty_listing_has_no_hub_guidance(tmp_path):
    """A local root with nothing in it does not suggest logging in to the Hub."""
    with pytest.raises(uk_pv.HubAccessError) as info:
        uk_pv.partitions("30_minutely", root=str(tmp_path))
    assert "hf auth login" not in str(info.value)


def test_drop_implausible_is_opt_in(tree):
    """Negative values and rows above kWp * 750 are dropped only on request."""
    frame = pd.DataFrame(
        {
            "ss_id": [1, 1, 1, 9],
            "datetime_GMT": pd.to_datetime(["2020-06-01"] * 4),
            "generation_Wh": np.array([100.0, -1.0, 3.5 * 750 + 1, 5000.0], dtype="float32"),
        }
    )
    out = uk_pv.drop_implausible(frame, uk_pv.metadata(root=tree))
    assert out["generation_Wh"].tolist() == [100.0, 5000.0]
    nan = frame.assign(generation_Wh=np.float32("nan"))
    assert len(uk_pv.drop_implausible(nan, uk_pv.metadata(root=tree))) == 4


def test_missing_local_root_raises_without_hub_guidance(tmp_path):
    """A local root that does not exist is an empty listing, with no Hub login advice."""
    with pytest.raises(uk_pv.HubAccessError) as info:
        uk_pv.partitions("30_minutely", root=str(tmp_path / "absent"))
    assert "hf auth login" not in str(info.value)


MIN = uk_pv.MIN_SYSTEMS_FLOOR


def _agg_inputs(n_systems=MIN, lat=51.5, lon=-1.2, n_times=2, first_id=1):
    times = pd.date_range("2020-06-01 00:30", periods=n_times, freq="30min")
    ids = list(range(first_id, first_id + n_systems))
    meta = pd.DataFrame(
        {"latitude_rounded": lat, "longitude_rounded": lon, "kWp": 2.0},
        index=pd.Index(ids, name="ss_id", dtype="int32"),
    )
    frame = pd.DataFrame(
        [(i, t, 100.0) for i in ids for t in times],
        columns=["ss_id", "datetime_GMT", "generation_Wh"],
    )
    frame["ss_id"] = frame["ss_id"].astype("int32")
    return frame, meta


def test_aggregate_yield_and_no_ids_anywhere():
    """Yield is right and no id, count or capacity appears in variables, coords or attrs."""
    frame, meta = _agg_inputs()
    out = uk_pv.aggregate(frame, meta)
    assert list(out.data_vars) == ["yield_Wh_per_kWp"]
    assert set(out.coords) == {"time", "cell_lat", "cell_lon"}
    assert out["yield_Wh_per_kWp"].values.tolist() == [[50.0], [50.0]]
    assert float(out["cell_lat"][0]) == 51.0 and float(out["cell_lon"][0]) == -2.0
    assert "ss_id" not in str(out) and "ss_id" not in " ".join(map(str, out.attrs.values()))


def test_aggregate_boundary_per_time_and_cell():
    """Exactly min systems is kept; one fewer at a timestamp, or in a cell, is dropped."""
    frame, meta = _agg_inputs(MIN)
    last = frame["datetime_GMT"].max()
    frame = frame[~((frame["datetime_GMT"] == last) & (frame["ss_id"] == 1))]
    out = uk_pv.aggregate(frame, meta)
    assert out.sizes["time"] == 1 and out["time"].values[0] == frame["datetime_GMT"].min()
    assert np.isfinite(out["yield_Wh_per_kWp"].values[0, 0])
    small, small_meta = _agg_inputs(MIN - 1)
    assert uk_pv.aggregate(small, small_meta).sizes["cell"] == 0


def test_aggregate_floor_and_arguments():
    """min_systems below the floor and bad arguments raise."""
    frame, meta = _agg_inputs()
    with pytest.raises(ValueError):
        uk_pv.aggregate(frame, meta, min_systems=MIN - 1)
    with pytest.raises(ValueError):
        uk_pv.aggregate(frame, meta, resolution="hourly")
    with pytest.raises(ValueError):
        uk_pv.aggregate(frame, meta, cell_degrees=0)


def test_aggregate_drops_nan_duplicates_bad_capacity_and_implausible():
    """NaN, duplicate, kWp <= 0 and implausible rows do not count towards the minimum."""
    frame, meta = _agg_inputs(MIN)
    extra_meta = pd.DataFrame(
        {"latitude_rounded": 51.5, "longitude_rounded": -1.2, "kWp": [0.0, -1.0]},
        index=pd.Index([900, 901], name="ss_id", dtype="int32"),
    )
    meta = pd.concat([meta, extra_meta])
    t0 = frame["datetime_GMT"].iloc[0]
    extra = pd.DataFrame(
        {"ss_id": np.array([900, 901, 1], "int32"), "datetime_GMT": t0, "generation_Wh": 5.0}
    )
    frame = pd.concat([frame, extra])
    frame.loc[(frame["ss_id"] == 2) & (frame["datetime_GMT"] == t0), "generation_Wh"] = np.nan
    out = uk_pv.aggregate(frame, meta)
    assert out.sizes["time"] == 1 and out["time"].values[0] == frame["datetime_GMT"].max()
    assert np.isfinite(out["yield_Wh_per_kWp"].values[0, 0])
    huge, huge_meta = _agg_inputs(MIN)
    huge.loc[huge["ss_id"] == 1, "generation_Wh"] = 1e6
    assert uk_pv.aggregate(huge, huge_meta).sizes["cell"] == 0
    assert np.isfinite(uk_pv.aggregate(huge, huge_meta, clean=False)["yield_Wh_per_kWp"]).all()


def test_aggregate_fractional_cells_and_negative_longitude():
    """Cells use floor on an integer index, so negative and fractional sizes land correctly."""
    frame, meta = _agg_inputs(MIN, lat=55.97, lon=-3.19)
    out = uk_pv.aggregate(frame, meta, cell_degrees=0.25)
    assert float(out["cell_lat"][0]) == 55.75 and float(out["cell_lon"][0]) == -3.25


def test_aggregate_privacy_default_is_on_and_labelled():
    """The default output is labelled privacy on and has the yield variable only."""
    frame, meta = _agg_inputs()
    out = uk_pv.aggregate(frame, meta)
    assert out.attrs["privacy"] == "on" and list(out.data_vars) == ["yield_Wh_per_kWp"]


def test_aggregate_privacy_off_opt_out(caplog):
    """privacy=False allows min_systems down to 1, adds counts, capacity and energy, flags attrs."""
    from loguru import logger

    messages = []
    sink = logger.add(messages.append, level="INFO")
    try:
        frame, meta = _agg_inputs(3)
        out = uk_pv.aggregate(frame, meta, min_systems=1, privacy=False)
    finally:
        logger.remove(sink)
    assert out.attrs["privacy"] == "off" and any("privacy off" in str(m) for m in messages)
    assert out["n_systems"].values.tolist() == [[3.0], [3.0]]
    assert out["capacity_kWp"].values.tolist() == [[6.0], [6.0]]
    assert out["generation_Wh"].values.tolist() == [[300.0], [300.0]]
    assert out["yield_Wh_per_kWp"].values.tolist() == [[50.0], [50.0]]
    assert out.attrs["min_systems_per_cell_and_time"] == 1
    assert "license" in out.attrs and out.attrs["license"] == "CC BY 4.0"
    with pytest.raises(ValueError):
        uk_pv.aggregate(frame, meta, min_systems=0, privacy=False)
    with pytest.raises(ValueError):
        uk_pv.aggregate(frame, meta, min_systems=1)
    with pytest.raises(TypeError):
        uk_pv.aggregate(frame, meta, 1, False)


def test_aggregate_privacy_off_keeps_small_cells_only_with_min_one():
    """With privacy off, a cell below 20 systems appears; with min_systems=2 a lone one is cut."""
    frame, meta = _agg_inputs(1)
    assert uk_pv.aggregate(frame, meta, min_systems=1, privacy=False).sizes["cell"] == 1
    assert uk_pv.aggregate(frame, meta, min_systems=2, privacy=False).sizes["cell"] == 0


def test_to_dataset_is_labelled_privacy_off(tree):
    """Per-system datasets are labelled privacy off and carry the source licence."""
    frame = uk_pv.read("30_minutely", "2020-06-01", "2020-06-02", root=tree)
    ds = uk_pv.to_dataset(frame, uk_pv.metadata(tree), resolution="30_minutely")
    assert ds.attrs["privacy"] == "off" and ds.attrs["license"] == "CC BY 4.0"

"""Offline tests of the NNJA-AI Parquet row-group catalogue, on small fake Parquet files."""

import datetime as dt
import os

import icechunk
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import zarr
from fsspec.implementations.local import LocalFileSystem

from planetary_datasets.providers.virtualized import nnja_ai_catalogue as nc


class FakeGcs(LocalFileSystem):
    """Local filesystem that reports a GCS-like generation, size and MD5 and lists by prefix."""

    def _record(self, info: dict) -> dict:
        if info["type"] == "file":
            info = {**info, "generation": str(os.stat(info["name"]).st_mtime_ns), "md5Hash": "x"}
        return info

    def info(self, path, **kwargs):
        return self._record(super().info(path, **kwargs))

    def open(self, path, mode="rb", **kwargs):
        handle = super().open(path, mode, **kwargs)
        if "b" in mode:  # what a gcsfs file knows about the object it opened
            handle.details = self._record(LocalFileSystem.info(self, path))
        return handle

    def find(self, path, prefix="", detail=False, **kwargs):
        found = super().find(path, detail=True, **kwargs)
        found = {
            name: self._record(info)
            for name, info in found.items()
            if info["name"][len(path) :].lstrip("/").startswith(prefix)
        }
        return found if detail else sorted(found)


def write_day(root, version, dataset, day, hours, extra_column=False, seed=0):
    """Write one fake daily file of ``hours`` row groups; returns its path."""
    path = f"{root}/{version}/{dataset}/OBS_DATE={day}/f.parquet"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    rng = np.random.default_rng(seed)
    tables = []
    for hour in hours:
        n = 50
        stamp = pd.Timestamp(f"{day}T{hour:02d}:00:00") + pd.to_timedelta(
            np.sort(rng.integers(0, 3500, n)), unit="s"
        )
        data = {
            "OBS_TIMESTAMP": pa.array(stamp.to_numpy("datetime64[us]"), pa.timestamp("us", "UTC")),
            "LAT": rng.uniform(-60 + hour * 5, -50 + hour * 5, n),
            "LON": rng.uniform(-170 + hour * 10, -160 + hour * 10, n),
            "SAID": np.full(n, 224 + hour % 3, dtype="int32"),
            "VAL": rng.normal(size=n),
        }
        if extra_column:
            data["NEW"] = rng.normal(size=n)
        tables.append(pa.table(data))
    with pq.ParquetWriter(path, tables[0].schema) as writer:
        for table in tables:
            writer.write_table(table)
    return path


@pytest.fixture
def source(tmp_path):
    root = str(tmp_path / "data")
    for i, day in enumerate(["2025-03-01", "2025-03-02", "2025-03-03"]):
        write_day(root, "v1", "cris/crisf4/NC021206", day, [0, 6, 12, 18], seed=i)
    write_day(root, "v1", "conv/adpsfc/NC000001", "2025-03-01", [3], seed=9)
    return root


@pytest.fixture
def repo(tmp_path):
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "cat")))


def build(source, repo, **kwargs):
    return nc.refresh("v1", fs=FakeGcs(), repo=repo, root=source, **kwargs)


def test_parse_path_and_store_prefix():
    parsed = nc.parse_path(f"{nc.ROOT}/v2/conv/prepbufr/ADPSFC/OBS_DATE=2025-07-16/x.parquet")
    assert parsed == ("v2", "conv/prepbufr/ADPSFC", dt.date(2025, 7, 16))
    assert (
        nc.parse_path(f"{nc.ROOT}/v2/_sidecars/cris/crisf4/OBS_DATE=2025-07-16/x.parquet") is None
    )
    assert nc.parse_path(f"{nc.ROOT}/v1/cris/crisf4/NC021206/.pmetadata") is None
    assert nc.store_prefix("v1") == "bkr/obs/nnja_ai_v1_catalogue.icechunk"
    with pytest.raises(KeyError):
        nc.store_prefix("v1-preview")


def test_footer_statistics(source):
    path = write_day(source, "v1", "x/y/z", "2025-03-05", [0, 6])
    with open(path, "rb") as handle:
        footer = nc.read_footer(handle)
    assert [g["rg_index"] for g in footer.row_groups] == [0, 1]
    first = footer.row_groups[0]
    assert first["num_rows"] == 50
    assert first["time_min"] >= np.datetime64("2025-03-05T00:00", "us")
    assert first["time_max"] < np.datetime64("2025-03-05T01:00", "us")
    assert -60 <= first["lat_min"] < first["lat_max"] <= -50
    assert first["said_min"] == first["said_max"] == 224
    assert first["byte_offset"] >= 4 and first["byte_size"] > 0


def test_build_and_incremental_append(source, repo):
    reports = build(source, repo)
    by = {r.dataset: r for r in reports}
    assert by["cris/crisf4/NC021206"].new == 3 and by["cris/crisf4/NC021206"].row_groups == 12
    again = build(source, repo)
    assert all(r.new == 0 and r.rewritten == 0 for r in again)
    write_day(source, "v1", "cris/crisf4/NC021206", "2025-03-04", [0, 6])
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    assert len(cat.table("cris/crisf4/NC021206")) == 12
    again = build(source, repo, datasets=["cris/crisf4/NC021206"], start=dt.date(2025, 3, 3))
    assert again[0].new == 1 and again[0].unchanged == 1
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    assert len(cat.table("cris/crisf4/NC021206")) == 14
    assert cat.datasets() == ["conv/adpsfc/NC000001", "cris/crisf4/NC021206"]
    attrs = dict(__import__("zarr").open_group(cat.store, mode="r").attrs)
    assert attrs["license"] == "CC-BY-4.0" and "Brightband" in attrs["attribution"]


def test_select_matches_brute_force(source, repo):
    build(source, repo)
    fs = FakeGcs()
    cat = nc.Catalogue.open("v1", repo=repo, fs=fs)
    dataset = "cris/crisf4/NC021206"
    start, end = "2025-03-02T05:30", "2025-03-03T06:30"
    rows = cat.select(dataset, start, end)
    assert 0 < len(rows) < len(cat.table(dataset))
    full = cat.table(dataset)
    pieces = []
    for path, group in full.groupby("file_path"):
        table = pq.ParquetFile(path).read().to_pandas()
        pieces.append(table)
    brute = pd.concat(pieces)
    stamp = brute["OBS_TIMESTAMP"].dt.tz_convert("UTC").dt.tz_localize(None)
    brute = brute[(stamp >= pd.Timestamp(start)) & (stamp < pd.Timestamp(end))]
    got = cat.read(dataset, start, end).to_pandas()
    pd.testing.assert_frame_equal(
        got.sort_values("OBS_TIMESTAMP").reset_index(drop=True),
        brute.sort_values("OBS_TIMESTAMP").reset_index(drop=True),
    )
    # Pruning alone keeps every row group that holds a match, and the rest cannot.
    assert len(cat.read(dataset, start, end, exact=False)) >= len(got)


def test_bbox_platform_and_antimeridian(source, repo):
    build(source, repo)
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    dataset = "cris/crisf4/NC021206"
    table = cat.table(dataset)
    box = (-170.0, -60.0, -160.0, -50.0)
    sel = cat.select(dataset, bbox=box)
    assert set(sel["rg_index"]) == {0} and len(sel) == 3
    got = cat.read(dataset, bbox=box, platforms=[224])
    assert got.num_rows > 0
    assert pc_all(got["SAID"], 224)
    assert pc_all_between(got["LON"], -170, -160)
    wrapped = cat.select(dataset, bbox=(170.0, -90.0, -170.0, 90.0))
    assert (
        len(wrapped)
        == (table["lon_min"] <= -170).sum()
        + (table["lon_max"] >= 170).sum()
        - ((table["lon_min"] <= -170) & (table["lon_max"] >= 170)).sum()
    )
    assert len(cat.select(dataset, platforms=[999])) == 0


def pc_all(column, value):
    return set(column.to_pylist()) == {value}


def pc_all_between(column, low, high):
    values = column.to_numpy()
    return bool(((values >= low) & (values <= high)).all())


def test_unknown_statistics_are_kept():
    table = pd.DataFrame(
        {
            "time_min": np.array(["NaT", "2025-01-01"], dtype="datetime64[us]"),
            "time_max": np.array(["NaT", "2025-01-02"], dtype="datetime64[us]"),
            "lat_min": [np.nan, 0.0],
            "lat_max": [np.nan, 1.0],
            "lon_min": [np.nan, 0.0],
            "lon_max": [np.nan, 1.0],
            "said_min": [-1, 224],
            "said_max": [-1, 224],
        }
    )
    kept = nc.prune(table, "2025-06-01", "2025-06-02", (50, 50, 60, 60), [226])
    assert len(kept) == 1 and kept["said_min"].iloc[0] == -1


def test_rewrite_is_recorded_and_stale_read_refused(source, repo):
    build(source, repo)
    fs = FakeGcs()
    path = f"{source}/v1/cris/crisf4/NC021206/OBS_DATE=2025-03-02/f.parquet"
    cat = nc.Catalogue.open("v1", repo=repo, fs=fs)
    with pytest.raises(nc.StaleObject, match="generation"):
        write_day(source, "v1", "cris/crisf4/NC021206", "2025-03-02", [0, 6], seed=77)
        cat.read("cris/crisf4/NC021206", "2025-03-02", "2025-03-03")
    reports = build(source, repo)
    rewritten = {r.dataset: r.rewritten for r in reports}
    assert rewritten["cris/crisf4/NC021206"] == 1
    cat = nc.Catalogue.open("v1", repo=repo, fs=fs)
    dataset = "cris/crisf4/NC021206"
    everything = cat.table(dataset, latest=False)
    assert len(everything) == 12 + 2  # old rows stay, two new row groups appended
    newest = cat.table(dataset)
    assert (newest[newest.file_path == path]["revision"] == 1).all()
    revisions = zarr.open_group(cat.store, mode="r", path=dataset).attrs["revisions"]
    assert (
        revisions[0]["path"] == path
        and revisions[0]["generation_before"] != (revisions[0]["generation_after"])
    )
    assert cat.read(dataset, "2025-03-02", "2025-03-03").num_rows > 0


def test_differing_column_sets_share_one_subgroup(source, repo):
    build(source, repo)
    write_day(source, "v1", "cris/crisf4/NC021206", "2025-03-09", [0], extra_column=True)
    build(source, repo, datasets=["cris/crisf4/NC021206"], start=dt.date(2025, 3, 9))
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    dataset = "cris/crisf4/NC021206"
    schemas = nc.dataset_schemas(cat.store, dataset)
    assert len(schemas) == 1 and next(iter(schemas.values()))["n_columns"] == 6
    sets = zarr.open_group(cat.store, mode="r", path=dataset).attrs["column_sets"]
    assert sorted(len(v["columns"]) for v in sets.values()) == [5, 6]
    table = cat.table(dataset)
    assert table["column_set"].nunique() == 2
    assert len(cat.select(dataset, with_columns=["NEW"])) == 1
    both = cat.read(dataset, columns=["OBS_TIMESTAMP", "NEW"])
    assert both.num_rows == 12 * 50 + 50 and both["NEW"].null_count == 12 * 50


def test_removed_objects_are_recorded_not_dropped(source, repo):
    build(source, repo)
    path = f"{source}/v1/conv/adpsfc/NC000001/OBS_DATE=2025-03-01/f.parquet"
    os.remove(path)
    reports = build(source, repo, datasets=["conv/adpsfc/NC000001"])
    assert reports[0].removed == 1
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    dataset = "conv/adpsfc/NC000001"
    assert len(cat.table(dataset)) == 1
    attrs = zarr.open_group(cat.store, mode="r", path=dataset).attrs
    assert [item["path"] for item in attrs["removed"]] == [path]
    again = build(source, repo, datasets=[dataset])
    assert again[0].removed == 0  # not recorded twice
    write_day(source, "v1", dataset, "2025-03-01", [3], seed=9)
    # Same path, new generation: restored and also a rewrite.
    back = build(source, repo, datasets=[dataset])
    assert back[0].restored == 1 and back[0].rewritten == 1
    attrs = zarr.open_group(nc.Catalogue.open("v1", repo=repo).store, mode="r", path=dataset).attrs
    assert [item["path"] for item in attrs["restored"]] == [path]


def test_null_typed_columns_share_a_subgroup_but_type_changes_do_not(source, repo):
    path = write_day(source, "v1", "cris/crisf4/NC021206", "2025-03-10", [0], seed=5)
    table = pq.read_table(path, partitioning=None)
    schema = table.schema.set(4, pa.field("VAL", pa.null()))
    empty = pa.table({**{n: table[n] for n in table.schema.names[:4]}, "VAL": pa.nulls(50)})
    pq.write_table(empty.cast(schema), path)
    build(source, repo)
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    assert len(nc.dataset_schemas(cat.store, "cris/crisf4/NC021206")) == 1
    retyped = pa.table(
        {
            **{n: table[n] for n in table.schema.names[:4]},
            "VAL": pa.array(np.zeros(50, dtype="int32")),
        }
    )
    pq.write_table(retyped, write_day(source, "v1", "cris/crisf4/NC021206", "2025-03-11", [0]))
    build(source, repo)
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    assert len(nc.dataset_schemas(cat.store, "cris/crisf4/NC021206")) == 2


def write_table(path, tables):
    """Write ``tables`` as the row groups of one Parquet file."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with pq.ParquetWriter(path, tables[0].schema) as writer:
        for table in tables:
            writer.write_table(table)
    return path


def test_zero_row_group_file_is_recorded_once_and_never_selected(source, repo):
    dataset = "cris/crisf4/NC021206"
    path = f"{source}/v1/{dataset}/OBS_DATE=2025-03-12/f.parquet"
    schema = pa.schema([("OBS_TIMESTAMP", pa.timestamp("us", "UTC")), ("LAT", pa.float64())])
    os.makedirs(os.path.dirname(path))
    pq.ParquetWriter(path, schema).close()
    first = build(source, repo, datasets=[dataset])[0]
    assert first.new == 4 and first.row_groups == 13
    again = build(source, repo, datasets=[dataset])[0]
    assert again.new == 0 and again.unchanged == 4
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    table = cat.table(dataset)
    assert (table[table.file_path == path][["rg_index", "num_rows"]].to_numpy() == [-1, 0]).all()
    assert path not in set(cat.select(dataset).file_path)
    # Rewritten down to nothing: the revision is recorded all the same.
    write_day(source, "v1", dataset, "2025-03-02", [0], seed=3)
    build(source, repo, datasets=[dataset])
    os.remove(f"{source}/v1/{dataset}/OBS_DATE=2025-03-02/f.parquet")
    pq.ParquetWriter(f"{source}/v1/{dataset}/OBS_DATE=2025-03-02/f.parquet", schema).close()
    build(source, repo, datasets=[dataset])
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    revisions = zarr.open_group(cat.store, mode="r", path=dataset).attrs["revisions"]
    assert len(revisions) == 2 and revisions[-1]["generation_after"] != 0


def test_unparsable_parquet_path_is_logged_in_the_skipped_ledger(source, repo):
    stray = f"{source}/v1/cris/crisf4/NC021206/stray.parquet"
    write_table(stray, [pa.table({"LAT": [1.0]})])
    report = build(source, repo, datasets=["cris/crisf4/NC021206"])[0]
    assert report.skipped == 1 and report.new == 3
    cat = nc.Catalogue.open("v1", repo=repo)
    attrs = zarr.open_group(cat.store, mode="r", path="cris/crisf4/NC021206").attrs
    assert [item["path"] for item in attrs["skipped"]] == [stray]
    build(source, repo, datasets=["cris/crisf4/NC021206"])
    attrs = zarr.open_group(
        nc.Catalogue.open("v1", repo=repo).store, mode="r", path="cris/crisf4/NC021206"
    ).attrs
    assert len(attrs["skipped"]) == 1


def edge_file(source, kind, dataset="x/y/z"):
    """A file of three row groups with rows exactly on 10:00 and 11:00, in the time ``kind``."""
    stamps = pd.to_datetime(
        [
            "2025-03-05T09:59:59",
            "2025-03-05T10:00:00",
            "2025-03-05T10:30:00",
            "2025-03-05T11:00:00",
            "2025-03-05T11:00:01",
        ]
    )
    if kind == "epoch":
        times = pa.array((stamps.astype("int64") // 10**9).to_numpy(), pa.int64())
    elif kind == "naive":
        times = pa.array(stamps.to_numpy("datetime64[us]"), pa.timestamp("us"))
    elif kind == "ns":
        times = pa.array(stamps.to_numpy("datetime64[ns]"), pa.timestamp("ns", "UTC"))
    else:
        times = pa.array(stamps.to_numpy("datetime64[us]"), pa.timestamp("us", "UTC"))
    table = pa.table(
        {"OBS_TIME": times, "LAT": np.arange(5.0), "LON": np.arange(5.0), "ID": np.arange(5)}
    )
    path = f"{source}/v1/{dataset}/OBS_DATE=2025-03-05/f.parquet"
    write_table(path, [table.slice(0, 2), table.slice(2, 2), table.slice(4, 1)])
    return dataset


@pytest.mark.parametrize("kind", ["utc", "naive", "epoch", "ns"])
def test_time_window_edges_start_inclusive_end_exclusive(source, repo, kind):
    dataset = edge_file(source, kind)
    build(source, repo, datasets=[dataset])
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    got = cat.read(dataset, "2025-03-05T10:00:00", "2025-03-05T11:00:00")
    assert got["ID"].to_pylist() == [1, 2]
    aware = cat.read(dataset, pd.Timestamp("2025-03-05T10:00:00", tz="UTC"), "2025-03-05T11:00:01")
    assert aware["ID"].to_pylist() == [1, 2, 3]
    assert cat.read(dataset, end="2025-03-05T10:00:00")["ID"].to_pylist() == [0]
    assert cat.read(dataset, start="2025-03-05T11:00:01")["ID"].to_pylist() == [4]


def test_exact_read_across_the_antimeridian_and_null_statistics(source, repo):
    stamps = pa.array(
        pd.date_range("2025-03-05", periods=6, freq="h").to_numpy("datetime64[us]"),
        pa.timestamp("us", "UTC"),
    )
    lon = [179.0, -179.0, 170.0, -170.0, 0.0, 180.0]
    table = pa.table({"OBS_TIMESTAMP": stamps, "LAT": [0.0] * 6, "LON": lon, "ID": np.arange(6)})
    path = f"{source}/v1/x/y/z/OBS_DATE=2025-03-05/f.parquet"
    os.makedirs(os.path.dirname(path))
    with pq.ParquetWriter(path, table.schema, write_statistics=False) as writer:
        writer.write_table(table.slice(0, 3))
        writer.write_table(table.slice(3, 3))
    build(source, repo, datasets=["x/y/z"])
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    rows = cat.table("x/y/z")
    assert rows["time_min"].isna().all() and rows["lat_min"].isna().all()
    assert len(cat.select("x/y/z", bbox=(175, -1, -175, 1))) == 2  # unknown spans are kept
    got = cat.read("x/y/z", bbox=(175.0, -1.0, -175.0, 1.0))
    assert sorted(got["ID"].to_pylist()) == [0, 1, 5]  # 179, -179 and 180; 170/-170/0 are out
    got = cat.read("x/y/z", "2025-03-05T01:00", "2025-03-05T03:00", bbox=(175.0, -1.0, -175.0, 1.0))
    assert got["ID"].to_pylist() == [1]


def test_filter_without_its_column_raises(source, repo):
    dataset = edge_file(source, "utc")
    build(source, repo, datasets=[dataset])
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    with pytest.raises(nc.MissingFilterColumn, match="platform"):
        cat.read(dataset, platforms=[224])
    assert cat.read(dataset, platforms=[224], exact=False).num_rows == 5
    path = f"{source}/v1/x/y/bare/OBS_DATE=2025-03-05/f.parquet"
    write_table(path, [pa.table({"ID": [1, 2]})])
    build(source, repo, datasets=["x/y/bare"])
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    with pytest.raises(nc.MissingFilterColumn, match="time"):
        cat.read("x/y/bare", "2025-03-05", "2025-03-06")
    with pytest.raises(nc.MissingFilterColumn, match="latitude"):
        cat.read("x/y/bare", bbox=(0, 0, 1, 1))
    assert cat.read("x/y/bare")["ID"].to_pylist() == [1, 2]


class FlakyGcs(FakeGcs):
    """Filesystem that fails its n-th open of a parquet file."""

    def __init__(self, fail_on=None, **kwargs):
        super().__init__(**kwargs)
        self.fail_on, self.opened = fail_on, 0

    def open(self, path, *args, **kwargs):
        self.opened += 1
        if self.fail_on == self.opened:
            raise OSError("connection reset")
        return super().open(path, *args, **kwargs)


def test_resume_after_a_footer_failure(source, repo):
    dataset = "cris/crisf4/NC021206"
    with pytest.raises(OSError):
        nc.refresh(
            "v1",
            [dataset],
            fs=FlakyGcs(fail_on=3),
            repo=repo,
            root=source,
            commit_every=1,
            workers=1,
        )
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    assert len(cat.table(dataset)) == 8  # two files of four row groups were committed
    report = nc.refresh("v1", [dataset], fs=FakeGcs(), repo=repo, root=source, commit_every=1)[0]
    assert report.new == 1 and report.unchanged == 2
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    assert (
        len(cat.table(dataset)) == 12
        and cat.table(dataset, latest=False).file_path.is_unique is False
    )


def table_of(n=20, with_said=True, null_columns=(), seed=0):
    """A small observation table; ``null_columns`` are written as all-null Arrow null type."""
    rng = np.random.default_rng(seed)
    stamps = pd.date_range("2025-03-06", periods=n, freq="min").to_numpy("datetime64[us]")
    data = {
        "OBS_TIMESTAMP": pa.array(stamps, pa.timestamp("us", "UTC")),
        "LAT": rng.uniform(0, 10, n),
        "LON": rng.uniform(0, 10, n),
        "ID": np.arange(n) + seed * 100,
    }
    if with_said:
        data["SAID"] = np.full(n, 224, dtype="int32")
    table = pa.table(data)
    for name in null_columns:
        table = table.set_column(table.schema.get_field_index(name), name, pa.nulls(n))
    return table


def test_exact_read_leaves_out_files_without_a_filter_column(source, repo, caplog):
    dataset = "x/y/union"
    base = f"{source}/v1/{dataset}"
    write_table(f"{base}/OBS_DATE=2025-03-06/a.parquet", [table_of(seed=1)])
    write_table(f"{base}/OBS_DATE=2025-03-07/b.parquet", [table_of(with_said=False, seed=2)])
    build(source, repo, datasets=[dataset])
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    assert len(nc.dataset_schemas(cat.store, dataset)) == 1  # one union subgroup
    got, excluded = cat.read(dataset, platforms=[224], return_excluded=True)
    assert sorted(got["ID"].to_pylist()) == list(range(100, 120))  # never over-returned
    assert [(e["rows"], e["missing"]) for e in excluded] == [(20, ["platform"])]
    assert excluded[0]["path"].endswith("b.parquet")
    assert len(cat.select(dataset, with_columns=["SAID"])) == 1
    both, excluded = cat.read(dataset, platforms=[224], with_columns=["SAID"], return_excluded=True)
    assert both.num_rows == 20 and excluded == []
    assert cat.read(dataset).num_rows == 40  # no filter, nothing left out


def test_all_null_filter_columns_match_nothing(source, repo):
    dataset = "x/y/nulls"
    base = f"{source}/v1/{dataset}"
    write_table(f"{base}/OBS_DATE=2025-03-06/a.parquet", [table_of(seed=1)])
    for day, name in zip(("07", "08", "09", "10"), ("OBS_TIMESTAMP", "LAT", "LON", "SAID")):
        write_table(
            f"{base}/OBS_DATE=2025-03-{day}/n.parquet", [table_of(null_columns=[name], seed=2)]
        )
    build(source, repo, datasets=[dataset])
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    assert len(nc.dataset_schemas(cat.store, dataset)) == 1
    window = ("2025-03-06", "2025-03-11")
    # Each filter drops exactly the file whose column for it is all null, and nothing errors.
    assert cat.read(dataset, *window).num_rows == 20 + 3 * 20
    assert cat.read(dataset, bbox=(-1, -1, 11, 11)).num_rows == 20 + 2 * 20
    assert cat.read(dataset, platforms=[224]).num_rows == 20 + 3 * 20
    only = cat.read(dataset, *window, bbox=(-1, -1, 11, 11), platforms=[224])
    assert only["ID"].to_pylist() == list(range(100, 120))


def stale_fs(kind, path, frozen):
    """A filesystem that hides a rewrite from ``info`` (``kind="open"``) or shows it late."""

    class Hidden(FakeGcs):
        calls = 0

        def info(self, p, **kwargs):
            record = super().info(p, **kwargs)
            if p != path:
                return record
            if kind == "open":
                return frozen
            Hidden.calls += 1
            if Hidden.calls >= 2:  # the recheck after the read
                record = {**record, "generation": str(int(record["generation"]) + 1)}
            return record

    return Hidden()


def test_rewrite_before_the_open_is_caught_on_the_handle(source, repo):
    dataset = "cris/crisf4/NC021206"
    build(source, repo, datasets=[dataset])
    path = f"{source}/v1/{dataset}/OBS_DATE=2025-03-02/f.parquet"
    frozen = FakeGcs().info(path)
    write_day(source, "v1", dataset, "2025-03-02", [0, 6], seed=77)
    fs = stale_fs("open", path, frozen)
    cat = nc.Catalogue.open("v1", repo=repo, fs=fs)
    with pytest.raises(nc.StaleObject, match="opened as generation"):
        cat.read(dataset, "2025-03-02", "2025-03-03")


def test_rewrite_between_the_check_and_the_recheck_is_caught(source, repo):
    dataset = "cris/crisf4/NC021206"
    build(source, repo, datasets=[dataset])
    path = f"{source}/v1/{dataset}/OBS_DATE=2025-03-02/f.parquet"
    cat = nc.Catalogue.open("v1", repo=repo, fs=stale_fs("recheck", path, None))
    with pytest.raises(nc.StaleObject, match="catalogue has generation"):
        cat.read(dataset, "2025-03-02", "2025-03-03")


def test_a_subgroup_of_the_old_layout_is_refused(source, repo):
    dataset = "cris/crisf4/NC021206"
    build(source, repo, datasets=[dataset])
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, mode="a", path=dataset)
    sub = next(iter(group.attrs["schemas"].values()))["group"]
    del zarr.open_group(session.store, mode="a", path=sub)["column_set"]
    session.commit("old layout")
    with pytest.raises(nc.OldLayout, match="older layout"):
        build(source, repo, datasets=[dataset])
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    with pytest.raises(nc.OldLayout):
        cat.table(dataset)
    with pytest.raises(nc.OldLayout):
        cat.read(dataset, "2025-03-02", "2025-03-03")

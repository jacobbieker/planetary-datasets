"""Offline tests of the NNJA-AI Parquet row-group catalogue, on small fake Parquet files."""

import datetime as dt
import os

import icechunk
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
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
    import zarr

    revisions = zarr.open_group(cat.store, mode="r", path=dataset).attrs["revisions"]
    assert (
        revisions[0]["path"] == path
        and revisions[0]["generation_before"] != (revisions[0]["generation_after"])
    )
    assert cat.read(dataset, "2025-03-02", "2025-03-03").num_rows > 0


def test_schema_change_gets_its_own_subgroup(source, repo):
    build(source, repo)
    write_day(source, "v1", "cris/crisf4/NC021206", "2025-03-09", [0], extra_column=True)
    build(source, repo, datasets=["cris/crisf4/NC021206"], start=dt.date(2025, 3, 9))
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    schemas = nc.dataset_schemas(cat.store, "cris/crisf4/NC021206")
    assert len(schemas) == 2
    assert sorted(s["n_columns"] for s in schemas.values()) == [5, 6]
    table = cat.table("cris/crisf4/NC021206")
    assert table["schema"].nunique() == 2
    both = cat.read("cris/crisf4/NC021206", columns=["OBS_TIMESTAMP", "NEW"])
    assert both.num_rows == 12 * 50 + 50 and both["NEW"].null_count == 12 * 50


def test_removed_objects_are_recorded_not_dropped(source, repo):
    build(source, repo)
    os.remove(f"{source}/v1/conv/adpsfc/NC000001/OBS_DATE=2025-03-01/f.parquet")
    reports = build(source, repo, datasets=["conv/adpsfc/NC000001"])
    assert reports[0].removed == 1
    cat = nc.Catalogue.open("v1", repo=repo, fs=FakeGcs())
    assert len(cat.table("conv/adpsfc/NC000001")) == 1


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

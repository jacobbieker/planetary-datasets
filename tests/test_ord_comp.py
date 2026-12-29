"""Tests of the ORD OPERA composite references, on synthetic composites written with h5py."""

import datetime as dt
import io
import json

import h5py
import numpy as np
import pandas as pd
import pytest
import zarr

from planetary_datasets.providers.odim import ord_comp

BASE = dt.datetime(2025, 6, 15)


@pytest.fixture
def site_repo(tmp_path):
    import icechunk

    root = tmp_path / "objects"
    root.mkdir()
    storage = icechunk.local_filesystem_storage(str(tmp_path / "comp.icechunk"))
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            f"file://{root}/", icechunk.local_filesystem_store(str(root))
        )
    )
    credentials = icechunk.containers_credentials({f"file://{root}/": None})
    repo = icechunk.Repository.create(storage, config, authorize_virtual_chunk_access=credentials)
    return repo, root


class Fetcher:
    """Serves the objects written under the container root."""

    def __init__(self, root):
        self.root = root

    def __call__(self, key, store):
        return (self.root / key).read_bytes()


PROJDEF = (
    "+proj=laea +lat_0=55.0 +lon_0=10.0 +x_0=1950000.0 +y_0=-2100000.0 +units=m +ellps=WGS84"
)
UL = (-39.5357864125034, 67.0228327624372)


def build_composite(
    minute: int,
    product: str = "DBZH",
    seed: int = 0,
    xsize: int = 50,
    version: bytes = b"H5rad 2.4",
    projdef: str = PROJDEF,
    file_minute: int | None = None,
    legacy: bool = False,
):
    """An ODIM_H5 composite and its written data and quality fields.

    ``legacy`` writes the ODIM 2.0 layout of ORD before 2024: the quantity and scaling in
    ``dataset1/what`` and the quality index as a ``QIND`` field in ``dataset2``.
    """
    rng = np.random.default_rng(seed)
    ysize = 40
    when = BASE + dt.timedelta(minutes=minute)
    stamp = BASE + dt.timedelta(minutes=minute if file_minute is None else file_minute)
    begin = when - dt.timedelta(minutes=10)
    buffer = io.BytesIO()
    data = rng.normal(size=(ysize, xsize))
    data[0, :5] = -8888000.0
    quality = rng.random(size=(ysize, xsize))
    times = {
        "startdate": begin.strftime("%Y%m%d").encode(),
        "starttime": begin.strftime("%H%M%S").encode(),
        "enddate": when.strftime("%Y%m%d").encode(),
        "endtime": when.strftime("%H%M%S").encode(),
    }
    scaling = {"gain": 1.0, "offset": 0.0, "nodata": -9999000.0, "undetect": -8888000.0}
    with h5py.File(buffer, "w") as h5:
        h5.create_group("what").attrs.update(
            {
                "object": b"COMP",
                "version": version,
                "source": b"ORG:247",
                "date": stamp.strftime("%Y%m%d").encode(),
                "time": stamp.strftime("%H%M%S").encode(),
            }
        )
        h5.create_group("where").attrs.update(
            {
                "xsize": np.uint64(xsize),
                "ysize": np.uint64(ysize),
                "xscale": 1000.0,
                "yscale": 1000.0,
                "projdef": projdef.encode(),
                "UL_lon": UL[0],
                "UL_lat": UL[1],
            }
        )
        h5.create_group("how").attrs["nodes"] = b"deboo, fianj"
        group = h5.create_group("dataset1")
        if legacy:
            group.create_group("what").attrs.update(
                {"product": b"COMP", "quantity": product.encode(), **times, **scaling}
            )
            group.create_group("data1").create_dataset(
                "data", data=data, chunks=(20, 25), compression="gzip"
            )
            qind = h5.create_group("dataset2")
            qind.create_group("what").attrs.update(
                {"product": b"COMP", "quantity": b"QIND", **times, **scaling}
            )
            qind.create_group("data1").create_dataset(
                "data", data=quality, chunks=(20, 25), compression="gzip"
            )
        else:
            group.create_group("what").attrs.update({"product": b"MAX", **times})
            layer = group.create_group("data1")
            layer.create_group("what").attrs.update({"quantity": product.encode(), **scaling})
            layer.create_dataset("data", data=data, chunks=(20, 25), compression="gzip")
            q = layer.create_group("quality1")
            q.create_group("what").attrs.update(
                {"gain": 1.0, "offset": 0.0, "nodata": -9999000.0}
            )
            q.create_dataset("data", data=quality, chunks=(20, 25), compression="gzip")
    return buffer.getvalue(), data, quality


def _key(minute: int, product: str = "DBZH") -> str:
    when = BASE + dt.timedelta(minutes=minute)
    return f"{when:%Y/%m/%d}/OPERA/COMP/OPERA@{when:%Y%m%dT%H%M}@0@{product}.h5"


def _write(root, objects: dict) -> pd.DataFrame:
    rows = []
    for key, raw in objects.items():
        path = root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        modified = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("s") + pd.Timedelta("1h")
        time, _ = ord_comp.parse_key(key)
        rows.append({"key": key, "time": time, "size": len(raw), "last_modified": modified})
    return pd.DataFrame(rows).sort_values(["time", "key"]).reset_index(drop=True)


def _open(repo):
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def test_composites_read_back_bit_for_bit(site_repo, monkeypatch):
    """Data and quality read through the references equal what was written."""
    repo, root = site_repo
    built = {
        _key(m, product): build_composite(m, product, seed=m)
        for m in (0, 5, 10)
        for product in ("DBZH", "RATE")
    }
    rows = _write(root, {k: v[0] for k, v in built.items()})
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    out = ord_comp.ingest(rows, repo, None, Fetcher(root))
    assert (out["volumes"], out["referenced"], out["refs"]) == (6, 6, 6 * 2 * 2 * 2)
    group = _open(repo)
    for key, (_, data, quality) in built.items():
        time, product = ord_comp.parse_key(key)
        i = int(np.flatnonzero(group[product]["time"][:] == time.value // 10**9)[0])
        assert group[product]["data"][i].tobytes() == data.tobytes()
        assert group[product]["quality"][i].tobytes() == quality.tobytes()
    assert list(group["DBZH/nodes"][:]) == ["deboo, fianj"] * 3
    assert group["DBZH/end_time"][0] - group["DBZH/start_time"][0] == 600
    result = ord_comp.readback(repo, rows, None, Fetcher(root))
    assert result["mismatches"] == [] and result["layers"] == 12
    assert group.attrs["license"] == "CC-BY-4.0"


def test_a_grid_change_gets_a_variant_group(site_repo, monkeypatch):
    """A composite on another grid is filed in ``_v2``, not mixed."""
    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    objects = {_key(0): build_composite(0)[0], _key(5): build_composite(5, xsize=60)[0]}
    ord_comp.ingest(_write(root, objects), repo, None, Fetcher(root))
    group = _open(repo)
    assert group["DBZH"]["data"].shape == (1, 40, 50)
    assert group["DBZH_v2"]["data"].shape == (1, 40, 60)


def test_forward_indexes_settled_days_after_the_start(site_repo, monkeypatch):
    """Composites before the start are left out and the unfinished day waits."""
    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    minutes = (0, 5, 24 * 60, 24 * 60 + 5)
    rows = _write(root, {_key(m): build_composite(m)[0] for m in minutes})
    now = dt.datetime(2025, 6, 16, 12, tzinfo=dt.timezone.utc)
    out = ord_comp.forward(
        repo=repo,
        now=now,
        store=object(),
        lister=lambda days, store: rows,
        fetcher=Fetcher(root),
        start="2025-06-15 00:01",
    )
    assert (out["volumes"], out["before_start"]) == (1, 1)
    assert _open(repo).attrs["start"] == "2025-06-15T00:01:00Z"
    with pytest.raises(ValueError, match="starts at"):
        ord_comp.forward(repo=repo, now=now, lister=None, start="2025-06-14")


def test_keys():
    """Only composite HDF5 keys on their own day parse."""
    assert ord_comp.parse_key(_key(5, "ACRR")) == (pd.Timestamp("2025-06-15 00:05"), "ACRR")
    assert ord_comp.parse_key(_key(5).replace(".h5", ".tiff")) is None
    assert ord_comp.parse_key("2025/06/14/OPERA/COMP/OPERA@20250615T0000@0@DBZH.h5") is None
    assert ord_comp.parse_key(_key(5, "QIND_RATE"))[1] == "QIND_RATE"
    assert ord_comp.key_quantity("QIND_RATE") == "RATE"
    assert ord_comp.key_quantity("DBZH_QIND") == ord_comp.key_quantity("DBZH") == "DBZH"
    assert ord_comp.key_quantity("QIND") is None


def test_the_asset_is_defined():
    """The Dagster asset loads under precipradar."""
    from dags.assets import ord_comp as asset

    keys = {key.to_user_string() for key in asset.ord_opera_comp.keys}
    assert keys == {"precipradar/ord_opera_comp"}


def test_the_store_reads_ord_over_https(local_config):
    """The store's container is the anonymous HTTPS prefix the references point under."""
    import icechunk

    repo = ord_comp.open_repo(config=local_config)
    prefixes = {c.url_prefix for c in repo.config.virtual_chunk_containers.values()}
    assert prefixes == {ord_comp.SOURCE}
    assert ord_comp.SOURCE.startswith("https://s3.waw3-1.cloudferro.com/")
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    root.create_array("probe", shape=(1,), chunks=(1,), dtype="uint8")
    spec = icechunk.VirtualChunkSpec(
        index=[0], location=f"{ord_comp.SOURCE}2025/06/15/x.h5", offset=0, length=1
    )
    assert session.store.set_virtual_refs("probe", [spec], validate_containers=True) is None


def test_a_changed_source_file_fails_its_checksum(site_repo, monkeypatch):
    """A reference refuses a file modified after it was indexed."""
    import os

    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    rows = _write(root, {_key(0): build_composite(0)[0]})
    rows["last_modified"] = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("s")
    ord_comp.ingest(rows, repo, None, Fetcher(root))
    assert _open(repo)["DBZH"]["data"][0].shape == (40, 50)
    later = (pd.Timestamp.now() + pd.Timedelta("1h")).timestamp()
    os.utime(root / _key(0), (later, later))
    with pytest.raises(Exception, match="(?i)modified|changed|checksum|etag"):
        _open(repo)["DBZH"]["data"][0]


def test_x_y_match_the_real_corner_coordinates():
    """Cell centres put the grid corners where the ORD file's where/ corners say."""
    pyproj = pytest.importorskip("pyproj")
    to_grid = pyproj.Transformer.from_crs(
        "EPSG:4326", pyproj.CRS.from_proj4(PROJDEF), always_xy=True
    )
    ul_x, ul_y = ord_comp._upper_left(PROJDEF, {"UL_lon": UL[0], "UL_lat": UL[1]})
    group = zarr.open_group(zarr.storage.MemoryStore(), mode="w")
    layout = {
        "xsize": 3800,
        "ysize": 4400,
        "xscale": 1000.0,
        "yscale": 1000.0,
        "ul_x": ord_comp._snap(ul_x, 1000.0),
        "ul_y": ord_comp._snap(ul_y, 1000.0),
        "layers": {},
    }
    assert (layout["ul_x"], layout["ul_y"]) == (0.0, 0.0)
    made = ord_comp._create_group(group, "DBZH", layout)
    x, y = made["x"][:], made["y"][:]
    lr = to_grid.transform(29.421038635578, 31.987650276733)
    np.testing.assert_allclose((0, 0), (x[0] - 500, y[0] + 500), atol=1)
    np.testing.assert_allclose(lr, (x[-1] + 500, y[-1] - 500), atol=1)


def test_an_odim_version_change_gets_a_variant_group(site_repo, monkeypatch):
    """A new ODIM version on the same grid starts ``_v2``; one axis never mixes versions."""
    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    objects = {
        _key(0): build_composite(0, version=b"H5rad 2.3")[0],
        _key(5): build_composite(5)[0],
    }
    ord_comp.ingest(_write(root, objects), repo, None, Fetcher(root))
    group = _open(repo)
    assert group["DBZH"].attrs["layout"]["odim_version"] == "H5rad 2.3"
    assert group["DBZH_v2"].attrs["layout"]["odim_version"] == "H5rad 2.4"
    assert group["DBZH"]["time"].shape == group["DBZH_v2"]["time"].shape == (1,)


def test_the_odim_2_0_layout_reads_back_bit_for_bit(site_repo, monkeypatch):
    """A ``DBZH_QIND`` file takes its quality from the QIND dataset and its own group."""
    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    built = {
        _key(0, "DBZH_QIND"): build_composite(0, version=b"H5rad 2.0", legacy=True),
        _key(0, "QIND_RATE"): build_composite(0, "RATE", version=b"H5rad 2.0", legacy=True),
        _key(5): build_composite(5),
    }
    rows = _write(root, {k: v[0] for k, v in built.items()})
    out = ord_comp.ingest(rows, repo, None, Fetcher(root))
    assert out["referenced"] == 3
    group = _open(repo)
    assert group["DBZH"].attrs["layout"]["paths"] == {
        "data": "dataset1/data1",
        "quality": "dataset2/data1",
    }
    assert group["DBZH"]["data"][0].tobytes() == built[_key(0, "DBZH_QIND")][1].tobytes()
    assert group["DBZH"]["quality"][0].tobytes() == built[_key(0, "DBZH_QIND")][2].tobytes()
    assert group["RATE"]["quality"][0].tobytes() == built[_key(0, "QIND_RATE")][2].tobytes()
    scale = group["DBZH"]["data_scale"][0]
    np.testing.assert_array_equal(scale, [1.0, 0.0, -9999000.0, -8888000.0])
    assert group["DBZH_v2"]["time"].shape == (1,)
    assert ord_comp.readback(repo, rows, None, Fetcher(root))["mismatches"] == []


def test_a_file_that_disagrees_with_its_key_is_a_problem(site_repo, monkeypatch):
    """Another time or quantity in what/ than the key's is recorded, not referenced."""
    from planetary_datasets.providers.odim import pvol

    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    objects = {
        _key(0): build_composite(0, file_minute=5)[0],
        _key(5, "RATE"): build_composite(5, "ACRR")[0],
        _key(10): build_composite(10)[0],
    }
    out = ord_comp.ingest(_write(root, objects), repo, None, Fetcher(root))
    assert out["referenced"] == 1
    problems = dict(zip(pvol.skipped(repo)["key"], pvol.skipped(repo)["reason"]))
    assert "differs from the key" in problems[_key(0)]
    assert "quantity ACRR differs from the key's RATE" in problems[_key(5, "RATE")]
    assert "ACRR" not in _open(repo)


def test_another_projdef_origin_gets_a_variant_with_its_coordinates(site_repo, monkeypatch):
    """A projdef that does not put UL at (0, 0) is placed where it says, in ``_v2``."""
    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    shifted = PROJDEF.replace("+x_0=1950000.0", "+x_0=1940000.0")
    objects = {_key(0): build_composite(0)[0], _key(5): build_composite(5, projdef=shifted)[0]}
    ord_comp.ingest(_write(root, objects), repo, None, Fetcher(root))
    group = _open(repo)
    assert group["DBZH"]["x"][0] == 500.0 and group["DBZH"]["y"][0] == -500.0
    assert group["DBZH_v2"].attrs["layout"]["ul_x"] == -10000.0
    assert group["DBZH_v2"]["x"][0] == -9500.0


def test_a_composite_without_corners_is_refused():
    """Without where/UL_lon, UL_lat the grid cannot be placed, so it is not indexed."""
    from planetary_datasets.providers.odim import pvol

    raw = build_composite(0)[0]
    buffer = io.BytesIO(raw)
    with h5py.File(buffer, "a") as h5:
        del h5["where"].attrs["UL_lon"]
    with pytest.raises(pvol.VolumeError, match="UL_lon"):
        ord_comp.index_composite(buffer.getvalue())


def test_a_file_that_never_reads_whole_is_skipped_after_its_tries(site_repo, monkeypatch):
    """A permanently short object stops its day for ``read_tries`` runs, then is skipped."""
    from planetary_datasets.providers.odim import pvol

    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    objects = {_key(0): build_composite(0)[0], _key(5): build_composite(5)[0]}
    rows = _write(root, objects)
    rows.loc[rows["key"] == _key(0), "size"] += 7

    def ingest(rows):
        return pvol.ingest_rows(
            rows,
            repo,
            ord_comp.SOURCE,
            None,
            Fetcher(root),
            batch_volumes=None,
            indexer=ord_comp.index_row,
            writer=ord_comp.write_batch,
            read_tries=3,
        )

    for _ in range(2):
        with pytest.raises(pvol.ReadError, match="listing says"):
            ingest(rows)
    out = ingest(rows)
    assert (out["read_failed"], out["referenced"]) == (1, 1)
    assert pvol.skip_counts(repo) == {"read_failed": 1, "read_try": 1}
    again = ingest(rows)
    assert again["volumes"] == 0
    assert len(pvol.skipped(repo)) == 4


def test_a_read_failed_file_is_recovered_by_retry_read_failed(site_repo, monkeypatch):
    """A file capped by failed reads is read again on request and resolved via ``/late``."""
    from planetary_datasets.providers.odim import pvol

    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    rows = _write(root, {_key(0): build_composite(0)[0], _key(5): build_composite(5)[0]})
    short = rows.copy()
    short.loc[short["key"] == _key(0), "size"] += 7

    def ingest(rows, **kwargs):
        return pvol.ingest_rows(
            rows,
            repo,
            ord_comp.SOURCE,
            None,
            Fetcher(root),
            batch_volumes=None,
            indexer=ord_comp.index_row,
            writer=ord_comp.write_batch,
            read_tries=1,
            **kwargs,
        )

    assert ingest(short)["read_failed"] == 1
    assert ingest(short, retry_read_failed=True)["retry"]["still_failing"] == 1
    out = ingest(rows, retry_read_failed=True)
    assert out["retry"] == {"retried": 1, "still_failing": 0, "now_index": 1}
    assert pvol.late_volumes(repo)["key"].tolist() == [_key(0)]
    assert ingest(rows, retry_read_failed=True)["retry"]["retried"] == 0
    assert ingest(rows, retry_problems=True)["volumes"] == 0


def test_listing_leaves_other_products_unread():
    """Only the six ORD products are listed; another product in the prefix is not read."""
    from obstore.store import MemoryStore

    store = MemoryStore()
    for product in ("DBZH", "QIND_RATE", "HGHT", "DBZH_QIND"):
        store.put(_key(0, product), b"x")
    store.put(_key(0).replace(".h5", ".tiff"), b"x")
    rows = ord_comp.list_days([BASE.date()], store)
    products = sorted(ord_comp.parse_key(k)[1] for k in rows["key"])
    assert products == ["DBZH", "DBZH_QIND", "QIND_RATE"]


class _Lister:
    """Serves listed rows by day and records the days asked for."""

    def __init__(self, rows):
        self.rows, self.days = rows, []

    def __call__(self, days, store):
        self.days.extend(days)
        return self.rows[self.rows["time"].dt.date.isin(list(days))]


def _clock(when):
    return lambda: when.replace(tzinfo=dt.timezone.utc)


def _no_sleep(seconds):
    raise AssertionError("slept")


def test_backfill_resumes_on_the_newest_day_and_logs_a_readback_line(
    site_repo, monkeypatch, tmp_path
):
    """A rerun lists from the newest composite's day, adds only newer files, logs a line."""
    from planetary_datasets.providers.odim import pvol

    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    minutes = (0, 5, 10, 24 * 60)
    rows = _write(root, {_key(m): build_composite(m, seed=m)[0] for m in minutes})
    ord_comp.ingest(rows.iloc[:2], repo, None, Fetcher(root), start="2025-06-01")
    lister, log = _Lister(rows), tmp_path / "backfill.jsonl"
    lines = ord_comp.backfill(
        repo,
        object(),
        log,
        lister=lister,
        fetcher=Fetcher(root),
        start="2025-06-01",
        end="2025-06-17",
        clock=_clock(dt.datetime(2025, 6, 20)),
        sleep=_no_sleep,
    )
    assert min(lister.days) == dt.date(2025, 6, 15)
    assert _open(repo)["DBZH"]["time"].shape == (4,)
    assert pvol.late_volumes(repo).empty
    assert sum(line.get("referenced", 0) for line in lines) == 2
    logged = [json.loads(text) for text in log.read_text().splitlines()]
    assert logged == lines and logged[0]["readback_files"] > 0
    assert all(line["mismatches"] == [] for line in logged)


def test_backfill_stops_at_the_cutoff(site_repo, monkeypatch):
    """Files from the forward start on are left to forward; the backfill returns there."""
    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    rows = _write(root, {_key(m): build_composite(m)[0] for m in (0, 24 * 60, 48 * 60)})
    lister = _Lister(rows)
    ord_comp.backfill(
        repo,
        object(),
        lister=lister,
        fetcher=Fetcher(root),
        start="2025-06-01",
        end="2025-06-16",
        clock=_clock(dt.datetime(2025, 7, 1)),
        sleep=_no_sleep,
    )
    assert _open(repo)["DBZH"]["time"].shape == (1,)
    assert max(lister.days) == dt.date(2025, 6, 15)
    assert _open(repo).attrs["start"] == "2025-06-01T00:00:00Z"


def test_backfill_waits_for_a_settled_day_before_the_cutoff(site_repo, monkeypatch):
    """Caught up before the cutoff, it waits rather than index an unfinished day."""
    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    rows = _write(root, {_key(m): build_composite(m)[0] for m in (0, 24 * 60)})

    class Woken(Exception):
        pass

    def sleep(seconds):
        raise Woken

    with pytest.raises(Woken):
        ord_comp.backfill(
            repo,
            object(),
            lister=_Lister(rows),
            fetcher=Fetcher(root),
            start="2025-06-01",
            end="2025-06-30",
            clock=_clock(dt.datetime(2025, 6, 16, 1, 30)),
            sleep=sleep,
        )
    assert _open(repo)["DBZH"]["time"].shape == (1,)


def test_forward_takes_over_from_the_backfill_with_its_defaults(site_repo, monkeypatch):
    """Forward accepts the backfilled store's start; the handover day has no gap or repeat."""
    from planetary_datasets.providers.odim import pvol

    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    monkeypatch.setattr(ord_comp, "FORWARD_START", pd.Timestamp("2025-06-16"))
    minutes = (0, 5, 24 * 60, 24 * 60 + 5, 48 * 60)
    rows = _write(root, {_key(m): build_composite(m, seed=m)[0] for m in minutes})
    ord_comp.backfill(
        repo,
        object(),
        lister=_Lister(rows),
        fetcher=Fetcher(root),
        start="2025-06-01",
        end=ord_comp.FORWARD_START,
        clock=_clock(dt.datetime(2025, 6, 20)),
        sleep=_no_sleep,
    )
    assert _open(repo)["DBZH"]["time"].shape == (2,)
    out = ord_comp.forward(
        repo=repo,
        now=dt.datetime(2025, 6, 17, 12, tzinfo=dt.timezone.utc),
        store=object(),
        lister=_Lister(rows),
        fetcher=Fetcher(root),
    )
    assert (out["referenced"], out["late"], out["before_start"]) == (2, 0, 0)
    times = _open(repo)["DBZH"]["time"][:]
    expected = [pd.Timestamp(_key_time(m)).value // 10**9 for m in minutes[:4]]
    assert list(times) == expected
    assert pvol.late_volumes(repo).empty
    assert _open(repo).attrs["start"] == "2025-06-01T00:00:00Z"
    assert _open(repo).attrs["writer"] == "forward"


def test_a_forward_run_with_nothing_new_makes_no_commit(site_repo, monkeypatch):
    """Rerunning forward over files it already holds leaves the branch where it was."""
    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    rows = _write(root, {_key(m): build_composite(m)[0] for m in (0, 5)})
    now = dt.datetime(2025, 6, 16, 12, tzinfo=dt.timezone.utc)

    def run():
        return ord_comp.forward(
            repo=repo,
            now=now,
            store=object(),
            lister=_Lister(rows),
            fetcher=Fetcher(root),
            start="2025-06-15",
        )

    assert run()["referenced"] == 2
    before = repo.lookup_branch("main")
    assert run()["volumes"] == 0
    assert repo.lookup_branch("main") == before


def _key_time(minute):
    return BASE + dt.timedelta(minutes=minute)


def test_backfill_refuses_while_forward_writes(site_repo):
    """The backfill will not start on a store whose writer is forward."""
    from planetary_datasets.providers.odim import pvol

    repo, _ = site_repo
    pvol.claim_writer(repo, "forward")
    with pytest.raises(pvol.WriterError, match="forward"):
        ord_comp.backfill(repo, object(), lister=_Lister(None), sleep=_no_sleep)
    with pytest.raises(pvol.WriterError, match="forward"):
        pvol.claim_writer(repo, "backfill")


def test_a_read_failed_file_newer_than_the_axis_joins_it_on_retry(site_repo, monkeypatch):
    """A recovered file after the newest composite is referenced, not sent to /late."""
    from planetary_datasets.providers.odim import pvol

    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    rows = _write(root, {_key(0): build_composite(0)[0], _key(5): build_composite(5)[0]})
    short = rows.copy()
    short.loc[short["key"] == _key(5), "size"] += 7

    def ingest(rows, **kwargs):
        return pvol.ingest_rows(
            rows,
            repo,
            ord_comp.SOURCE,
            None,
            Fetcher(root),
            batch_volumes=None,
            indexer=ord_comp.index_row,
            writer=ord_comp.write_batch,
            read_tries=1,
            **kwargs,
        )

    assert ingest(short)["read_failed"] == 1
    assert ingest(rows)["volumes"] == 0
    out = ingest(rows, retry_read_failed=True)
    assert (out["referenced"], out["late"]) == (1, 0)
    assert _open(repo)["DBZH"]["time"].shape == (2,)
    assert pvol.late_volumes(repo).empty
    assert pvol._open_read_failed_keys(repo) == set()
    table = pvol.skipped(repo)
    retried = table[table["kind"] == "retried"]
    assert retried["key"].tolist() == [_key(5)]
    assert retried["reason"].tolist() == ["read on retry; on the time axis"]
    assert ingest(rows, retry_read_failed=True)["volumes"] == 0


def test_peak_memory_is_in_megabytes():
    """The backfill line's peak RSS is in MB on both macOS and Linux."""
    assert 10 < ord_comp._max_rss_mb() < 100_000


def test_forward_checks_the_writer_before_listing_days(site_repo, monkeypatch):
    """While the backfill holds the store, forward raises without listing any day."""
    from planetary_datasets.providers.odim import pvol

    repo, root = site_repo
    monkeypatch.setattr(ord_comp, "SOURCE", f"file://{root}/")
    pvol.claim_writer(repo, "backfill")

    def lister(days, store):
        raise AssertionError("listed days while another writer holds the store")

    with pytest.raises(pvol.WriterError):
        ord_comp.forward(
            repo=repo,
            now=dt.datetime(2025, 6, 17, 12, tzinfo=dt.timezone.utc),
            store=object(),
            lister=lister,
            fetcher=Fetcher(root),
            start=pd.Timestamp("2025-06-01"),
        )

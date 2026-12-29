"""Tests of the ORD OPERA composite references, on synthetic composites written with h5py."""

import datetime as dt
import io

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


def build_composite(minute: int, product: str = "DBZH", seed: int = 0, xsize: int = 50):
    """An ODIM_H5 composite and its written data and quality fields."""
    rng = np.random.default_rng(seed)
    ysize = 40
    when = BASE + dt.timedelta(minutes=minute)
    begin = when - dt.timedelta(minutes=10)
    buffer = io.BytesIO()
    data = rng.normal(size=(ysize, xsize))
    data[0, :5] = -8888000.0
    quality = rng.random(size=(ysize, xsize))
    with h5py.File(buffer, "w") as h5:
        h5.create_group("what").attrs.update(
            {"object": b"COMP", "version": b"H5rad 2.4", "source": b"ORG:247"}
        )
        h5.create_group("where").attrs.update(
            {
                "xsize": np.uint64(xsize),
                "ysize": np.uint64(ysize),
                "xscale": 1000.0,
                "yscale": 1000.0,
                "projdef": b"+proj=laea +lat_0=55.0 +lon_0=10.0",
            }
        )
        h5.create_group("how").attrs["nodes"] = b"deboo, fianj"
        group = h5.create_group("dataset1")
        group.create_group("what").attrs.update(
            {
                "product": b"MAX",
                "startdate": begin.strftime("%Y%m%d").encode(),
                "starttime": begin.strftime("%H%M%S").encode(),
                "enddate": when.strftime("%Y%m%d").encode(),
                "endtime": when.strftime("%H%M%S").encode(),
            }
        )
        layer = group.create_group("data1")
        layer.create_group("what").attrs.update(
            {
                "quantity": product.encode(),
                "gain": 1.0,
                "offset": 0.0,
                "nodata": -9999000.0,
                "undetect": -8888000.0,
            }
        )
        layer.create_dataset("data", data=data, chunks=(20, 25), compression="gzip")
        q = layer.create_group("quality1")
        q.create_group("what").attrs.update({"gain": 1.0, "offset": 0.0, "nodata": -9999000.0})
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


def test_the_asset_is_defined():
    """The Dagster asset loads under precipradar."""
    from dags.assets import ord_comp as asset

    keys = {key.to_user_string() for key in asset.ord_opera_comp.keys}
    assert keys == {"precipradar/ord_opera_comp"}

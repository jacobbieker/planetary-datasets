"""The virtual OPERA composite store, against small GeoTIFFs laid out like EUMETSAT's buckets."""

import dataclasses
import datetime
import pathlib

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from planetary_datasets.providers.virtualized import opera as o

#: Small stand-ins for the real grids: two by two tiles, the last row and column partial.
SMALL = {
    "dbzh": dataclasses.replace(o.PRODUCTS["dbzh"], shape=(600, 700)),
    "legacy_rate": dataclasses.replace(o.PRODUCTS["legacy_rate"], shape=(530, 520)),
}
DAY1 = datetime.date(2026, 12, 27)
DAY2 = datetime.date(2026, 12, 28)
NOW = datetime.datetime(2026, 12, 29, 12, 0)


@pytest.fixture(autouse=True)
def small_products(monkeypatch):
    """Use the small grids for every product the tests write."""
    products = {**o.PRODUCTS, **SMALL}
    monkeypatch.setattr(o, "PRODUCTS", products)
    monkeypatch.setattr(o, "BY_QUANTITY", {p.quantity: p for p in products.values()})


def frame_data(product: o.Product, seed: int) -> np.ndarray:
    """Values with undetect (NaN) and nodata (-9999000) areas, and a quality band."""
    rng = np.random.default_rng(seed)
    ny, nx = product.shape
    value = rng.uniform(-30, 60, (ny, nx)).astype(np.float32)
    value[:50] = np.nan
    value[:, -40:] = o.NODATA
    if product.bands == 1:
        return value[None]
    quality = rng.uniform(0, 1, (ny, nx)).astype(np.float32)
    quality[:, -40:] = o.NODATA
    return np.stack([value, quality])


def write_frame(root: pathlib.Path, product: o.Product, stamp: datetime.datetime, seed: int,
                corner: str = "odim", shape: tuple[int, int] | None = None,
                nodes: str = "'bejab', 'bewid'") -> np.ndarray:  # fmt: skip
    """Write one composite COG at its bucket path and return its bands."""
    data = frame_data(dataclasses.replace(product, shape=shape) if shape else product, seed)
    half = product.scale / 2
    x0, y0 = (0.0, 0.0) if corner == "odim" else (-half, half)
    key = f"{stamp:%Y/%m/%d}/OPERA/COMP/OPERA@{stamp:%Y%m%dT%H%M}@0@{product.quantity}.tiff"
    path = root / o.bucket_of(stamp.date()) / key
    path.parent.mkdir(parents=True, exist_ok=True)
    start = stamp - datetime.timedelta(minutes=60 if "ACRR" in product.quantity else 5)
    with rasterio.open(
        path, "w", driver="GTiff", width=data.shape[2], height=data.shape[1],
        count=data.shape[0], dtype="float32", crs=o.PROJ4,
        transform=from_origin(x0, y0, product.scale, product.scale), tiled=True,
        blockxsize=512, blockysize=512, compress="deflate", interleave="pixel",
        nodata=o.NODATA,
    ) as out:  # fmt: skip
        out.write(data)
        out.update_tags(
            date=f"{stamp:%Y%m%d}", time=f"{stamp:%H%M%S}", startdate=f"{start:%Y%m%d}",
            starttime=f"{start:%H%M%S}", enddate=f"{stamp:%Y%m%d}", endtime=f"{stamp:%H%M%S}",
            nodes=nodes,
        )  # fmt: skip
        for band in range(1, data.shape[0] + 1):
            out.update_tags(band, undetect="nan", _FillValue="-9.999e+06")
    return data


@pytest.fixture
def bucket(tmp_path):
    """Two days of 5-minute DBZH (one frame missing) and 15-minute legacy rain rate."""
    root = tmp_path / "buckets"
    truth: dict[tuple[str, datetime.datetime], np.ndarray] = {}
    seed = 0
    for day in (DAY1, DAY2):
        base = datetime.datetime.combine(day, datetime.time(12))
        for minute in (0, 5, 10, 15):
            stamp = base + datetime.timedelta(minutes=minute)
            if day == DAY1 and minute == 10:
                continue  # a gap upstream
            seed += 1
            truth[("dbzh", stamp)] = write_frame(root, SMALL["dbzh"], stamp, seed)
        for minute in (0, 15):
            stamp = base + datetime.timedelta(minutes=minute)
            seed += 1
            truth[("legacy_rate", stamp)] = write_frame(
                root, SMALL["legacy_rate"], stamp, seed, corner="half",
                nodes="NOD:uking,NOD:frmcl",
            )  # fmt: skip
    # The bucket holds the HDF5 file beside each COG; it is not referenced.
    (root / o.bucket_of(DAY1) / f"{DAY1:%Y/%m/%d}/OPERA/COMP/OPERA@x@0@DBZH.h5").write_bytes(b"")
    return o.Source.local(str(root)), root, truth


@pytest.fixture
def repo(bucket, local_config):
    """An empty local store opened for writing."""
    source, *_ = bucket
    return o.open_writer("bkr/precipradar/test_opera.icechunk", source)


def products():
    return [SMALL["dbzh"], SMALL["legacy_rate"]]


def test_nodes_are_normalised_from_either_era():
    """Nodes are normalised from either era's spelling."""
    assert o.normalise_nodes("NOD:uking,NOD:frmcl") == "uking,frmcl"
    assert o.normalise_nodes("'bejab', 'bewid'") == "bejab,bewid"
    assert o.normalise_nodes("bejab, bewid") == "bejab,bewid"


def test_listing_finds_only_the_cogs_of_known_products(bucket):
    """Listing finds only the COGs of known products, in time order."""
    source, *_ = bucket
    frames = o.list_day(source, DAY1)
    assert [f.product.group for f in frames].count("dbzh") == 3
    assert [f.product.group for f in frames].count("legacy_rate") == 2
    assert all(f.key.endswith(".tiff") for f in frames)
    assert o.list_day(source, datetime.date(2001, 1, 1)) == []  # no bucket for the month


def test_frames_read_back_exactly_through_the_references(bucket, repo):
    """Frames read back exactly through the references, gaps absent from time."""
    source, _, truth = bucket
    stats = o.run_pass(repo, source, products(), DAY1, DAY2, now=NOW)
    assert (stats.frames, stats.refused, stats.late, stats.commits) == (11, 0, 0, 2)

    ds = o.open_product(repo, "dbzh")
    times = [t for g, t in truth if g == "dbzh"]
    np.testing.assert_array_equal(ds.time.values, np.array(times, dtype="datetime64[ns]"))
    assert ds.DBZH.dtype == np.float32 and ds.DBZH.dims == ("time", "y", "x")
    for i, stamp in enumerate(times):
        data = truth[("dbzh", stamp)]
        np.testing.assert_array_equal(ds.DBZH.isel(time=i).values, data[0])
        np.testing.assert_array_equal(ds.DBZH_quality.isel(time=i).values, data[1])
    assert ds.nodes.values[0] == "bejab,bewid"
    assert ds.start_time.values[0] == np.datetime64(times[0] - datetime.timedelta(minutes=5))
    assert ds.x.values[0] == 500.0 and ds.y.values[0] == -500.0
    assert ds.geotiff_x0.values[0] == 0.0
    assert "laea" in ds.spatial_ref.attrs["proj4"]

    rate = o.open_product(repo, "legacy_rate")
    assert rate.RATE.dims == ("time", "y", "x") and "RATE_quality" not in rate
    stamp = [t for g, t in truth if g == "legacy_rate"][-1]
    np.testing.assert_array_equal(rate.RATE.isel(time=-1).values, truth[("legacy_rate", stamp)][0])
    assert rate.geotiff_x0.values[0] == -1000.0  # the half-pixel corner, kept as found
    assert rate.nodes.values[0] == "uking,frmcl"


def test_decode_separates_no_echo_from_no_data(bucket, repo):
    """Decode separates no echo from no data."""
    source, _, truth = bucket
    o.run_pass(repo, source, products(), DAY1, DAY1, now=NOW)
    raw = o.open_product(repo, "legacy_rate").RATE.isel(time=0)
    decoded = o.decode(raw).values
    assert (decoded[:50, :-40] == 0).all()  # undetect: no rain
    assert np.isnan(decoded[:, -40:]).all()  # nodata
    assert (raw.values[:, -40:] == o.NODATA).all()  # stored bytes unchanged
    dbz = o.decode(o.open_product(repo, "dbzh").DBZH.isel(time=0), undetect=-32.0).values
    assert (dbz[:50, :-40] == -32.0).all() and np.isnan(dbz[:, -40:]).all()


def test_a_rerun_resumes_and_appends_only_new_frames(bucket, repo):
    """A rerun resumes from listed_through and appends only new frames."""
    source, root, truth = bucket
    o.run_pass(repo, source, products(), DAY1, DAY1, now=NOW)
    assert o.read_listed_through(o._read_root(repo, "main")) == DAY1
    again = o.run_pass(repo, source, products(), DAY1, DAY1, now=NOW)
    assert (again.frames, again.commits) == (0, 0)
    more = o.run_pass(repo, source, products(), DAY1, DAY2, now=NOW)
    assert more.frames == 6
    ds = o.open_product(repo, "dbzh")
    assert ds.sizes["time"] == 7 and ds.time.to_index().is_monotonic_increasing
    assert o.read_listed_through(o._read_root(repo, "main")) == DAY2


def test_a_late_frame_is_counted_not_appended(bucket, repo):
    """A frame published after newer ones were stored is counted, not appended."""
    source, root, _ = bucket
    o.run_pass(repo, source, products(), DAY1, DAY2, now=NOW)
    write_frame(root, SMALL["dbzh"], datetime.datetime.combine(DAY1, datetime.time(12, 10)), 99)
    import zarr

    # Listing DAY1 again (a pass resumes from DAY2, so do it directly) finds it late.
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, mode="a")
    result = o.reference_day(session, group, source, DAY1, products())
    assert result.late == 1 and not result.written
    assert group["dbzh"].attrs["late_frames"] == 1


def test_a_file_off_the_grid_is_refused_and_recorded(bucket, repo):
    """A file of another size is refused with its reason; the rest is written."""
    source, root, _ = bucket
    stamp = datetime.datetime.combine(DAY2, datetime.time(12, 20))
    write_frame(root, SMALL["dbzh"], stamp, 7, shape=(600, 600))
    stats = o.run_pass(repo, source, products(), DAY1, DAY2, now=NOW)
    assert (stats.frames, stats.refused) == (11, 1)
    import zarr

    group = zarr.open_group(repo.readonly_session("main").store, mode="r")["dbzh"]
    (reason,) = group.attrs["refused"].values()
    assert "size 600x600" in reason


def test_frames_younger_than_settle_wait(bucket, repo):
    """Frames younger than the settle time wait for a later pass."""
    source, *_ = bucket
    now = datetime.datetime.combine(DAY2, datetime.time(15, 7))
    stats = o.run_pass(repo, source, products(), DAY1, DAY2, now=now)
    assert stats.frames == 11 - 3  # 12:05, 12:10 and 12:15 on DAY2 are under 3 h old
    assert o.read_listed_through(o._read_root(repo, "main")) == DAY1
    stats = o.run_pass(repo, source, products(), DAY1, DAY2, now=NOW)
    assert stats.frames == 3


def test_command_line_writes_a_local_store(bucket, local_config):
    """The command line writes a local store from a source directory."""
    _, root, _ = bucket
    prefix = "bkr/precipradar/cli_opera.icechunk"
    args = ["--prefix", prefix, "--source-dir", str(root), "--products", "dbzh", "legacy_rate",
            "--start", DAY1.isoformat(), "--end", DAY2.isoformat(), "--settle-hours", "0"]  # fmt: skip
    assert o.main(args) == 0
    repo = o.open_writer(prefix, o.Source.local(str(root)))
    assert o.open_product(repo, "dbzh").sizes["time"] == 7

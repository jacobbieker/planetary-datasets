"""The Meta CHMv2 reader, against a small local Icechunk store laid out like the published one."""

from __future__ import annotations

import math
import types

import numpy as np
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import meta_chm as m

SIZE_1X = 1024  # cells across the world at the finest level of the test store
CHUNK = 64


def level_values(factor: int) -> np.ndarray:
    """Heights of one level: row + column mod 200, so every cell is identifiable."""
    n = SIZE_1X // factor
    rows, cols = np.indices((n, n))
    values = ((rows + cols) % 200 + 1).astype("u1")
    chunk = min(CHUNK, n // 2) if factor == 64 else min(CHUNK, n)
    values[:chunk, :chunk] = 0  # the top-left chunk is empty: no tile there
    return values


@pytest.fixture
def repo(tmp_path):
    """A local store with every level, global Web Mercator grids of ``SIZE_1X / factor`` cells."""
    import icechunk

    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "chm")))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    for factor in m.FACTORS:
        n = SIZE_1X // factor
        group = root.create_group(f"{factor}x")
        values = level_values(factor)
        chm = group.create_array(
            "chm",
            shape=(n, n),
            chunks=(min(CHUNK, n // 2),) * 2 if factor == 64 else (min(CHUNK, n),) * 2,
            dtype="u1",
            fill_value=0,
            dimension_names=("y", "x"),
        )
        chm[:] = values
        ref = group.create_array("spatial_ref", shape=(), dtype="i4", fill_value=0)
        step = 2 * m.ORIGIN / n
        ref.attrs["GeoTransform"] = f"{-m.ORIGIN!r} {step!r} 0.0 {m.ORIGIN!r} 0.0 {-step!r}"
    session.commit("test levels")
    return repo


def test_lonlat_to_xy_known_points():
    """The edges and centre of the Web Mercator world."""
    x, y = m.lonlat_to_xy([0.0, 180.0, -180.0, 0.0], [0.0, 0.0, 0.0, m.MAX_LAT])
    np.testing.assert_allclose(x, [0.0, m.ORIGIN, -m.ORIGIN, 0.0], atol=1e-6)
    np.testing.assert_allclose(y, [0.0, 0.0, 0.0, m.ORIGIN], rtol=1e-9, atol=1e-6)
    with pytest.raises(ValueError, match="Web Mercator ends"):
        m.lonlat_to_xy([0.0], [89.0])


def test_open_level_attrs_and_validation(repo):
    """A level opens lazily with the licence, citation and transform; a bad factor is refused."""
    ds = m.open_level(repo, 8)
    assert ds["chm"].dtype == np.uint8 and ds["chm"].shape == (128, 128)
    assert ds.attrs["license"].startswith("CC-BY-4.0")
    assert "Meta" in ds.attrs["attribution"] and "Taylor" in ds.attrs["attribution"]
    assert "2603.06382" in ds.attrs["citation"] and "2304.07213" in ds.attrs["citation"]
    assert ds.attrs["factor"] == 8
    x0, dx, y0, dy = m.geotransform(ds)
    assert (x0, y0) == (-m.ORIGIN, m.ORIGIN) and dx == -dy
    assert dx == pytest.approx(2 * m.ORIGIN / 128)
    with pytest.raises(ValueError, match="factor"):
        m.open_level(repo, 3)


def test_sample_returns_the_containing_cell(repo):
    """Points map to their own cell at each level, and the poles side of the grid is refused."""
    ds = m.open_level(repo, 1)
    # Cell (row 300, column 700): centre in Mercator metres, then to lon/lat.
    step = 2 * m.ORIGIN / SIZE_1X
    x = -m.ORIGIN + (700 + 0.5) * step
    y = m.ORIGIN - (300 + 0.5) * step
    lon = math.degrees(x / m.RADIUS)
    lat = math.degrees(2 * math.atan(math.exp(y / m.RADIUS)) - math.pi / 2)
    assert m.sample(ds, [lon], [lat])[0] == level_values(1)[300, 700]
    coarse = m.open_level(repo, 16)
    assert m.sample(coarse, [lon], [lat])[0] == level_values(16)[300 // 16, 700 // 16]
    with pytest.raises(ValueError, match="Web Mercator ends"):
        m.sample(ds, [0.0], [89.9])


def test_read_window_cells_and_coordinates(repo):
    """The window holds exactly the cells whose centres are inside the box, on 3857 coordinates."""
    ds = m.open_level(repo, 1)
    step = 2 * m.ORIGIN / SIZE_1X
    cols = slice(500, 520)
    rows = slice(200, 230)
    x_edge = (-m.ORIGIN + cols.start * step, -m.ORIGIN + cols.stop * step)
    y_edge = (m.ORIGIN - rows.stop * step, m.ORIGIN - rows.start * step)
    west, east = (math.degrees(v / m.RADIUS) for v in x_edge)
    south, north = (
        math.degrees(2 * math.atan(math.exp(v / m.RADIUS)) - math.pi / 2) for v in y_edge
    )
    window = m.read_window(ds, west=west, south=south, east=east, north=north)
    np.testing.assert_array_equal(window.values, level_values(1)[rows, cols])
    assert window["x"].values[0] == pytest.approx(-m.ORIGIN + (500 + 0.5) * step)
    assert window["y"].values[0] == pytest.approx(m.ORIGIN - (200 + 0.5) * step)
    assert window.dims == ("y", "x") and window["y"].values[0] > window["y"].values[-1]


def test_read_window_edge_cases(repo):
    """A box across 180 is refused; a box smaller than a cell is empty; the world clips."""
    ds = m.open_level(repo, 32)
    with pytest.raises(ValueError, match="across 180"):
        m.read_window(ds, west=170, south=0, east=-170, north=10)
    tiny = m.read_window(ds, west=10.0, south=10.0, east=10.0001, north=10.0001)
    assert tiny.size == 0
    everything = m.read_window(ds, west=-180, south=-85, east=180, north=85)
    assert everything.shape[0] <= 32 and everything.shape[1] == 32


def test_has_tile_tells_a_missing_chunk_from_zero_height(repo):
    """The all-zero north-west chunk is not stored; has_tile reads the chunk size from the store."""
    level = m.open_level(repo, 64)
    assert level["chm"].encoding["chunks"] == (8, 8)
    assert level["chm"].shape == (16, 16)
    assert m.has_tile(repo, -90.0, 45.0, level=level) is False  # chunk (0, 0): not stored
    assert m.has_tile(repo, 90.0, 45.0, level=level) is True
    assert m.has_tile(repo, -90.0, -45.0) is True  # reopens the level itself
    assert m.has_tile(repo, 270.0, -45.0) is True  # longitude wraps
    assert level["chm"].values[0, 0] == 0  # reads as zero all the same


def test_sample_wraps_longitude(repo):
    """Longitudes above 180 are the same cell as their wrapped value."""
    ds = m.open_level(repo, 16)
    np.testing.assert_array_equal(m.sample(ds, [190.0], [10.0]), m.sample(ds, [-170.0], [10.0]))


def test_read_window_refuses_a_window_over_max_bytes(repo):
    """A window bigger than max_bytes points at a coarser level and reads nothing."""
    ds = m.open_level(repo, 1)
    with pytest.raises(ValueError, match="coarser level"):
        m.read_window(ds, west=-100, south=-50, east=100, north=50, max_bytes=1000)


def test_a_replaced_source_raises_stale_reference_without_retrying(repo, monkeypatch):
    """The checksum error is permanent: it is raised as StaleReference after one attempt."""
    calls = []

    def load(self, *args, **kwargs):
        calls.append(1)
        raise RuntimeError(f"the {m._STALE}")

    monkeypatch.setattr(xr.DataArray, "load", load)
    monkeypatch.setattr("time.sleep", lambda s: None)
    with pytest.raises(m.StaleReference, match="replaced"):
        m.read_window(m.open_level(repo, 16), west=-10, south=-10, east=10, north=10)
    assert len(calls) == 1


def test_licence_attr_says_the_licence_is_unverified_upstream(repo):
    """The licence attribute carries the caveat; no WRI credit that nothing supports."""
    ds = m.open_level(repo, 4)
    assert ds.attrs["license"].startswith("CC-BY-4.0") and "unverified" in ds.attrs["license"]
    assert "World Resources" not in ds.attrs["attribution"]


def test_quadkey_matches_the_published_tile_index():
    """Known tiles of tiles.parquet: quadkey 0013113321 is tile x=253, y=78 at zoom 10."""
    x = (-10136161.446840653 + -10097025.688358642) / 2
    y = (16945783.422710434 + 16984919.181192447) / 2
    lon = math.degrees(x / m.RADIUS)
    lat = math.degrees(2 * math.atan(math.exp(y / m.RADIUS)) - math.pi / 2)
    assert m.quadkey(lon, lat) == "0013113321"
    assert len(m.quadkey(13.38, 52.5)) == m.TILE_ZOOM


def test_acquisition_window_from_a_table(tmp_path):
    """Start, end and count come back per quadkey; unknown keys are absent."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.table(
        {
            "quadkey": ["0013113321", "0022222201", "1202102332"],
            "acq_start": ["2019-08-09", "2012-06-11", None],
            "acq_end": ["2019-08-09", "2020-07-20", None],
            "acq_n": pa.array([1, 6, 0], pa.int32()),
        }
    )
    path = tmp_path / "acq.parquet"
    pq.write_table(table, path)
    got = m.acquisition_window(["0013113321", "1202102332", "9999999999"], source=str(path))
    assert got == {
        "0013113321": ("2019-08-09", "2019-08-09", 1),
        "1202102332": (None, None, 0),
    }


def test_open_repo_authorises_the_bucket_container(monkeypatch):
    """open_repo authorises the s3 container, retries transient failures, checks the container."""
    import icechunk

    calls = []
    good = types.SimpleNamespace(
        config=types.SimpleNamespace(virtual_chunk_containers={m.CONTAINER: object()})
    )

    def flaky(storage, **kwargs):
        calls.append(kwargs)
        if len(calls) < 2:
            raise ConnectionError("reset")
        return good

    monkeypatch.setattr(icechunk.Repository, "open", staticmethod(flaky))
    monkeypatch.setattr("time.sleep", lambda s: None)
    assert m.open_repo() is good
    assert len(calls) == 2 and "authorize_virtual_chunk_access" in calls[-1]

    bare = types.SimpleNamespace(config=types.SimpleNamespace(virtual_chunk_containers={}))
    monkeypatch.setattr(icechunk.Repository, "open", staticmethod(lambda storage, **kw: bare))
    with pytest.raises(RuntimeError, match="no virtual chunk container"):
        m.open_repo()


def test_window_is_a_dataarray_of_uint8(repo):
    """The result keeps the stored dtype: no scaling or masking is applied to heights."""
    window = m.read_window(m.open_level(repo, 16), west=-10, south=-10, east=10, north=10)
    assert isinstance(window, xr.DataArray) and window.dtype == np.uint8


def test_a_missing_source_is_not_retried_and_other_errors_are(repo, monkeypatch):
    """FileNotFoundError is permanent (one attempt); a ConnectionError uses every attempt."""
    calls = []

    def failing(error):
        def load(self, *args, **kwargs):
            calls.append(1)
            raise error

        return load

    monkeypatch.setattr("time.sleep", lambda s: None)
    ds = m.open_level(repo, 16)
    box = {"west": -10, "south": -10, "east": 10, "north": 10}
    monkeypatch.setattr(xr.DataArray, "load", failing(FileNotFoundError("gone")))
    with pytest.raises(FileNotFoundError):
        m.read_window(ds, **box)
    assert len(calls) == 1
    calls.clear()
    monkeypatch.setattr(xr.DataArray, "load", failing(ConnectionError("reset")))
    with pytest.raises(ConnectionError):
        m.read_window(ds, retries=3, **box)
    assert len(calls) == 3


def test_default_window_limit_is_256_mib():
    """The constant and the argument default agree."""
    import inspect

    assert m.MAX_BYTES == 256 * 2**20
    assert inspect.signature(m.read_window).parameters["max_bytes"].default == 256 * 2**20

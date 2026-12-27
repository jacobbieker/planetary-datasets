"""Readers for GEBCO, IBCSO and BedMachine, against local Icechunk stores (no network)."""

import types

import numpy as np
import pytest
import rasterio
import xarray as xr
from rasterio.transform import from_origin
from rasterio.windows import Window

from planetary_datasets.providers.virtualized import bedmachine, gebco, ibcso
from planetary_datasets.providers.virtualized import raad_virtual as rv


def pyramid_dataset(ny=8, nx=16, x0=-180.0, y0=90.0, dx=22.5, factors=(2, 4)) -> xr.Dataset:
    """A grid and overviews named like the published stores: ``elevation_x2`` on ``y_x2``."""
    ys = y0 - dx * (np.arange(ny) + 0.5)
    xs = x0 + dx * (np.arange(nx) + 0.5)
    full = np.arange(ny * nx, dtype="f4").reshape(ny, nx) - 40.0
    ds = xr.Dataset({"elevation": (("y", "x"), full)}, coords={"y": ys, "x": xs})
    for f in factors:
        coarse = full.reshape(ny // f, f, nx // f, f).mean(axis=(1, 3))
        ds[f"elevation_x{f}"] = ((f"y_x{f}", f"x_x{f}"), coarse.astype("f4"))
        ds = ds.assign_coords(
            {f"y_x{f}": ys.reshape(-1, f).mean(axis=1), f"x_x{f}": xs.reshape(-1, f).mean(axis=1)}
        )
    return ds


def local_repo(path, ds: xr.Dataset):
    """A local Icechunk repository holding ``ds``, written without fill-value encoding."""
    import icechunk

    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    encoding = {name: {"_FillValue": None} for name in ds.data_vars}
    ds.to_zarr(session.store, mode="w", consolidated=False, encoding=encoding)
    session.commit("test grid")
    return repo


@pytest.fixture
def repo(tmp_path):
    """A local repository holding a small grid and its overviews."""
    return local_repo(tmp_path / "r", pyramid_dataset())


def projected_dataset(names, crs="EPSG:3031", n=40, step=500.0, nodata=None):
    """A square grid in a projected CRS, centred on the origin, one variable per name."""
    ys = step * (n / 2 - np.arange(n) - 0.5)
    xs = step * (np.arange(n) - n / 2 + 0.5)
    base = np.arange(n * n, dtype="f4").reshape(n, n)
    ds = xr.Dataset(
        {name: (("y", "x"), base + 1000 * i) for i, name in enumerate(names)},
        coords={"y": ys, "x": xs},
    )
    if nodata is not None:
        for name, value in nodata.items():
            ds[name] = ds[name].where(ds[name] != 1.0, value)
    return ds


def test_levels_and_plain_names(repo):
    """Levels and plain names."""
    ds = rv.open_dataset(repo)
    assert rv.factors(ds) == [1, 2, 4]
    full = rv.open_level(ds, 1)
    assert list(full.data_vars) == ["elevation"]
    assert full["elevation"].shape == (8, 16)
    assert "y_x2" not in full.dims
    coarse = rv.open_level(ds, 4)
    assert coarse["elevation"].shape == (2, 4)
    assert set(coarse.dims) == {"y", "x"}
    expect = np.arange(128, dtype="f4").reshape(8, 16).reshape(2, 4, 4, 4).mean(axis=(1, 3)) - 40
    np.testing.assert_allclose(coarse["elevation"].values, expect)
    with pytest.raises(KeyError, match="x8"):
        rv.open_level(ds, 8)


def test_open_release_attaches_terms(repo):
    """Open release attaches terms."""
    ds = gebco.open_gebco(2026, factor=2, repo=repo)
    assert ds["elevation"].shape == (4, 8)
    assert ds.attrs["license"] == "other"
    assert "public domain" in ds.attrs["license_note"].lower()
    assert ds.attrs["doi"] == "10.5285/4f68d5c7-45eb-f999-e063-7086abc036fa"
    assert ds.attrs["attribution"] == "GEBCO Compilation Group (2026) GEBCO 2026 Grid"
    assert "doi:10.5285/4f68d5c7" in ds.attrs["citation"]
    assert ds.attrs["crs"] == "EPSG:4326"
    assert ds.attrs["source"] == "https://data.source.coop/ausantarctic/gebco/virtual/gebco-2026"


def test_gebco_editions_and_prefixes():
    """Gebco editions and prefixes."""
    assert sorted(gebco.EDITIONS) == [2024, 2025, 2026]
    assert gebco.release(2024).prefix == "ausantarctic/gebco/virtual/gebco-2024/icechunk"
    assert gebco.EDITIONS[2025].endswith("37c52e96-24ea-67ce-e063-7086abc05f29")
    with pytest.raises(ValueError, match="2023"):
        gebco.release(2023)
    with pytest.raises(ValueError, match="2024"):
        gebco.tid_url(2024)
    assert gebco.tid_url(2026).endswith("/gebco-2026/gebco_2026_tid.tif")


def test_sample_nearest_and_outside(repo):
    """Sample nearest and outside."""
    ds = gebco.open_gebco(2026, repo=repo)
    # Cell (row 0, col 0) centre is (-168.75, 78.75); row 3, col 8 is (11.25, 11.25).
    values = gebco.sample(ds, [-168.75, 11.25, 11.0, 10.0], [78.75, 11.25, 11.0, 95.0])
    full = np.arange(128, dtype="f4").reshape(8, 16) - 40
    assert values[0] == full[0, 0]
    assert values[1] == full[3, 8]
    assert values[2] == full[3, 8]  # inside the same cell
    assert np.isnan(values[3])  # latitude beyond the grid


def test_sample_projected_grid():
    """Sample projected grid."""
    ys = 250_000 - 500.0 * (np.arange(1000) + 0.5)  # 250 km down to -250 km
    xs = -250_000 + 500.0 * (np.arange(1000) + 0.5)
    da = xr.DataArray(
        np.add.outer(np.arange(1000), np.arange(1000) / 1000.0).astype("f4"),
        dims=("y", "x"),
        coords={"y": ys, "x": xs},
    )
    # The South Pole projects to the origin of EPSG:3031: the corner of four cells.
    out = rv.sample_points(da, [0.0, 0.0], [-90.0, -89.0], crs="EPSG:3031")
    assert out.shape == (2,)
    assert not np.isnan(out).any()
    assert out[0] != out[1]
    far = rv.sample_points(da, [0.0], [-60.0], crs="EPSG:3031")  # 3,300 km out
    assert np.isnan(far).all()


def fake_repo(containers):
    """An object with the one thing ``open_repo`` inspects: the virtual chunk containers."""
    return types.SimpleNamespace(config=types.SimpleNamespace(virtual_chunk_containers=containers))


def test_open_repo_retries_transient_failures(monkeypatch):
    """Open repo retries transient failures and authorises the HTTPS container."""
    import icechunk

    calls = []
    good = fake_repo({rv.SOURCE_URL: object()})

    def flaky(storage, **kwargs):
        calls.append(kwargs)
        if len(calls) < 3:
            raise ConnectionError("reset")
        return good

    monkeypatch.setattr(icechunk.Repository, "open", staticmethod(flaky))
    monkeypatch.setattr("time.sleep", lambda s: None)
    assert rv.open_repo("ausantarctic/gebco/virtual/gebco-2026/icechunk") is good
    assert len(calls) == 3
    assert "authorize_virtual_chunk_access" in calls[-1]


def test_open_repo_refuses_a_store_without_the_container(monkeypatch):
    """A repository that does not persist the HTTPS container could not read its chunks."""
    import icechunk

    other = fake_repo({"s3://elsewhere/": object()})
    monkeypatch.setattr(icechunk.Repository, "open", staticmethod(lambda storage, **kw: other))
    with pytest.raises(RuntimeError, match="no virtual chunk container"):
        rv.open_repo("ausantarctic/gebco/virtual/gebco-2026/icechunk")


def test_http_access_missing_fails_loudly(monkeypatch):
    """An icechunk without HttpAccess is an error, not a None credential."""
    import icechunk

    monkeypatch.setattr(icechunk, "credentials", types.SimpleNamespace())
    with pytest.raises(RuntimeError, match="HttpAccess"):
        rv.authorized_containers()


def write_tid(path, codes: np.ndarray, west=-180.0, north=90.0) -> None:
    """Write a uint8 GeoTIFF on the real 15 arc-second grid, sparse except for ``codes``.

    ``codes`` is placed with its top-left cell at (``west``, ``north``).
    """
    ny, nx = codes.shape
    step = gebco.GRID_STEP
    row0 = int(round((90.0 - north) / step))
    col0 = int(round((west + 180.0) / step))
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=gebco.GRID_SHAPE[1],
        height=gebco.GRID_SHAPE[0],
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(-180, 90, step, step),
        nodata=127,
        tiled=True,
        blockxsize=256,
        blockysize=256,
        compress="deflate",
        SPARSE_OK="TRUE",
    ) as out:
        out.write(codes, 1, window=Window(col0, row0, nx, ny))


@pytest.fixture
def tid_file(tmp_path):
    """A TID COG with a 60 x 40 cell patch at 142.0E, 11.5N: land, multibeam, gravity, unknown."""
    codes = np.full((40, 60), 40, dtype="uint8")
    codes[:, :10] = 0
    codes[:10, 10:30] = 11
    codes[10:15, 10:30] = 70
    path = tmp_path / "tid.tif"
    write_tid(path, codes, west=142.0, north=11.5)
    return path, codes


def test_read_tid_window_and_masks(tid_file):
    """Read tid window and masks."""
    path, codes = tid_file
    tid = gebco.read_tid(
        2026, west=142.0, south=11.5 - 40 / 240, east=142.0 + 60 / 240, north=11.5, source=str(path)
    )
    assert tid.shape == (40, 60)
    np.testing.assert_array_equal(tid.values, codes)
    assert tid["x"].values[0] == pytest.approx(142.0 + 0.5 / 240)
    assert tid["y"].values[0] == pytest.approx(11.5 - 0.5 / 240)
    assert tid.attrs["doi"] == gebco.EDITIONS[2026]
    assert tid.attrs["license"] == "other"
    assert gebco.is_measured(tid).sum() == 10 * 20
    assert gebco.is_interpolated(tid).sum() == 40 * 60 - 400 - 200 - 100
    assert gebco.confidence_mask(tid).sum() == 400 + 200
    assert gebco.confidence_mask(tid, include_unknown=True).sum() == 400 + 200 + 100
    assert not gebco.is_measured(np.array([127, 0, 41])).any()


def test_read_tid_rejects_bad_requests(tid_file, tmp_path):
    """Read tid rejects bad requests: edition, box, grid and absent files."""
    path, _ = tid_file
    box = {"west": 142.0, "south": 11.3, "east": 142.1, "north": 11.5}
    with pytest.raises(ValueError, match="no TID grid for 2024"):
        gebco.read_tid(2024, source=str(path), **box)  # a 2024 DOI must not label this file
    with pytest.raises(ValueError, match="no TID grid"):
        gebco.read_tid(1999, source=str(path), **box)
    with pytest.raises(ValueError, match="antimeridian"):
        gebco.read_tid(2026, source=str(path), **{**box, "west": 179.0, "east": -179.0})
    with pytest.raises(ValueError, match="inside the grid"):
        gebco.read_tid(2026, source=str(path), **{**box, "north": 95.0})
    with pytest.raises(ValueError, match="inside the grid"):
        gebco.read_tid(2026, source=str(path), **{**box, "east": 190.0})
    with rasterio.open(
        tmp_path / "small.tif",
        "w",
        driver="GTiff",
        width=360,
        height=180,
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(-180, 90, 1, 1),
    ) as out:
        out.write(np.zeros((180, 360), "uint8"), 1)
    with pytest.raises(ValueError, match="not on the GEBCO grid"):
        gebco.read_tid(2026, source=str(tmp_path / "small.tif"), **box)
    with pytest.raises(FileNotFoundError):
        gebco.read_tid(2026, source=str(tmp_path / "absent.tif"), retries=1, **box)


def test_tid_aligned_with_the_elevation_grid(tid_file):
    """Tid aligned with the elevation grid, and a shifted one is refused."""
    path, _ = tid_file
    tid = gebco.read_tid(2026, west=142.0, south=11.4, east=142.1, north=11.5, source=str(path))
    step = gebco.GRID_STEP
    ys = 90 - step * (np.arange(43200) + 0.5)
    xs = -180 + step * (np.arange(86400) + 0.5)
    elevation = xr.Dataset(coords={"y": ys, "x": xs})
    gebco.check_aligned(tid, elevation)
    shifted = tid.assign_coords(x=tid["x"] + step / 2)
    with pytest.raises(ValueError, match="not cells of the elevation"):
        gebco.check_aligned(shifted, elevation)
    with pytest.raises(ValueError, match="outside"):
        gebco.check_aligned(tid.assign_coords(x=tid["x"] + 400.0), elevation)


def test_tid_groups_partition_the_codes():
    """Tid groups partition the codes."""
    codes = sorted(c for group in gebco.TID_GROUPS.values() for c in group)
    assert codes == sorted(gebco.TID_CODES)
    assert gebco.TID_GROUPS["direct"][:2] == (10, 11)
    assert 40 in gebco.TID_GROUPS["indirect"] and 70 in gebco.TID_GROUPS["unknown"]


def test_ibcso_releases():
    """Ibcso releases."""
    assert ibcso.release("2026").prefix == ("ausantarctic/ibcso/virtual/ibcso-annual-2026/icechunk")
    assert ibcso.release("v1").crs == "EPSG:3031"
    assert ibcso.release("v1").license == "CC-BY-3.0"
    assert ibcso.release("v2").license == "CC-BY-4.0"
    assert ibcso.release("v2").doi == "10.1594/PANGAEA.937574"
    assert "10.1038/s41597-022-01366-7" in ibcso.release("2025").citation
    with pytest.raises(ValueError, match="2019"):
        ibcso.release("2019")


def centred_on(lon, lat, names, crs="EPSG:3031", n=40, step=500.0, **kwargs):
    """A projected grid with a cell centre exactly on (lon, lat), at row n/2, column n/2."""
    from pyproj import Transformer

    x, y = Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform(lon, lat)
    ds = projected_dataset(names, crs=crs, n=n, step=step, **kwargs)
    ds = ds.assign_coords(
        x=x + step * (np.arange(n) - n // 2), y=y + step * (n // 2 - np.arange(n))
    )
    return ds, (x, y)


def test_projected_round_trip_at_known_coordinates(tmp_path):
    """A point on a cell centre, and points a known number of metres away, find their cells."""
    from pyproj import Transformer

    ds, (x, y) = centred_on(106.8, -75.1, ["bed", "ice_surface"])
    repo = local_repo(tmp_path / "bm", ds)
    out = ibcso.open_ibcso("v1", repo=repo)
    base = ds["bed"].values
    assert ibcso.sample(out, [106.8], [-75.1])[0] == base[20, 20]
    back = Transformer.from_crs("EPSG:3031", "EPSG:4326", always_xy=True)
    lon, lat = back.transform(x + 3 * 500.0 + 120.0, y - 2 * 500.0 - 100.0)  # three east, two south
    assert ibcso.sample(out, [lon], [lat])[0] == base[22, 23]
    assert ibcso.sample(out, [lon], [lat], variable="ice_surface")[0] == base[22, 23] + 1000
    lon, lat = back.transform(x + 100_000.0, y)  # 100 km east: off this 20 km grid
    assert np.isnan(ibcso.sample(out, [lon], [lat])).all()


def test_ibcso_v1_masks_inf_and_sid_nodata(tmp_path):
    """v1 elevations store +inf and ``sid`` -3.4e38 as nodata; both read as NaN."""
    ds, _ = centred_on(110.0, -66.0, ["bed", "ice_surface", "sid"])
    ds["bed"][20, 21] = np.inf
    ds["sid"][20, 21] = -3.4028235e38
    out = ibcso.open_ibcso("v1", repo=local_repo(tmp_path / "v1", ds))
    assert out.attrs["crs"] == "EPSG:3031" and out.attrs["license"] == "CC-BY-3.0"
    assert np.isnan(out["bed"].values[20, 21]) and np.isnan(out["sid"].values[20, 21])
    assert out["bed"].values[20, 20] == ds["bed"].values[20, 20]
    assert out["sid"].values[20, 20] == ds["sid"].values[20, 20]


def test_ibcso_annual_masks_int16_nodata(tmp_path):
    """The annual releases' -32768 is NaN in ``bed``, ``tid`` and ``rid``."""
    ds, _ = centred_on(110.0, -66.0, ["bed", "ice_surface", "rid", "tid"], crs="EPSG:9354")
    for name in ("bed", "tid", "rid"):
        ds[name][3, 4] = -32768.0
    out = ibcso.open_ibcso("2026", repo=local_repo(tmp_path / "a", ds))
    for name in ("bed", "tid", "rid"):
        assert np.isnan(out[name].values[3, 4])
        assert np.isfinite(out[name].values[3, 5])
    assert out.attrs["crs"] == "EPSG:9354"


def test_vertical_datum_and_sign_attrs(tmp_path):
    """Every elevation variable says what its datum is and that positive is up."""
    ds, _ = centred_on(110.0, -66.0, ["bed", "ice_surface", "surface", "thickness"])
    gebco_ds = gebco.open_gebco(2026, repo=local_repo(tmp_path / "g", pyramid_dataset()))
    assert gebco_ds["elevation"].attrs["positive"] == "up"
    assert "mean sea level" in gebco_ds["elevation"].attrs["vertical_datum"]
    ib = ibcso.open_ibcso("2025", repo=local_repo(tmp_path / "i", ds))
    for name in ("bed", "ice_surface"):
        assert ib[name].attrs["positive"] == "up"
        assert "not stated" in ib[name].attrs["vertical_datum"]
    assert "vertical_datum" not in ib["thickness"].attrs
    bm = bedmachine.open_bedmachine(repo=local_repo(tmp_path / "b", ds))
    for name in ("bed", "surface"):
        assert bm[name].attrs["positive"] == "up"
        assert "EIGEN-6C4" in bm[name].attrs["vertical_datum"]
    datums = {
        gebco_ds["elevation"].attrs["vertical_datum"],
        ib["bed"].attrs["vertical_datum"],
        bm["bed"].attrs["vertical_datum"],
    }
    assert len(datums) == 3  # three products, three datum statements: not to be differenced


def test_gebco_sign_and_nodata(tmp_path):
    """Depths are negative; -32767 without a stored fill value still reads as NaN."""
    ds = pyramid_dataset(factors=()).astype({"elevation": "int16"})
    ds["elevation"][0, 0] = gebco.NODATA
    ds["elevation"][1, 1] = -4321
    ds["elevation"][1, 2] = 2500
    assert "_FillValue" not in ds["elevation"].encoding
    out = gebco.open_gebco(2026, repo=local_repo(tmp_path / "n", ds))
    assert np.isnan(out["elevation"].values[0, 0])
    lon = [-180 + 22.5 * 0.5, -180 + 22.5 * 1.5, -180 + 22.5 * 2.5]
    lat = [90 - 22.5 * 0.5, 90 - 22.5 * 1.5, 90 - 22.5 * 1.5]
    values = gebco.sample(out, lon, lat)
    assert np.isnan(values[0])
    assert values[1] == -4321 and values[2] == 2500
    raw = rv.sample_points(ds["elevation"], lon[:1], lat[:1], nodata=gebco.NODATA)
    assert np.isnan(raw).all()  # the explicit mask works on a raw array too


def test_sample_points_longitudes_and_axes():
    """Longitudes wrap into the grid's range; ascending ``y`` works; spacing is checked."""
    ys = np.arange(-85.0, 90.0, 10.0)  # ascending
    xs = np.arange(-175.0, 180.0, 10.0)
    values = np.arange(ys.size * xs.size, dtype="f4").reshape(ys.size, xs.size)
    da = xr.DataArray(values, dims=("y", "x"), coords={"y": ys, "x": xs})
    expected = values[2, 3]  # lat -65, lon -145
    assert rv.sample_points(da, [-145.0], [-65.0])[0] == expected
    assert rv.sample_points(da, [215.0], [-65.0])[0] == expected  # 215 E is -145
    assert rv.sample_points(da, [-505.0], [-65.0])[0] == expected
    assert np.isnan(rv.sample_points(da, [0.0], [95.0])).all()
    east = da.assign_coords(x=xs + 180.0)  # a 5..355 grid
    assert rv.sample_points(east, [-145.0], [-65.0])[0] == values[2, 21]  # 215 on 5..355
    ragged = da.assign_coords(x=np.r_[xs[:-1], 179.0])
    with pytest.raises(ValueError, match="regularly spaced"):
        rv.sample_points(ragged, [0.0], [0.0])


def test_bedmachine_terms_and_codes(repo):
    """Bedmachine terms and codes."""
    ds = bedmachine.open_bedmachine(repo=repo)
    assert ds.attrs["doi"] == "10.5067/POJQI54A45HX"
    assert ds.attrs["license"] == "other"
    assert "cited" in ds.attrs["license_note"]
    assert "10.1038/s41561-019-0510-8" in ds.attrs["citation"]
    assert bedmachine.release().prefix.endswith("bedmachine-v4.1/icechunk")
    assert bedmachine.MASK[3] == "floating ice"
    assert bedmachine.SOURCE[8] == "IceBoost"


def test_bedmachine_masks_minus_9999(tmp_path):
    """BedMachine's -9999 is NaN in the float fields; the code fields are untouched."""
    names = ["bed", "surface", "thickness", "firn", "errbed", "mask"]
    ds, _ = centred_on(106.8, -75.1, names)
    for name in names:
        ds[name][3, 4] = -9999.0
    out = bedmachine.open_bedmachine(repo=local_repo(tmp_path / "bm9", ds))
    for name in ("bed", "surface", "thickness", "firn", "errbed"):
        assert np.isnan(out[name].values[3, 4]) and np.isfinite(out[name].values[3, 5])
    assert out["mask"].values[3, 4] == -9999.0  # codes are not masked
    assert out.attrs["crs"] == "EPSG:3031"


def test_sample_points_at_the_antimeridian():
    """The wrap meridian resolves to a cell of the grid's edge; no point sits on a cell tie."""
    xs = np.arange(-179.5, 180.0, 1.0)
    ys = np.arange(89.5, -90.0, -1.0)
    values = np.arange(ys.size * xs.size, dtype="f4").reshape(ys.size, xs.size)
    da = xr.DataArray(values, dims=("y", "x"), coords={"y": ys, "x": xs})
    lat = -0.3  # inside the row of latitude -0.5
    out = rv.sample_points(da, [-180.0, 180.0, 179.9, -179.9, 540.1], [lat] * 5)
    edge = {values[90, 0], values[90, -1]}  # -180 and 180 are the same meridian, an edge
    assert out[0] in edge and out[0] == out[1]
    assert out[2] == values[90, -1] and out[3] == values[90, 0]
    assert out[4] == values[90, 0]  # 540.1 wraps to -179.9
    assert rv.sample_points(da, [0.2], [89.9])[0] == values[0, 180]
    assert rv.sample_points(da, [-0.2], [-89.9])[0] == values[-1, 179]

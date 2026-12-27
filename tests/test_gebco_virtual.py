"""Readers for GEBCO, IBCSO and BedMachine, against local Icechunk stores (no network)."""

import numpy as np
import pytest
import rasterio
import xarray as xr
from rasterio.transform import from_origin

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


@pytest.fixture
def repo(tmp_path):
    """A local repository holding a small grid and its overviews."""
    import icechunk

    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "r")))
    session = repo.writable_session("main")
    pyramid_dataset().to_zarr(session.store, mode="w", consolidated=False)
    session.commit("test grid")
    return repo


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


def test_open_repo_retries_transient_failures(monkeypatch, repo):
    """Open repo retries transient failures."""
    import icechunk

    calls = []
    real_open = icechunk.Repository.open

    def flaky(storage, **kwargs):
        calls.append(kwargs)
        if len(calls) < 3:
            raise ConnectionError("reset")
        return repo

    monkeypatch.setattr(icechunk.Repository, "open", staticmethod(flaky))
    monkeypatch.setattr("time.sleep", lambda s: None)
    assert rv.open_repo("ausantarctic/gebco/virtual/gebco-2026/icechunk") is repo
    assert len(calls) == 3
    assert "authorize_virtual_chunk_access" in calls[-1]
    assert real_open is not None


def write_tid(path, codes: np.ndarray) -> None:
    """Write a one-band uint8 GeoTIFF covering the globe."""
    ny, nx = codes.shape
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=nx,
        height=ny,
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(-180, 90, 360 / nx, 180 / ny),
        nodata=127,
    ) as out:
        out.write(codes, 1)


def test_read_tid_window_and_masks(tmp_path):
    """Read tid window and masks."""
    codes = np.full((180, 360), 41, dtype="uint8")  # one degree per cell
    codes[:, :90] = 0
    codes[80:90, 200:210] = 11
    codes[90:95, 200:210] = 70
    codes[0, 0] = 127
    path = tmp_path / "tid.tif"
    write_tid(path, codes)
    tid = gebco.read_tid(2026, west=20.0, south=-5.0, east=30.0, north=10.0, source=str(path))
    assert tid.shape == (15, 10)
    assert tid["x"].values[0] == 20.5 and tid["y"].values[0] == 9.5
    assert tid.attrs["doi"] == gebco.EDITIONS[2026]
    assert tid.attrs["license"] == "other"
    assert gebco.is_measured(tid).sum() == 10 * 10
    assert gebco.is_interpolated(tid).sum() == 15 * 10 - 100 - 50
    keep = gebco.confidence_mask(tid)
    assert keep.sum() == 100
    assert gebco.confidence_mask(tid, include_unknown=True).sum() == 150
    assert not gebco.is_measured(np.array([127, 0, 41])).any()


def test_read_tid_missing_file_is_an_error(tmp_path):
    """Read tid missing file is an error."""
    with pytest.raises(rasterio.errors.RasterioIOError):
        gebco.read_tid(
            2026, west=0, south=0, east=1, north=1, source=str(tmp_path / "absent.tif"), retries=1
        )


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


def test_ibcso_sample_uses_the_release_crs(repo):
    """Ibcso sample uses the release crs."""
    ds = ibcso.open_ibcso("v1", repo=repo)
    assert ds.attrs["crs"] == "EPSG:3031" and ds.attrs["license"] == "CC-BY-3.0"
    # The test grid is in degrees, so a projected sample falls off it: NaN, not an error.
    assert np.isnan(ibcso.sample(ds, [10.0], [-70.0], variable="elevation")).all()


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

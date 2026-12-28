"""Copernicus DEM GLO-30 reader against small local tiles laid out like the mirror."""

from __future__ import annotations

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from planetary_datasets.providers.virtualized import copernicus_dem as cd


def write_tile(root, tile, west, south, cols, asset="DEM", dtype="float32", fill=None):
    """Write one tile with 3600 rows and ``cols`` columns; the value encodes row and column."""
    folder = root / tile
    folder.mkdir(parents=True, exist_ok=True)
    rows = np.arange(cd.ROWS, dtype="f4")[:, None]
    values = rows * 10.0 + np.arange(cols, dtype="f4")[None, :] / 1000.0
    if fill is not None:
        values = np.full((cd.ROWS, cols), fill)
    with rasterio.open(
        folder / f"{tile}_{asset}.tif",
        "w",
        driver="GTiff",
        height=cd.ROWS,
        width=cols,
        count=1,
        dtype=dtype,
        crs="EPSG:4326",
        transform=from_origin(west, south + 1, 1.0 / cols, 1.0 / cd.ROWS),
    ) as dst:
        dst.write(values.astype(dtype), 1)


@pytest.fixture
def root(tmp_path):
    """Two tiles of different widths: one at low latitude and one at 60 N."""
    write_tile(tmp_path, "N01_E034", 34, 1, 3600)
    write_tile(tmp_path, "N60_W010", -10, 60, 1800)
    return tmp_path


def test_tile_id_names_the_south_west_corner():
    """Negative degrees floor towards the south and west; the poles and 180 stay in a tile."""
    assert cd.tile_id(34.525, 1.125) == "N01_E034"
    assert cd.tile_id(-0.5, -0.5) == "S01_W001"
    assert cd.tile_id(-9.99, 60.0) == "N60_W010"
    assert cd.tile_id(180.0, 90.0) == "N89_E179"
    with pytest.raises(ValueError, match="outside the globe"):
        cd.tile_id(200.0, 0.0)


def test_tile_url_and_unknown_asset():
    """The URL follows the mirror layout and an unknown asset is refused."""
    assert cd.tile_url("N01_E034", "hem").endswith("/N01_E034/N01_E034_HEM.tif")
    with pytest.raises(ValueError, match="unknown asset"):
        cd.tile_url("N01_E034", "dsm")


def test_read_box_returns_one_array_per_tile_with_the_terms(root):
    """A box over the low-latitude tile reads the right pixels and carries licence and credit."""
    out = cd.read_box("dem", west=34.0, south=1.9, east=34.001, north=2.0, root=str(root))
    assert list(out) == ["N01_E034"]
    da = out["N01_E034"]
    assert da.shape == (360, 4)
    assert float(da.lon[0]) == pytest.approx(34.0 + 0.5 / 3600)
    assert float(da.lat[0]) == pytest.approx(2.0 - 0.5 / 3600)
    assert float(da.values[0, 0]) == pytest.approx(0.0)
    assert float(da.values[1, 3]) == pytest.approx(10.003, abs=1e-3)
    assert "DLR e.V." in da.attrs["attribution"] and "10.5270/ESA-c5d3d65" in da.attrs["citation"]
    assert "do not incur any liability" in da.attrs["liability_notice"]
    assert da.attrs["license"].startswith("COP-DEM-GLO-30-F")


def test_read_box_keeps_tiles_of_different_widths_apart(root):
    """A box over two latitude bands gives two arrays with different longitude spacing."""
    out = cd.read_box("dem", west=-10.0, south=60.0, east=-9.5, north=60.5, root=str(root))
    assert set(out) == {"N60_W010"}
    assert out["N60_W010"].shape == (1800, 900)
    assert float(np.diff(out["N60_W010"].lon.values[:2])[0]) == pytest.approx(1.0 / 1800)


def test_missing_tiles_are_ocean_and_left_out(root):
    """A box with no tile gives an empty dict, not an error."""
    assert cd.read_box("dem", west=100.0, south=10.0, east=100.5, north=10.5, root=str(root)) == {}
    two = cd.read_box("dem", west=34.5, south=1.5, east=36.5, north=1.9, root=str(root))
    assert list(two) == ["N01_E034"]


def test_read_box_rejects_bad_boxes(root):
    """An inverted, across-180 or oversized box is refused."""
    with pytest.raises(ValueError, match="west < east"):
        cd.read_box("dem", west=10.0, south=0.0, east=9.0, north=1.0, root=str(root))
    with pytest.raises(ValueError, match="max_tiles"):
        cd.read_box("dem", west=0.0, south=0.0, east=10.0, north=10.0, root=str(root), max_tiles=4)


def test_sample_reads_the_containing_pixel_and_nan_for_ocean(root):
    """Points read the pixel that contains them, wrap longitude and give NaN with no tile."""
    got = cd.sample("dem", [34.0, 34.525, 394.525, 100.0], [1.9999, 1.5, 1.5, 10.0], root=str(root))
    assert got[0] == pytest.approx(0.0, abs=1e-3)
    row = int((2.0 - 1.5) * cd.ROWS)
    col = int(0.525 * 3600)
    assert got[1] == pytest.approx(row * 10.0 + col / 1000.0, abs=1e-2)
    assert got[2] == pytest.approx(got[1])
    assert np.isnan(got[3])
    with pytest.raises(ValueError, match="latitude"):
        cd.sample("dem", [0.0], [91.0], root=str(root))


def test_height_error_edited_pixels_become_nan(tmp_path):
    """HEM marks edited pixels with -32767, which is read as NaN; masks keep their integers."""
    write_tile(tmp_path, "N01_E034", 34, 1, 360, asset="HEM", fill=cd.EDITED)
    write_tile(tmp_path, "N01_E034", 34, 1, 360, asset="WBM", dtype="uint8", fill=2)
    hem = cd.read_box("hem", west=34.0, south=1.0, east=34.01, north=1.01, root=str(tmp_path))
    assert np.isnan(hem["N01_E034"].values).all()
    wbm = cd.read_box("wbm", west=34.0, south=1.0, east=34.01, north=1.01, root=str(tmp_path))
    assert wbm["N01_E034"].dtype == np.uint8 and int(wbm["N01_E034"].values[0, 0]) == 2


def test_a_file_that_is_not_a_tile_is_refused_without_retry(tmp_path, monkeypatch):
    """A wrong grid is permanent: no sleep, and the ValueError is raised as itself."""
    folder = tmp_path / "N01_E034"
    folder.mkdir()
    with rasterio.open(
        folder / "N01_E034_DEM.tif",
        "w",
        driver="GTiff",
        height=10,
        width=10,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(34, 2, 0.1, 0.1),
    ) as dst:
        dst.write(np.zeros((10, 10), "f4"), 1)
    slept = []
    monkeypatch.setattr("time.sleep", slept.append)
    with pytest.raises(ValueError, match="not a GLO-30 tile"):
        cd.read_box("dem", west=34.0, south=1.0, east=34.5, north=1.5, root=str(tmp_path))
    assert slept == []


def test_every_licence_duty_is_in_the_attrs(root):
    """Attribution, the adapted-data notice, liability, no endorsement and onward duty travel."""
    da = cd.read_box("dem", west=34.0, south=1.0, east=34.01, north=1.01, root=str(root))[
        "N01_E034"
    ]
    assert da.attrs["license"] == cd.LICENSE and "Full, Free & Open" in cd.LICENSE
    assert da.attrs["attribution"] == cd.ATTRIBUTION
    assert da.attrs["attribution_if_modified"].startswith("produced using Copernicus WorldDEM-30")
    assert da.attrs["liability_notice"] == cd.LIABILITY_NOTICE
    assert "not endorsed" in da.attrs["no_endorsement"]
    assert "bound by the same obligations" in da.attrs["onward_recipients"]


def test_full_url_follows_the_mirror_layout():
    """The default root is the Source Coop mirror."""
    assert cd.tile_url("S01_W001") == (
        "https://data.source.coop/portolan-mirrors/copernicus-dem/glo-30-2024-1/"
        "S01_W001/S01_W001_DEM.tif"
    )


def test_edm_and_flm_keep_their_integers(tmp_path):
    """The editing and filling masks are returned as uint8, 0 included."""
    for asset, value in (("EDM", 0), ("FLM", 3)):
        write_tile(tmp_path, "N01_E034", 34, 1, 360, asset=asset, dtype="uint8", fill=value)
    for asset, value in (("edm", 0), ("flm", 3)):
        out = cd.read_box(asset, west=34.0, south=1.0, east=34.01, north=1.01, root=str(tmp_path))
        arr = out["N01_E034"]
        assert arr.dtype == np.uint8 and int(arr.values[0, 0]) == value


def test_box_edges_and_poles(tmp_path):
    """A box that ends exactly on a tile edge reads one tile; 90 N and 180 E hit the last tiles."""
    write_tile(tmp_path, "N01_E034", 34, 1, 3600)
    write_tile(tmp_path, "N89_E179", 179, 89, 360)
    write_tile(tmp_path, "S90_E000", 0, -90, 360)
    out = cd.read_box("dem", west=34.0, south=1.0, east=35.0, north=2.0, root=str(tmp_path))
    assert list(out) == ["N01_E034"] and out["N01_E034"].shape == (3600, 3600)
    out = cd.read_box("dem", west=179.5, south=89.5, east=180.0, north=90.0, root=str(tmp_path))
    assert list(out) == ["N89_E179"] and out["N89_E179"].shape == (1800, 180)
    assert not np.isnan(cd.sample("dem", [179.9], [90.0], root=str(tmp_path))[0])
    assert not np.isnan(cd.sample("dem", [0.5], [-90.0], root=str(tmp_path))[0])


def test_a_tile_in_the_wrong_place_is_refused(tmp_path):
    """A tile whose extent is not the cell its name says is a permanent error."""
    write_tile(tmp_path, "N01_E034", 40, 1, 3600)
    with pytest.raises(ValueError, match="not a GLO-30 tile N01_E034"):
        cd.read_box("dem", west=34.0, south=1.0, east=34.5, north=1.5, root=str(tmp_path))


def test_zero_retries_is_an_error_not_ocean(root):
    """Nothing attempted must not read as a missing tile."""
    with pytest.raises(ValueError, match="at least 1"):
        cd.read_box("dem", west=34.0, south=1.0, east=34.5, north=1.5, root=str(root), retries=0)


def test_180_east_wraps_to_the_west_180_tile_and_90_north_clamps(tmp_path):
    """Longitude 180 is longitude -180 (tile W180); latitude 90 reads the top row of tile N89."""
    write_tile(tmp_path, "N89_W180", -180, 89, 360)
    write_tile(tmp_path, "N89_E179", 179, 89, 360)
    got = cd.sample("dem", [180.0, 179.5], [90.0, 90.0], root=str(tmp_path))
    assert got[0] == pytest.approx(0.0, abs=1e-3)  # row 0, column 0 of N89_W180
    assert got[1] == pytest.approx(0.0 + 180 / 1000.0, abs=1e-3)  # row 0, column 180 of N89_E179
    assert cd.tile_id(180.0, 90.0) == "N89_E179"


def test_with_retries_below_one_makes_no_attempt():
    """The reader's retries<1 error relies on with_retries returning None without trying."""
    from planetary_datasets.common.download import with_retries

    calls = []
    assert with_retries(lambda: calls.append(1), "x", retries=0, backoff=0.0) is None
    assert calls == []

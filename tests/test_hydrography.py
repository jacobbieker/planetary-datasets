"""SWORD, HydroLAKES, LakeATLAS and GLOBathy readers, against small local files."""

from __future__ import annotations

import zipfile

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
import shapely
from rasterio.transform import Affine

from planetary_datasets.providers.virtualized import hydrography as hy

BOX = {"west": 9.0, "south": 47.0, "east": 10.0, "north": 48.0}


def bbox(xmin, ymin, xmax, ymax):
    """A ``bbox`` struct value."""
    return {"xmin": xmin, "ymin": ymin, "xmax": xmax, "ymax": ymax}


def write_table(path, columns):
    """Write a GeoParquet-like table, making the parent folder."""
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table(columns), path)


@pytest.fixture
def sword_root(tmp_path):
    """One region file with two reaches, one inside the box and one far away."""
    write_table(
        tmp_path / "reaches" / "eu" / "eu.parquet",
        {
            "reach_id": [1, 2],
            "width": [120.0, 30.0],
            "geometry": [
                shapely.to_wkb(shapely.Point(9.5, 47.5)),
                shapely.to_wkb(shapely.Point(30, 50)),
            ],
            "bbox": [bbox(9.4, 47.4, 9.6, 47.6), bbox(30, 50, 30.1, 50.1)],
        },
    )
    return str(tmp_path)


def test_read_sword_filters_by_box_and_carries_the_terms(sword_root):
    """Only the reach inside the box is read; no geometry unless asked; licence in the metadata."""
    table = hy.read_sword("eu", root=sword_root, **BOX)
    assert table.column("reach_id").to_pylist() == [1]
    assert "geometry" not in table.column_names
    meta = {k.decode(): v.decode() for k, v in table.schema.metadata.items()}
    assert meta["license"] == "CC-BY-4.0" and "10.5281/zenodo.23870877" in meta["citation"]
    assert hy.read_sword("eu", root=sword_root).num_rows == 2
    assert "geometry" in hy.read_sword("eu", root=sword_root, geometry=True).column_names
    assert hy.read_sword("eu", root=sword_root, columns=["width"], **BOX).column_names == ["width"]


def test_read_sword_input_checks(sword_root):
    """Unknown region, kind or column, partial, antimeridian and oversized reads raise."""
    with pytest.raises(ValueError, match="unknown region"):
        hy.read_sword("xx", root=sword_root)
    with pytest.raises(ValueError, match="kind"):
        hy.read_sword("eu", kind="rivers", root=sword_root)
    with pytest.raises(ValueError, match="no such columns"):
        hy.read_sword("eu", columns=["nope"], root=sword_root)
    with pytest.raises(ValueError, match="all of west"):
        hy.read_sword("eu", root=sword_root, west=9.0)
    with pytest.raises(ValueError, match="antimeridian"):
        hy.read_sword("eu", root=sword_root, west=179.0, south=0, east=-179.0, north=1)
    with pytest.raises(ValueError, match="west < east"):
        hy.read_sword("eu", root=sword_root, west=9.0, south=48.0, east=10.0, north=47.0)
    with pytest.raises(ValueError, match="max_rows"):
        hy.read_sword("eu", root=sword_root, max_rows=1)
    with pytest.raises(FileNotFoundError):
        hy.read_sword("af", root=sword_root, retries=1)


def test_a_permission_error_is_raised_as_itself_and_not_retried(sword_root, monkeypatch):
    """A 403 is not reported as a missing file and is attempted once."""
    import pyarrow.dataset as pads

    attempts, sleeps = [], []

    def denied(*args, **kwargs):
        attempts.append(1)
        raise PermissionError("403 forbidden")

    monkeypatch.setattr(pads, "dataset", denied)
    monkeypatch.setattr("time.sleep", sleeps.append)
    with pytest.raises(PermissionError, match="403"):
        hy.read_sword("eu", root=sword_root, columns=["reach_id"], retries=3)
    assert attempts == [1] and sleeps == []


@pytest.fixture
def lakeatlas_root(tmp_path):
    """A polygons file with plain attributes and the five ODbL column groups."""
    write_table(
        tmp_path / "lakeatlas-polygons-v1.0.parquet",
        {
            "Hylak_id": [10, 11],
            "pre_mm_lyr": [900, 100],
            "cly_pc_lav": [20, 10],
            "slt_pc_lav": [30, 10],
            "snd_pc_lav": [50, 80],
            "soc_th_lav": [5, 1],
            "rdd_mk_lav": [3, 0],
            "geometry": [shapely.to_wkb(shapely.Point(9.5, 47.5))] * 2,
            "bbox": [bbox(9.4, 47.4, 9.6, 47.6), bbox(30, 50, 30.1, 50.1)],
        },
    )
    return str(tmp_path)


def test_lakeatlas_leaves_out_the_odbl_columns_by_default(lakeatlas_root):
    """With no columns given, the ODbL attribute columns and the geometry are not read."""
    table = hy.read_lakeatlas(root=lakeatlas_root, **BOX)
    assert table.column_names == ["Hylak_id", "pre_mm_lyr", "bbox"]
    assert table.num_rows == 1
    assert not hy.odbl_columns(table.column_names)
    meta = {k.decode(): v.decode() for k, v in table.schema.metadata.items()}
    assert "ODbL" in meta["license_note"] and "CC-BY-4.0" in meta["license"]


@pytest.mark.parametrize(
    "columns",
    [["cly_pc_lav"], ["Hylak_id", "slt_pc_lav"], ["snd_pc_lav"], ["soc_th_lav"], ["rdd_mk_lav"]],
)
def test_asking_for_an_odbl_column_needs_the_opt_in(lakeatlas_root, columns):
    """Each ODbL group is refused without accept_odbl=True, and with a truthy non-True."""
    with pytest.raises(hy.LicenceNotAccepted, match="ODbL"):
        hy.read_lakeatlas(root=lakeatlas_root, columns=columns, **BOX)
    with pytest.raises(hy.LicenceNotAccepted):
        hy.read_lakeatlas(root=lakeatlas_root, columns=columns, accept_odbl=1, **BOX)
    table = hy.read_lakeatlas(root=lakeatlas_root, columns=columns, accept_odbl=True, **BOX)
    assert table.column_names == columns


def test_lakeatlas_default_columns_include_odbl_only_when_accepted(lakeatlas_root):
    """accept_odbl=True adds every ODbL column to the default set."""
    table = hy.read_lakeatlas(root=lakeatlas_root, accept_odbl=True, **BOX)
    assert set(hy.odbl_columns(table.column_names)) == {
        "cly_pc_lav",
        "slt_pc_lav",
        "snd_pc_lav",
        "soc_th_lav",
        "rdd_mk_lav",
    }
    with pytest.raises(ValueError, match="layer"):
        hy.read_lakeatlas(layer="rivers", root=lakeatlas_root)


def write_hydrolakes(path):
    """A small HydroLAKES-like shapefile with two lakes."""
    import geopandas as gpd

    frame = gpd.GeoDataFrame(
        {
            "Hylak_id": [1, 2],
            "Lake_name": ["Near", "Far"],
            "Lake_area": [5.0, 7.0],
        },
        geometry=[shapely.box(9.4, 47.4, 9.6, 47.6), shapely.box(30, 50, 30.1, 50.1)],
        crs="EPSG:4326",
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_file(path)
    return str(path)


def test_read_hydrolakes_from_a_shapefile(tmp_path):
    """The box filter, column selection, geometry option and the terms work on the producer file."""
    path = write_hydrolakes(tmp_path / "HydroLAKES_polys_v10.shp")
    table = hy.read_hydrolakes(path=path, **BOX)
    assert table.column("Hylak_id").to_pylist() == [1]
    assert "wkb_geometry" not in table.column_names
    assert hy.read_hydrolakes(path=path).num_rows == 2
    only = hy.read_hydrolakes(path=path, columns=["Lake_area"], geometry=True, **BOX)
    assert only.column("Lake_area").to_pylist() == [5.0] and "wkb_geometry" in only.column_names
    meta = {k.decode(): v.decode() for k, v in table.schema.metadata.items()}
    assert meta["license"] == "CC-BY-4.0" and "hydrosheds.org" in meta["source"]
    assert "redistribute" in meta["license_note"]
    with pytest.raises(ValueError, match="no such columns"):
        hy.read_hydrolakes(path=path, columns=["nope"])
    with pytest.raises(ValueError, match="antimeridian"):
        hy.read_hydrolakes(path=path, west=179.0, south=0, east=-179.0, north=1)
    with pytest.raises(ValueError, match="max_rows"):
        hy.read_hydrolakes(path=path, max_rows=1)


def test_the_hydrolakes_download_comes_from_hydrosheds_and_is_cached(tmp_path, monkeypatch):
    """The cache is filled once from the producer's URL (never a mirror), then reused."""
    import planetary_datasets.common.download as download

    source = tmp_path / "src"
    shapefile = write_hydrolakes(source / "HydroLAKES_polys_v10.shp")
    urls = []

    def fake_download(url, dest, **kwargs):
        urls.append(url)
        with zipfile.ZipFile(dest, "w") as bundle:
            for part in source.iterdir():
                bundle.write(part, f"HydroLAKES_polys_v10_shp/{part.name}")
        # The fake zip is not 820 MB: make the size check expect its size.
        monkeypatch.setattr(hy, "HYDROLAKES_ZIP_BYTES", dest.stat().st_size)
        return dest

    monkeypatch.setattr(download, "download_one", fake_download)
    cache = tmp_path / "cache"
    path = hy.hydrolakes_shapefile(str(cache))
    assert path.endswith("HydroLAKES_polys_v10_shp/HydroLAKES_polys_v10.shp")
    assert (
        urls == [hy.HYDROLAKES_URL] and "hydrosheds.org" in urls[0] and "source.coop" not in urls[0]
    )
    assert hy.hydrolakes_shapefile(str(cache)) == path and len(urls) == 1  # reused
    assert hy.read_hydrolakes(path=path, **BOX).num_rows == 1
    assert shapefile


def test_a_failed_hydrolakes_download_is_an_error(tmp_path, monkeypatch):
    """A download that returns None, or the wrong size, raises and leaves no zip behind."""
    import planetary_datasets.common.download as download

    monkeypatch.setattr(download, "download_one", lambda *a, **k: None)
    with pytest.raises(RuntimeError, match="could not download"):
        hy.hydrolakes_shapefile(str(tmp_path / "cache"))


@pytest.fixture
def globathy_root(tmp_path):
    """Parameters file, tile index and one 5 degree tile pair of small rasters."""
    write_table(
        tmp_path / "lake-parameters" / "globathy-lake-parameters.parquet",
        {
            "Hylak_id": [1, 2],
            "Dmax_use_m": [50.0, 4.0],
            "Dmean_m": [20.0, 2.0],
            "bbox": [bbox(9.4, 47.4, 9.6, 47.6), bbox(30, 50, 30.1, 50.1)],
        },
    )
    folder = tmp_path / "bathymetry"
    folder.mkdir()
    transform = Affine(0.001, 0, 9.0, 0, -0.001, 48.0)
    depth = np.full((100, 100), -9999.0, dtype="f4")
    depth[10:20, 10:20] = 12.5
    ids = np.zeros((100, 100), dtype="int32")
    ids[10:20, 10:20] = 77
    for name, data, dtype, nodata in (
        ("depth.tif", depth, "float32", -9999.0),
        ("lake-id.tif", ids, "int32", 0),
    ):
        with rasterio.open(
            folder / name,
            "w",
            driver="GTiff",
            width=100,
            height=100,
            count=1,
            dtype=dtype,
            crs="EPSG:4326",
            transform=transform,
            nodata=nodata,
        ) as dst:
            dst.write(data, 1)
    index = {
        "id": ["n45e005"],
        "assets": [
            {
                "depth": {"href": str(folder / "depth.tif")},
                "lake_id": {"href": str(folder / "lake-id.tif")},
            }
        ],
    }
    pq.write_table(pa.table(index), folder / "items.parquet")
    return tmp_path


def test_globathy_parameters_and_licence(globathy_root):
    """The per-lake table is filtered by the box and carries CC0 and the citation."""
    table = hy.read_globathy_parameters(root=str(globathy_root / "lake-parameters"), **BOX)
    assert table.column("Hylak_id").to_pylist() == [1]
    meta = {k.decode(): v.decode() for k, v in table.schema.metadata.items()}
    assert meta["license"] == "CC0-1.0" and "10.1038/s41597-022-01132-9" in meta["citation"]


def test_globathy_tile_names():
    """Tiles are named by their south-west corner."""
    assert hy.globathy_tile(9.2, 47.5) == "n45e005"
    assert hy.globathy_tile(-0.1, -0.1) == "s05w005"
    assert hy.globathy_tile(0.0, 0.0) == "n00e000"
    with pytest.raises(ValueError):
        hy.globathy_tile(180.0, 0.0)


def test_read_globathy_depth_reads_depth_and_lake_id(globathy_root):
    """Depth is NaN outside the lake and the lake id is the HydroLAKES id; the terms are attrs."""
    index = str(globathy_root / "bathymetry" / "items.parquet")
    ds = hy.read_globathy_depth(west=9.0, south=47.9, east=9.1, north=48.0, index=index)
    assert dict(ds.sizes) == {"lat": 100, "lon": 100}
    assert float(ds["depth"].sel(lat=47.9895, lon=9.0105, method="nearest")) == 12.5
    assert np.isnan(ds["depth"].values[50, 50]) and ds["lake_id"].values[50, 50] == 0
    assert set(np.unique(ds["lake_id"].values)) == {0, 77}
    assert ds["lat"].values[0] > ds["lat"].values[-1]
    assert ds.attrs["license"] == "CC0-1.0" and ds.attrs["tile"] == "n45e005"


def test_read_globathy_depth_refuses_bad_boxes_and_missing_tiles(globathy_root):
    """Boxes across a tile, across 180, over max_cells or in a missing tile are errors."""
    index = str(globathy_root / "bathymetry" / "items.parquet")
    with pytest.raises(ValueError, match="crosses a tile"):
        hy.read_globathy_depth(west=9.0, south=47.9, east=11.0, north=48.0, index=index)
    with pytest.raises(ValueError, match="antimeridian"):
        hy.read_globathy_depth(west=179.0, south=0, east=-179.0, north=1, index=index)
    with pytest.raises(ValueError, match="max_cells"):
        hy.read_globathy_depth(
            west=9.0, south=47.9, east=9.1, north=48.0, index=index, max_cells=10
        )
    with pytest.raises(FileNotFoundError, match="no tile"):
        hy.read_globathy_depth(west=-60.0, south=10.0, east=-59.9, north=10.1, index=index)


def test_the_module_records_the_licence_findings():
    """Each dataset's terms are in TERMS; HydroLAKES keeps the redistribution request."""
    assert set(hy.TERMS) == {"sword", "hydrolakes", "lakeatlas", "globathy"}
    assert hy.TERMS["sword"]["license"] == "CC-BY-4.0"
    assert hy.TERMS["globathy"]["license"] == "CC0-1.0"
    assert "hydrosheds.org" in hy.HYDROLAKES_URL and hy.HYDROLAKES_ZIP_BYTES == 820_295_132


def test_sword_no_data_becomes_null(tmp_path):
    """-9999 is SWORD's no-data value; it is null in numeric columns and untouched elsewhere."""
    write_table(
        tmp_path / "reaches" / "eu" / "eu.parquet",
        {
            "reach_id": [1, 2],
            "width": [120.0, -9999.0],
            "n_nodes": [3, -9999],
            "bbox": [bbox(9.4, 47.4, 9.6, 47.6), bbox(9.4, 47.4, 9.6, 47.6)],
        },
    )
    table = hy.read_sword("eu", root=str(tmp_path), **BOX)
    assert table.column("width").to_pylist() == [120.0, None]
    assert table.column("n_nodes").to_pylist() == [3, None]
    assert table.column("reach_id").to_pylist() == [1, 2]
    assert table.schema.metadata[b"license"] == b"CC-BY-4.0"


def test_a_relative_local_root_is_read_locally(tmp_path, monkeypatch):
    """Only s3:// and the mirror bucket go to S3; a relative folder is a local folder."""
    write_table(
        tmp_path / "data" / "reaches" / "eu" / "eu.parquet",
        {"reach_id": [1], "bbox": [bbox(9.4, 47.4, 9.6, 47.6)]},
    )
    monkeypatch.chdir(tmp_path)
    assert hy.read_sword("eu", root="data").column("reach_id").to_pylist() == [1]


def zip_of(dest, source, names=None):
    """Write the files of ``source`` into a HydroLAKES-like zip at ``dest``."""
    with zipfile.ZipFile(dest, "w") as bundle:
        for part in source.iterdir():
            if names is None or part.suffix in names:
                bundle.write(part, f"HydroLAKES_polys_v10_shp/{part.name}")


def test_a_wrong_size_download_names_the_expected_size(tmp_path, monkeypatch):
    """A file of another size is refused with the constant to update, and removed."""
    import planetary_datasets.common.download as download

    def fake_download(url, dest, **kwargs):
        dest.write_bytes(b"not the file")
        return dest

    monkeypatch.setattr(download, "download_one", fake_download)
    with pytest.raises(RuntimeError, match="HYDROLAKES_ZIP_BYTES is out of date"):
        hy.hydrolakes_shapefile(str(tmp_path / "cache"))
    assert not (tmp_path / "cache" / "HydroLAKES_polys_v10_shp.zip").exists()


def test_a_corrupt_zip_is_removed_and_reported(tmp_path, monkeypatch):
    """A zip of the right size that is not a zip raises RuntimeError and is deleted."""
    import planetary_datasets.common.download as download

    def fake_download(url, dest, **kwargs):
        dest.write_bytes(b"x" * 10)
        return dest

    monkeypatch.setattr(download, "download_one", fake_download)
    monkeypatch.setattr(hy, "HYDROLAKES_ZIP_BYTES", 10)
    with pytest.raises(RuntimeError, match="not a valid zip"):
        hy.hydrolakes_shapefile(str(tmp_path / "cache"))
    assert not (tmp_path / "cache" / "HydroLAKES_polys_v10_shp.zip").exists()


def test_an_incomplete_extraction_is_redone_and_the_zip_is_dropped(tmp_path, monkeypatch):
    """A cache with only the .shp is not used; the archive is extracted afresh, then removed."""
    import planetary_datasets.common.download as download

    source = tmp_path / "src"
    write_hydrolakes(source / "HydroLAKES_polys_v10.shp")
    cache = tmp_path / "cache"
    stale = cache / "HydroLAKES_polys_v10_shp"
    stale.mkdir(parents=True)
    (stale / "HydroLAKES_polys_v10.shp").write_bytes(b"half")
    calls = []

    def fake_download(url, dest, **kwargs):
        calls.append(url)
        zip_of(dest, source)
        monkeypatch.setattr(hy, "HYDROLAKES_ZIP_BYTES", dest.stat().st_size)
        return dest

    monkeypatch.setattr(download, "download_one", fake_download)
    path = hy.hydrolakes_shapefile(str(cache))
    assert hy.read_hydrolakes(path=path, **BOX).num_rows == 1
    assert not (cache / "HydroLAKES_polys_v10_shp.zip").exists()
    assert not [p for p in cache.iterdir() if p.name.startswith(".extract-")]
    assert any(p.name.startswith("HydroLAKES_polys_v10_shp.incomplete-") for p in cache.iterdir())
    assert len(calls) == 1


def test_a_zip_without_every_shapefile_part_is_refused(tmp_path, monkeypatch):
    """A zip that lacks the .prj is not accepted as the shapefile."""
    import planetary_datasets.common.download as download

    source = tmp_path / "src"
    write_hydrolakes(source / "HydroLAKES_polys_v10.shp")

    def fake_download(url, dest, **kwargs):
        zip_of(dest, source, names={".shp", ".shx", ".dbf"})
        monkeypatch.setattr(hy, "HYDROLAKES_ZIP_BYTES", dest.stat().st_size)
        return dest

    monkeypatch.setattr(download, "download_one", fake_download)
    with pytest.raises(RuntimeError, match="lacks one of"):
        hy.hydrolakes_shapefile(str(tmp_path / "cache"))


def test_globathy_parameters_default_columns(globathy_root):
    """With no columns, every attribute column comes back and the bbox filter still applies."""
    table = hy.read_globathy_parameters(root=str(globathy_root / "lake-parameters"), **BOX)
    assert {"Hylak_id", "Dmax_use_m", "Dmean_m"} <= set(table.column_names)
    assert table.num_rows == 1


def test_sentinel_guard_skips_unsigned_and_small_integers_and_marks_nullable():
    """Unsigned and int8 columns cannot hold -9999 and are untouched; changed ones are nullable."""
    import pyarrow as pa

    schema = pa.schema(
        [
            pa.field("u", pa.uint16(), nullable=False),
            pa.field("small", pa.int8(), nullable=False),
            pa.field("w", pa.float64(), nullable=False),
            pa.field("n", pa.int32(), nullable=False),
        ],
        metadata={b"license": b"CC-BY-4.0"},
    )
    table = pa.table(
        {"u": [1, 65535], "small": [1, -5], "w": [-9999.0, 2.0], "n": [-9999, 3]}, schema=schema
    )
    out = hy._sentinels_to_null(table, -9999)
    assert out.column("u").to_pylist() == [1, 65535] and not out.schema.field("u").nullable
    assert out.column("small").to_pylist() == [1, -5] and not out.schema.field("small").nullable
    assert out.column("w").to_pylist() == [None, 2.0] and out.schema.field("w").nullable
    assert out.column("n").to_pylist() == [None, 3] and out.schema.field("n").nullable
    assert out.schema.metadata == {b"license": b"CC-BY-4.0"}


def test_an_incomplete_older_extraction_is_kept_aside_under_a_unique_name(tmp_path, monkeypatch):
    """Two stale folders do not collide: each is moved aside under its own name."""
    import planetary_datasets.common.download as download

    source = tmp_path / "src"
    write_hydrolakes(source / "HydroLAKES_polys_v10.shp")
    cache = tmp_path / "cache"
    (cache / "HydroLAKES_polys_v10_shp").mkdir(parents=True)
    (cache / "HydroLAKES_polys_v10_shp.incomplete-1").mkdir()

    def fake_download(url, dest, **kwargs):
        zip_of(dest, source)
        monkeypatch.setattr(hy, "HYDROLAKES_ZIP_BYTES", dest.stat().st_size)
        return dest

    monkeypatch.setattr(download, "download_one", fake_download)
    path = hy.hydrolakes_shapefile(str(cache))
    assert hy.read_hydrolakes(path=path, **BOX).num_rows == 1
    aside = sorted(p.name for p in cache.iterdir() if ".incomplete-" in p.name)
    assert len(aside) == 2 and "HydroLAKES_polys_v10_shp.incomplete-1" in aside

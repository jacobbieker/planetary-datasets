from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import rasterio
from rasterio.transform import from_origin

from planetary_datasets.providers.geo import cloudsen12 as mod

SIZE = 16
X0, Y0 = 440030.0, 4573910.0


def _tif(path, data, crs="EPSG:32719"):
    count = data.shape[0]
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=SIZE,
        width=SIZE,
        count=count,
        dtype=data.dtype,
        crs=crs,
        transform=from_origin(X0, Y0, 10.0, 10.0),
    ) as dst:
        dst.write(data)


class Patch(pd.DataFrame):
    """A patch's own table of files (``s2l2a`` and ``target``)."""

    _metadata = ["paths"]

    def read(self, i):
        return self.paths[i]


class Taco(pd.DataFrame):
    """A stand-in for tacoreader's table: rows are patches, ``read`` gives a patch's files."""

    _metadata = ["patches"]

    def read(self, i):
        return self.patches[i]


@pytest.fixture
def taco(tmp_path):
    rows, patches = [], []
    spec = [
        ("ROI_1__a", "high", "test", -69.78, -49.0, 1549982186.0),
        ("ROI_2__b", "scribble", "train", 10.5, 48.2, 1560000000.0),
        ("ROI_3__c", "high", "train", 11.0, 48.1, 1590000000.0),
    ]
    for i, (name, label_type, split, lon, lat, stamp) in enumerate(spec):
        target = np.full((1, SIZE, SIZE), i, "uint8")
        image = np.full((14, SIZE, SIZE), 1000 + i, "uint16")
        _tif(tmp_path / f"{i}_target.tif", target)
        _tif(tmp_path / f"{i}_s2l2a.tif", image)
        patch = Patch({"tortilla:id": ["s2l2a", "target"]})
        patch.paths = [str(tmp_path / f"{i}_s2l2a.tif"), str(tmp_path / f"{i}_target.tif")]
        patches.append(patch)
        rows.append(
            {
                "tortilla:id": name,
                "roi_id": f"ROI_{i}",
                "stac:centroid": f"POINT ({lon} {lat})",
                "stac:time_start": stamp,
                "stac:crs": "EPSG:32719",
                "tortilla:data_split": split,
                "label_type": label_type,
                "s2_id": f"S2_{i}",
                "thick_percentage": 10 + i,
                "thin_percentage": 5,
                "cloud_shadow_percentage": 1,
                "clear_percentage": 84 - i,
            }
        )
    table = Taco(rows)
    table.patches = patches
    return table


def test_index_filters_on_box_time_label_type_and_split(taco):
    everything = mod.cloudsen12_index(taco=taco, label_type=None)
    assert len(everything) == 3 and list(everything.position) == [0, 1, 2]
    assert everything.attrs["license"].startswith("CC0")
    assert "Data in Brief" in everything.attrs["citation"]
    assert len(mod.cloudsen12_index(taco=taco)) == 2  # label_type defaults to "high"
    assert set(everything["mode"]) == {"l2a"}
    europe = mod.cloudsen12_index(taco=taco, bbox=(9, 47, 12, 49), label_type=None)
    assert list(europe.roi_id) == ["ROI_1", "ROI_2"]
    late = mod.cloudsen12_index(taco=taco, start="2019-06-01", end="2020-12-31", label_type=None)
    assert list(late.roi_id) == ["ROI_1", "ROI_2"]
    test = mod.cloudsen12_index(taco=taco, split="test", label_type=None)
    assert list(test.roi_id) == ["ROI_0"]
    assert list(everything.lon) == [-69.78, 10.5, 11.0]
    assert everything.time.iloc[0] == pd.Timestamp(1549982186, unit="s")


def test_unknown_mode_is_refused():
    with pytest.raises(ValueError, match="mode"):
        mod.cloudsen12_index("l3")
    with pytest.raises(ValueError, match="mode"):
        mod.read_patch(0, mode="l3")


def test_the_index_is_loaded_from_the_hugging_face_dataset_name(monkeypatch, taco):
    asked = []

    class Reader:
        @staticmethod
        def load(name):
            asked.append(name)
            return taco

    monkeypatch.setattr(mod, "_tacoreader", lambda: Reader)
    assert len(mod.cloudsen12_index("l1c", label_type=None)) == 3
    assert asked == ["tacofoundation:cloudsen12-l1c"]


def test_read_patch_returns_the_label_with_coordinates_and_class_metadata(taco):
    ds = mod.read_patch(2, taco=taco)
    assert ds.label.dtype == np.uint8 and ds.label.shape == (SIZE, SIZE)
    assert (ds.label.values == 2).all()
    assert ds.x[0] == X0 + 5 and ds.y[0] == Y0 - 5
    assert ds.label.attrs["flag_values"] == [0, 1, 2, 3]
    assert "cloud_shadow" in ds.label.attrs["flag_meanings"]
    assert "32719" in ds.spatial_ref.attrs["crs_wkt"]
    assert ds.attrs["license"].startswith("CC0") and ds.attrs["patch_id"] == "ROI_3__c"
    assert "image" not in ds


def test_read_patch_can_add_the_image(taco):
    ds = mod.read_patch(1, image=True, taco=taco)
    assert ds.image.shape == (14, SIZE, SIZE) and (ds.image.values == 1001).all()


def test_range_reads_are_retried_and_other_errors_are_not(taco, monkeypatch):
    monkeypatch.setattr(mod.with_retries.__globals__["time"], "sleep", lambda s: None)
    real = mod._read_tif
    calls = {"failures": mod.ATTEMPTS - 1, "reads": 0}

    def flaky(path):
        calls["reads"] += 1
        if calls["failures"]:
            calls["failures"] -= 1
            raise OSError("range read failed")
        return real(path)

    monkeypatch.setattr(mod, "_read_tif", flaky)
    assert mod.read_patch(0, taco=taco).label.shape == (SIZE, SIZE)
    assert calls["reads"] == mod.ATTEMPTS

    calls.update(failures=mod.ATTEMPTS + 3, reads=0)
    with pytest.raises(OSError):
        mod.read_patch(0, taco=taco)
    assert calls["reads"] == mod.ATTEMPTS

    def bad(i):
        raise KeyError("no such patch")

    taco.read = bad
    with pytest.raises(KeyError):
        mod.read_patch(0, taco=taco)


def test_a_missing_reader_says_how_to_install_it(monkeypatch):
    monkeypatch.setitem(__import__("sys").modules, "tacoreader", None)
    with pytest.raises(ImportError, match="tacoreader<1.0"):
        mod.cloudsen12_index()


def test_the_table_is_loaded_once_for_an_index_and_many_patches(monkeypatch, taco):
    asked = []

    class Reader:
        @staticmethod
        def load(name):
            asked.append(name)
            return taco

    mod._load_table.cache_clear()
    monkeypatch.setattr(mod, "_tacoreader", lambda: Reader)
    index = mod.cloudsen12_index("l2a", label_type=None)
    for _, row in index.iterrows():
        assert mod.read_patch(row).attrs["patch_id"] == row["id"]
    mod.read_patch(0)
    assert asked == ["tacofoundation:cloudsen12-l2a"]
    mod._load_table.cache_clear()


def test_a_row_from_another_mode_or_table_is_refused(taco):
    index = mod.cloudsen12_index(taco=taco, label_type=None)
    row = index.iloc[1].copy()
    assert mod.read_patch(row, taco=taco).attrs["patch_id"] == "ROI_2__b"
    row["position"] = 2
    with pytest.raises(ValueError, match="not at position 2"):
        mod.read_patch(row, taco=taco)
    with pytest.raises(ValueError, match="outside"):
        mod.read_patch(99, taco=taco)

"""Picking and shaping the night-time RadF scans the old size cutoff skipped."""

from __future__ import annotations

import importlib.util
import pathlib
import sys

import numpy as np
import pytest
import xarray as xr
import zarr
from virtualizarr.manifests import ChunkManifest, ManifestArray

spec = importlib.util.spec_from_file_location(
    "radf_fill_night_scans",
    pathlib.Path(__file__).parent.parent / "scripts" / "radf_fill_night_scans.py",
)
tool = importlib.util.module_from_spec(spec)
# dataclasses look their module up in sys.modules.
sys.modules[spec.name] = tool
spec.loader.exec_module(tool)

BUCKET = "s3://noaa-goes18"


def _key(channel: int, minute: int, *, aborted: bool = False) -> str:
    s = f"2026330{minute // 60:02d}{minute % 60:02d}000"
    e = s if aborted else f"2026330{minute // 60:02d}{minute % 60 + 9:02d}000"
    return (
        f"ABI-L1b-RadF/2026/330/{minute // 60:02d}/"
        f"OR_ABI-L1b-RadF-M6C{channel:02d}_G18_s{s}_e{e}_c{e}.nc"
    )


def test_only_files_between_the_new_and_old_cutoffs_are_candidates():
    """Small night scans are picked; full-size, metadata-only and aborted files are not."""
    minutes = list(range(0, 1440, 10))
    objects = [(_key(1, m), 40_000_000) for m in minutes[:100]]
    objects += [(_key(1, m), 4_000_000) for m in minutes[100:130]]  # night: 10% of median
    objects += [(_key(1, minutes[130]), 81_000)]  # metadata-only
    objects += [(_key(1, minutes[131], aborted=True), 4_000_000)]
    objects += [(_key(6, m), 10_000_000) for m in minutes]
    found = tool.night_candidates(objects, BUCKET)
    assert list(found) == [1]
    assert [c.url for c in found[1]] == [f"{BUCKET}/{_key(1, m)}" for m in minutes[100:130]]
    first = found[1][0]
    assert first.start == np.datetime64("2026-11-26T16:40", "ns")
    assert first.end == np.datetime64("2026-11-26T16:49", "ns")


def _candidate(start: str, minutes: int = 9):
    s = np.datetime64(start, "ns")
    return tool.Candidate(f"{BUCKET}/{start}", s, s + np.timedelta64(minutes, "m"))


def test_a_candidate_is_missing_only_inside_the_store_with_no_scan_in_its_interval():
    """Only scans inside the store's range with nothing stored during them are filled."""
    stored = np.array(
        ["2026-11-26T00:05", "2026-11-26T00:25", "2026-11-26T01:05"], dtype="datetime64[ns]"
    )
    candidates = [
        _candidate("2026-11-25T23:50"),  # before the store
        _candidate("2026-11-26T00:20"),  # already stored (mid-scan 00:25)
        _candidate("2026-11-26T00:40"),
        _candidate("2026-11-26T00:30"),
        _candidate("2026-11-26T01:10"),  # after the store
    ]
    missing = tool.missing_from(candidates, stored[::-1])
    assert [str(c.start)[:16] for c in missing] == ["2026-11-26T00:30", "2026-11-26T00:40"]
    assert tool.missing_from(candidates, np.array([], dtype="datetime64[ns]")) == []


def _renamed_group() -> zarr.Group:
    group = zarr.open_group(zarr.storage.MemoryStore(), mode="w", zarr_format=3)
    group.attrs.put({"naming_applied": "store_names.json"})
    arrays = {
        "time": ((4,), ("time",), "float64", {"source_name": "t", "units": "seconds"}),
        "radiances": (
            (4, 6, 6),
            ("time", "y_geostationary", "x_geostationary"),
            "int16",
            {"source_name": "Rad", "scale_factor": 0.5, "add_offset": -1.0},
        ),
        "x_geostationary": ((6,), ("x_geostationary",), "int16", {"source_name": "x"}),
        "y_geostationary": ((6,), ("y_geostationary",), "int16", {"source_name": "y"}),
        "esun": ((4,), ("time",), "float32", {}),
        "band_id": ((1,), ("band",), "int8", {}),
    }
    for name, (shape, dims, dtype, attrs) in arrays.items():
        a = group.create_array(name, shape=shape, dtype=dtype, dimension_names=dims)
        a.attrs.put(attrs)
    return group


def _file(**drop) -> xr.Dataset:
    ds = xr.Dataset(
        {
            "Rad": (("t", "y", "x"), np.zeros((1, 6, 6), "int16")),
            "esun": (("t",), np.ones(1, "float32")),
            "band_id": (("band",), np.ones(1, "int8")),
        },
        coords={
            "t": [np.datetime64("2026-11-26T00:30", "ns")],
            "x": np.arange(6, dtype="int16"),
            "y": np.arange(6, dtype="int16"),
        },
    )
    return ds.drop_vars(list(drop))


def test_a_renamed_store_maps_source_names_and_dimensions():
    """A file is renamed to the store's variable and dimension names."""
    spec_ = tool.store_spec(_renamed_group())
    assert spec_.tdim == "time"
    assert spec_.variables == {"t": "time", "Rad": "radiances", "esun": "esun"}
    assert spec_.dims == {"t": "time", "x": "x_geostationary", "y": "y_geostationary"}

    ds = _file()
    assert tool.mismatch(ds, spec_) is None
    out = tool.to_store_names(ds, spec_)
    assert set(out.variables) == {"time", "radiances", "esun"}
    assert out["radiances"].dims == ("time", "y_geostationary", "x_geostationary")
    assert out["time"].dims == ("time",)


def test_a_file_without_a_time_axis_array_is_refused():
    """A file lacking one of the store's time-axis arrays is not appended."""
    assert tool.mismatch(_file(esun=True), tool.store_spec(_renamed_group())) == "no esun"


def _virtual_rad(spec_, attrs=None, **create) -> xr.Variable:
    """A virtual ``Rad`` like the store's radiances, but for the arguments in ``create``."""
    _, dtype, chunks, _, fill, packing = spec_.arrays["radiances"]
    opts = {"shape": (1, 6, 6), "dtype": dtype, "chunks": chunks, "fill_value": fill}
    opts.update(create)
    a = zarr.create_array(zarr.storage.MemoryStore(), **opts)
    grid = tuple(-(-n // c) for n, c in zip(a.shape, a.chunks))
    data = ManifestArray(metadata=a.metadata, chunkmanifest=ChunkManifest({}, shape=grid))
    return xr.Variable(("t", "y", "x"), data, attrs=dict(packing) if attrs is None else attrs)


@pytest.mark.parametrize(
    "create, attrs, reason",
    [
        ({"dtype": "int32"}, None, "Rad is Int32"),
        ({"chunks": (1, 3, 3)}, None, "Rad chunks (1, 3, 3)"),
        ({"compressors": None}, None, "Rad codecs differ"),
        ({"fill_value": 7}, None, "Rad fill 7"),
        ({}, {"scale_factor": 0.25, "add_offset": -1.0}, "Rad scale_factor 0.25"),
        ({}, {"scale_factor": 0.5}, "Rad add_offset None"),
    ],
)
def test_a_virtual_array_unlike_the_stores_is_refused(create, attrs, reason):
    """Dtype, chunks, codecs, fill or packing unlike the store's is refused."""
    spec_ = tool.store_spec(_renamed_group())
    ds = _file()
    ds["Rad"] = _virtual_rad(spec_)
    assert tool.mismatch(ds, spec_) is None
    ds["Rad"] = _virtual_rad(spec_, attrs, **create)
    assert tool.mismatch(ds, spec_).startswith(reason)


def test_a_variable_on_other_dimensions_is_refused():
    """A variable on dimensions the store does not use is refused."""
    spec_ = tool.store_spec(_renamed_group())
    ds = _file().rename_dims({"y": "rows"})
    assert tool.mismatch(ds, spec_).startswith("Rad has dims")


def test_a_ledger_stays_in_the_log_directory(tmp_path):
    """A store name that is not a RadF store cannot place its ledger elsewhere."""
    prefix = "bkr/geo/virtualized/goes18_radf_C01_2026-11-18.icechunk"
    assert tool.log_path(tmp_path, prefix) == tmp_path / (prefix.rsplit("/", 1)[-1] + ".jsonl")
    for bad in ("bkr/../../etc/passwd", "bkr/goes18_radf_C01/..", "x/other.icechunk"):
        with pytest.raises(ValueError):
            tool.log_path(tmp_path, bad)

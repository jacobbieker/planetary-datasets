"""GK-2A: CF calibration attributes, and uncompressed files materialised instead of dropped."""

from __future__ import annotations

import h5py
import numpy as np
import pytest
import xarray as xr
import zarr
from obspec_utils.registry import ObjectStoreRegistry
from obstore.store import LocalStore

from planetary_datasets.providers.virtualized import fast_open
from planetary_datasets.providers.virtualized import gk2a_ami_fd as mod

icechunk = pytest.importorskip("icechunk")

BAND = "ir105"
GAIN, OFFSET = mod.BAND_CALIBRATION[BAND]
ATTRS = {
    "file_name": f"gk2a_ami_le1b_{BAND}_fd020ge_202612280000.nc",
    "DN_to_Radiance_Gain": np.array([GAIN]),
    "DN_to_Radiance_Offset": np.array([OFFSET]),
    "channel_center_wavelength": b"10.5",
    "Teff_to_Tbb_c0": np.array([-0.14286645]),
    "Teff_to_Tbb_c1": np.array([1.0006407]),
    "Teff_to_Tbb_c2": np.array([-5.50443295e-07]),
    "light_speed": np.array([2.99792458e08]),
    "Plank_constant_h": np.array([6.62606957e-34]),
    "Boltzmann_constant_k": np.array([1.3806488e-23]),
    "observation_start_time": 8.51688033e08,
    "observation_end_time": 8.51688577e08,
}


def _raw(counts: np.ndarray, **attrs) -> xr.Dataset:
    return xr.Dataset(
        {"image_pixel_values": (("dim_image_y", "dim_image_x"), counts)},
        attrs={**ATTRS, **attrs},
    )


def test_plain_xarray_decodes_counts_to_satpy_radiance(tmp_path):
    counts = np.array([[537, 32768], [65535, 7000]], dtype="u2")
    out = mod.add_time_and_navigation(_raw(counts))
    da = out["image_pixel_values"]
    assert da.attrs["scale_factor"] == GAIN and da.attrs["add_offset"] == OFFSET
    xr.Dataset({"image_pixel_values": da}).to_zarr(tmp_path / "s.zarr", zarr_format=3, mode="w")
    radiance = xr.open_zarr(tmp_path / "s.zarr")["image_pixel_values"].values[0]
    expected = np.array([[GAIN * 537 + OFFSET, np.nan], [np.nan, GAIN * 7000 + OFFSET]])
    np.testing.assert_allclose(radiance, expected, rtol=1e-6)
    raw = xr.open_zarr(tmp_path / "s.zarr", mask_and_scale=False)["image_pixel_values"].values
    np.testing.assert_array_equal(raw[0], counts)


def test_brightness_temperature_helper_is_satpys_formula():
    counts = np.array([[537, 7000]], dtype="u2")
    da = mod.add_time_and_navigation(_raw(counts))["image_pixel_values"]
    radiance = (da.astype("f8") * GAIN + OFFSET).assign_attrs(da.attrs)
    tb = mod.brightness_temperature(radiance).values
    assert tb.shape == (1, 1, 2) and 150 < tb.min() < tb.max() < 350
    # Hotter scene, lower count: the IR gain is negative.
    assert tb[0, 0, 0] > tb[0, 0, 1]


def test_a_changed_calibration_is_refused():
    with pytest.raises(mod.CalibrationChanged):
        mod.add_time_and_navigation(
            _raw(np.zeros((2, 2), "u2"), DN_to_Radiance_Gain=np.array([GAIN * 1.01]))
        )


def _write_file(path, counts, *, compressed: bool, t_seconds: float):
    with h5py.File(path, "w") as f:
        kw = {"chunks": (4, 4), "compression": "gzip", "compression_opts": 1} if compressed else {}
        f.create_dataset("image_pixel_values", data=counts, **kw)
        for k, v in {**ATTRS, "observation_start_time": t_seconds}.items():
            f.attrs[k] = v


def test_an_uncompressed_file_is_materialised_into_the_same_array(tmp_path, monkeypatch):
    import virtualizarr as vz

    monkeypatch.setattr(mod, "IMAGE_CHUNK", 4)
    monkeypatch.delenv("GK2A_MATERIALISE_UNCOMPRESSED", raising=False)
    rng = np.random.default_rng(0)
    first = rng.integers(500, 8000, (8, 8)).astype("u2")
    second = rng.integers(500, 8000, (8, 8)).astype("u2")
    src = tmp_path / "src"
    src.mkdir()
    _write_file(src / "a.nc", first, compressed=True, t_seconds=8.5e8)
    _write_file(src / "b.nc", second, compressed=False, t_seconds=8.5e8 + 600)

    registry = ObjectStoreRegistry({"s3://test": LocalStore(str(src))})
    parser = fast_open.make_parser()

    def open_prep(name):
        ds = vz.open_virtual_dataset(f"s3://test/{name}", registry=registry, parser=parser)
        ds = mod.defer_uncompressed_image(ds)
        t = mod._seconds_to_datetime64(ds.attrs["observation_start_time"])
        return ds[["image_pixel_values"]].expand_dims(t=[t])

    vds = fast_open.combine_along_t([open_prep("a.nc"), open_prep("b.nc")])
    assert len(mod._PENDING) == 1

    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer("s3://test/", icechunk.s3_store(region="us-east-1"))
    )
    repo = icechunk.Repository.create(
        icechunk.local_filesystem_storage(str(tmp_path / "r")), config
    )
    session = repo.writable_session("main")
    vds.vz.to_icechunk(session.store, group="g")

    def reader(url, offset, length, endian, shape):
        raw = (src / url.rsplit("/", 1)[-1]).read_bytes()[offset : offset + length]
        return np.frombuffer(raw, dtype="<u2" if endian == "little" else ">u2").reshape(shape)

    assert mod.materialise_pending(session, "g", vds, reader=reader) == 1
    assert not mod._PENDING
    session.commit("x")

    arr = zarr.open_array(
        repo.readonly_session("main").store, path="g/image_pixel_values", mode="r"
    )
    assert arr.shape == (2, 8, 8)
    np.testing.assert_array_equal(arr[1], second)
    assert arr.metadata.to_dict()["codecs"][-1]["name"] == "numcodecs.zlib"


def test_materialising_can_be_switched_off(monkeypatch):
    monkeypatch.setenv("GK2A_MATERIALISE_UNCOMPRESSED", "0")
    assert not mod.materialise_uncompressed()
    ds = _raw(np.zeros((2, 2), "u2"))
    assert mod.defer_uncompressed_image(ds) is ds

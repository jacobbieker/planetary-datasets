"""TROPOMI chunk references: ragged granules in groups, nothing dropped, resume, readback."""

import h5py
import icechunk
import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import tropomi_refs as refs
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

NAME = (
    "meeo-s5p/OFFL/L2__AER_LH/{day}/"
    "S5P_OFFL_L2__AER_LH_{start}_{stop}_{orbit}_03_020400_{created}.nc"
)
GRANULES = (
    ("2024/03/15", "20240315T000000", "20240315T012000", "33265", "20240316T010000", 12),
    ("2024/03/15", "20240315T010000", "20240315T022000", "33266", "20240316T020000", 16),
    ("2024/03/15", "20240315T000000", "20240315T012000", "33265", "20240320T010000", 12),
)


def make_file(path, scanlines, seed, compound=False):
    """A small granule with every storage kind, strings, attributes and metadata-only groups."""
    rng = np.random.default_rng(seed)
    with h5py.File(path, "w") as handle:
        handle.attrs["processor_version"] = "02.04.00"
        handle.attrs["orbit"] = "33265"
        handle.attrs["empty"] = h5py.Empty("f")
        product = handle.create_group("PRODUCT")
        product.attrs["group_note"] = "product group"
        for name, size in (("time", 1), ("scanline", scanlines), ("ground_pixel", 4)):
            product.create_dataset(name, data=np.arange(size, dtype="int32"))
            product[name].make_scale(name)
        dims = ("time", "scanline", "ground_pixel")

        def attach(var, names=dims):
            for axis, dim in enumerate(names):
                var.dims[axis].attach_scale(product[dim])

        data = rng.random((1, scanlines, 4)).astype("float32")
        data[0, 0, 0] = np.nan
        chunked = product.create_dataset(
            "latitude", data=data, chunks=(1, scanlines // 2, 2), compression="gzip", fillvalue=-999
        )
        chunked.attrs.update(_FillValue=np.float32(-999), scale_factor=0.5, add_offset=2.0)
        chunked.attrs["units"] = "degrees"
        attach(chunked)
        contiguous = product.create_dataset("aerosol_mid_height", data=data * 2)
        attach(contiguous)
        plist = h5py.h5p.create(h5py.h5p.DATASET_CREATE)
        plist.set_layout(h5py.h5d.COMPACT)
        space = h5py.h5s.create_simple((4,))
        dataset_id = h5py.h5d.create(
            product.id, b"compact_var", h5py.h5t.NATIVE_INT32, space, plist
        )
        dataset_id.write(h5py.h5s.ALL, h5py.h5s.ALL, np.arange(4, dtype="int32"))
        compact = product["compact_var"]
        compact.dims[0].attach_scale(product["ground_pixel"])
        strings = np.array([[f"2024-03-15T00:00:{i:02d}Z" for i in range(scanlines)]], dtype=object)
        text = product.create_dataset("time_utc", data=strings, dtype=h5py.string_dtype())
        text.attrs["long_name"] = "ISO time"
        attach(text, ("time", "scanline"))
        names = product.create_dataset(
            "state_vector_length",
            data=np.array(["alpha", "be", "c", ""], dtype=object),
            dtype=h5py.string_dtype(),
        )
        names.make_scale("state_vector_length")
        if compound:
            product.create_dataset("odd", data=np.zeros(2, dtype=[("a", "i4"), ("b", "f4")]))
        handle.create_dataset("root_var", data=np.arange(3, dtype="int16"))
        support = product.create_group("SUPPORT_DATA/INPUT_DATA")
        placeholder = support.create_dataset("vertices", shape=(2,), dtype="f4")
        placeholder.make_scale("This is a netCDF dimension but not a netCDF variable.         2")
        support.attrs["input_note"] = "input"
        meta = handle.create_group("METADATA/ISO_METADATA/gmd:identificationInfo")
        meta.attrs["abstract"] = "a abstract"
        handle["METADATA/ISO_METADATA"].attrs["id"] = np.int32(7)
        handle.create_group("METADATA/ALGORITHM_SETTINGS").attrs["input.1.band"] = "BAND3"


@pytest.fixture
def source(tmp_path):
    """The granule files by key, and the directory they live in."""
    base = tmp_path / "src"
    files = {}
    for i, (day, start, stop, orbit, created, lines) in enumerate(GRANULES):
        key = NAME.format(day=day, start=start, stop=stop, orbit=orbit, created=created)
        path = base / key
        path.parent.mkdir(parents=True, exist_ok=True)
        make_file(path, lines, i)
        files[key] = path.read_bytes()
    return base, files


def open_repo(local_config, base):
    """A virtual store whose chunks come from the local ``base`` directory."""
    return open_virtual_repo(
        "test/tropomi_refs.icechunk", virtual_buckets=f"file://{base}", config=local_config
    )


def run(repo, base, files, day="2024-03-15", **kwargs):
    """``append_day`` over the given files read from memory."""
    return refs.append_day(
        repo,
        "OFFL",
        "AER_LH",
        "03",
        pd.Timestamp(day),
        fetch=files.__getitem__,
        url_for=lambda key: f"file://{base}/{key}",
        entries=[{"name": k, "size": len(v)} for k, v in files.items()],
        workers=1,
        **kwargs,
    )


def stored(repo):
    """The store's root group, read-only."""
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def test_groups_are_named_by_orbit_and_a_reprocessing_is_suffixed(local_config, source):
    """Ragged granules sit in per-orbit groups, with our integer orbit untouched."""
    base, files = source
    repo = open_repo(local_config, base)
    assert run(repo, base, files) == 3
    assert refs.stored_groups(repo) == {
        "2024/03/33265",
        "2024/03/33266",
        "2024/03/33265_20240320T010000",
    }
    root = stored(repo)
    node = root["2024/03/33266"]
    assert node.attrs["orbit"] == 33266
    assert node.attrs["file_attrs"]["orbit"] == "33265"
    assert node.attrs["start_time"] == "2024-03-15T01:00:00"
    assert node.attrs["end_time"] == "2024-03-15T02:20:00"
    assert node.attrs["source_key"].endswith("33266_03_020400_20240316T020000.nc")
    assert node.attrs["file_attrs"]["processor_version"] == "02.04.00"
    assert node.attrs["file_attrs"]["empty"] is None
    assert root["2024/03/33265/PRODUCT/latitude"].shape == (1, 12, 4)
    assert root["2024/03/33266/PRODUCT/latitude"].shape == (1, 16, 4)


def test_every_group_and_dataset_of_the_file_is_in_the_store_with_its_attributes(
    local_config, source
):
    """The store holds the h5py walk of the file: groups, datasets, attributes."""
    base, files = source
    repo = open_repo(local_config, base)
    run(repo, base, files)
    root = stored(repo)
    key = next(k for k in files if "33266" in k)
    path = "2024/03/33266"
    with h5py.File(base / key, "r") as handle:
        groups, datasets = [], []
        handle.visititems(
            lambda n, o: (groups if isinstance(o, h5py.Group) else datasets).append((n, o))
        )
        assert len(groups) >= 7
        for name, obj in groups:
            node = root[f"{path}/{name}"]
            assert refs._contains(node.attrs.asdict(), refs.attrs_of(obj)), name
        for name, obj in datasets:
            if str(refs.attr_value(obj.attrs.get("NAME", ""))).startswith(refs.MARKER):
                continue
            array = root[f"{path}/{name}"]
            assert array.shape == obj.shape, name
            assert refs._contains(
                array.attrs.asdict(),
                {k: v for k, v in refs.attrs_of(obj).items() if k != "_FillValue"},
            ), name
    placeholders = root[f"{path}/PRODUCT/SUPPORT_DATA/INPUT_DATA"].attrs[
        "netcdf_dimensions_without_variable"
    ]
    assert placeholders["vertices"]["size"] == 2
    assert placeholders["vertices"]["attrs"]["CLASS"] == "DIMENSION_SCALE"
    assert root[f"{path}/root_var"][:].tolist() == [0, 1, 2]
    assert root[f"{path}/METADATA/ISO_METADATA"].attrs["id"] == 7
    assert root[f"{path}/METADATA/ALGORITHM_SETTINGS"].attrs["input.1.band"] == "BAND3"


def test_strings_are_inlined_as_native_arrays_and_read_with_xarray(local_config, source):
    """time_utc and state_vector_length are kept as Unicode arrays with their dims."""
    base, files = source
    repo = open_repo(local_config, base)
    run(repo, base, files)
    root = stored(repo)
    text = root["2024/03/33266/PRODUCT/time_utc"]
    assert text.shape == (1, 16)
    assert text[0, 3] == "2024-03-15T00:00:03Z"
    assert text.attrs["long_name"] == "ISO time"
    assert root["2024/03/33266/PRODUCT/state_vector_length"][:].tolist() == [
        "alpha",
        "be",
        "c",
        "",
    ]
    ds = xr.open_zarr(
        repo.readonly_session("main").store,
        group="2024/03/33266/PRODUCT",
        consolidated=False,
        chunks=None,
    )
    assert ds["time_utc"].dims == ("PRODUCT/time", "PRODUCT/scanline")


def test_fill_value_scale_offset_and_every_storage_kind_survive(local_config, source):
    """Chunked, contiguous and compact datasets round-trip with fill, scale and offset."""
    base, files = source
    repo = open_repo(local_config, base)
    run(repo, base, files)
    root = stored(repo)
    latitude = root["2024/03/33265/PRODUCT/latitude"]
    assert latitude.attrs["scale_factor"] == 0.5
    assert latitude.attrs["add_offset"] == 2.0
    assert float(latitude.fill_value) == -999.0
    assert root["2024/03/33265/PRODUCT/compact_var"][:].tolist() == [0, 1, 2, 3]
    with h5py.File(base / next(iter(files)), "r") as handle:
        assert np.array_equal(
            root["2024/03/33265/PRODUCT/aerosol_mid_height"][...],
            handle["PRODUCT/aerosol_mid_height"][...],
            equal_nan=True,
        )
    assert refs.verify(repo, 3, fetch=files.__getitem__)["mismatches"] == []


def test_a_month_boundary_granule_is_filed_by_its_start(local_config, source):
    """A granule starting at the end of March and ending in April is a March group."""
    base, _ = source
    key = NAME.format(
        day="2024/03/31",
        start="20240331T235000",
        stop="20240401T011000",
        orbit="33300",
        created="20240402T000000",
    )
    path = base / key
    path.parent.mkdir(parents=True, exist_ok=True)
    make_file(path, 12, 9)
    repo = open_repo(local_config, base)
    assert run(repo, base, {key: path.read_bytes()}, day="2024-03-31") == 1
    assert refs.stored_groups(repo) == {"2024/03/33300"}
    attrs = stored(repo)["2024/03/33300"].attrs
    assert attrs["end_time"] == "2024-04-01T01:10:00"


def test_a_rerun_writes_nothing_and_a_new_file_is_added(local_config, source):
    """Files already stored are skipped by source key; a new one is added."""
    base, files = source
    repo = open_repo(local_config, base)
    first = dict(list(files.items())[:2])
    assert run(repo, base, first) == 2
    assert run(repo, base, first) == 0
    assert run(repo, base, files) == 1
    assert len(refs.stored_groups(repo)) == 3
    assert "created" in stored(repo).attrs["revisions"]


def test_a_lost_commit_race_leaves_the_day_pending_and_a_rerun_writes_it(local_config, source):
    """A commit conflicting with another writer raises and commits nothing; rerun succeeds."""
    base, files = source
    repo = open_repo(local_config, base)
    first = dict(list(files.items())[:1])
    run(repo, base, first)
    rest = {k: v for k, v in files.items() if k not in first}

    class Racing:
        """Another writer commits between this run's session opening and its commit."""

        def __getattr__(self, name):
            return getattr(repo, name)

        def writable_session(self, branch):
            mine = repo.writable_session(branch)
            rival = repo.writable_session(branch)
            zarr.open_group(rival.store, mode="a").attrs["rival"] = "x"
            rival.commit("rival")
            return mine

    with pytest.raises(icechunk.ConflictError):
        run(Racing(), base, rest)
    assert refs.stored_groups(repo) == {"2024/03/33265"}
    assert run(repo, base, files) == 2
    assert len(refs.stored_groups(repo)) == 3


def test_a_file_that_cannot_be_referenced_is_refused_and_nothing_is_written(local_config, source):
    """A compound dataset is neither referenced nor inlined: refuse loudly, write nothing."""
    base, _ = source
    key = NAME.format(
        day="2024/03/15",
        start="20240315T030000",
        stop="20240315T042000",
        orbit="33270",
        created="20240316T030000",
    )
    path = base / key
    path.parent.mkdir(parents=True, exist_ok=True)
    make_file(path, 12, 5, compound=True)
    repo = open_repo(local_config, base)
    with pytest.raises(refs.Unreferenceable):
        run(repo, base, {key: path.read_bytes()})
    assert refs.stored_groups(repo) == set()


def test_verify_flags_a_changed_value_attribute_or_group(local_config, source):
    """A read-back against a different file reports the mismatching datasets."""
    base, files = source
    repo = open_repo(local_config, base)
    run(repo, base, files)
    result = refs.verify(repo, 3, fetch=files.__getitem__)
    assert result == {"sampled": 3, "mismatches": [], "months": 1}
    changed = {}
    for key, data in files.items():
        copy = base / "changed.nc"
        copy.write_bytes(data)
        with h5py.File(copy, "r+") as handle:
            handle["PRODUCT/latitude"][0, 1, 1] = 99.0
            handle["PRODUCT/scanline"][0] = 77
            handle["PRODUCT/time_utc"][0, 0] = "changed"
            handle["PRODUCT/aerosol_mid_height"].attrs["units"] = "changed"
            handle["PRODUCT"].attrs["group_note"] = "changed"
            handle["METADATA/ISO_METADATA"].attrs["id"] = np.int32(8)
        changed[key] = copy.read_bytes()
    bad = refs.verify(repo, 3, fetch=changed.__getitem__)["mismatches"]
    assert any(m.endswith("PRODUCT/latitude") for m in bad)
    assert any(m.endswith("PRODUCT/scanline") for m in bad)
    assert any(m.endswith("PRODUCT/time_utc") for m in bad)
    assert any(m.endswith("PRODUCT/aerosol_mid_height") for m in bad)
    assert any(m.endswith("PRODUCT: group") for m in bad)
    assert any(m.endswith("ISO_METADATA: group") for m in bad)


def test_an_array_above_the_inline_cap_is_refused(local_config, source, monkeypatch):
    """Strings and compact arrays are copied only up to the cap; above it the file is refused."""
    base, files = source
    repo = open_repo(local_config, base)
    monkeypatch.setattr(refs, "MAX_INLINE_BYTES", 40)
    with pytest.raises(refs.Unreferenceable, match="exceeds the cap"):
        run(repo, base, files)
    assert refs.stored_groups(repo) == set()


def test_verify_compares_the_full_dtype(local_config, source):
    """A stored array of another width than the file's is a mismatch, not just another kind."""
    base, files = source
    repo = open_repo(local_config, base)
    run(repo, base, files)
    with h5py.File(base / next(iter(files)), "r") as handle:
        assert handle["PRODUCT/compact_var"].dtype == np.dtype("int32")
    narrow = {}
    for key, data in files.items():
        copy = base / "narrow.nc"
        copy.write_bytes(data)
        with h5py.File(copy, "r+") as handle:
            del handle["PRODUCT/compact_var"]
            made = handle["PRODUCT"].create_dataset("compact_var", data=np.arange(4, dtype="int16"))
            made.dims[0].attach_scale(handle["PRODUCT/ground_pixel"])
        narrow[key] = copy.read_bytes()
    bad = refs.verify(repo, 3, fetch=narrow.__getitem__)["mismatches"]
    assert any(m.endswith("compact_var") for m in bad)


def test_the_bucket_is_read_with_a_generic_user_agent(monkeypatch):
    """The anonymous S3 client announces a generic user agent and a timeout."""
    import obstore

    seen = {}

    class Store:
        def __init__(self, *args, **kwargs):
            seen.update(kwargs)

        def get(self, key):
            class Result:
                def bytes(self):
                    return b"x"

            return Result()

    monkeypatch.setattr(obstore.store, "S3Store", Store)
    assert refs.fetch_s3("meeo-s5p/OFFL/x.nc") == b"x"
    assert seen["client_options"]["user_agent"] == refs.USER_AGENT
    assert seen["skip_signature"] is True


def test_store_prefix_and_group_path():
    """Prefix and path are functions of the file name."""
    assert (
        refs.store_prefix("OFFL", "AER_LH", "03")
        == "bkr/polar/tropomi_offl_aer_lh_c03_virtual.icechunk"
    )
    assert refs.group_path(pd.Timestamp("2024-03-15T00:00"), 5) == "2024/03/00005"

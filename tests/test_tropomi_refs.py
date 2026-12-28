"""TROPOMI chunk references: day-stacked shape classes, nothing dropped, resume, readback."""

import json

import h5py
import icechunk
import numpy as np
import pandas as pd
import pytest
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


def run(repo, base, files, days=("2024-03-15",), **kwargs):
    """``append_days`` over the given files read from memory."""
    return refs.append_days(
        repo,
        "OFFL",
        "AER_LH",
        "03",
        [pd.Timestamp(d) for d in days],
        fetch=files.__getitem__,
        url_for=lambda key: f"file://{base}/{key}",
        entries=lambda day: [
            {"name": k, "size": len(v)} for k, v in files.items() if f"/{day:%Y/%m/%d}/" in k
        ],
        workers=1,
        **kwargs,
    )


def stored(repo):
    """The store's root group, read-only."""
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def classes(repo, day="2024/03/15"):
    """``{class name: granule count}`` of a day."""
    return {name: g["granule_source_key"].shape[0] for name, g in stored(repo)[day].groups()}


def test_equal_shapes_are_stacked_and_a_truncated_granule_is_its_own_class(local_config, source):
    """Granules of one shape share arrays on a leading granule dimension; others get a class."""
    base, files = source
    repo = open_repo(local_config, base)
    assert run(repo, base, files) == 3
    found = classes(repo)
    assert sorted(found.values()) == [1, 2]
    two = next(n for n, c in found.items() if c == 2)
    group = stored(repo)[f"2024/03/15/{two}"]
    latitude = group["PRODUCT/latitude"]
    assert latitude.shape == (2, 1, 12, 4)
    assert dict(latitude.metadata.dimension_names and [("d", latitude.metadata.dimension_names)])
    assert latitude.metadata.dimension_names[0] == "granule"
    assert list(group["granule_orbit"][...]) == [33265, 33265]
    assert [str(k).endswith(".nc") for k in group["granule_source_key"][...]] == [True, True]
    start = group["granule_start_time"][...]
    assert start[0] <= start[1]
    assert "signature" in group.attrs


def test_every_group_and_dataset_of_the_file_is_stored_and_verifies(local_config, source):
    """Readback against the source: values, shapes, dtypes, attributes, groups, file attrs."""
    base, files = source
    repo = open_repo(local_config, base)
    run(repo, base, files)
    result = refs.verify(repo, 3, fetch=files.__getitem__)
    assert result["mismatches"] == [] and result["sampled"] >= 2
    klass = next(
        g for _, g in stored(repo)["2024/03/15"].groups() if g["granule_orbit"].shape[0] == 2
    )
    group_attrs = json.loads(str(klass["granule_group_attrs"][0]))
    assert group_attrs["PRODUCT"]["group_note"] == "product group"
    assert "METADATA/ISO_METADATA/gmd:identificationInfo" in group_attrs
    assert json.loads(str(klass["granule_file_attrs"][0]))["processor_version"] == "02.04.00"
    assert "compact_var" in klass["PRODUCT"] and "root_var" in klass
    assert list(klass["PRODUCT/state_vector_length"][0]) == ["alpha", "be", "c", ""]
    assert klass["PRODUCT/time_utc"].dtype.kind == "U"


def test_a_rerun_writes_nothing_and_a_new_file_is_appended_along_granule(local_config, source):
    """Files already in the day are skipped by source key; a new one grows its class."""
    base, files = source
    repo = open_repo(local_config, base)
    first = dict(list(files.items())[:2])
    assert run(repo, base, first) == 2
    assert run(repo, base, first) == 0
    assert run(repo, base, files) == 1
    assert sorted(classes(repo).values()) == [1, 2]
    assert refs.verify(repo, 3, fetch=files.__getitem__)["mismatches"] == []


def test_days_of_a_batch_share_one_commit(local_config, source):
    """Two days written together are one snapshot, each under its own day group."""
    base, files = source
    key = NAME.format(
        day="2024/03/16",
        start="20240316T000000",
        stop="20240316T012000",
        orbit="33280",
        created="20240317T010000",
    )
    path = base / key
    path.parent.mkdir(parents=True, exist_ok=True)
    make_file(path, 12, 9)
    files = {**files, key: path.read_bytes()}
    repo = open_repo(local_config, base)
    before = len(list(repo.ancestry(branch="main")))
    assert run(repo, base, files, days=("2024-03-15", "2024-03-16")) == 4
    assert len(list(repo.ancestry(branch="main"))) == before + 1
    assert classes(repo, "2024/03/16") == {next(iter(classes(repo, "2024/03/16"))): 1}


def test_a_lost_commit_race_leaves_the_batch_pending_and_a_rerun_writes_it(local_config, source):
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
    assert sum(classes(repo).values()) == 1
    assert run(repo, base, files) == 2
    assert sum(classes(repo).values()) == 3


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
    assert len(list(repo.ancestry(branch="main"))) == 1


def test_verify_flags_a_changed_value_attribute_or_group(local_config, source):
    """A read-back against different files reports the mismatching datasets and groups."""
    base, files = source
    repo = open_repo(local_config, base)
    run(repo, base, files)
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
    for tail in (
        "PRODUCT/latitude",
        "PRODUCT/scanline",
        "PRODUCT/time_utc",
        "PRODUCT/aerosol_mid_height",
        "group PRODUCT",
        "group METADATA/ISO_METADATA",
    ):
        assert any(m.endswith(tail) for m in bad), tail


def test_an_array_above_the_inline_cap_is_refused(local_config, source, monkeypatch):
    """Strings and compact arrays are copied only up to the cap; above it the file is refused."""
    base, files = source
    repo = open_repo(local_config, base)
    monkeypatch.setattr(refs, "MAX_INLINE_BYTES", 40)
    with pytest.raises(refs.Unreferenceable, match="exceeds the cap"):
        run(repo, base, files)
    assert len(list(repo.ancestry(branch="main"))) == 1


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


def test_store_prefix():
    """The prefix is a function of stream, product and collection, and is the v2 layout."""
    assert (
        refs.store_prefix("OFFL", "AER_LH", "03")
        == "bkr/polar/tropomi_offl_aer_lh_c03_virtual_stacked.icechunk"
    )

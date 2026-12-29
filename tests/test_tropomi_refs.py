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


def make_file(path, scanlines, seed, compound=False, empty=False, big_attr=False):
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
        compact.attrs["_FillValue"] = np.int32(-1)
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
        if empty:
            product.create_dataset("nothing", data=h5py.Empty("f"))
        if big_attr:
            handle.attrs["big"] = "x" * 200_000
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


def classes(repo):
    """``{class group: granule count}`` of the store."""
    return {
        name: g["granule_source_key"].shape[0]
        for name, g in stored(repo).groups()
        if "granule_source_key" in g
    }


def test_equal_shapes_are_stacked_and_a_truncated_granule_is_its_own_class(local_config, source):
    """Granules of one shape share arrays on a leading granule dimension; others get a class."""
    base, files = source
    repo = open_repo(local_config, base)
    assert run(repo, base, files) == 3
    found = classes(repo)
    assert sorted(found.values()) == [1, 2]
    two = next(n for n, c in found.items() if c == 2)
    group = stored(repo)[f"{two}"]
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
        g
        for _, g in stored(repo).groups()
        if "granule_orbit" in g and g["granule_orbit"].shape[0] == 2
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


def test_days_of_a_batch_share_one_commit_and_classes_recur_across_days(local_config, source):
    """Two days written together are one snapshot; a class holds both days on one axis."""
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
    found = classes(repo)
    assert sorted(found.values()) == [1, 3]
    twelve = next(n for n, c in found.items() if c == 3)
    starts = stored(repo)[twelve]["granule_start_time"][...]
    assert list(starts) == sorted(starts)
    index = stored(repo)["granule_index/2024/03"]
    assert index["key"].shape == (4,)
    assert set(index["class_group"][...]) == set(found)
    assert run(repo, base, files, days=("2024-03-15", "2024-03-16")) == 0
    assert refs.verify(repo, 50, fetch=files.__getitem__)["mismatches"] == []


def test_per_granule_histogram_attributes_do_not_split_the_class(local_config, source):
    """Overflow counts differ per file: same class, values kept per granule and verified."""
    base, files = source
    odd = {}
    for n, count in enumerate((7, 9)):
        key = extra_file(base, f"0{n}00", f"334{n}0")
        (name,) = key
        path = base / name
        with h5py.File(path, "r+") as handle:
            hist = handle["PRODUCT"].create_dataset("hist", data=np.arange(4, dtype="int32"))
            hist.attrs["number_of_overflow_values"] = np.int32(count)
            hist.attrs["units"] = "1"
            hist.attrs["comment"] = "source comment"
            hist.attrs["geolocation_sampling_total"] = np.int32(100 + count)
            delta = handle["PRODUCT"].create_dataset("delta_time", data=np.arange(4, dtype="int32"))
            delta.attrs["units"] = f"milliseconds since 2024-03-1{n} 00:00:00"
        odd[name] = path.read_bytes()
    repo = open_repo(local_config, base)
    assert run(repo, base, odd) == 2
    assert list(classes(repo).values()) == [2]
    klass = stored(repo)[next(iter(classes(repo)))]
    assert "number_of_overflow_values" not in klass["PRODUCT/hist"].attrs
    assert klass["PRODUCT/hist"].attrs["units"] == "1"
    per_granule = [json.loads(str(v)) for v in klass["granule_array_attrs"][...]]
    assert [p["PRODUCT/hist"]["number_of_overflow_values"] for p in per_granule] == [7, 9]
    assert [p["PRODUCT/hist"]["geolocation_sampling_total"] for p in per_granule] == [107, 109]
    assert [p["PRODUCT/delta_time"]["units"] for p in per_granule] == [
        "milliseconds since 2024-03-10 00:00:00",
        "milliseconds since 2024-03-11 00:00:00",
    ]
    assert "units" not in klass["PRODUCT/delta_time"].attrs
    assert klass["PRODUCT/delta_time"].attrs["per_granule_attrs"] == ["units"]
    assert "granule_array_attrs" in klass["PRODUCT/delta_time"].attrs["per_granule_attrs_note"]
    assert klass["PRODUCT/hist"].attrs["comment"] == "source comment"
    assert klass["PRODUCT/hist"].attrs["per_granule_attrs"] == [
        "geolocation_sampling_total",
        "number_of_overflow_values",
    ]
    assert refs.verify(repo, 50, fetch=odd.__getitem__)["mismatches"] == []
    changed = {}
    for name, data in odd.items():
        copy = base / "changed.nc"
        copy.write_bytes(data)
        with h5py.File(copy, "r+") as handle:
            handle["PRODUCT/hist"].attrs["number_of_overflow_values"] = np.int32(99)
        changed[name] = copy.read_bytes()
    assert refs.verify(repo, 50, fetch=changed.__getitem__)["mismatches"]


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
        == "bkr/polar/tropomi_offl_aer_lh_c03_stacked.icechunk"
    )


def extra_file(base, start, orbit, lines=12, processor="020400", date="20240315", **kwargs):
    """One more granule of the day (file bytes by key)."""
    key = (
        f"meeo-s5p/OFFL/L2__AER_LH/2024/03/15/S5P_OFFL_L2__AER_LH_{date}T{start}00_"
        f"{date}T{start}50_{orbit}_03_{processor}_20240316T010000.nc"
    )
    path = base / key
    path.parent.mkdir(parents=True, exist_ok=True)
    make_file(path, lines, int(orbit), **kwargs)
    return {key: path.read_bytes()}


def test_a_late_granule_goes_to_a_sibling_group_and_verify_covers_it(local_config, source):
    """A file starting before the stored tail of its class never reorders; it is a late group."""
    base, files = source
    repo = open_repo(local_config, base)
    late = extra_file(base, "2330", "33290", date="20240314")
    run(repo, base, files)
    before = classes(repo)
    two = next(n for n, c in before.items() if c == 2)
    tail = stored(repo)[f"{two}"]["granule_start_time"][...].copy()
    assert run(repo, base, {**files, **late}) == 1
    after = classes(repo)
    assert after[two] == 2 and after[f"{two}_late1"] == 1
    root = stored(repo)
    assert (root[f"{two}"]["granule_start_time"][...] == tail).all()
    assert "signature" in root[f"{two}_late1"].attrs
    assert refs.verify(repo, 50, fetch={**files, **late}.__getitem__)["mismatches"] == []
    # another late file is a second sibling; a later file still appends to the main group.
    later = extra_file(base, "2340", "33291", date="20240314")
    assert run(repo, base, {**files, **late, **later}) == 1
    assert classes(repo)[f"{two}_late2"] == 1
    newest = extra_file(base, "0800", "33292")
    assert run(repo, base, {**files, **late, **later, **newest}) == 1
    assert classes(repo)[two] == 3


def test_two_processor_versions_never_share_a_granule_axis(local_config, source):
    """The same layout under another processor version is its own class."""
    base, files = source
    other = extra_file(base, "0200", "33300", processor="020500")
    same = extra_file(base, "0210", "33301", processor="020400")
    repo = open_repo(local_config, base)
    run(repo, base, {**dict(list(files.items())[:1]), **same})
    run(repo, base, {**dict(list(files.items())[:1]), **same, **other})
    found = classes(repo)
    assert sorted(found.values()) == [1, 2]
    odd = next(n for n, c in found.items() if c == 1)
    assert [str(p) for p in stored(repo)[f"{odd}/granule_processor"][...]] == ["020500"]


def test_attribute_text_longer_than_the_stored_width_is_refused_not_cut(local_config, source):
    """A later granule whose attribute JSON exceeds the stored width raises; nothing is cut."""
    base, files = source
    repo = open_repo(local_config, base)
    run(repo, base, files)
    huge = extra_file(base, "0900", "33310", big_attr=True)
    with pytest.raises(refs.Unreferenceable, match="exceeds the width"):
        run(repo, base, {**files, **huge})
    assert sum(classes(repo).values()) == 3


def test_an_index_text_longer_than_its_width_is_refused(local_config, source, monkeypatch):
    """Source keys longer than the index width are refused."""
    from planetary_datasets.providers.virtualized import stacked_refs

    base, files = source
    monkeypatch.setattr(stacked_refs, "TEXT_WIDTH", 20)
    repo = open_repo(local_config, base)
    with pytest.raises(refs.Unreferenceable, match="exceeds the width"):
        run(repo, base, files)


def test_an_empty_dataset_is_refused_clearly(local_config, source):
    """A null-dataspace dataset cannot be stored: a clear refusal, not a crash."""
    base, _ = source
    odd = extra_file(base, "0500", "33320", empty=True)
    repo = open_repo(local_config, base)
    with pytest.raises(refs.Unreferenceable, match="empty"):
        run(repo, base, odd)


def test_fill_values_are_kept_and_verify_compares_attributes_both_ways(local_config, source):
    """_FillValue stays (as source_FillValue) on every array; extra attributes are flagged."""
    base, files = source
    repo = open_repo(local_config, base)
    run(repo, base, files)
    klass = next(
        g
        for _, g in stored(repo).groups()
        if "granule_orbit" in g and g["granule_orbit"].shape[0] == 2
    )
    assert klass["PRODUCT/compact_var"].attrs["source_FillValue"] == -1
    assert klass["PRODUCT/latitude"].attrs["source_FillValue"] == -999
    assert refs.verify(repo, 50, fetch=files.__getitem__)["mismatches"] == []
    changed = {}
    for key, data in files.items():
        copy = base / "changed.nc"
        copy.write_bytes(data)
        with h5py.File(copy, "r+") as handle:
            handle["PRODUCT/compact_var"].attrs["_FillValue"] = np.int32(-2)
            handle["PRODUCT"].attrs["added"] = "source has more"
        changed[key] = copy.read_bytes()
    bad = refs.verify(repo, 50, fetch=changed.__getitem__)["mismatches"]
    assert any(m.endswith("PRODUCT/compact_var") for m in bad)
    assert any(m.endswith("group PRODUCT") for m in bad)


def test_a_missing_end_defaults_to_yesterday_utc(monkeypatch):
    """Without --end the range stops at yesterday (UTC), never today."""
    days = []
    monkeypatch.setattr(refs, "open_repo", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        refs, "append_days", lambda repo, s, p, c, batch, **kwargs: days.extend(batch) or 0
    )
    yesterday = pd.Timestamp.now("UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    start = yesterday - pd.Timedelta(days=1)
    refs.main(
        [
            "--stream",
            "OFFL",
            "--product",
            "AER_LH",
            "--collection",
            "03",
            "--start",
            f"{start:%Y-%m-%d}",
        ]
    )
    assert days == [start, yesterday]


def test_retry_repeats_transient_errors_with_full_jitter_and_stops_at_refusals():
    """Conflicts and network errors are retried a bounded number of times; refusals are not."""
    from planetary_datasets.providers.virtualized import stacked_refs

    pauses, calls = [], []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError("reset")
        return "ok"

    assert stacked_refs.retry(flaky, sleep=pauses.append) == "ok"
    assert len(pauses) == 2 and all(0 <= p <= 2.0 * 2**i for i, p in enumerate(pauses))

    def always():
        raise TimeoutError("timed out")

    pauses.clear()
    with pytest.raises(TimeoutError):
        stacked_refs.retry(always, tries=4, base=1.0, cap=2.0, sleep=pauses.append)
    assert len(pauses) == 3 and max(pauses) <= 2.0

    def refused():
        calls.append(2)
        raise refs.Unreferenceable("no")

    calls.clear()
    with pytest.raises(refs.Unreferenceable):
        stacked_refs.retry(refused, sleep=pauses.append)
    assert calls == [2]
    assert stacked_refs.is_transient(RuntimeError("HTTP status 503 from server"))
    assert not stacked_refs.is_transient(ValueError("bad value"))


def test_manifests_are_split_along_granule_for_a_new_and_a_reopened_store(local_config):
    """The splitting config is applied at every open: granule, 64 chunks per split."""

    def split_sizes(repo):
        return [
            (str(dim), size)
            for _, dims in repo.config.manifest.splitting.split_sizes
            for dim, size in dims
        ]

    for _ in range(2):
        repo = refs.open_repo("OFFL", "AER_LH", "03", create=True)
        ((dim, size),) = split_sizes(repo)
        assert "granule" in dim and size == 64


def test_a_source_attribute_named_like_the_marker_is_refused(local_config, source):
    """The marker attributes never overwrite a source attribute; a clash is refused."""
    base, _ = source
    key = extra_file(base, "0100", "33400")
    (name,) = key
    with h5py.File(base / name, "r+") as handle:
        hist = handle["PRODUCT"].create_dataset("hist", data=np.arange(4, dtype="int32"))
        hist.attrs["number_of_overflow_values"] = np.int32(1)
        hist.attrs["per_granule_attrs_note"] = "mine"
    repo = open_repo(local_config, base)
    with pytest.raises(refs.Unreferenceable, match="per_granule_attrs_note"):
        run(repo, base, {name: (base / name).read_bytes()})


def test_every_reference_carries_the_listing_last_modified_as_its_checksum(
    local_config, source, monkeypatch
):
    """A source replaced after listing must fail to read: the listing time is each ref's checksum."""
    import datetime as dt

    import icechunk

    base, files = source
    stamps = {
        key: pd.Timestamp("2024-03-16 01:00:00", tz="Europe/Paris") + pd.Timedelta(hours=i)
        for i, key in enumerate(files)
    }
    seen = []
    original = icechunk.IcechunkStore.set_virtual_ref

    def spy(self, key, location, **kwargs):
        seen.append((location, kwargs.get("checksum")))
        return original(self, key, location, **kwargs)

    monkeypatch.setattr(icechunk.IcechunkStore, "set_virtual_ref", spy)
    repo = open_repo(local_config, base)
    written = refs.append_days(
        repo,
        "OFFL",
        "AER_LH",
        "03",
        [pd.Timestamp("2024-03-15")],
        fetch=files.__getitem__,
        url_for=lambda key: f"file://{base}/{key}",
        entries=lambda day: [
            {"name": k, "size": len(v), "LastModified": stamps[k].to_pydatetime()}
            for k, v in files.items()
        ],
        workers=1,
    )
    assert written == 3 and seen
    expected = {f"file://{base}/{k}": stamps[k].tz_convert("UTC").to_pydatetime() for k in files}
    assert {location for location, _ in seen} == set(expected)
    for location, checksum in seen:
        assert checksum == expected[location]
        assert checksum.tzinfo is dt.timezone.utc

"""The per-variable append, concat and lossless checks write exactly what they did before.

Each test runs the same input through the current code and through the frozen copy in
``multidim_before`` (origin/main before the rewrite) and compares the results: datasets
variable by variable, and stores array by array (values, dtypes, fills, chunks, codecs,
attributes) and as xarray decodes them (values and encodings).
"""

import itertools

import icechunk
import multidim_before as before
import numpy as np
import pytest
import xarray as xr
import zarr

from planetary_datasets.common import lossless, multidim
from planetary_datasets.common.lossless import LossyCastError

# ------------------------------------------------------------------ comparison helpers


def _same_dataset(new: xr.Dataset, old: xr.Dataset) -> None:
    xr.testing.assert_identical(new, old)
    assert list(new.variables) == list(old.variables)
    assert dict(new.sizes) == dict(old.sizes)
    assert new.attrs == old.attrs
    assert new.encoding == old.encoding
    for name in old.variables:
        a, b = new[name].variable, old[name].variable
        assert a.dims == b.dims, name
        assert a.dtype == b.dtype, name
        assert a.attrs == b.attrs, name
        assert a.encoding == b.encoding, name
        np.testing.assert_array_equal(a.values, b.values, err_msg=name, strict=True)


def _repo(path) -> icechunk.Repository:
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))


def _arrays(group: zarr.Group, prefix: str = "") -> dict[str, zarr.Array]:
    out = {f"{prefix}{name}": array for name, array in group.arrays()}
    for name, child in group.groups():
        out.update(_arrays(child, f"{prefix}{name}/"))
    return out


def _same_store(new_repo: icechunk.Repository, old_repo: icechunk.Repository) -> None:
    new_root = zarr.open_group(new_repo.readonly_session("main").store, mode="r")
    old_root = zarr.open_group(old_repo.readonly_session("main").store, mode="r")
    assert dict(new_root.attrs) == dict(old_root.attrs)
    assert sorted(n for n, _ in new_root.groups()) == sorted(n for n, _ in old_root.groups())
    for name, _ in old_root.groups():
        assert dict(new_root[name].attrs) == dict(old_root[name].attrs), name
    new, old = _arrays(new_root), _arrays(old_root)
    assert sorted(new) == sorted(old)
    for name, b in old.items():
        a = new[name]
        assert a.shape == b.shape, name
        assert a.dtype == b.dtype, name
        assert a.chunks == b.chunks, name
        assert repr(a.fill_value) == repr(b.fill_value), name
        assert dict(a.attrs) == dict(b.attrs), name
        assert a.metadata.dimension_names == b.metadata.dimension_names, name
        assert repr(a.compressors) == repr(b.compressors), name
        assert repr(a.serializer) == repr(b.serializer), name
        av, bv = a[...], b[...]
        assert av.dtype == bv.dtype, name
        if av.dtype.kind == "f":
            # Bit for bit, NaN payloads included.
            np.testing.assert_array_equal(av.view(f"u{av.itemsize}"), bv.view(f"u{bv.itemsize}"))
        else:
            np.testing.assert_array_equal(av, bv, err_msg=name, strict=True)
    groups = [None] + [n for n, _ in old_root.groups()]
    for group in groups:
        decoded = [
            xr.open_zarr(r.readonly_session("main").store, group=group, consolidated=False).load()
            for r in (new_repo, old_repo)
        ]
        xr.testing.assert_identical(*decoded)
        for name in decoded[1].variables:
            enc = [{k: repr(v) for k, v in d[name].encoding.items()} for d in decoded]
            assert enc[0] == enc[1], name


def _both(tmp_path, partitions, **kwargs):
    """Write ``partitions`` [(ds, partition id)] through both versions; the two repos."""
    new_repo, old_repo = _repo(tmp_path / "new"), _repo(tmp_path / "old")
    for ds, partition in partitions:
        new_ok = multidim.append_partition(new_repo, ds.copy(deep=True), partition, **kwargs)
        old_ok = before.append_partition(old_repo, ds.copy(deep=True), partition, **kwargs)
        assert new_ok == old_ok
    return new_repo, old_repo


# ------------------------------------------------------------------ append_partition


def _partition(n: int, bins: int, seed: int, extra: dict | None = None) -> xr.Dataset:
    rng = np.random.default_rng(seed)
    variables = {
        "halves": ("row", np.arange(n, dtype="float64") / 2),
        "precise": ("row", rng.random(n)),
        "count": ("row", rng.integers(0, 100, n).astype("int64"), {"_FillValue": -999}),
        "flag": ("row", rng.integers(0, 3, n).astype("int16"), {"_FillValue": 7}),
        "station": ("row", np.array([f"s{i * seed}" for i in range(n)], dtype=object)),
        "time": ("row", np.datetime64("2026-01-01", "s") + np.arange(n).astype("m8[s]") * seed),
        "lag": ("row", np.arange(n).astype("m8[ms]")),
        "profile": (("row", "bin"), rng.integers(0, 9, (n, bins)).astype("uint8")),
        "level_qc": (("row", "bin"), rng.integers(0, 9, (n, bins)).astype("int32")),
        "level": (("row", "bin"), rng.random((n, bins)).astype("float32"), {"units": "m"}),
        "bin_height": ("bin", np.arange(bins, dtype="float64")),
        "file": ("file", np.array([f"f{seed}"], dtype=object)),
        "file_size": ("file", np.array([seed * 1000], dtype="int64")),
    }
    variables.update(extra or {})
    ds = xr.Dataset(variables, attrs={"mission": "test", "Sources": np.array(["a", "b"])})
    ds["precise"].values[1] = np.nan
    return ds


def test_append_writes_what_it_wrote_before(tmp_path):
    """Growing, padded, new, missing, cast and widened columns store as before."""
    p0 = _partition(5, 3, 1)
    # The fixed dimension grows in the store; a column new to it arrives; one is missing.
    p1 = _partition(4, 5, 2, {"later": ("row", np.linspace(0, 1, 4))}).drop_vars("lag")
    # Integral floats into a stored int column, and a partition narrower on bin (padded).
    p2 = _partition(6, 2, 3)
    p2["count"] = p2["count"].astype("float64")
    # A value float16 cannot hold (widened), and fractions in an int column (to float64).
    p3 = _partition(3, 5, 4)
    p3["halves"].values[0] = 1 / 3
    p3["flag"] = ("row", np.array([0.5, 1.0, 2.0]), {"_FillValue": 7})
    partitions = [(p0, "p0"), (p1, "p1"), (p2, "p2"), (p3, "p3"), (p3, "p3")]
    new, old = _both(tmp_path, partitions, fixed_dims=["bin"], label="t")
    _same_store(new, old)


def test_an_int_column_cast_to_a_stored_float_pads_with_nan_as_before(tmp_path):
    """The cast comes before the padding: padding int8 first would store 0 for missing."""
    first = xr.Dataset({"v": (("row", "bin"), np.array([[0.5, 1.5, 2.5]]))})
    second = xr.Dataset({"v": (("row", "bin"), np.array([[1, 2]], dtype="int8"))})
    new, old = _both(tmp_path, [(first, "a"), (second, "b")], fixed_dims=["bin"])
    _same_store(new, old)
    stored = zarr.open_group(new.readonly_session("main").store, mode="r")["v"][...]
    assert stored.dtype == np.float16 and np.isnan(stored[1, 2])


def test_groups_also_and_keep_dtypes_write_what_they_did_before(tmp_path):
    """Groups, ``also`` and ``keep_dtypes`` store as before."""
    p0 = _partition(4, 3, 5)
    p1 = _partition(2, 3, 6)
    for group in ("a", "b"):
        new, old = _both(
            tmp_path / group,
            [(p0, "d0"), (p1, "d1")],
            fixed_dims=["bin"],
            group=group,
            keep_dtypes=["halves"],
            also=(),
        )
        _same_store(new, old)
    new, old = _both(tmp_path / "also", [(p0, "m0"), (p1, "m1")], fixed_dims=["bin"], also=["x"])
    _same_store(new, old)


def test_partitions_without_a_ledger_write_what_they_did_before(tmp_path):
    """Appends with ``partition=None`` store as before."""
    parts = [(_partition(3, 2, s), None) for s in range(1, 4)]
    new, old = _both(tmp_path, parts, fixed_dims=["bin"])
    _same_store(new, old)


def test_a_lossy_cast_still_commits_nothing(tmp_path):
    """A value that does not fit is refused before any commit, as before.

    ``object`` values skip the numeric fit check, so the cast itself has to catch them; the
    first growing variable has been written into the session by then, but never committed.
    """
    first = xr.Dataset({"a": ("row", np.array([1.0, 2.0])), "z": ("row", np.array([0.5, 1.0]))})
    bad = xr.Dataset(
        {"a": ("row", np.array([3.0, 4.0])), "z": ("row", np.array([0.1, 0.5], dtype=object))}
    )
    for module, path in ((multidim, "new"), (before, "old")):
        repo = _repo(tmp_path / path)
        module.append_partition(repo, first, "p0")
        tip = repo.lookup_branch("main")
        with pytest.raises(LossyCastError, match="z: object values do not all fit float16"):
            module.append_partition(repo, bad, "p1")
        assert repo.lookup_branch("main") == tip
        assert multidim.ledger(repo) == {"p0"}
        assert zarr.open_group(repo.readonly_session("main").store, mode="r")["a"].shape == (2,)


def test_a_lossy_variable_off_the_growing_dimensions_still_refuses_the_partition(tmp_path):
    """A non-numeric value no stored float holds is refused off the growing dims too."""
    first = xr.Dataset({"a": ("row", np.array([1.0, 2.0])), "h": ("bin", np.array([0.5, 1.0]))})
    bad = xr.Dataset(
        {"a": ("row", np.array([3.0])), "h": ("bin", np.array([0.1, 0.5], dtype=object))}
    )
    for module, path in ((multidim, "new"), (before, "old")):
        repo = _repo(tmp_path / path)
        module.append_partition(repo, first, "p0", fixed_dims=["bin"])
        tip = repo.lookup_branch("main")
        with pytest.raises(LossyCastError):
            module.append_partition(repo, bad, "p1", fixed_dims=["bin"])
        assert repo.lookup_branch("main") == tip


# ------------------------------------------------------------------ concat_frames


def _frame(rows: int, layers: int, seed: int, *, drop=(), extra=None) -> xr.Dataset:
    rng = np.random.default_rng(seed)
    variables = {
        "p_x": (("p_along_track", "p_nlayers"), rng.random((rows, layers)).astype("float32")),
        "p_q": (
            ("p_along_track", "p_nlayers"),
            rng.integers(0, 5, (rows, layers)).astype("int16"),
            {"_FillValue": -1, "units": f"u{seed}"},
        ),
        "p_flag": ("p_along_track", rng.integers(0, 2, rows).astype("uint8")),
        "p_ok": ("p_along_track", rng.integers(0, 2, rows).astype(bool)),
        "p_t": ("p_along_track", np.arange(rows).astype("m8[s]") + np.datetime64("2026", "s")),
        "p_label": ("p_along_track", np.array([f"r{seed}{i}" for i in range(rows)])),
        "p_name": ("p_frame", np.array([f"frame{seed}"], dtype=object)),
        "p_bounds": (("p_frame", "p_nvals"), rng.random((1, 2 + seed % 2))),
        "p_scalar_int": ("p_frame", np.array([seed], dtype="int32")),
    }
    for name in drop:
        variables.pop(name)
    variables.update(extra or {})
    ds = xr.Dataset(variables, attrs={"frame_attr": seed})
    ds["p_x"].encoding = {"dtype": "float32", "chunksizes": (rows, layers)}
    return ds


def _frames_cases():
    yield [_frame(3, 4, 1)]
    yield [_frame(3, 4, 1), _frame(5, 6, 2), _frame(2, 4, 3)]
    # Variables some frames lack, first and later.
    yield [_frame(3, 4, 1, drop=["p_q", "p_name"]), _frame(4, 2, 2), _frame(2, 3, 3, drop=["p_t"])]
    # dtype promotion across frames: int16 and float32, uint8 and int8, U widths and object.
    yield [
        _frame(2, 3, 1),
        _frame(
            3,
            3,
            2,
            extra={
                "p_q": (("p_along_track", "p_nlayers"), np.full((3, 3), 0.5, "float32")),
                "p_flag": ("p_along_track", np.array([-1, 0, 1], "int8")),
                "p_label": ("p_along_track", np.array(["longer", "a", "bb"], dtype=object)),
                "p_scalar_int": ("p_frame", np.array([2.5])),
            },
        ),
    ]
    # A per-file variable without the frame dimension, padded on a dimension of its own.
    yield [
        _frame(2, 3, 1, extra={"p_lone": ("p_extra", np.arange(4.0))}),
        _frame(3, 3, 2, extra={"p_lone": ("p_extra", np.arange(2.0))}),
    ]


@pytest.mark.parametrize("index", range(5))
def test_concat_frames_joins_as_before(index, tmp_path):
    """Each case joins to the same dataset, frames emptied, and stores the same."""
    frames = list(_frames_cases())[index]
    expected = before.concat_frames([f.copy(deep=True) for f in frames], "p", 7)
    given = [f.copy(deep=True) for f in frames]
    got = multidim.concat_frames(given, "p", 7)
    assert given == []
    _same_dataset(got, expected)
    # And the stores they make, including a second day appended on top.
    new, old = _repo(tmp_path / "new"), _repo(tmp_path / "old")
    fixed = [d for d in got.dims if d not in ("p_along_track", "p_frame")]
    for day in range(2):
        multidim.append_partition(new, got.copy(deep=True), f"d{day}", fixed_dims=fixed)
        before.append_partition(old, expected.copy(deep=True), f"d{day}", fixed_dims=fixed)
    _same_store(new, old)


def test_concat_frames_with_coordinates_or_no_frame_variables_matches_too():
    """Frames with coordinates, or only track variables, still go through xarray whole."""
    with_coords = [_frame(2, 3, s).assign_coords(p_nlayers=np.arange(3)) for s in (1, 2)]
    track_only = [
        xr.Dataset({"p_v": ("p_along_track", np.arange(n, dtype="float32"))}) for n in (2, 3)
    ]
    for frames in (with_coords, track_only):
        expected = before.concat_frames([f.copy(deep=True) for f in frames], "p", 0)
        given = [f.copy(deep=True) for f in frames]
        _same_dataset(multidim.concat_frames(given, "p", 0), expected)
        assert given == []


def test_concat_granules_joins_as_before():
    """Sentinel-4's wrapper over concat_frames joins as before."""
    from planetary_datasets.providers.eumetsat import sentinel4

    def granule(rows, seed):
        rng = np.random.default_rng(seed)
        return (
            xr.Dataset(
                {
                    "radiance": (("scanline", "band"), rng.random((rows, 3)).astype("float32")),
                    "granule_name": ("granule", np.array([f"g{seed}"], dtype=object)),
                }
            ),
            "scanline",
        )

    frames = [granule(2, 1), granule(4, 2)]
    got, track = sentinel4.concat_granules(frames, 3)
    original = multidim.concat_frames
    try:
        multidim.concat_frames = before.concat_frames
        expected, _ = sentinel4.concat_granules(frames, 3)
    finally:
        multidim.concat_frames = original
    assert track == "scanline"
    _same_dataset(got, expected)


# ------------------------------------------------------------------ lossless


_NUMERIC = [np.dtype(t) for t in ("bool", "u1", "u2", "u4", "u8", "i1", "i2", "i4", "i8")] + [
    np.dtype(t) for t in ("f2", "f4", "f8")
]


def _samples(dtype: np.dtype) -> np.ndarray:
    if dtype.kind == "b":
        return np.array([True, False])
    if dtype.kind in "iu":
        info = np.iinfo(dtype)
        return np.array([info.min, info.max, 0, 1, info.max // 3], dtype=dtype)
    info = np.finfo(dtype)
    return np.array(
        [info.min, info.max, info.tiny, info.smallest_subnormal, -0.0, np.nan, np.inf, -np.inf]
        + [1 / 3, 0.1, 1e-5, 65504.0, 2**24 + 1],
        dtype=dtype,
    )


@pytest.mark.parametrize("source,target", list(itertools.product(_NUMERIC, _NUMERIC)))
def test_round_trip_decisions_are_unchanged(source, target):
    """The skip for dtypes that hold every value never changes a decision."""
    with np.errstate(over="ignore", invalid="ignore"):
        values = _samples(source)
    for case in (values, values[:1], values[np.isfinite(values)] if source.kind == "f" else values):
        assert lossless._round_trips(case, target) == before._round_trips(case, target)
    if lossless._holds_every_value(source, target):
        # The skipped check would always have passed.
        assert before._round_trips(values, target)
        assert before._round_trips(np.arange(-128, 128).astype(source), target)


def test_round_trips_in_blocks_decide_as_one_pass(monkeypatch):
    """Checking a large array block by block gives the one-pass answer."""
    rng = np.random.default_rng(0)
    monkeypatch.setattr(lossless, "ROUND_TRIP_BLOCK", 7)
    cases = [
        rng.random((50, 3)),
        rng.random(101).astype("float32"),
        np.arange(64, dtype="float64").reshape(8, 2, 4) / 4,
        np.full((40, 2), np.nan),
        np.arange(30.0),
    ]
    late = np.arange(90, dtype="float64") / 2
    late[-1] = 1 / 3  # only the last block fails
    cases.append(late)
    for values in cases:
        for dtype in ("float16", "float32", "int8", "int64", "uint8"):
            dtype = np.dtype(dtype)
            assert lossless._round_trips(values, dtype) == before._round_trips(values, dtype)


@pytest.mark.parametrize(
    "fill", [None, -999.0, 9.969209968386869e36, np.nan, 1 / 3, 65504.0, 1e-8, -1.0]
)
def test_narrowest_dtype_with_a_fill_decides_as_before(fill):
    """Testing the fill on its own decides as appending it to the values did."""
    for values in (
        np.array([0.5, 1.0, np.nan]),
        np.array([0.1, 0.2]),
        np.array([1.0, 2.0], dtype="float32"),
        np.arange(12.0).reshape(3, 4),
        np.array([], dtype="float64"),
        np.array(3.5),
    ):
        assert lossless.narrowest_dtype(values, fill) == before.narrowest_dtype(values, fill)

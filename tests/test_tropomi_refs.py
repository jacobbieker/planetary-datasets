"""TROPOMI chunk references: ragged granules in groups, resume, versions, readback."""

import h5py
import numpy as np
import pandas as pd
import pytest
import zarr

from planetary_datasets.providers.virtualized import tropomi_refs as refs
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

NAME = (
    "meeo-s5p/OFFL/L2__AER_LH/2024/03/15/"
    "S5P_OFFL_L2__AER_LH_{start}_{stop}_{orbit}_03_020400_{created}.nc"
)


def make_file(path, scanlines, seed):
    """A small granule: ``PRODUCT`` variables chunked at half the scanlines, other groups."""
    rng = np.random.default_rng(seed)
    with h5py.File(path, "w") as handle:
        handle.attrs["processor_version"] = "02.04.00"
        handle.attrs["orbit"] = 33265
        product = handle.create_group("PRODUCT")
        for name, size in (("time", 1), ("scanline", scanlines), ("ground_pixel", 4)):
            product.create_dataset(name, data=np.arange(size, dtype="int32"))
            product[name].make_scale(name)
        for name in ("latitude", "aerosol_mid_height"):
            data = rng.random((1, scanlines, 4)).astype("float32")
            data[0, 0, 0] = np.nan
            var = product.create_dataset(
                name, data=data, chunks=(1, scanlines // 2, 2), compression="gzip"
            )
            for axis, dim in enumerate(("time", "scanline", "ground_pixel")):
                var.dims[axis].attach_scale(product[dim])
        product.create_dataset(
            "time_utc",
            data=np.array(["a"] * scanlines, dtype=object).reshape(1, -1),
            dtype=h5py.string_dtype(),
        )
        for group in refs.GROUPS[1:]:
            handle.create_group(group)


@pytest.fixture
def source(tmp_path):
    """Test helper."""
    base = tmp_path / "src"
    files = {}
    for i, (start, orbit, created, lines) in enumerate(
        (
            ("20240315T000000", "33265", "20240316T010000", 12),
            ("20240315T010000", "33266", "20240316T020000", 16),
            ("20240315T000000", "33265", "20240320T010000", 12),
        )
    ):
        key = NAME.format(start=start, stop="20240315T012000", orbit=orbit, created=created)
        path = base / key
        path.parent.mkdir(parents=True, exist_ok=True)
        make_file(path, lines, i)
        files[key] = path.read_bytes()
    return base, files


def open_repo(local_config, base):
    """Test helper."""
    return open_virtual_repo(
        "test/tropomi_refs.icechunk", virtual_buckets=f"file://{base}", config=local_config
    )


def run(repo, base, files, **kwargs):
    """Test helper."""
    return refs.append_day(
        repo,
        "OFFL",
        "AER_LH",
        "03",
        pd.Timestamp("2024-03-15"),
        fetch=files.__getitem__,
        url_for=lambda key: f"file://{base}/{key}",
        entries=[{"name": k, "size": len(v)} for k, v in files.items()],
        workers=1,
        **kwargs,
    )


def test_ragged_granules_become_groups_named_by_orbit_and_a_reprocessing_is_suffixed(
    local_config, source
):
    """Test ragged granules become groups named by orbit and a reprocessing is suffixed."""
    base, files = source
    repo = open_repo(local_config, base)
    assert run(repo, base, files) == 3
    assert refs.stored_groups(repo) == {
        "2024/03/33265",
        "2024/03/33266",
        "2024/03/33265_20240320T010000",
    }
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    node = root["2024/03/33266"]
    assert node.attrs["start_time"] == "2024-03-15T01:00:00"
    assert node.attrs["end_time"] == "2024-03-15T01:20:00"
    assert node.attrs["source_key"].endswith("33266_03_020400_20240316T020000.nc")
    assert node.attrs["processor_version"] == "02.04.00"
    assert root["2024/03/33265/PRODUCT/latitude"].shape == (1, 12, 4)
    assert root["2024/03/33266/PRODUCT/latitude"].shape == (1, 16, 4)
    assert "time_utc" not in root["2024/03/33266/PRODUCT"]


def test_a_rerun_writes_nothing_and_a_new_file_is_added(local_config, source):
    """Test a rerun writes nothing and a new file is added."""
    base, files = source
    repo = open_repo(local_config, base)
    first = dict(list(files.items())[:2])
    assert run(repo, base, first) == 2
    assert run(repo, base, first) == 0
    assert run(repo, base, files) == 1
    assert len(refs.stored_groups(repo)) == 3
    assert (
        "created"
        in zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["revisions"]
    )


def test_other_collections_are_left_to_their_own_store(local_config, source):
    """Test other collections are left to their own store."""
    base, files = source
    repo = open_repo(local_config, base)
    other = {k.replace("_03_", "_04_"): v for k, v in files.items()}
    assert run(repo, base, other) == 0


def test_verify_reads_the_chunks_back_equal_and_flags_a_changed_file(local_config, source):
    """Test verify reads the chunks back equal and flags a changed file."""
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
        changed[key] = copy.read_bytes()
    bad = refs.verify(repo, 3, fetch=changed.__getitem__)
    assert bad["mismatches"] and all(m.endswith("PRODUCT/latitude") for m in bad["mismatches"])


def test_store_prefix_and_group_path():
    """Test store prefix and group path."""
    assert (
        refs.store_prefix("OFFL", "AER_LH", "03")
        == "bkr/polar/tropomi_offl_aer_lh_c03_virtual.icechunk"
    )
    assert refs.group_path(pd.Timestamp("2024-03-15T00:00"), 5) == "2024/03/00005"

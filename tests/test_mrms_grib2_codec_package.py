"""Installs ``packages/mrms-grib2`` and checks zarr finds its codec with no import.

The package is installed into a temporary ``--target`` directory, so the developer's
environment is untouched, and every check runs in a subprocess that has only that
directory added to ``sys.path``: what passes here is what a reader gets after
``pip install mrms-grib2-codec``.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

pytest.importorskip("PIL")
pytest.importorskip("xarray")

PACKAGE = Path(__file__).resolve().parents[1] / "packages" / "mrms-grib2"

# Writes a tiny zarr store whose single chunk is a gzipped GRIB2 file, then reads it back
# with xarray. Nothing imports mrms_grib2_codec: zarr must load it from the entry point.
READ_SCRIPT = textwrap.dedent(
    """
    import gzip, sys
    from pathlib import Path

    import numpy as np
    import xarray as xr
    import zarr

    sys.path.insert(0, sys.argv[2])
    from grib2_fixtures import grib2

    root = Path(sys.argv[1]) / "tiny.zarr"
    values = np.round(np.random.default_rng(0).uniform(-30, 60, (6, 8)), 1).astype("f4")
    values[2, 3] = -999
    group = zarr.open_group(root, mode="w")
    arr = group.create_array(
        "reflectivity",
        shape=(1, 6, 8),
        chunks=(1, 6, 8),
        dtype="float32",
        fill_value=-999.0,
        compressors=[{"name": "mrms_grib2", "configuration": {}}],
        dimension_names=("time", "latitude", "longitude"),
    )
    (root / "reflectivity" / "c" / "0" / "0").mkdir(parents=True)
    (root / "reflectivity" / "c" / "0" / "0" / "0").write_bytes(
        gzip.compress(grib2(values, bitmap=True))
    )
    assert "mrms_grib2_codec" in sys.modules  # loaded by zarr's entry point lookup
    ds = xr.open_zarr(root, consolidated=False)
    out = ds["reflectivity"].values[0]
    # -999 is the fill value; xarray versions differ on whether it is masked to NaN.
    np.testing.assert_array_equal(np.where(np.isnan(out), -999, out), values)
    print("ok")
    """
)


@pytest.fixture(scope="module")
def target(tmp_path_factory):
    """Install the package (no dependencies, no build isolation) into a fresh directory.

    The source is copied first so the build leaves nothing in the checkout, and so macOS
    AppleDouble ``._*`` files (exFAT volumes) cannot end up in the wheel as a second
    ``.dist-info``.
    """
    source = tmp_path_factory.mktemp("mrms_grib2_src") / "mrms-grib2"
    shutil.copytree(
        PACKAGE, source, ignore=shutil.ignore_patterns("._*", "build", "*.egg-info", "__pycache__")
    )
    path = tmp_path_factory.mktemp("mrms_grib2_site")
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--quiet",
            "--no-deps",
            "--no-build-isolation",
            "--target",
            str(path),
            str(source),
        ],
        check=True,
    )
    return path


def _run(args, target, cwd):
    env = {**os.environ, "PYTHONPATH": str(target)}
    return subprocess.run(
        [sys.executable, *args], env=env, cwd=cwd, capture_output=True, text=True, check=False
    )


def test_entry_point_registered(target, tmp_path):
    """The ``zarr.codecs`` entry point finds ``mrms_grib2`` with no import."""
    result = _run(
        [
            "-c",
            "import sys, zarr.registry as r; "
            "assert 'mrms_grib2_codec' not in sys.modules; "
            "cls = r.get_codec_class('mrms_grib2'); print(cls.__module__)",
        ],
        target,
        tmp_path,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "mrms_grib2_codec"


def test_xarray_reads_tiny_store(target, tmp_path):
    """A store whose chunk is a gzipped GRIB2 file opens in xarray."""
    script = tmp_path / "read.py"
    script.write_text(READ_SCRIPT)
    result = _run([str(script), str(tmp_path), str(PACKAGE / "tests")], target, tmp_path)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"


def test_package_suite(target, tmp_path):
    """The package's own offline tests, against the installed copy."""
    result = _run(
        ["-m", "pytest", "-q", "-p", "no:cacheprovider", str(PACKAGE / "tests")], target, tmp_path
    )
    assert result.returncode == 0, result.stdout + result.stderr

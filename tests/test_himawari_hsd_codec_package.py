"""Installs ``packages/himawari-hsd`` and checks zarr finds its codec with no import.

The package is installed into a temporary ``--target`` directory, so the developer's
environment is untouched, and every check runs in a subprocess that has only that
directory added to ``sys.path``: what passes here is what a reader gets after
``pip install himawari-hsd-codec``.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

pytest.importorskip("xarray")

PACKAGE = Path(__file__).resolve().parents[1] / "packages" / "himawari-hsd"

# Writes a tiny zarr store whose single chunk is a bz2 HSD segment file, then reads it back
# with xarray. Nothing imports himawari_hsd_codec: zarr must load it from the entry point.
READ_SCRIPT = textwrap.dedent(
    """
    import bz2, sys
    from pathlib import Path

    import numpy as np
    import xarray as xr
    import zarr

    sys.path.insert(0, sys.argv[2])
    from hsd_fixtures import INFRARED, hsd

    root = Path(sys.argv[1]) / "tiny.zarr"
    counts = np.random.default_rng(0).integers(100, 4000, (6, 8)).astype("u2")
    group = zarr.open_group(root, mode="w")
    group.create_array(
        "brightness_temperature",
        shape=(1, 6, 8),
        chunks=(1, 6, 8),
        dtype="float32",
        fill_value=float("nan"),
        compressors=[{"name": "himawari_hsd", "configuration": {"output": "calibrated"}}],
        dimension_names=("t", "y", "x"),
    )
    chunk = root / "brightness_temperature" / "c" / "0" / "0"
    chunk.mkdir(parents=True)
    (chunk / "0").write_bytes(bz2.compress(hsd(counts, INFRARED)))
    assert "himawari_hsd_codec" in sys.modules  # loaded by zarr's entry point lookup
    ds = xr.open_zarr(root, consolidated=False)
    out = ds["brightness_temperature"].values[0]
    assert out.shape == (6, 8) and np.isfinite(out).all() and 150 < out.min() < out.max() < 350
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
    source = tmp_path_factory.mktemp("himawari_hsd_src") / "himawari-hsd"
    shutil.copytree(
        PACKAGE, source, ignore=shutil.ignore_patterns("._*", "build", "*.egg-info", "__pycache__")
    )
    path = tmp_path_factory.mktemp("himawari_hsd_site")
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
    """The ``zarr.codecs`` entry point finds ``himawari_hsd`` with no import."""
    result = _run(
        [
            "-c",
            "import sys, zarr.registry as r; "
            "assert 'himawari_hsd_codec' not in sys.modules; "
            "cls = r.get_codec_class('himawari_hsd'); print(cls.__module__)",
        ],
        target,
        tmp_path,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "himawari_hsd_codec"


def test_xarray_reads_tiny_store(target, tmp_path):
    """A store whose chunk is a bz2 HSD segment opens in xarray, calibrated."""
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

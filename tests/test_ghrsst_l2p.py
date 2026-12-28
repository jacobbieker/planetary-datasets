"""GHRSST L2P reference padding: synthetic chunk manifests, no network."""

from __future__ import annotations

import numpy as np
import pytest
from virtualizarr.manifests import ChunkManifest, ManifestArray
from virtualizarr.manifests.utils import create_v3_array_metadata

from planetary_datasets.providers.polar import ghrsst_l2p as g


def granule_array(rows: int, cols: int = 8, chunk_rows: int = 4):
    """A (1, rows, cols) array of one chunk row per ``chunk_rows`` lines."""
    n = -(-rows // chunk_rows)
    entries = {f"0.{j}.0": {"path": f"s3://b/f{j}", "offset": 0, "length": 10} for j in range(n)}
    meta = create_v3_array_metadata(
        shape=(1, rows, cols), data_type=np.dtype("int16"), chunk_shape=(1, chunk_rows, cols)
    )
    return ManifestArray(chunkmanifest=ChunkManifest(entries, shape=(1, n, 1)), metadata=meta)


def test_pad_array_extends_with_absent_chunks():
    """A short granule keeps its references and the padded rows have none."""
    padded = g._pad_array(granule_array(10), 16)
    assert padded.shape == (1, 16, 8)
    assert len(padded.manifest.dict()) == 3


def test_pad_array_rejects_longer_granule():
    """A granule longer than the store's padding is refused, not truncated."""
    with pytest.raises(ValueError, match="more than"):
        g._pad_array(granule_array(20), 16)


def test_amsr2_is_not_a_sensor():
    """AMSR2 is deferred by decision."""
    assert not any("amsr" in k for k in g.SENSORS)


def test_store_carries_licence_and_source():
    from planetary_datasets.providers.polar import ghrsst_l2p as g

    assert {"license", "source", "references"} <= set(g.LICENCE_ATTRS)

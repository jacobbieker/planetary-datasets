"""GES DISC HDF5 reader and the day-by-day write of the CORRA/DPR providers, offline."""

from __future__ import annotations

import h5py
import numpy as np
import pandas as pd
import pytest

from helpers import read_store
from planetary_datasets.providers import corra, gpm_hdf5


def write_granule(path, group, start, n=40, nrange=6, with_fill=True):
    """A miniature granule: ScanTime, Latitude/Longitude, one 2-D and one 3-D variable."""
    times = pd.date_range(start, periods=n, freq="s")
    with h5py.File(path, "w") as h:
        g = h.create_group(group)
        st = g.create_group("ScanTime")
        for key, vals in (
            ("Year", times.year),
            ("Month", times.month),
            ("DayOfMonth", times.day),
            ("Hour", times.hour),
            ("Minute", times.minute),
            ("Second", times.second),
            ("MilliSecond", np.zeros(n)),
        ):
            st.create_dataset(key, data=np.asarray(vals, dtype="int16"))
        g.create_dataset("Latitude", data=np.full((n, 49), 10.0, dtype="float32"))
        g.create_dataset("Longitude", data=np.full((n, 49), 20.0, dtype="float32"))
        rate = np.arange(n * 49, dtype="float32").reshape(n, 49)
        if with_fill:
            rate[0, 0] = -9999.9
        g.create_dataset("estimSurfPrecipTotRate", data=rate)
        g.create_dataset("precipTotRate", data=np.full((n, 49, nrange), 1 / 3, dtype="float32"))
        g.create_dataset("Input/surfaceType", data=np.full((n, 49), 2, dtype="int32"))
    return str(path)


def test_read_group_names_dims_and_masks_fill(tmp_path):
    path = write_granule(tmp_path / "a.h5", "KuGMI", "2026-01-01T00:00")
    ds = gpm_hdf5.read_group(
        path, "KuGMI", ["estimSurfPrecipTotRate", "precipTotRate", "Input/surfaceType", "absent"]
    )
    assert set(ds.data_vars) == {"estimSurfPrecipTotRate", "precipTotRate", "surfaceType"}
    assert ds.precipTotRate.dims == ("time", "cross_track", "n6")
    assert ds.lat.dims == ("time", "cross_track")
    assert np.isnan(ds.estimSurfPrecipTotRate.values[0, 0])
    assert ds.time.values[1] - ds.time.values[0] == np.timedelta64(1, "s")


def test_read_group_rejects_duplicate_leaf_names(tmp_path):
    path = write_granule(tmp_path / "a.h5", "FS", "2026-01-01T00:00")
    with pytest.raises(ValueError, match="duplicate"):
        gpm_hdf5.read_group(path, "FS", ["Input/surfaceType", "PRE/surfaceType"])


class OfflineDirect(corra.GPMCorraProvider):
    """Direct-reader provider whose 'download' is a pair of local granules per day."""

    hdf5_variables = ("estimSurfPrecipTotRate", "precipTotRate", "Input/surfaceType")
    time_chunk = 16

    def fetch_gesdisc(self, it, temp_dir):
        a = write_granule(temp_dir / f"{it:%Y%m%d}a.h5", "KuGMI", it + pd.Timedelta(1, "h"), n=40)
        b = write_granule(temp_dir / f"{it:%Y%m%d}b.h5", "KuGMI", it + pd.Timedelta(3, "h"), n=37)
        return [a, b]


def test_direct_reader_appends_days_across_chunk_boundaries(local_config):
    provider = OfflineDirect(config=local_config, backend="gesdisc")
    assert provider.run_partition(pd.Timestamp("2026-01-01")) is True
    assert provider.run_partition(pd.Timestamp("2026-01-02")) is True
    assert provider.run_partition(pd.Timestamp("2025-12-31")) is True

    stored = read_store(provider)
    assert stored.sizes["time"] == 3 * 77
    assert stored.precipTotRate.shape[1:] == (49, 6)
    # floats are stored exactly: no bit-rounding
    assert np.all(stored.precipTotRate.values == np.float32(1 / 3))
    assert stored.lat.dtype == np.float32 and np.all(stored.lat.values == np.float32(10.0))
    assert provider.run_partition(pd.Timestamp("2026-01-01")) is False


def test_dpr_provider_has_its_own_store(local_config):
    assert corra.DPRProvider(config=local_config).store_prefix == "bkr/obs/gpm/dpr_2a.icechunk"
    assert corra.PROVIDERS["gpm-dpr"] is corra.DPRProvider

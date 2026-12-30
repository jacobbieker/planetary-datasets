"""Offline tests for the MADIS ACARS EDR provider. No network: files are synthesised."""

from __future__ import annotations

import gzip

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from helpers import read_store

from planetary_datasets.config import MissingCredential
from planetary_datasets.providers.observations import madis_acars

SALT = b"test-salt"
RAW_TAILS = [b"FSL00009869", b"FSL00010664", b"FSL00009869", b"FSL00000001"]


def raw_file(day: str, hour: int, tails=RAW_TAILS) -> xr.Dataset:
    """A small MADIS-shaped dataset: four reports, the third without EDR."""
    base = pd.Timestamp(f"{day} {hour:02d}:00").value / 1e9
    n = len(tails)
    medEDR = np.array([0.05, 0.1, 99999.0, np.nan], dtype="float32")
    return xr.Dataset(
        {
            "timeObs": ("recNum", base + np.arange(n) * 60.0),
            "latitude": ("recNum", np.linspace(40, 41, n, dtype="float32")),
            "longitude": ("recNum", np.linspace(-100, -99, n, dtype="float32")),
            "altitude": ("recNum", np.full(n, 11000.0, "float32")),
            "temperature": ("recNum", np.full(n, 220.0, "float32")),
            "medEDR": ("recNum", medEDR),
            "maxEDR": ("recNum", np.array([0.1, 0.2, np.nan, 99999.0], "float32")),
            "medEDRDD": ("recNum", np.array([b"V", b"S", b"Z", b"Z"], dtype="S1")),
            "medEDRQCR": ("recNum", np.array([0, 1, 0, 0], "int32")),
            "en_tailNumber": ("recNum", np.array(tails, dtype="S12")),
            "tailNumber": ("recNum", np.array([t[3:] for t in tails], dtype="S9")),
            "origAirport": ("recNum", np.array([b"KORD\x00 "] * n, dtype="S6")),
        }
    )


def test_dataset_keeps_edr_rows_and_hashes_tails():
    """Rows without EDR are dropped, tails hashed, raw ids absent."""
    ds = madis_acars.acars_to_dataset(raw_file("2020-01-01", 3), SALT)
    assert ds.sizes["time"] == 2
    assert list(ds["med_edr"].values) == pytest.approx([0.05, 0.1])
    assert list(ds["max_edr"].values) == pytest.approx([0.1, 0.2])
    assert ds["origin_airport"].values[0] == "KORD"
    tails = ds["tail_hash"].values
    assert all(len(t) == 16 for t in tails) and tails[0] != tails[1]
    text = repr(ds) + "".join(map(str, ds.to_dataframe().to_numpy().ravel()))
    assert "FSL000" not in text and "00009869" not in text


def test_same_tail_hashes_alike_and_depends_on_salt():
    """One tail hashes to one value, which depends on the salt."""
    a = madis_acars.acars_to_dataset(raw_file("2020-01-01", 3, [b"FSL00009869"] * 4), SALT)
    b = madis_acars.acars_to_dataset(raw_file("2020-01-01", 3, [b"FSL00009869"] * 4), b"other")
    assert len(set(a["tail_hash"].values)) == 1
    assert a["tail_hash"].values[0] != b["tail_hash"].values[0]


def test_fill_values_become_nan():
    """The 99999 fill is not stored."""
    ds = madis_acars.acars_to_dataset(raw_file("2020-01-01", 3), SALT)
    assert not (ds["max_edr"].values > 1e4).any()


def test_run_partition_writes_and_skips(local_config, monkeypatch, tmp_path):
    """A day is written once and then counted as done."""
    monkeypatch.setenv("PIREP_ID_SALT", "unit-test-salt")
    from planetary_datasets import config as config_module

    config_module.reset_config_cache()
    provider = madis_acars.MadisAcarsEdrProvider()

    def fake_fetch(it, temp_dir=None, **kwargs):
        paths = []
        for hour in (3, 4):
            path = tmp_path / f"f{hour}.gz"
            raw_file("2020-01-01", hour).to_netcdf(tmp_path / f"f{hour}.nc")
            path.write_bytes(gzip.compress((tmp_path / f"f{hour}.nc").read_bytes()))
            paths.append(str(path))
        return paths

    monkeypatch.setattr(provider, "fetch", fake_fetch)
    day = pd.Timestamp("2020-01-01")
    assert provider.run_partition(day)
    ds = read_store(provider)
    assert ds.sizes["observation"] == 4
    assert provider.missing_timesteps([day, pd.Timestamp("2020-01-02")]) == [
        pd.Timestamp("2020-01-02")
    ]
    assert set(ds["tail_hash"].values.tolist()).isdisjoint({"FSL00009869", "00009869"})
    assert ds.attrs["license"].startswith("Archived data is available without restriction")


def test_process_needs_salt(local_config, monkeypatch, tmp_path):
    """Without PIREP_ID_SALT nothing is hashed, even with the recon AIRCRAFT_ID_SALT set."""
    from planetary_datasets import config as config_module

    monkeypatch.delenv("PIREP_ID_SALT", raising=False)
    monkeypatch.setenv("AIRCRAFT_ID_SALT", "other-family-salt")
    config_module.reset_config_cache()
    with pytest.raises(MissingCredential, match="PIREP_ID_SALT"):
        madis_acars.MadisAcarsEdrProvider().process([], pd.Timestamp("2020-01-01"))


def _rows(day: str, n: int) -> xr.Dataset:
    times = pd.Timestamp(day) + pd.to_timedelta(np.arange(n) * 60, unit="s")
    return xr.Dataset(
        {
            "med_edr": ("time", np.arange(n, dtype="float32")),
            "tail_hash": ("time", np.array([f"h{i}" for i in range(n)], dtype=object)),
        },
        coords={"time": ("time", times.values)},
    )


def test_append_part_way_through_a_chunk_with_several_dask_chunks(local_config):
    """A day bigger than one dask chunk appends after a partial stored chunk, unchanged."""
    from planetary_datasets.providers.observations._points import append_point_observations

    provider = madis_acars.MadisAcarsEdrProvider()
    repo = provider.get_icechunk_repo()
    first, second = _rows("2004-03-22", 7), _rows("2004-03-23", 13)
    assert append_point_observations(repo, first, chunk_rows=5)
    # 7 stored rows end part-way through the second 5-row chunk; 4-row dask chunks then
    # straddle stored chunk boundaries, which failed before align_chunks.
    assert provider.write_to_icechunk(repo, second.chunk({"time": 4}))
    stored = read_store(provider)
    expected = xr.concat([first, second], dim="time")
    np.testing.assert_array_equal(stored["time"].values, expected["time"].values)
    np.testing.assert_array_equal(stored["med_edr"].values, expected["med_edr"].values)
    assert stored["tail_hash"].values.tolist() == expected["tail_hash"].values.tolist()

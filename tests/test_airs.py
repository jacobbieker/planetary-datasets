"""AIRS L2 retrieval: synthetic granules read through a stubbed HDF4 reader, no network."""

from __future__ import annotations

import pathlib

import numpy as np
import pytest

from planetary_datasets.providers.polar import airs

START = 11108 * 86400 + 10  # TAI93 seconds of 2023-06-01T00:00:00 UTC (10 leap seconds so far)
TRACK, XTRACK = 3, 2


def fake_file(offset: float) -> dict[str, np.ndarray]:
    """Arrays shaped like an AIRS2RET granule, 3 x 2 footprints."""
    shape = (TRACK, XTRACK)
    time = START + offset + np.arange(TRACK * XTRACK, dtype="float64").reshape(shape)
    tair = np.full(shape + (4,), 250.0, "float32")
    tair[0, 0, 0] = airs.FILL
    files = {
        "Time": time,
        "Latitude": np.linspace(-80, 80, TRACK * XTRACK).reshape(shape),
        "Longitude": np.zeros(shape),
        "TAirStd": tair,
        "TAirStd_QC": np.zeros(shape + (4,), ">u2"),
        "StdPressureLev:L2_Standard_atmospheric&surface_product": np.array([1000, 500, 100, 10.0]),
        "PCldTop": np.full(shape + (3, 3, 2), 600.0, "float32"),
    }
    return files


@pytest.fixture
def stub_hdf4(monkeypatch):
    """``open_hdf4`` served from a dict keyed by file name."""
    granules = {"a.hdf": fake_file(0.0), "b.hdf": fake_file(360.0)}

    def opener(path):
        data = granules[pathlib.Path(path).name]
        return (lambda name: data[name]), (lambda: set(data)), (lambda: None)

    monkeypatch.setattr(airs, "open_hdf4", opener)


def test_granule_is_a_footprint_table(stub_hdf4):
    ds = airs.read_granule(pathlib.Path("a.hdf"))
    assert ds.sizes == {"time": TRACK * XTRACK, "tair_level": 4}
    assert ds["time"].values[0] == np.datetime64("2023-06-01T00:00:00", "ns")
    assert np.isnan(ds["tair"].values[0, 0])
    assert ds["tair"].values[0, 1] == 250.0
    assert ds["tair_qc"].dtype == np.dtype("uint16")
    assert ds["cloud_top_pressure"].values[0] == 600.0
    assert list(ds["tair_level"].values) == [1000, 500, 100, 10]


def test_day_is_sorted_and_concatenated(stub_hdf4):
    ds = airs.read_day([pathlib.Path("b.hdf"), pathlib.Path("a.hdf")])
    assert ds.sizes["time"] == 2 * TRACK * XTRACK
    assert (np.diff(ds["time"].values.astype("int64")) >= 0).all()


def test_data_link_picks_the_hdf_file():
    entry = {
        "links": [
            {"href": "https://data.gesdisc.earthdata.nasa.gov/s3credentials"},
            {"href": f"{airs.HOST}/Aqua_AIRS_Level2/AIRS2RET.7.0/2024/060/x.hdf"},
        ]
    }
    assert airs.data_link(entry).endswith("x.hdf")
    with pytest.raises(ValueError):
        airs.data_link({"title": "x", "links": []})


def test_provider_writes_a_day_locally(stub_hdf4, local_config):
    provider = airs.AirsL2Provider()
    ds = provider.process(["a.hdf", "b.hdf"], __import__("pandas").Timestamp("2023-06-01"))
    assert ds.attrs["doi"] == "10.5067/VP1M6OG1X7M1"
    assert "license" in ds.attrs
    assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)


def test_default_start_is_the_recent_only_backfill():
    assert airs.AirsL2Provider.start == "2024-01-01"

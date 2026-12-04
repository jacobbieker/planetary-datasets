"""Offline tests for the EARLINET store: the ARES API and downloads are replaced by fakes."""

from __future__ import annotations

import hashlib
import os
import pathlib
import re
import urllib.parse

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import earlinet
from planetary_datasets.providers.observations.earlinet import (
    EMPTY_SOURCE,
    EarlinetProvider,
    list_products,
    month_products,
    open_earlinet,
    product_key,
    read_product,
    settled,
)

STATIONS = {
    "POT": (40.6, 15.72, 760.0),
    "ABY": (51.858, -4.252, 15.0),
}


def product_file(
    path: pathlib.Path,
    station: str,
    start: str,
    stop: str,
    kind: str,
    wavelength: float,
    levels: int,
    seed: int,
) -> bytes:
    """A NetCDF file shaped like an ARES optical product."""
    rng = np.random.default_rng(seed)
    lat, lon, alt = STATIONS[station]
    t0, t1 = pd.Timestamp(start), pd.Timestamp(stop)
    shape = (1, 1, levels)
    data = {
        "backscatter": (("wavelength", "time", "altitude"), rng.random(shape) * 1e-6),
        "error_backscatter": (("wavelength", "time", "altitude"), rng.random(shape) * 1e-7),
        "cloud_mask": (("time", "altitude"), np.zeros((1, levels), dtype="float32")),
        "time_bounds": (("time", "nv"), np.array([[t0, t1]], dtype="datetime64[ns]")),
        "station_altitude": ((), np.float32(alt)),
        "zenith_angle": ((), np.float32(0.0)),
        "shots": (("time",), np.array([36000.0])),
        "quality_control_level": ((), np.int32(2)),
        "backscatter_calibration_range": (
            ("wavelength", "nv"),
            np.array([[8000.0, 9000.0]], dtype="float32"),
        ),
    }
    if kind == "e":
        data["extinction"] = (("wavelength", "time", "altitude"), rng.random(shape) * 1e-4)
        data["lidarratio"] = (("wavelength", "time", "altitude"), rng.random(shape) * 80)
    ds = xr.Dataset(
        data,
        coords={
            "time": ("time", np.array([t0], dtype="datetime64[ns]")),
            "wavelength": ("wavelength", np.array([wavelength], dtype="float32")),
            "altitude": ("altitude", alt + 60.0 * np.arange(levels)),
            "latitude": np.float32(lat),
            "longitude": np.float32(lon),
        },
        attrs={
            "station_ID": station.lower(),
            "location": f"{station} town",
            "system": "Test lidar",
            "PI": "A. Lidar",
            "measurement_ID": f"{t0:%Y%m%d}{station.lower()}",
            "measurement_start_datetime": f"{t0:%Y-%m-%dT%H:%M:%S}Z",
            "measurement_stop_datetime": f"{t1:%Y-%m-%dT%H:%M:%S}Z",
        },
    )
    ds.to_netcdf(path)
    return path.read_bytes()


class FakeARES:
    """An in-memory API: listings filtered by date, downloads by id."""

    def __init__(self, tmp: pathlib.Path):
        self.tmp = tmp
        self.products: list[dict] = []
        self.files: dict[int, bytes] = {}
        self.calls: list[str] = []

    def add(self, station, start, stop, kind, wavelength, levels=5, version=1, pid=None):
        pid = pid or len(self.products) + 1
        t0, t1 = pd.Timestamp(start), pd.Timestamp(stop)
        name = (
            f"EARLINET_AerRemSen_{station.lower()}_Lev02_{kind}{int(round(wavelength)):04d}_"
            f"{t0:%Y%m%d%H%M}_{t1:%Y%m%d%H%M}_v{version:02d}_qc04.nc"
        )
        raw = product_file(self.tmp / f"src{pid}.nc", station, start, stop, kind, wavelength,
                           levels, seed=pid)  # fmt: skip
        self.files[pid] = raw
        lat, lon, alt = STATIONS[station]
        self.products.append(
            {
                "ID": pid,
                "Filename": name,
                "Start Time": f"{t0:%Y-%m-%dT%H:%M:%S}.000+0000",
                "Stop Time": f"{t1:%Y-%m-%dT%H:%M:%S}.000+0000",
                "Station": {"ID": station, "Latitude": lat, "Longitude": lon, "Altitude": alt},
                "File Type": {"Code": kind},
                "Product Type": f"{kind}{int(round(wavelength)):04d}",
                "Creation Date": "2025-01-01T00:00:00.000+0000",
                "Level": {"Level": 2.0},
                "Version": version,
                "Checksum": hashlib.md5(raw).hexdigest(),  # noqa: S324
                "PID": {"pid": f"https://hdl.handle.net/x/{pid}"},
                "Quality Control Status": {"Version Name": "EARLINET Quality Control V4.0"},
            }
        )
        return pid

    def get_json(self, url: str):
        self.calls.append(url)
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        lo = pd.Timestamp(query["fromDate"][0])
        hi = pd.Timestamp(query["toDate"][0]) + pd.Timedelta(1, "D")
        return [p for p in self.products if lo <= pd.Timestamp(p["Start Time"][:19]) < hi]

    def download_one(self, url, dest, **kwargs):
        pid = int(re.search(r"/id/(\d+)/downloads", url).group(1))
        dest = pathlib.Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(self.files[pid])
        return dest


@pytest.fixture
def ares(tmp_path, monkeypatch):
    fake = FakeARES(tmp_path)
    fake.add("POT", "2024-03-03T19:40:00", "2024-03-03T20:40:00", "b", 354.71, levels=4)
    fake.add("POT", "2024-03-03T19:40:00", "2024-03-03T20:40:00", "e", 354.71, levels=4)
    fake.add("ABY", "2024-03-10T21:00:00", "2024-03-10T22:00:00", "b", 532.0, levels=6)
    fake.add("ABY", "2024-04-02T21:00:00", "2024-04-02T22:00:00", "b", 1064.0, levels=3)
    monkeypatch.setattr(earlinet, "_get_json", fake.get_json)
    monkeypatch.setattr(earlinet, "download_one", fake.download_one)
    return fake


def test_product_key_drops_the_version():
    name = "EARLINET_AerRemSen_pot_Lev02_b0355_202406031940_202406032040_v03_qc04.nc"
    assert product_key(name) == "EARLINET_AerRemSen_pot_Lev02_b0355_202406031940_202406032040"


def test_a_month_settles_half_a_year_after_it_ends():
    assert settled(pd.Timestamp("2024-01-01"), now=pd.Timestamp("2024-08-02"))
    assert not settled(pd.Timestamp("2024-01-01"), now=pd.Timestamp("2024-07-01"))


def test_a_listing_at_the_cap_is_split(ares, monkeypatch):
    monkeypatch.setattr(earlinet, "RESULT_CAP", 3)
    found = list_products(pd.Timestamp("2024-03-01"), pd.Timestamp("2024-03-31"))
    assert sorted(p["ID"] for p in found) == [1, 2, 3]
    assert len(ares.calls) > 1


def test_a_day_at_the_cap_raises(ares, monkeypatch):
    monkeypatch.setattr(earlinet, "RESULT_CAP", 2)
    with pytest.raises(RuntimeError, match="cap"):
        list_products(pd.Timestamp("2024-03-03"), pd.Timestamp("2024-03-03"))


def test_only_the_latest_version_of_a_product_is_listed(ares):
    ares.add("POT", "2024-03-03T19:40:00", "2024-03-03T20:40:00", "b", 354.71, levels=4,
             version=3)  # fmt: skip
    products = month_products(pd.Timestamp("2024-03-01"))
    versions = {product_key(p["Filename"]): p["Version"] for p in products}
    assert len(products) == 3
    assert sorted(versions.values()) == [1, 1, 3]


def test_a_product_is_read_into_a_profile_and_its_levels(ares, tmp_path):
    path = tmp_path / "e.nc"
    path.write_bytes(ares.files[2])
    [(profile, levels)] = read_product(path, ares.products[1])
    assert profile["time"] == pd.Timestamp("2024-03-03T19:40:00")
    assert profile["time_end"] == pd.Timestamp("2024-03-03T20:40:00")
    assert profile["nominal_wavelength"] == 355
    assert profile["station_id"] == "POT"
    assert profile["backscatter_calibration_range_bottom"] == 8000.0
    assert set(levels) >= {"altitude", "backscatter", "extinction", "lidarratio", "cloud_mask"}
    assert levels["altitude"].shape == (4,)


def test_months_are_written_with_profiles_levels_and_days(local_config, ares):
    provider = EarlinetProvider()
    assert provider.run_partition(pd.Timestamp("2024-03-01"))
    assert provider.run_partition(pd.Timestamp("2024-04-01"))
    repo = provider.get_icechunk_repo()
    assert {"2024-03", "2024-04"} <= multidim.ledger(repo)
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes["profile"] == 4
    assert store.sizes["level"] == 4 + 4 + 6 + 3
    assert store.sizes["day"] == 3
    starts = store["profile_level_start"].values
    counts = store["profile_level_count"].values
    assert list(starts) == [0, 4, 8, 14] and list(counts) == [4, 4, 6, 3]
    # Levels are the file's, bit for bit, and a product without extinction reads NaN.
    source = xr.open_dataset(ares.tmp / "src3.nc")
    aby = slice(8, 14)
    np.testing.assert_array_equal(
        store["backscatter"].values[aby], source["backscatter"].values[0, 0]
    )
    assert np.isnan(store["extinction"].values[aby]).all()
    assert store.attrs["license"].startswith("CC BY 4.0")
    assert not provider.missing_timesteps(pd.DatetimeIndex(["2024-03-01"]))


def test_open_earlinet_selects_by_time_box_and_wavelength(local_config, ares):
    provider = EarlinetProvider()
    provider.run_partition(pd.Timestamp("2024-03-01"))
    provider.run_partition(pd.Timestamp("2024-04-01"))
    repo = provider.get_icechunk_repo()
    out = open_earlinet("2024-03-01", "2024-05-01", repo=repo)
    assert out.sizes["profile"] == 4
    uk = open_earlinet("2024-03-01", "2024-05-01", bbox=(-10, 50, 0, 60), repo=repo)
    assert set(uk["station_id"].values) == {"ABY"}
    assert uk.sizes["level"] == 6 + 3
    assert list(uk["profile_level_start"].values) == [0, 6]
    uv = open_earlinet("2024-03-01", "2024-03-04", wavelength=355, repo=repo)
    assert uv.sizes["profile"] == 2 and uv.sizes["level"] == 8
    assert sorted(uv["file_type"].values) == ["b", "e"]


def test_a_refresh_appends_only_new_products(local_config, ares):
    EarlinetProvider().run_partition(pd.Timestamp("2024-03-01"))
    ares.add("ABY", "2024-03-20T21:00:00", "2024-03-20T22:00:00", "e", 355.0, levels=2)
    plain = EarlinetProvider()
    assert not plain.run_partition(pd.Timestamp("2024-03-01"))
    refresh = EarlinetProvider(refresh=True)
    assert refresh.run_partition(pd.Timestamp("2024-03-01"))
    repo = refresh.get_icechunk_repo()
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes["profile"] == 4
    assert len(set(store["product_key"].values)) == 4
    # Nothing new: the refresh is a no-op.
    assert refresh.fetch(pd.Timestamp("2024-03-01"), temp_dir=ares.tmp / "again") == [EMPTY_SOURCE]


def test_a_file_failing_its_checksum_is_skipped(local_config, ares, tmp_path):
    ares.products[0]["Checksum"] = "0" * 32
    inputs = EarlinetProvider().fetch(pd.Timestamp("2024-03-01"), temp_dir=tmp_path / "dl")
    names = [pathlib.Path(p).name for p in inputs[1:]]
    assert ares.products[0]["Filename"] not in names
    assert len(names) == 2


def test_an_unsettled_month_is_not_fetched(local_config, ares):
    recent = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize().replace(day=1)
    assert EarlinetProvider().fetch(recent) == []


def test_an_empty_month_is_recorded_once_the_store_exists(local_config, ares):
    provider = EarlinetProvider()
    assert not provider.run_partition(pd.Timestamp("2024-02-01"))
    assert "2024-02" not in multidim.ledger(provider.get_icechunk_repo())
    provider.run_partition(pd.Timestamp("2024-03-01"))
    assert not provider.run_partition(pd.Timestamp("2024-05-01"))
    assert "2024-05" in multidim.ledger(provider.get_icechunk_repo())


@pytest.mark.integration
@pytest.mark.skipif(
    not os.environ.get("PLANETARY_DATASETS_INTEGRATION"),
    reason="network test; set PLANETARY_DATASETS_INTEGRATION=1 to run",
)
def test_a_real_day_lists_and_downloads(tmp_path):
    products = list_products(pd.Timestamp("2024-06-03"), pd.Timestamp("2024-06-03"))
    assert products and all("_Lev02_" in p["Filename"] for p in products)
    provider = EarlinetProvider()
    path = provider._download(products[0], tmp_path)
    assert path is not None
    assert read_product(path, products[0])

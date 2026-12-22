"""Offline tests for the KNMI CHM15k store: the open-data API is replaced by a fake."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import knmi_chm15k as chm

URL = chm.URL


def write_v1(folder: pathlib.Path, wmo: str, day: str, n: int = 4, level: float = 1.0):
    """A version 1.0 daily file: (time, altitude), a profile every 5 minutes."""
    times = pd.Timestamp(day) + pd.to_timedelta(np.arange(n) * 300 + 3, "s")
    alt = 10.99 + 30.0 * np.arange(chm.N_GATES)
    shape = (n, chm.N_GATES)
    bsc = level * np.linspace(0.1, 5, n * chm.N_GATES).reshape(shape)
    bsc[:, -1] = np.nan
    ds = xr.Dataset(
        {
            "start_time": ("time", times - pd.Timedelta(5, "min")),
            "attenuated_backscatter_0": (
                ("time", "altitude"),
                bsc.astype("float64"),
                {"units": "1E-6*1/(m*sr)"},
            ),
            "uncertainties_att_backscatter_0": (("time", "altitude"), bsc.astype("float64") / 10),
            "quality_flag": (("time", "altitude"), np.zeros(shape, "int64")),
            "vertical_visibility": ("time", np.full(n, np.nan)),
            "cloud_base_height": (("time", "layer"), np.tile([996.0, np.nan, np.nan], (n, 1))),
            "cbh_uncertainties": (("time", "layer"), np.full((n, 3), np.nan)),
            "cloud_amount": ("time", np.arange(n, dtype="float64")),
            "calibration_constant_0": ("time", np.full(n, 3.5e8)),
            "l0_wavelength": ((), 1064.0),
            "station_latitude": ((), 52.1),
            "station_longitude": ((), 4.4),
            "station_altitude": ((), 1.0),
        },
        coords={"time": times, "altitude": alt},
        attrs={
            "wigos_station_id": f"0-20000-0-{wmo}",
            "wmo_id": wmo,
            "site_location": "DE_KOOY,NETHERLANDS",
            "instrument_id": "A",
            "instrument_serial_number": "TUB1",
        },
    )
    path = folder / chm.v1_name(wmo, pd.Timestamp(day))
    ds.to_netcdf(path)
    return path


def write_v2(folder: pathlib.Path, wmo: str, when: str):
    """A version 2.0 five-minute file: (altitude, time) with one time."""
    t = pd.Timestamp(when)
    alt = 8.99 + 30.0 * np.arange(chm.N_GATES)
    bsc = np.linspace(0.1, 5, chm.N_GATES)[:, None]
    ds = xr.Dataset(
        {
            "start_time": ("time", [t - pd.Timedelta(5, "min")]),
            "attenuated_backscatter_0": (("altitude", "time"), bsc.astype("float64")),
            "uncertainties_att_backscatter_0": (("altitude", "time"), bsc.astype("float64") / 9),
            "quality_flag": (("altitude", "time"), np.ones((chm.N_GATES, 1), "int64")),
            "vertical_visibility": ("time", [120.0]),
            "cloud_base_height": (("time", "layer"), [[300.0, np.nan, np.nan]]),
            "cbh_uncertainties": (("time", "layer"), [[3.0, np.nan, np.nan]]),
            "cloud_amount": ("time", [8.0]),
            "calibration_constant_0": ("time", [3.6e8]),
            "l0_wavelength": ((), 1064.0),
            "station_latitude": ((), 52.1),
            "station_longitude": ((), 4.4),
            "station_altitude": ((), -1.0),
        },
        coords={"time": [t], "altitude": alt},
        attrs={
            "wigos_station_id": chm.wigos_for(wmo),
            "wmo_id": wmo,
            "site_location": "DE_KOOY,NETHERLANDS",
            "instrument_id": "A",
            "instrument_serial_number": "TUB1",
        },
    )
    path = folder / f"L2_{chm.wigos_for(wmo)}_A{t:%Y%m%d%H%M}.nc"
    ds.to_netcdf(path)
    return path


class FakeClient:
    """The API: lists and 'downloads' files of a local folder, counting URL requests."""

    remaining = 100
    limit = 1000

    def __init__(self, folder):
        """Serve the files in ``folder``."""
        self.folder = folder
        self.url_requests = 0

    def get(self, url, params=None):
        """A listing, or a 'temporary URL' that is a local path."""
        if url.endswith("/url"):
            name = url.split("/")[-2]
            if not (self.folder / name).exists():
                raise chm.KNMIError(f"knmi: not found: {url}")
            self.url_requests += 1
            return {"temporaryDownloadUrl": str(self.folder / name)}
        names = sorted(p.name for p in self.folder.glob("L2_*.nc"))
        return {"files": [{"filename": n} for n in names if params["begin"] <= n <= params["end"]]}


@pytest.fixture
def source(tmp_path):
    """A folder standing in for the KNMI dataset."""
    folder = tmp_path / "source"
    folder.mkdir()
    return folder


def test_names_and_settling():
    """Names carry site and date; a day settles three hours after it ends."""
    with pytest.raises(ValueError):
        chm.KNMIChm15kProvider(version="v3")
    assert chm.v1_name("06235", pd.Timestamp("2020-06-22")).endswith("_v1.0_06235_A20200622.nc")
    assert not chm.settled(pd.Timestamp("2026-01-01"), pd.Timestamp("2026-01-02T02:59"))
    assert chm.settled(pd.Timestamp("2026-01-01"), pd.Timestamp("2026-01-02T03:00"))


def test_read_file_orientations(source):
    """Both file layouts give (time, gate) float64 profiles and the instrument."""
    site, rows = chm.read_file(write_v1(source, "06235", "2021-03-04", n=3))
    assert rows["attenuated_backscatter"].shape == (3, chm.N_GATES)
    assert rows["attenuated_backscatter"].dtype == np.float64
    assert rows["quality_flag"].dtype == np.int16
    assert rows["cloud_base_height"].shape == (3, 3)
    assert site["wmo_id"] == "06235" and site["wavelength"] == 1064.0
    site2, rows2 = chm.read_file(write_v2(source, "06235", "2025-08-01T00:05"))
    assert rows2["attenuated_backscatter"].shape == (1, chm.N_GATES)
    assert rows2["vertical_visibility"].tolist() == [120.0]
    assert site2["altitude"][0] == pytest.approx(8.99)


def test_v1_round_trip(local_config, source):
    """Two v1 days at two sites: rows, instruments, days, dtypes and the reader."""
    client = FakeClient(source)
    provider = chm.KNMIChm15kProvider(client=client, sites=("06235", "06348"))
    for day in ("2021-03-04", "2021-03-05"):
        write_v1(source, "06235", day, n=4)
    write_v1(source, "06348", "2021-03-04", n=2, level=2.0)
    # A neighbouring day's profile inside the file is not read into this one.
    assert provider.run_partition(pd.Timestamp("2021-03-04"))
    assert client.url_requests == 2  # 06348 has no file on the 5th: a 404 costs nothing here
    assert not provider.run_partition(pd.Timestamp("2021-03-04"))
    assert provider.run_partition(pd.Timestamp("2021-03-05"))

    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2021-03-04", "2021-03-05"}
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes["station"] == 2  # two sites; the repeated 06235 instrument is one row
    assert store["day_count"].values.tolist() == [6, 4]
    assert store["day_start"].values.tolist() == [0, 6]
    assert store["attenuated_backscatter"].dtype == np.float64
    assert store["attenuated_backscatter"].dims == ("observation", "gate")
    assert store["altitude"].dims == ("station", "gate")
    assert store.attrs["license"].startswith("CC BY 4.0")

    ds = chm.open_knmi_chm15k("2021-03-04", "2021-03-06", repo=repo)
    assert ds.sizes["observation"] == 10
    assert ds["time"].values.tolist() == sorted(ds["time"].values.tolist())
    cabauw = ds.isel(observation=np.flatnonzero(ds["wmo_id"].values == "06348"))
    assert cabauw.sizes["observation"] == 2
    assert np.isnan(cabauw["attenuated_backscatter"].values[:, -1]).all()
    assert ds["attenuated_backscatter"].attrs["units"] == "1E-6*1/(m*sr)"
    assert set(ds["wavelength"].values) == {1064.0}


def test_v2_files_and_moved_instrument(local_config, source):
    """A v2 day lists each site's 5-minute files; a changed altitude grid is a new row."""
    client = FakeClient(source)
    provider = chm.KNMIChm15kProvider(client=client, sites=("06235",), version="v2.0")
    for minute in (0, 5, 10):
        write_v2(source, "06235", f"2025-08-01T00:{minute:02d}")
    write_v2(source, "06235", "2025-08-02T00:00")  # next day: not read
    assert provider.run_partition(pd.Timestamp("2025-08-01"))
    assert client.url_requests == 3
    # A v1 day has a 10.99 m first gate against v2's 8.99: another station row.
    write_v1(source, "06235", "2025-07-31", n=2)
    v1 = chm.KNMIChm15kProvider(client=client, sites=("06235",))
    assert v1.run_partition(pd.Timestamp("2025-07-31"))
    store = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert store.sizes["station"] == 2
    assert store["day_count"].values.tolist() == [3, 2]
    assert store["quality_flag"].dtype == np.int16


def test_unsettled_and_empty_days(local_config, source):
    """A day not yet settled, or one KNMI has no files for, fetches nothing."""
    provider = chm.KNMIChm15kProvider(client=FakeClient(source), sites=("06235",))
    today = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    assert provider.fetch(today) == []
    assert provider.fetch(pd.Timestamp("2026-01-01")) == []
    assert not provider.run_partition(pd.Timestamp("2026-01-01"))

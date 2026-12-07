"""Lightning Imaging Sensor orbit files copied from GHRC into one store."""

from __future__ import annotations

import datetime as dt
import io

import h5netcdf
import h5py
import numpy as np
import pytest
import xarray as xr

from planetary_datasets.providers.polar import lis

TAI93 = "seconds since 1993-01-01 00:00:00.000"


def _var(f, name, dims, values, dtype=None, **attrs):
    var = f.create_variable(name, dims, dtype=dtype, data=values)
    for key, value in attrs.items():
        var.attrs[key] = value


def orbit_body(start: float, flashes: int, events: int, cells: int = 3) -> bytes:
    """An orbit file: flash and event lists, the viewtime grid and orbit scalars."""
    buf = io.BytesIO()
    with h5netcdf.File(buf, "w") as f:
        f.attrs["Conventions"] = "CF-1.6"
        f.dimensions = {
            "flash_dim": flashes,
            "event_dim": events,
            "viewtime_dim": cells,
            "latlon_dim": 2,
            "one_second_dim": 4,
        }
        _var(f, "orbit_summary_TAI93_start", (), np.float64(start), units=TAI93)
        _var(
            f,
            "orbit_summary_UTC_start",
            (),
            np.array("2017-03-01T01:16:17.200000Z", dtype=h5py.string_dtype()),
            dtype=h5py.string_dtype(),
        )
        _var(f, "orbit_summary_id_number", (), np.int32(start // 5000), units="1")
        _var(
            f, "lightning_flash_TAI93_time", ("flash_dim",), start + np.arange(flashes), units=TAI93
        )
        _var(f, "lightning_flash_lat", ("flash_dim",), np.linspace(-10, 10, flashes, dtype="f4"))
        _var(
            f, "lightning_flash_location", ("flash_dim", "latlon_dim"), np.zeros((flashes, 2), "f4")
        )
        _var(f, "lightning_flash_address", ("flash_dim",), np.arange(flashes, dtype="i4"))
        _var(f, "lightning_event_parent_address", ("event_dim",), np.zeros(events, "i4"))
        _var(f, "lightning_event_x_pixel", ("event_dim",), np.arange(events, dtype="i1"))
        _var(f, "viewtime_effective_obs", ("viewtime_dim",), np.full(cells, 80.5, "f4"))
        _var(f, "one_second_noise_index", ("one_second_dim",), np.zeros(4, "i1"))
    return buf.getvalue()


ISS = lis.MISSIONS["iss_lis"]
ISS_KEY = ISS.prefix + "/ISS_LIS_SC_V3.0_{}_{}_FIN.nc"


class FakeFs:
    """The GHRC bucket: ``ls`` of a prefix and ``cat_file`` of a key."""

    def __init__(self, files: dict[str, bytes]):
        self.files = files
        self.read: list[str] = []

    def ls(self, prefix, detail=False, refresh=False):
        return [k for k in self.files if k.startswith(prefix + "/")]

    def cat_file(self, key):
        self.read.append(key)
        return self.files[key]


def _open(config) -> xr.Dataset:
    store = lis.open_repo(config).readonly_session("main").store
    return xr.open_zarr(store, group="iss_lis", consolidated=False, decode_times=False)


def test_both_archives_name_their_days():
    assert ISS.day_of("ISS_LIS_SC_V3.0_20170301_011617_FIN.nc") == dt.date(2017, 3, 1)
    trmm = lis.MISSIONS["trmm_lis"]
    assert trmm.day_of("TRMM_LIS_SC.05.0_1999.365.12049.nc") == dt.date(1999, 12, 31)
    assert trmm.day_of("TRMM_LIS_SC.05.0_2000.032.12050.nc") == dt.date(2000, 2, 1)
    assert trmm.day_of("TRMM_LIS_SC.05.0_1999.365.12049") is None


def test_an_orbit_reads_as_lists_and_file_scalars():
    parsed = lis.read_body(orbit_body(762484587.0, 4, 6), "x/orbit.nc")
    assert parsed["lightning_flash_lat"][0] == ("flash",)
    assert parsed["lightning_event_x_pixel"][0] == ("event",)
    assert parsed["viewtime_effective_obs"][0] == ("viewtime",)
    assert parsed["orbit_summary_UTC_start"][0] == ("file",)
    assert parsed["orbit_summary_UTC_start"][1][0] == "2017-03-01T01:16:17.200000Z"
    assert "TAI" in parsed["lightning_flash_TAI93_time"][2]["comment"]
    assert parsed["file_name"][1][0] == "orbit.nc"
    assert "lightning_flash_location" not in parsed
    assert "one_second_noise_index" not in parsed


def test_days_are_written_once_and_gaps_ledgered(local_config):
    fs = FakeFs(
        {
            ISS_KEY.format("20170301", "011617"): orbit_body(762484587.0, 2, 3),
            ISS_KEY.format("20170301", "025000"): orbit_body(762490000.0, 3, 5),
            ISS_KEY.format("20170303", "000500"): orbit_body(762653100.0, 1, 1),
            ISS.prefix + "/ISS_LIS_SC_V3.0_20170301_011617_FIN.hdf": b"not netCDF",
        }
    )
    end = dt.date(2017, 3, 3)
    assert lis.run_mission("iss_lis", local_config, end=end, fs=fs) == 3
    assert not any(k.endswith(".hdf") for k in fs.read)
    ds = _open(local_config)
    assert ds.sizes == {"file": 3, "flash": 6, "event": 9, "viewtime": 9}
    assert ds.flash_file_index.values.tolist() == [0, 0, 1, 1, 1, 2]
    assert ds.lightning_flash_TAI93_time.attrs["units"] == TAI93
    assert ds.lightning_flash_TAI93_time.values[2] == pytest.approx(762490000.0)
    ledger = lis.points.written_partitions(lis.open_repo(local_config), "iss_lis")
    assert ledger == {"2017-03-01", "2017-03-02", "2017-03-03"}
    fs.read.clear()
    assert lis.run_mission("iss_lis", local_config, end=end, fs=fs) == 0
    assert fs.read == []


def test_the_lane_rejects_an_unknown_mission():
    with pytest.raises(SystemExit):
        lis.main(["--missions", "otd"])


class ExpiringS3:
    """Earthdata credentials that change between calls, as GHRC's hourly ones do."""

    def __init__(self, files):
        self.calls = 0
        self.files = files

    def filesystem(self):
        self.calls += 1
        return FakeFs(self.files)


def test_each_day_reads_on_current_credentials(local_config, monkeypatch):
    files = {
        ISS_KEY.format("20170301", "011617"): orbit_body(762484587.0, 2, 3),
        ISS_KEY.format("20170302", "011617"): orbit_body(762570987.0, 1, 1),
    }
    s3 = ExpiringS3(files)
    monkeypatch.setattr(lis, "EarthdataS3", lambda daac, config: s3)
    assert lis.run_mission("iss_lis", local_config, end=dt.date(2017, 3, 2)) == 2
    assert s3.calls == 3  # the listing, then one per day written


def test_a_refused_read_ends_the_pass(local_config):
    class Refusing(FakeFs):
        def cat_file(self, key):
            raise PermissionError("The provided token has expired.")

    fs = Refusing({ISS_KEY.format(d, "011617"): b"" for d in ("20170301", "20170302")})
    with pytest.raises(PermissionError):
        lis.run_mission("iss_lis", local_config, end=dt.date(2017, 3, 2), fs=fs)
    assert fs.read == []

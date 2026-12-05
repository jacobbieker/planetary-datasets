"""Offline tests for the World Ocean Database store, on synthetic ragged files."""

from __future__ import annotations

import pathlib

import netCDF4
import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations.wod import (
    WODProvider,
    cast_times,
    file_key,
    open_wod,
    parse_md5sums,
    read_wod,
)

FILL = np.float32(-1e10)


def _chars(nc, name, dim, texts):
    width = nc.dimensions[dim].size
    var = nc.createVariable(name, "S1", ("casts", dim))
    var[:] = netCDF4.stringtochar(np.array(texts, dtype=f"S{width}"))


def wod_file(
    path: pathlib.Path, casts, oxygen_from: int = 1, pis=None, pi_padding=()
) -> pathlib.Path:
    """A WOD ragged file; ``casts`` are ``(id, date, hour, lat, lon, z, temp)``.

    Casts from index ``oxygen_from`` on have Oxygen. ``pis`` are per-cast lists of
    ``(name, variable)``; ``pi_padding`` are ``(name, variable)`` entries after them that
    no cast counts, as some files have.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    n = len(casts)
    z_rows = [len(c[5]) for c in casts]
    with_oxygen = [i >= oxygen_from for i in range(n)]
    with netCDF4.Dataset(path, "w") as nc:
        nc.createDimension("casts", n)
        nc.createDimension("z_obs", sum(z_rows))
        nc.createDimension("Temperature_obs", sum(z_rows))
        nc.createDimension("Oxygen_obs", sum(r for r, o in zip(z_rows, with_oxygen) if o))
        nc.createDimension("strnlen", 170)
        nc.createDimension("strnlensmall", 40)
        _chars(nc, "country", "strnlensmall", [f"C{c[0]}" for c in casts])
        nc.createVariable("wod_unique_cast", "i4", ("casts",))[:] = [c[0] for c in casts]
        nc.createVariable("lat", "f4", ("casts",))[:] = [c[3] for c in casts]
        nc.createVariable("lon", "f4", ("casts",))[:] = [c[4] for c in casts]
        t = nc.createVariable("time", "f8", ("casts",), fill_value=-1e10)
        t.units = "days since 1770-01-01 00:00:00 UTC"
        t[:] = np.zeros(n)  # WOD's own time is sometimes garbage; it is not used.
        nc.createVariable("date", "i4", ("casts",))[:] = [c[1] for c in casts]
        nc.createVariable("GMT_time", "f4", ("casts",))[:] = [c[2] for c in casts]
        depth = nc.createVariable("Bottom_Depth", "f4", ("casts",), fill_value=FILL)
        depth[:] = np.ma.masked_array(np.full(n, 4000.0), mask=[i == 0 for i in range(n)])
        z = nc.createVariable("z", "f4", ("z_obs",))
        z[:] = np.concatenate([c[5] for c in casts])
        nc.createVariable("z_WODflag", "i1", ("z_obs",))[:] = np.zeros(sum(z_rows))
        nc.createVariable("z_sigfigs", "i1", ("z_obs",))[:] = np.full(sum(z_rows), 4)
        zr = nc.createVariable("z_row_size", "i4", ("casts",), fill_value=np.int32(0))
        zr[:] = z_rows
        temp = nc.createVariable("Temperature", "f4", ("Temperature_obs",), fill_value=FILL)
        temp.units = "degree_C"
        temp[:] = np.concatenate([c[6] for c in casts])
        nc.createVariable("Temperature_WODflag", "i1", ("Temperature_obs",))[:] = 0
        tr = nc.createVariable("Temperature_row_size", "i4", ("casts",), fill_value=np.int32(0))
        tr[:] = z_rows
        nc.createVariable("Temperature_WODprofileflag", "i1", ("casts",))[:] = np.zeros(n)
        _chars(nc, "Temperature_Instrument", "strnlen", ["CTD"] * n)
        oxy = [np.asarray(c[6]) / 2 for c, o in zip(casts, with_oxygen) if o]
        ox = nc.createVariable("Oxygen", "f4", ("Oxygen_obs",), fill_value=FILL)
        ox[:] = np.concatenate(oxy) if oxy else []
        nc.createVariable("Oxygen_WODflag", "i1", ("Oxygen_obs",))[:] = 1
        orow = nc.createVariable("Oxygen_row_size", "i4", ("casts",), fill_value=np.int32(0))
        orow[:] = [r if o else 0 for r, o in zip(z_rows, with_oxygen)]
        nc.createVariable("crs", "i4")
        if pis is not None:
            flat = [p for cast in pis for p in cast] + list(pi_padding)
            nc.createDimension("numberofpis", len(flat))
            names = nc.createVariable("Primary_Investigator", "S1", ("numberofpis", "strnlen"))
            names[:] = netCDF4.stringtochar(np.array([p[0] for p in flat], dtype="S170"))
            var = nc.createVariable(
                "Primary_Investigator_VAR", "S1", ("numberofpis", "strnlensmall")
            )
            var[:] = netCDF4.stringtochar(np.array([p[1] for p in flat], dtype="S40"))
            nc.createVariable("Primary_Investigator_row_size", "i4", ("casts",))[:] = [
                len(c) for c in pis
            ]
    return path


Y2000 = [
    (11, 20000105, 12.5, 10.0, 20.0, [0.0, 10.0, 20.0], [20.0, 18.0, 15.0]),
    (12, 20000101, 30.0, -40.0, -60.0, [5.0, 50.0], [10.0, 8.0]),
    (13, 20000100, 3.0, 0.0, 0.0, [1.0], [25.0]),
]
Y2001 = [(21, 20010301, 0.0, 1.0, 1.0, [2.0, 4.0], [5.0, 6.0])]


class FakeWOD(WODProvider):
    """Serves local files and checksums instead of the bucket."""

    def __init__(self, files: dict[int, pathlib.Path], md5s: dict[int, str]):  # noqa: D107
        super().__init__("ctd")
        self.files = files
        self.md5s = md5s

    def md5sums(self):  # noqa: D102
        return {file_key("ctd", y): m for y, m in self.md5s.items()}

    def fetch(self, it, temp_dir=None, **kwargs):  # noqa: D102
        path = self.files.get(pd.Timestamp(it).year)
        return [] if path is None else [str(path)]


def test_parse_md5sums():
    text = "abc  1800/wod_osd_1800.nc\ndef  wod_surf_all.nc\n"
    assert parse_md5sums(text) == {"1800/wod_osd_1800.nc": "abc", "wod_surf_all.nc": "def"}
    assert file_key("pfl", 2024) == "2024/wod_pfl_2024.nc"


def test_cast_times():
    times, quality = cast_times(
        np.array([20000105, 20000105, 20000100, 19501300]), np.array([12.5, 99.0, 3.0, 1.0])
    )
    assert times[0] == np.datetime64("2000-01-05T12:30")
    assert times[1] == np.datetime64("2000-01-05")
    assert times[2] == np.datetime64("2000-01-01T03:00")
    assert list(quality[:3]) == [0, 1, 2]
    assert np.isnat(times[3]) or quality[3] == 2


def test_read_wod_aligns_and_sorts(tmp_path):
    pis = [[("SMITH", "Temperature"), ("JONES", "")], [], [("LEE", "Oxygen")]]
    ds = read_wod(wod_file(tmp_path / "in" / "a.nc", Y2000, pis=pis))
    # Cast 12's hour (30) is invalid, so it counts from midnight, before cast 13.
    assert list(ds["wod_unique_cast"].values) == [12, 13, 11]
    assert list(ds["time_quality"].values) == [1, 2, 0]
    assert list(ds["profile_level_start"].values) == [0, 2, 3]
    np.testing.assert_allclose(ds["z"].values, [5.0, 50.0, 1.0, 0.0, 10.0, 20.0])
    np.testing.assert_allclose(ds["Temperature"].values, [10, 8, 25, 20, 18, 15])
    # Oxygen exists for casts 12 and 13 only; 11 is NaN.
    np.testing.assert_allclose(ds["Oxygen"].values, [5, 4, 12.5, np.nan, np.nan, np.nan])
    assert list(ds["Oxygen_WODflag"].values) == [1, 1, 1, -1, -1, -1]
    assert ds["Oxygen_WODflag"].attrs["_FillValue"] == -1
    assert list(ds["Primary_Investigator"].values) == [
        "",
        "LEE (Oxygen)",
        "SMITH (Temperature); JONES",
    ]
    assert np.isnan(ds["Bottom_Depth"].values[2])
    assert list(ds["country"].values) == ["C12", "C13", "C11"]
    assert list(ds["Temperature_Instrument"].values) == ["CTD"] * 3


def test_read_wod_padded_investigators(tmp_path):
    """Empty investigator entries past the casts' (wod_osd_1952) are ignored; others fail."""
    pis = [[("SMITH", "Temperature")], [], [("LEE", "Oxygen"), ("RUDJAKOV; JURY A.", "")]]
    padded = wod_file(tmp_path / "in" / "p.nc", Y2000, pis=pis, pi_padding=[("", "")] * 4)
    assert list(read_wod(padded)["Primary_Investigator"].values) == [
        "",
        "LEE (Oxygen); RUDJAKOV; JURY A.",
        "SMITH (Temperature)",
    ]
    extra = wod_file(tmp_path / "in" / "q.nc", Y2000, pis=pis, pi_padding=[("JONES", "")])
    with pytest.raises(ValueError, match="Primary_Investigator_row_size"):
        read_wod(extra)


def test_read_wod_rejects_misaligned(tmp_path):
    path = wod_file(tmp_path / "in" / "b.nc", Y2000)
    with netCDF4.Dataset(path, "a") as nc:
        nc["Oxygen_row_size"][:] = [0, 1, 1]
    with pytest.raises(ValueError, match="not aligned"):
        read_wod(path)


def test_run_open_and_new_edition(local_config, tmp_path):
    files = {
        2000: wod_file(tmp_path / "in" / "2000.nc", Y2000),
        2001: wod_file(tmp_path / "in" / "2001.nc", Y2001, oxygen_from=5),
    }
    provider = FakeWOD(files, {2000: "aaa", 2001: "bbb"})
    years = [pd.Timestamp("1999-01-01"), pd.Timestamp("2000-01-01"), pd.Timestamp("2001-01-01")]
    assert provider.missing_timesteps(years) == years[1:]
    assert provider.run_partition(years[2])
    assert provider.run_partition(years[1])
    assert provider.missing_timesteps(years) == []
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo, group="ctd") == {"2000:aaa", "2001:bbb"}

    ds = open_wod("ctd", "2000-01-01", "2002-01-01", repo=repo)
    assert list(ds["wod_unique_cast"].values) == [12, 13, 11, 21]
    np.testing.assert_allclose(ds["z"].values, [5, 50, 1, 0, 10, 20, 2, 4])
    assert list(ds["profile_level_start"].values) == [0, 2, 3, 6]
    # 2001 was written first, without Oxygen values; its flags read as fill, not 0.
    np.testing.assert_allclose(ds["Oxygen"].values[-2:], [np.nan, np.nan])
    assert list(ds["Oxygen_WODflag"].values) == [1, 1, 1, -1, -1, -1, -1, -1]
    sub = open_wod("ctd", "2000-01-01", "2001-01-01", bbox=(0, -10, 30, 20), repo=repo)
    assert list(sub["wod_unique_cast"].values) == [13, 11]
    assert list(sub["profile_level_count"].values) == [1, 3]
    assert sub.sizes["level"] == 4
    profiles = open_wod("ctd", "2000-01-02", "2000-01-06", levels=False, repo=repo)
    assert "level" not in profiles.dims and list(profiles["wod_unique_cast"].values) == [11]

    # A quarterly update rewrites 2000: a new edition supersedes the old one.
    revised = [(c[0] + 100, *c[1:]) for c in Y2000[:2]]
    provider.files[2000] = wod_file(tmp_path / "in" / "2000b.nc", revised)
    provider.md5s[2000] = "ccc"
    assert provider.missing_timesteps(years) == [years[1]]
    assert provider.run_partition(years[1])
    ds = open_wod("ctd", "2000-01-01", "2002-01-01", repo=repo)
    assert list(ds["wod_unique_cast"].values) == [112, 111, 21]
    np.testing.assert_allclose(ds["Temperature"].values, [10, 8, 20, 18, 15, 5, 6])


def test_unknown_instrument():
    with pytest.raises(ValueError):
        WODProvider("abc")

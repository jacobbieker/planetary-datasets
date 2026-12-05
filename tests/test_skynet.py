"""SKYNET (ISDC ESR) bulk zips into ``bkr/obs/skynet.icechunk``, from synthetic zips.

The files mirror the real ones: NetCDF with ``wavelength``/``radius``/``time`` dimensions,
the time split into ``year``...``second`` fields, ``(wavelength, time)`` arrays and the
``Site_name``/``Latitude``/... header, laid out ``<product>/<site>/<year>/<file>`` in a zip
per product.
"""

from __future__ import annotations

import os
import pathlib
import zipfile

import netCDF4
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.observations import skynet

POM02_WL = [0.34, 0.38, 0.4, 0.5, 0.675, 0.87, 1.02]
POM01_WL = [0.4, 0.5, 0.675, 0.87, 1.02]


def nc_bytes(
    tmp: pathlib.Path,
    method: str,
    times: list[str],
    site: str = "Chiba",
    lat: str = "35.625",
    lon: str = "140.104",
    wavelengths: list[float] = POM02_WL,
    instrument: str = "pom02",
    serial: str = "2501417",
    seed: int = 0,
    empty_rows: int = 0,
) -> tuple[bytes, dict]:
    """One file in the published layout, and the values written into it."""
    path = tmp / f"f{seed}_{len(times)}.nc"
    # Placeholder rows, as some sunrad files have: midnight, every value missing.
    midnight = pd.Timestamp(times[0]).normalize()
    stamps = pd.DatetimeIndex(pd.to_datetime(times).tolist() + [midnight] * empty_rows)
    n = len(stamps)
    rng = np.random.default_rng(seed)
    written = {}
    with netCDF4.Dataset(path, "w") as nc:
        nc.createDimension("wavelength", len(wavelengths))
        if method == "mri":
            nc.createDimension("radius", 20)
        nc.createDimension("time", n)
        wl = nc.createVariable("wavelength", "f4", ("wavelength",))
        wl[:] = wavelengths
        wl.units = "micrometer"
        if method == "mri":
            nc.createVariable("radius", "f4", ("radius",))[:] = skynet.RADII
        fields = {
            "year": ("i2", stamps.year),
            "month": ("i1", stamps.month),
            "day": ("i1", stamps.day),
            "hour": ("i1", stamps.hour),
            "minute": ("i1", stamps.minute),
            "second": ("i1", stamps.second),
        }
        for name, (dtype, values) in fields.items():
            nc.createVariable(name, dtype, ("time",))[:] = np.asarray(values)
        if method == "sunrad":
            aot = rng.uniform(0.01, 1, (len(wavelengths), n)).astype("f4")
            ae = rng.uniform(0, 2, n).astype("f4")
            ae[0] = skynet.SENTINEL
            beta = rng.uniform(0, 0.5, n).astype("f4")
            if empty_rows:
                aot[:, -empty_rows:] = np.nan
                ae[-empty_rows:] = np.nan
                beta[-empty_rows:] = np.nan
            for name, values in {"aot": aot, "ae": ae, "beta": beta}.items():
                dims = ("wavelength", "time") if values.ndim == 2 else ("time",)
                var = nc.createVariable(name, "f4", dims)
                var[:] = values
                var.long_name = name
                var.units = "dimensionless"
                written[name] = values
        else:
            for name in ("ssa", "refr", "refi", "asm", "lir", "dep"):
                values = rng.uniform(0.1, 1, (len(wavelengths), n)).astype("f4")
                nc.createVariable(name, "f4", ("wavelength", "time"))[:] = values
                written[name] = values
            dv = rng.uniform(0, 1e-5, (20, n)).astype("f4")
            nc.createVariable("dVdlnr", "f4", ("radius", "time"))[:] = dv
            written["dVdlnr"] = dv
            cfr = (np.arange(n) % 2).astype("i1")
            var = nc.createVariable("cfr", "i1", ("time",))
            var[:] = cfr
            var.long_name = "Cloud screening Flag (0 for clear sky, 1 for cloudy sky)"
            written["cfr"] = cfr
        nc.setncatts(
            {
                "Site_name": site,
                "Latitude": f"{lat} (degrees north)",
                "Longitude": f"{lon} (degrees east)",
                "Elevation": "60.0 (meters)",
                "SolarTime": "UTC + lon0 / 15. (hours)",
                "lon0": "135.0 (degrees east)",
                "Instrument_type": instrument,
                "SN": serial,
                "Note_sn": "SN(serial number) is the value written in the observation file.",
                "Source": "ESR-MRI v2" if method == "mri" else "ESR-sunrad v0.9-1",
                "History": "Created 2024/04/22",
            }
        )
    raw = path.read_bytes()
    path.unlink()
    return raw, written


def make_zip(directory: pathlib.Path, product: str, files: dict[str, bytes]) -> pathlib.Path:
    """A bulk zip of ``product`` holding ``files`` (``<site>/<year>/<name>``: bytes)."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{product}.zip"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(f"{product}/", "")
        for name, raw in files.items():
            archive.writestr(f"{product}/{name}", raw)
    return path


@pytest.fixture
def archive(local_config, tmp_path):
    """Zips of two products in ``<data_dir>/skynet``, plus a duplicate download."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    zips = local_config.data_dir / "skynet"
    sun_2020, sun_written = nc_bytes(
        scratch,
        "sunrad",
        ["2020-06-14T23:50:00", "2020-06-15T00:10:00", "2020-06-15T03:00:00"],
        seed=1,
        empty_rows=2,
    )
    sun_rome, _ = nc_bytes(
        scratch,
        "sunrad",
        ["2020-06-15T09:00:00", "2020-06-15T09:01:00"],
        site="Rome",
        lat="41.902",
        lon="12.516",
        wavelengths=POM01_WL,
        instrument="pom01",
        serial="1107112",
        seed=2,
    )
    sun_rome_moved, _ = nc_bytes(
        scratch,
        "sunrad",
        ["2021-03-01T10:00:00"],
        site="Rome",
        lat="41.900",
        lon="12.500",
        seed=3,
    )
    sunrad = {
        "Chiba/2020/ESR-sunrad_v0.9-1_L2_Chiba_pom02_20200615.nc": sun_2020,
        "Rome/2020/ESR-sunrad_v0.9-1_L2_Rome_pom01_20200615.nc": sun_rome,
        "Rome/2021/ESR-sunrad_v0.9-1_L2_Rome_pom02_20210301.nc": sun_rome_moved,
        "Rome/2021/ESR-sunrad_v0.9-1_L2_Rome_pom02_20210302.nc": b"not a netcdf file",
    }
    make_zip(zips, "ESR-sunrad_v09-1_L2", sunrad)
    dup = make_zip(scratch / "dup", "ESR-sunrad_v09-1_L2", sunrad)
    dup.rename(zips / "ESR-sunrad_v09-1_L2 (1).zip")
    mri_2020, mri_written = nc_bytes(
        scratch, "mri", ["2020-06-15T01:00:00", "2020-06-15T01:10:00"], seed=4
    )
    make_zip(
        zips, "ESR-MRI_v2-1_L2A", {"Chiba/2020/ESR-MRI_v2-1_L2A_Chiba_pom02_20200615.nc": mri_2020}
    )
    return {"dir": zips, "sun": sun_written, "mri": mri_written}


def test_product_directories_name_their_groups():
    assert skynet.group_name("ESR-sunrad_v09-1_L2") == "sunrad_v09_1_l2"
    assert skynet.group_name("ESR-sunrad_v09_L2A") == "sunrad_v09_l2a"
    assert skynet.group_name("ESR-MRI_v2_L2") == "mri_v2_l2"
    info = skynet.parse_product("ESR-MRI_v2-1_L2A")
    assert (info["group"], info["version"], info["level"]) == ("mri_v2_1_l2a", "2-1", "L2A")
    assert {skynet.group_name(p) for p in ("ESR-sunrad_v09-1_L2A",)} <= set(skynet.GROUPS)
    with pytest.raises(skynet.SkynetFormatError):
        skynet.parse_product("SR-CEReS_v01.00.00_L2")


def test_a_file_parses_onto_the_wavelength_grid(tmp_path):
    raw, written = nc_bytes(
        tmp_path, "sunrad", ["2020-06-15T09:00:00", "2020-06-15T09:01:00"], wavelengths=POM01_WL
    )
    rows, header = skynet.read_file(raw, "sunrad")
    grid = skynet.WAVELENGTHS["sunrad"]
    assert rows["aot"].shape == (2, len(grid))
    on = [int(np.argmin(abs(grid - w))) for w in POM01_WL]
    np.testing.assert_array_equal(rows["aot"][:, on], written["aot"].T)
    off = [i for i in range(len(grid)) if i not in on]
    assert np.isnan(rows["aot"][:, off]).all()
    assert rows["time"][0] == np.datetime64("2020-06-15T09:00:00")
    assert header["latitude"] == 35.625 and header["lon0"] == 135.0
    assert header["SN"] == "2501417"


def test_rows_with_every_value_missing_are_dropped(tmp_path):
    raw, _ = nc_bytes(tmp_path, "sunrad", ["2020-06-15T09:00:00"], empty_rows=3)
    rows, _ = skynet.read_file(raw, "sunrad")
    assert len(rows["time"]) == 1


def test_an_unknown_wavelength_is_an_error(tmp_path):
    raw, _ = nc_bytes(tmp_path, "sunrad", ["2020-06-15T09:00:00"], wavelengths=[0.4, 1.6])
    with pytest.raises(skynet.SkynetFormatError):
        skynet.read_file(raw, "sunrad")


def test_missing_zips_are_an_error(local_config):
    with pytest.raises(FileNotFoundError):
        skynet.SkynetProvider().fetch(pd.Timestamp("2020-01-01"))


def test_a_year_fills_one_group_per_product(archive, local_config):
    provider = skynet.SkynetProvider()
    assert provider.archive().groups == ["sunrad_v09_1_l2", "mri_v2_1_l2a"]
    assert provider.run_partition(pd.Timestamp("2020-01-01"))
    repo = provider.get_icechunk_repo()
    store = repo.readonly_session("main").store
    sun = xr.open_zarr(store, group="sunrad_v09_1_l2", consolidated=False)
    assert sun.sizes["observation"] == 5  # the two empty rows are dropped
    assert sun.sizes["file"] == 2 and sun.sizes["site"] == 2
    times = sun["time"].values
    assert (np.diff(times) >= np.timedelta64(0, "ns")).all()
    assert sun["aot"].dtype == np.float32
    days = sun["day_date"].values.astype("datetime64[D]").astype(str).tolist()
    assert days == ["2020-06-14", "2020-06-15"]
    assert sun["day_count"].values.tolist() == [1, 4]
    mri = xr.open_zarr(store, group="mri_v2_1_l2a", consolidated=False)
    assert mri["dVdlnr"].dims == ("observation", "radius")
    assert mri["ssa"].dims == ("observation", "wavelength")
    assert mri.sizes["wavelength"] == len(skynet.WAVELENGTHS["mri"])
    assert mri["cfr"].values.tolist() == [0, 1]
    np.testing.assert_array_equal(mri["dVdlnr"].values, archive["mri"]["dVdlnr"].T)
    root = xr.open_zarr(store, consolidated=False)
    assert "co-authorship to PI" in root.attrs["license"]
    assert "2020" in root.attrs["partitions_written"]


def test_running_a_year_again_is_a_no_op(archive, local_config):
    provider = skynet.SkynetProvider()
    assert provider.run_partition(pd.Timestamp("2020-01-01"))
    assert not provider.run_partition(pd.Timestamp("2020-01-01"))
    # Forced, files already stored are skipped and nothing is written.
    assert not provider.run_partition(pd.Timestamp("2020-01-01"), check_present=False)
    store = provider.get_icechunk_repo().readonly_session("main").store
    assert xr.open_zarr(store, group="sunrad_v09_1_l2", consolidated=False).sizes["file"] == 2


def test_a_moved_site_gets_a_row_per_position_and_bad_files_are_skipped(archive, local_config):
    provider = skynet.SkynetProvider()
    provider.run_partition(pd.Timestamp("2020-01-01"))
    assert provider.run_partition(pd.Timestamp("2021-01-01"))
    store = provider.get_icechunk_repo().readonly_session("main").store
    sun = xr.open_zarr(store, group="sunrad_v09_1_l2", consolidated=False)
    assert sun["site_id"].values.tolist() == ["Chiba", "Rome", "Rome"]
    assert sun["latitude"].values.tolist() == [35.625, 41.902, 41.9]
    assert sun.sizes["file"] == 3  # the unreadable file is not recorded
    assert sun["day_start"].values.tolist()[-1] == 5


def test_an_empty_year_is_recorded(archive, local_config):
    provider = skynet.SkynetProvider()
    provider.run_partition(pd.Timestamp("2020-01-01"))
    assert provider.fetch(pd.Timestamp("2019-01-01")) == [skynet.EMPTY_SOURCE]
    assert not provider.run_partition(pd.Timestamp("2019-01-01"))
    assert not provider.missing_timesteps(pd.DatetimeIndex(["2019-01-01"]))


def test_products_restrict_what_is_copied(archive, local_config):
    provider = skynet.SkynetProvider(products=["mri_v2_1_l2a"])
    assert all("MRI" in entry for entry in provider.fetch(pd.Timestamp("2020-01-01")))
    with pytest.raises(ValueError):
        skynet.SkynetProvider(products=["nope"])


def test_open_reads_a_window_with_sites_and_masks_sentinels(archive, local_config):
    provider = skynet.SkynetProvider()
    provider.run_partition(pd.Timestamp("2020-01-01"))
    repo = provider.get_icechunk_repo()
    ds = skynet.open_skynet("2020-06-15", "2020-06-16", repo=repo)
    assert ds.sizes["observation"] == 4
    assert set(ds["site_id"].values) == {"Chiba", "Rome"}
    # Each file's first ae is the sentinel; Chiba's falls on 14 June, outside the window.
    assert np.isnan(ds["ae"].values).sum() == 1
    raw = skynet.open_skynet("2020-06-15", "2020-06-16", repo=repo, mask_sentinels=False)
    assert (raw["ae"].values == skynet.SENTINEL).sum() == 1
    rome = skynet.open_skynet("2020-06-14", "2020-06-16", bbox=(0, 40, 20, 45), repo=repo)
    assert set(rome["site_id"].values) == {"Rome"}
    assert set(rome["instrument_type"].values) == {"pom01"}
    early = skynet.open_skynet("2020-06-14T23:00", "2020-06-15T00:00", repo=repo)
    assert early.sizes["observation"] == 1
    mri = skynet.open_skynet("2020-06-15", "2020-06-16", product="mri_v2_1_l2a", repo=repo)
    assert mri["dVdlnr"].shape == (2, 20)
    with pytest.raises(ValueError):
        skynet.open_skynet("2020-06-15", "2020-06-16", product="nope", repo=repo)


def test_real_zips_first_year(local_config):
    """The real bulk zips in ``$SKYNET_ZIP_DIR``: 2004 is the smallest year."""
    source = os.environ.get("SKYNET_ZIP_DIR")
    if not source:
        pytest.skip("SKYNET_ZIP_DIR is not set")
    provider = skynet.SkynetProvider(source=source)
    assert provider.run_partition(pd.Timestamp("2004-01-01"))
    repo = provider.get_icechunk_repo()
    ds = skynet.open_skynet("2004-01-01", "2005-01-01", product="mri_v2_1_l2", repo=repo)
    assert ds.sizes["observation"] > 0

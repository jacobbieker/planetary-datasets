"""Offline tests for the MPLNET store: the portal is a local directory tree of synthetic files.

The synthetic files are written with netCDF4 the way MPLNET's are: a ``time`` dimension
variable in Julian days, a two-dimensional ``altitude`` variable on ``(time, altitude)``
(stored by netCDF as ``_nc4_non_coord_altitude``), a ``wavelength`` variable on ``days``
beside a ``wavelength`` dimension, ``(wavelength, time, altitude)`` profiles with int8 QA
arrays, and the global attributes the files carry.
"""

from __future__ import annotations

import pathlib

import netCDF4
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import mplnet
from planetary_datasets.providers.observations.mplnet import (
    EMPTY_SOURCE,
    SITES_URL,
    MplnetProvider,
    Portal,
    group_name,
    julian_to_datetime,
    open_mplnet,
    parse_file_name,
    parse_listing,
    read_file,
    settled,
)

DAY = pd.Timestamp("2019-06-15")
SITES_CSV = (
    "Site_Count,Site,Latitude,Longitude,Elevation_km,Current_Status,URL\n"
    "1,GSFC,38.99300003,-76.83999634,0.050,Active,https://x\n"
    "2,Kanpur,26.51300049,80.23200226,0.123,Inactive,https://x\n"
)


def julian(stamps: pd.DatetimeIndex) -> np.ndarray:
    """Julian days of ``stamps``, as MPLNET writes times."""
    return (stamps - pd.Timestamp("1970-01-01")) / pd.Timedelta(1, "D") + 2440587.5


def write_file(
    root: pathlib.Path,
    site: str,
    day: pd.Timestamp,
    level: str = "L1",
    product: str = "AER",
    bins: int = 4,
    times: int = 6,
    instrument: str = "MPL44258",
    seed: int = 0,
) -> pathlib.Path:
    """A small MPLNET file in the portal layout under ``root``."""
    directory = root / site / f"Y{day:%Y}" / f"M{day:%m}" / f"D{day:%d}"
    directory.mkdir(parents=True, exist_ok=True)
    name = f"MPLNET_V3_{level}_{product}_{day:%Y%m%d}_{instrument}_{site}.nc4"
    rng = np.random.default_rng(seed)
    stamps = day + pd.to_timedelta(30 + 60 * np.arange(times), "s")
    with netCDF4.Dataset(directory / name, "w") as nc:
        for dim, size in (("days", 1), ("wavelength", 1), ("time", times), ("altitude", bins)):
            nc.createDimension(dim, size)
        nc.createDimension("aerosols", 3)
        t = nc.createVariable("time", "f8", ("time",))
        t[:] = julian(pd.DatetimeIndex(stamps))
        t.units = "days since -4713-01-01 12:00:00 UTC"
        t.long_name = "observation time"
        alt = nc.createVariable("altitude", "f4", ("time", "altitude"))
        alt[:] = np.tile(0.05 + 0.075 * np.arange(bins, dtype="float32"), (times, 1))
        alt.units = "km"
        wl = nc.createVariable("wavelength", "f4", ("days",))
        wl[:] = [532.0]
        res = nc.createVariable("altitude_resolution", "f4", ())
        res[...] = 0.075
        lat = nc.createVariable("latitude", "f4", ("time",))
        lat[:] = 38.993
        ext = nc.createVariable("extinction", "f4", ("wavelength", "time", "altitude"))
        values = rng.random((1, times, bins)).astype("float32")
        values[:, :, -1] = np.nan
        ext[:] = values
        ext.units = "km-1"
        ext.qa_high_flags = ["flag_data", "flag_aod"]
        qa = nc.createVariable("qa_extinction", "i1", ("wavelength", "time", "altitude"))
        qa[:] = np.where(np.isnan(values), 8, 1).astype("int8")
        qa.qa_meanings = ["high", "moderate", "low", "qa_fail"]
        flag = nc.createVariable("flag_data", "i1", ("wavelength", "time"))
        flag[:] = np.ones((1, times), "int8")
        base = nc.createVariable("aerosol_base", "f4", ("wavelength", "time", "aerosols"))
        base[:] = np.full((1, times, 3), np.nan, "float32")
        nc.setncattr("site", site)
        nc.setncattr("instrument", instrument)
        nc.setncattr("processing_level", level)
        nc.setncattr("processing_time", np.array([2459844.12266778]))
        nc.setncattr("n_time_with_data", np.array([times], dtype="int32"))
        nc.setncattr("history", f"2022-09-21 14:56:38: V3_{level}_{product} processing.")
        nc.setncattr("partner_principal_investigator", "Dr. Someone")
        nc.setncattr("file_met", "GEOS.fpit.a.nc4:GEOS.fpit.b.nc4")
    return directory / name


def index_page(entries: dict[str, pd.Timestamp]) -> str:
    """An Apache directory index, as the portal serves it."""
    rows = "".join(
        f'<tr><td valign="top"><img src="/icons/folder.gif" alt="[DIR]"></td><td>'
        f'<a href="{name}">{name}</a></td><td align="right">{stamp:%Y-%m-%d %H:%M}  </td>'
        f'<td align="right">  - </td></tr>\n'
        for name, stamp in entries.items()
    )
    return (
        '<html><body><a href="http://www.nasa.gov">NASA</a><table>'
        '<tr><th><a href="?C=N;O=D">Name</a></th></tr>'
        '<tr><td><a href="/out/data/">Parent Directory</a></td><td>&nbsp;</td></tr>'
        f"{rows}</table></body></html>"
    )


class LocalPortal(Portal):
    """The portal served from a local tree; modification times settable per directory."""

    def __init__(self, root: pathlib.Path):
        """A portal rooted at ``root``."""
        super().__init__(base_url=f"{root}/")
        self.root = root
        self.modified: dict[pathlib.Path, pd.Timestamp] = {}
        self.requests: list[str] = []

    def get(self, url: str) -> str | None:
        """An index page for a directory, the site list, or None."""
        self.requests.append(url)
        if url == SITES_URL:
            return SITES_CSV
        path = pathlib.Path(url)
        if not path.is_dir():
            return None
        entries = {
            child.name + ("/" if child.is_dir() else ""): self.modified.get(
                child, pd.Timestamp("2022-09-21 14:56")
            )
            for child in sorted(path.iterdir())
        }
        return index_page(entries)


@pytest.fixture
def portal(tmp_path):
    """Three files of one day: GSFC AER and PBL, and Kanpur AER on five bins."""
    root = tmp_path / "portal"
    write_file(root, "GSFC", DAY, "L1", "AER", bins=4, seed=1)
    write_file(root, "GSFC", DAY, "L1", "PBL", bins=4, seed=2)
    # Another site with more range bins: the group's arrays are widened.
    write_file(root, "Kanpur", DAY, "L1", "AER", bins=5, instrument="MPL44023", seed=3)
    return LocalPortal(root)


def test_file_names_parse_into_level_product_site_and_group():
    """File names parse into level product site and group."""
    info = parse_file_name("MPLNET_V3_L15_AER_20190615_MPL44258_Santa_Cruz_Tenerife.nc4")
    assert info == {
        "level": "L15",
        "product": "AER",
        "date": "20190615",
        "instrument": "MPL44258",
        "site": "Santa_Cruz_Tenerife",
    }
    assert parse_file_name("MPLNET_V3_L15_AER_20190615.png") is None
    assert group_name("L15", "AER") == "aer_l15"


def test_listing_reads_entries_and_times_but_not_navigation():
    """Listing reads entries and times but not navigation."""
    page = index_page(
        {"Y2024/": pd.Timestamp("2024-12-01 01:11"), "D05/": pd.Timestamp("2026-11-10 13:51")}
    )
    assert parse_listing(page) == {
        "Y2024/": pd.Timestamp("2024-12-01 01:11"),
        "D05/": pd.Timestamp("2026-11-10 13:51"),
    }


def test_julian_days_become_exact_utc_times():
    """Julian days become exact utc times."""
    stamps = pd.DatetimeIndex(["2019-06-15T00:00:30", "2019-06-15T23:59:30", "2001-01-01"])
    np.testing.assert_array_equal(julian_to_datetime(julian(stamps)), stamps.values)
    assert np.isnat(julian_to_datetime([np.nan])[0])


def test_a_day_settles_after_the_settle_days():
    """A day settles after the settle days."""
    assert not settled(DAY, now=DAY + pd.Timedelta(4, "D"))
    assert settled(DAY, now=DAY + pd.Timedelta(5, "D"))


def test_a_file_reads_into_profile_and_file_rows(tmp_path):
    """A file reads into profile and file rows."""
    path = write_file(tmp_path, "GSFC", DAY, bins=4, times=6)
    rows, row = read_file(path)
    assert dict(rows.sizes) == {"profile": 6, "channel": 1, "altitude_bin": 4, "aerosols": 3}
    assert rows["extinction"].dims == ("profile", "channel", "altitude_bin")
    assert rows["altitude"].dims == ("profile", "altitude_bin")
    assert rows["time"].values[0] == np.datetime64("2019-06-15T00:00:30")
    with netCDF4.Dataset(path) as nc:
        nc.set_auto_mask(False)
        np.testing.assert_array_equal(
            rows["extinction"].values[:, 0, :], nc["extinction"][0], strict=True
        )
        np.testing.assert_array_equal(rows["qa_extinction"].values[:, 0, :], nc["qa_extinction"][0])
    assert rows["qa_extinction"].dtype == np.int8
    assert rows["extinction"].attrs["qa_high_flags"] == ["flag_data", "flag_aod"]
    assert row["wavelength"].dims == ("file",) and row["wavelength"].values[0] == 532.0
    assert row["instrument"].values[0] == "MPL44258"
    assert row["partner_principal_investigator"].values[0] == "Dr. Someone"
    processed = pd.Timestamp(row["processing_time"].values[0]).floor("s")
    assert processed == pd.Timestamp("2022-09-21T14:56:38")


def test_a_day_is_written_per_group_and_read_back(local_config, portal):
    """A day is written per group and read back."""
    provider = MplnetProvider(portal=portal)
    assert provider.run_partition(DAY)
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2019-06-15"}

    out = open_mplnet(DAY, DAY + pd.Timedelta(1, "D"), "AER", "L1", repo=repo)
    assert out.sizes["profile"] == 12
    assert out.sizes["altitude_bin"] == 5
    assert set(out["site_name"].values) == {"GSFC", "Kanpur"}
    gsfc = out.isel(profile=np.flatnonzero(out["site_name"].values == "GSFC"))
    src, _ = read_file(next(portal.root.rglob("*_L1_AER_*GSFC.nc4")))
    np.testing.assert_array_equal(gsfc["extinction"].values[:, :, :4], src["extinction"].values)
    # GSFC's four bins are padded to Kanpur's five: NaN for floats, 0 for flags.
    assert np.isnan(gsfc["extinction"].values[:, :, 4]).all()
    assert (gsfc["qa_extinction"].values[:, :, 4] == 0).all()
    assert gsfc["site_latitude"].values[0] == pytest.approx(38.993)
    assert gsfc["site_elevation"].values[0] == pytest.approx(50.0)
    assert (np.diff(out["time"].values.astype("int64")) >= 0).all()

    pbl = open_mplnet(DAY, DAY + pd.Timedelta(1, "D"), "PBL", "L1", repo=repo, sites="GSFC")
    assert pbl.sizes["profile"] == 6
    store = xr.open_zarr(repo.readonly_session("main").store, group="aer_l1", consolidated=False)
    assert list(store["profile_count"].values) == [6, 6]
    assert store.attrs["license"].startswith("Public domain")

    # A time window inside the day, and a bounding box that holds only Kanpur.
    # Profiles are at 00:00:30, 00:01:30, ...; the end is exclusive.
    window = open_mplnet(DAY, DAY + pd.Timedelta(150, "s"), "AER", "L1", repo=repo)
    assert window.sizes["profile"] == 4
    box = open_mplnet(
        DAY, DAY + pd.Timedelta(1, "D"), "AER", "L1", repo=repo, bbox=(70, 20, 90, 30)
    )
    assert set(box["site_name"].values) == {"Kanpur"}


def test_a_written_day_is_skipped_and_its_files_never_written_twice(local_config, portal):
    """A written day is skipped and its files never written twice."""
    provider = MplnetProvider(portal=portal)
    assert provider.run_partition(DAY)
    assert not provider.run_partition(DAY)
    # Even forced, nothing is fetched again: every file is already stored.
    assert provider.fetch(DAY) == []
    assert not provider.run_partition(DAY, check_present=False)
    store = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        group="aer_l1",
        consolidated=False,
    )
    assert store.sizes["file"] == 2


def test_a_day_without_files_is_ledgered_without_rows(local_config, portal):
    """A day without files is ledgered without rows."""
    provider = MplnetProvider(portal=portal)
    empty = DAY + pd.Timedelta(1, "D")
    assert provider.fetch(empty) == [EMPTY_SOURCE]
    assert not provider.run_partition(empty)
    assert multidim.ledger(provider.get_icechunk_repo()) == {"2019-06-16"}
    assert provider.fetch(empty) == []


def test_a_day_that_has_not_settled_is_not_fetched(local_config, portal):
    """A day that has not settled is not fetched."""
    provider = MplnetProvider(portal=portal)
    today = pd.Timestamp.now().normalize()
    assert provider.fetch(today) == []
    assert portal.requests == []


def test_revisit_picks_up_files_that_arrived_after_the_day(local_config, portal):
    """Revisit picks up files that arrived after the day."""
    provider = MplnetProvider(portal=portal)
    assert provider.run_partition(DAY)
    late = write_file(portal.root, "GSFC", DAY, "L15", "AER", seed=4)
    # The day directory changed long after the day settled; another day did not.
    portal.modified[late.parent] = pd.Timestamp("2026-11-10 13:51")
    write_file(portal.root, "GSFC", DAY + pd.Timedelta(1, "D"), "L1", "AER", seed=5)
    portal.modified[portal.root / "GSFC" / "Y2019" / "M06" / "D16"] = DAY + pd.Timedelta(3, "D")

    assert provider.portal.changed_days(DAY, DAY + pd.Timedelta(29, "D")) == [DAY]
    assert provider.revisit(DAY, DAY + pd.Timedelta(29, "D")) == 1
    repo = provider.get_icechunk_repo()
    l15 = open_mplnet(DAY, DAY + pd.Timedelta(1, "D"), "AER", "L15", repo=repo)
    assert l15.sizes["profile"] == 6
    assert set(l15["file_name"].values) == {late.name}
    # The Level 1 group is untouched.
    l1 = open_mplnet(DAY, DAY + pd.Timedelta(1, "D"), "AER", "L1", repo=repo)
    assert l1.sizes["profile"] == 12
    assert provider.revisit(DAY, DAY + pd.Timedelta(29, "D")) == 0


def test_levels_and_products_can_be_restricted(local_config, portal):
    """Levels and products can be restricted."""
    provider = MplnetProvider(portal=portal, products=("PBL",))
    urls = provider.fetch(DAY)
    assert [pathlib.Path(u).name for u in urls] == ["MPLNET_V3_L1_PBL_20190615_MPL44258_GSFC.nc4"]


def test_a_download_that_fails_fails_the_day(local_config, portal, monkeypatch):
    """A download that fails fails the day."""
    provider = MplnetProvider(portal=portal)
    urls = provider.fetch(DAY)
    monkeypatch.setattr(mplnet, "download_many", lambda urls, dest, **kw: [])
    with pytest.raises(RuntimeError, match="failed"):
        provider.process(urls, DAY, temp_dir=pathlib.Path(local_config.data_dir))

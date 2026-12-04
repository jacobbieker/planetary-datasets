"""Offline tests for the USCRN subhourly store: NCEI is replaced by an in-memory fake."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import uscrn
from planetary_datasets.providers.observations.uscrn import (
    EMPTY_SOURCE,
    LINE_BYTES,
    SUBHOURLY_URL,
    USCRNProvider,
    file_url,
    lines_in_day,
    list_year,
    open_uscrn,
    parse_rows,
    parse_stations,
    settled,
)

STATIONS_TSV = (
    "WBAN\tCOUNTRY\tSTATE\tLOCATION\tVECTOR\tNAME\tLATITUDE\tLONGITUDE\tELEVATION\tSTATUS\t"
    "COMMISSIONING\tCLOSING\tOPERATION\tPAIRING\tNETWORK\tSTATION_ID\n"
    "94075\tUS\tCO\tBoulder\t14 W\tMountain Research Station\t40.03\t-105.54\t9828\t"
    "Commissioned\t2004-01-12 00:00:00.0\t\tOperational\t\tUSCRN\t1045\n"
    "03047\tUS\tTX\tMonahans\t6 ENE\tSandhills State Park\t31.62\t-102.8\t2724\t"
    "Commissioned\t2004-01-12 00:00:00.0\t\tOperational\t\tUSCRN\t1019\n"
)


def row(wban: int, end: pd.Timestamp, lst_hours: int = -7, i: int = 0) -> str:
    """One 135-byte subhourly row in the published column layout."""
    lst = end + pd.Timedelta(hours=lst_hours)
    solar = -99999 if i % 10 == 9 else 20 + i % 7
    line = (
        f"{wban:05d} {end:%Y%m%d} {end:%H%M} {lst:%Y%m%d} {lst:%H%M} {'2.623':>6} "
        f"{-105.54:7.2f} {40.04:7.2f} {-12.3 + i / 10:7.1f} {0.2:7.1f} {solar:6d} "
        f"{3 if i == 1 else 0:1d} {-15.5:7.1f} {'C' if i else 'R'} {0:1d} {54:5d} {0:1d} "
        f"{-99.0:7.3f} {-9999.0:7.1f} {1838:5d} {0:1d} {1.19:6.2f} {0:1d}\n"
    )
    assert len(line) == LINE_BYTES
    return line


def year_file(wban: int, first_end: str, last_end: str, skip: tuple[str, ...] = ()) -> bytes:
    """A station-year file of every five-minute period end from ``first_end`` on."""
    ends = pd.date_range(first_end, last_end, freq="5min")
    lines = [row(wban, end, i=i) for i, end in enumerate(ends) if str(end) not in skip]
    return "".join(lines).encode("latin-1")


class FakeHttp:
    """Serves files from memory, honouring ranges like NCEI (206, or 416 past the end)."""

    def __init__(self, files: dict[str, bytes]):
        self.files = files
        self.requests: list[tuple[str, int | None, int | None]] = []

    def get(self, url: str, start: int | None = None, stop: int | None = None):
        self.requests.append((url, start, stop))
        body = self.files.get(url)
        if body is None:
            return 404, b""
        if start is None:
            return 200, body
        if start >= len(body):
            return 416, b""
        return 206, body[start:stop]


YEAR = 2010
NAMES = ("CO_Boulder_14_W", "TX_Monahans_6_ENE", "XX_Gappy_1_N")


@pytest.fixture
def ncei(monkeypatch):
    """Three station files for 2010: a full one, one starting mid-day, one with a gap."""
    listing = "".join(f'<a href="CRNS0101-05-{YEAR}-{n}.txt">x</a>\n' for n in NAMES)
    files = {
        f"{SUBHOURLY_URL}{YEAR}/": listing.encode(),
        file_url(YEAR, NAMES[0]): year_file(94075, "2010-01-01T00:05", "2010-01-04T00:00"),
        file_url(YEAR, NAMES[1]): year_file(3047, "2010-01-02T12:05", "2010-01-04T00:00"),
        file_url(YEAR, NAMES[2]): year_file(
            99999, "2010-01-01T00:05", "2010-01-04T00:00", skip=("2010-01-02 06:00:00",)
        ),
    }
    monkeypatch.setattr(uscrn, "read_bytes", lambda url, **kw: STATIONS_TSV.encode())
    return FakeHttp(files)


def test_a_day_settles_a_day_after_it_ends():
    assert settled(pd.Timestamp("2010-01-01"), now=pd.Timestamp("2010-01-03T00:00"))
    assert not settled(pd.Timestamp("2010-01-01"), now=pd.Timestamp("2010-01-02T23:59"))


def test_listing_names_the_station_part_of_each_file():
    html = (
        '<a href="CRNS0101-05-2025-AK_St._Paul_4_NE.txt">CRNS0101-05-2025-AK_St._Paul_4_NE.txt</a>'
    )
    assert list_year(html, 2025) == ["AK_St._Paul_4_NE"]
    assert file_url(2025, "AK_St._Paul_4_NE").endswith("2025/CRNS0101-05-2025-AK_St._Paul_4_NE.txt")


def test_parse_rows_masks_missing_and_keeps_flags():
    text = row(94075, pd.Timestamp("2010-01-01T00:05"), i=1) + row(
        94075, pd.Timestamp("2010-01-01T00:10"), i=9
    )
    rows = parse_rows(text)
    first, second = rows.iloc[0], rows.iloc[1]
    assert first["wban"] == 94075
    assert first["time"] == pd.Timestamp("2010-01-01T00:05")
    assert first["lst_offset_hours"] == -7
    assert first["air_temperature"] == pytest.approx(-12.2)
    assert first["solar_radiation"] == 21 and first["sr_flag"] == 3
    assert first["surface_temperature_type"] == 1
    assert np.isnan(first["soil_moisture_5"]) and np.isnan(first["soil_temperature_5"])
    assert np.isnan(second["solar_radiation"])
    assert rows["latitude"].dtype == np.float32


def test_a_day_is_the_periods_ending_within_it():
    text = year_file(94075, "2010-01-01T00:05", "2010-01-03T00:00").decode()
    lines = lines_in_day(text, pd.Timestamp("2010-01-02")).splitlines()
    assert len(lines) == 288
    assert lines[0][6:19] == "20100102 0005"
    assert lines[-1][6:19] == "20100103 0000"


def test_station_table_is_keyed_by_wban():
    table = parse_stations(STATIONS_TSV)
    assert table.loc[3047, "location"] == "Monahans"
    assert table.loc[94075, "elevation_ft"] == 9828


def test_a_day_is_read_with_one_range_per_station(local_config, ncei):
    provider = USCRNProvider(config=local_config, http=ncei)
    assert provider.run_partition(pd.Timestamp("2010-01-02"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2010-01-02"}

    full = [r for r in ncei.requests if r[0] == file_url(YEAR, NAMES[0])]
    # The first row, then the day's 288 rows.
    assert full == [
        (full[0][0], 0, LINE_BYTES),
        (full[0][0], 288 * LINE_BYTES, 2 * 288 * LINE_BYTES),
    ]
    gappy = [r for r in ncei.requests if r[0] == file_url(YEAR, NAMES[2])]
    assert gappy[-1][1] is None, "a gap falls back to the whole file"
    cached = local_config.data_dir / "uscrn" / str(YEAR) / f"{NAMES[2]}.txt"
    assert cached.exists()

    ds = open_uscrn("2010-01-02", "2010-01-03T00:05", repo=repo)
    counts = pd.Series(ds["wban"].values).value_counts().to_dict()
    assert counts == {94075: 288, 3047: 144, 99999: 287}
    assert ds["time"].values.min() == np.datetime64("2010-01-02T00:05")
    assert ds["time"].values.max() == np.datetime64("2010-01-03T00:00")
    assert (np.diff(ds["time"].values) >= np.timedelta64(0)).all()
    boulder = ds.isel(observation=np.flatnonzero(ds["wban"].values == 94075))
    assert set(boulder["name"].values) == {"Mountain Research Station"}
    assert float(boulder["elevation_ft"][0]) == 9828
    assert float(boulder["lst_offset_hours"][0]) == -7
    assert set(ds.isel(observation=np.flatnonzero(ds["wban"].values == 99999))["state"].values) == {
        ""
    }

    # Re-running is a no-op; a second day adds rows but not stations.
    assert not provider.run_partition(pd.Timestamp("2010-01-02"))
    assert provider.run_partition(pd.Timestamp("2010-01-03"))
    store = open_uscrn("2010-01-01", "2010-01-05", repo=repo)
    assert len(np.unique(store["wban"].values)) == 3
    assert multidim.ledger(repo) == {"2010-01-02", "2010-01-03"}


def test_the_period_ending_at_midnight_closes_the_day(local_config, ncei):
    provider = USCRNProvider(config=local_config, http=ncei)
    provider.run_partition(pd.Timestamp("2010-01-02"))
    ds = open_uscrn("2010-01-03T00:00", "2010-01-03T00:01", repo=provider.get_icechunk_repo())
    assert ds.sizes["observation"] == 3


def test_a_day_before_the_station_files_start_is_recorded_empty(local_config, ncei):
    provider = USCRNProvider(config=local_config, http=ncei)
    provider.run_partition(pd.Timestamp("2010-01-02"))
    assert provider.fetch(pd.Timestamp("2010-01-10")) == [EMPTY_SOURCE]
    assert not provider.run_partition(pd.Timestamp("2010-01-10"))
    assert "2010-01-10" in multidim.ledger(provider.get_icechunk_repo())


def test_an_unsettled_day_is_left_for_later(local_config, ncei):
    provider = USCRNProvider(config=local_config, http=ncei)
    today = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    assert provider.fetch(today) == []


def test_the_asset_loads():
    import dagster as dg

    from dags.assets import uscrn as module

    assets = dg.load_assets_from_modules([module])
    assert {key.path[-1] for asset in assets for key in asset.keys} == {"uscrn"}
    dg.Definitions(assets=assets)

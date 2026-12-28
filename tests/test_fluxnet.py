"""Offline tests for the FLUXNET store: site zips are synthetic, in the release's layout.

Each zip holds what a FLUXNET Shuttle zip does: a BIF (one site with its columns in
another order, as TERN_AU-Dry's is), a BIFVARINFO per resolution, FLUXMET HH (or HR) and
DD CSVs in local standard time with -9999 (and the odd literal ``nan``) for missing, and
the ERA5 files, which are not read.
"""

from __future__ import annotations

import json
import pathlib
import zipfile

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import fluxnet
from planetary_datasets.providers.observations.fluxnet import (
    FluxnetProvider,
    SourceChangedError,
    find_zips,
    float32_exact,
    open_fluxnet,
    read_bif,
    read_fluxmet,
    restore_decimal,
    site_metadata,
)

BIF_HEADER = ["SITE_ID", "GROUP_ID", "VARIABLE_GROUP", "VARIABLE", "DATAVALUE"]


def bif_rows(site: str, lat: float, lon: float, offset: float | None, resolution: str) -> list:
    """BIF records of a site: (GROUP_ID, VARIABLE_GROUP, VARIABLE, DATAVALUE).

    An ``offset`` of None leaves out the UTC_OFFSET record, as ID-PaD's BIF does.
    """
    rows = [
        (1, "GRP_ONEFLUX", "PRODUCT_TIME_RESOLUTION", resolution),
        (1, "GRP_ONEFLUX", "PRODUCT_SOURCE_NETWORK", "AMF"),
        (1, "GRP_ONEFLUX", "PRODUCT_ONEFLUX_VERSION", "1.3.5-rc"),
        (2, "LOCATION", "LOCATION_LAT", "0.0"),
        (2, "LOCATION", "LOCATION_LONG", "0.0"),
        (3, "LOCATION", "LOCATION_LAT", f"{lat}"),
        (3, "LOCATION", "LOCATION_LONG", f"{lon}"),
        (3, "LOCATION", "LOCATION_ELEV", "130"),
        (4, "IGBP", "IGBP", "CRO"),
        (5, "UTC_OFFSET", "UTC_OFFSET", f"{offset}"),
        (6, "HEADER", "SITE_NAME", f"{site} site, with a comma"),
        (7, "TEAM_MEMBER", "TEAM_MEMBER_NAME", "A. Person"),
        (7, "TEAM_MEMBER", "TEAM_MEMBER_EMAIL", "a.person@example.org"),
    ]
    return [r for r in rows if offset is not None or r[2] != "UTC_OFFSET"]


def csv_text(header: list, rows: list) -> str:
    """CSV text of ``header`` and ``rows``."""
    return "\n".join([",".join(header)] + [",".join(str(v) for v in r) for r in rows]) + "\n"


def write_zip(
    root: pathlib.Path,
    site: str,
    first: int,
    last: int,
    offset: float | None = -3.0,
    resolution: str = "HH",
    lat: float = -37.75,
    lon: float = -58.3,
    reorder_bif: bool = False,
    network: str = "AMF",
    name: str | None = None,
) -> pathlib.Path:
    """A site zip under ``root`` with sub-daily and daily data from ``first`` to ``last``."""
    tag = f"{network}_{site}_FLUXNET"
    span = f"{first}-{last}_v1.3_r1"
    step = "30min" if resolution == "HH" else "60min"
    starts = pd.date_range(f"{first}-01-01", f"{last + 1}-01-01", freq=step, inclusive="left")
    n = len(starts)
    rng = np.random.default_rng(len(site) + first)
    ta = np.round(rng.normal(15, 5, n), 3)
    nee = np.round(rng.normal(0, 3, n), 4)
    # A column published with full float64 digits at this site (USTAR, as KR-PcD does).
    ustar = rng.uniform(0, 1, n)
    qc = rng.integers(0, 4, n)
    ta_text = [f"{v}" for v in ta]
    ta_text[1] = "-9999"
    nee_text = [f"{v}" for v in nee]
    nee_text[2] = "nan"
    begin = starts.strftime("%Y%m%d%H%M")
    end = pd.date_range(starts[1], periods=n, freq=step).strftime("%Y%m%d%H%M")
    hh_rows = [
        (
            begin[i],
            end[i],
            ta_text[i],
            nee_text[i],
            qc[i],
            repr(float(ustar[i])),
        )
        for i in range(n)
    ]
    hh = csv_text(
        ["TIMESTAMP_START", "TIMESTAMP_END", "TA_F", "NEE_VUT_REF", "NEE_VUT_REF_QC", "USTAR"],
        hh_rows,
    )
    days = pd.date_range(f"{first}-01-01", f"{last}-12-31", freq="D")
    dd_rows = [(d.strftime("%Y%m%d"), f"{10 + i % 7}.5", "0.25") for i, d in enumerate(days)]
    dd = csv_text(["TIMESTAMP", "TA_F", "TA_F_QC"], dd_rows)
    records = bif_rows(site, lat, lon, offset, resolution)
    if reorder_bif:
        bif = csv_text(
            ["DATAVALUE", "GROUP_ID", "SITE_ID", "VARIABLE", "VARIABLE_GROUP"],
            [(f'"{v}"' if "," in v else v, g, site, var, grp) for g, grp, var, v in records],
        )
    else:
        bif = csv_text(
            BIF_HEADER,
            [(site, g, grp, var, f'"{v}"' if "," in v else v) for g, grp, var, v in records],
        )
    varinfo = csv_text(
        BIF_HEADER,
        [
            (site, 2, "GRP_VAR_INFO", "VAR_INFO_VARNAME", "TA_F"),
            (site, 2, "GRP_VAR_INFO", "VAR_INFO_UNIT", "deg C"),
            (site, 2, "GRP_VAR_INFO", "VAR_INFO_DEFINITION", "Air temperature"),
            (site, 2, "GRP_VAR_INFO", "VAR_INFO_HEIGHT", "2.5"),
        ],
    )
    path = root / (name or f"{tag}_{span}.zip")
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(f"{tag}_FLUXMET_{resolution}_{span}.csv", hh)
        archive.writestr(f"{tag}_FLUXMET_DD_{span}.csv", dd)
        archive.writestr(f"{tag}_FLUXMET_WW_{span}.csv", "TIMESTAMP_START\n")
        archive.writestr(f"{tag}_ERA5_HH_1981-2025_v1.3_r1.csv", "TIMESTAMP_START\n")
        archive.writestr(f"{tag}_BIF_{span}.csv", bif)
        archive.writestr(f"{tag}_BIFVARINFO_{resolution}_{span}.csv", varinfo)
        archive.writestr(f"{tag}_BIFVARINFO_DD_{span}.csv", varinfo)
        archive.writestr("README.txt", "readme")
    return path


@pytest.fixture
def source(tmp_path) -> pathlib.Path:
    """Two half-hourly sites and one hourly, 2015-2016, plus a browser duplicate."""
    root = tmp_path / "zips"
    root.mkdir()
    write_zip(root, "AR-Bal", 2015, 2016, offset=-3)
    write_zip(root, "AU-Dry", 2016, 2016, offset=9.5, lat=-15.26, lon=132.37, reorder_bif=True)
    write_zip(root, "US-Cop", 2015, 2015, offset=-7, resolution="HR", lat=38.09, lon=-109.39)
    write_zip(root, "US-Cop", 2015, 2015, name="AMF_US-Cop_FLUXNET_2015-2015_v1.3_r1 (1).zip")
    return root


def test_find_zips_one_per_site(source):
    """Duplicates and stray files are skipped; the newest release wins."""
    write_zip(source, "AR-Bal", 2015, 2016, name="AMF_AR-Bal_FLUXNET_2015-2016_v1.3_r2.zip")
    (source / "notes_FLUXNET_x.zip").write_bytes(b"")
    zips = find_zips(source)
    assert list(zips) == ["AR-Bal", "AU-Dry", "US-Cop"]
    assert zips["AR-Bal"].name.endswith("_r2.zip")
    assert " (1)" not in zips["US-Cop"].name


def test_read_bif_either_column_order(source):
    """BIF columns are found by name; private fields are dropped."""
    for site in ("AR-Bal", "AU-Dry"):
        path = find_zips(source)[site]
        with zipfile.ZipFile(path) as archive:
            name = next(n for n in archive.namelist() if "_BIF_" in n)
            meta = site_metadata(read_bif(archive.read(name)))
        assert meta["site_name"] == f"{site} site, with a comma"
        assert meta["igbp"] == "CRO"
        # The latest LOCATION group wins.
        assert meta["latitude"] != 0.0
        assert "a.person@example.org" not in meta["bif_json"]
        assert "A. Person" in meta["bif_json"]


def test_read_fluxmet_utc_and_missing():
    """Local standard time becomes UTC; -9999 and nan become NaN."""
    text = (
        "TIMESTAMP_START,TIMESTAMP_END,TA_F,NEE_VUT_REF\n"
        "201601010000,201601010030,-9999,1.5\n"
        "201601010030,201601010100,12.25,nan\n"
        "201601010100,201601010130,-9999,-9999\n"
    )
    rows = read_fluxmet(text.encode(), 9.5, daily=False)
    # Local standard time UTC+9:30; the all-missing row is dropped.
    assert list(rows["time"]) == [
        pd.Timestamp("2015-12-31 14:30"),
        pd.Timestamp("2015-12-31 15:00"),
    ]
    assert np.isnan(rows["TA_F"][0]) and rows["TA_F"][1] == 12.25
    assert np.isnan(rows["NEE_VUT_REF"][1])
    daily = read_fluxmet(b"TIMESTAMP,TA_F\n20160101,3.5\n", -3, daily=True)
    assert daily["time"][0] == pd.Timestamp("2016-01-01 03:00")


def test_missing_utc_offset(tmp_path):
    """ID-PaD's BIF has no UTC_OFFSET: its known offset is used; another site's fails."""
    (tmp_path / "zips").mkdir()
    pad = write_zip(tmp_path / "zips", "ID-PaD", 2016, 2016, offset=None, network="JPF")
    site = fluxnet._cache_site(str(pad), "ID-PaD", 0, str(tmp_path / "cache"))["site"]
    assert site["utc_offset_hours"] == 7.0
    other = write_zip(tmp_path / "zips", "XX-Abc", 2016, 2016, offset=None)
    with pytest.raises(ValueError, match="XX-Abc has no UTC_OFFSET"):
        fluxnet._cache_site(str(other), "XX-Abc", 1, str(tmp_path / "cache"))


def test_float32_exact_and_restore():
    """Six-digit values survive float32; longer ones are detected."""
    published = np.array([0.0339936, -0.825015, 518.661, 4.26667e-16, 123456.0, 0.0, np.nan])
    assert float32_exact(published)
    back = restore_decimal(published.astype("float32"))
    np.testing.assert_array_equal(back, published)
    assert not float32_exact(np.array([34.854166666666664]))
    assert not float32_exact(np.array([0.1146875]))


def test_provider_writes_years_losslessly(local_config, source, monkeypatch):
    """Two years written, then read back as published."""
    provider = FluxnetProvider(source=source, workers=1)
    assert provider.run_partition(pd.Timestamp("2015-01-01"))
    assert provider.run_partition(pd.Timestamp("2016-01-01"))
    # Again: every month is in the ledgers.
    assert not provider.missing_timesteps(pd.DatetimeIndex(["2015-01-01", "2016-01-01"]))
    assert provider.missing_timesteps(pd.DatetimeIndex(["2017-01-01"]))
    repo = provider.get_icechunk_repo()
    assert "2016-12" in multidim.ledger(repo, "hh") and "2016-12" in multidim.ledger(repo, "dd")

    # US-Cop's last local day of 2015 (UTC-7) runs into 2016 UTC.
    first_day = open_fluxnet("2016-01-01", "2016-01-02", repo=repo)
    assert set(first_day["site_id"].values) == {"AR-Bal", "AU-Dry", "US-Cop"}
    ds = open_fluxnet("2016-01-02", "2016-01-04", repo=repo)
    assert set(ds["site_id"].values) == {"AR-Bal", "AU-Dry"}
    assert (np.diff(ds["time"].values.astype("int64")) >= 0).all()
    assert ds["TA_F"].dtype == np.float32 and ds["USTAR"].dtype == np.float64
    assert ds["TA_F"].attrs["units"] == "deg C"

    # Every value as published, after the shift to UTC.
    with zipfile.ZipFile(find_zips(source)["AU-Dry"]) as archive:
        name = next(n for n in archive.namelist() if "FLUXMET_HH" in n)
        raw = read_fluxmet(archive.read(name), 9.5, daily=False)
    raw = raw[(raw["time"] >= "2016-01-02") & (raw["time"] < "2016-01-04")].reset_index(drop=True)
    au = ds.isel(observation=np.flatnonzero(ds["site_id"].values == "AU-Dry"))
    np.testing.assert_array_equal(au["time"].values, raw["time"].to_numpy())
    for column in ("TA_F", "NEE_VUT_REF", "NEE_VUT_REF_QC", "USTAR"):
        values = au[column].values
        if values.dtype == np.float32:
            values = restore_decimal(values)
        np.testing.assert_array_equal(values, raw[column].to_numpy())
    assert au["utc_offset_hours"].values[0] == 9.5

    # The hourly site, and a bounding box.
    cop = open_fluxnet("2015-06-01", "2015-06-02", bbox=(-120, 30, -100, 45), repo=repo)
    assert set(cop["site_id"].values) == {"US-Cop"}
    assert len(cop["observation"]) == 24 and set(cop["time_resolution"].values) == {"HR"}

    daily = open_fluxnet("2016-01-01", "2017-01-01", resolution="dd", sites=["AU-Dry"], repo=repo)
    # Local day 2016-01-01 began at 2015-12-31T14:30 UTC, before the window.
    assert len(daily["observation"]) == 365
    assert daily["time"].values[0] == np.datetime64("2016-01-01T14:30", "ns")
    everything = open_fluxnet("2015-01-01", "2017-01-01", resolution="dd", repo=repo)
    assert (everything["site_id"].values == "AU-Dry").sum() == 366
    assert float(daily["TA_F_QC"].values[0]) == 0.25

    # Tier Two sites are dropped unless asked for, and every row carries its tier.
    from planetary_datasets.providers.observations import fluxnet as flux_module

    monkeypatch.setattr(flux_module, "TIER2_SITES", ("AU-Dry",))
    default = open_fluxnet("2016-01-02", "2016-01-04", repo=repo)
    assert set(default["site_id"].values) == {"AR-Bal"} and set(default["data_tier"].values) == {1}
    opted = open_fluxnet("2016-01-02", "2016-01-04", repo=repo, include_tier2=True)
    assert set(opted["site_id"].values) == {"AR-Bal", "AU-Dry"}
    tiers = dict(zip(opted["site_id"].values, opted["data_tier"].values))
    assert tiers == {"AR-Bal": 1, "AU-Dry": 2}

    subset = open_fluxnet("2016-01-01", "2016-01-02", variables=["NEE_VUT_REF"], repo=repo)
    assert "TA_F" not in subset and "NEE_VUT_REF" in subset
    with pytest.raises(KeyError):
        open_fluxnet("2016-01-01", "2016-01-02", variables=["NOPE"], repo=repo)


def test_site_table_and_store_attrs(local_config, source):
    """The site table and the licence are stored with each group."""
    provider = FluxnetProvider(source=source, workers=1)
    provider.run_partition(pd.Timestamp("2015-01-01"))
    import xarray as xr

    session = provider.get_icechunk_repo().readonly_session("main")
    store = xr.open_zarr(session.store, group="hh", consolidated=False)
    assert list(store["site_id"].values) == ["AR-Bal", "AU-Dry", "US-Cop"]
    assert list(store["time_resolution"].values) == ["HH", "HH", "HR"]
    assert store["utc_offset_hours"].dtype == np.float64
    assert json.loads(str(store["measurement_heights"].values[0])) == {"TA_F": "2.5"}
    assert "CC-BY-4.0" in store.attrs["license"]


def test_years_go_in_order(local_config, source):
    """A year before one already written is refused."""
    provider = FluxnetProvider(source=source, workers=1)
    provider.run_partition(pd.Timestamp("2016-01-01"))
    with pytest.raises(ValueError, match="in order"):
        provider.run_partition(pd.Timestamp("2015-01-01"))


def test_empty_year_is_recorded(local_config, source):
    """A year no site covers is ledgered without rows."""
    provider = FluxnetProvider(source=source, workers=1)
    assert not provider.run_partition(pd.Timestamp("2010-01-01"))
    assert not provider.missing_timesteps(pd.DatetimeIndex(["2010-01-01"]))


def test_changed_source_is_refused(local_config, source):
    """A source with other sites than the store's is refused."""
    FluxnetProvider(source=source, workers=1).run_partition(pd.Timestamp("2015-01-01"))
    write_zip(source, "BE-Bra", 2016, 2016, network="ICOS", offset=1)
    with pytest.raises(SourceChangedError):
        FluxnetProvider(source=source, workers=1).run_partition(pd.Timestamp("2016-01-01"))


def test_default_source_is_data_dir(local_config):
    """Zips are read from ``<data_dir>/fluxnet`` by default."""
    provider = FluxnetProvider()
    assert provider.source_dir == local_config.data_dir / "fluxnet"
    with pytest.raises(FileNotFoundError):
        provider.zips()


def test_dagster_asset():
    """The asset is yearly, manual, and on its own concurrency key."""
    from dags.assets import fluxnet as assets

    keys = assets.YEARLY_FLUXNET.get_partition_keys()
    assert keys[0] == f"{fluxnet.FIRST_YEAR}" and keys[-1] == f"{fluxnet.LAST_YEAR}"
    assert assets.fluxnet.op.tags["dagster/concurrency_key"] == "fluxnet"

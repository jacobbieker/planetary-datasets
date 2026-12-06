"""Offline tests for the Météo-France hourly store: the bucket is replaced by fakes."""

from __future__ import annotations

import gzip
import pathlib
import shutil

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import meteofrance as mf

HEADER = "NUM_POSTE;NOM_USUEL;LAT;LON;ALTI;AAAAMMJJHH;RR1;QRR1;T;QT;GLO;QGLO;DIF;QDIF;STATUS_FXI3S"

LISTING = """<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>meteofrance</Name><KeyCount>4</KeyCount><IsTruncated>{truncated}</IsTruncated>
{token}
<Contents><Key>data/synchro_ftp/BASE/HOR/H_01_2010-2019.csv.gz</Key>
<LastModified>2026-06-24T19:10:20.000Z</LastModified><ETag>"abc123"</ETag><Size>10</Size>
</Contents>
<Contents><Key>data/synchro_ftp/BASE/HOR/H_01_latest-2025-2026.csv.gz</Key>
<LastModified>2026-12-04T06:40:25.000Z</LastModified><ETag>"def456"</ETag><Size>10</Size>
</Contents>
<Contents><Key>data/synchro_ftp/BASE/HOR/H_971_previous-2020-2024.csv.gz</Key>
<LastModified>2026-12-01T09:46:17.000Z</LastModified><ETag>"0789"</ETag><Size>10</Size>
</Contents>
<Contents><Key>data/synchro_ftp/BASE/HOR/H_descriptif_champs.csv</Key>
<LastModified>2026-12-01T09:46:17.000Z</LastModified><ETag>"1"</ETag><Size>10</Size>
</Contents>
</ListBucketResult>"""


def row(station, name, lat, hour: pd.Timestamp, t, glo=""):
    """One CSV line of the test files."""
    qglo = "9" if glo != "" else ""
    return f"{station};{name};{lat};5.669000;534;{hour:%Y%m%d%H};0.2;1;{t};1;{glo};{qglo};;;0"


def csv_file(rows) -> bytes:
    """A gzipped hourly file with the given lines."""
    return gzip.compress(("\n".join([HEADER, *rows]) + "\n").encode())


def source(name: str, etag: str = "e1") -> mf.SourceFile:
    """A listed file named like the bucket's."""
    match = mf.FILE_RE.search(name)
    return mf.SourceFile(
        key=f"{mf.HOURLY_PREFIX}{name}",
        department=match.group("dep"),
        first_year=int(match.group("first")),
        last_year=int(match.group("last")),
        etag=etag,
        last_modified="2026-01-01T00:00:00Z",
    )


def test_parse_listing():
    """The S3 listing gives the hourly files and the next page's token."""
    files, token = mf.parse_listing(
        LISTING.format(truncated="true", token="<NextContinuationToken>tok</NextContinuationToken>")
    )
    assert token == "tok"
    assert [(f.department, f.first_year, f.last_year) for f in files] == [
        ("01", 2010, 2019),
        ("01", 2025, 2026),
        ("971", 2020, 2024),
    ]
    assert files[0].etag == "abc123"
    assert files[0].cache_name == "H_01_2010-2019.abc123.parquet"
    _, token = mf.parse_listing(LISTING.format(truncated="false", token=""))
    assert token is None
    month = mf.files_for_month(files, pd.Timestamp("2026-03-01"))
    assert [f.name for f in month] == ["H_01_latest-2025-2026.csv.gz"]
    assert mf.files_for_month(files, pd.Timestamp("1950-01-01")) == []


def test_read_csv_types_and_order(tmp_path):
    """Files are typed, ordered by time and cached a row group per month."""
    hours = pd.date_range("2015-03-31T22:00", periods=4, freq="h")
    path = tmp_path / "H_01_2010-2019.csv.gz"
    path.write_bytes(
        csv_file(
            [row("01000002", "B", 46.1, h, 5.1, glo=12) for h in hours]
            + [row("01000001", "A", 46.2, h, -0.3) for h in hours]
            + ["01000001;A;46.2;5.669;534;bad;;;;;;;;;"]
        )
    )
    table = mf.read_csv(path)
    assert table.num_rows == 8
    assert str(table.schema.field("T").type) == "float"
    assert str(table.schema.field("QT").type) == "int8"
    assert str(table.schema.field("STATUS_FXI3S").type) == "int8"
    assert str(table.schema.field("NUM_POSTE").type) == "string"
    frame = table.to_pandas()
    assert frame["NUM_POSTE"].tolist()[:2] == ["01000001", "01000002"]
    assert frame["time"].is_monotonic_increasing
    assert np.float32(-0.3) in frame["T"].to_numpy()

    out = tmp_path / "x.parquet"
    mf.write_month_groups(table, out)
    import pyarrow.parquet as pq

    assert pq.ParquetFile(out).num_row_groups == 2
    april = mf.read_month(out, pd.Timestamp("2015-04-01"))
    assert april.num_rows == 4


@pytest.fixture
def bucket(tmp_path, monkeypatch):
    """Department 01 (a decade file and a newer rolling one) and 971 (another dept)."""
    june = pd.date_range("2025-06-01", "2025-06-30T23:00", freq="h")
    payloads = {
        "H_01_2020-2029.csv.gz": csv_file(
            [row("01000001", "ARBENT", 46.278167, h, 10.0) for h in june[:48]]
        ),
        # Overlaps the decade file for the first 48 h: the rolling file wins.
        "H_01_latest-2025-2026.csv.gz": csv_file(
            [row("01000001", "ARBENT", 46.278167, h, 11.5, glo=40) for h in june]
            # The station moved on the 20th: a second station row.
            + [row("01000002", "MOVED", 46.3, h, 9.0) for h in june[:470]]
            + [row("01000002", "MOVED", 46.4, h, 9.0) for h in june[470:]]
        ),
        "H_971_2020-2029.csv.gz": csv_file(
            [row("97100001", "POINTE", 16.2, h, 27.4, glo=200) for h in june[::3]]
        ),
    }
    files = [source(name) for name in payloads]
    downloads = []

    def fake_download(url, dest, **kwargs):
        name = url.rsplit("/", 1)[-1]
        downloads.append(name)
        pathlib.Path(dest).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(dest).write_bytes(payloads[name])
        return pathlib.Path(dest)

    monkeypatch.setattr(mf, "list_files", lambda *a, **k: files)
    monkeypatch.setattr(mf, "download_one", fake_download)
    return files, downloads


def test_month_round_trip(local_config, bucket):
    """A month is written once, newer files win overlaps, moves add stations."""
    files, downloads = bucket
    provider = mf.MeteoFranceHourlyProvider()
    assert provider.run_partition(pd.Timestamp("2025-06-01"))
    assert sorted(downloads) == sorted(f.name for f in files)
    # A second run is a no-op, from the ledger.
    assert not provider.run_partition(pd.Timestamp("2025-06-01"))
    assert provider.missing_timesteps([pd.Timestamp("2025-06-01")]) == []

    repo = provider.get_icechunk_repo()
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.attrs[multidim.LEDGER_ATTR] == ["2025-06"]
    assert store.attrs["license"].startswith("Etalab")
    assert store.sizes["station"] == 4
    assert store.sizes["observation"] == 720 + 720 + 240
    assert store["day_count"].values.sum() == store.sizes["observation"]
    assert store["QGLO"].dtype == np.int8
    assert store["GLO"].attrs["units"] == "J cm-2"
    assert store["QT"].attrs["flag_meanings"].startswith("no_code")

    ds = mf.open_meteofrance_hourly("2025-06-01", "2025-06-02", repo=repo)
    arbent = ds.where(ds["station_id"] == "01000001", drop=True)
    # The rolling file's values replaced the decade file's for the overlap.
    assert set(arbent["T"].values.tolist()) == {11.5}
    assert set(arbent["QGLO"].values.tolist()) == {9}
    assert ds["time"].to_index().is_monotonic_increasing
    moved = mf.open_meteofrance_hourly("2025-06-25", "2025-06-26", repo=repo)
    moved = moved.where(moved["station_id"] == "01000002", drop=True)
    assert set(np.round(moved["latitude"].values, 1).tolist()) == {46.4}

    tropics = mf.open_meteofrance_hourly(
        "2025-06-01", "2025-07-01", variables=["GLO"], bbox=(5, 16, 6, 17), repo=repo
    )
    assert set(tropics.data_vars) >= {"GLO", "QGLO", "time", "station_id"}
    assert "T" not in tropics
    assert tropics.sizes["observation"] == 240
    assert float(tropics["GLO"].max()) == 200.0


def test_second_month_reuses_stations_and_cache(local_config, bucket, monkeypatch):
    """Known stations are reused; a changed upstream file is fetched again."""
    files, downloads = bucket
    provider = mf.MeteoFranceHourlyProvider(departments=["01"])
    july = pd.date_range("2025-07-01", periods=24, freq="h")
    provider.run_partition(pd.Timestamp("2025-06-01"))
    assert len(downloads) == 2
    # The rolling file changed upstream: a new etag, downloaded again, old cache removed.
    payload = csv_file([row("01000001", "ARBENT", 46.278167, h, 12.0) for h in july])
    new = source("H_01_latest-2025-2026.csv.gz", etag="e2")
    monkeypatch.setattr(mf, "list_files", lambda *a, **k: [files[0], new])

    def fake_download(url, dest, **kwargs):
        downloads.append(url)
        pathlib.Path(dest).write_bytes(payload)
        return pathlib.Path(dest)

    monkeypatch.setattr(mf, "download_one", fake_download)
    provider = mf.MeteoFranceHourlyProvider(departments=["01"])
    assert provider.run_partition(pd.Timestamp("2025-07-01"))
    cached = sorted(p.name for p in provider.cache_dir.glob("H_01_latest*.parquet"))
    assert cached == ["H_01_latest-2025-2026.e2.parquet"]
    store = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert store.sizes["station"] == 3  # ARBENT reused; nothing new
    assert store.attrs[multidim.LEDGER_ATTR] == ["2025-06", "2025-07"]


def test_unsettled_and_empty_months(local_config, bucket):
    """Unsettled months wait; empty months are ledgered once the store exists."""
    provider = mf.MeteoFranceHourlyProvider()
    assert mf.settled(pd.Timestamp("2026-10-01"), now=pd.Timestamp("2026-11-06"))
    assert not mf.settled(pd.Timestamp("2026-10-01"), now=pd.Timestamp("2026-11-04"))
    future = pd.Timestamp.now().normalize().replace(day=1)
    assert provider.fetch(future) == []
    assert provider.fetch(pd.Timestamp("1950-01-01")) == [mf.EMPTY_SOURCE]
    # Empty before the store exists: nothing recorded; after, recorded.
    assert not provider.run_partition(pd.Timestamp("1950-01-01"))
    provider.run_partition(pd.Timestamp("2025-06-01"))
    assert not provider.run_partition(pd.Timestamp("1950-01-01"))
    assert "1950-01" in multidim.ledger(provider.get_icechunk_repo())


def test_unknown_columns_kept(local_config, tmp_path, monkeypatch):
    """A column added upstream is stored too, named as published."""
    hours = pd.date_range("2025-06-01", periods=3, freq="h")
    lines = ["NUM_POSTE;NOM_USUEL;LAT;LON;ALTI;AAAAMMJJHH;NEWVAR;QNEWVAR"] + [
        f"01000001;A;46.0;5.0;100;{h:%Y%m%d%H};1.5;0" for h in hours
    ]
    path = tmp_path / "src.csv.gz"
    path.write_bytes(gzip.compress("\n".join(lines).encode()))
    monkeypatch.setattr(mf, "list_files", lambda *a, **k: [source("H_01_2020-2029.csv.gz")])
    monkeypatch.setattr(
        mf, "download_one", lambda url, dest, **k: pathlib.Path(shutil.copy(path, dest))
    )
    provider = mf.MeteoFranceHourlyProvider()
    assert provider.run_partition(pd.Timestamp("2025-06-01"))
    store = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert store["NEWVAR"].values.tolist() == [1.5] * 3
    assert store["QNEWVAR"].values.tolist() == [0] * 3


def _write_month(provider, directory, stations, month):
    """Process and write two hours of ``month`` at ``stations`` (id: name)."""
    hours = pd.date_range(month, periods=2, freq="h")
    path = directory / f"H_01_{month[:7]}.csv.gz"
    path.write_bytes(
        csv_file([row(s, name, 46.0, h, 5.0) for h in hours for s, name in stations.items()])
    )
    cached = path.with_suffix(".parquet")
    mf.write_month_groups(mf.read_csv(path), cached)
    processed = provider.process([str(cached)], pd.Timestamp(month))
    return provider.write_to_icechunk(provider.get_icechunk_repo(), processed)


def _station_table(provider):
    store = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    return store["station_name"].values.tolist(), store["station_index"].values


def test_long_station_name_after_first_month(local_config, tmp_path):
    """A name longer than any of the first month's is stored whole, and matched again."""
    provider = mf.MeteoFranceHourlyProvider()
    stations = {"01000001": "LA ROCHELLE", "01000002": "LONS - ECOLE NORMALE"}
    assert _write_month(provider, tmp_path, {"01000001": "LA ROCHELLE"}, "1808-08-01")
    for month in ("1808-10-01", "1808-12-01"):
        assert _write_month(provider, tmp_path, stations, month)
    names, index = _station_table(provider)
    assert names == list(stations.values())
    assert index.tolist() == [0] * 2 + [0, 1] * 4


def test_names_cut_by_a_fixed_width_store(local_config, tmp_path, monkeypatch):
    """A store whose fixed-width names cut a station's short is repaired, and grows again.

    Stores first written before the station strings were variable-length hold them at the
    first month's widest. A longer name was cut to it, matched no stored row the next
    month and was added again; the duplicate rows then failed every later month.
    """
    provider = mf.MeteoFranceHourlyProvider()
    to_dataset = mf.to_dataset

    def old_to_dataset(*args):
        ds = to_dataset(*args)
        return ds.assign({c: ds[c].astype(str) for c in ("station_id", "station_name")})

    stations = {"01000001": "LA ROCHELLE", "01000002": "LONS - ECOLE NORMALE"}
    with monkeypatch.context() as patch:
        patch.setattr(mf, "to_dataset", old_to_dataset)
        patch.setattr(mf, "fit_station_strings", lambda *args: None)
        assert _write_month(provider, tmp_path, {"01000001": "LA ROCHELLE"}, "1808-08-01")
        assert _write_month(provider, tmp_path, stations, "1808-10-01")
        assert _write_month(provider, tmp_path, stations, "1808-12-01")
    names, _ = _station_table(provider)
    assert names == ["LA ROCHELLE", "LONS - ECOL", "LONS - ECOL"]

    assert _write_month(provider, tmp_path, stations, "1809-01-01")
    names, index = _station_table(provider)
    assert names == ["LA ROCHELLE", *["LONS - ECOLE NORMALE"] * 2]
    assert index[-4:].tolist() == [0, 1] * 2
    more = {**stations, "01000003": "A MUCH LONGER STATION NAME"}
    assert _write_month(provider, tmp_path, more, "1809-02-01")
    names, index = _station_table(provider)
    assert names[3:] == ["A MUCH LONGER STATION NAME"]
    assert index[-6:].tolist() == [0, 1, 3] * 2

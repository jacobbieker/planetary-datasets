"""SOCAT: header parsing, the year cache, and a release written into a local store."""

import io
import pathlib
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import socat

CRUISE_TABLE = [
    "\t".join(
        [
            "Expocode",
            "version",
            "Dataset Name",
            "Platform Name",
            "PI(s)",
            "Data Source DOI",
            "Data Source Reference",
            "Westmost Longitude",
            "Eastmost Longitude",
            "Southmost Latitude",
            "Northmost Latitude",
            "Start Time",
            "End Time",
            "QC Flag",
            "Additional Metadata Document(s)",
        ]
    ),
    "06AQ19911114\t2.0N\tANT IX/1\tPolarstern\tBakker, D.\tN/A\tN/A\t4.85W\t2.82W\t47.74N"
    "\t49.83N\t1991-11-14\t1991-12-08\tA\t06AQ19911114/meta.pdf",
    "316420200331\t2026.0N\tN/A\tCrimp2_158W_21N\tSutton, A.\tN/A\tN/A\t\t\t\t\t\t\tC"
    "\t316420200331/PI_OME.pdf; 316420200331/PI_OME.xml",
    "ZZ9920070416\t2.0N\tWECO\tWECO Timeseries\tKitidis, V.\t10.1/x\thttps://x\t179.50E"
    "\t179.50W\t10.00S\t5.00S\t1991-12-31\t1992-01-01\tD\tZZ9920070416/weco.doc",
]

HEADER = [
    "SOCAT data report created: 2026-06-02 13:48 +0000",
    "DOI of the entire SOCAT collection: 10.25921/8dba-fr90",
    "    or see: https://doi.org/10.25921/8dba-fr90",
    "SOCAT data for the following data sets:",
    *CRUISE_TABLE,
    "Note for data set(s): 06AQ19911114, ZZ9920070416    Observation times were not "
    "provided to a resolution of hours;",
    "    the hours, minutes, and seconds given are artificially generated values",
    "",
    "Explanation of data columns:",
    "Expocode: unique identifier for the data set from which this data was obtained",
    "",
    "Missing values are indicated by 'NaN'",
    "",
]

DATA_HEADER = "\t".join(socat.DATA_COLUMNS)


def _row(code, when, lon, lat, fco2, sal="34.953", ss="03.", src="4", version="2.0N"):
    t = pd.Timestamp(when)
    values = [
        code,
        version,
        "N/A",
        "A",
        f"{t.year}",
        f"{t.month:02d}",
        f"{t.day:02d}",
        f"{t.hour:02d}",
        f"{t.minute:02d}",
        ss,
        lon,
        lat,
        "NaN",  # sample_depth
        sal,
        "16.083",  # SST
        "NaN",  # Tequ
        "1023.900",  # PPPP
        "1024.100",  # Pequ
        "34.985",  # WOA_SSS
        "1020.800",  # NCEP_SLP
        "73.",  # ETOPO2
        "80.",  # dist_to_land
        "400.825",  # GVCO2
        "NaN",
        "NaN",
        "NaN",
        "478.921",
        "NaN",
        "481.481",
        fco2,
        src,
        "2",
    ]
    assert len(values) == len(socat.DATA_COLUMNS)
    return "\t".join(values)


# Sorted by data set, not time, as the release is; two years and a midnight crossing.
ROWS = [
    _row("06AQ19911114", "1991-11-14 23:59", "357.18488", "49.82797", "477.196", ss="59.5"),
    _row("06AQ19911114", "1991-11-15 00:00", "357.18456", "49.82757", "476.791"),
    _row("06AQ19911114", "1992-01-02 10:00", "356.10000", "48.00000", "98765.432"),
    _row("ZZ9920070416", "1991-11-14 12:00", "179.80000", "-6.50000", "350.000", sal="NaN"),
    _row("ZZ9920070416", "1992-01-01 00:00", "180.20000", "-7.00000", "351.250", src="1"),
]


def release_text(rows=ROWS) -> str:
    return "\n".join([*HEADER, DATA_HEADER, *rows]) + "\n"


def write_release(directory: pathlib.Path, rows=ROWS) -> pathlib.Path:
    path = directory / "SOCATv2026.tsv.zip"
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("SOCATv2026.tsv", release_text(rows))
    return path


def test_header_gives_the_data_set_table_and_its_notes():
    stream = io.StringIO(release_text())
    cruises, columns = socat.read_header(stream)
    assert tuple(columns) == socat.DATA_COLUMNS
    assert stream.readline().startswith("06AQ19911114\t2.0N")
    assert list(cruises["expocode"]) == ["06AQ19911114", "316420200331", "ZZ9920070416"]
    first = cruises.iloc[0]
    assert first["west_longitude"] == -4.85 and first["north_latitude"] == 49.83
    assert first["start_date"] == pd.Timestamp("1991-11-14")
    assert first["note"].startswith("Observation times were not provided")
    assert first["note"].endswith("artificially generated values")
    blank = cruises.iloc[1]
    assert np.isnan(blank["west_longitude"]) and pd.isna(blank["start_date"])
    assert blank["note"] == "" and blank["dataset_name"] == "N/A"
    assert cruises.iloc[2]["east_longitude"] == -179.5
    assert cruises.iloc[2]["south_latitude"] == -10.0
    assert cruises.iloc[2]["note"] == first["note"]


def test_unexpected_data_columns_are_refused():
    text = "\n".join([*HEADER, DATA_HEADER.replace("fCO2rec_flag", "flag"), ROWS[0]])
    with pytest.raises(ValueError, match="unexpected data columns"):
        socat.read_header(io.StringIO(text))


def test_times_keep_fractional_seconds():
    frame = pd.DataFrame(
        {"yr": [1991, 2024], "mon": [11, 2], "day": [14, 29], "hh": [23, 0], "mm": [59, 0]}
    )
    frame["ss"] = [59.5, 0.0]
    assert list(socat.times(frame)) == [
        np.datetime64("1991-11-14T23:59:59.5", "ns"),
        np.datetime64("2024-02-29T00:00:00", "ns"),
    ]


def test_float32_only_where_it_reproduces_the_published_decimals():
    small = np.array([34.953, 1023.9, 400.825, np.nan, 8191.999])
    assert socat.float32_if_exact(small).dtype == np.float32
    np.testing.assert_array_equal(np.round(socat.float32_if_exact(small).astype("f8"), 3), small)
    large = np.array([34.953, 98765.432])
    assert socat.float32_if_exact(large).dtype == np.float64


def test_in_bbox_handles_both_longitude_ranges_and_the_antimeridian():
    lon = np.array([357.0, -3.0, 179.8, 180.2, 10.0])
    lat = np.zeros(5)
    assert list(socat.in_bbox(lon, lat, (-5, -1, 0, 1))) == [True, True, False, False, False]
    assert list(socat.in_bbox(lon, lat, (179, -1, -179, 1))) == [False, False, True, True, False]
    assert socat.in_bbox(lon, lat, (-180, -90, 180, 90)).all()


def test_a_release_is_written_year_by_year_and_read_back(local_config, tmp_path):
    source = write_release(tmp_path)
    provider = socat.SocatProvider(config=local_config, source=source)
    years = pd.date_range("1990", "1993", freq="YS")
    # 1990 comes before the store exists and is not recorded; a rerun records it.
    assert provider.run_range(years) == 2
    assert provider.run_range(years) == 0
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"1990", "1991", "1992", "1993"}

    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert ds.sizes["observation"] == len(ROWS)
    assert ds.sizes["cruise"] == 3
    assert ds.attrs["license"].startswith("CC BY 4.0")
    assert list(ds["expocode"].values) == ["06AQ19911114", "316420200331", "ZZ9920070416"]
    # Ordered by time within each year; the day index points at each day's rows.
    times = ds["time"].values
    assert (np.diff(times[:3]) > np.timedelta64(0, "ns")).all()
    assert list(ds["day_count"].values) == [2, 1, 1, 1]
    assert ds["longitude"].dtype == np.float64
    # 1992 holds 98765.432, which float32 cannot reproduce; 1991 was stored as float32
    # and widened.
    assert ds["fco2_recomputed"].dtype == np.float64
    assert ds["salinity"].dtype == np.float32

    out = socat.open_socat("1991-11-14", "1991-11-15", repo=repo)
    assert list(out["expocode"].values) == ["ZZ9920070416", "06AQ19911114"]
    assert out["time"].values[1] == np.datetime64("1991-11-14T23:59:59.5", "ns")
    # Widened from float32: rounding recovers the published three decimals.
    np.testing.assert_array_equal(np.round(out["fco2_recomputed"].values, 3), [350.0, 477.196])
    assert np.isnan(out["salinity"].values[0])
    assert out["longitude"].values[1] == 357.18488
    assert list(out["qc_flag"].values) == ["D", "A"]
    assert list(out["fco2_recomputed_flag"].values) == [2, 2]

    west = socat.open_socat("1991-01-01", "1993-01-01", bbox=(-10, 40, 0, 60), repo=repo)
    assert len(west["time"]) == 3
    dateline = socat.open_socat("1991-01-01", "1993-01-01", bbox=(179, -10, -179, 0), repo=repo)
    np.testing.assert_array_equal(dateline["fco2_recomputed"].values, [350.0, 351.25])
    assert list(dateline["fco2_recomputed_source"].values) == [4, 1]


def test_rows_of_an_unlisted_data_set_are_refused(local_config, tmp_path):
    rows = [*ROWS, _row("XXXX20000101", "1991-05-01", "10.0", "10.0", "300.000")]
    provider = socat.SocatProvider(config=local_config, source=write_release(tmp_path, rows))
    with pytest.raises(ValueError, match="missing from the header"):
        provider.run_partition(pd.Timestamp("1991-01-01"))


def test_a_download_of_the_wrong_size_is_discarded(local_config, monkeypatch):
    def fake_download(url, dest, **kwargs):
        pathlib.Path(dest).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(dest).write_bytes(b"truncated")
        return pathlib.Path(dest)

    monkeypatch.setattr(socat, "download_one", fake_download)
    provider = socat.SocatProvider(config=local_config)
    with pytest.raises(RuntimeError, match="not 1411801422"):
        provider.archive()
    assert not list((local_config.data_dir / "socat").rglob("*.zip*"))


def test_the_release_is_a_manual_yearly_dagster_asset():
    import dagster as dg

    from dags.assets import socat as socat_assets
    from dags.factory import SCHEDULE_TAG

    assets = dg.load_assets_from_modules([socat_assets])
    (asset,) = assets
    assert asset.key.path == ["observation", "socat"]
    spec = next(iter(asset.specs))
    assert spec.tags[SCHEDULE_TAG] == "manual"
    keys = asset.partitions_def.get_partition_keys()
    assert keys[0] == "1957" and keys[-1] == "2026"
    dg.Definitions(assets=assets)

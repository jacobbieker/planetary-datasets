"""GLODAP: column naming, times, the year cache, and a file written into a local store."""

import pathlib
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import glodap

M = glodap.MISSING


def _sample(cruise, expocode, station, cast, when, pressure, oxygen, **extra):
    """One file row: everything missing except what is given."""
    t = pd.Timestamp(when)
    row = {c: M for c in glodap.COLUMNS}
    row.update({c: 9 for c in glodap.FLAG_COLUMNS})
    row.update({c: 0 for c in glodap.QC_COLUMNS})
    row.update(
        G2expocode=expocode,
        G2cruise=cruise,
        G2doi=f"https://doi.org/10.1/{expocode}",
        G2station=station,
        G2region=1,
        G2cast=cast,
        G2year=t.year,
        G2month=t.month,
        G2day=t.day,
        G2hour=t.hour,
        G2minute=t.minute,
        G2latitude=-62.83,
        G2longitude=-1.247,
        G2bottomdepth=5338,
        G2bottle=21,
        G2pressure=pressure,
        G2depth=pressure,
        G2oxygen=oxygen,
        G2oxygenf=2 if oxygen != M else 9,
        G2oxygenqc=1,
    )
    row.update(extra)
    return row


# File order is by cruise; casts split over two years and a midnight.
SAMPLES = [
    _sample(2, "06AQ19860627", 259.0, 1, "1986-07-21 00:00", 81.0, 301.73, G2pressure=81.0),
    _sample(2, "06AQ19860627", 259.0, 1, "1986-07-21 00:00", 11.0, 330.123456789012),
    _sample(2, "06AQ19860627", 12.5, M, "1986-07-21 06:30", 5.0, M, G2hour=M, G2minute=M),
    _sample(7, "06MT19920510", 3.0, 2, "1992-05-10 13:00", 100.0, 250.0, G2minute=M),
    _sample(7, "06MT19920510", 3.0, 2, "1992-05-10 13:00", 50.0, 260.0, G2longitude=215.725),
    _sample(1, "06AQ19840719", 1.0, 1, "1986-07-20 23:00", 20.0, 280.0, G2oxygenqc=M),
]


def write_file(directory: pathlib.Path, samples=SAMPLES) -> pathlib.Path:
    frame = pd.DataFrame(samples, columns=list(glodap.COLUMNS))
    path = directory / glodap.ARCHIVE
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(path.name[: -len(".zip")], frame.to_csv(index=False))
    return path


def test_columns_are_named_without_prefix_and_with_spelled_out_suffixes():
    assert glodap.stored_name("G2oxygenf") == "oxygen_flag"
    assert glodap.stored_name("G2oxygenqc") == "oxygen_qc"
    assert glodap.stored_name("G2phtsqc") == "phts_qc"
    assert glodap.stored_name("G2c14err") == "c14_error"
    assert glodap.stored_name("G2hef") == "he_flag"
    assert glodap.stored_name("G2fco2temp") == "fco2temp"
    assert "G2expocode" not in glodap.VALUE_COLUMNS
    assert len(glodap.FLAG_COLUMNS) == 29 and len(glodap.QC_COLUMNS) == 14
    names = glodap.OBSERVATION_COLUMNS
    assert len(names) == len(set(names))


def test_missing_hour_or_minute_is_flagged():
    frame = pd.DataFrame(
        {
            "G2year": [1986.0, 1986.0, 1986.0],
            "G2month": [7.0, 7.0, 7.0],
            "G2day": [21.0, 21.0, 21.0],
            "G2hour": [14.0, 14.0, M],
            "G2minute": [46.0, M, 30.0],
        }
    )
    stamps, flags = glodap.times(frame)
    assert list(stamps) == [
        np.datetime64("1986-07-21T14:46", "ns"),
        np.datetime64("1986-07-21T14:00", "ns"),
        np.datetime64("1986-07-21T00:00", "ns"),
    ]
    assert list(flags) == [0, 1, 2]


def test_unexpected_columns_are_refused(tmp_path):
    path = tmp_path / "x.csv"
    path.write_text("G2expocode,G2cruise\n06AQ,1\n")
    with pytest.raises(ValueError, match="unexpected columns"):
        next(glodap.read_chunks(path))


def test_a_file_is_written_year_by_year_and_read_back(local_config, tmp_path):
    provider = glodap.GlodapProvider(config=local_config, source=write_file(tmp_path))
    years = pd.date_range("1985", "1992", freq="YS")
    assert provider.run_range(years) == 2
    assert provider.run_range(years) == 0
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {f"{y}" for y in range(1985, 1993)}

    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert ds.sizes["observation"] == len(SAMPLES)
    assert list(ds["cruise_number"].values) == [1, 2, 7]
    assert list(ds["expocode"].values) == ["06AQ19840719", "06AQ19860627", "06MT19920510"]
    assert ds.attrs["license"].startswith("CC BY 4.0")
    assert ds["oxygen"].attrs["units"] == "umol kg-1"
    assert ds["oxygen_flag"].dtype == np.int8

    out = glodap.open_glodap("1986-01-01", "1987-01-01", repo=repo)
    # By day, then cruise, station, cast and pressure: a cast reads top-down.
    assert list(out["expocode"].values) == ["06AQ19840719", *["06AQ19860627"] * 3]
    assert list(out["station"].values) == [1.0, 12.5, 259.0, 259.0]
    assert list(out["pressure"].values) == [20.0, 5.0, 11.0, 81.0]
    np.testing.assert_array_equal(out["oxygen"].values, [280.0, np.nan, 330.123456789012, 301.73])
    assert list(out["oxygen_flag"].values) == [2, 9, 2, 2]
    # Filled integers decode to NaN where the file had -9999.
    assert np.isnan(out["oxygen_qc"].values[0]) and out["oxygen_qc"].values[1] == 1
    assert np.isnan(out["cast"].values[1])
    assert list(out["time_flag"].values) == [0, 2, 0, 0]
    assert out["time"].values[1] == np.datetime64("1986-07-21T00:00", "ns")

    later = glodap.open_glodap("1992-05-10", "1992-05-11", variables=["oxygen"], repo=repo)
    assert list(later["pressure"].values) == [50.0, 100.0]
    assert list(later["time_flag"].values) == [0, 1]
    assert "talk" not in later
    dateline = glodap.open_glodap("1992-01-01", "1993-01-01", bbox=(-150, -90, -140, 90), repo=repo)
    assert list(dateline["longitude"].values) == [215.725]


def test_a_download_with_the_wrong_md5_is_discarded(local_config, monkeypatch):
    def fake_download(url, dest, **kwargs):
        pathlib.Path(dest).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(dest).write_bytes(b"not the release")
        return pathlib.Path(dest)

    monkeypatch.setattr(glodap, "download_one", fake_download)
    provider = glodap.GlodapProvider(config=local_config)
    with pytest.raises(RuntimeError, match="md5"):
        provider.archive()
    assert not list((local_config.data_dir / "glodap").rglob("*.zip*"))


def test_the_release_is_a_manual_yearly_dagster_asset():
    import dagster as dg

    from dags.assets import glodap as glodap_assets
    from dags.factory import SCHEDULE_TAG

    (asset,) = dg.load_assets_from_modules([glodap_assets])
    assert asset.key.path == ["observation", "glodap"]
    assert next(iter(asset.specs)).tags[SCHEDULE_TAG] == "manual"
    keys = asset.partitions_def.get_partition_keys()
    assert keys[0] == "1972" and keys[-1] == "2021"
    dg.Definitions(assets=[asset])

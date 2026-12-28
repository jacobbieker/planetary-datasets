"""Offline tests for the IBTrACS provider. No network: a synthetic CSV stands in."""

# ruff: noqa: E501
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
from helpers import read_store

from planetary_datasets.providers.observations import ibtracs

HEADER = (
    "SID,SEASON,NUMBER,BASIN,SUBBASIN,NAME,ISO_TIME,NATURE,LAT,LON,WMO_WIND,WMO_PRES,"
    "WMO_AGENCY,TRACK_TYPE,USA_LAT,USA_LON,USA_WIND,USA_R34_NE,TOKYO_GRADE,HKO_CAT"
)
UNITS = " ,Year, , , , , , ,degrees_north,degrees_east,kts,mb, , ,degrees_north,degrees_east,kts,nmile,1, "
ROWS = [
    "1999365N10150,2000,3,WP,MM,UNNAMED,1999-12-31 21:00:00,TS,10.0,150.0,35,1000,tokyo,main,10.1,150.2,40,60,3,TS",
    "1999365N10150,2000,3,WP,MM,UNNAMED,2000-01-01 00:00:00,TS,10.3,149.5, , ,,main,10.4,149.6,45, ,,",
    "2000001S12100,2000,1,SI,MM,ALPHA,2000-01-01 00:00:00,TS,-12.0,100.0,30,1005,bom,main, , , , , ,",
    "2000001S12100,2000,1,SI,MM,ALPHA,2000-01-01 06:00:00,TS,-12.5,99.4,30,1004,bom,spur-split, , , , , ,",
]


@pytest.fixture
def csv_path(tmp_path):
    """A four-row IBTrACS-shaped CSV with a units row."""
    path = tmp_path / "ibtracs.test.csv"
    path.write_text("\n".join([HEADER, UNITS, *ROWS]) + "\n")
    return path


def test_read_types_and_units(csv_path):
    """Text, integer and float columns, blanks and units are read as stated."""
    rows, units = ibtracs.read_ibtracs_csv(csv_path)
    assert len(rows) == 4
    assert rows["time"].iloc[0] == pd.Timestamp("1999-12-31 21:00")
    assert rows["season"].dtype == "int16"
    assert rows["lat"].dtype == "float64"
    assert rows["usa_wind"].dtype == "float32"
    assert np.isnan(rows["wmo_wind"].iloc[1])
    assert rows["wmo_agency"].iloc[1] == ""
    assert rows["sid"].iloc[0] == "1999365N10150"
    assert units["wmo_wind"] == "kts"
    assert units["usa_r34_ne"] == "nmile"
    assert "name" not in units


def test_dataset_sorted_with_units_and_licence(csv_path):
    """Rows are sorted by time then sid and the licence is recorded."""
    rows, units = ibtracs.read_ibtracs_csv(csv_path)
    ds = ibtracs.ibtracs_to_dataset(rows, units)
    assert list(ds["sid"].values) == [
        "1999365N10150",
        "1999365N10150",
        "2000001S12100",
        "2000001S12100",
    ]
    assert np.all(np.diff(ds["time"].values.astype("int64")) >= 0)
    assert ds["wmo_wind"].attrs["units"] == "kts"
    assert "open access" in ds.attrs["license"]
    assert ds["sid"].dtype.kind == "U"


def test_provider_year_partitions(csv_path, local_config):
    """Years are written once each and empty years are skipped."""
    provider = ibtracs.IBTrACSProvider(url=str(csv_path), cache_dir=csv_path.parent / "cache")
    assert provider.store_prefix == "bkr/obs/tc/ibtracs_all.icechunk"
    assert provider.run_partition(pd.Timestamp("1999-01-01"))
    assert provider.run_partition(pd.Timestamp("2000-01-01"))
    # Years with no track points are nothing to do, and a stored year is not rewritten.
    assert not provider.run_partition(pd.Timestamp("1850-01-01"))
    assert not provider.run_partition(pd.Timestamp("2000-01-01"))
    store = read_store(provider).load()
    assert store.sizes["time"] == 4
    storm = store.where(store["sid"] == "2000001S12100", drop=True)
    assert storm.sizes["time"] == 2
    np.testing.assert_allclose(storm["lon"].values, [100.0, 99.4], rtol=1e-6)
    assert set(store["track_type"].values) == {"main", "spur-split"}


def test_chunked_read_matches_whole_read(csv_path, monkeypatch):
    whole, whole_units = ibtracs.read_ibtracs_csv(csv_path)
    monkeypatch.setattr(ibtracs, "CHUNK_ROWS", 1)
    chunked, chunked_units = ibtracs.read_ibtracs_csv(csv_path)
    assert chunked_units == whole_units
    assert chunked.equals(whole)

"""Offline tests for the TC PRIMED index provider. The S3 listing is synthesised."""

from __future__ import annotations

import pandas as pd
from helpers import read_store

from planetary_datasets.providers import tcprimed as tp

P = "v01r01/{p}/2020/AL/13/TCPRIMED_v01r01-{p}_AL132020_"
LISTING = [
    {"key": P.format(p="final") + "AMSR2_GCOMW1_043930_20200820051436.nc", "size": 14},
    {"key": P.format(p="preliminary") + "AMSR2_GCOMW1_043930_20200820051436.nc", "size": 15},
    {"key": P.format(p="final") + "GMI_GPM_036907_20201231235900.nc", "size": 20},
    {"key": P.format(p="final") + "env_s20200820000000_e20200829060000.nc", "size": 300},
    {"key": P.format(p="final") + "SSMIS_F16_086890_20210101000100.nc", "size": 12},
    {"key": "v01r01/final/2020/AL/13/README.txt", "size": 1},
]


def test_parse_overpass_and_environment():
    """File names parse into storm, sensor, orbit and time."""
    row = tp.parse_key(LISTING[0]["key"], 14)
    assert (row["basin"], row["cyclone_number"], row["season"]) == ("AL", 13, 2020)
    assert (row["instrument"], row["platform"], row["orbit"]) == ("AMSR2", "GCOMW1", 43930)
    assert row["time"] == pd.Timestamp("2020-08-20T05:14:36")
    env = tp.parse_key(LISTING[3]["key"], 300)
    assert env["kind"] == "environment" and env["end_time"] == pd.Timestamp("2020-08-29T06:00")
    assert tp.parse_key(LISTING[5]["key"]) is None


def test_final_wins_over_preliminary():
    """A file in both products is indexed once, from final."""
    df = tp.build_index(LISTING)
    assert len(df) == 4
    assert (df["product"] == "preliminary").sum() == 0
    assert df["time"].is_monotonic_increasing


def test_provider_writes_year_and_clips(local_config, monkeypatch):
    """A year partition writes its own rows and skips a second run."""
    monkeypatch.setattr(tp, "list_year", lambda y: LISTING if y == 2020 else [])
    provider = tp.TCPrimedIndexProvider()
    assert provider.run_partition(pd.Timestamp("2020-01-01"))
    ds = read_store(provider.get_icechunk_repo())
    assert ds.sizes["time"] == 3
    assert set(ds["instrument"].values) == {"AMSR2", "GMI", ""}
    assert str(ds["uri"].values[0]).startswith("s3://noaa-nesdis-tcprimed-pds/v01r01/final/")
    assert "No constraints" in ds.attrs["license"]
    assert not provider.missing_timesteps([pd.Timestamp("2020-01-01")])
    assert provider.run_partition(pd.Timestamp("2021-01-01"))
    assert read_store(provider.get_icechunk_repo()).sizes["time"] == 4

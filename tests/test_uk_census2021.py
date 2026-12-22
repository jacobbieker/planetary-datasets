"""Offline tests for the Census 2021 bulk-table provider."""

import zipfile

import pandas as pd
import pytest

from planetary_datasets.providers.demographics import uk_census2021 as census


def _zip(tmp_path, table, topic, cats, quoted=False):
    path = tmp_path / f"census2021-{table}.zip"
    header = ["date", "geography", "geography code"] + [f"{topic}: {c}" for c in cats]
    if quoted:
        header = [f'"{h}; measures: Value"' if i > 2 else h for i, h in enumerate(header)]
    with zipfile.ZipFile(path, "w") as zf:
        for i, level in enumerate(census.LEVELS):
            name = "ulta" if (level == "utla" and quoted) else level
            rows = [
                f"2021,Area {level},{level.upper()}1,"
                + ",".join(str(10 * (i + 1) + j) for j in range(len(cats)))
            ]
            zf.writestr(
                f"census2021-{table}-{name}.csv", "\n".join([",".join(header), *rows]) + "\n"
            )
    return str(path)


@pytest.fixture
def zips(tmp_path):
    out = {}
    for table, topic in census.TABLES.items():
        out[table] = _zip(
            tmp_path,
            table,
            topic,
            ["Total: All households", "Mains gas only"],
            quoted=table == "ts017",
        )
    return out


def test_slug_strips_measure_and_topic():
    assert (
        census.slug("Type of central heating in household: Mains gas only", "ts046")
        == "ts046_mains_gas_only"
    )
    assert (
        census.slug("Household size: Total: All household spaces; measures: Value", "ts017")
        == "ts017_total_all_household_spaces"
    )


def test_to_dataset_merges_levels_and_tables(zips):
    ds = census.to_dataset(zips)
    assert ds.sizes["time"] == len(census.LEVELS)
    assert set(ds["area_level"].values.tolist()) == set(census.LEVELS)
    assert ds["ts046_mains_gas_only"].values[0] == 11.0
    assert ds["ts054_total_all_households"].dtype == "float64"
    assert (
        "Open Government Licence" in ds.attrs["license"]
        and "Office for National Statistics" in ds.attrs["attribution"]
    )
    assert str(ds["time"].values[0])[:10] == "2021-03-21"


def test_roundtrip(local_config, zips, monkeypatch):
    provider = census.UKCensus2021Provider()
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: list(zips.values()))
    assert provider.run_partition(pd.Timestamp("2021-01-01"), check_present=False)
    assert provider.missing_timesteps([pd.Timestamp("2021-01-01")]) == []


def test_fetch_other_year_is_noop():
    assert census.UKCensus2021Provider().fetch(pd.Timestamp("2022-01-01")) == []

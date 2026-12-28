"""Offline tests for the EIA-860 snapshot provider."""

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.energy import eia860


def _table(months):
    rows = []
    for month, cap_b in months:
        for gen, cap in (("1", 10.0), ("2", cap_b)):
            rows.append({c: None for c in eia860.COLUMNS})
            rows[-1].update(
                report_date=pd.Timestamp(month), plant_id_eia=7, generator_id=gen,
                plant_name_eia="Plant", capacity_mw=cap, latitude=40.0, longitude=-100.0,
                operational_status="existing", technology_description="Onshore Wind Turbine",
                generator_operating_date=pd.Timestamp("2015-06-01"), data_maturity="final",
                distributed_generation=False, utility_id_eia=3, turbines_num=4,
            )  # fmt: skip
    return pd.DataFrame(rows)


@pytest.fixture
def parquet(tmp_path):
    path = tmp_path / "out_eia__monthly_generators.parquet"
    df = _table(
        [("2024-01-01", 5.0), ("2024-02-01", 5.0), ("2024-03-01", 6.0), ("2024-04-01", 6.0)]
    )
    df["generator_retirement_date"] = pd.NaT
    df.to_parquet(path)
    (tmp_path / "version.txt").write_text("2026.11.1")
    return path


def test_snapshot_months_only_january_and_changes(parquet):
    assert eia860.snapshot_months(str(parquet)) == {
        pd.Timestamp("2024-01-01"),
        pd.Timestamp("2024-03-01"),
    }


def test_to_dataset_values(parquet):
    df = pd.read_parquet(parquet)
    ds = eia860.to_dataset(df[df.report_date == "2024-03-01"], "v")
    assert ds.sizes["time"] == 2 and ds["capacity_mw"].values.tolist() == [10.0, 6.0]
    assert ds["generator_operating_date"].values[0] == np.datetime64("2015-06-01")
    assert np.isnat(ds["generator_retirement_date"].values[0])
    assert ds["distributed_generation"].values[0] == 0
    assert "CC-BY-4.0" in ds.attrs["license"] and ds.attrs["pudl_version"] == "v"


def test_roundtrip_append_and_skip(local_config, parquet, monkeypatch):
    provider = eia860.EIA860Provider()
    monkeypatch.setattr(
        provider, "fetch",
        lambda it, temp_dir=None, **kw: [str(parquet)]
        if pd.Timestamp(it) in eia860.snapshot_months(str(parquet)) else [],
    )  # fmt: skip
    assert provider.run_partition(pd.Timestamp("2024-01-01"), check_present=False)
    assert provider.run_partition(pd.Timestamp("2024-03-01"), check_present=False)
    assert not provider.run_partition(pd.Timestamp("2024-02-01"), check_present=False)
    months = [pd.Timestamp(f"2024-0{m}-01") for m in (1, 2, 3)]
    assert provider.missing_timesteps(months) == [pd.Timestamp("2024-02-01")]

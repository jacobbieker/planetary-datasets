"""Climate TRACE sector package ingest, offline with a synthetic package."""

import io
import zipfile

import pandas as pd
import pytest

from planetary_datasets.providers.emissions import climate_trace as ct


def _rows(src, source_tag=None):
    rows = []
    for i, t in enumerate(pd.date_range("2021-01-01", periods=3, freq="MS")):
        row = {
            "source_id": src,
            "source_name": f"plant {src}",
            "source_type": "coal",
            "iso3_country": "GBR",
            "sector": "power",
            "subsector": "electricity-generation",
            "start_time": str(t),
            "end_time": str(t),
            "lat": 51.5 + src,
            "lon": -0.1,
            "gas": "co2e_100yr",
            "emissions_quantity": 100.0 * (src + i),
            "temporal_granularity": "month",
            "activity": 10.0,
            "activity_units": "MWh",
            "emissions_factor": 1.0,
            "emissions_factor_units": "t per MWh",
            "capacity": 5.0,
            "capacity_units": "MW",
            "capacity_factor": 0.5,
            "other2": source_tag,
            "other2_def": "Data source" if source_tag else None,
        }
        rows.append(row)
    return rows


@pytest.fixture
def package(tmp_path):
    rows = _rows(1) + _rows(2, "epa-flight") + _rows(3, "can-ghgrp")
    buf = io.StringIO()
    pd.DataFrame(rows).to_csv(buf, index=False)
    path = tmp_path / "power.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("DATA/electricity-generation_emissions_sources_v5_10_0.csv", buf.getvalue())
        z.writestr("DATA/electricity-generation_country_emissions_v5_10_0.csv", "x\n1\n")
    return path


def test_external_rows_dropped_and_readback(package, local_config):
    written = ct.archive_sector("power", package, config=local_config)
    assert written == ["power/electricity-generation"]
    ds = ct.open_group("power", "electricity-generation", "5_10_0", config=local_config).load()
    assert list(ds.source_id.values) == [1, 3]
    assert ds.rows_dropped_external_terms == 3
    assert ds.emissions_quantity.sel(source_id=3).values.tolist() == [300.0, 400.0, 500.0]
    assert "CC BY 4.0" in ds.attrs["license"]
    assert ds.source_name.sel(source_id=1).item() == "plant 1"


def test_append_only_and_opt_in(package, local_config):
    assert ct.archive_sector("power", package, config=local_config)
    assert ct.archive_sector("power", package, config=local_config) == []
    ds = ct.to_dataset(next(iter(ct.subsector_tables(package, True)))[2])
    assert ds.sizes == {"asset": 3, "time": 3}

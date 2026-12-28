"""Offline tests for the ACS 5-year tract provider."""

import numpy as np
import pandas as pd

from planetary_datasets.providers.demographics import acs5_tract as acs


def _file(tmp_path, name, header, rows):
    path = tmp_path / f"{name}.dat"
    path.write_text("\n".join(["|".join(header)] + ["|".join(map(str, r)) for r in rows]) + "\n")
    return str(path)


def _inputs(tmp_path):
    tract_a, tract_b = "1400000US01001020100", "1400000US01001020200"
    a = _file(
        tmp_path,
        "b25040",
        ["GEO_ID", "B25040_E001", "B25040_M001"],
        [[tract_a, 100, 5], [tract_b, 50, -555555555]],
    )
    b = _file(
        tmp_path,
        "b19013",
        ["GEO_ID", "B19013_E001", "B19013_M001"],
        [[tract_a, 55000, 3000], [tract_b, -666666666, ""]],
    )
    return [a, b]


def test_read_masks_annotation_codes(tmp_path):
    df = acs.read_tract_table(_inputs(tmp_path)[1])
    assert np.isnan(df.loc["1400000US01001020200", "B19013_E001"])
    assert df.loc["1400000US01001020100", "B19013_E001"] == 55000


def test_to_dataset(tmp_path):
    frame = pd.concat([acs.read_tract_table(p) for p in _inputs(tmp_path)], axis=1)
    ds = acs.to_dataset(frame, 2024, {"B25040_001": "Total"})
    assert ds.sizes["time"] == 2 and str(ds.time.values[0])[:4] == "2024"
    assert ds.county_fips.values[0] == "01001" and ds.state_fips.values[0] == "01"
    assert ds["B25040_E001"].values.tolist() == [100.0, 50.0]
    assert np.isnan(ds["B25040_M001"].values[1])
    assert "public domain" in ds.attrs["license"]


def test_roundtrip(local_config, tmp_path, monkeypatch):
    p = acs.ACS5TractProvider()
    files = _inputs(tmp_path)
    monkeypatch.setattr(acs, "shell_names", lambda v: {})
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: files)
    assert p.run_partition(pd.Timestamp("2024-01-01"))
    assert not p.run_partition(pd.Timestamp("2024-01-01"))
    assert p.missing_timesteps([pd.Timestamp("2023-01-01")]) == [pd.Timestamp("2023-01-01")]

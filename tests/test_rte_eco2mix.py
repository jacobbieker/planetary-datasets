"""RTE eCO2mix provider, offline: synthetic ODRE CSV exports, local store."""

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers import rte_eco2mix as m


def _csv(times, regions=None, upto=None):
    cols = "nature;date_heure;consommation;prevision_j1;eolien"
    if regions:
        cols = "code_insee_region;" + cols
    lines = [cols]
    for i, t in enumerate(times):
        if upto is not None and t > upto:
            continue
        for r in regions or [None]:
            row = [
                f"Données définitives",
                t.strftime("%Y-%m-%dT%H:%M:%S+00:00"),
                str(1000 + i),
                "900",
                "5",
            ]
            lines.append(";".join(([r] if r else []) + row))
    return "\n".join(lines) + "\n"


def _patch(monkeypatch, text):
    monkeypatch.setattr(m, "export_csv", lambda *a, **k: text)


def test_national_roundtrip(local_config, monkeypatch):
    start = pd.Timestamp("2023-03-01")
    grid = pd.date_range(start, "2023-04-01", freq="15min", inclusive="left")
    _patch(monkeypatch, _csv(grid[::2]) + "")  # every other row missing; last present
    p = m.RTEEco2mixProvider("national", config=local_config)
    # last grid step is odd-indexed so it is absent: window incomplete, nothing written
    assert p.run_partition(start) is False
    _patch(monkeypatch, _csv(grid))
    assert p.run_partition(start) is True
    assert p.run_partition(start) is False
    ds = xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group="national", consolidated=False
    )
    assert ds.sizes["time"] == len(grid)
    assert float(ds["consommation"][1]) == 1001.0
    assert np.isnan(ds["fioul"]).all()
    assert ds.attrs["license"] == m.LICENSE
    assert str(ds["nature"].values[0]).startswith("Donn")


def test_regional_requires_every_region(local_config, monkeypatch):
    start = pd.Timestamp("2023-03-01")
    grid = pd.date_range(start, "2023-04-01", freq="30min", inclusive="left")
    p = m.RTEEco2mixProvider("regional", config=local_config)
    _patch(monkeypatch, _csv(grid, ["11", "24"]))
    assert p.run_partition(start) is False  # ten regions absent
    _patch(monkeypatch, _csv(grid, list(m.REGIONS)))
    assert p.run_partition(start) is True
    ds = xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group="regional", consolidated=False
    )
    assert ds.sizes["region"] == 12 and ds.sizes["time"] == len(grid)


def test_partitions_whole_windows_only():
    p = m.RTEEco2mixProvider("national")
    parts = p.partitions("2026-09-01", "2026-11-15")
    assert list(parts) == [pd.Timestamp("2026-09-01"), pd.Timestamp("2026-10-01")]


def test_unknown_dataset():
    with pytest.raises(ValueError):
        m.RTEEco2mixProvider("nope")

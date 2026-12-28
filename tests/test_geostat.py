"""Offline tests for the GEOSTAT 2021 grid provider."""

import pandas as pd

from planetary_datasets.providers.demographics import geostat


def _csv(tmp_path):
    cols = ["GRD_ID", *geostat.INT_VARS, "LAND_SURFACE", "POPULATED", "CNTR_ID"]
    rows = [
        ["CRS3035RES1000mN2683000E4285000", *[0] * 13, 0.947, 0, "AT"],
        [
            "CRS3035RES1000mN2684000E4287000",
            *[25, 14, 12, 6, 18, 3, 2, 22, 0, 1, 23, 0, 0],
            0.9,
            1,
            "AT",
        ],
        ["AT_unallocated", *[5] * 13, 0.0, 1, "AT"],
    ]  # fmt: skip
    path = tmp_path / geostat.CSV_NAME
    pd.DataFrame(rows, columns=cols).to_csv(path, index=False)
    return str(path)


def test_read_grid(tmp_path):
    ds = geostat.read_grid(_csv(tmp_path))
    assert ds.sizes["x"] == 3 and ds.sizes["y"] == 2
    assert ds["x"].values[0] == 4285500.0 and ds["y"].values[0] == 2683500.0
    assert int(ds["T"].values[0, 1, 2]) == 25 and int(ds["T"].values[0, 0, 1]) == -9999
    assert ds["POPULATED"].values[0, 1, 2] == 1 and ds["POPULATED"].values[0, 0, 1] == -1
    assert "Copyright European Union" in ds.attrs["license"]


def test_roundtrip(local_config, tmp_path, monkeypatch):
    path = _csv(tmp_path)
    provider = geostat.Geostat2021Provider()
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: [path])
    assert provider.run_partition(geostat.CENSUS_DATE, check_present=False)
    assert provider.missing_timesteps(pd.DatetimeIndex([geostat.CENSUS_DATE])) == []

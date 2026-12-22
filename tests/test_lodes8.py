"""Offline tests for the LODES8 tract-total providers."""

import gzip

import pandas as pd

from planetary_datasets.providers.demographics import lodes8


def _gz(tmp_path, name, text):
    path = tmp_path / name
    with gzip.open(path, "wt") as fh:
        fh.write(text)
    return str(path)


def _wac(tmp_path):
    cols = ["w_geocode", *lodes8.WAC_COLUMNS, "createdate"]
    rows = [
        [480019501001005, 10] + [1] * (len(cols) - 3) + [20240920],
        [480019501002001, 5] + [2] * (len(cols) - 3) + [20240920],
        [480019502001001, 7] + [3] * (len(cols) - 3) + [20240920],
    ]
    return _gz(
        tmp_path,
        "tx_wac.csv.gz",
        ",".join(cols) + "\n" + "\n".join(",".join(map(str, r)) for r in rows),
    )


def test_tract_totals_sum_blocks(tmp_path):
    t = lodes8.tract_totals(_wac(tmp_path), {"w_geocode": "tract"}, lodes8.WAC_COLUMNS, chunk=2)
    assert t["tract"].tolist() == [48001950100, 48001950200]
    assert t["C000"].tolist() == [15, 7]
    assert t["CNS01"].tolist() == [3, 3]


def test_od_aggregation(tmp_path):
    cols = ["w_geocode", "h_geocode", *lodes8.OD_COLUMNS, "createdate"]
    rows = [[480019501001005, 480019502001001, 1] + [0] * 9 + [1],
            [480019501001006, 480019502001002, 2] + [0] * 9 + [1]]  # fmt: skip
    p = _gz(
        tmp_path,
        "od.csv.gz",
        ",".join(cols) + "\n" + "\n".join(",".join(map(str, r)) for r in rows),
    )
    t = lodes8.tract_totals(p, {"h_geocode": "h_tract", "w_geocode": "w_tract"}, lodes8.OD_COLUMNS)
    assert len(t) == 1 and t["S000"].iloc[0] == 3 and t["h_tract"].iloc[0] == 48001950200


def test_roundtrip(local_config, tmp_path, monkeypatch):
    p = lodes8.LodesWACProvider()
    files = [_wac(tmp_path)]
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: files)
    assert p.run_partition(pd.Timestamp("2022-01-01"))
    assert not p.run_partition(pd.Timestamp("2022-01-01"))
    assert "public domain" in lodes8.LICENSE

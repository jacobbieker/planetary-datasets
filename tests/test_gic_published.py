"""Published-GIC readers and the monthly provider, on synthetic files."""

import gzip
import json

import pandas as pd
import xarray as xr

from planetary_datasets.providers.observations import gic_published as g


def test_alberta_spreads_minutes_and_shifts_to_utc(tmp_path):
    path = tmp_path / "a.csv"
    rows = ["GIC Current (amps),,", "Time (MDT = GMT-6),89S_T1,89S_T2"]
    rows += ["2021-10-11 18:00,1.0,#VALUE!"] * 30 + ["2021-10-11 18:01,2.0,3.0"] * 30
    path.write_text("\n".join(rows))
    df = g._alberta(path)
    t1 = df[df.series == "89S_T1"]
    assert t1.time.iloc[0] == pd.Timestamp("2021-10-12 00:00")
    assert t1.time.iloc[1] == pd.Timestamp("2021-10-12 00:00:02")
    assert df[df.series == "89S_T2"].gic_a.isna().sum() == 30


def test_portugal_and_mantsala_readers(tmp_path):
    p = tmp_path / "p.txt"
    p.write_text("Date        Time\tEstimated\tObserved\n16/09/2021 00:00\t0.1\t0.2\n")
    assert g._minutes(p).gic_a.iloc[0] == 0.2
    m = tmp_path / "m.dat"
    m.write_text("%Time\n2000 07 15 00 00 10 -0.18 -0.08\n")
    df = g._mantsala(m)
    assert df.time.iloc[0] == pd.Timestamp("2000-07-15 00:00:10") and df.gic_a.iloc[0] == -0.18


def test_node_reader(tmp_path):
    p = tmp_path / "Node_3_anon.csv.gz"
    with gzip.open(p, "wt") as f:
        f.write("DateTime,GIC,GIC_QDC,IQR\n2018-08-01/00:00:00,-0.65,NaN,NaN\n")
    df = g._node(p)
    assert df.series.iloc[0] == "Node_3" and df.time.iloc[0] == pd.Timestamp("2018-08-01")


def test_series_table_is_complete():
    table = json.loads(g.store_attrs()["series"])
    assert len(table) == len(g.series_names()) == 11
    assert all(row["license"] == "CC BY 4.0" for row in table)


def test_run_partition(local_config, tmp_path, monkeypatch):
    source = g.SOURCES[0]
    path = tmp_path / source.name
    path.write_text(
        "Date Time\tEstimated\tObserved\n16/09/2021 00:00\t0.1\t0.2\n16/09/2021 00:01\t0.1\t0.3\n"
    )
    monkeypatch.setattr(g, "SOURCES", (source,))
    monkeypatch.setattr(
        g.GICPublishedProvider,
        "fetch",
        lambda self, it, temp_dir=None, **k: [str(path)] if self.sources_for(it) else [],
    )
    provider = g.GICPublishedProvider()
    assert provider.run_partition(pd.Timestamp("2021-09-01"))
    assert not provider.run_partition(pd.Timestamp("2021-08-01"))
    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert ds.sizes["observation"] == 2 and ds["series_index"].values.tolist() == [0, 0]
    assert ds.attrs["license"].startswith("CC BY 4.0")

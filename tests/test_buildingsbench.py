"""BuildingsBench provider: parsing and the group write, offline."""

import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers import buildingsbench as bb


def _csv(path, columns, start, hours, first_header=""):
    index = pd.date_range(start, periods=hours, freq="h")
    frame = pd.DataFrame({c: range(hours) for c in columns}, index=index)
    frame.index.name = first_header or None
    frame.to_csv(path)


@pytest.fixture
def wide_files(tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / "licence").mkdir()
    (tmp_path / "licence" / "LICENSE").write_text("MIT License\n")
    (tmp_path / "licence" / "url.txt").write_text("https://example.org\n")
    _csv(
        tmp_path / "data" / "Bear_clean=2016.csv",
        ["Bear_a", "Bear_b"],
        "2016-01-01",
        24,
        "timestamp",
    )
    _csv(
        tmp_path / "data" / "Bear_clean=2017.csv",
        ["Bear_a", "Bear_b"],
        "2017-01-01",
        24,
        "timestamp",
    )
    _csv(tmp_path / "data" / "Fox_clean=2016.csv", ["Fox_c"], "2016-01-01", 24, "timestamp")
    return sorted(str(p) for p in (tmp_path / "data").iterdir())


def test_unknown_set():
    with pytest.raises(ValueError):
        bb.BuildingsBenchProvider("smart")


def test_single_layout_stacks_years(tmp_path):
    spec = bb.SETS["ideal"]
    a = tmp_path / "home100_clean=2017.csv"
    b = tmp_path / "home100_clean=2018.csv"
    _csv(a, ["power"], "2017-03-07 15:00", 5)
    _csv(b, ["power"], "2018-01-01", 5)
    table = bb.assemble([bb.read_set_file(p, spec) for p in (a, b)])
    assert list(table.columns) == ["home100"]
    assert len(table) == 10


def test_process_and_write(local_config, tmp_path, wide_files):
    provider = bb.BuildingsBenchProvider("bdg2", config=local_config)
    ds = provider.process(wide_files, pd.Timestamp("2016-01-01"), temp_dir=tmp_path)
    assert ds["load"].dims == ("time", "building")
    assert sorted(ds.building.values) == ["Bear_a", "Bear_b", "Fox_c"]
    assert ds["load"].dtype == "float32"
    assert ds.attrs["license"] == "MIT" and "MIT License" in ds.attrs["license_text"]
    assert "example.org" not in ds.attrs["license_text"]
    # Fox has no 2017 rows: NaN there
    assert bool(ds["load"].sel(building="Fox_c").isel(time=-1).isnull())

    repo = provider.get_icechunk_repo()
    assert provider.write_to_icechunk(repo, ds)
    out = xr.open_zarr(repo.readonly_session("main").store, group="bdg2", consolidated=False).load()
    assert out.attrs["license"] == "MIT"
    assert out["load"].sizes["building"] == 3
    assert float(out["load"].sel(building="Bear_a", time="2016-01-01T05:00")) == 5.0

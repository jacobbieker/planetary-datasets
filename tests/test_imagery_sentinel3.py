"""Offline tests for the Sentinel-3 scene index and in-place reader."""

import datetime as dt

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common.period_index import read_ledger
from planetary_datasets.providers.imagery import sentinel3 as s3

COLLECTION = "sentinel-3-slstr-wst-l2-netcdf"
ACCOUNT_URL = "https://acct.blob.core.windows.net/sentinel-3/SLSTR/x/{}/file.nc"


class Asset:
    def __init__(self, href):
        self.href = href


class Item:
    def __init__(self, name, start, bbox=(0.0, 0.0, 10.0, 10.0), cloud=40.0):
        self.id = name
        self.collection_id = COLLECTION
        self.bbox = list(bbox)
        self.properties = {
            "start_datetime": start,
            "end_datetime": start,
            "platform": "sentinel-3a",
            "sat:orbit_state": "ascending",
            "sat:absolute_orbit": 1,
            "sat:relative_orbit": 2,
            "eo:cloud_cover": cloud,
        }
        self.assets = {"l2p": Asset(ACCOUNT_URL.format(name) + "?sv=x&sig=SECRET")}


class Client:
    def __init__(self, items):
        self.items = items

    def search(self, **kwargs):
        return type("R", (), {"items": lambda s: iter(self.items)})()


def test_index_is_sorted_whole_seconds_and_has_no_token():
    items = [Item("B", "2026-12-20T05:00:00.700000Z"), Item("A", "2026-12-20T01:00:00Z")]
    ds = s3.index_day("wst", pd.Timestamp("2026-12-20"), Client(items))
    assert ds["item_id"].values.tolist() == ["A", "B"]
    assert ds["time"].values[1] == np.datetime64("2026-12-20T05:00:00")
    assert all("?" not in h and "SECRET" not in h for h in ds["href"].values)
    naive = Item("C", "2026-12-20T07:00:00")
    assert s3.index_day("wst", pd.Timestamp("2026-12-20"), Client([naive])).sizes["time"] == 1


def test_partial_day_is_completed_in_order(tmp_path, local_config):
    repo = local_config.icechunk_repo("test/s3_index.icechunk")
    first, second = Item("A", "2026-12-20T01:00:00Z"), Item("B", "2026-12-20T05:00:00Z")
    day, live = pd.Timestamp("2026-12-20"), pd.Timestamp("2026-12-20 12:00")
    assert s3.append_day(repo, "wst", day, Client([first]), now=live) == 1
    assert s3.append_day(repo, "wst", day, Client([first, second]), now=live) == 1
    assert (
        s3.append_day(repo, "wst", day, Client([first, second]), now=pd.Timestamp("2026-12-30"))
        == 0
    )
    assert read_ledger(repo)["2026-12-20"] == {
        "rows": 2,
        "complete": True,
        "late": 0,
        "late_ids": [],
    }
    assert s3.append_day(repo, "wst", pd.Timestamp("2026-12-21"), Client([])) == 0


def test_signing_needs_an_azure_blob_link_and_errors_are_scrubbed(monkeypatch):
    monkeypatch.setattr(s3, "sas_token", lambda account, container: "sv=1&sig=TOPSECRET")
    assert s3.signed(ACCOUNT_URL.format("A")).endswith("?sv=1&sig=TOPSECRET")
    assert s3.sibling(ACCOUNT_URL.format("A"), "geodetic.nc").endswith("/x/A/geodetic.nc")
    with pytest.raises(ValueError):
        s3.signed("https://example.org/file.nc")

    def boom(*args, **kwargs):
        raise OSError("failed https://acct.blob.core.windows.net/c/f.nc?sv=1&sig=TOPSECRET")

    monkeypatch.setattr("fsspec.open", boom)
    with pytest.raises(RuntimeError) as err:
        s3.read(ACCOUNT_URL.format("A"))
    assert "TOPSECRET" not in str(err.value)


def test_read_crops_to_a_box(tmp_path, monkeypatch):
    import xarray as xr

    lat, lon = np.meshgrid(np.linspace(0, 9, 10), np.linspace(0, 19, 20), indexing="ij")
    path = tmp_path / "f.nc"
    xr.Dataset(
        {"sst": (("nj", "ni"), lat + lon), "lat": (("nj", "ni"), lat), "lon": (("nj", "ni"), lon)}
    ).to_netcdf(path, engine="h5netcdf")
    monkeypatch.setattr(s3, "signed", lambda href: str(path))
    out = s3.read(ACCOUNT_URL.format("A"), bbox=(5, 2, 8, 4), variables=["sst"])
    assert dict(out.sizes) == {"nj": 3, "ni": 4}
    assert float(out["sst"].min()) == 7.0


def test_empty_days_are_ledgered_and_failures_do_not_abort_the_range(local_config, monkeypatch):
    repo = local_config.icechunk_repo("test/s3_empty.icechunk")
    day = pd.Timestamp("2026-12-21")
    assert s3.append_day(repo, "wst", day, Client([]), now=pd.Timestamp("2026-12-30")) == 0
    assert read_ledger(repo)["2026-12-21"]["complete"] is True

    def flaky(repo, product, day, **kwargs):
        if day == pd.Timestamp("2026-12-22"):
            raise RuntimeError("stac down")
        return 1

    monkeypatch.setattr("planetary_datasets.config.Config.icechunk_repo", lambda self, p: repo)
    monkeypatch.setattr(s3, "append_day", flaky)
    with pytest.raises(SystemExit, match="1 day"):
        s3.main(["--product", "wst", "--start", "2026-12-21", "--end", "2026-12-23"])

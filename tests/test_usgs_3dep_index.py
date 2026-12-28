"""Offline tests for the 3DEP LiDAR index with fake ept.json documents."""

from __future__ import annotations

import numpy as np
import pytest

from helpers import read_store
from planetary_datasets.providers import usgs_3dep_index as idx

EPT = {
    "bounds": [-11000000, 4000000, -50, -10990000, 4010000, 400],
    "boundsConforming": [-11000000, 4000000, 10, -10990000, 4010000, 300],
    "points": 123,
    "srs": {"authority": "EPSG", "horizontal": "3857", "vertical": "5703"},
}


def test_row_year_state_and_lonlat_box():
    r = idx.project_row("NM_SouthEast_B3_2018", EPT)
    assert r["state"] == "NM" and r["year"] == 2018 and r["points"] == 123 and r["has_ept"]
    assert r["west"] == pytest.approx(-98.81, abs=0.01) and r["north"] > r["south"]
    assert (r["zmin"], r["zmax"]) == (10.0, 300.0) and r["srs_vertical"] == "5703"
    assert r["ept_url"] == "s3://usgs-lidar-public/NM_SouthEast_B3_2018/ept.json"


def test_missing_ept_and_no_year():
    r = idx.project_row("AK_Coastal", None)
    assert r["year"] == 0 and not r["has_ept"] and np.isnan(r["west"])


def test_list_projects_strips_slashes():
    assert idx.list_projects(lambda p: ["B_2020/", "A_2019/", "/"]) == ["A_2019", "B_2020"]


def test_build_and_write_store_refuses_overwrite(local_config):
    from planetary_datasets.config import get_config

    ds = idx.build(["A_2019", "B_2020"], lambda n: EPT if n == "A_2019" else None, workers=2)
    repo = get_config().icechunk_repo(idx.STORE_PREFIX)
    idx.write_store(repo, ds)
    got = read_store(repo)
    assert list(got.name.values) == ["A_2019", "B_2020"] and list(got.has_ept.values) == [
        True,
        False,
    ]
    assert got.attrs["license"].startswith("US Government")
    with pytest.raises(RuntimeError):
        idx.write_store(repo, ds)

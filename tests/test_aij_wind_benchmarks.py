"""AIJ wind benchmark copy: tables, raw bytes and the ledger, with Zenodo faked."""

from __future__ import annotations

import hashlib

import numpy as np
import pytest
import zarr

from planetary_datasets.providers.observations import aij_wind_benchmarks as aij

AF = "﻿z(m),U(m/s),k(m2/s2)\n1.25,2.8,0.4\n2.5,3.0,0.5\n".encode()
RS = "﻿No.,x(m),Case\n1,-27,bc\n2,-93,ac\n".encode()
STL = b"solid x\nendsolid x\n"
FILES = {
    "AF_caseE.csv": AF,
    "RS_caseE.csv": RS,
    "BD_caseE.stl": STL,
    "LF_caseE.xls": b"not a workbook",
}


def entries():
    return [
        {"key": k, "size": len(v), "md5": hashlib.md5(v).hexdigest(), "url": k}  # noqa: S324
        for k, v in FILES.items()
    ]


@pytest.fixture
def fake_zenodo(monkeypatch):
    monkeypatch.setattr(aij, "list_files", lambda record: entries())
    monkeypatch.setattr(aij, "fetch_file", lambda entry: FILES[entry["key"]])
    monkeypatch.setattr(aij, "workbook_datasets", lambda raw: {})


def test_a_case_is_copied_once(local_config, fake_zenodo):
    repo = local_config.icechunk_repo("bkr/obs/urban/aij_test.icechunk")
    assert aij.ingest(repo, {"caseE": "15429018"}) == ["caseE"]
    assert aij.ingest(repo, {"caseE": "15429018"}) == []
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["license"].startswith("CC-BY-4.0")
    assert "caseE" in root.attrs["cases_written"]
    af = root["caseE/af"]
    assert af["z_m"][:].tolist() == [1.25, 2.5]
    assert af["z_m"].attrs["source_column"] == "z(m)"
    assert root["caseE/rs/Case"][:].tolist() == ["bc", "ac"]
    stl = root["caseE/raw/BD_caseE_stl"]
    assert bytes(np.asarray(stl[:])) == STL
    assert stl.attrs["md5"] == hashlib.md5(STL).hexdigest()  # noqa: S324
    assert root["caseE/raw"].attrs["zenodo_record"] == "15429018"


def test_a_corrupt_download_is_refused(monkeypatch):
    monkeypatch.setattr(aij, "_get", lambda url: b"abc")
    with pytest.raises(RuntimeError, match="md5"):
        aij.fetch_file({"key": "x", "size": 3, "md5": "0" * 32, "url": "u"})

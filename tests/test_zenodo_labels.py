"""Zenodo label-set copies: raw bytes, tables, licence gate and the ledger, Zenodo faked."""

from __future__ import annotations

import hashlib
import io
import zipfile

import numpy as np
import pytest
import zarr

from planetary_datasets.providers.observations import zenodo_labels as zl

CSV = b"a,b\n1,x\n2,y\n"
ZIP = io.BytesIO()
with zipfile.ZipFile(ZIP, "w") as _z:
    _z.writestr("inner.txt", "hello")
FILES = {"t.csv": CSV, "a.zip": ZIP.getvalue()}


def meta(license_id="cc-by-4.0"):
    return {
        "title": "T",
        "doi": "10.5281/zenodo.1",
        "concept_doi": None,
        "version": "1",
        "license": license_id,
        "creators": ["A, B"],
        "publication_date": "2020-01-01",
        "files": [
            {"key": k, "size": len(v), "md5": hashlib.md5(v).hexdigest(), "url": k}  # noqa: S324
            for k, v in FILES.items()
        ],
    }


def fake(monkeypatch, license_id="cc-by-4.0"):
    monkeypatch.setattr(zl, "record_metadata", lambda record: meta(license_id))

    def download(entry, directory):
        path = directory / entry["key"]
        path.write_bytes(FILES[entry["key"]])
        return path

    monkeypatch.setattr(zl, "download", download)


def test_record_is_copied_once(local_config, monkeypatch, tmp_path):
    fake(monkeypatch)
    repo = local_config.icechunk_repo(zl.store_prefix("fronts/test"))
    assert zl.ingest(repo, "fronts/dwd", tmp_path) is True
    assert zl.ingest(repo, "fronts/dwd", tmp_path) is False
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["share_alike"] is False
    assert root.attrs["license"].startswith("CC-BY-4.0")
    assert root["tables/t_csv/a"][:].tolist() == [1, 2]
    assert root["tables/t_csv/b"][:].tolist() == ["x", "y"]
    raw = root["raw/a_zip"]
    assert bytes(np.asarray(raw[:])) == FILES["a.zip"]
    assert raw.attrs["archive_members"] == [{"name": "inner.txt", "size": 5}]
    assert raw.attrs["md5"] == hashlib.md5(FILES["a.zip"]).hexdigest()  # noqa: S324


def test_licence_mismatch_writes_nothing(local_config, monkeypatch, tmp_path):
    fake(monkeypatch, "cc-by-nc-4.0")
    repo = local_config.icechunk_repo(zl.store_prefix("fronts/test2"))
    with pytest.raises(RuntimeError, match="licence"):
        zl.ingest(repo, "fronts/dwd", tmp_path)
    assert zl._ledger(repo) == []


def test_share_alike_is_flagged(local_config, monkeypatch, tmp_path):
    fake(monkeypatch, "cc-by-sa-4.0")
    repo = local_config.icechunk_repo(zl.store_prefix("optin_sharealike/test"))
    zl.ingest(repo, "optin_sharealike/csb", tmp_path)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["share_alike"] is True


def test_corrupt_download_is_refused(tmp_path, monkeypatch):
    class Response(io.BytesIO):
        def __enter__(self):
            return self

    monkeypatch.setattr(zl.urllib.request, "urlopen", lambda *a, **k: Response(b"abc"))
    entry = {"key": "x", "size": 3, "md5": "0" * 32, "url": "https://example.org/x"}
    with pytest.raises(RuntimeError, match="md5"):
        zl.download(entry, tmp_path)

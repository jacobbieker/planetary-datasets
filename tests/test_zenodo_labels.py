"""Zenodo label-set copies: raw bytes, tables, licence gate and the ledger, Zenodo faked."""

from __future__ import annotations

import hashlib
import io
import json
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

    def download(entry, directory, record="?"):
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


def entry_for(data: bytes, key: str = "x"):
    return {
        "key": key,
        "size": len(data),
        "md5": hashlib.md5(data).hexdigest(),  # noqa: S324
        "url": "https://example.org/x",
    }


def serving(monkeypatch, bodies):
    """Fake the shared downloader: each call writes the next body (``None`` is a failed fetch)."""
    calls = []

    def fake_download_one(url, dest, **kwargs):
        calls.append(url)
        body = bodies[min(len(calls), len(bodies)) - 1]
        if body is None:
            return None
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(body)
        return dest

    monkeypatch.setattr(zl, "download_one", fake_download_one)
    return calls


def test_corrupt_download_is_refused(tmp_path, monkeypatch):
    serving(monkeypatch, [b"abc", b"abc"])
    with pytest.raises(RuntimeError, match="md5"):
        zl.download(entry_for(b"xyz"), tmp_path)


def test_corrupt_file_is_downloaded_again(tmp_path, monkeypatch):
    (tmp_path / "x").write_bytes(b"corrupt")
    calls = serving(monkeypatch, [b"good"])
    assert zl.download(entry_for(b"good"), tmp_path).read_bytes() == b"good"
    assert len(calls) == 1


def test_a_verified_copy_is_not_downloaded_again(tmp_path, monkeypatch):
    (tmp_path / "x").write_bytes(b"good")
    calls = serving(monkeypatch, [None])
    zl.download(entry_for(b"good"), tmp_path)
    assert calls == []


def test_a_failed_fetch_is_an_error(tmp_path, monkeypatch):
    serving(monkeypatch, [None])
    with pytest.raises(RuntimeError, match="record 9: could not download"):
        zl.download(entry_for(b"good"), tmp_path, "9")


def local_entry(source, data: bytes):
    source.write_bytes(data)
    return {**entry_for(b"good"), "url": source.as_uri()}


def test_a_truncated_body_is_rejected_and_leaves_no_file(tmp_path):
    entry = local_entry(tmp_path / "source", b"go")
    directory = tmp_path / "out"
    with pytest.raises(RuntimeError, match="record 9: x does not match"):
        zl.download(entry, directory, "9")
    assert not (directory / "x").exists()
    assert not (directory / "x.part").exists()


def test_a_stale_part_file_is_replaced_by_the_real_download(tmp_path):
    entry = local_entry(tmp_path / "source", b"good")
    directory = tmp_path / "out"
    directory.mkdir()
    (directory / "x.part").write_bytes(b"stale partial bytes that are longer than the file")
    path = zl.download(entry, directory, "9")
    assert path.read_bytes() == b"good"
    assert hashlib.md5(path.read_bytes()).hexdigest() == entry["md5"]  # noqa: S324
    assert not (directory / "x.part").exists()


def test_a_404_names_the_record(monkeypatch):
    monkeypatch.setattr(zl, "download_one", lambda *a, **k: None)
    with pytest.raises(RuntimeError, match="record 5"):
        zl.record_metadata("5")


def test_md5_gates_ingest(local_config, monkeypatch, tmp_path):
    monkeypatch.setattr(zl, "record_metadata", lambda record: meta())
    serving(monkeypatch, [b"wrong bytes"] * 4)
    repo = local_config.icechunk_repo(zl.store_prefix("fronts/test3"))
    with pytest.raises(RuntimeError, match="md5"):
        zl.ingest(repo, "fronts/dwd", tmp_path)
    assert zl._ledger(repo) == []


def test_ledger_for_another_record_is_an_error(local_config, monkeypatch, tmp_path):
    fake(monkeypatch)
    repo = local_config.icechunk_repo(zl.store_prefix("fronts/test4"))
    zl.ingest(repo, "fronts/dwd", tmp_path)
    with pytest.raises(RuntimeError, match="already holds"):
        zl.ingest(repo, "fronts/noaa_usa", tmp_path)


def api(record="5", files=None, license_id="cc-by-4.0"):
    files = [{"key": "a.csv", "size": 1, "checksum": "md5:" + "0" * 32}] if files is None else files
    return json.dumps(
        {
            "id": int(record),
            "doi": "d",
            "metadata": {"title": "t", "license": {"id": license_id}},
            "files": files,
        }
    ).encode()


def test_record_metadata_checks_the_record_id_and_files(monkeypatch):
    monkeypatch.setattr(zl, "_get", lambda url, label: api("6"))
    with pytest.raises(RuntimeError, match="asked for record 5"):
        zl.record_metadata("5")
    monkeypatch.setattr(zl, "_get", lambda url, label: api("5", files=[]))
    with pytest.raises(RuntimeError, match="no files"):
        zl.record_metadata("5")


@pytest.mark.parametrize("key", ["../x.csv", "d/x.csv", ".hidden"])
def test_unsafe_file_keys_are_refused(monkeypatch, key):
    files = [{"key": key, "size": 1, "checksum": "md5:" + "0" * 32}]
    monkeypatch.setattr(zl, "_get", lambda url, label: api("5", files=files))
    with pytest.raises(RuntimeError, match="unsupported file key"):
        zl.record_metadata("5")


def test_file_keys_that_collide_are_refused(monkeypatch):
    files = [
        {"key": "a-b.csv", "size": 1, "checksum": "md5:" + "0" * 32},
        {"key": "a_b.csv", "size": 1, "checksum": "md5:" + "1" * 32},
    ]
    monkeypatch.setattr(zl, "_get", lambda url, label: api("5", files=files))
    with pytest.raises(RuntimeError, match="collide"):
        zl.record_metadata("5")


def test_csv_columns_that_collide_name_the_file(tmp_path):
    path = tmp_path / "c.csv"
    path.write_text("a-b,a_b\n1,2\n")
    with pytest.raises(RuntimeError, match="collide"):
        zl.csv_dataset(path)


def test_csv_column_collision_aborts_ingest_before_any_write(local_config, monkeypatch, tmp_path):
    bad = b"a-b,a_b\n1,2\n"
    entry = {"key": "t.csv", "size": len(bad), "md5": hashlib.md5(bad).hexdigest(), "url": "t"}  # noqa: S324
    monkeypatch.setattr(zl, "record_metadata", lambda record: {**meta(), "files": [entry]})
    monkeypatch.setattr(
        zl, "download", lambda e, d, record="?": (d / "t.csv").write_bytes(bad) and d / "t.csv"
    )
    repo = local_config.icechunk_repo(zl.store_prefix("fronts/test5"))
    with pytest.raises(RuntimeError, match="collide"):
        zl.ingest(repo, "fronts/dwd", tmp_path)
    assert zl._ledger(repo) == []


def test_netcdf_with_groups_is_refused_and_flat_one_is_read(local_config, monkeypatch, tmp_path):
    import xarray as xr

    flat, nested = tmp_path / "flat.nc", tmp_path / "nested.nc"
    xr.Dataset({"v": ("x", [1.0, 2.0])}).to_netcdf(flat)
    xr.Dataset({"v": ("x", [1.0])}).to_netcdf(nested)
    xr.Dataset({"w": ("x", [1.0])}).to_netcdf(nested, group="g", mode="a")

    def entry(path):
        data = path.read_bytes()
        return {
            "key": path.name,
            "size": len(data),
            "md5": hashlib.md5(data).hexdigest(),
            "url": "u",
        }  # noqa: S324

    for path, ok in ((flat, True), (nested, False)):
        monkeypatch.setattr(
            zl, "record_metadata", lambda r, e=entry(path): {**meta(), "files": [e]}
        )
        monkeypatch.setattr(zl, "download", lambda e, d, record="?", p=path: p)
        repo = local_config.icechunk_repo(zl.store_prefix(f"fronts/nc_{ok}"))
        if ok:
            assert zl.ingest(repo, "fronts/dwd", tmp_path) is True
            root = zarr.open_group(repo.readonly_session("main").store, mode="r")
            assert root["grids/flat_nc/v"][:].tolist() == [1.0, 2.0]
        else:
            with pytest.raises(RuntimeError, match="groups"):
                zl.ingest(repo, "fronts/dwd", tmp_path)


def test_a_file_subset_copies_only_the_named_files(local_config, monkeypatch, tmp_path):
    fake(monkeypatch)
    repo = local_config.icechunk_repo(zl.store_prefix("regimes/test_subset"))
    datasets = {"regimes/x": ("1", zl.CC_BY, ("t.csv",))}
    assert zl.ingest(repo, "regimes/x", tmp_path, datasets) is True
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert list(root["raw"].array_keys()) == ["t_csv"]
    assert root.attrs["files_not_copied"] == ["a.zip"]
    assert [f["key"] for f in root.attrs["files"]] == ["t.csv"]


def test_a_subset_naming_an_unknown_file_is_an_error(local_config, monkeypatch, tmp_path):
    fake(monkeypatch)
    repo = local_config.icechunk_repo(zl.store_prefix("regimes/test_subset2"))
    datasets = {"regimes/x": ("1", zl.CC_BY, ("nope.csv",))}
    with pytest.raises(RuntimeError, match="nope.csv"):
        zl.ingest(repo, "regimes/x", tmp_path, datasets)
    assert zl._ledger(repo) == []


def test_a_rerun_with_a_different_subset_is_an_error(local_config, monkeypatch, tmp_path):
    fake(monkeypatch)
    repo = local_config.icechunk_repo(zl.store_prefix("regimes/test_subset3"))
    first = {"regimes/x": ("1", zl.CC_BY, ("t.csv",))}
    assert zl.ingest(repo, "regimes/x", tmp_path, first) is True
    assert zl.ingest(repo, "regimes/x", tmp_path, first) is False
    with pytest.raises(RuntimeError, match="holds files"):
        zl.ingest(repo, "regimes/x", tmp_path, {"regimes/x": ("1", zl.CC_BY)})
    with pytest.raises(RuntimeError, match="holds files"):
        zl.ingest(repo, "regimes/x", tmp_path, {"regimes/x": ("1", zl.CC_BY, ("a.zip",))})


def test_only_the_undecodable_time_variable_is_kept_as_stored(local_config, monkeypatch, tmp_path):
    import xarray as xr

    odd = "slope is in m per day since 1979-01-01"
    ds = xr.Dataset(
        {"v": ("time", [1.0, 2.0]), "trend": ("k", [0.5, 0.25])},
        coords={"time": [0, 1], "k": [0, 1]},
    )
    ds["time"].attrs["units"] = "days since 1979-01-01"
    ds["trend"].attrs["units"] = odd
    path = tmp_path / "odd.nc"
    ds.to_netcdf(path)
    data = path.read_bytes()
    entry = {"key": "odd.nc", "size": len(data), "md5": hashlib.md5(data).hexdigest(), "url": "u"}  # noqa: S324
    monkeypatch.setattr(zl, "record_metadata", lambda record: {**meta(), "files": [entry]})
    monkeypatch.setattr(zl, "download", lambda e, d, record="?": path)
    messages = []
    sink = zl.logger.add(messages.append, level="WARNING")
    repo = local_config.icechunk_repo(zl.store_prefix("regimes/test_odd"))
    try:
        zl.ingest(repo, "regimes/x", tmp_path, {"regimes/x": ("1", zl.CC_BY)})
    finally:
        zl.logger.remove(sink)
    assert any("undecodable times): ['trend']" in str(m) for m in messages)
    with zl._open_grid(path) as opened:
        assert str(opened["time"].dtype).startswith("datetime64")
        assert opened["trend"].dtype == "float64"
        assert opened["trend"].attrs["units"] == odd
    store = repo.readonly_session("main").store
    stored = xr.open_zarr(store, group="grids/odd_nc", consolidated=False, decode_cf=False)
    assert stored["trend"].attrs["units"] == odd
    assert stored["trend"].values.tolist() == [0.5, 0.25]
    assert stored["time"].attrs["units"] == "days since 1979-01-01"

"""Small Zenodo label sets (fronts, regimes, ARs, cyclones, blocking) as immutable copies.

One Icechunk store per record under ``bkr/obs/labels/`` on Source Cooperative. Zenodo files
are immutable per version, so each record is copied once, byte for byte, and verified against
the md5 Zenodo publishes:

* ``raw/<file>``: every file as ``uint8`` (attrs ``file_name``, ``md5``, ``size``). Archives
  (zip/tar) stay as archives; their member names and sizes are in ``archive_members``;
* ``tables/<file>``: each top-level ``.csv`` as a dataset (one row per line);
* ``grids/<file>``: each top-level ``.nc`` / ``.nc4`` (root group only; files with groups
  are refused) as the dataset it contains, streamed lazily.

Root attributes carry the title, DOI, version, licence, creators, source URL and, for
share-alike records, ``share_alike`` true. Pickles are never loaded. The licence reported by
the Zenodo API must equal the one expected here, otherwise nothing is written.

Stores (all CC BY 4.0 except the opt-in share-alike one):

* ``fronts/noaa_usa`` (7505022), ``fronts/dwd`` (5785817, concept 5785816);
* ``regimes/grams_era5`` (17080146), ``ar/artracks`` (7018725),
  ``cyclones/flaounas_med`` (7378600), ``blocking/pv_heatwave`` (23714803),
  ``blocking/lohmann_hybrid`` (20804194);
* ``regimes/lee2023_na`` (8165165) and ``regimes/lee2023_na_ext`` (18174361): Lee, Tippett and
  Polvani (2023) North American regimes; the first is the whole record (about 2.7 GB, a
  user-approved exception to the size budget), the second only its two CSVs;
* ``optin_sharealike/csb`` (2651361, CC BY-SA 4.0).

A ``DATASETS`` entry may carry a third element, the file keys to copy; a key Zenodo does not
list is an error.

The Antarctic blocking set (21115102, 7.7 GB) is left out of the default list for size; it
can be added with ``--only blocking/antarctic``.

This is a deliberate one-shot command line tool, not a scheduled ``BaseProvider``: Zenodo
versions are immutable, each record is copied once and a rerun is a no-op. A store that holds
a different record id than the one requested is an error, never silently skipped.

Naming rule for ``raw/``, ``tables/`` and ``grids/``: a file key (top level only, no ``/``,
no leading dot) and a CSV column name become array or group names by replacing every run of
characters outside ``[0-9A-Za-z_]`` with ``_`` and stripping ``_`` from the ends. A name that
becomes empty, or two names that become equal, abort the record before anything is written.
CSV columns keep their original text in the ``source_column`` attribute.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import tarfile
import tempfile
import zipfile
from pathlib import Path
from typing import Dict, List, Optional

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common.download import download_one

PREFIX = "bkr/obs/labels"
API = "https://zenodo.org/api/records"
CC_BY = "cc-by-4.0"
CC_BY_SA = "cc-by-sa-4.0"
LICENSE_TEXT = {
    CC_BY: "CC-BY-4.0 (https://creativecommons.org/licenses/by/4.0/)",
    CC_BY_SA: "CC-BY-SA-4.0 (https://creativecommons.org/licenses/by-sa/4.0/); share-alike",
}
WRITE_CHUNK = 64 << 20
ARRAY_CHUNK = 8 << 20
LEDGER = "records_written"

# path -> (record id, expected Zenodo licence id[, only these file keys])
DATASETS: Dict[str, tuple] = {
    "fronts/noaa_usa": ("7505022", CC_BY),
    "fronts/dwd": ("5785817", CC_BY),
    "regimes/grams_era5": ("17080146", CC_BY),
    "ar/artracks": ("7018725", CC_BY),
    "cyclones/flaounas_med": ("7378600", CC_BY),
    "blocking/pv_heatwave": ("23714803", CC_BY),
    "blocking/lohmann_hybrid": ("20804194", CC_BY),
    "optin_sharealike/csb": ("2651361", CC_BY_SA),
    # Lee, Tippett and Polvani (2023) regimes
    "regimes/lee2023_na": ("8165165", CC_BY),
    "regimes/lee2023_na_ext": (
        "18174361",
        CC_BY,
        (
            "year_round_north_america_regimes_1979_2025.csv",
            "year_round_north_america_regimes_WRI_1979_2025.csv",
        ),
    ),
}
EXTRA: Dict[str, tuple] = {"blocking/antarctic": ("21115102", CC_BY)}


def _get(url: str, label: str) -> bytes:
    """The body of ``url`` via the shared retrying downloader, errors named by ``label``."""
    with tempfile.TemporaryDirectory() as scratch:
        path = download_one(url, Path(scratch) / "body", retries=4, backoff=2.0, timeout=120)
        if path is None:
            raise RuntimeError(f"zenodo_labels: {label}: could not fetch {url}")
        return path.read_bytes()


def _check_key(record: str, key: str) -> None:
    if not key or "/" in key or "\\" in key or key.startswith("."):
        raise RuntimeError(f"zenodo_labels: record {record}: unsupported file key {key!r}")


def _check_names(record: str, names: List[str], what: str) -> None:
    """Fail if any name is empty or two raw names map to the same safe name."""
    safe = [_safe(n) for n in names]
    if any(not n for n in safe):
        raise RuntimeError(f"zenodo_labels: record {record}: {what} with an empty safe name")
    clashes = sorted({n for n in safe if safe.count(n) > 1})
    if clashes:
        raise RuntimeError(f"zenodo_labels: record {record}: {what} collide as {clashes}")


def record_metadata(record: str) -> dict:
    """The Zenodo API record: ``meta`` (title, doi, ...) and ``files`` (key, size, md5).

    Raises:
        RuntimeError: The API answer is for another record, has no files, or a file key
            cannot be stored safely.
    """
    data = json.loads(_get(f"{API}/{record}", f"record {record}"))
    if str(data.get("id")) != str(record):
        raise RuntimeError(f"zenodo_labels: asked for record {record}, got {data.get('id')}")
    if not data.get("files"):
        raise RuntimeError(f"zenodo_labels: record {record} lists no files")
    meta = data["metadata"]
    files = [
        {
            "key": f["key"],
            "size": int(f["size"]),
            "md5": f["checksum"].split(":", 1)[1],
            "url": f"{API}/{record}/files/{f['key']}/content",
        }
        for f in data["files"]
    ]
    for entry in files:
        _check_key(record, entry["key"])
    _check_names(record, [e["key"] for e in files], "file keys")
    return {
        "title": meta["title"],
        "doi": data["doi"],
        "concept_doi": data.get("conceptdoi"),
        "version": meta.get("version"),
        "license": (meta.get("license") or {}).get("id"),
        "creators": [c["name"] for c in meta.get("creators", [])],
        "publication_date": meta.get("publication_date"),
        "files": files,
    }


def file_md5(path: Path) -> str:
    """md5 of a file, streamed."""
    digest = hashlib.md5()  # noqa: S324
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 22), b""):
            digest.update(block)
    return digest.hexdigest()


def download(entry: dict, directory: Path, record: str = "?") -> Path:
    """Download one file into ``directory`` (reusing a verified copy), verified by md5.

    A copy that fails its size or md5 (a truncated body included) is removed and fetched once
    more before giving up. ``record`` names the Zenodo record in error messages.

    Raises:
        RuntimeError: The file cannot be fetched or is not the one Zenodo describes.
    """
    _check_key(record, entry["key"])
    target = directory / entry["key"]

    def good() -> bool:
        return (
            target.is_file()
            and target.stat().st_size == entry["size"]
            and file_md5(target) == entry["md5"]
        )

    for _ in range(2):
        if good():
            return target
        target.unlink(missing_ok=True)
        fetched = download_one(entry["url"], target, retries=4, backoff=2.0, timeout=300)
        if fetched is None:
            raise RuntimeError(f"zenodo_labels: record {record}: could not download {entry['key']}")
    if not good():
        target.unlink(missing_ok=True)
        raise RuntimeError(
            f"zenodo_labels: record {record}: {entry['key']} does not match Zenodo's size or md5"
        )
    return target


def _safe(name: str) -> str:
    return re.sub(r"[^0-9A-Za-z_]+", "_", name).strip("_")


def archive_members(path: Path) -> Optional[List[dict]]:
    """Member names and sizes of a zip or tar archive (never extracted), else ``None``."""
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as archive:
            return [{"name": i.filename, "size": i.file_size} for i in archive.infolist()]
    if tarfile.is_tarfile(path):
        with tarfile.open(path) as archive:
            return [{"name": m.name, "size": m.size} for m in archive if m.isfile()]
    return None


def csv_dataset(path: Path) -> xr.Dataset:
    """A CSV as a dataset along ``row`` (columns keep their file names, made safe)."""
    try:
        frame = pd.read_csv(path, encoding="utf-8-sig", low_memory=False)
    except (ValueError, pd.errors.ParserError) as exc:
        raise RuntimeError(f"zenodo_labels: cannot read {path.name}: {exc}") from exc
    _check_names(path.name, [str(c) for c in frame.columns], "CSV columns")
    data = {}
    for column in frame.columns:
        values = frame[column]
        if pd.api.types.is_numeric_dtype(values):
            data[_safe(str(column))] = ("row", values.to_numpy())
        else:
            data[_safe(str(column))] = ("row", values.fillna("").astype(str).to_numpy(str))
    ds = xr.Dataset(data)
    for column in frame.columns:
        ds[_safe(str(column))].attrs["source_column"] = str(column)
    return ds


def write_raw(group: zarr.Group, path: Path, entry: dict) -> None:
    """Write one file byte for byte as a ``uint8`` array with its md5 and size."""
    size = entry["size"]
    array = group.create_array(
        _safe(entry["key"]),
        shape=(size,),
        chunks=(max(1, min(size, ARRAY_CHUNK)),),
        dtype="uint8",
    )
    with open(path, "rb") as handle:
        offset = 0
        while block := handle.read(WRITE_CHUNK):
            array[offset : offset + len(block)] = np.frombuffer(block, dtype="uint8")
            offset += len(block)
    attrs = {"file_name": entry["key"], "md5": entry["md5"], "size": size}
    members = archive_members(path)
    if members is not None:
        attrs["archive_members"] = members
    array.attrs.update(attrs)


def precheck(meta: dict, paths: Dict[str, Path]) -> None:
    """Fail before anything is written if a CSV or netCDF file cannot be stored as described."""
    for entry in meta["files"]:
        key, path = entry["key"], paths[entry["key"]]
        if key.lower().endswith(".csv"):
            try:
                header = pd.read_csv(path, encoding="utf-8-sig", nrows=0)
            except (ValueError, pd.errors.ParserError) as exc:
                raise RuntimeError(f"zenodo_labels: cannot read {key}: {exc}") from exc
            _check_names(key, [str(c) for c in header.columns], "CSV columns")
        elif key.lower().endswith((".nc", ".nc4")):
            with xr.open_datatree(path, decode_times=False, decode_timedelta=False) as tree:
                if tree.children:
                    raise RuntimeError(f"zenodo_labels: {key} has netCDF groups; not supported")


def _open_grid(path: Path) -> xr.Dataset:
    """A netCDF file opened lazily, each variable decoded on its own.

    A variable whose time units cannot be decoded (for example a ``trend`` variable whose
    ``units`` is the sentence "slope is in m per day since 1979-01-01") is kept as stored,
    with its ``units`` attribute, and its name is logged; every other variable is decoded
    as usual.
    """
    try:
        return xr.open_dataset(path, chunks={})
    except ValueError as exc:
        if "decode" not in str(exc):
            raise
    raw = xr.open_dataset(path, chunks={}, decode_cf=False)
    undecodable = []
    for name, variable in raw.variables.items():
        try:
            xr.conventions.decode_cf_variable(name, variable)
        except ValueError as exc:
            if "decode" not in str(exc):
                raise
            undecodable.append(name)
    logger.warning(f"zenodo_labels: {path.name}: kept as stored (undecodable times): {undecodable}")
    ds = xr.decode_cf(raw.drop_vars(undecodable))
    for name in undecodable:
        ds[name] = raw[name]
    return ds


def write_record(session, path_name: str, record: str, meta: dict, paths: Dict[str, Path]) -> None:
    """Write raw files and the parsed top-level CSV/netCDF files of one record."""
    store = session.store
    raw = zarr.open_group(store, path="raw", mode="a", zarr_format=3)
    for entry in meta["files"]:
        write_raw(raw, paths[entry["key"]], entry)
    for entry in meta["files"]:
        key, path = entry["key"], paths[entry["key"]]
        name = _safe(key)
        if key.lower().endswith(".csv"):
            csv_dataset(path).to_zarr(store, group=f"tables/{name}", mode="w", consolidated=False)
        elif key.lower().endswith((".nc", ".nc4")):
            with _open_grid(path) as ds:
                ds.to_zarr(store, group=f"grids/{name}", mode="w", consolidated=False)


def ingest(
    repo: icechunk.Repository, path_name: str, workdir: Path, datasets: Optional[dict] = None
) -> bool:
    """Copy one record into ``repo``; ``False`` if it is already there (append only).

    Raises:
        RuntimeError: The Zenodo licence is not the expected one, or a file fails its md5.
    """
    record, expected, *subset = (datasets or {**DATASETS, **EXTRA})[path_name]
    requested = sorted(subset[0]) if subset and subset[0] else "all"
    written = _ledger(repo)
    if written == [record]:
        copied = _copied(repo)
        if copied is not None and copied != requested:
            raise RuntimeError(
                f"zenodo_labels: {path_name} holds files {copied} of record {record}, "
                f"not {requested}"
            )
        return False
    if written:
        raise RuntimeError(
            f"zenodo_labels: {path_name} already holds record {written}, not {record}"
        )
    meta = record_metadata(record)
    if meta["license"] != expected:
        raise RuntimeError(
            f"zenodo_labels: {path_name} licence is {meta['license']}, expected {expected}"
        )
    skipped: List[str] = []
    if subset and subset[0]:
        wanted = set(subset[0])
        missing = wanted - {e["key"] for e in meta["files"]}
        if missing:
            raise RuntimeError(f"zenodo_labels: record {record} has no file(s) {sorted(missing)}")
        skipped = [e["key"] for e in meta["files"] if e["key"] not in wanted]
        meta = {**meta, "files": [e for e in meta["files"] if e["key"] in wanted]}
    directory = workdir / record
    directory.mkdir(parents=True, exist_ok=True)
    paths = {e["key"]: download(e, directory, record) for e in meta["files"]}
    precheck(meta, paths)
    session = repo.writable_session("main")
    write_record(session, path_name, record, meta, paths)
    root = zarr.open_group(session.store, mode="a", zarr_format=3)
    share_alike = expected == CC_BY_SA
    root.attrs.update(
        {
            "title": meta["title"],
            "doi": meta["doi"],
            "concept_doi": meta["concept_doi"],
            "version": meta["version"],
            "publication_date": meta["publication_date"],
            "creators": meta["creators"],
            "license": LICENSE_TEXT[expected],
            "share_alike": share_alike,
            "attribution": f"{'; '.join(meta['creators'])}: {meta['title']}, "
            f"https://doi.org/{meta['doi']}",
            "source": "https://zenodo.org",
            "source_url": f"https://zenodo.org/records/{record}",
            "zenodo_record": record,
            "files": [{k: e[k] for k in ("key", "size", "md5")} for e in meta["files"]],
            "files_not_copied": skipped,
            "files_requested": requested,
            LEDGER: [record],
        }
    )
    session.commit(f"zenodo_labels: {path_name} (Zenodo {record})")
    logger.info(f"zenodo_labels: wrote {path_name} from Zenodo {record}")
    return True


def _ledger(repo: icechunk.Repository) -> List[str]:
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    except (zarr.errors.GroupNotFoundError, FileNotFoundError, KeyError):
        return []
    return list(root.attrs.get(LEDGER, []))


def _copied(repo: icechunk.Repository) -> object:
    """The file selection recorded in a store (``None`` for stores written before it existed)."""
    root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    return root.attrs.get("files_requested")


def store_prefix(path_name: str) -> str:
    """The Icechunk prefix of a record's store."""
    return f"{PREFIX}/{path_name}.icechunk"


def main(argv: Optional[List[str]] = None) -> int:
    """Command line: copy the records (or ``--only`` some) into the configured stores."""
    from planetary_datasets.config import get_config

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--workdir", type=Path, required=True)
    parser.add_argument("--only", nargs="*", default=None)
    args = parser.parse_args(argv)
    every = {**DATASETS, **EXTRA}
    for name in args.only or list(DATASETS):
        repo = get_config().icechunk_repo(store_prefix(name))
        state = "written" if ingest(repo, name, args.workdir, every) else "already present"
        logger.info(f"zenodo_labels: {name}: {state}")
    return 0


__all__ = ["DATASETS", "EXTRA", "ingest", "record_metadata", "store_prefix"]


if __name__ == "__main__":
    raise SystemExit(main())

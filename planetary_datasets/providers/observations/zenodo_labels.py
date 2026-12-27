"""Small Zenodo label sets (fronts, regimes, ARs, cyclones, blocking) as immutable copies.

One Icechunk store per record under ``bkr/obs/labels/`` on Source Cooperative. Zenodo files
are immutable per version, so each record is copied once, byte for byte, and verified against
the md5 Zenodo publishes:

* ``raw/<file>``: every file as ``uint8`` (attrs ``file_name``, ``md5``, ``size``). Archives
  (zip/tar) stay as archives; their member names and sizes are in ``archive_members``;
* ``tables/<file>``: each top-level ``.csv`` as a dataset (one row per line);
* ``grids/<file>``: each top-level ``.nc`` as the dataset it contains.

Root attributes carry the title, DOI, version, licence, creators, source URL and, for
share-alike records, ``share_alike`` true. Pickles are never loaded. The licence reported by
the Zenodo API must equal the one expected here, otherwise nothing is written.

Stores (all CC BY 4.0 except the opt-in share-alike one):

* ``fronts/noaa_usa`` (7505022), ``fronts/dwd`` (5785817, concept 5785816);
* ``regimes/grams_era5`` (17080146), ``ar/artracks`` (7018725),
  ``cyclones/flaounas_med`` (7378600), ``blocking/pv_heatwave`` (23714803),
  ``blocking/lohmann_hybrid`` (20804194);
* ``optin_sharealike/csb`` (2651361, CC BY-SA 4.0).

The Antarctic blocking set (21115102, 7.7 GB) is left out of the default list for size; it
can be added with ``--only blocking/antarctic``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import tarfile
import urllib.request
import zipfile
from pathlib import Path
from typing import Dict, List, Optional

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

PREFIX = "bkr/obs/labels"
API = "https://zenodo.org/api/records"
USER_AGENT = "planetary-datasets (zenodo labels)"
CC_BY = "cc-by-4.0"
CC_BY_SA = "cc-by-sa-4.0"
LICENSE_TEXT = {
    CC_BY: "CC-BY-4.0 (https://creativecommons.org/licenses/by/4.0/)",
    CC_BY_SA: "CC-BY-SA-4.0 (https://creativecommons.org/licenses/by-sa/4.0/); share-alike",
}
WRITE_CHUNK = 64 << 20
ARRAY_CHUNK = 8 << 20
LEDGER = "records_written"

# path -> (record id, expected Zenodo licence id)
DATASETS: Dict[str, tuple] = {
    "fronts/noaa_usa": ("7505022", CC_BY),
    "fronts/dwd": ("5785817", CC_BY),
    "regimes/grams_era5": ("17080146", CC_BY),
    "ar/artracks": ("7018725", CC_BY),
    "cyclones/flaounas_med": ("7378600", CC_BY),
    "blocking/pv_heatwave": ("23714803", CC_BY),
    "blocking/lohmann_hybrid": ("20804194", CC_BY),
    "optin_sharealike/csb": ("2651361", CC_BY_SA),
}
EXTRA: Dict[str, tuple] = {"blocking/antarctic": ("21115102", CC_BY)}


def _get(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=120) as response:  # noqa: S310
        return response.read()


def record_metadata(record: str) -> dict:
    """The Zenodo API record: ``meta`` (title, doi, ...) and ``files`` (key, size, md5)."""
    data = json.loads(_get(f"{API}/{record}"))
    meta = data["metadata"]
    return {
        "title": meta["title"],
        "doi": data["doi"],
        "concept_doi": data.get("conceptdoi"),
        "version": meta.get("version"),
        "license": (meta.get("license") or {}).get("id"),
        "creators": [c["name"] for c in meta.get("creators", [])],
        "publication_date": meta.get("publication_date"),
        "files": [
            {
                "key": f["key"],
                "size": int(f["size"]),
                "md5": f["checksum"].split(":", 1)[1],
                "url": f"{API}/{record}/files/{f['key']}/content",
            }
            for f in data["files"]
        ],
    }


def file_md5(path: Path) -> str:
    """md5 of a file, streamed."""
    digest = hashlib.md5()  # noqa: S324
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 22), b""):
            digest.update(block)
    return digest.hexdigest()


def download(entry: dict, directory: Path) -> Path:
    """Download one file into ``directory`` (reusing a verified copy), verified by md5.

    Raises:
        RuntimeError: The file is not the one Zenodo describes.
    """
    target = directory / entry["key"]
    if not (target.exists() and file_md5(target) == entry["md5"]):
        request = urllib.request.Request(entry["url"], headers={"User-Agent": USER_AGENT})
        partial = target.with_name(target.name + ".part")
        with urllib.request.urlopen(request, timeout=300) as response, open(partial, "wb") as out:  # noqa: S310
            for block in iter(lambda: response.read(1 << 22), b""):
                out.write(block)
        partial.replace(target)
    if target.stat().st_size != entry["size"] or file_md5(target) != entry["md5"]:
        raise RuntimeError(f"zenodo_labels: {entry['key']} does not match Zenodo's size or md5")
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
    frame = pd.read_csv(path, encoding="utf-8-sig", low_memory=False)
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
        elif key.lower().endswith(".nc"):
            with xr.open_dataset(path) as ds:
                ds.load().to_zarr(store, group=f"grids/{name}", mode="w", consolidated=False)


def ingest(
    repo: icechunk.Repository, path_name: str, workdir: Path, datasets: Optional[dict] = None
) -> bool:
    """Copy one record into ``repo``; ``False`` if it is already there (append only).

    Raises:
        RuntimeError: The Zenodo licence is not the expected one, or a file fails its md5.
    """
    record, expected = (datasets or {**DATASETS, **EXTRA})[path_name]
    if _ledger(repo):
        return False
    meta = record_metadata(record)
    if meta["license"] != expected:
        raise RuntimeError(
            f"zenodo_labels: {path_name} licence is {meta['license']}, expected {expected}"
        )
    directory = workdir / record
    directory.mkdir(parents=True, exist_ok=True)
    paths = {e["key"]: download(e, directory) for e in meta["files"]}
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
        print(name, ingest(repo, name, args.workdir, every))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ["DATASETS", "EXTRA", "ingest", "record_metadata", "store_prefix"]

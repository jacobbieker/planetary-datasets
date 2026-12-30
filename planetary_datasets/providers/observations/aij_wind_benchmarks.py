"""AIJ Urban Wind Environment benchmark data, Cases A, C and E (wind-tunnel experiments).

``bkr/obs/urban/aij_wind_benchmarks.icechunk``: Kikumoto et al. 2026, Japan Architectural
Review, https://doi.org/10.1002/2475-8876.70083. The data are small and Zenodo versions are
immutable, so the three records are copied once:

* Case A (1:1:2 building model), record 15050148;
* Case C (simple blocks), record 15401792;
* Case E (Niigata), record 15429018, including ``BD_caseE.stl``.

Each case is a group ``caseA`` / ``caseC`` / ``caseE``:

* ``af``: the approach-flow profile (``AF_*.csv``), one row per height;
* ``rs``: the reference-measurement table (``RS_*.csv``), one row per point;
* ``lf_<sheet>``: every sheet of the laboratory workbook (``LF_*.xls``) as ``cell_number``
  (float, NaN where a cell is text or empty) and ``cell_text`` (string) grids, since the
  sheets are free-form layouts and not tables (read ``xlrd`` for ``.xls``; without it the
  workbook is kept as raw bytes only);
* ``raw``: every file of the record byte for byte (``uint8``, one array each, with the md5
  and size Zenodo publishes as attributes), including readmes, figures and the STL.

Root attributes carry the licence, the DOI and each record's id. Zenodo is the primary
source; github.com/Eddy3D-Dev/AIJ-Data-Validation is only a cross-check.

Licence: CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/); cite the paper above.
"""

from __future__ import annotations

import hashlib
import io
import re
import urllib.request
from typing import Dict, List

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

STORE_PREFIX = "bkr/obs/urban/aij_wind_benchmarks.icechunk"
API = "https://zenodo.org/api/records"
USER_AGENT = "planetary-datasets (aij benchmark)"
PAPER_DOI = "10.1002/2475-8876.70083"
RECORDS: Dict[str, str] = {"caseA": "15050148", "caseC": "15401792", "caseE": "15429018"}
LICENSE = "CC-BY-4.0 (https://creativecommons.org/licenses/by/4.0/)"
CITATION = (
    "Kikumoto et al. 2026, AIJ Urban Wind Environment benchmark, Japan Architectural Review, "
    f"https://doi.org/{PAPER_DOI}"
)
LEDGER = "cases_written"


def _get(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=120) as response:  # noqa: S310
        return response.read()


def list_files(record: str) -> List[dict]:
    """The record's files, from the Zenodo API: ``key``, ``size``, ``md5`` and ``url``."""
    import json

    meta = json.loads(_get(f"{API}/{record}"))
    return [
        {
            "key": f["key"],
            "size": int(f["size"]),
            "md5": f["checksum"].split(":", 1)[1],
            "url": f"{API}/{record}/files/{f['key']}/content",
        }
        for f in meta["files"]
    ]


def fetch_file(entry: dict) -> bytes:
    """One file, verified against Zenodo's published size and md5.

    Raises:
        RuntimeError: The download is not the file Zenodo describes.
    """
    body = _get(entry["url"])
    if len(body) != entry["size"] or hashlib.md5(body).hexdigest() != entry["md5"]:  # noqa: S324
        raise RuntimeError(f"aij: {entry['key']} does not match Zenodo's size or md5")
    return body


def _safe(name: str) -> str:
    return re.sub(r"[^0-9A-Za-z_]+", "_", name).strip("_")


def table_dataset(raw: bytes, index_name: str) -> xr.Dataset:
    """A numeric/text CSV as a dataset along ``index_name`` (columns keep their file names)."""
    frame = pd.read_csv(io.BytesIO(raw), encoding="utf-8-sig")
    data = {}
    for column in frame.columns:
        values = frame[column]
        name = _safe(column)
        if pd.api.types.is_numeric_dtype(values):
            data[name] = (index_name, values.to_numpy())
        else:
            data[name] = (index_name, values.astype(str).to_numpy(str))
    ds = xr.Dataset(data)
    for column in frame.columns:
        ds[_safe(column)].attrs["source_column"] = str(column)
    return ds


def workbook_datasets(raw: bytes) -> Dict[str, xr.Dataset]:
    """Each sheet of an ``.xls`` workbook as ``cell_number`` and ``cell_text`` grids.

    Raises:
        ImportError: ``xlrd`` is not installed.
    """
    book = pd.ExcelFile(io.BytesIO(raw), engine="xlrd")
    out = {}
    for sheet in book.sheet_names:
        grid = book.parse(sheet, header=None, dtype=object)
        number = grid.apply(pd.to_numeric, errors="coerce").to_numpy("float64")
        text = grid.map(lambda v: "" if pd.isna(v) else str(v)).to_numpy(str)
        ds = xr.Dataset(
            {"cell_number": (("row", "col"), number), "cell_text": (("row", "col"), text)}
        )
        ds.attrs["sheet_name"] = str(sheet)
        out[_safe(str(sheet)) or "sheet"] = ds
    return out


def write_case(
    session, case: str, record: str, files: Dict[str, bytes], entries: List[dict]
) -> None:
    """Write one case's tables and raw files into ``session``'s store."""
    store = session.store
    for entry in entries:
        key, body = entry["key"], files[entry["key"]]
        upper = key.upper()
        if upper.startswith("AF") and key.endswith(".csv"):
            table_dataset(body, "height").to_zarr(
                store, group=f"{case}/af", mode="w", consolidated=False
            )
        elif upper.startswith("RS") and key.endswith(".csv"):
            table_dataset(body, "point").to_zarr(
                store, group=f"{case}/rs", mode="w", consolidated=False
            )
        elif upper.startswith("LF") and key.endswith(".xls"):
            try:
                for sheet, ds in workbook_datasets(body).items():
                    ds.to_zarr(store, group=f"{case}/lf_{sheet}", mode="w", consolidated=False)
            except ImportError:
                logger.warning(f"aij: xlrd missing, {key} kept as raw bytes only")
    group = zarr.open_group(store, path=f"{case}/raw", mode="a", zarr_format=3)
    for entry in entries:
        array = group.create_array(
            _safe(entry["key"]),
            shape=(entry["size"],),
            chunks=(min(entry["size"], 4 << 20),),
            dtype="uint8",
            dimension_names=(f"{_safe(entry['key'])}_byte",),
        )
        array[:] = np.frombuffer(files[entry["key"]], dtype="uint8")
        array.attrs.update({"file_name": entry["key"], "md5": entry["md5"], "size": entry["size"]})
    group.attrs.update({"zenodo_record": record, "zenodo_doi": f"10.5281/zenodo.{record}"})


def ingest(repo: icechunk.Repository, cases: Dict[str, str] | None = None) -> List[str]:
    """Copy the cases not yet in ``repo``; returns the cases written (append only)."""
    cases = cases or RECORDS
    written = []
    for case, record in cases.items():
        done = set(_ledger(repo))
        if case in done:
            continue
        entries = list_files(record)
        files = {e["key"]: fetch_file(e) for e in entries}
        session = repo.writable_session("main")
        write_case(session, case, record, files, entries)
        root = zarr.open_group(session.store, mode="a", zarr_format=3)
        root.attrs.update(
            {
                "license": LICENSE,
                "attribution": CITATION,
                "source": "https://zenodo.org (records " + ", ".join(RECORDS.values()) + ")",
                LEDGER: sorted(done | {case}),
            }
        )
        session.commit(f"aij: {case} (Zenodo {record})")
        logger.info(f"aij: wrote {case} from Zenodo {record}")
        written.append(case)
    return written


def _ledger(repo: icechunk.Repository) -> List[str]:
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    except (zarr.errors.GroupNotFoundError, FileNotFoundError, KeyError):
        return []
    return list(root.attrs.get(LEDGER, []))


def main() -> int:
    """Command line: copy the three cases into the configured store, skipping done ones."""
    from planetary_datasets.config import get_config

    print(ingest(get_config().icechunk_repo(STORE_PREFIX)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "RECORDS",
    "STORE_PREFIX",
    "fetch_file",
    "ingest",
    "list_files",
    "table_dataset",
    "workbook_datasets",
]

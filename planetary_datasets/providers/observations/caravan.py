"""Caravan: a global community dataset for large-sample hydrology.

Caravan (Kratzert et al. 2023, https://doi.org/10.1038/s41597-023-01975-w) joins
catchment-aggregated ERA5-Land forcing and states, observed daily streamflow and
HydroATLAS / climate-index attributes for catchments of several national "CAMELS"-type
datasets. This module mirrors the netCDF release, Zenodo record 15529786 (version 1.6),
into one icechunk store, :data:`STORE_PREFIX`, with a group per source dataset
(:data:`SUBSETS`). Each group holds

* ``(gauge, time)`` variables: the 40 daily series of the release (``streamflow`` in
  mm d-1 and the ERA5-Land derived forcing, state and potential-evaporation series), on a
  common daily axis :data:`TIME_START` to :data:`TIME_END` (NaN outside a gauge's span);
* ``(gauge,)`` variables: every column of the release's three attribute tables, prefixed
  ``caravan_``, ``hydroatlas_`` and ``other_`` (gauge name, latitude, longitude, area,
  country, climate indices, HydroATLAS descriptors).

The archive is read as one stream (it is a 25 GB ``.tar.gz``); gauges are written
:data:`BATCH` at a time and each batch is ledgered, so a rerun resumes.

Licences. The Caravan data are CC BY 4.0; the licence of each source dataset's streamflow
and the ERA5-Land and HydroATLAS terms are recorded per group (:data:`SUBSETS`) from the
release's ``licenses/`` folder. Every subset of release 1.6 allows redistribution; LamaH-CE
is CC BY-SA 4.0, so a copy of it is share-alike, and CAMELS-GB is under the Open
Government Licence v3.
"""

from __future__ import annotations

import hashlib
import io
import pathlib
import tarfile
from typing import Dict, Iterator, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common import multidim

ZENODO_RECORD = "15529786"
ARCHIVE_NAME = "Caravan-nc.tar.gz"
ARCHIVE_URL = f"https://zenodo.org/api/records/{ZENODO_RECORD}/files/{ARCHIVE_NAME}/content"
STORE_PREFIX = "bkr/obs/caravan.icechunk"
#: Gauges per write.
BATCH = 256
#: The common daily axis every gauge is reindexed to (release 1.6 spans 1951 to 2023).
TIME_START = pd.Timestamp("1950-01-01")
TIME_END = pd.Timestamp("2025-12-31")

CC_BY = "CC-BY-4.0 (http://creativecommons.org/licenses/by/4.0/)"
#: Source dataset of each group, its streamflow licence and citation (from licenses/).
SUBSETS: Dict[str, Dict[str, str]] = {
    "camels": {
        "source": "CAMELS (US), Newman et al. 2015, https://doi.org/10.5065/D6MW2F4D",
        "license": CC_BY,
    },
    "camelsaus": {
        "source": "CAMELS-AUS v2, Fowler et al. 2024, https://doi.org/10.5281/zenodo.14289037",
        "license": CC_BY,
    },
    "camelsbr": {
        "source": "CAMELS-BR, Chagas et al. 2020, https://doi.org/10.5281/zenodo.3964745",
        "license": CC_BY,
    },
    "camelscl": {
        "source": "CAMELS-CL, Alvarez-Garreton et al. 2018, https://doi.org/10.1594/PANGAEA.894885",
        "license": CC_BY,
    },
    "camelsgb": {
        "source": "CAMELS-GB, Coxon et al. 2020, https://doi.org/10.5285/8344e4f3-d2ea-44f5-8afa-86d2987543a9",
        "license": "Open Government Licence v3 "
        "(http://www.nationalarchives.gov.uk/doc/open-government-licence); contains data "
        "supplied by Natural Environment Research Council",
    },
    "hysets": {
        "source": "HYSETS, Arsenault et al. 2020, https://doi.org/10.1038/s41597-020-00583-2",
        "license": CC_BY,
    },
    "lamah": {
        "source": "LamaH-CE, Klingler et al. 2021, https://doi.org/10.5281/zenodo.5153305",
        "license": "CC-BY-SA-4.0 (https://creativecommons.org/licenses/by-sa/4.0/), "
        "share-alike applies to the LamaH-CE data",
    },
}
ATTRIBUTE_FILES = {
    "caravan": "attributes_caravan_{}.csv",
    "hydroatlas": "attributes_hydroatlas_{}.csv",
    "other": "attributes_other_{}.csv",
}
STORE_ATTRS = {
    "title": "Caravan - a global community dataset for large-sample hydrology (netCDF 1.6)",
    "source": f"https://zenodo.org/records/{ZENODO_RECORD}",
    "institution": "Kratzert et al., Google Research and contributors",
    "license": "CC-BY-4.0 (Caravan); per-group streamflow licences in each group's attributes",
    "attribution": "Kratzert, F., Nearing, G., Addor, N. et al. Caravan - A global community "
    "dataset for large-sample hydrology. Sci Data 10, 61 (2023). "
    "https://doi.org/10.1038/s41597-023-01975-w. Contains modified Copernicus Climate "
    "Change Service information (ERA5-Land, Copernicus licence, "
    "https://doi.org/10.24381/cds.e2161bac); neither the European Commission nor ECMWF is "
    "responsible for any use of it. HydroATLAS attributes: Linke et al. 2019, CC-BY-4.0, "
    "https://doi.org/10.1038/s41597-019-0300-6.",
}


def time_axis() -> pd.DatetimeIndex:
    """The daily axis of every group."""
    return pd.date_range(TIME_START, TIME_END, freq="D")


def read_attributes(tar_path: str | pathlib.Path) -> Dict[str, pd.DataFrame]:
    """Each subset's three attribute tables joined on ``gauge_id`` (columns prefixed).

    Reads the archive up to the end of its ``attributes/`` entries, which precede the
    time series.
    """
    tables: Dict[Tuple[str, str], pd.DataFrame] = {}
    with tarfile.open(tar_path, "r|gz") as tar:
        for member in tar:
            parts = pathlib.PurePosixPath(member.name).parts
            if "timeseries" in parts:
                break
            if "attributes" not in parts or not member.isfile() or not member.name.endswith(".csv"):
                continue
            subset = parts[-2]
            kind = parts[-1].removeprefix("attributes_").rsplit("_", 1)[0]
            raw = io.BytesIO(tar.extractfile(member).read())
            table = pd.read_csv(raw, dtype={"gauge_id": str})
            tables[(subset, kind)] = table.set_index("gauge_id")
    out = {}
    for subset in SUBSETS:
        frames = []
        for kind in ATTRIBUTE_FILES:
            table = tables.get((subset, kind))
            if table is not None:
                frames.append(table.add_prefix(f"{kind}_"))
        if frames:
            out[subset] = pd.concat(frames, axis=1)
    return out


def iter_gauges(tar_path: str | pathlib.Path) -> Iterator[Tuple[str, str, bytes]]:
    """``(subset, gauge_id, netCDF bytes)`` for every gauge file, in archive order."""
    with tarfile.open(tar_path, "r|gz") as tar:
        for member in tar:
            parts = pathlib.PurePosixPath(member.name).parts
            if not (member.isfile() and member.name.endswith(".nc") and "timeseries" in parts):
                continue
            yield parts[-2], pathlib.PurePosixPath(member.name).stem, tar.extractfile(member).read()


def gauge_series(raw: bytes, axis: pd.DatetimeIndex) -> xr.Dataset:
    """One gauge's netCDF (version 3, read with scipy) on ``axis``, ``time`` named.

    Raises:
        ValueError: The file holds dates outside ``axis``.
    """
    ds = xr.open_dataset(io.BytesIO(raw), engine="scipy").load()
    ds = ds.rename({"date": "time"})
    if ds["time"].min().values < np.datetime64(axis[0]) or ds["time"].max().values > np.datetime64(
        axis[-1]
    ):
        raise ValueError("caravan: gauge dates outside the store axis")
    ds.attrs = {}
    return ds.reindex(time=axis).astype("float32")


def batch_dataset(
    ids: List[str], series: List[xr.Dataset], attributes: pd.DataFrame | None
) -> xr.Dataset:
    """A batch of gauges as one dataset on ``gauge`` and ``time``."""
    ds = xr.concat(series, dim=pd.Index(ids, name="gauge"), join="exact")
    ds = ds.assign_coords(gauge_id=("gauge", np.array(ids, dtype=str)))
    if attributes is not None:
        rows = attributes.reindex(ids)
        for column in rows.columns:
            values = rows[column]
            if values.dtype == object:
                ds[column] = ("gauge", values.fillna("").astype(str).to_numpy(str))
            else:
                ds[column] = ("gauge", values.to_numpy("float64"))
    return ds.reset_coords("gauge_id")


def describe_group(ds: xr.Dataset, subset: str, first: bool) -> xr.Dataset:
    """Group attributes (source dataset and licence) on the group's first batch."""
    if first:
        ds.attrs.update(SUBSETS[subset], subset=subset)
    ds["streamflow"].attrs.update(units="mm d-1", long_name="observed streamflow, area-normalised")
    return ds


def ingest_caravan(
    archive: str | pathlib.Path,
    repo: icechunk.Repository,
    subsets: List[str] | None = None,
    batch: int = BATCH,
) -> int:
    """Write the archive's gauges into ``repo``, a group per subset.

    Batches already in a group's ledger are skipped, so an interrupted run resumes.

    Args:
        archive: Local ``Caravan-nc.tar.gz``.
        repo: The store, opened for writing.
        subsets: Groups to write; default all of :data:`SUBSETS`.
        batch: Gauges per write.

    Returns:
        Number of batches written.
    """
    wanted = list(subsets) if subsets is not None else list(SUBSETS)
    attributes = read_attributes(archive)
    unknown = [s for s in wanted if s not in SUBSETS]
    if unknown:
        raise ValueError(f"caravan: unknown subset(s) {unknown}")
    lacking = [s for s in wanted if s not in attributes] if subsets is not None else []
    if lacking:
        raise ValueError(f"caravan: no attribute tables in the archive for {lacking}")
    checked: set = set()
    axis = time_axis()
    written = 0
    pending: Dict[str, Tuple[List[str], List[xr.Dataset]]] = {s: ([], []) for s in wanted}
    counts = dict.fromkeys(wanted, 0)
    done = {s: multidim.ledger(repo, s) for s in wanted}

    def flush(subset: str) -> None:
        nonlocal written
        ids, series = pending[subset]
        if not ids:
            return
        label = f"{subset}:{counts[subset]:05d}"
        counts[subset] += 1
        pending[subset] = ([], [])
        if label in done[subset]:
            return
        ds = describe_group(
            batch_dataset(ids, series, attributes.get(subset)), subset, label.endswith(":00000")
        )
        written += multidim.append_partition(
            repo, ds, label, fixed_dims=("time",), label=f"caravan/{subset}", group=subset
        )

    for subset, gauge, raw in iter_gauges(archive):
        if subset not in pending:
            continue
        if subset not in checked:
            check_attribute_kinds(subset, attributes.get(subset))
            checked.add(subset)
        ids, series = pending[subset]
        if f"{subset}:{counts[subset]:05d}" in done[subset]:
            ids.append(gauge)
            series.append(None)
        else:
            ids.append(gauge)
            series.append(gauge_series(raw, axis))
        if len(ids) >= batch:
            flush(subset)
    for subset in wanted:
        flush(subset)
    write_store_attrs(repo)
    logger.info(f"caravan: wrote {written} batch(es)")
    return written


def check_attribute_kinds(subset: str, table: pd.DataFrame | None) -> None:
    """Refuse a subset whose attribute tables are not all there.

    Raises:
        ValueError: The subset has no attribute table, or lacks one of
            :data:`ATTRIBUTE_FILES`' kinds (``caravan``, ``hydroatlas``, ``other``).
    """
    columns = [] if table is None else list(table.columns)
    lacking = [k for k in ATTRIBUTE_FILES if not any(c.startswith(f"{k}_") for c in columns)]
    if lacking:
        raise ValueError(f"caravan: subset {subset!r} has no {lacking} attribute table(s)")


def write_store_attrs(repo: icechunk.Repository) -> bool:
    """Put :data:`STORE_ATTRS` on the store's root group; False if they are already there."""
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    if all(root.attrs.get(key) == value for key, value in STORE_ATTRS.items()):
        return False
    root.attrs.update(STORE_ATTRS)
    session.commit("caravan: store attributes", rebase_with=icechunk.ConflictDetector())
    return True


def expected_archive() -> Tuple[int, str]:
    """The release's size in bytes and md5 of :data:`ARCHIVE_NAME`, from the Zenodo record."""
    import requests

    response = requests.get(
        f"https://zenodo.org/api/records/{ZENODO_RECORD}",
        headers={"User-Agent": "planetary-datasets (caravan)"},
        timeout=60,
    )
    response.raise_for_status()
    for entry in response.json()["files"]:
        if entry["key"] == ARCHIVE_NAME:
            algorithm, _, digest = entry["checksum"].partition(":")
            if algorithm != "md5":
                raise RuntimeError(f"caravan: unexpected checksum type {algorithm!r}")
            return int(entry["size"]), digest
    raise RuntimeError(f"caravan: {ARCHIVE_NAME} is not in Zenodo record {ZENODO_RECORD}")


def verify_archive(path: str | pathlib.Path, size: int, md5: str) -> None:
    """Check a file's size and md5.

    Raises:
        RuntimeError: The size or the md5 differs, so the download is damaged.
    """
    path = pathlib.Path(path)
    if path.stat().st_size != size:
        raise RuntimeError(f"caravan: {path.name} is {path.stat().st_size} bytes, expected {size}")
    digest = hashlib.md5()  # noqa: S324 - Zenodo publishes md5; this is an integrity check
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 24), b""):
            digest.update(block)
    if digest.hexdigest() != md5:
        raise RuntimeError(f"caravan: {path.name} md5 {digest.hexdigest()}, expected {md5}")


def _verify_or_set_aside(dest: pathlib.Path) -> None:
    """Verify ``dest``; on a mismatch rename it ``.corrupt`` so a rerun downloads afresh."""
    expected = expected_archive()  # a failed lookup must not touch the archive
    try:
        verify_archive(dest, *expected)
    except RuntimeError:
        dest.rename(dest.with_name(dest.name + ".corrupt"))
        raise


def download_archive(
    dest: str | pathlib.Path, url: str = ARCHIVE_URL, verify: bool = True
) -> pathlib.Path:
    """Download the archive to ``dest``, resuming a partial file, then verify it.

    Args:
        dest: Where to write the archive.
        url: The archive's address.
        verify: Check the finished file's size and md5 against the Zenodo record.

    Raises:
        RuntimeError: The server does not honour the resume request, or the finished
            file's size or md5 is not the record's.
    """
    import requests

    dest = pathlib.Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    have = dest.stat().st_size if dest.exists() else 0
    headers = {"User-Agent": "planetary-datasets (caravan)"}
    if have:
        headers["Range"] = f"bytes={have}-"
    with requests.get(url, headers=headers, stream=True, timeout=120) as response:
        if response.status_code == 416:
            if verify:
                _verify_or_set_aside(dest)
            return dest
        response.raise_for_status()
        if have and response.status_code != 206:
            raise RuntimeError("caravan: server ignored the resume request")
        with open(dest, "ab" if have else "wb") as handle:
            for block in response.iter_content(1 << 20):
                handle.write(block)
    if verify:
        _verify_or_set_aside(dest)
    return dest


__all__ = [
    "ARCHIVE_URL",
    "BATCH",
    "STORE_PREFIX",
    "SUBSETS",
    "download_archive",
    "expected_archive",
    "ingest_caravan",
    "read_attributes",
    "verify_archive",
    "write_store_attrs",
]

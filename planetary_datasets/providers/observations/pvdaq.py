"""NREL PVDAQ photovoltaic system time series (OEDI), one Icechunk group per PV system.

Source: ``s3://oedi-data-lake/pvdaq/parquet`` (AWS Open Data, us-west-2, anonymous; OEDI
submission 4568, doi:10.25984/1846021): long-format Hive-partitioned Parquet
(``pvdata/system_id=/year=/month=/day=``, columns ``measured_on, metric_id, value``) plus the
tables ``metrics``, ``system``, ``site``, ``mount``, ``inverters``, ``modules``, ``meters`` and
``other-instruments``, ~157 systems, 18 GB, 2000 on. Not on Source Cooperative or
dynamical.org (full catalogue checked 2026-12-22). A Parquet table cannot be referenced
virtually from Zarr, so the series are pivoted and copied.

Store ``bkr/obs/pvdaq.icechunk``: group ``system_<id>`` with ``time`` (``measured_on`` as
published, no timezone is stated in the files) and one float32 variable per metric, named
``<sensor_name>__<metric_id>`` (the ``standard_name`` of the ``metrics`` table; units and
``common_name`` as variable attributes). The system, site, mount, inverter, module, meter
and instrument rows are JSON attributes of the group. Systems differ in sensors and span,
hence groups.

Licence: CC BY 4.0 (OEDI submission 4568, https://data.openei.org/submissions/4568).
Attribution: NREL / DOE OEDI, "Photovoltaic Data Acquisition (PVDAQ) Public Datasets",
doi:10.25984/1846021.

    python -m planetary_datasets.providers.observations.pvdaq [--systems 10 1199]
"""

from __future__ import annotations

import argparse
import json

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

STORE_PREFIX = "bkr/obs/pvdaq.icechunk"
ROOT = "oedi-data-lake/pvdaq/parquet"
SOURCE_URL = "https://data.openei.org/submissions/4568"
LICENSE = "CC BY 4.0"
CITATION = (
    "National Renewable Energy Laboratory (NREL), OEDI Photovoltaic Data Acquisition (PVDAQ) "
    "Public Datasets, doi:10.25984/1846021"
)
TABLES = ("system", "site", "mount", "inverters", "modules", "meters", "other-instruments")


def filesystem():
    import pyarrow.fs as pafs

    return pafs.S3FileSystem(anonymous=True, region="us-west-2")


def table(name: str, root: str = ROOT, fs=None) -> pd.DataFrame:
    import pyarrow.dataset as ds

    return ds.dataset(f"{root}/{name}/", filesystem=fs, format="parquet").to_table().to_pandas()


def system_ids(root: str = ROOT, fs=None) -> list[int]:
    """System ids with a ``pvdata/system_id=<id>`` directory."""
    import pyarrow.fs as pafs

    fs = fs or pafs.LocalFileSystem()
    infos = fs.get_file_info(pafs.FileSelector(f"{root}/pvdata", recursive=False))
    return sorted(
        int(i.base_name.split("=")[1]) for i in infos if i.base_name.startswith("system_id=")
    )


def pivot(long: pd.DataFrame, metrics: pd.DataFrame) -> xr.Dataset:
    """``time`` x metric float32 dataset from ``(measured_on, metric_id, value)`` rows."""
    wide = (
        long.drop_duplicates(["measured_on", "metric_id"], keep="last")
        .pivot(index="measured_on", columns="metric_id", values="value")
        .sort_index()
        .astype("float32")
    )
    info = metrics.drop_duplicates("metric_id").set_index("metric_id")
    out = {}
    for mid in wide.columns:
        row = info.loc[mid] if mid in info.index else None
        name = (
            str(row["standard_name"])
            if row is not None and row["standard_name"]
            else f"metric__{mid}"
        )
        attrs = {"metric_id": int(mid)}
        if row is not None:
            attrs.update(
                {
                    k: str(row[k])
                    for k in (
                        "sensor_name",
                        "common_name",
                        "units",
                        "raw_units",
                        "aggregation_type",
                    )
                    if row[k] not in (None, "")
                }
            )
        out[name] = ("time", wide[mid].to_numpy(), attrs)
    return xr.Dataset(out, coords={"time": wide.index.to_numpy().astype("datetime64[ns]")})


def read_system(sid: int, root: str = ROOT, fs=None, workers: int = 32) -> pd.DataFrame:
    """All ``(measured_on, metric_id, value)`` rows of a system; its many small files read concurrently."""
    from concurrent.futures import ThreadPoolExecutor

    import pyarrow as pa
    import pyarrow.dataset as ds

    d = ds.dataset(
        f"{root}/pvdata/system_id={sid}/", filesystem=fs, format="parquet", partitioning="hive"
    )
    cols = ["measured_on", "metric_id", "value"]
    with ThreadPoolExecutor(workers) as ex:
        parts = list(ex.map(lambda f: f.to_table(columns=cols), d.get_fragments()))
    return pa.concat_tables(parts).to_pandas() if parts else pd.DataFrame(columns=cols)


def system_attrs(sid: int, tables: dict[str, pd.DataFrame]) -> dict:
    out = {}
    for name, df in tables.items():
        if "system_id" in df.columns:
            rows = df[df["system_id"].astype("int64") == sid]
            out[name] = json.dumps(json.loads(rows.to_json(orient="records", date_format="iso")))
    return out


def write_system(repo, sid: int, ds: xr.Dataset, attrs: dict) -> None:
    from planetary_datasets.common.store import has_committed_data

    session = repo.writable_session("main")
    if not has_committed_data(repo):
        xr.Dataset(
            attrs={
                "title": "NREL PVDAQ photovoltaic system time series",
                "source": "OEDI PVDAQ, s3://oedi-data-lake/pvdaq/parquet",
                "source_url": SOURCE_URL,
                "license": LICENSE,
                "citation": CITATION,
                "attribution": CITATION,
                "time_basis": "measured_on as published; no timezone stated",
            }
        ).to_zarr(session.store, mode="w", consolidated=False)
    ds = ds.assign_attrs(attrs, license=LICENSE, citation=CITATION)
    ds.to_zarr(session.store, group=f"system_{sid}", mode="w", consolidated=False)
    session.commit(f"PVDAQ system {sid}")


def run(repo, systems=None, root: str = ROOT, fs=None) -> int:
    """Write each system not yet in the store; returns systems written."""
    import zarr

    from planetary_datasets.common.store import has_committed_data

    have = set()
    if has_committed_data(repo):
        have = set(zarr.open_group(repo.readonly_session("main").store, mode="r").group_keys())
    metrics = table("metrics", root, fs)
    tables = {t: table(t, root, fs) for t in TABLES}
    n = 0
    for sid in systems or system_ids(root, fs):
        if f"system_{sid}" in have:
            continue
        long = read_system(sid, root, fs)
        if long.empty:
            continue
        ds = pivot(long, metrics[metrics["system_id"] == sid])
        write_system(repo, sid, ds, system_attrs(sid, tables))
        logger.info(f"system {sid}: {ds.sizes['time']} times, {len(ds.data_vars)} metrics")
        n += 1
    return n


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--systems", type=int, nargs="*")
    a = p.parse_args(argv)
    from planetary_datasets.config import get_config

    run(get_config().icechunk_repo(STORE_PREFIX), a.systems, ROOT, filesystem())


if __name__ == "__main__":
    main()

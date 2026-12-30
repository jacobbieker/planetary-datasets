"""LEHD LODES8 workplace (WAC), residence (RAC) and origin-destination (OD) tract totals.

Three stores under ``bkr/obs/demographics/``: ``lodes8_wac.icechunk`` (jobs by workplace
tract), ``lodes8_rac.icechunk`` (jobs by residence tract) and ``lodes8_od.icechunk`` (home
tract -> work tract commuting flows, both ends in the same state, the ``main`` files). All use
job type JT00 (all jobs) and, for WAC/RAC, segment S000 (all workers); one year per
partition, ``time`` = January 1 of the data year, 2002 onward (states join the series in
different years; a state with no file for a year is skipped).

Census blocks are aggregated to tracts by summing: ``w_geocode`` / ``h_geocode`` are 15-digit
block FIPS codes (state 2 + county 3 + tract 6 + block 4) and the tract is their first 11
digits, i.e. ``geocode // 10000``. Tract ids are stored as int64 (``tract``, ``w_tract``,
``h_tract``); zero-pad to 11 digits to get the FIPS string. Block-level files hold millions
of rows a year, so blocks are not kept; the original block files remain at the source.

WAC/RAC columns are the LODES job counts: ``C000`` total, ``CA`` age, ``CE`` earnings,
``CNS`` NAICS sector, ``CR`` race, ``CT`` ethnicity, ``CD`` education, ``CS`` sex, ``CFA``
firm age and ``CFS`` firm size (WAC only). OD columns: ``S000`` total and ``SA``/``SE``/``SI``
age, earnings and industry-group splits. See the LODES technical documentation.

Source: https://lehd.ces.census.gov/data/lodes/LODES8/ (no key). Licence: U.S. Census Bureau
LEHD public-use data, a U.S. Government work in the public domain (17 U.S.C. 105); cite
"U.S. Census Bureau, LEHD Origin-Destination Employment Statistics (LODES), version 8".
"""

from __future__ import annotations

import gzip
import io
import pathlib
import re
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.common.row_dim import ROW_DIM
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

BASE = "https://lehd.ces.census.gov/data/lodes/LODES8"
USER_AGENT = "planetary-datasets (lodes8)"
FIRST_YEAR = "2002-01-01"
TECH_DOC = "LODESTechDoc8.5.pdf"
TECH_DOC_URL = f"{BASE}/{TECH_DOC}"
#: States and DC; Puerto Rico has only partial RAC and no WAC/OD.
STATES = (
    "ak al ar az ca co ct dc de fl ga hi ia id il in ks ky la ma md me mi mn mo ms mt nc nd ne "
    "nh nj nm nv ny oh ok or pa ri sc sd tn tx ut va vt wa wi wv wy"
).split()
JOBS = "JT00"
LICENSE = (
    "U.S. Census Bureau LEHD LODES public-use data: a U.S. Government work in the public "
    "domain (17 U.S.C. 105)."
)
CITATION = (
    "U.S. Census Bureau, Longitudinal Employer-Household Dynamics Program, LEHD "
    "Origin-Destination Employment Statistics (LODES) version 8, "
    "https://lehd.ces.census.gov/data/lodes/"
)

_SEG = "CA01 CA02 CA03 CE01 CE02 CE03".split()
_NS = [f"CNS{i:02d}" for i in range(1, 21)]
_DEMO = "CR01 CR02 CR03 CR04 CR05 CR07 CT01 CT02 CD01 CD02 CD03 CD04 CS01 CS02".split()
_FIRM = [f"CFA0{i}" for i in range(1, 6)] + [f"CFS0{i}" for i in range(1, 6)]
WAC_COLUMNS = ["C000", *_SEG, *_NS, *_DEMO, *_FIRM]
RAC_COLUMNS = ["C000", *_SEG, *_NS, *_DEMO]
OD_COLUMNS = "S000 SA01 SA02 SA03 SE01 SE02 SE03 SI01 SI02 SI03".split()


def read_gz(url: str, dest: pathlib.Path) -> pathlib.Path | None:
    """Download ``url`` to ``dest``; None when the state has no such file (404)."""
    with requests.get(url, headers={"User-Agent": USER_AGENT}, stream=True, timeout=(30, 600)) as r:
        if r.status_code == 404:
            return None
        r.raise_for_status()
        with open(dest, "wb") as fh:
            for block in r.iter_content(1 << 20):
                fh.write(block)
    return dest


def tract_totals(
    path: str, keys: dict[str, str], columns: list[str], chunk: int = 5_000_000
) -> pd.DataFrame:
    """Sum a LODES block file to tracts.

    Args:
        path: ``.csv.gz`` block file.
        keys: ``{geocode column: output tract column}`` (one for WAC/RAC, two for OD).
        columns: Count columns to keep, in output order.
        chunk: Rows read at a time.

    Returns:
        Frame of tract ids (int64) and int32 sums, sorted by tract.
    """
    parts = []
    dtypes = {k: "int64" for k in keys} | {c: "int32" for c in columns}
    for df in pd.read_csv(path, usecols=[*keys, *columns], dtype=dtypes, chunksize=chunk):
        for geo, out in keys.items():
            df[out] = df.pop(geo) // 10000
        parts.append(df.groupby(list(keys.values()), sort=False).sum())
    if not parts:
        return pd.DataFrame(columns=[*keys.values(), *columns])
    total = pd.concat(parts).groupby(level=list(range(len(keys)))).sum()
    return total.reset_index().sort_values(list(keys.values()), kind="stable")


def to_dataset(table: pd.DataFrame, year: int, columns: list[str], kind: str) -> xr.Dataset:
    """Tract totals -> dataset on ``time`` (the data year, repeated per row)."""
    stamp = np.datetime64(f"{year}-01-01", "ns")
    ids = [c for c in table.columns if c not in columns]
    data = {c: ("time", table[c].to_numpy("int64")) for c in ids}
    for c in columns:
        data[c] = ("time", table[c].to_numpy("int32"))
    ds = xr.Dataset(data, coords={"time": np.full(len(table), stamp, dtype="datetime64[ns]")})
    for c in ids:
        ds[c].attrs = {"long_name": f"{c} 11-digit tract FIPS as integer (zero-pad to 11)"}
    ds["time"].attrs = {"long_name": "LODES data year (January 1)"}
    ds.attrs = {
        "title": f"LEHD LODES8 {kind} tract totals, job type {JOBS}",
        "source": "U.S. Census Bureau LEHD LODES version 8",
        "source_url": BASE + "/",
        "license": LICENSE,
        "citation": CITATION,
        "attribution": "U.S. Census Bureau, LEHD",
        "technical_documentation": TECH_DOC_URL,
        "tech_doc_version": re.sub(r"[^0-9.]", "", TECH_DOC).strip("."),
        "geocode_note": (
            "w_geocode/h_geocode are 15-digit census block FIPS (2020 blocks); tract = first 11 "
            "digits = geocode // 10000; values are sums over blocks"
        ),
        "job_type": JOBS,
        "snapshot_date": pd.Timestamp.now("UTC").strftime("%Y-%m-%d"),
    }
    return ds


class _LodesProvider(PointObservationProvider):
    """One partition per data year, all states."""

    append_dim = "time"
    #: New stores put rows on an unindexed ``observation`` dimension (``common.row_dim``).
    row_dim = ROW_DIM
    partition_freq = "YS"
    kind: str
    file_stub: str
    keys: dict[str, str]
    columns: list[str]
    states = STATES

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download every state's file for the year; ``[]`` when none exist."""
        year = self.partition_bounds(it)[0].year
        dest = (
            pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("lodes8", str(year))
        )
        paths = []
        for st in self.states:
            name = f"{st}_{self.file_stub}_{year}.csv.gz"
            got = read_gz(f"{BASE}/{st}/{self.kind}/{name}", dest / name)
            if got is not None:
                paths.append(str(got))
        logger.info(f"LODES8 {self.kind} {year}: {len(paths)} state files")
        return paths

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Sum each state's blocks to tracts and stack the states."""
        start, end = self.partition_bounds(it)
        tables = []
        for path in input_files:
            tables.append(tract_totals(path, self.keys, self.columns))
            pathlib.Path(path).unlink(missing_ok=True)
        table = pd.concat(tables, ignore_index=True)
        ds = to_dataset(table, start.year, self.columns, self.kind)
        return clip_to_window(ds, start, end)


class LodesWACProvider(_LodesProvider):
    """Jobs by workplace tract."""

    name = "lodes8-wac"
    store_prefix = "bkr/obs/demographics/lodes8_wac.icechunk"
    kind = "wac"
    file_stub = f"wac_S000_{JOBS}"
    keys = {"w_geocode": "tract"}
    columns = WAC_COLUMNS


class LodesRACProvider(_LodesProvider):
    """Jobs by residence tract."""

    name = "lodes8-rac"
    store_prefix = "bkr/obs/demographics/lodes8_rac.icechunk"
    kind = "rac"
    file_stub = f"rac_S000_{JOBS}"
    keys = {"h_geocode": "tract"}
    columns = RAC_COLUMNS


class LodesODProvider(_LodesProvider):
    """Home-tract to work-tract commuting flows (in-state)."""

    name = "lodes8-od"
    store_prefix = "bkr/obs/demographics/lodes8_od.icechunk"
    kind = "od"
    file_stub = f"od_main_{JOBS}"
    keys = {"h_geocode": "h_tract", "w_geocode": "w_tract"}
    columns = OD_COLUMNS

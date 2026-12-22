"""Climate TRACE asset-level monthly emissions (v5.x sector packages, CO2e 100-year GWP).

Source: ``downloads.climatetrace.org/latest/sector_packages/co2e_100yr/<sector>.zip``. Each
package holds, per subsector, a long ``*_emissions_sources_*.csv`` (one row per asset per
month). One Icechunk repository is written per release, ``bkr/obs/emissions/climate_trace_<ver>``,
with one Zarr group per ``<sector>/<subsector>`` and dimensions ``(asset, time)``.

Licence (https://climatetrace.org/terms): CC BY 4.0 "with the exception of external
datasets". Country-level files (EDGAR, FAOSTAT, CEDS) and the ownership files (GEM data)
are never read. Asset rows whose original source is EPA FLIGHT or the Israel PRTR carry
their own terms and are dropped unless ``include_external=True``. Ownership and confidence
files are not ingested.

Writes are append-only: a group that exists is never replaced.
"""

from __future__ import annotations

import io
import re
import zipfile
from typing import Iterable

import numpy as np
import pandas as pd
import xarray as xr

URL = "https://downloads.climatetrace.org/latest/sector_packages/co2e_100yr/{sector}.zip"
SECTORS = ("power", "manufacturing", "fossil_fuel_operations", "mineral_extraction")
#: ``other2`` (the "Data source" tag) values whose rows carry external terms.
EXTERNAL_SOURCES = ("epa-flight", "isreal-prtr", "israel-prtr", "e-prtr", "eprtr")

LICENSE_TEXT = (
    "The emissions data and associated metadata has been made available via Climate TRACE "
    "under the Creative Commons Attribution 4.0 International License (CC BY 4.0), with the "
    "exception of external datasets listed below. Source-level emissions estimates for some "
    "sources in 'Other manufacturing' sector from: European Pollutant Release and Transfer "
    "Register, US EPA FLIGHT dataset, Israel Pollutant Release and Transfer Register. "
    "(https://climatetrace.org/terms)"
)
ATTRS = {
    "license": "CC BY 4.0 with exceptions: " + LICENSE_TEXT,
    "license_url": "https://climatetrace.org/terms",
    "source": "Climate TRACE sector packages (co2e_100yr)",
    "source_url": "https://climatetrace.org/data",
    "citation": "Climate TRACE Coalition. Climate TRACE emissions data. https://climatetrace.org",
    "attribution": "Climate TRACE (CC BY 4.0). Rows from external sources removed; see license.",
    "gas": "co2e_100yr (tonnes CO2e, IPCC AR6 100-year GWP)",
}
_STATIC = (
    "source_name",
    "source_type",
    "iso3_country",
    "activity_units",
    "emissions_factor_units",
    "capacity_units",
)
_SERIES = ("emissions_quantity", "activity", "emissions_factor", "capacity", "capacity_factor")


def store_prefix(version: str) -> str:
    """Store prefix for a release, e.g. ``5_10_0`` -> ``bkr/obs/emissions/climate_trace_v5_10_0.icechunk``."""
    return f"bkr/obs/emissions/climate_trace_v{version}.icechunk"


def subsector_tables(
    zip_path, include_external: bool = False
) -> Iterable[tuple[str, str, pd.DataFrame, int]]:
    """Yield ``(subsector, version, table, dropped_count)`` for each asset-level CSV.

    Args:
        zip_path: Sector package path.
        include_external: Keep rows from sources with their own terms (default drops them).

    Returns:
        Tuples with the rows dropped for external terms as the last item.
    """
    pat = re.compile(r"DATA/(.+)_emissions_sources_v(\d+_\d+_\d+)\.csv$")
    with zipfile.ZipFile(zip_path) as z:
        for name in z.namelist():
            m = pat.match(name)
            if not m:
                continue
            with z.open(name) as f:
                df = pd.read_csv(io.TextIOWrapper(f, "utf-8"), low_memory=False)
            n = 0
            if not include_external:
                tag = (
                    df["other2"].astype(str).str.lower()
                    if "other2" in df
                    else pd.Series("", index=df.index)
                )
                is_src = (
                    df.get("other2_def", pd.Series("", index=df.index))
                    .astype(str)
                    .eq("Data source")
                )
                bad = is_src & tag.isin(EXTERNAL_SOURCES)
                n = int(bad.sum())
                df = df[~bad]
            yield m.group(1), m.group(2), df, n


def to_dataset(df: pd.DataFrame, dropped_rows: int = 0) -> xr.Dataset:
    """Pivot a long asset table into an ``(asset, time)`` dataset.

    Args:
        df: Rows of one ``*_emissions_sources_*.csv``.
        dropped_rows: Rows removed for external terms, recorded in attrs.

    Returns:
        Dataset with static asset columns and the monthly series. Raises on duplicate
        ``(source_id, month)`` rows.
    """
    df = df[df["gas"].eq("co2e_100yr") & df["temporal_granularity"].eq("month")].copy()
    df["start_time"] = pd.to_datetime(df["start_time"])
    if df.duplicated(["source_id", "start_time"]).any():
        raise ValueError("duplicate (source_id, start_time) rows")
    ids, ai = np.unique(df["source_id"].to_numpy(), return_inverse=True)
    times = pd.DatetimeIndex(np.sort(df["start_time"].unique()))
    ti = times.get_indexer(df["start_time"])
    first = df.drop_duplicates("source_id").set_index("source_id").loc[ids]
    out = {}
    for v in _SERIES:
        a = np.full((len(ids), len(times)), np.nan)
        a[ai, ti] = pd.to_numeric(df[v], errors="coerce").to_numpy()
        out[v] = (("asset", "time"), a)
    for v in _STATIC:
        out[v] = (("asset",), first[v].fillna("").astype(str).to_numpy().astype("U"))
    return xr.Dataset(
        out,
        coords={
            "source_id": ("asset", ids),
            "lat": ("asset", first["lat"].to_numpy()),
            "lon": ("asset", first["lon"].to_numpy()),
            "time": times.astype("datetime64[ns]"),
        },
        attrs={**ATTRS, "rows_dropped_external_terms": dropped_rows},
    )


def _has_group(store, group: str) -> bool:
    import zarr

    try:
        return group in zarr.open_group(store, mode="r")
    except Exception:
        return False


def archive_sector(sector: str, zip_path, config=None, include_external: bool = False) -> list[str]:
    """Write every subsector of a downloaded package to the release store.

    Args:
        sector: Package name (see ``SECTORS``).
        zip_path: Local sector package.
        config: Configuration override.
        include_external: See :func:`subsector_tables`.

    Returns:
        Groups written. A group already in the store is skipped, never replaced.
    """
    from planetary_datasets.config import get_config

    config = config or get_config()
    written = []
    repo = None
    for sub, version, df, dropped in subsector_tables(zip_path, include_external):
        repo = repo or config.icechunk_repo(store_prefix(version))
        group = f"{sector}/{sub}"
        session = repo.writable_session("main")
        if _has_group(session.store, group):
            continue
        ds = to_dataset(df, dropped)
        ds.attrs.update(release=f"v{version}", sector=sector, subsector=sub)
        ds.to_zarr(session.store, group=group, mode="w-", consolidated=False)
        session.commit(f"climate trace {group} v{version}")
        written.append(group)
    return written


def open_group(sector: str, subsector: str, version: str, config=None) -> xr.Dataset:
    """Open one group of a release store read-only."""
    from planetary_datasets.config import get_config

    repo = (config or get_config()).icechunk_repo(store_prefix(version))
    return xr.open_zarr(
        repo.readonly_session("main").store, group=f"{sector}/{subsector}", consolidated=False
    )


def download(sector: str, dest_dir) -> str:
    """Download a sector package into ``dest_dir`` (an existing, empty directory)."""
    import pathlib

    import requests

    path = pathlib.Path(dest_dir) / f"{sector}.zip"
    with requests.get(
        URL.format(sector=sector),
        stream=True,
        timeout=120,
        headers={"User-Agent": "planetary-datasets (climate-trace)"},
    ) as r:
        r.raise_for_status()
        with open(path, "wb") as f:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
    return str(path)

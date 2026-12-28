"""GHCN-Daily (NOAA NCEI): daily station observations, worldwide, from 1750.

Source: the NOAA Open Data Dissemination bucket ``s3://noaa-ghcn-pds`` (anonymous), which
holds the whole of GHCN-Daily, US and non-US stations alike, as by-year parquet
partitioned by element (``parquet/by_year/YEAR=<y>/ELEMENT=<e>/``) with the station
metadata in ``ghcnd-stations.txt``. Values are tenths of a unit; quality-flagged values are
dropped here, the rest converted to SI.

The store is a ragged point table, one row per station-day (``time`` is the observation
day at 00 UTC and repeats; ``station_id`` says whose it is). Elements missing for a
station-day are NaN. One partition is one month.

Variables (units): ``prcp`` mm, ``snow`` mm, ``snwd`` mm, ``wesd`` mm, ``tmax``/``tmin``/
``tavg``/``tobs`` degC, ``awnd``/``wsfg`` m s-1, ``prcp_trace`` (PRCP is a trace, recorded
as 0), plus ``station_id``, ``latitude``, ``longitude``, ``elevation`` (m), ``station_name``,
``wmo_id``. Only a station that reported at least one of these that day gets a row.

Licence: NODD datasets are CC0-1.0 (no restrictions; attribution requested).
Cite: Menne et al. 2012, doi:10.1175/JTECH-D-11-00103.1; doi:10.7289/V5D21VHZ.
"""

from __future__ import annotations

import pathlib
from typing import List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

#: Rows per stored chunk.
CHUNK_ROWS = 500_000
BUCKET = "noaa-ghcn-pds"
BY_YEAR = f"{BUCKET}/parquet/by_year/YEAR={{year}}/ELEMENT={{element}}/"
STATIONS_URL = "https://noaa-ghcn-pds.s3.amazonaws.com/ghcnd-stations.txt"
LICENSE = "CC0-1.0 (NOAA NODD: no restrictions on use; attribution requested)"
CITATION = (
    "Menne et al., 2012, J. Atmos. Oceanic Technol. 29, 897-910, doi:10.1175/JTECH-D-11-00103.1; "
    "NOAA NCEI GHCN-Daily v3, doi:10.7289/V5D21VHZ"
)

#: element -> (store variable, units, divisor to SI from the file's integer)
ELEMENTS: dict[str, tuple[str, str, float]] = {
    "PRCP": ("prcp", "mm", 10.0),
    "SNOW": ("snow", "mm", 1.0),
    "SNWD": ("snwd", "mm", 1.0),
    "WESD": ("wesd", "mm", 10.0),
    "TMAX": ("tmax", "degC", 10.0),
    "TMIN": ("tmin", "degC", 10.0),
    "TAVG": ("tavg", "degC", 10.0),
    "TOBS": ("tobs", "degC", 10.0),
    "AWND": ("awnd", "m s-1", 10.0),
    "WSFG": ("wsfg", "m s-1", 10.0),
}


def read_stations(path: str | pathlib.Path) -> pd.DataFrame:
    """Parse ``ghcnd-stations.txt`` (fixed columns) into a frame indexed by station id."""
    spec = [(0, 11), (12, 20), (21, 30), (31, 37), (41, 71), (80, 85)]
    names = ["id", "latitude", "longitude", "elevation", "station_name", "wmo_id"]
    df = pd.read_fwf(
        path, colspecs=spec, names=names, header=None, dtype=str, keep_default_na=False
    )
    for col in ("latitude", "longitude", "elevation"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    # -999.9 is the file's missing elevation.
    df.loc[df["elevation"] < -900, "elevation"] = np.nan
    return df.drop_duplicates("id").set_index("id")


def month_rows(element_tables: dict[str, pd.DataFrame], stations: pd.DataFrame) -> xr.Dataset:
    """Pivot per-element long tables (ID, DATE, DATA_VALUE, M_FLAG, Q_FLAG) to station-days."""
    wide = {}
    trace = None
    for element, df in element_tables.items():
        if df.empty:
            continue
        df = df[df["Q_FLAG"].isna() | (df["Q_FLAG"].astype(str).str.strip() == "")]
        df = df[df["DATA_VALUE"] != -9999]
        name, _, div = ELEMENTS[element]
        keyed = df.drop_duplicates(["ID", "DATE"]).set_index(["ID", "DATE"])
        wide[name] = (keyed["DATA_VALUE"] / div).astype("float32")
        if element == "PRCP":
            trace = keyed["M_FLAG"].astype(str).eq("T")
    if not wide:
        raise ValueError("no GHCN-Daily observations for the month")
    table = pd.concat(wide, axis=1)
    table["prcp_trace"] = (
        trace.reindex(table.index).astype("boolean").fillna(False).astype(bool)
        if trace is not None
        else False
    )
    table = table.reset_index().sort_values(["DATE", "ID"], kind="stable")
    meta = stations.reindex(table["ID"])
    times = pd.to_datetime(table["DATE"], format="%Y%m%d").to_numpy("datetime64[ns]")
    # Every element is always emitted (NaN when the month has none) so the variable set is
    # the same in every partition and appends never skip a variable.
    data = {
        name: (
            table[name].to_numpy("float32")
            if name in table
            else np.full(len(table), np.nan, dtype="float32")
        )
        for name, _, _ in ELEMENTS.values()
    }
    data["prcp_trace"] = table["prcp_trace"].to_numpy(bool)
    data["station_id"] = table["ID"].to_numpy(object)
    data["latitude"] = meta["latitude"].to_numpy("float32")
    data["longitude"] = meta["longitude"].to_numpy("float32")
    data["elevation"] = meta["elevation"].to_numpy("float32")
    data["station_name"] = meta["station_name"].fillna("").astype(str).str.strip().to_numpy(object)
    data["wmo_id"] = meta["wmo_id"].fillna("").astype(str).str.strip().to_numpy(object)
    ds = xr.Dataset(
        {k: ("time", v) for k, v in data.items()},
        coords={"time": ("time", times)},
        attrs={
            "title": "GHCN-Daily station observations",
            "source": "NOAA NCEI GHCN-Daily v3 (NODD bucket noaa-ghcn-pds)",
            "source_url": "https://registry.opendata.aws/noaa-ghcn/",
            "license": LICENSE,
            "attribution": "NOAA National Centers for Environmental Information",
            "citation": CITATION,
            "quality": "values with a quality-assurance flag set are removed",
        },
    )
    for _, (name, units, _) in ELEMENTS.items():
        ds[name].attrs["units"] = units
    ds["latitude"].attrs["units"] = "degrees_north"
    ds["longitude"].attrs["units"] = "degrees_east"
    ds["elevation"].attrs["units"] = "m"
    ds["prcp_trace"].attrs["long_name"] = "PRCP is a trace amount (stored as 0 mm)"
    return widen_string_vars(ds)


class GHCNDailyProvider(PointObservationProvider):
    """GHCN-Daily, one month per partition, read anonymously from the NODD bucket."""

    name = "ghcn_daily"
    append_dim = "time"
    store_prefix = "bkr/obs/ghcn_daily.icechunk"
    partition_freq = "MS"
    # A month is not a whole number of chunks, so appends start mid-chunk.
    align_chunks = True
    chunk_rows = CHUNK_ROWS

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Write the month's rows per element, and the station list, under ``temp_dir``."""
        import fsspec
        import pyarrow.dataset as pads

        start, end = self.partition_bounds(it)
        fs = fsspec.filesystem("s3", anon=True)
        directory = pathlib.Path(temp_dir) if temp_dir else self.local_dir("ghcn_daily")
        directory.mkdir(parents=True, exist_ok=True)
        paths = []
        flt = (pads.field("DATE") >= f"{start:%Y%m%d}") & (pads.field("DATE") < f"{end:%Y%m%d}")
        for element in ELEMENTS:
            prefix = BY_YEAR.format(year=start.year, element=element)
            if not fs.exists(prefix):
                continue
            table = pads.dataset(prefix, filesystem=fs, format="parquet").to_table(
                columns=["ID", "DATE", "DATA_VALUE", "M_FLAG", "Q_FLAG"], filter=flt
            )
            if table.num_rows:
                out = directory / f"{element}_{start:%Y%m}.parquet"
                table.to_pandas().to_parquet(out)
                paths.append(str(out))
        if not paths:
            logger.info(f"{self.name}: nothing for {start:%Y-%m}")
            return []
        stations = directory / "ghcnd-stations.txt"
        if not stations.exists():
            with fs.open(f"{BUCKET}/ghcnd-stations.txt", "rb") as src:
                stations.write_bytes(src.read())
        return [str(stations), *paths]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        """Pivot the month to station-days."""
        stations = read_stations(input_files[0])
        tables = {pathlib.Path(p).name.split("_")[0]: pd.read_parquet(p) for p in input_files[1:]}
        start, end = self.partition_bounds(it)
        ds = clip_to_window(month_rows(tables, stations), start, end)
        return ds.chunk({"time": min(CHUNK_ROWS, max(1, ds.sizes["time"]))})

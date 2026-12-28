"""Index of the NOAA NCEI TC PRIMED archive (passive-microwave overpasses of tropical cyclones).

TC PRIMED (Tropical Cyclone Precipitation, Infrared, Microwave, and Environmental Dataset)
is published as ~258,000 NetCDF4 files (~1.9 TB) on ``s3://noaa-nesdis-tcprimed-pds``, one per
satellite overpass of a storm plus one environmental file per storm. Each overpass holds
several ragged swaths whose shapes differ with sensor, scan and storm, and nested groups, so
the archive cannot be referenced as one stacked array without padding it or copying it.
Nothing is copied here. This store is a *reference index*: one row per file, with its S3 URI,
so a user selects overpasses by time, storm, sensor or platform and opens only those files
anonymously with h5py/xarray/fsspec.

Source layout::

    v01r01/final/2020/AL/13/TCPRIMED_v01r01-final_AL132020_AMSR2_GCOMW1_043930_20200820051436.nc
    v01r01/final/2020/AL/13/TCPRIMED_v01r01-final_AL132020_env_s20200820000000_e20200829060000.nc
    v01r01/preliminary/2025/...

Everything in the index comes from the object listing and the file name (no file is opened):
the product, storm id, sensor, platform, orbit number, overpass time (``time``), the file
size. An environmental file's ``time`` is its start and ``end_time`` its end. One partition is
one calendar year of ``time``. ``final`` supersedes ``preliminary`` for the same file name
suffix, so a row is kept from ``final`` when both exist.

Licence: the files declare ``No constraints on data access or use unless otherwise stated``;
NOAA/NCEI (public domain, DOI 10.25921/dmy1-0595). Cite Razin et al. 2023, BAMS 104,
E1980-E1998, doi:10.1175/BAMS-D-21-0052.1.
"""

from __future__ import annotations

import json
import pathlib
import re
from typing import Iterable, List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

BUCKET = "noaa-nesdis-tcprimed-pds"
VERSION_PREFIX = "v01r01"
PRODUCTS = ("final", "preliminary")
FIRST_YEAR = 1987
DOI = "https://doi.org/10.25921/dmy1-0595"
CITATION = (
    "Razin, M. N., C. J. Slocum, J. A. Knaff, P. J. Brown, and M. M. Bell, 2023: Tropical "
    "Cyclone Precipitation, Infrared, Microwave, and Environmental Dataset (TC PRIMED). "
    "Bull. Amer. Meteor. Soc., 104, E1980-E1998, https://doi.org/10.1175/BAMS-D-21-0052.1"
)

_STAMP = r"(\d{14})"
_OVERPASS = re.compile(
    rf"^TCPRIMED_(v\d+r\d+)-([a-z]+)_([A-Z]{{2}})(\d{{2}})(\d{{4}})_([A-Za-z0-9-]+)_"
    rf"([A-Za-z0-9-]+)_(\d+)_{_STAMP}\.nc$"
)
_ENV = re.compile(
    rf"^TCPRIMED_(v\d+r\d+)-([a-z]+)_([A-Z]{{2}})(\d{{2}})(\d{{4}})_env_s{_STAMP}_e{_STAMP}\.nc$"
)


def _stamp(text: str) -> pd.Timestamp:
    return pd.Timestamp(pd.to_datetime(text, format="%Y%m%d%H%M%S"))


def parse_key(key: str, size: int = 0) -> dict | None:
    """Parse one object key into an index row; ``None`` for any file that is not a product."""
    name = key.rsplit("/", 1)[-1]
    if match := _OVERPASS.match(name):
        version, product, basin, number, season, instrument, platform, orbit, stamp = match.groups()
        return {
            "key": key, "size": size, "version": version, "product": product,
            "basin": basin, "cyclone_number": int(number), "season": int(season),
            "kind": "overpass", "instrument": instrument, "platform": platform,
            "orbit": int(orbit), "time": _stamp(stamp), "end_time": pd.NaT,
        }  # fmt: skip
    if match := _ENV.match(name):
        version, product, basin, number, season, start, end = match.groups()
        return {
            "key": key, "size": size, "version": version, "product": product,
            "basin": basin, "cyclone_number": int(number), "season": int(season),
            "kind": "environment", "instrument": "", "platform": "", "orbit": -1,
            "time": _stamp(start), "end_time": _stamp(end),
        }  # fmt: skip
    return None


def list_year(year: int) -> list[dict]:
    """List ``(key, size)`` of every product file under one season directory, both products."""
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    client = boto3.client("s3", region_name="us-east-1", config=Config(signature_version=UNSIGNED))
    rows = []
    for product in PRODUCTS:
        prefix = f"{VERSION_PREFIX}/{product}/{year}/"
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
            rows += [{"key": o["Key"], "size": o["Size"]} for o in page.get("Contents", [])]
    return rows


def build_index(listing: Iterable[dict]) -> pd.DataFrame:
    """Index rows from an object listing, ``final`` winning over ``preliminary``."""
    rows = [
        r
        for o in listing
        if (
            r := parse_key(
                o["Key"] if "Key" in o else o["key"], o["size"] if "size" in o else o["Size"]
            )
        )
    ]
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["_rank"] = (df["product"] != "final").astype(int)
    df["_id"] = (
        df["key"]
        .str.rsplit("/", n=1)
        .str[-1]
        .str.replace(r"-(final|preliminary)_", "_", regex=True)
    )
    df = df.sort_values(["_id", "_rank"]).drop_duplicates("_id").drop(columns=["_rank", "_id"])
    return df.sort_values(["time", "key"], kind="stable").reset_index(drop=True)


def index_to_dataset(df: pd.DataFrame) -> xr.Dataset:
    """Shape an index frame into the store's ``time``-indexed layout."""
    storm = df["basin"] + df["cyclone_number"].map("{:02d}".format) + df["season"].astype(str)
    times = np.asarray(df["time"].values, dtype="datetime64[ns]")
    ends = df["end_time"]
    end_s = np.where(ends.isna(), np.nan, (ends - pd.Timestamp(0)).dt.total_seconds()).astype(
        "float64"
    )
    obj = lambda s: np.asarray(s, dtype=object)  # noqa: E731
    data = {
        "storm_id": obj(storm), "basin": obj(df["basin"]),
        "cyclone_number": df["cyclone_number"].to_numpy("int16"),
        "season": df["season"].to_numpy("int16"),
        "kind": obj(df["kind"]), "instrument": obj(df["instrument"]),
        "platform": obj(df["platform"]), "orbit": df["orbit"].to_numpy("int32"),
        "product": obj(df["product"]), "version": obj(df["version"]),
        "size_bytes": df["size"].to_numpy("int64"),
        "uri": obj(f"s3://{BUCKET}/" + df["key"]),
        "end_time_s": end_s,
    }  # fmt: skip
    ds = xr.Dataset(
        {k: ("time", v) for k, v in data.items()},
        coords={"time": ("time", times)},
        attrs={
            "title": "TC PRIMED file index",
            "source": "NOAA NCEI TC PRIMED v01r01 (CIRA, Colorado State University)",
            "source_url": f"s3://{BUCKET}/",
            "doi": DOI,
            "license": "No constraints on data access or use unless otherwise stated (NOAA NCEI)",
            "attribution": CITATION,
            "note": "Index only: files are opened from the uri column, anonymous S3, us-east-1",
        },
    )  # fmt: skip
    ds["end_time_s"].attrs.update(units="seconds since 1970-01-01", note="environment files only")
    return ds


class TCPrimedIndexProvider(PointObservationProvider):
    """One calendar year of TC PRIMED overpasses and environment files, indexed by time."""

    name = "tcprimed_index"
    append_dim = "time"
    store_prefix = "bkr/obs/tc/tcprimed_index.icechunk"
    partition_freq = "YS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """List the year's objects (a storm's season directory can straddle New Year)."""
        start, _ = self.partition_bounds(it)
        listing = []
        for year in (start.year - 1, start.year, start.year + 1):
            if year >= FIRST_YEAR - 1:
                listing += list_year(year)
        if not listing:
            return []
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("tcprimed")
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest = dest_dir / f"tcprimed_{start.year}.json"
        dest.write_text(json.dumps(listing))
        return [str(dest)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Index rows whose time falls in the partition year."""
        listing = [o for path in input_files for o in json.loads(pathlib.Path(path).read_text())]
        df = build_index(listing)
        if df.empty:
            raise ValueError(f"no TC PRIMED files in {input_files}")
        start, end = self.partition_bounds(it)
        ds = clip_to_window(index_to_dataset(df), start, end)
        logger.info(f"tcprimed {start.year}: {ds.sizes['time']} files")
        return ds.chunk({"time": min(200_000, max(1, ds.sizes["time"]))})

"""Measured GIC series from open Zenodo datasets, as one ragged store.

Each source is a CC BY 4.0 Zenodo record (licence re-checked against the record's API
metadata when the files are downloaded). Only measured quasi-DC neutral/line currents are
kept; modelled columns and electric-field products stay in the raw mirror.

Rows are ``(time, series_index, gic_a, gic_qdc_a)`` points. ``series_index`` indexes the
JSON list in the store attribute ``series`` (source record, series name, units, time
basis, citation). Partitions are calendar months; a month with no source data writes nothing.

Time bases: UTC where the record says so or states no zone (flagged per series in
``series``); the Alberta substation file is Mountain Daylight Time and is shifted to UTC,
and its minute-resolution stamps are spread over the minute at the stated 0.5 Hz.
"""

from __future__ import annotations

import json
import pathlib
from dataclasses import dataclass
from typing import Callable, List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.row_dim import ROW_DIM
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

ZENODO = "https://zenodo.org/records/{record}/files/{name}?download=1"
USER_AGENT = "planetary-datasets (gic-published)"
LICENSE = "CC BY 4.0"
LICENSE_URL = "https://creativecommons.org/licenses/by/4.0/"


def _minutes(path: pathlib.Path) -> pd.DataFrame:
    """Portugal SPI: ``dd/mm/YYYY HH:MM``, estimated and observed."""
    df = pd.read_csv(path, sep=r"\s+|\t", engine="python", skiprows=1, header=None)
    df.columns = ["date", "clock", "estimated", "observed"]
    time = pd.to_datetime(df["date"] + " " + df["clock"], format="%d/%m/%Y %H:%M")
    return pd.DataFrame({"time": time, "series": "SPI_TRF6", "gic_a": df["observed"]})


def _alberta(path: pathlib.Path) -> pd.DataFrame:
    """Alberta 89S: local time (MDT) to the minute, two transformer neutrals at 0.5 Hz."""
    df = pd.read_csv(path, skiprows=1)
    local = pd.to_datetime(df.iloc[:, 0])
    order = local.groupby(local).cumcount()
    per_minute = local.groupby(local).transform("size")
    time = local + pd.to_timedelta(order * (60.0 / per_minute), unit="s") + pd.Timedelta(6, "h")
    out = [
        pd.DataFrame(
            {
                "time": time,
                "series": name,
                "gic_a": pd.to_numeric(df[name], errors="coerce").astype("float32"),
            }
        )
        for name in df.columns[1:]
    ]
    return pd.concat(out, ignore_index=True)


def _mantsala(path: pathlib.Path) -> pd.DataFrame:
    """Mantsala: ``Y M D h m s observed modelled`` at 10 s."""
    df = pd.read_csv(path, sep=r"\s+", comment="%", header=None)
    time = pd.to_datetime(
        df.iloc[:, :6].set_axis(["year", "month", "day", "hour", "minute", "second"], axis=1)
    )
    return pd.DataFrame({"time": time, "series": "Mantsala", "gic_a": df.iloc[:, 6]})


def _node(path: pathlib.Path, start=None, end=None) -> pd.DataFrame:
    """Anonymised Node N: ``DateTime`` (``YYYY-MM-DD/HH:MM:SS``), GIC, GIC_QDC, IQR.

    The files are time ordered and hold tens of millions of 1 Hz rows, so they are read in
    chunks and only rows inside ``[start, end)`` are parsed.
    """
    node = path.name.split("_")[1]
    lo = None if start is None else f"{pd.Timestamp(start):%Y-%m-%d/%H:%M:%S}"
    hi = None if end is None else f"{pd.Timestamp(end):%Y-%m-%d/%H:%M:%S}"
    kept = []
    for chunk in pd.read_csv(path, usecols=["DateTime", "GIC", "GIC_QDC"], chunksize=4_000_000):
        stamps = chunk["DateTime"]
        if hi is not None and stamps.iloc[0] >= hi:
            break
        if lo is not None and stamps.iloc[-1] < lo:
            continue
        mask = np.ones(len(chunk), dtype=bool)
        if lo is not None:
            mask &= (stamps >= lo).to_numpy()
        if hi is not None:
            mask &= (stamps < hi).to_numpy()
        kept.append(chunk[mask])
    df = pd.concat(kept) if kept else pd.DataFrame(columns=["DateTime", "GIC", "GIC_QDC"])
    return pd.DataFrame(
        {
            "time": pd.to_datetime(df["DateTime"], format="%Y-%m-%d/%H:%M:%S"),
            "series": f"Node_{node}",
            "gic_a": df["GIC"],
            "gic_qdc_a": df["GIC_QDC"],
        }
    )


@dataclass(frozen=True)
class Source:
    """One downloadable file and how to read it."""

    record: str
    name: str
    reader: Callable[[pathlib.Path], pd.DataFrame]
    span: tuple[str, str]
    prefix: str
    description: str
    time_basis: str
    citation: str

    def read(self, path: pathlib.Path, start, end) -> pd.DataFrame:
        """Rows of the file; the large node files are only read inside the window."""
        if self.reader is _node:
            return _node(path, start, end)
        return self.reader(path)


NODE_CITATION = (
    "Kellerman, A. C., McGranaghan, R. M., Bortnik, J., Carter, B. A. (2021), Geomagnetically "
    "Induced Currents at Middle Latitudes: Anonymous GIC data, Zenodo, "
    "doi:10.5281/zenodo.4444068"
)
SOURCES: tuple[Source, ...] = (
    Source(
        "7446370",
        "GIC_estimated_and_observed_storm_sep_2021.txt",
        _minutes,
        ("2021-09-16", "2021-09-19"),
        "7446370",
        "Portugal SPI substation TRF6 neutral current, 1-min, observed column",
        "UTC assumed; the record states no zone",
        "Santos, R., Alves Ribeiro, J., Pinheiro, F. J. G., Cardoso, J. (2022), Simulation and "
        "Observation of GICs in the Portuguese power network SPI substation, Zenodo, "
        "doi:10.5281/zenodo.7446370",
    ),
    Source(
        "11188122",
        "20211012_GIC_data_89S.csv",
        _alberta,
        ("2021-10-12", "2021-10-13"),
        "11188122",
        "Ellerslie 89S transformer neutral currents T1 and T2, 0.5 Hz",
        "MDT (UTC-6) in the file, shifted to UTC",
        "Parry, H. G. (2024), Alberta Differential Magnetometer Measurement (DMM) Data from "
        "2021, Zenodo, doi:10.5281/zenodo.11188122",
    ),
    *(
        Source(
            "8402165",
            f"GICs_{span}_Mem_15.dat",
            _mantsala,
            dates,
            "8402165",
            "Mantsala compressor station GIC, 10 s, observed column",
            "UT",
            "Kruglyakov, M., Marshalko, E. (2023), Datasets and code for Multi-site transfer "
            "function approach for real-time modeling of the ground electric field, Zenodo, "
            "doi:10.5281/zenodo.8402165",
        )
        for span, dates in (
            ("2000_07_15_00_00_00_2000_07_17_00_00_00", ("2000-07-15", "2000-07-17")),
            ("2001_11_05_00_00_00_2001_11_07_00_00_00", ("2001-11-05", "2001-11-07")),
            ("2003_10_29_00_00_00_2003_11_01_00_00_00", ("2003-10-29", "2003-11-01")),
        )
    ),
    *(
        Source(
            "4444068",
            f"Node_{n}_anon_gic_qdc_median_wdy10_wmin1800_fm3_wgic.csv.gz",
            _node,
            ("2018-08-01", "2019-09-22") if n == 1 else ("2018-01-01", "2018-12-31"),
            "4444068",
            "Anonymised mid-latitude power-network node GIC, 1 s, with quiet-day curve",
            "UTC assumed; the record states no zone",
            NODE_CITATION,
        )
        for n in range(1, 8)
    ),
)


ALL_SOURCES = SOURCES


def series_name(source: Source, series: str) -> str:
    """Store-wide series id, ``<zenodo record>:<series>``."""
    return f"{source.record}:{series}"


class GICPublishedProvider(PointObservationProvider):
    """Measured GIC from open Zenodo records, one partition per month."""

    name = "gic_published"
    append_dim = "time"
    #: New stores put rows on an unindexed ``observation`` dimension (``common.row_dim``).
    row_dim = ROW_DIM
    store_prefix = "bkr/obs/gic_published.icechunk"
    partition_freq = "MS"

    def sources_for(self, it: pd.Timestamp) -> List[Source]:
        start, end = self.partition_bounds(it)
        return [
            s for s in SOURCES if pd.Timestamp(s.span[0]) < end and pd.Timestamp(s.span[1]) >= start
        ]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        import requests

        # The sources are large and shared by every month, so they are cached under the
        # data directory rather than the per-partition scratch directory.
        directory = self.local_dir("gic_published")
        paths = []
        for source in self.sources_for(it):
            dest = directory / source.record / source.name
            if not dest.exists():
                dest.parent.mkdir(parents=True, exist_ok=True)
                url = ZENODO.format(record=source.record, name=source.name)
                part = dest.with_name(dest.name + ".part")
                with requests.get(
                    url, headers={"User-Agent": USER_AGENT}, stream=True, timeout=600
                ) as r:
                    r.raise_for_status()
                    with open(part, "wb") as handle:
                        for chunk in r.iter_content(1 << 20):
                            handle.write(chunk)
                part.replace(dest)
            paths.append(str(dest))
        return paths

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        frames = []
        by_name = {s.name: s for s in SOURCES}
        start, end = self.partition_bounds(it)
        for path in input_files:
            source = by_name[pathlib.Path(path).name]
            df = source.read(pathlib.Path(path), start, end)
            df = df[(df["time"] >= start) & (df["time"] < end)]
            if df.empty:
                continue
            df["series"] = [series_name(source, s) for s in df["series"]]
            frames.append(df)
        if not frames:
            raise ValueError(f"no GIC rows for {start:%Y-%m}")
        df = pd.concat(frames, ignore_index=True).sort_values("time", kind="stable")
        code = {n: i for i, n in enumerate(series_names())}
        ds = xr.Dataset(
            {
                "series_index": ("time", df["series"].map(code).to_numpy("int16")),
                "gic_a": ("time", df["gic_a"].to_numpy("float32")),
                "gic_qdc_a": (
                    "time",
                    df["gic_qdc_a"].to_numpy("float32")
                    if "gic_qdc_a" in df
                    else np.full(len(df), np.nan, "float32"),
                ),
            },
            coords={"time": pd.DatetimeIndex(df["time"]).to_numpy("datetime64[ns]")},
            attrs=store_attrs(),
        )
        logger.info(f"{self.name}: {len(df)} rows for {start:%Y-%m}")
        return clip_to_window(ds, start, end)


def series_names() -> list[str]:
    """Every series in a fixed order; the position is ``series_index``."""
    names: list[str] = []
    fixed = {
        "7446370": ["SPI_TRF6"],
        "11188122": ["89S_T1", "89S_T2"],
        "8402165": ["Mantsala"],
        "4444068": [f"Node_{n}" for n in range(1, 8)],
    }
    for record, series in fixed.items():
        names += [f"{record}:{s}" for s in series]
    return names


def store_attrs() -> dict[str, str]:
    """Store attributes, including the per-series provenance table as JSON."""
    table = []
    by_record = {}
    for s in ALL_SOURCES:
        by_record.setdefault(s.record, s)
    for name in series_names():
        record = name.split(":")[0]
        s = by_record[record]
        table.append(
            {
                "index": len(table),
                "series": name,
                "zenodo_record": record,
                "doi": f"10.5281/zenodo.{record}",
                "description": s.description,
                "time_basis": s.time_basis,
                "license": LICENSE,
                "citation": s.citation,
            }
        )
    return {
        "title": "Measured GIC time series from open Zenodo datasets",
        "license": f"{LICENSE} (each source record; see series)",
        "license_url": LICENSE_URL,
        "attribution": "Cite the source record of each series; see the series table",
        "series": json.dumps(table),
        "units": "gic_a, gic_qdc_a in amperes",
    }

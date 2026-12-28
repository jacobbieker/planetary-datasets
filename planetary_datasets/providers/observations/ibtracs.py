"""IBTrACS v04r01 (International Best Track Archive for Climate Stewardship).

One point store, ``bkr/obs/tc/ibtracs_all.icechunk`` (:class:`IBTrACSProvider`): every
track point of every tropical cyclone in the NCEI IBTrACS "ALL" CSV, as one row per
``(storm, time)`` along a ragged ``time`` dimension, 1842 to the present (about 730,000
rows, 13,600 storms). Rows are sorted by ``(time, sid)`` within a calendar-year partition.

Every IBTrACS column is kept under its lower-cased name: the merged ``lat``/``lon``/
``wmo_wind``/``wmo_pres``/``wmo_agency`` fields, and the per-agency groups (``usa_*``,
``tokyo_*``, ``cma_*``, ``hko_*``, ``kma_*``, ``newdelhi_*``, ``reunion_*``, ``bom_*``,
``nadi_*``, ``wellington_*``, ``ds824_*``, ``td9636_*``, ``td9635_*``, ``neumann_*``,
``mlc_*``) with their wind radii. Blank cells are NaN (numbers) or the empty string
(text). The CSV's second header row holds the units; they become variable ``units``
attributes. Winds are knots, pressures hPa, radii nautical miles, as in the source.

Storm identity per row: ``sid`` (the IBTrACS id, ``YYYYDDDNLLLLL``), ``season``,
``number``, ``basin``, ``subbasin``, ``name``. A storm's track is
``ds.where(ds.sid == "2005236N23285", drop=True)`` after loading, or a boolean mask
over the ``sid`` array, which is cheap since the whole store is a few tens of MB.

Append-only: partitions are calendar years of the track point time. The newest years of
IBTrACS are provisional and revised in later releases; a year already in the store is
never rewritten, so only closed years are offered.

Source: ``https://www.ncei.noaa.gov/data/international-best-track-archive-for-climate-stewardship-ibtracs/v04r01/access/csv/ibtracs.ALL.list.v04r01.csv``

Licence: NCEI states "The IBTrACS data usage policy follows the World Data Center for
Meteorology (WDC), which provides full and open access to the data. We have agreements
from the Regional Specialized Meteorological Centers that provide track data to make
IBTrACS data open for distribution to contribute to global tropical cyclone research. We
also use the World Meteorological Organization's Resolution 40 policy as the guide for
commercial use of IBTrACS data." (https://www.ncei.noaa.gov/products/international-best-track-archive).
Cite Knapp et al. (2010), doi:10.1175/2009BAMS2755.1 and
Gahtan et al. (2024), doi:10.25921/82ty-9e16.
"""

from __future__ import annotations

import pathlib
from typing import List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.download import download_one
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    naive_utc,
    widen_string_vars,
)

IBTRACS_URL = (
    "https://www.ncei.noaa.gov/data/international-best-track-archive-for-climate-stewardship-"
    "ibtracs/v04r01/access/csv/ibtracs.ALL.list.v04r01.csv"
)
FIRST_YEAR = 1842
#: Text columns of the CSV (upper case, as in the file); every other column is numeric.
STRING_COLUMNS = frozenset(
    {
        "SID",
        "BASIN",
        "SUBBASIN",
        "NAME",
        "NATURE",
        "WMO_AGENCY",
        "TRACK_TYPE",
        "IFLAG",
        "USA_AGENCY",
        "USA_ATCF_ID",
        "USA_RECORD",
        "USA_STATUS",
        "HKO_CAT",
        "KMA_CAT",
        "NEWDELHI_GRADE",
        "DS824_STAGE",
        "NEUMANN_CLASS",
        "MLC_CLASS",
    }
)
INTEGER_COLUMNS = frozenset({"SEASON", "NUMBER"})
LICENSE = (
    "IBTrACS data usage policy follows the World Data Center for Meteorology (WDC): full and "
    "open access; WMO Resolution 40 guides commercial use. "
    "https://www.ncei.noaa.gov/products/international-best-track-archive"
)
CITATION = (
    "Knapp, K. R., M. C. Kruk, D. H. Levinson, H. J. Diamond, and C. J. Neumann, 2010: The "
    "International Best Track Archive for Climate Stewardship (IBTrACS). Bull. Amer. Meteor. "
    "Soc., 91, 363-376, doi:10.1175/2009BAMS2755.1; Gahtan, J., et al., 2024: International "
    "Best Track Archive for Climate Stewardship (IBTrACS) Project, Version 4r01. NOAA NCEI, "
    "doi:10.25921/82ty-9e16"
)


#: CSV rows parsed at a time, so the all-text table is never held whole.
CHUNK_ROWS = 50_000


def read_ibtracs_csv(path: str | pathlib.Path) -> tuple[pd.DataFrame, dict[str, str]]:
    """Read the IBTrACS CSV into typed columns.

    Args:
        path: The ``ibtracs.*.list.*.csv`` file. Its second line is a units row.

    Returns:
        The rows, with ``time`` (datetime64) first and the other columns under their
        lower-cased names (text as str, ``season``/``number`` as int16, positions float64,
        the rest float32),
        and a mapping of lower-cased column name to the units the file states.
    """
    units: dict[str, str] = {}
    pieces = []
    reader = pd.read_csv(
        path, dtype=str, keep_default_na=False, na_filter=False, chunksize=CHUNK_ROWS
    )
    for number, raw in enumerate(reader):
        if number == 0:
            units = {
                name.lower(): str(value).strip()
                for name, value in raw.iloc[0].items()
                if str(value).strip()
            }
            raw = raw.iloc[1:]
        pieces.append(_typed(raw.reset_index(drop=True)))
    return pd.concat(pieces, ignore_index=True), units


def _typed(raw: pd.DataFrame) -> pd.DataFrame:
    """One chunk of CSV rows (all text) as typed columns."""
    out = {"time": pd.to_datetime(raw["ISO_TIME"].str.strip(), format="%Y-%m-%d %H:%M:%S")}
    for column in raw.columns:
        key = column.lower()
        if column == "ISO_TIME":
            continue
        values = raw[column].str.strip()
        if column in STRING_COLUMNS:
            out[key] = values
        elif column in INTEGER_COLUMNS:
            out[key] = pd.to_numeric(values).astype("int16")
        else:
            numeric = pd.to_numeric(values.replace("", np.nan), errors="coerce")
            bad = int((numeric.isna() & (values != "")).sum())
            if bad:
                logger.warning(f"ibtracs: {bad} non-numeric cells in {column} read as missing")
            wide = key in ("lat", "lon") or key.endswith(("_lat", "_lon"))
            out[key] = numeric.astype("float64" if wide else "float32")
    return pd.DataFrame(out)


def ibtracs_to_dataset(
    rows: pd.DataFrame, units: dict[str, str], source: str = IBTRACS_URL
) -> xr.Dataset:
    """Turn rows from :func:`read_ibtracs_csv` into a point dataset on ``time``.

    Rows are sorted by ``(time, sid)``. Text variables are cast to a fixed width so
    appends from different years agree.
    """
    rows = rows.sort_values(["time", "sid"], kind="stable").reset_index(drop=True)
    data = {}
    for name in rows.columns:
        if name == "time":
            continue
        attrs = {"units": units[name]} if name in units else {}
        data[name] = ("time", rows[name].to_numpy(), attrs)
    ds = xr.Dataset(
        data,
        coords={"time": ("time", rows["time"].to_numpy().astype("datetime64[ns]"))},
        attrs={
            "title": "IBTrACS v04r01 all tropical cyclone track points",
            "source": source,
            "source_url": source,
            "institution": "NOAA National Centers for Environmental Information",
            "license": LICENSE,
            "attribution": CITATION,
        },
    )
    return widen_string_vars(ds)


class IBTrACSProvider(PointObservationProvider):
    """One calendar year of IBTrACS track points per partition.

    Args:
        url: Pin a release file instead of the live v04r01 ALL CSV.
        cache_dir: Where the CSV is kept (shared by every year partition). Defaults to
            ``<data_dir>/ibtracs``.
    """

    name = "ibtracs_all"
    append_dim = "time"
    store_prefix = "bkr/obs/tc/ibtracs_all.icechunk"
    partition_freq = "YS"
    guard_memory = False

    def __init__(self, url: str = IBTRACS_URL, cache_dir=None, config=None):
        """Set the CSV location; see the class docstring for the arguments."""
        super().__init__(config=config)
        self._url = url
        self._cache_dir = pathlib.Path(cache_dir) if cache_dir is not None else None
        self._loaded: dict[str, tuple[pd.DataFrame, dict[str, str]]] = {}

    def _table(self, path: str) -> tuple[pd.DataFrame, dict[str, str]]:
        if path not in self._loaded:
            self._loaded = {path: read_ibtracs_csv(path)}
        return self._loaded[path]

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the CSV once and return it when the year has track points."""
        start, end = self.partition_bounds(it)
        directory = self._cache_dir or self.local_dir("ibtracs")
        path = download_one(
            self._url,
            directory / self._url.rsplit("/", 1)[-1],
            storage_options={"headers": {"User-Agent": "planetary-datasets (ibtracs)"}},
        )
        if path is None:
            # Transient: [] would mark the partition done.
            raise RuntimeError(f"could not download {self._url}")
        rows, _ = self._table(str(path))
        year = rows["time"]
        if not ((year >= start) & (year < end)).any():
            logger.info(f"{self.name}: no track points in {start.year}")
            return []
        return [str(path)]

    def process(
        self, input_files: List[str], it, temp_dir: pathlib.Path | None = None, **kwargs
    ) -> xr.Dataset:
        """Build the year's rows as a point dataset."""
        start, end = self.partition_bounds(it)
        rows, units = self._table(input_files[0])
        part = rows[(rows["time"] >= start) & (rows["time"] < end)]
        logger.info(f"{self.name}: {len(part)} track points in {naive_utc(it).year}")
        ds = ibtracs_to_dataset(part, units, self._url)
        return clip_to_window(ds, start, end)

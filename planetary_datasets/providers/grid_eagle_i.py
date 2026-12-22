"""EAGLE-I county-level electricity outages, 2014-2025 (ORNL).

The Environment for Analysis of Geo-Located Energy Information (EAGLE-I) at Oak Ridge
National Laboratory scrapes utilities' public outage maps every 15 minutes and aggregates
the customers without power to the county. The yearly CSVs are published on Figshare
(10.6084/m9.figshare.24237376, CC BY 4.0), one file per calendar year, a new one each
spring for the year before. Rows exist only for counties with at least one customer out.

Layout of the store
-------------------
One partition is one calendar year, so the append dimension ``time`` is 1 January 00:00 UTC
of that year and each partition adds the full 15-minute grid of the year (35,040 steps, or
35,136 in a leap year). Timestamps in the source are UTC.

``customers_out(time, county)`` is float32. A row whose count is empty in the source (about
6% of 2025) stays NaN. A county with no row at a scraped time is 0.
A time at which the source holds no row at all for any county - before the programme began
(2014 starts on 1 November), after the file ends, or a gap in the feed - is NaN for every
county, so NaN means "not scraped" and 0 means "scraped, nobody out". The source cannot say
which counties a scrape covered, so 0 may also mean the county's utilities were not
monitored (ORNL publishes per-state coverage in ``coverage_history.csv``, not stored here).

``county_customers(county)`` is the modelled number of customers per county (``MCC.csv``,
2022). NaN for the few counties it does not list. ``state_fips`` is the leading two digits
of the county FIPS code.

The county axis is the union of the ``MCC.csv`` counties and :data:`EXTRA_FIPS`, the codes
that appear in outage files but not there. A file naming any other code is refused rather
than silently dropped, since the axis cannot grow without rewriting the store.

No credentials are needed.
"""

from __future__ import annotations

import io
import pathlib
from typing import List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import download_one
from planetary_datasets.providers._timestamps import NaiveUTCPartitions, to_naive_utc

ARTICLE_URL = "https://api.figshare.com/v2/articles/24237376"
DOI = "10.6084/m9.figshare.24237376"
DEFAULT_MCC_URL = "https://ndownloader.figshare.com/files/42547708"
FIRST_YEAR = 2014
STEP = pd.Timedelta("15min")
#: Time chunk: one day of 15-minute steps. Divides every year's length.
TIME_CHUNK = 96

#: FIPS codes present in the outage files but absent from ``MCC.csv``.
EXTRA_FIPS: tuple[str, ...] = (
    "02063", "06105", "09110", "09120", "09130", "09140", "09150", "09160", "09170",
    "09180", "09190", "32017", "37075", "37087", "37099", "37113", "37173", "37175",
    "51720", "56031",
)  # fmt: skip

LICENSE_TEXT = "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/)"
CITATION = (
    "Brelsford, C., Tennille, S., Myers, A., Chinthavali, S., Tansakul, V., Denman, M., et al. "
    "(2023). The Environment for Analysis of Geo-Located Energy Information's Recorded "
    f"Electricity Outages 2014-2025. figshare. Dataset. https://doi.org/{DOI}"
)


def year_grid(year: int) -> pd.DatetimeIndex:
    """The 15-minute grid of one calendar year."""
    return pd.date_range(f"{year}-01-01", f"{year + 1}-01-01", freq=STEP, inclusive="left")


def county_axis(mcc_fips, extra=EXTRA_FIPS) -> list[str]:
    """Sorted five-digit county codes: ``MCC.csv``'s plus ``extra``."""
    return sorted({str(f).zfill(5) for f in mcc_fips if len(str(f).strip()) <= 5} | set(extra))


def read_mcc(path) -> pd.Series:
    """Modelled customers per county from ``MCC.csv``, indexed by five-digit FIPS."""
    frame = pd.read_csv(path, encoding="utf-8-sig", dtype={"County_FIPS": str})
    frame = frame[frame["County_FIPS"].str.strip().str.len() <= 5]
    frame["County_FIPS"] = frame["County_FIPS"].str.strip().str.zfill(5)
    return frame.set_index("County_FIPS")["Customers"].astype("float64")


def dense_year(csv_path, year: int, counties: list[str]) -> tuple[np.ndarray, np.ndarray, dict]:
    """Stream one yearly CSV into a dense ``(time, county)`` float32 array.

    Returns the outage array, the per-row customer total (NaN where the file has no
    ``total_customers`` column) and counts of what was dropped. Rows outside ``year`` are dropped
    and counted. A FIPS code outside ``counties`` raises ``ValueError``.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.csv as pacsv

    grid = year_grid(year)
    t0 = grid[0]
    out = np.full((len(grid), len(counties)), np.nan, dtype="float32")
    scraped = np.zeros(len(grid), dtype=bool)
    index = pd.Index(counties)
    stats = {"rows": 0, "outside_year": 0, "off_grid": 0, "duplicates": 0}
    header = pacsv.open_csv(str(csv_path)).schema.names
    # The 2023 file calls the count ``sum``; 2024 on add ``total_customers``.
    count_col = "customers_out" if "customers_out" in header else "sum"
    has_total = "total_customers" in header
    columns = ["fips_code", count_col, "run_start_time"] + (
        ["total_customers"] if has_total else []
    )
    types = {
        "fips_code": pa.string(),
        count_col: pa.float64(),
        "run_start_time": pa.timestamp("s"),
        "total_customers": pa.float64(),
    }
    reader = pacsv.open_csv(
        str(csv_path),
        convert_options=pacsv.ConvertOptions(
            include_columns=columns, column_types={k: v for k, v in types.items() if k in columns}
        ),
    )
    total = np.full(out.shape, np.nan, dtype="float32")
    seen = np.zeros(out.shape, dtype=bool)
    for batch in reader:
        stats["rows"] += batch.num_rows
        fips = pc.utf8_lpad(batch["fips_code"], 5, "0").to_numpy(zero_copy_only=False)
        values = batch[count_col].to_numpy(zero_copy_only=False)
        totals = batch["total_customers"].to_numpy(zero_copy_only=False) if has_total else None
        secs = batch["run_start_time"].cast(pa.int64()).to_numpy(zero_copy_only=False)
        rel = secs - int(t0.timestamp())
        step = rel // 900
        inside = (step >= 0) & (step < len(grid))
        stats["outside_year"] += int((~inside).sum())
        on_grid = rel % 900 == 0
        stats["off_grid"] += int((inside & ~on_grid).sum())
        keep = inside
        col = index.get_indexer(fips)
        unknown = keep & (col < 0)
        if unknown.any():
            raise ValueError(
                f"FIPS codes not on the county axis: {sorted(set(fips[unknown]))[:10]}"
            )
        step, col, values = step[keep], col[keep], values[keep]
        if totals is not None:
            total[step, col] = totals[keep]
        scraped[step] = True
        stats["duplicates"] += int(seen[step, col].sum())
        seen[step, col] = True
        out[step, col] = np.where(values < 0, 0.0, values)
    # Scraped times are zero unless a row says otherwise; the rest stay NaN.
    out[scraped[:, None] & ~seen] = 0.0
    return out, total, stats


class EagleIOutagesProvider(NaiveUTCPartitions, BaseProvider):
    """EAGLE-I county customers-out, 15-minute, one calendar year per partition."""

    name = "grid-eagle-i"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/eagle_i.icechunk"
    names_in_writer = True
    guard_memory = True
    alignment_coords = ("county",)

    #: Overridable for tests; the Figshare article listing the yearly files.
    article_url = ARTICLE_URL
    mcc_url = DEFAULT_MCC_URL

    def _listing(self) -> dict[str, str]:
        import json

        import fsspec

        with fsspec.open(
            self.article_url, "rb", headers={"User-Agent": "planetary-datasets (eagle-i)"}
        ) as f:
            meta = json.load(f)
        return {x["name"]: x["download_url"] for x in meta["files"]}

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        year = to_naive_utc(it).year
        if year < FIRST_YEAR:
            return []
        files = self._listing()
        name = f"eaglei_outages_{year}.csv"
        if name not in files:
            logger.info(f"{self.name}: {name} is not published yet")
            return []
        opts = {"headers": {"User-Agent": "planetary-datasets (eagle-i)"}}
        mcc = download_one(self.mcc_url, temp_dir / "MCC.csv", storage_options=opts)
        csv = download_one(files[name], temp_dir / name, storage_options=opts)
        if mcc is None or csv is None:
            raise RuntimeError(f"{self.name}: download of {name} failed")
        return [str(csv), str(mcc)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        year = to_naive_utc(it).year
        csv, mcc_path = (pathlib.Path(p) for p in input_files)
        mcc = read_mcc(mcc_path)
        counties = county_axis(mcc.index)
        if EXTRA_FIPS:
            counties = sorted(set(counties) | set(EXTRA_FIPS))
        data, total, stats = dense_year(csv, year, counties)
        logger.info(f"{self.name}: {year} {stats}")
        grid = year_grid(year)
        ds = xr.Dataset(
            {
                "customers_out": (("time", "county"), data),
                "total_customers": (("time", "county"), total),
                "county_customers": (("county",), mcc.reindex(counties).to_numpy("float32")),
            },
            coords={
                "time": grid.values,
                "county": np.array(counties, dtype="U5"),
                "state_fips": ("county", np.array([c[:2] for c in counties], dtype="U2")),
            },
        )
        ds["customers_out"].attrs = {
            "units": "1",
            "long_name": "customers without power in the county",
            "comment": "NaN: no scrape at that time; 0: scraped, none out",
        }
        ds["total_customers"].attrs = {
            "units": "1",
            "long_name": "customers served in the county as reported with the outage row",
            "comment": "only in the 2024 and later files; NaN elsewhere",
        }
        ds["county_customers"].attrs = {
            "units": "1",
            "long_name": "modelled electricity customers in the county, 2022",
        }
        ds.attrs = {
            "title": "EAGLE-I county electricity outages, 15-minute",
            "source": "Oak Ridge National Laboratory EAGLE-I via Figshare",
            "source_url": f"https://doi.org/{DOI}",
            "license": LICENSE_TEXT,
            "attribution": CITATION,
            "citation": CITATION,
            "time_zone": "UTC",
        }
        return ds

    def prepare_for_write(self, processed: xr.Dataset) -> xr.Dataset:
        return super().prepare_for_write(processed).chunk({"time": TIME_CHUNK, "county": -1})

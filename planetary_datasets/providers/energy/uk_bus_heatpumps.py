"""Boiler Upgrade Scheme (BUS) statistics for England and Wales: heat-pump uptake.

DESNZ/Ofgem monthly statistics (``https://www.gov.uk/government/collections/boiler-upgrade-scheme-statistics``),
one ODS workbook per monthly release; the asset URL carries a hash so the newest release page
is resolved each run. Three tables are stored in one long table on ``time``:

* ``vouchers`` (M1.1): applications, vouchers issued, redemption applications and redemptions
  paid per month for England and Wales by technology (air-to-water, air-to-air, ground source,
  shared ground loop, biomass).
* ``heat_pump_vouchers`` (M1.2): the same statuses per month by country and region, heat pumps.
* ``redemptions_paid_cumulative`` (Q1.2): redemptions paid to date by local authority district
  (heat pumps, biomass), dated at the month the table runs to. Only the newest release's table
  is available, so each monthly run appends one more cumulative snapshot.

The scheme opened on 23 May 2022 (May 2022 is a part month). Monthly figures are revised each
release; only the release current when a month is first written is stored for it.
"""

from __future__ import annotations

import functools
import pathlib
import re
from typing import List

import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.common import ods
from planetary_datasets.common.download import download_one
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

USER_AGENT = "planetary-datasets (uk_bus_heatpumps)"
GOV = "https://www.gov.uk"
COLLECTION = f"{GOV}/government/collections/boiler-upgrade-scheme-statistics"
FIRST_MONTH = "2022-05-01"
LICENSE = (
    "Open Government Licence v3.0: all content is available under the Open Government Licence "
    "v3.0, except where otherwise stated "
    "(https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)"
)
ATTRIBUTION = (
    "Department for Energy Security and Net Zero (DESNZ) and Ofgem, Boiler Upgrade Scheme "
    "statistics. Source: Ofgem, National Statistics Postcode Lookup (ONS, OGL v3.0). Contains "
    "OS data (c) Crown copyright and database right; Contains Royal Mail data (c) Royal Mail "
    "copyright and database right. Contains public sector information licensed under the Open "
    "Government Licence v3.0."
)
TEXT = (
    "source",
    "measure",
    "status",
    "technology",
    "area_code",
    "area_name",
    "area_level",
    "release",
)
COLUMNS = ["time", *TEXT, "value"]
SLUG = re.compile(r"boiler-upgrade-scheme-statistics-([a-z]+)-(\d{4})$")


def latest_release(session: requests.Session | None = None) -> str:
    """URL of the workbook of the newest monthly release, from the collection page."""
    http = session or requests.Session()
    headers = {"User-Agent": USER_AGENT}
    resp = http.get(COLLECTION, headers=headers, timeout=120)
    resp.raise_for_status()
    best, best_path = None, None
    for path in set(re.findall(r'href="(/government/statistics/[^"#]+)"', resp.text)):
        match = SLUG.search(path)
        if match:
            stamp = pd.to_datetime(" ".join(match.groups()), format="%B %Y", errors="coerce")
            if pd.notna(stamp) and (best is None or stamp > best):
                best, best_path = stamp, path
    if best_path is None:
        raise RuntimeError(f"no Boiler Upgrade Scheme release page on {COLLECTION}")
    page = http.get(GOV + best_path, headers=headers, timeout=120)
    page.raise_for_status()
    found = re.findall(r"https://assets\.publishing\.service\.gov\.uk/media/[^\"]+\.ods", page.text)
    if not found:
        raise RuntimeError(f"no .ods workbook on {GOV + best_path}")
    return found[0]


def _month(label: str) -> pd.Timestamp | None:
    match = re.search(r"([A-Z][a-z]{2})\s+(\d{4})", label)
    if not match:
        return None
    return pd.to_datetime(" ".join(match.groups()), format="%b %Y")


def _release_date(path: str) -> str:
    for row in ods.read_rows(path, "Cover_Sheet"):
        match = (
            row and isinstance(row[0], str) and re.search(r"published on (\d+ \w+ \d{4})", row[0])
        )
        if match:
            return pd.to_datetime(match.group(1), format="%d %B %Y").strftime("%Y-%m-%d")
    return ""


def _rows(path: str, sheet: str, first_header: str):
    """Rows after the header row whose first cell is ``first_header``."""
    header = None
    for row in ods.read_rows(path, sheet):
        if header is None:
            if row[0] == first_header:
                header = row
            continue
        yield header, row


def parse_monthly(path: str, release: str) -> list[dict]:
    """Tables M1.1 (national, by technology) and M1.2 (by region) -> long rows."""
    out = []
    for header, row in _rows(path, "M1_1", "Voucher status"):
        for col in range(2, len(header)):
            stamp = _month(str(header[col]))
            if stamp is not None and col < len(row) and isinstance(row[col], float):
                out.append(
                    dict(
                        time=stamp,
                        source="desnz_bus_m1_1",
                        measure="vouchers",
                        status=row[0],
                        technology=row[1],
                        area_code="K04000001",
                        area_name="England and Wales",
                        area_level="country",
                        release=release,
                        value=row[col],
                    )
                )
    for header, row in _rows(path, "M1_2", "Status"):
        for col in range(3, len(header)):
            stamp = _month(str(header[col]))
            if stamp is not None and col < len(row) and isinstance(row[col], float):
                level = "region" if str(row[1]).startswith("E12") else "country"
                out.append(
                    dict(
                        time=stamp,
                        source="desnz_bus_m1_2",
                        measure="heat_pump_vouchers",
                        status=row[0],
                        technology="Heat pumps",
                        area_code=row[1],
                        area_name=row[2],
                        area_level=level,
                        release=release,
                        value=row[col],
                    )
                )
    return out


def parse_cumulative(path: str, release: str) -> list[dict]:
    """Table Q1.2: redemptions paid to date by local authority district."""
    title = next(iter(ods.read_rows(path, "Q1_2")))[0]
    end = re.search(r"to ([A-Z][a-z]+ \d{4})\s*$", title)
    if end is None:
        raise ValueError(f"cannot read the period end from {title!r}")
    stamp = pd.to_datetime(end.group(1), format="%B %Y")
    out = []
    for header, row in _rows(path, "Q1_2", "Area Codes"):
        if not isinstance(row[0], str):
            continue
        names = [row[i] if i < len(row) else None for i in (3, 2, 1)]
        level = ("district", "county_or_unitary", "country_or_region")[
            next((i for i, n in enumerate(names) if n), 2)
        ]
        name = next((n for n in names if n), "")
        for col, tech in ((4, "Heat pumps"), (5, "Biomass boilers")):
            if col < len(row) and isinstance(row[col], float):
                out.append(
                    dict(
                        time=stamp,
                        source="desnz_bus_q1_2",
                        measure="redemptions_paid_cumulative",
                        status="Redemptions paid",
                        technology=tech,
                        area_code=row[0],
                        area_name=name,
                        area_level=level,
                        release=release,
                        value=row[col],
                    )
                )
    return out


@functools.lru_cache(maxsize=2)
def load_all(path: str) -> pd.DataFrame:
    """Every long row of one release workbook."""
    release = _release_date(path)
    table = pd.DataFrame(
        parse_monthly(path, release) + parse_cumulative(path, release), columns=COLUMNS
    )
    return table.sort_values(["time", "source", "status", "area_code"], kind="stable").reset_index(
        drop=True
    )


def to_dataset(table: pd.DataFrame) -> xr.Dataset:
    """Long table -> dataset on ``time``."""
    data = {
        c: ("time", table[c].astype(object).fillna("").astype(str).to_numpy(object)) for c in TEXT
    }
    data["value"] = ("time", table["value"].to_numpy("float64"))
    ds = xr.Dataset(data, coords={"time": pd.to_datetime(table["time"]).to_numpy("datetime64[ns]")})
    ds["value"].attrs = {"long_name": "number of vouchers or redemptions", "units": "count"}
    ds["time"].attrs = {"long_name": "month start (cumulative tables: month the table runs to)"}
    ds["release"].attrs = {"long_name": "publication date of the workbook the row came from"}
    ds.attrs = {
        "title": "Boiler Upgrade Scheme statistics, England and Wales (DESNZ, Ofgem)",
        "source": "DESNZ Boiler Upgrade Scheme statistics (data from Ofgem)",
        "source_url": COLLECTION,
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "citation": "DESNZ, Boiler Upgrade Scheme statistics (monthly), England and Wales",
        "note": "May 2022 is a part month (scheme opened 23 May 2022); England and Wales only",
    }
    return widen_string_vars(ds, 64)


class UKBusHeatPumpsProvider(PointObservationProvider):
    """One partition per month."""

    name = "uk_bus_heatpumps"
    append_dim = "time"
    store_prefix = "bkr/obs/energy/uk_bus_heatpumps.icechunk"
    partition_freq = "MS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the newest workbook; ``[]`` if it has no row in the month."""
        url = latest_release()
        # Named for the asset hash so a backfill parses once and a new release is fetched afresh.
        dest = self.local_dir("uk_bus_heatpumps") / f"bus_{url.rsplit('/', 2)[-2]}.ods"
        path = download_one(url, dest, storage_options={"headers": {"User-Agent": USER_AGENT}})
        if path is None:
            raise RuntimeError(f"could not download {url}")
        start, end = self.partition_bounds(it)
        if not load_all(str(path))["time"].between(start, end, inclusive="left").any():
            logger.info(f"no Boiler Upgrade Scheme rows in {start:%Y-%m}")
            return []
        return [str(path)]

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """The month's rows."""
        start, end = self.partition_bounds(it)
        table = load_all(input_files[0])
        return clip_to_window(
            to_dataset(table[table["time"].between(start, end, inclusive="left")]), start, end
        )

"""UK electric-vehicle adoption: public charging devices and licensed ULEVs/plug-in vehicles.

Three DfT workbooks, all Open Government Licence v3.0, resolved each run from their gov.uk
index pages because the asset URLs carry a content hash:

* EVCI9001 (charging infrastructure statistics, data tables): public charging devices by
  local authority/region/country each quarter since October 2019 (all speeds and rapid),
  plus UK totals back to January 2015. Zapmap and charge-point operator data.
* VEH0132: licensed ultra low emission vehicles by fuel and keepership and local authority.
* VEH0142: licensed plug-in vehicles by body type, fuel, keepership and local authority.

One long table on ``time`` (the reference date, repeated per row): charging devices are
counted at 00:00 on the first day of the quarter, vehicles at quarter end. A partition is a
calendar quarter and holds every row dated in it, so each run appends the newest quarter
without touching earlier ones. Each row carries ``release`` (the workbook's publication date)
so a later restatement can be told apart. The workbooks restate history; only the release
current when a quarter is first written is stored for it.
"""

from __future__ import annotations

import functools
import pathlib
import re
from typing import List

import numpy as np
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

USER_AGENT = "planetary-datasets (uk_ev_adoption)"
GOV = "https://www.gov.uk"
EVCI_PAGE = (
    f"{GOV}/government/statistical-data-sets/"
    "electric-vehicle-charging-infrastructure-statistics-data-tables-evci"
)
VEH_PAGE = f"{GOV}/government/statistical-data-sets/vehicle-licensing-statistics-data-tables"
FILES = {  # key -> (index page, file-name regex)
    "evci9001": (EVCI_PAGE, r"evci9001[^\"/]*\.ods"),
    "veh0132": (VEH_PAGE, r"veh0132\.ods"),
    "veh0142": (VEH_PAGE, r"veh0142\.ods"),
}
FIRST_QUARTER = "2009-10-01"
LICENSE = (
    "Open Government Licence v3.0: all content is available under the Open Government Licence "
    "v3.0, except where otherwise stated (https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)"
)
ATTRIBUTION = (
    "Department for Transport (DfT) and Driver and Vehicle Licensing Agency (DVLA); charging "
    "device data from Zapmap and charge-point operators. Contains public sector information "
    "licensed under the Open Government Licence v3.0."
)
TEXT = (
    "source",
    "measure",
    "body_type",
    "fuel",
    "keepership",
    "area_code",
    "area_name",
    "note",
    "release",
)
COLUMNS = ["time", *TEXT, "value"]
MONTHS = {
    m: i
    for i, m in enumerate(
        (
            "January February March April May June July August September October November December"
        ).split(),
        1,
    )
}


def resolve_urls(session: requests.Session | None = None) -> dict[str, str]:
    """Asset URL of each workbook, read from its gov.uk index page."""
    http = session or requests.Session()
    pages: dict[str, str] = {}
    urls = {}
    for key, (page, pattern) in FILES.items():
        if page not in pages:
            resp = http.get(page, headers={"User-Agent": USER_AGENT}, timeout=120)
            resp.raise_for_status()
            pages[page] = resp.text
        found = re.findall(
            rf"https://assets\.publishing\.service\.gov\.uk/media/[^\"/]+/{pattern}", pages[page]
        )
        if not found:
            raise RuntimeError(f"no {key} workbook link on {page}")
        urls[key] = found[0]
    return urls


def release_date(path: str, sheet: str) -> str:
    """ISO publication date from the cover sheet's 'Last updated' line."""
    for row in ods.read_rows(path, sheet):
        for cell in row:
            match = isinstance(cell, str) and re.search(r"Last updated:\s*(\d+ \w+ \d{4})", cell)
            if match:
                return pd.to_datetime(match.group(1), format="%d %B %Y").strftime("%Y-%m-%d")
    return ""


def _frame(rows: list[dict], release: str) -> pd.DataFrame:
    out = pd.DataFrame(rows, columns=[c for c in COLUMNS if c != "release"])
    out["release"] = release
    return out


def parse_evci(path: str) -> pd.DataFrame:
    """Charging devices by area (tables 1a, 1b) and UK totals before October 2019 (table 3)."""
    release = release_date(path, "Cover")
    rows: list[dict] = []
    first = None
    for sheet, measure in (
        ("1a", "public_charging_devices"),
        ("1b", "public_charging_devices_rapid"),
    ):
        header = None
        for row in ods.read_rows(path, sheet):
            if header is None:
                if str(row[0]).startswith("Local authority"):
                    header = row
                continue
            if not isinstance(row[0], str) or len(row) < 3:
                continue
            for col in range(2, len(header)):
                head = header[col] if col < len(header) else None
                value = row[col] if col < len(row) else None
                if not isinstance(head, str) or not isinstance(value, float):
                    continue
                label = re.search(r"[A-Z][a-z]{2}-\d{2}", head)
                if label is None:
                    continue
                stamp = pd.to_datetime(label.group(0), format="%b-%y")
                paren = re.search(r"\(([^)]*)\)", head)
                note = " ".join(paren.group(1).split()) if paren else ""
                first = stamp if first is None else min(first, stamp)
                rows.append(
                    dict(
                        time=stamp,
                        source="dft_evci",
                        measure=measure,
                        body_type="",
                        fuel="",
                        keepership="",
                        area_code=row[0],
                        area_name=row[1],
                        note=note,
                        value=value,
                    )
                )
    totals = []
    header = None
    for row in ods.read_rows(path, "3"):
        if header is None:
            header = row if str(row[0]).startswith("Year") else None
            continue
        if not isinstance(row[0], float) or row[1] not in MONTHS:
            continue
        stamp = pd.Timestamp(int(row[0]), MONTHS[row[1]], 1)
        if first is not None and stamp >= first:
            continue
        for col, measure, note in (
            (2, "public_charging_devices", ""),
            (4, "public_charging_devices_rapid", "25kW and above (former definition)"),
        ):
            if col < len(row) and isinstance(row[col], float):
                totals.append(
                    dict(
                        time=stamp,
                        source="dft_evci",
                        measure=measure,
                        body_type="",
                        fuel="",
                        keepership="",
                        area_code="K02000001",
                        area_name="United Kingdom",
                        note=note,
                        value=row[col],
                    )
                )
    return _frame(rows + totals, release)


def quarter_end(label: str) -> pd.Timestamp:
    """``'2026 Q2'`` -> 2026-06-30."""
    year, quarter = label.split()
    return pd.Timestamp(int(year), 3 * int(quarter[1]), 1) + pd.offsets.MonthEnd(0)


def parse_veh(path: str, sheet: str, measure: str, has_body: bool) -> pd.DataFrame:
    """Wide VEH0132/VEH0142 table -> long rows, one per area/category/quarter with a value."""
    release = release_date(path, "Cover_sheet")
    frames = []
    header = None
    recs = []
    for row in ods.read_rows(path, sheet):
        if header is None:
            if row[0] == "Units":
                header = row
                width = 7 if has_body else 6
                stamps = [quarter_end(h) for h in header[width:] if isinstance(h, str)]
            continue
        recs.append(row[: width + len(stamps)] + [None] * (width + len(stamps) - len(row)))
    arr = np.array(recs, dtype=object)
    width = 7 if has_body else 6
    body = arr[:, 1] if has_body else np.full(len(arr), "", dtype=object)
    fuel, keep = (arr[:, 2], arr[:, 3]) if has_body else (arr[:, 1], arr[:, 2])
    code, name = arr[:, width - 2], arr[:, width - 1]
    vals = arr[:, width:]
    ok = np.vectorize(lambda v: isinstance(v, float), otypes=[bool])(vals)
    ri, ci = np.nonzero(ok)
    out = pd.DataFrame(
        {
            "time": np.array(stamps, dtype="datetime64[ns]")[ci],
            "source": "dft_" + sheet.lower(),
            "measure": measure,
            "body_type": body[ri],
            "fuel": fuel[ri],
            "keepership": keep[ri],
            "area_code": np.where(code[ri] == "[z]", "", code[ri]),
            "area_name": name[ri],
            "note": "",
            "value": vals[ri, ci].astype("float64"),
        }
    )
    out["release"] = release
    frames.append(out)
    return pd.concat(frames, ignore_index=True)


@functools.lru_cache(maxsize=2)
def load_all(evci: str, veh0132: str, veh0142: str) -> pd.DataFrame:
    """Every row of the three workbooks, cached per file set."""
    parts = [
        parse_evci(evci),
        parse_veh(veh0132, "VEH0132", "ulev_vehicles", has_body=False),
        parse_veh(veh0142, "VEH0142", "plug_in_vehicles", has_body=True),
    ]
    table = pd.concat(parts, ignore_index=True)
    return table.sort_values(["time", "source", "measure", "area_code"], kind="stable").reset_index(
        drop=True
    )


def to_dataset(table: pd.DataFrame) -> xr.Dataset:
    """Long table -> dataset on ``time``."""
    data = {
        c: ("time", table[c].astype(object).fillna("").astype(str).to_numpy(object)) for c in TEXT
    }
    data["value"] = ("time", table["value"].to_numpy("float64"))
    ds = xr.Dataset(data, coords={"time": pd.to_datetime(table["time"]).to_numpy("datetime64[ns]")})
    ds["value"].attrs = {
        "long_name": "count of charging devices or licensed vehicles",
        "units": "count",
    }
    ds["time"].attrs = {
        "long_name": "reference date: first of quarter (devices), quarter end (vehicles)"
    }
    ds["measure"].attrs = {
        "long_name": "public_charging_devices, ..._rapid, ulev_vehicles or plug_in_vehicles"
    }
    ds["area_code"].attrs = {"long_name": "ONS geography code (K02000001 United Kingdom)"}
    ds["release"].attrs = {"long_name": "publication date of the workbook the row came from"}
    ds.attrs = {
        "title": "UK EV charging devices and licensed ULEV / plug-in vehicles (DfT)",
        "source": (
            "Department for Transport: EV charging infrastructure statistics (EVCI9001) "
            "and vehicle licensing statistics VEH0132, VEH0142"
        ),
        "source_url": (
            f"{GOV}/government/collections/electric-vehicle-charging-infrastructure-statistics"
        ),
        "source_url_vehicles": VEH_PAGE,
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "citation": (
            "DfT and DVLA, Electric vehicle charging infrastructure statistics and "
            "Vehicle licensing statistics data tables"
        ),
        "note": (
            "time is the reference date, repeated per row; "
            "rapid = 50kW+ since Oct 2023, 25kW+ before"
        ),
    }
    return widen_string_vars(ds, 64)


class UKEVAdoptionProvider(PointObservationProvider):
    """One partition per calendar quarter."""

    name = "uk_ev_adoption"
    append_dim = "time"
    store_prefix = "bkr/obs/energy/uk_ev_adoption.icechunk"
    partition_freq = "QS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the three workbooks; ``[]`` if none holds a row in the quarter."""
        # Kept in the data dir under the asset hash, so a backfill downloads and parses each
        # workbook once and a new release (new hash) is fetched afresh.
        dest_dir = self.local_dir("uk_ev_adoption")
        paths = []
        for key, url in resolve_urls().items():
            path = download_one(
                url,
                dest_dir / f"{key}_{url.rsplit('/', 2)[-2]}.ods",
                storage_options={"headers": {"User-Agent": USER_AGENT}},
            )
            if path is None:
                raise RuntimeError(f"could not download {url}")
            paths.append(str(path))
        start, end = self.partition_bounds(it)
        table = load_all(*paths)
        if not table["time"].between(start, end, inclusive="left").any():
            logger.info(f"no EV adoption rows in {start:%Y-%m}")
            return []
        return paths

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """The quarter's rows."""
        start, end = self.partition_bounds(it)
        table = load_all(*input_files)
        window = table[table["time"].between(start, end, inclusive="left")]
        return clip_to_window(to_dataset(window), start, end)

"""EU Emissions Trading System installations and annual compliance, in ``bkr/obs/emissions/eu_ets.icechunk``.

One row per installation and year (2005 onwards): verified emissions (t CO2e), free and total
allocations, surrendered units, and the installation's name, country, activity, city, postcode,
first/last year of emissions, permit revocation date, geocoded position and the best-matching
Industrial Emissions Portal (IED) facility id. Source is the EU ETS Data Package (Abrell, University
of Basel; Zenodo, from the European Commission's EU Transaction Log / Union Registry), read as a
zip with HTTP range requests (only the six small tables are transferred; the 400 MB transactions
table is not). Each package version is appended as one ``snapshot_date`` slice (the package date),
so later corrections of earlier years are kept, not overwritten.

Installations with several geocoded location rows keep one (lowest latitude, longitude; see
``LOCATION_RULE``), so the table has exactly one row per installation and year. Snapshots written
before 2026-12-22 duplicated those installations' rows; ``read`` drops them.

Caveats carried in the attributes: the package licence covers the compilation only; the underlying
EUTL records stay subject to the European Commission's reuse terms (CC BY 4.0 for EU-owned content
unless otherwise indicated, https://commission.europa.eu/legal-notice_en); positions are geocoded
from addresses by Geoapify (OpenStreetMap-based), not reported by operators. Aircraft and maritime
operators have no position. Not ingested: transactions, accounts, account holders, projects.

Licence: Zenodo record and datapackage.json "CC-BY-4.0" (Creative Commons Attribution 4.0
International) for the compilation by J. Abrell, see above for the underlying data.
"""

from __future__ import annotations

import io
import pathlib
import re
from typing import List

import pandas as pd
import requests
import xarray as xr

from planetary_datasets.providers.assets._httpzip import open_export
from planetary_datasets.providers.assets._register import RegisterProvider, frame_to_dataset

RECORD = "https://zenodo.org/api/records/21414185"
USER_AGENT = "planetary-datasets (eu-ets)"
LICENSE = (
    "Compilation: Creative Commons Attribution 4.0 International (CC-BY-4.0), Zenodo "
    "10.5281/zenodo.21414185 and datapackage.json: 'The CC-BY-4.0 license covers the compilation, "
    "structuring, and transformations contributed by the authors.' Underlying EUTL records: "
    "'remain the property of their respective providers (European Commission ...) and are subject "
    "to those providers' reuse terms'; European Commission legal notice "
    "(https://commission.europa.eu/legal-notice_en): 'Unless otherwise indicated ... content owned "
    "by the EU on this website is licensed under the Creative Commons Attribution 4.0 "
    "International (CC BY 4.0) licence'. Positions geocoded by Geoapify (OpenStreetMap-based)."
)
#: Applied per installation before the merge, so compliance rows are never duplicated.
LOCATION_RULE = (
    "installations with several location rows keep one: the lowest (latitude, longitude), "
    "rows without a position last"
)
ATTRS = {
    "title": "EU ETS installations and annual compliance (EUTL / Union Registry, EU ETS Data Package)",
    "source": "Abrell, J., EU ETS Data Package (Zenodo) from the European Commission EU Transaction Log",
    "source_url": "https://zenodo.org/records/21414185",
    "license": LICENSE,
    "citation": (
        "Abrell, Jan (2026). EUTL Data Fetcher and Frictionless Package. University of Basel. "
        "https://github.com/jabrell/euetsinfo https://doi.org/10.5281/zenodo.20509231"
    ),
    "attribution": "European Commission (EU Transaction Log) and J. Abrell, University of Basel; CC BY 4.0",
    "position_note": "latitude/longitude geocoded from addresses (Geoapify); NaN for aircraft/maritime operators",
    "location_rule": LOCATION_RULE,
}
TABLES = (
    "installations.csv",
    "installation_locations.csv",
    "compliance.csv",
    "map_installation_to_eid_facility.csv",
)
#: Tables older package versions lack (the IED link arrived in version 2), with their columns.
OPTIONAL = {
    "map_installation_to_eid_facility.csv": [
        "installation_id",
        "facility_inspire_id",
        "match_probability",
    ]
}
UNITS = {
    "verified_emissions_t": "t CO2e",
    "allocated_t": "t CO2e",
    "allocated_free_t": "t CO2e",
    "surrendered_t": "t CO2e",
    "latitude": "degrees_north",
    "longitude": "degrees_east",
}
COMPLIANCE = {
    "allocated": "allocated_t",
    "allocated_free": "allocated_free_t",
    "allocated_ch": "allocated_ch_t",
    "allocated_reserve": "allocated_reserve_t",
    "allocated_transitional": "allocated_transitional_t",
    "verified": "verified_emissions_t",
    "verified_ch": "verified_emissions_ch_t",
    "surrendered": "surrendered_t",
    "surrendered_eua": "surrendered_eua_t",
    "surrendered_euaa": "surrendered_euaa_t",
    "surrendered_chu": "surrendered_chu_t",
    "surrendered_chua": "surrendered_chua_t",
    "surrendered_eru_from_aau": "surrendered_eru_from_aau_t",
    "surrendered_former_eua": "surrendered_former_eua_t",
    "surrendered_cer": "surrendered_cer_t",
}
INSTALLATION = {
    "registry_id": "country_code",
    "registry_name": "country",
    "ets_id": "ets_system",
    "name": "installation_name",
    "permitID": "permit_id",
    "activity_id": "activity_id",
    "activity_name": "activity",
    "city": "city",
    "postal_code": "postal_code",
    "year_of_first_emissions": "first_emissions_year",
    "year_of_last_emissions": "last_emissions_year",
    "permit_revocation_date": "permit_revoked",
}


def one_location(loc: pd.DataFrame) -> pd.DataFrame:
    """One position per installation (``LOCATION_RULE``), so the merge cannot duplicate rows."""
    loc = loc[["installation_id", "latitude", "longitude"]]
    loc = loc.sort_values(["installation_id", "latitude", "longitude"], na_position="last")
    return loc.drop_duplicates("installation_id", keep="first")


def build(tables: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """Join the package tables into one installation-year table."""
    inst = tables["installations.csv"].rename(columns=INSTALLATION)
    inst = inst[["id", *INSTALLATION.values()]]
    inst["permit_revoked"] = pd.to_datetime(inst["permit_revoked"], errors="coerce")
    for col in ("first_emissions_year", "last_emissions_year", "activity_id"):
        inst[col] = pd.to_numeric(inst[col], errors="coerce").astype("float64")
    loc = one_location(tables["installation_locations.csv"])
    ied = (
        tables["map_installation_to_eid_facility.csv"]
        .sort_values("match_probability", ascending=False)
        .drop_duplicates("installation_id")
        .rename(
            columns={
                "facility_inspire_id": "ied_facility_id",
                "match_probability": "ied_match_probability",
            }
        )
    )
    comp = tables["compliance.csv"][["installation_id", "year", "excluded", *COMPLIANCE]].rename(
        columns=COMPLIANCE
    )
    comp["excluded"] = (
        comp["excluded"].map({True: 1, False: 0, "True": 1, "False": 0}).fillna(-1).astype("int64")
    )
    for col in COMPLIANCE.values():
        comp[col] = pd.to_numeric(comp[col], errors="coerce").astype("float64")
    out = (
        comp.merge(inst, left_on="installation_id", right_on="id", how="left")
        .drop(columns="id")
        .merge(loc, on="installation_id", how="left")
        .merge(
            ied[["installation_id", "ied_facility_id", "ied_match_probability"]],
            on="installation_id",
            how="left",
        )
    )
    out["ied_match_probability"] = pd.to_numeric(
        out["ied_match_probability"], errors="coerce"
    ).astype("float64")
    out["ied_facility_id"] = out["ied_facility_id"].astype(object)
    return out.sort_values(["installation_id", "year"], kind="stable").reset_index(drop=True)


def package_date(name: str) -> pd.Timestamp:
    """Date in ``eutl_data_package_YYYY-MM-DD.zip``."""
    match = re.search(r"(\d{4}-\d{2}-\d{2})", name)
    if not match:
        raise ValueError(f"no date in package name {name!r}")
    return pd.Timestamp(match.group(1))


class EUETSProvider(RegisterProvider):
    """EU ETS Data Package versions; partition = month of the package date."""

    name = "eu-ets"
    store_prefix = "bkr/obs/emissions/eu_ets.icechunk"

    def read(self, snapshot: str | pd.Timestamp | None = None) -> pd.DataFrame:
        """One snapshot, one row per (installation, year).

        Snapshots written before the location fix repeat rows once per extra location of an
        installation (rows identical but for the position); the row with the lowest
        (latitude, longitude), positionless last, is kept, as ``LOCATION_RULE`` does at build.
        """
        out = super().read(snapshot)
        out = out.sort_values(
            ["installation_id", "year", "latitude", "longitude"], na_position="last", kind="stable"
        )
        out = out.drop_duplicates(["installation_id", "year"], keep="first")
        return out.sort_values(["installation_id", "year"], kind="stable").reset_index(drop=True)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """URL and date of the package version dated in the partition's month, else ``[]``."""
        versions = requests.get(
            f"{RECORD}/versions",
            params={"size": 25},
            headers={"User-Agent": USER_AGENT},
            timeout=60,
        )
        versions.raise_for_status()
        start, end = self.partition_bounds(it)
        for hit in versions.json()["hits"]["hits"]:
            for entry in hit["files"]:
                if entry["key"].endswith(".zip"):
                    day = package_date(entry["key"])
                    if start <= day < end:
                        return [entry["links"]["self"], str(day.date())]
        return []

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Read the four tables from the zip and join them."""
        url, day = input_files
        zf = open_export(url)
        have = set(zf.namelist())
        tables = {
            name: pd.read_csv(io.BytesIO(zf.read(name)), dtype={"id": str, "installation_id": str})
            if name in have
            else pd.DataFrame(columns=OPTIONAL[name])  # absent in older versions
            for name in TABLES
        }
        tables["compliance.csv"]["excluded"] = tables["compliance.csv"]["excluded"].astype(str)
        return frame_to_dataset(
            build(tables), pd.Timestamp(day), ATTRS | {"package_url": url}, UNITS
        )

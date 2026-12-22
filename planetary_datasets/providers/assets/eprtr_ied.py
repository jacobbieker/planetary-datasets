"""E-PRTR and Industrial Emissions Directive facility releases, in ``bkr/obs/emissions/eprtr_ied_releases.icechunk``.

EEA "Industrial Reporting under the Industrial Emissions Directive 2010/75/EU and E-PRTR
Regulation (EC) No 166/2006", version 16.0 (published 2026-02-20, reporting years 2007-2024). One
row per facility, reporting year, pollutant and medium (air, water, land): ``total_release_kg``
and ``accidental_release_kg`` with the reporting method, joined with the facility's name, parent
company, country, city, NUTS region, main activity, start of operation and position (the
facility point, WGS84). Source tables: ``2f_PollutantRelease`` and ``2_ProductionFacility``.

Source file: the Zenodo mirror "EPRTR dataset ver. 16 as a DuckDB file" (record 19151109, EEA
tables quoted unchanged, 283 MB), because the EEA SDI catalogue (the original download point,
https://sdi.eea.europa.eu/data/657ac3cb-affa-4295-a4a9-27b4f539adab) was returning 503 when this
was written. Needs ``duckdb``. The file's md5 is checked.

Not ingested (same file, other tables): off-site pollutant and waste transfers (2g, 2h), large
combustion plant energy input and emissions (4d, 4e), permits, BAT conclusions, inspections.
Street and building number are left out. ``ied_facility_id`` is the ``Facility_INSPIRE_ID`` that
the EU ETS store (``eu_ets``) links to.

Licence: the mirror's Zenodo record is CC BY 4.0 and quotes the data unchanged from the EEA; the
EEA copyright notice (https://www.eea.europa.eu/legal/copyright) says "Unless otherwise
indicated, the European Environment Agency (EEA) is the owner of copyrights and database rights in
this website and its contents, and EEA materials are published under the CC-BY license ...
re-used without prior permission, free of charge, for commercial or non-commercial purposes,
provided that the EEA is always acknowledged as the original source". The EEA datahub page for the
dataset itself carries no licence line; the EEA is "not responsible for the accuracy or further
use" of derivative work (mirror record).
"""

from __future__ import annotations

import hashlib
import pathlib
from typing import List

import pandas as pd
import requests
import xarray as xr

from planetary_datasets.providers.assets._register import RegisterProvider, frame_to_dataset

USER_AGENT = "planetary-datasets (eprtr-ied)"
#: Release month -> (version label, EEA publication date, file URL, md5).
RELEASES = {
    pd.Timestamp("2026-02-01"): (
        "16.0",
        pd.Timestamp("2026-02-20"),
        "https://zenodo.org/api/records/19151109/files/eprtr.duckdb/content",
        "12d7c05563c800713e68e8713a2cb708",
    ),
}
LICENSE = (
    "EEA copyright notice (https://www.eea.europa.eu/legal/copyright): 'Unless otherwise "
    "indicated, the European Environment Agency (EEA) is the owner of copyrights and database "
    "rights in this website and its contents, and EEA materials are published under the CC-BY "
    "license ... may be re-used without prior permission, free of charge, for commercial or "
    "non-commercial purposes, provided that the EEA is always acknowledged as the original source'. "
    "File obtained from the Zenodo mirror 10.5281/zenodo.19151109 (CC BY 4.0, EEA tables quoted "
    "unchanged); the EEA dataset page itself states no licence."
)
ATTRS = {
    "title": "E-PRTR / IED facility pollutant releases, EEA Industrial Reporting v16.0",
    "source": "European Environment Agency, Industrial Reporting under the IED and E-PRTR (v16.0, Feb 2026)",
    "source_url": "https://www.eea.europa.eu/en/datahub/datahubitem-view/9405f714-8015-4b5b-a63c-280b82861b3d",
    "mirror_url": "https://zenodo.org/records/19151109",
    "doi": "10.2909/657ac3cb-affa-4295-a4a9-27b4f539adab",
    "license": LICENSE,
    "citation": (
        "European Environment Agency (2026). Industrial Reporting under the Industrial Emissions "
        "Directive 2010/75/EU and European Pollutant Release and Transfer Register Regulation "
        "(EC) No 166/2006, ver. 16.0 Feb. 2026. https://doi.org/10.2909/657ac3cb-affa-4295-a4a9-27b4f539adab"
    ),
    "attribution": "European Environment Agency (EEA), CC BY; data as reported by Member States",
}
UNITS = {
    "total_release_kg": "kg",
    "accidental_release_kg": "kg",
    "latitude": "degrees_north",
    "longitude": "degrees_east",
}
RELEASE_SQL = """
WITH fac AS (
    SELECT * FROM (
        SELECT *, row_number() OVER (PARTITION BY Facility_INSPIRE_ID ORDER BY fileId_EUReg DESC) AS rn
        FROM "2_ProductionFacility"
    ) WHERE rn = 1
)
SELECT
    r.Facility_INSPIRE_ID AS ied_facility_id,
    r.reportingYear AS year,
    r.pollutantCode AS pollutant_code,
    r.pollutantName AS pollutant,
    r.medium AS medium,
    r.totalPollutantQuantityKg AS total_release_kg,
    r.accidentalPollutantQuantityKG AS accidental_release_kg,
    r.methodCode AS method_code,
    r.methodName AS method,
    f.nameOfFeature AS facility_name,
    f.parentCompanyName AS parent_company,
    f.facilityType AS facility_type,
    f.countryCode AS country_code,
    f.city AS city,
    f.postalCode AS postal_code,
    f.NUTSRegionSourceCode AS nuts_code,
    f.mainActivityCode AS activity_code,
    f.mainActivityName AS activity,
    f.dateOfStartOfOperation AS start_of_operation,
    f.pointGeometryLat AS latitude,
    f.pointGeometryLon AS longitude
FROM "2f_PollutantRelease" r
LEFT JOIN fac f USING (Facility_INSPIRE_ID)
ORDER BY r.Facility_INSPIRE_ID, r.reportingYear, r.pollutantCode, r.medium
"""


def read_releases(path: str | pathlib.Path) -> pd.DataFrame:
    """Facility-year-pollutant releases with facility attributes from the DuckDB file."""
    import duckdb

    con = duckdb.connect(str(path), read_only=True)
    try:
        frame = con.execute(RELEASE_SQL).fetchdf()
    finally:
        con.close()
    for col in ("total_release_kg", "accidental_release_kg", "latitude", "longitude"):
        frame[col] = pd.to_numeric(frame[col], errors="coerce").astype("float64")
    frame["year"] = frame["year"].astype("int64")
    start = (
        frame["start_of_operation"].astype(object).where(frame["start_of_operation"].notna(), None)
    )
    parsed = pd.to_datetime(start, errors="coerce", format="%d/%m/%y %H:%M:%S")
    frame["start_of_operation"] = parsed.where(parsed.between("1700-01-01", "2200-01-01")).astype(
        "datetime64[ns]"
    )
    return frame


class EPRTRIEDProvider(RegisterProvider):
    """EEA Industrial Reporting releases; partition = the version's publication month."""

    name = "eprtr-ied"
    store_prefix = "bkr/obs/emissions/eprtr_ied_releases.icechunk"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download and md5-check the DuckDB file of the version published in the month."""
        release = RELEASES.get(self.partition_bounds(it)[0])
        if release is None:
            return []
        version, day, url, md5 = release
        dest = self.scratch(temp_dir, "eprtr.duckdb")
        digest = hashlib.md5()
        with requests.get(url, headers={"User-Agent": USER_AGENT}, stream=True, timeout=600) as r:
            r.raise_for_status()
            with open(dest, "wb") as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
                    digest.update(chunk)
        if digest.hexdigest() != md5:
            raise ValueError(f"eprtr.duckdb: md5 {digest.hexdigest()} != {md5}")
        return [str(dest), version, str(day.date())]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Read the release table into the snapshot dataset."""
        path, version, day = input_files
        return frame_to_dataset(
            read_releases(path), pd.Timestamp(day), ATTRS | {"version": version}, UNITS
        )

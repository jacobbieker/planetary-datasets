"""UK Renewable Energy Planning Database (REPD), dated snapshots in ``bkr/obs/energy/uk_repd.icechunk``.

DESNZ (compiled by Barbour ABI) tracks UK renewable electricity and storage projects over
150 kW (1 MW before 2021) from planning to operation and decommissioning: technology, installed
capacity, status, turbine count and height, solar area, planning and construction milestone
dates, site position. Published quarterly (page: "updated during the month following the end of
each quarter"); only the current release is online, so each run appends that release as one
``snapshot_date`` slice (the first of the release month, e.g. 2026-10-01 for "October 2026").

Position: the source gives British National Grid easting/northing (``x_osgb``, ``y_osgb``,
metres); ``latitude``/``longitude`` (WGS84) are computed from them, NaN where missing.

Licence: "All content is available under the Open Government Licence v3.0, except where
otherwise stated" (https://www.gov.uk/government/publications/renewable-energy-planning-database-quarterly-extract,
page footer); OGL v3.0 https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/.
"""

from __future__ import annotations

import pathlib
import re
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr

from planetary_datasets.providers.assets._register import RegisterProvider, frame_to_dataset

PAGE_URL = "https://www.gov.uk/government/publications/renewable-energy-planning-database-quarterly-extract"
USER_AGENT = "planetary-datasets (uk-repd)"
LICENSE = (
    "Open Government Licence v3.0 (the GOV.UK page states: 'All content is available under the "
    "Open Government Licence v3.0, except where otherwise stated'); "
    "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
)
ATTRS = {
    "title": "UK Renewable Energy Planning Database (REPD), quarterly snapshots",
    "source": "DESNZ / Barbour ABI, Renewable Energy Planning Database: quarterly extract",
    "source_url": PAGE_URL,
    "license": LICENSE,
    "citation": "Department for Energy Security and Net Zero, Renewable Energy Planning Database (REPD)",
    "attribution": "Contains public sector information licensed under the Open Government Licence v3.0.",
    "crs_note": "x_osgb/y_osgb are EPSG:27700 metres; latitude/longitude WGS84 derived from them",
}

TEXT = {
    "Old Ref ID": "old_ref_id",
    "Ref ID": "ref_id",
    "Operator (or Applicant)": "operator",
    "Site Name": "site_name",
    "Technology Type": "technology",
    "Storage Type": "storage_type",
    "Storage Co-location REPD Ref ID": "storage_colocation_ref_id",
    "Share Community Scheme": "community_scheme",
    "CHP Enabled": "chp_enabled",
    "CfD Allocation Round": "cfd_allocation_round",
    "RO Banding (ROC/MWh)": "ro_banding",
    "Mounting Type for Solar": "solar_mounting",
    "Development Status": "status",
    "Development Status (short)": "status_short",
    "Are they re-applying (New REPD Ref)": "reapply_new_ref_id",
    "Are they re-applying (Old REPD Ref)": "reapply_old_ref_id",
    "Address": "address",
    "County": "county",
    "Region": "region",
    "Country": "country",
    "Post Code": "post_code",
    "Planning Authority": "planning_authority",
    "Planning Application Reference": "planning_application_ref",
    "Appeal Reference": "appeal_ref",
    "Secretary of State Reference": "sos_ref",
    "Type of Secretary of State Intervention": "sos_intervention_type",
    "Judicial Review": "judicial_review",
    "Offshore Wind Round": "offshore_wind_round",
    "Heat Network Ref": "heat_network_ref",
}
NUMBERS = {
    "Installed Capacity (MWelec)": ("capacity_mw", "MW"),
    "FiT Tariff (p/kWh)": ("fit_tariff_p_per_kwh", "pence/kWh"),
    "CfD Capacity (MW)": ("cfd_capacity_mw", "MW"),
    "Turbine Capacity (MW)": ("turbine_capacity_mw", "MW"),
    "No. of Turbines": ("n_turbines", "1"),
    "Height of Turbines (m)": ("turbine_height_m", "m"),
    "Solar Site Area (sqm)": ("solar_area_m2", "m2"),
    "X-coordinate": ("x_osgb", "m"),
    "Y-coordinate": ("y_osgb", "m"),
}
DATES = {
    "Record Last Updated (dd/mm/yyyy)": "record_updated",
    "Planning Application Submitted": "planning_submitted",
    "Planning Application Withdrawn": "planning_withdrawn",
    "Planning Permission Refused": "planning_refused",
    "Appeal Lodged": "appeal_lodged",
    "Appeal Withdrawn": "appeal_withdrawn",
    "Appeal Refused": "appeal_refused",
    "Appeal Granted": "appeal_granted",
    "Planning Permission  Granted": "planning_granted",
    "Secretary of State - Intervened": "sos_intervened",
    "Secretary of State - Refusal": "sos_refusal",
    "Secretary of State - Granted": "sos_granted",
    "Planning Permission Expired": "planning_expired",
    "Under Construction": "under_construction",
    "Operational": "operational",
}


def release_from_page(html: str) -> tuple[str, pd.Timestamp]:
    """CSV URL and release month (first of the month) from the publication page HTML."""
    url = re.search(r'href="(https://assets\.publishing\.service\.gov\.uk/[^"]+\.csv)"', html)
    label = re.search(r"\(REPD\):\s*([A-Za-z]+ \d{4})", html)
    if not url or not label:
        raise ValueError("REPD CSV link or release label not found on the publication page")
    return url.group(1), pd.to_datetime(label.group(1), format="%B %Y")


def parse(path: str | pathlib.Path) -> pd.DataFrame:
    """Read an REPD CSV (windows-1252) into the typed table."""
    raw = pd.read_csv(path, encoding="cp1252", dtype=str, keep_default_na=False)
    raw.columns = [c.strip() for c in raw.columns]
    blank = pd.Series("", index=raw.index)
    out = {}
    for src, dst in TEXT.items():
        out[dst] = raw.get(src, blank).str.strip()
    for src, (dst, _) in NUMBERS.items():
        out[dst] = pd.to_numeric(raw.get(src, blank).str.strip(), errors="coerce")
    for src, dst in DATES.items():
        out[dst] = pd.to_datetime(
            raw.get(src, blank).str.strip(), format="%d/%m/%Y", errors="coerce"
        )
    frame = pd.DataFrame(out)
    frame["latitude"], frame["longitude"] = osgb_to_wgs84(frame["x_osgb"], frame["y_osgb"])
    return frame


def osgb_to_wgs84(x: pd.Series, y: pd.Series) -> tuple[np.ndarray, np.ndarray]:
    """British National Grid metres -> (latitude, longitude); NaN where either is missing."""
    from pyproj import Transformer

    lat = np.full(len(x), np.nan)
    lon = np.full(len(x), np.nan)
    ok = (x.notna() & y.notna()).to_numpy()
    if ok.any():
        t = Transformer.from_crs("EPSG:27700", "EPSG:4326", always_xy=True)
        lon[ok], lat[ok] = t.transform(x.to_numpy()[ok], y.to_numpy()[ok])
    return lat, lon


class UKREPDProvider(RegisterProvider):
    """REPD release appended as a ``snapshot_date`` slice; partition = release month."""

    name = "uk-repd"
    store_prefix = "bkr/obs/energy/uk_repd.icechunk"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the current CSV; ``[]`` when its release month is not the partition's."""
        headers = {"User-Agent": USER_AGENT}
        page = requests.get(PAGE_URL, headers=headers, timeout=60)
        page.raise_for_status()
        url, month = release_from_page(page.text)
        if month != self.partition_bounds(it)[0]:
            return []
        dest = self.scratch(temp_dir, "repd.csv")
        response = requests.get(url, headers=headers, timeout=300)
        response.raise_for_status()
        dest.write_bytes(response.content)
        return [str(dest)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Parse the CSV into the snapshot dataset."""
        frame = parse(input_files[0])
        units = {dst: unit for dst, unit in NUMBERS.values()}
        units |= {"latitude": "degrees_north", "longitude": "degrees_east"}
        return frame_to_dataset(frame, self.partition_bounds(it)[0], ATTRS, units)

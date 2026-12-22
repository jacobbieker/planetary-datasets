"""Danish Energy Agency (Energistyrelsen) wind turbine master data register, dated snapshots.

Store ``bkr/obs/energy/dk_ens_wind.icechunk``: one row per grid-connected turbine in Denmark since
1977 (GSRN id, park id, grid-connection and de-registration dates, capacity kW, rotor diameter,
hub height, make/type, land or sea, municipality, UTM position). Each release is appended as one
``snapshot_date`` slice (the release's "ultimo" month end). ``register_part`` is ``current``
(Vinddata, active and recently de-registered turbines) or ``historic`` (Historiske vinddata,
turbines de-registered more than three years ago, ultimo 2022).

Not stored: the monthly/annual production columns and the separate park-production file.
Position: UTM zone 32N, ETRS89 (EPSG:25832) for the whole country (the page says Bornholm is
UTM33 but its values, x about 880000, are zone-32 values); ``latitude``/``longitude`` WGS84 are
derived. Unknown rotor diameter or hub height are 0.1 m in the source and kept as is.

Licence: NOT STATED on the live page. https://ens.dk/analyser-og-statistik/data-oversigt-over-energisektoren
carries no licence or terms for the register (checked 2026-12-22); ENS's Frekvensregister on the
Danish data portal is "Aaben, offentlig datalicens (Danmark)" but that is a different dataset, and
a DTU copy of the historic register is CC BY 4.0 (DTU's own licence). Treated as ambiguous:
research opt-in, Danish public-sector information, attribution to Energistyrelsen.

Needs ``openpyxl`` to read the workbooks.
"""

from __future__ import annotations

import calendar
import pathlib
import re
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr

from planetary_datasets.providers.assets._register import RegisterProvider, frame_to_dataset

PAGE_URL = "https://ens.dk/analyser-og-statistik/data-oversigt-over-energisektoren"
BASE = "https://ens.dk"
USER_AGENT = "planetary-datasets (dk-ens-wind)"
LICENSE = (
    "No licence or terms stated on the Energistyrelsen page for the Stamdataregister for "
    "vindkraftanlaeg (checked 2026-12-22). Danish public-sector information; research opt-in; "
    "attribute Energistyrelsen. Not verified as open-licensed: keep out of default readers."
)
ATTRS = {
    "title": "Danish Energy Agency wind turbine master data register (Stamdataregister)",
    "source": "Energistyrelsen (Danish Energy Agency), Stamdataregister for vindkraftanlaeg",
    "source_url": PAGE_URL,
    "license": LICENSE,
    "citation": "Energistyrelsen, Stamdataregister for vindkraftanlaeg, Vinddata and Historiske vinddata",
    "attribution": "Energistyrelsen (Danish Energy Agency)",
    "crs_note": "x_utm32/y_utm32 are EPSG:25832 metres; latitude/longitude WGS84 derived",
    "opt_in": "ambiguous licence; not for default readers or schedules",
}
COLUMNS = {
    "Møllenummer (GSRN)": "gsrn",
    "Parknummer (relation)": "park_id",
    "Dato for oprindelig nettilslutning": "connected",
    "Dato for afmeldning": "deregistered",
    "Kapacitet (kW)": "capacity_kw",
    "Rotor-diameter (m)": "rotor_diameter_m",
    "Navhøjde (m)": "hub_height_m",
    "Fabrikat": "make",
    "Typebetegnelse": "model",
    "Type af placering": "placement",
    "Kommune": "municipality",
    "MatrikelLav": "cadastral_district",
    "Matrikel-nummer": "cadastral_number",
    "UTM x-koordinat": "x_utm32",
    "UTM y-koordinat": "y_utm32",
    "Koordinatoprindelse": "coordinate_origin",
}
DATES = ("connected", "deregistered")
NUMBERS = {
    "capacity_kw": "kW",
    "rotor_diameter_m": "m",
    "hub_height_m": "m",
    "x_utm32": "m",
    "y_utm32": "m",
}
UNITS = NUMBERS | {"latitude": "degrees_north", "longitude": "degrees_east"}
TEXT = tuple(v for v in COLUMNS.values() if v not in DATES and v not in NUMBERS)


def releases_from_page(html: str) -> dict:
    """Download URLs and the current release's month end from the page HTML.

    Returns:
        ``{"current": url, "historic": url, "snapshot": Timestamp}`` where ``snapshot`` is the
        last day of the "ultimo MM YYYY" month named on the Vinddata link.
    """
    links = re.findall(
        r'<a [^>]*href="([^"]*/media/\d+/download)"[^>]*>(.*?)</a>', html, flags=re.S
    )
    found = {}
    for href, label in links:
        text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", label)).replace("&nbsp;", " ")
        url = href if href.startswith("http") else BASE + href
        month = re.search(r"Vinddata \(ultimo (\d{1,2}) (\d{4})\)", text)
        if month and text.startswith("Vinddata"):
            m, y = int(month.group(1)), int(month.group(2))
            found["current"] = url
            found["snapshot"] = pd.Timestamp(y, m, calendar.monthrange(y, m)[1])
        elif text.startswith("Historiske vinddata"):
            found["historic"] = url
    if not {"current", "historic", "snapshot"} <= found.keys():
        raise ValueError(f"Vinddata links not found on the ENS page: {sorted(found)}")
    return found


def _number(values: pd.Series) -> pd.Series:
    """Numbers as numbers or text with a decimal comma."""
    text = values.astype(object).where(values.notna(), "").astype(str).str.strip()
    return pd.to_numeric(text.str.replace(",", ".", regex=False), errors="coerce")


def read_workbook(path: str | pathlib.Path, part: str) -> pd.DataFrame:
    """Stamdata columns of one workbook (header on row 3), typed, with WGS84 position."""
    import openpyxl

    sheet = openpyxl.load_workbook(path, read_only=True, data_only=True).worksheets[0]
    rows = list(sheet.iter_rows(values_only=True))
    header = [str(c).strip() if c is not None else "" for c in rows[2]]
    raw = pd.DataFrame(rows[3:], columns=header)
    out = {}
    for src, dst in COLUMNS.items():
        col = raw[src] if src in raw else pd.Series(None, index=raw.index, dtype=object)
        if dst in DATES:
            out[dst] = pd.to_datetime(col, errors="coerce")
        elif dst in NUMBERS:
            out[dst] = _number(col)
        else:
            out[dst] = col.astype(object).where(col.notna(), "").astype(str).str.strip()
    frame = pd.DataFrame(out)
    frame = frame[frame["gsrn"] != ""].reset_index(drop=True)
    frame["register_part"] = part
    frame["latitude"], frame["longitude"] = utm32_to_wgs84(frame["x_utm32"], frame["y_utm32"])
    return frame


def utm32_to_wgs84(x: pd.Series, y: pd.Series) -> tuple[np.ndarray, np.ndarray]:
    """ETRS89 / UTM 32N metres -> (latitude, longitude); NaN where either is missing."""
    from pyproj import Transformer

    lat = np.full(len(x), np.nan)
    lon = np.full(len(x), np.nan)
    ok = (x.notna() & y.notna()).to_numpy()
    if ok.any():
        t = Transformer.from_crs("EPSG:25832", "EPSG:4326", always_xy=True)
        lon[ok], lat[ok] = t.transform(x.to_numpy()[ok], y.to_numpy()[ok])
    return lat, lon


class DKENSWindProvider(RegisterProvider):
    """ENS wind register appended as a ``snapshot_date`` slice; partition = ultimo month."""

    name = "dk-ens-wind"
    store_prefix = "bkr/obs/energy/dk_ens_wind.icechunk"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the Vinddata and Historiske vinddata workbooks when the current release is
        the partition's month, else ``[]``."""
        headers = {"User-Agent": USER_AGENT}
        page = requests.get(PAGE_URL, headers=headers, timeout=60)
        page.raise_for_status()
        rel = releases_from_page(page.text)
        start, end = self.partition_bounds(it)
        if not start <= rel["snapshot"] < end:
            return []
        paths = []
        for part in ("current", "historic"):
            dest = self.scratch(temp_dir, f"{part}.xlsx")
            response = requests.get(rel[part], headers=headers, timeout=300)
            response.raise_for_status()
            dest.write_bytes(response.content)
            paths.append(str(dest))
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Parse both workbooks into one snapshot dataset."""
        snapshot = self.partition_bounds(it)[1] - pd.Timedelta(days=1)  # ultimo
        frame = pd.concat(
            [read_workbook(p, part) for p, part in zip(input_files, ("current", "historic"))],
            ignore_index=True,
        )
        return frame_to_dataset(frame, snapshot, ATTRS, UNITS)

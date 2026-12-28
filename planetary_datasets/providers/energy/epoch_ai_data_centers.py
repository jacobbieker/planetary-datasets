"""Epoch AI frontier AI data centre register as dated snapshots.

One row per data centre (``dataset="data_centers"``), per construction-timeline entry
(``"timelines"``) or per chip-quantity estimate (``"chip_quantities"``) along the ragged
``time`` dimension (the snapshot day), in ``bkr/obs/energy/epoch_ai_data_centers.icechunk``.
Power (MW), H100-equivalents, capital cost, status, owner, users, country, address and, for
chip rows, chip type and units. The register has no coordinates, only addresses. Chiller,
cooling-tower and chip-type reference tables, and the long per-site source text, are not
stored. Only the current day can be fetched (the files hold the latest release).

Source: https://epoch.ai/data/ai-data-centers (zip ``data_centers.zip``).

Licence (the site and the zip README): "Epoch AI's data is free to use, distribute, and
reproduce provided the source and authors are credited under the Creative Commons
Attribution license" (https://creativecommons.org/licenses/by/4.0/).
"""

from __future__ import annotations

import io
import pathlib
import zipfile
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    naive_utc,
)

URL = "https://epoch.ai/data/data_centers/data_centers.zip"
USER_AGENT = "planetary-datasets (epoch-ai-data-centers)"
FIRST_DAY = "2026-12-22"
LICENSE = (
    "Epoch AI's data is free to use, distribute, and reproduce provided the source and "
    "authors are credited under the Creative Commons Attribution license "
    "(https://creativecommons.org/licenses/by/4.0/)"
)
CITATION = (
    "Epoch AI, 'AI data centers'. Published online at epoch.ai. "
    "Retrieved from 'https://epoch.ai/data/ai-data-centers' [online resource]."
)

SHORT, LONG = 160, 2048
TEXT = {  # variable -> width
    "dataset": SHORT,
    "name": SHORT,
    "country": SHORT,
    "address": 512,
    "owner": 512,
    "users": 512,
    "chip_types": 512,
    "construction_status": LONG,
    "chip_type": SHORT,
    "notes": LONG,
}
FLOAT = {
    "power_mw": ("MW", "power (current, or at the timeline date)"),
    "it_power_mw": ("MW", "IT power at the timeline date"),
    "h100_equivalents": ("1", "H100-equivalent compute"),
    "capital_cost_busd_2025": ("billion USD (2025)", "total capital cost"),
    "buildings_operational": ("1", "buildings operational at the timeline date"),
    "units": ("1", "number of chips"),
}

DATA_CENTERS = {
    "Name": "name", "Country": "country", "Address": "address", "Owner": "owner",
    "Users": "users", "Current chip types": "chip_types",
    "Current power (MW)": "power_mw", "Current H100 equivalents": "h100_equivalents",
    "Current total capital cost (2025 USD billions)": "capital_cost_busd_2025",
}  # fmt: skip
TIMELINES = {
    "Data center": "name", "Date": "date", "Construction status": "construction_status",
    "Buildings operational": "buildings_operational", "IT power (MW)": "it_power_mw",
    "Power (MW)": "power_mw", "H100 equivalents": "h100_equivalents",
    "Total capital cost (2025 USD billions)": "capital_cost_busd_2025",
}  # fmt: skip
CHIPS = {
    "Data center": "name", "Date": "date", "Chip type": "chip_type", "Number of Units": "units",
    "Owner": "owner", "User": "users", "Notes": "notes",
}  # fmt: skip


def snapshot_day(now=None) -> pd.Timestamp:
    """Midnight of the current day, UTC."""
    now = pd.Timestamp.now("UTC") if now is None else pd.Timestamp(now)
    return naive_utc(now).normalize()


def stack_tables(zip_path: str) -> pd.DataFrame:
    """The three register tables of the zip in one long table (``date`` NaT for sites)."""
    frames = []
    with zipfile.ZipFile(zip_path) as zf:
        for member, cols, label in (
            ("data_centers.csv", DATA_CENTERS, "data_centers"),
            ("data_center_timelines.csv", TIMELINES, "timelines"),
            ("data_center_chip_quantities.csv", CHIPS, "chip_quantities"),
        ):
            with zf.open(member) as fh:
                raw = pd.read_csv(io.BytesIO(fh.read()), usecols=list(cols))
            table = raw.rename(columns=cols)
            table["dataset"] = label
            if "date" in table:
                table["date"] = pd.to_datetime(table["date"], errors="coerce")
            for col in ("units", "buildings_operational", "power_mw", "it_power_mw"):
                if col in table:
                    table[col] = pd.to_numeric(
                        table[col].astype(str).str.replace(",", ""), errors="coerce"
                    )
            frames.append(table)
    out = pd.concat(frames, ignore_index=True)
    for col in ("date", *TEXT, *FLOAT):
        if col not in out:
            out[col] = pd.NaT if col == "date" else (np.nan if col in FLOAT else "")
    return out


def to_dataset(table: pd.DataFrame, snapshot: pd.Timestamp) -> xr.Dataset:
    """Stacked table -> dataset on ``time`` (= snapshot day, repeated)."""
    data = {"date": ("time", pd.to_datetime(table["date"]).to_numpy("datetime64[ns]"))}
    for name, width in TEXT.items():
        text = table[name].astype(object).where(table[name].notna(), "").astype(str)
        data[name] = ("time", text.str.slice(0, width).to_numpy(f"<U{width}"))
    for name in FLOAT:
        data[name] = ("time", pd.to_numeric(table[name], errors="coerce").to_numpy("float64"))
    ds = xr.Dataset(data, coords={"time": np.full(len(table), np.datetime64(snapshot, "ns"))})
    for name, (units, long_name) in FLOAT.items():
        ds[name].attrs = {"units": units, "long_name": long_name}
    ds["date"].attrs = {"long_name": "timeline / estimate date (NaT for data_centers rows)"}
    ds["time"].attrs = {"long_name": "snapshot day"}
    ds.attrs = {
        "title": "Epoch AI frontier AI data centres",
        "source": "Epoch AI, AI data centers (https://epoch.ai/data/ai-data-centers)",
        "source_url": "https://epoch.ai/data/ai-data-centers",
        "license": LICENSE,
        "citation": CITATION,
        "attribution": "Epoch AI",
        "snapshot_date": f"{snapshot:%Y-%m-%d}",
        "note": "time is the snapshot day; each snapshot holds the full register",
    }
    return ds


class EpochDataCentersProvider(PointObservationProvider):
    """One partition per snapshot day; only the current day can be fetched."""

    name = "epoch_ai_data_centers"
    append_dim = "time"
    store_prefix = "bkr/obs/energy/epoch_ai_data_centers.icechunk"
    partition_freq = "D"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the zip; ``[]`` unless ``it`` is today."""
        start, _ = self.partition_bounds(it)
        if start != snapshot_day():
            logger.info(f"{start:%Y-%m-%d} is not today; Epoch serves only the latest release")
            return []
        dest = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("epoch")
        path = dest / "data_centers.zip"
        resp = requests.get(URL, headers={"User-Agent": USER_AGENT}, timeout=300)
        resp.raise_for_status()
        path.write_bytes(resp.content)
        return [str(path)]

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Stack the tables into the snapshot dataset."""
        start, end = self.partition_bounds(it)
        return clip_to_window(to_dataset(stack_tables(input_files[0]), start), start, end)

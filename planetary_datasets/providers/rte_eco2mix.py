"""RTE eco2mix: French electricity demand, forecasts, generation by fuel and exchanges.

Source: Open Data Reseaux Energies (ODRE, an Opendatasoft portal), datasets
``eco2mix-national-cons-def``, ``eco2mix-national-tr`` and ``eco2mix-regional-cons-def``,
fetched through the keyless bulk export endpoint ``/exports/csv`` one window at a time.

Licence: Licence Ouverte v2.0 (Etalab), shown as the dataset's ``License`` on its ODRE page
(https://odre.opendatasoft.com/explore/dataset/eco2mix-national-cons-def/information/,
licence text https://www.etalab.gouv.fr/wp-content/uploads/2017/04/ETALAB-Licence-Ouverte-v2.0.pdf).
Reuse requires attributing the source: publisher RTE, via ODRE.

Store ``bkr/obs/grid/rte_eco2mix.icechunk``, one Zarr group per dataset (UTC, naive ``time``)::

    national     eco2mix-national-cons-def, 15 min, 2012-01-01 on, monthly partitions
    national_tr  eco2mix-national-tr, 15 min, rolling recent days, daily partitions
    regional     eco2mix-regional-cons-def, 30 min, (time, region), 2013-01-01 on

Open one with ``xr.open_zarr(store, group="national", consolidated=False)``. Values are MW
unless noted; ``taux_co2`` is g/kWh and ``tco_*``/``tch_*`` are percent.
"""

from __future__ import annotations

import io
import pathlib
import time
from typing import List
from urllib.parse import urlencode

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.store import existing_times

BASE_URL = "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets"
USER_AGENT = "planetary-datasets (rte-eco2mix)"
LICENSE = "Licence Ouverte v2.0 (Etalab)"
LICENSE_URL = (
    "https://www.etalab.gouv.fr/wp-content/uploads/2017/04/ETALAB-Licence-Ouverte-v2.0.pdf"
)
SOURCE_URL = "https://odre.opendatasoft.com/explore/dataset/eco2mix-national-cons-def/"
ATTRIBUTION = "Source: RTE (eCO2mix), via Open Data Reseaux Energies (ODRE), Licence Ouverte v2.0"

_NATIONAL_VARS = (
    "consommation prevision_j1 prevision_j fioul charbon gaz nucleaire eolien eolien_terrestre "
    "eolien_offshore solaire hydraulique pompage bioenergies ech_physiques taux_co2 "
    "ech_comm_angleterre ech_comm_espagne ech_comm_italie ech_comm_suisse "
    "ech_comm_allemagne_belgique fioul_tac fioul_cogen fioul_autres gaz_tac gaz_cogen gaz_ccg "
    "gaz_autres hydraulique_fil_eau_eclusee hydraulique_lacs hydraulique_step_turbinage "
    "bioenergies_dechets bioenergies_biomasse bioenergies_biogaz stockage_batterie "
    "destockage_batterie"
).split()
_REGIONAL_VARS = (
    "consommation thermique nucleaire eolien solaire hydraulique pompage bioenergies "
    "ech_physiques stockage_batterie destockage_batterie eolien_terrestre eolien_offshore "
    "tco_thermique tch_thermique tco_nucleaire tch_nucleaire tco_eolien tch_eolien "
    "tco_solaire tch_solaire tco_hydraulique tch_hydraulique tco_bioenergies tch_bioenergies"
).split()

#: INSEE codes of the twelve regions of the regional dataset (Corsica is not in it).
REGIONS = {
    "11": "Ile-de-France",
    "24": "Centre-Val de Loire",
    "27": "Bourgogne-Franche-Comte",
    "28": "Normandie",
    "32": "Hauts-de-France",
    "44": "Grand Est",
    "52": "Pays de la Loire",
    "53": "Bretagne",
    "75": "Nouvelle-Aquitaine",
    "76": "Occitanie",
    "84": "Auvergne-Rhone-Alpes",
    "93": "Provence-Alpes-Cote d'Azur",
}

#: ``dataset`` ids, store group, grid step, partition frequency, first partition, variables.
DATASETS = {
    "national": dict(
        id="eco2mix-national-cons-def",
        step="15min",
        part="MS",
        first="2012-01-01",
        variables=_NATIONAL_VARS,
    ),
    "national_tr": dict(
        id="eco2mix-national-tr",
        step="15min",
        part="D",
        first="2026-10-31",
        variables=_NATIONAL_VARS,
    ),
    "regional": dict(
        id="eco2mix-regional-cons-def",
        step="30min",
        part="MS",
        first="2013-01-01",
        variables=_REGIONAL_VARS,
    ),
}

_UNITS = {
    "taux_co2": "g/kWh",
    **{v: "percent" for v in _REGIONAL_VARS if v.startswith(("tco_", "tch_"))},
}
_SLEEP_S = 1.0  # between requests; the portal's per-dataset quota is 50000 calls a year.


def _grid(spec: dict, start: pd.Timestamp) -> pd.DatetimeIndex:
    """The regular time grid of the partition window starting at ``start``."""
    end = start + pd.tseries.frequencies.to_offset(spec["part"])
    return pd.date_range(start, end, freq=spec["step"], inclusive="left")


def export_csv(dataset_id: str, start: pd.Timestamp, end: pd.Timestamp, session=None) -> str:
    """CSV text of one window ``[start, end)`` of a dataset, keyless bulk export.

    Args:
        dataset_id: ODRE dataset id.
        start: Window start, naive UTC.
        end: Window end (exclusive), naive UTC.
        session: Optional ``requests.Session``.

    Returns:
        Semicolon-separated CSV text with a header row.
    """
    fmt = "%Y-%m-%dT%H:%M:%S"
    query = urlencode(
        {
            "where": f"date_heure>=date'{start.strftime(fmt)}' and date_heure<date'{end.strftime(fmt)}'",
            "order_by": "date_heure",
            "delimiter": ";",
        }
    )
    url = f"{BASE_URL}/{dataset_id}/exports/csv?{query}"
    getter = session or requests
    last: Exception | None = None
    for attempt in range(4):
        try:
            resp = getter.get(url, headers={"User-Agent": USER_AGENT}, timeout=300)
            if resp.status_code == 429:
                time.sleep(30 * (attempt + 1))
                continue
            resp.raise_for_status()
            time.sleep(_SLEEP_S)
            return resp.content.decode("utf-8-sig")
        except requests.RequestException as exc:
            last = exc
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"ODRE export of {dataset_id} failed: {last}")


def parse_csv(text: str, spec: dict, regional: bool) -> xr.Dataset:
    """Turn an export into a dataset on its own rows, with no grid applied.

    Args:
        text: CSV text from :func:`export_csv`.
        spec: Entry of :data:`DATASETS`.
        regional: True for the regional layout (a ``code_insee_region`` column).

    Returns:
        Dataset on ``time`` (and ``region``) holding the dataset's variables as float32 and
        ``nature`` as text; absent columns are NaN.
    """
    df = pd.read_csv(io.StringIO(text), sep=";", dtype=str)
    if df.empty:
        return xr.Dataset()
    t = pd.to_datetime(df["date_heure"], utc=True).dt.tz_convert(None).astype("datetime64[ns]")
    frame = pd.DataFrame({"time": t, "nature": df["nature"].fillna("")})
    for name in spec["variables"]:
        col = df[name] if name in df else pd.Series(np.nan, index=df.index)
        frame[name] = pd.to_numeric(col, errors="coerce").astype("float32")
    if regional:
        frame["region"] = df["code_insee_region"].astype(str)
        frame = frame.drop_duplicates(["time", "region"], keep="last").set_index(["time", "region"])
    else:
        frame = frame.drop_duplicates("time", keep="last").set_index("time")
    return xr.Dataset.from_dataframe(frame)


class RTEEco2mixProvider(BaseProvider):
    """One window of eCO2mix (a month, or a day for the real-time dataset) per partition.

    A window is only written once it is complete (for the regional dataset every region
    reaches the end of the window), so a half-consolidated month is retried later rather
    than stored with holes. Windows missing on the 15/30-minute grid are NaN.

    Args:
        dataset: Key of :data:`DATASETS`.
    """

    name = "rte_eco2mix"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/rte_eco2mix.icechunk"
    alignment_coords = ("region",)
    guard_memory = False

    def __init__(self, dataset: str = "national", config=None):
        if dataset not in DATASETS:
            raise ValueError(f"unknown dataset {dataset!r}; one of {sorted(DATASETS)}")
        super().__init__(config=config)
        self.dataset = dataset
        self.spec = DATASETS[dataset]
        self.group = dataset
        self.regional = dataset == "regional"
        self.name = f"rte_eco2mix_{dataset}"

    def partitions(self, start=None, end=None) -> pd.DatetimeIndex:
        """Partition starts from ``start`` (default: the first) up to now, whole windows only."""
        start = pd.Timestamp(start or self.spec["first"])
        end = pd.Timestamp(end) if end is not None else pd.Timestamp.now("UTC").tz_localize(None)
        starts = pd.date_range(start, end, freq=self.spec["part"])
        return starts[
            [
                _grid(self.spec, s)[-1]
                + pd.Timedelta(pd.tseries.frequencies.to_offset(self.spec["step"]))
                <= end
                for s in starts
            ]
        ]

    def missing_timesteps(self, desired):
        """Partitions in ``desired`` whose window start is not yet in this dataset's group."""
        desired = list(desired)
        stored = existing_times(self.get_icechunk_repo(), append_dim="time", group=self.group)
        if stored.size == 0:
            return desired
        return [t for t in desired if np.datetime64(pd.Timestamp(t), "ns") not in stored]

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        start = pd.Timestamp(it).tz_localize(None) if pd.Timestamp(it).tzinfo else pd.Timestamp(it)
        grid = _grid(self.spec, start)
        end = grid[-1] + pd.Timedelta(pd.tseries.frequencies.to_offset(self.spec["step"]))
        text = export_csv(self.spec["id"], start, end)
        if text.count("\n") < 2:
            return []
        path = pathlib.Path(temp_dir) / f"{self.dataset}_{start:%Y%m%dT%H%M}.csv"
        path.write_text(text, encoding="utf-8")
        return [str(path)]

    def complete(self, ds: xr.Dataset, grid: pd.DatetimeIndex) -> bool:
        """True when the data reaches the last step of the window (for every region)."""
        if "time" not in ds.coords or ds.sizes.get("time", 0) == 0:
            return False
        last = np.datetime64(grid[-1], "ns")
        present = ds["nature"].astype(str).values != ""
        times = ds["time"].values
        if not self.regional:
            return bool(present.any() and times[present].max() >= last)
        return all(
            present[:, i].any() and times[present[:, i]].max() >= last
            for i in range(present.shape[1])
        )

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        start = pd.Timestamp(it)
        grid = _grid(self.spec, start)
        text = pathlib.Path(input_files[0]).read_text(encoding="utf-8")
        ds = parse_csv(text, self.spec, self.regional)
        if ds.sizes.get("time", 0) == 0:
            return xr.Dataset()
        ds = ds.reindex(time=grid)
        if self.regional:
            ds = ds.reindex(region=list(REGIONS))
        ds["nature"] = ds["nature"].fillna("").astype("<U32")
        if not self.complete(ds, grid):
            logger.info(f"{self.name}: window {start} not complete upstream yet; skipping")
            return xr.Dataset()
        for name, units in _UNITS.items():
            if name in ds:
                ds[name].attrs["units"] = units
        for name in self.spec["variables"]:
            ds[name].attrs.setdefault("units", "MW")
        if self.regional:
            ds = ds.assign_coords(region_name=("region", list(REGIONS.values())))
        ds.attrs.update(
            title=f"RTE eCO2mix ({self.spec['id']})",
            source=f"RTE eCO2mix via ODRE dataset {self.spec['id']}",
            source_url=f"{BASE_URL.replace('/api/explore/v2.1/catalog/datasets', '/explore/dataset')}/{self.spec['id']}/",
            license=LICENSE,
            license_url=LICENSE_URL,
            attribution=ATTRIBUTION,
            time_convention="UTC; the portal's date_heure field",
        )
        return ds

    def run_partition(self, it, check_present: bool = True) -> bool:
        """As the base, but an empty (incomplete) window is nothing to do."""
        repo = self.get_icechunk_repo()
        if check_present and not self.missing_timesteps(pd.DatetimeIndex([it])):
            return False
        with self.local_tempdir() as temp_dir:
            files = self.fetch(it, temp_dir=temp_dir)
            if not files:
                return False
            ds = self.process(files, it, temp_dir=temp_dir)
            if ds.sizes.get("time", 0) == 0:
                return False
            return self.write_to_icechunk(self.store_for(ds, repo), self.prepare_names(ds, repo))

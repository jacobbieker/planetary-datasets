"""IOOS National Glider Data Assembly Center profiles, 2003 to the present.

The glider DAC (https://gliders.ioos.us) serves every deployment US and partner groups
submit as one ERDDAP ``TrajectoryProfile`` dataset: Slocum, Spray and Seaglider
deployments, about 2,600 datasets. A real-time dataset is named
``<glider>-<YYYYMMDDTHHMM>``, and the delayed-mode reprocessing of a deployment, when
its operator submits one, ``<glider>-<YYYYMMDDTHHMM>-delayed``.

The store, ``bkr/obs/ioos_gliders.icechunk``, uses the profile layout of
:mod:`~planetary_datasets.providers.observations.erddap` (CF contiguous ragged arrays):

* ``profile``: ``profile_id``, ``time`` (the profile's time), ``latitude``,
  ``longitude``, the depth-averaged current (``time_uv``, ``lat_uv``, ``lon_uv``, ``u``,
  ``v`` and their flags), ``profile_dataset_index`` and ``profile_level_start`` /
  ``profile_level_count``.
* ``level``: the IOOS glider DAC v2 core variables (``depth``, ``pressure``,
  ``temperature``, ``salinity``, ``conductivity``, ``density``, the per-level
  ``precise_time`` / ``precise_lat`` / ``precise_lon``) and the commonest optional
  sensors (:data:`LEVEL_VARIABLES`), each with its ``*_qc`` flag. A variable a
  deployment lacks is NaN (NaT for times). Other sensors and the per-test QARTOD flags
  are not kept.
* ``dataset``: one row per deployment, with its ``license`` and platform attributes.
* ``day``: runs of ``profile`` rows per UTC day, used by :func:`open_ioos_gliders`.

Real-time or delayed. When a delayed-mode dataset exists for a deployment as a month is
written, only it is taken; otherwise the real-time one. A delayed-mode dataset published
after its months were written is not added to them.

Partitions are calendar months from :data:`FIRST_MONTH`, taken a day after the month
ends, written in eight hash batches of datasets. Each dataset's variable list is read
once from its ``info`` page so that only the stored variables are requested.

Licence: the DAC's data are US federal or federally funded and published without
restriction; most datasets carry a CC0 / public-domain statement or ask for
acknowledgement. Each deployment's ``license`` text is kept verbatim.
"""

from __future__ import annotations

import csv
import io
from typing import Dict, List, Sequence

import icechunk
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations.erddap import (
    ErddapDataset,
    ErddapProfileProvider,
    ErddapRequestError,
    erddap_get,
    open_profiles,
)

SERVER = "https://gliders.ioos.us/erddap"
STORE_PREFIX = "bkr/obs/ioos_gliders.icechunk"
#: The first month a DAC dataset starts in.
FIRST_MONTH = "2003-06-01"
DELAYED_SUFFIX = "-delayed"
LICENSE = (
    "IOOS National Glider DAC: US federal / federally funded data, distributed without "
    "restriction; most datasets are CC0 or public domain and ask for acknowledgement of "
    "the operator. Per-deployment terms are in the dataset table's license variable."
)

PROFILE_VARIABLES = ("profile_id", "time", "latitude", "longitude", "time_uv", "lat_uv",
                     "lon_uv", "u", "v", "u_qc", "v_qc")  # fmt: skip

_CORE = ("depth", "pressure", "temperature", "salinity", "conductivity", "density")
_OPTIONAL = ("dissolved_oxygen", "oxygen_concentration", "oxygen_saturation", "chlorophyll",
             "chlorophyll_a", "cdom", "backscatter", "potential_temperature")  # fmt: skip
#: Level variables kept, each followed by its QC flag.
LEVEL_VARIABLES = (
    *(name for var in (*_CORE, *_OPTIONAL) for name in (var, f"{var}_qc")),
    "precise_time",
    "precise_lat",
    "precise_lon",
)


class IOOSGlidersProvider(ErddapProfileProvider):
    """One month of glider profiles from the IOOS glider DAC."""

    name = "ioos_gliders"
    store_prefix = STORE_PREFIX
    server = SERVER
    license = LICENSE
    cdm_data_types = ("TrajectoryProfile",)
    #: Real-time profiles reach the DAC within hours of a surfacing.
    settle_days = 1
    #: A delayed-mode glider month is up to ~1.5 million levels; batches bound memory.
    batches = 8
    profile_variables = PROFILE_VARIABLES
    level_variables = LEVEL_VARIABLES
    dataset_attrs = (
        "title",
        "institution",
        "cdm_data_type",
        "license",
        "platform_type",
        "wmo_id",
        "deployment_id",
        "creator_name",
    )

    def __init__(self, config=None):
        """A provider whose listings are taken on first use."""
        super().__init__(config=config)
        self._variables: Dict[str, List[str]] = {}

    def datasets_for(self, it) -> List[ErddapDataset]:
        """The month's deployments, the delayed-mode dataset in place of a real-time one."""
        found = super().datasets_for(it)
        every = {d.dataset_id for d in self.catalogue()}
        return [d for d in found if f"{d.dataset_id}{DELAYED_SUFFIX}" not in every]

    def dataset_variables(self, dataset_id: str) -> List[str]:
        """The variables a dataset has, from its ``info`` page (cached); [] if unknown."""
        if dataset_id not in self._variables:
            try:
                body = erddap_get(f"{self.server}/info/{dataset_id}/index.csv", timeout=300)
            except ErddapRequestError as exc:
                logger.warning(f"{self.name}: no variable list for {dataset_id}: {exc}")
                return []
            rows = csv.reader(io.StringIO(body.decode("utf-8") if body else ""))
            self._variables[dataset_id] = [r[1] for r in rows if r and r[0] == "variable"]
        return self._variables[dataset_id]

    def request_variables(self, dataset: ErddapDataset) -> Sequence[str] | None:
        """The stored variables the dataset has, plus its profile id; all if unknown."""
        has = set(self.dataset_variables(dataset.dataset_id))
        if not has:
            return None
        wanted = [*self.profile_variables, *self.level_variables]
        return [name for name in wanted if name in has]


def open_ioos_gliders(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Glider profiles between two times, with their levels.

    See :func:`planetary_datasets.providers.observations.erddap.open_profiles`.
    """
    return open_profiles(STORE_PREFIX, start, end, bbox=bbox, repo=repo)


__all__ = ["FIRST_MONTH", "IOOSGlidersProvider", "STORE_PREFIX", "open_ioos_gliders"]

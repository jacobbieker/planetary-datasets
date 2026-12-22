"""Dagster asset for Global Renewables Watch v1.0 (research opt-in, manual only).

Licence is ambiguous (MIT repository, CDLA-Permissive-2.0 per a maintainer comment), so no
schedule is attached and nothing reads it by default. See
:mod:`planetary_datasets.providers.energy.global_renewables_watch`.
"""

# NOTE: no ``from __future__ import annotations`` (Dagster compares the context annotation).

import tempfile

import dagster as dg

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.energy import global_renewables_watch as grw


@dg.asset(
    name="global_renewables_watch",
    description=(
        "Global Renewables Watch v1.0 (2024Q2) solar PV polygons and wind turbine points to "
        "bkr/obs/energy/global_renewables_watch/<layer>.parquet. Ambiguous licence: research "
        "opt-in, see LICENSE.txt in the store."
    ),
    key_prefix=["energy"],
    compute_kind="python",
    partitions_def=dg.StaticPartitionsDefinition(list(grw.LAYERS)),
    tags={SCHEDULE_TAG: "manual"},
)
def global_renewables_watch(context: dg.AssetExecutionContext) -> dg.Output[str]:
    """Archive one layer (once; an existing file is never replaced)."""
    with tempfile.TemporaryDirectory() as tmp:
        path = grw.archive(context.partition_key, grw.download(context.partition_key, tmp))
    return dg.Output(path)

"""Dagster asset for the ALAMO float archive, NCEI accession 0210577.

A closed archive (2014-07-15 to 2018-11-11): one partition holds the whole set, run by
hand. See :mod:`planetary_datasets.providers.observations.alamo_ncei`.
"""

# No `from __future__ import annotations`: Dagster reads the raw annotations.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.alamo_ncei import (
    PARTITION,
    AlamoNceiProvider,
)

alamo_ncei_asset = make_provider_asset(
    AlamoNceiProvider,
    freq="1D",
    memory_gb=4,
    partitions_def=dg.DailyPartitionsDefinition(start_date=PARTITION, end_date="2014-07-16"),
    tags={SCHEDULE_TAG: "manual"},
    description="ALAMO air-launched profiling floats (NCEI accession 0210577), whole archive",
    kinds={"icechunk", "https"},
)

__all__ = ["alamo_ncei_asset"]

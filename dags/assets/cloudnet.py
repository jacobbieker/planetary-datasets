"""Dagster asset for Cloudnet classification (hourly per-site profiles).

One partition is one calendar month; the work lives in
:mod:`planetary_datasets.providers.observations.cloudnet`.
"""

# NOTE: no ``from __future__ import annotations`` here (see earlinet.py).

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG

from planetary_datasets.providers.observations.cloudnet import FIRST_MONTH, CloudnetProvider

MONTHLY_CLOUDNET = dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH)
HTTP_TAGS = {"dagster/concurrency_key": "observation-http"}


@dg.asset(
    name="cloudnet_classification",
    description=(
        "Cloudnet target classification at ACTRIS CLU sites reduced to hourly per-site "
        "class-fraction profiles (250 m bins), cloud fraction and cloud base, with the "
        "source file PIDs. CC BY 4.0. Closed archive backfill: run manually."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_CLOUDNET,
    op_tags=HTTP_TAGS,
    tags={SCHEDULE_TAG: "manual"},
    metadata={
        "source": dg.MetadataValue.text("cloudnet.fmi.fi"),
        "format": dg.MetadataValue.text("icechunk"),
    },
)
def cloudnet_classification(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one month of Cloudnet classification profiles."""
    provider = CloudnetProvider()
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    written = provider.run_partition(it)
    return dg.Output(
        value=written,
        metadata={
            "timestamp": dg.MetadataValue.text(str(it)),
            "written": dg.MetadataValue.bool(written),
            "store": dg.MetadataValue.text(provider.store_path),
        },
    )

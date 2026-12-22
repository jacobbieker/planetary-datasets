"""Dagster asset for the BuildingsBench real-building sets (manual, research opt-in).

One static partition per set, each written whole as a group of
``bkr/obs/grid/buildingsbench.icechunk``. The bundle mixes licences (MIT, CC BY 4.0, CC0,
DbCL), so there is no schedule: materialise by hand.
"""

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.buildingsbench import SETS, BuildingsBenchProvider

SET_PARTITIONS = dg.StaticPartitionsDefinition(list(SETS))


@dg.asset(
    name="buildingsbench",
    description=__doc__,
    group_name="grid",
    partitions_def=SET_PARTITIONS,
    compute_kind="python",
    tags={SCHEDULE_TAG: "manual", "dagster/concurrency_key": "buildingsbench"},
    metadata={"store": dg.MetadataValue.text(BuildingsBenchProvider.store_prefix)},
)
# context intentionally unannotated; see dags/assets/flight_marine.py.
def buildingsbench(context) -> dg.MaterializeResult:
    provider = BuildingsBenchProvider(context.partition_key)
    wrote = provider.run_partition(pd.Timestamp(0), check_present=False)
    return dg.MaterializeResult(metadata={"wrote": dg.MetadataValue.bool(wrote)})

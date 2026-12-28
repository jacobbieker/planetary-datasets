"""Dagster assets for Svenska kraftnat Data Service (CC BY 4.0), one per endpoint group.

Each writes one group of ``bkr/obs/grid/svk.icechunk``. Monthly partitions, written three
days after the month ends; the run of the newest month also rechecks the last
``REVISION_MONTHS`` months and applies upstream revisions (the old values stay in history). See
:mod:`planetary_datasets.providers.svk`.
"""

import dagster as dg
import pandas as pd

from planetary_datasets.providers.svk import DATASETS, SvkProvider


def _build(dataset: str) -> dg.AssetsDefinition:
    spec = DATASETS[dataset]

    @dg.asset(
        name=f"svk_{dataset}",
        description=f"Svenska kraftnat {spec['title']} (CC BY 4.0), one month per partition.",
        group_name="grid",
        partitions_def=dg.MonthlyPartitionsDefinition(
            start_date=spec["first"] + "-01",
        ),
        compute_kind="python",
        metadata={"source": dg.MetadataValue.url("https://data.svk.se/")},
        tags={"dagster/concurrency_key": "svk"},
    )
    # `context` is unannotated on purpose: see dags/assets/hurdat2.py.
    def _asset(context) -> dg.MaterializeResult:
        start = (
            pd.Timestamp(context.partition_time_window.start).tz_convert("UTC").tz_localize(None)
        )
        provider = SvkProvider(dataset)
        written = provider.run_partition(start)
        # Revisions are rechecked once per scheduled run (the newest month), not once for every
        # partition of a backfill.
        newest = provider.partitions()
        revised_months = provider.refresh_recent() if len(newest) and start == newest[-1] else 0
        return dg.MaterializeResult(
            metadata={
                "window_start": dg.MetadataValue.text(str(start)),
                "written": dg.MetadataValue.bool(written),
                "revised_months": dg.MetadataValue.int(revised_months),
                "store": dg.MetadataValue.text(provider.store_path),
            }
        )

    return _asset


svk_physical_flows = _build("physical_flows")
svk_afrr_capacity = _build("afrr_capacity")
svk_mfrr_capacity = _build("mfrr_capacity")

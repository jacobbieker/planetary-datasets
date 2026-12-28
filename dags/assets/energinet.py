"""Dagster assets for Energinet Energi Data Service (CC BY 4.0), one per dataset.

Each writes one group of ``bkr/obs/grid/energinet.icechunk``. Monthly partitions, written three
days after the month ends; each run also rechecks the last ``REVISION_MONTHS`` months and applies
upstream revisions (the old values stay in history). See
:mod:`planetary_datasets.providers.energinet`.
"""

import dagster as dg
import pandas as pd

from planetary_datasets.providers.energinet import DATASETS, EnerginetProvider


def _build(dataset: str) -> dg.AssetsDefinition:
    spec = DATASETS[dataset]

    @dg.asset(
        name=f"energinet_{dataset}",
        description=f"Energinet {spec['id']} (CC BY 4.0), one month per partition.",
        group_name="grid",
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=spec["first"] + "-01"),
        compute_kind="python",
        metadata={
            "source": dg.MetadataValue.url(
                f"https://www.energidataservice.dk/tso-electricity/{spec['id']}"
            )
        },
        tags={"dagster/concurrency_key": "energinet"},
    )
    # `context` is unannotated on purpose: see dags/assets/hurdat2.py.
    def _asset(context) -> dg.MaterializeResult:
        start = (
            pd.Timestamp(context.partition_time_window.start).tz_convert("UTC").tz_localize(None)
        )
        provider = EnerginetProvider(dataset)
        written = provider.run_partition(start)
        revised_months = provider.refresh_recent()
        return dg.MaterializeResult(
            metadata={
                "window_start": dg.MetadataValue.text(str(start)),
                "written": dg.MetadataValue.bool(written),
                "revised_months": dg.MetadataValue.int(revised_months),
                "store": dg.MetadataValue.text(provider.store_path),
            }
        )

    return _asset


energinet_production_settlement = _build("production_settlement")
energinet_balance = _build("balance")
energinet_forecasts = _build("forecasts")
energinet_system_now = _build("system_now")

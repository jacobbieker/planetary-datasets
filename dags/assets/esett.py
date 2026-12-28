"""Dagster assets for eSett Open Data (CC0), one per endpoint group.

Each writes one group of ``bkr/obs/grid/esett.icechunk``. Monthly partitions, written three
days after the month ends; the run of the newest month also rechecks the last
``revision_months`` months and applies upstream revisions (the old values stay in history). See
:mod:`planetary_datasets.providers.esett`.
"""

import dagster as dg
import pandas as pd

from planetary_datasets.providers.esett import DATASETS, EsettProvider


def _build(dataset: str) -> dg.AssetsDefinition:
    spec = DATASETS[dataset]

    @dg.asset(
        name=f"esett_{dataset}",
        description=f"eSett {spec['path']} (CC0), one month per partition.",
        group_name="grid",
        partitions_def=dg.MonthlyPartitionsDefinition(
            start_date=spec["first"] + "-01",
            end_date=(spec["last"] + "-28") if spec["last"] else None,
        ),
        compute_kind="python",
        metadata={"source": dg.MetadataValue.url(f"https://opendata.esett.com/")},
        tags={"dagster/concurrency_key": "esett"},
    )
    # `context` is unannotated on purpose: see dags/assets/hurdat2.py.
    def _asset(context) -> dg.MaterializeResult:
        start = (
            pd.Timestamp(context.partition_time_window.start).tz_convert("UTC").tz_localize(None)
        )
        provider = EsettProvider(dataset)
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


esett_prices = _build("prices")
esett_prices_two_price = _build("prices_two_price")
esett_imbalance = _build("imbalance")
esett_imbalance_two_price = _build("imbalance_two_price")
esett_consumption = _build("consumption")
esett_production = _build("production")

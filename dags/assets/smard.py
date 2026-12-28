"""Dagster assets for SMARD (Bundesnetzagentur) market data, CC BY 4.0.

One asset per region, each writing one group of ``bkr/obs/grid/smard.icechunk``. Monthly
partitions, written three days after the month ends; each run also rechecks the last
``revision_months`` months and applies upstream revisions (the old values stay in history). See
:mod:`planetary_datasets.providers.smard`.
"""

import dagster as dg
import pandas as pd

from planetary_datasets.providers.smard import REGIONS, SmardProvider


def _build(region: str) -> dg.AssetsDefinition:
    @dg.asset(
        name=f"smard_{region.lower().replace('-', '_')}",
        description=f"SMARD {region} load, generation, prices, forecasts (CC BY 4.0), monthly.",
        group_name="grid",
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=REGIONS[region] + "-01"),
        compute_kind="python",
        metadata={"source": dg.MetadataValue.url("https://www.smard.de/")},
    )
    # `context` is unannotated on purpose: see dags/assets/hurdat2.py.
    def _asset(context) -> dg.MaterializeResult:
        start = (
            pd.Timestamp(context.partition_time_window.start).tz_convert("UTC").tz_localize(None)
        )
        provider = SmardProvider(region)
        written = provider.run_partition(start)
        # SMARD revises recent months: recheck the last ``revision_months`` on every run.
        revised_months = provider.refresh_recent()
        return dg.MaterializeResult(
            metadata={
                "revised_months": dg.MetadataValue.int(revised_months),
                "window_start": dg.MetadataValue.text(str(start)),
                "written": dg.MetadataValue.bool(written),
                "store": dg.MetadataValue.text(provider.store_path),
            }
        )

    return _asset


smard_de = _build("DE")
smard_de_lu = _build("DE-LU")

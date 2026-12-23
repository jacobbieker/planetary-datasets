"""Dagster assets for RTE eCO2mix (French demand, generation by fuel, exchanges).

Three assets write one group each of ``bkr/obs/grid/rte_eco2mix.icechunk``. The consolidated
datasets lag by one to two months, so partitions are monthly and only written once the
upstream month is complete. See :mod:`planetary_datasets.providers.rte_eco2mix`.
"""

import dagster as dg
import pandas as pd

from planetary_datasets.providers.rte_eco2mix import DATASETS, RTEEco2mixProvider


def _build(dataset: str) -> dg.AssetsDefinition:
    spec = DATASETS[dataset]
    monthly = spec["part"] == "MS"
    partitions_def = (
        dg.MonthlyPartitionsDefinition(start_date=spec["first"])
        if monthly
        else dg.DailyPartitionsDefinition(start_date=spec["first"])
    )

    @dg.asset(
        name=f"rte_eco2mix_{dataset}",
        description=f"RTE eCO2mix {spec['id']} (Licence Ouverte v2.0), one window per partition.",
        group_name="grid",
        partitions_def=partitions_def,
        compute_kind="python",
        metadata={
            "source": dg.MetadataValue.url(
                f"https://odre.opendatasoft.com/explore/dataset/{spec['id']}/"
            )
        },
        tags={"dagster/concurrency_key": "rte_eco2mix"},
    )
    # `context` is unannotated on purpose: see dags/assets/hurdat2.py.
    def _asset(context) -> dg.MaterializeResult:
        start = (
            pd.Timestamp(context.partition_time_window.start).tz_convert("UTC").tz_localize(None)
        )
        provider = RTEEco2mixProvider(dataset)
        written = provider.run_partition(start)
        if not written and provider.missing_timesteps(pd.DatetimeIndex([start])):
            # Not complete upstream yet: fail (so it is retried) rather than record a hole.
            raise dg.Failure(description=f"{provider.name}: {start} not complete upstream yet")
        return dg.MaterializeResult(
            metadata={
                "window_start": dg.MetadataValue.text(str(start)),
                "written": dg.MetadataValue.bool(written),
                "store": dg.MetadataValue.text(provider.store_path),
            }
        )

    return _asset


rte_eco2mix_national = _build("national")
rte_eco2mix_national_tr = _build("national_tr")
rte_eco2mix_regional = _build("regional")

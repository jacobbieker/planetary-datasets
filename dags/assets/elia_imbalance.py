"""Dagster assets for Elia Open Data imbalance prices, price components and the SI forecast.

One asset per dataset, each writing one group of ``bkr/obs/grid/elia_imbalance.icechunk``.
Monthly partitions, written once the upstream month is final. See
:mod:`planetary_datasets.providers.elia_imbalance`.
"""

import dagster as dg
import pandas as pd

from planetary_datasets.providers.elia_imbalance import DATASETS, EliaImbalanceProvider


def _build(dataset: str) -> dg.AssetsDefinition:
    spec = DATASETS[dataset]

    @dg.asset(
        name=f"elia_imbalance_{dataset}",
        description=f"Elia Open Data {spec['id']} (CC BY 4.0), one month per partition.",
        group_name="grid",
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=spec["first"]),
        compute_kind="python",
        metadata={
            "source": dg.MetadataValue.url(
                f"https://opendata.elia.be/explore/dataset/{spec['id']}/"
            )
        },
        tags={"dagster/concurrency_key": "elia_open_data"},
    )
    # `context` is unannotated on purpose: see dags/assets/hurdat2.py.
    def _asset(context) -> dg.MaterializeResult:
        start = (
            pd.Timestamp(context.partition_time_window.start).tz_convert("UTC").tz_localize(None)
        )
        provider = EliaImbalanceProvider(dataset)
        written = provider.run_partition(start)
        if not written and provider.missing_timesteps(pd.DatetimeIndex([start])):
            # Not final upstream yet: fail (so it is retried) rather than record a hole.
            raise dg.Failure(description=f"{provider.name}: {start} not final upstream yet")
        return dg.MaterializeResult(
            metadata={
                "window_start": dg.MetadataValue.text(str(start)),
                "written": dg.MetadataValue.bool(written),
                "store": dg.MetadataValue.text(provider.store_path),
            }
        )

    return _asset


elia_imbalance_price_pre2024 = _build("price_pre2024")
elia_imbalance_price = _build("price")
elia_imbalance_components = _build("components")
elia_imbalance_si_forecast = _build("si_forecast")

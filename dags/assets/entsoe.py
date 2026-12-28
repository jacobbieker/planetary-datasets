"""Dagster assets for the ENTSO-E Transparency Platform (load, generation, prices, flows).

One asset per dataset, each writing one group of ``bkr/obs/grid/entsoe.icechunk``. Daily
partitions, yearly for installed capacity; a window is written once it is complete upstream.
Datasets that are not on ENTSO-E's free re-use list are only defined, and only run, with
``ENTSOE_ALLOW_RESEARCH=1`` in the code location's environment. The token is read from ``~/.config/pd-ingest/entsoe_api_key`` or
``ENTSOE_API_KEY``. See :mod:`planetary_datasets.providers.entsoe`.
"""

import os

import dagster as dg
import pandas as pd

from planetary_datasets.providers.entsoe import DATASETS, EntsoeProvider


def _build(dataset: str) -> dg.AssetsDefinition:
    spec = DATASETS[dataset]
    partitions = (
        dg.TimeWindowPartitionsDefinition(
            cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d", start=spec.first
        )
        if spec.yearly
        else dg.DailyPartitionsDefinition(start_date=spec.first)
    )

    @dg.asset(
        name=f"entsoe_{dataset}",
        description=(
            f"ENTSO-E Transparency Platform {spec.article} ({spec.title}), "
            f"{'CC-BY 4.0' if spec.open_reuse else 'research opt-in'}."
        ),
        group_name="grid",
        partitions_def=partitions,
        compute_kind="python",
        metadata={"source": dg.MetadataValue.url("https://transparency.entsoe.eu")},
        tags={"dagster/concurrency_key": "entsoe"},
    )
    # `context` is unannotated on purpose: see dags/assets/hurdat2.py.
    def _asset(context) -> dg.MaterializeResult:
        start = (
            pd.Timestamp(context.partition_time_window.start).tz_convert("UTC").tz_localize(None)
        )
        provider = EntsoeProvider(dataset)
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


entsoe_load_forecast_da = _build("load_forecast_da")
entsoe_flows = _build("flows")

# Research opt-in datasets are only defined when the code location opts in.
if os.environ.get("ENTSOE_ALLOW_RESEARCH", "").strip().lower() in {"1", "true", "yes"}:
    entsoe_load_actual = _build("load_actual")
    entsoe_generation_actual = _build("generation_actual")
    entsoe_generation_forecast_da = _build("generation_forecast_da")
    entsoe_installed_capacity = _build("installed_capacity")
    entsoe_prices_da = _build("prices_da")

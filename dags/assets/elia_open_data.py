"""Dagster assets for Elia Open Data (Belgian load, wind and solar, measured vs forecast).

One asset per dataset, each writing one group of ``bkr/obs/grid/elia.icechunk``. Monthly
partitions, written once the upstream month is complete. See
:mod:`planetary_datasets.providers.elia_open_data`.
"""

import dagster as dg
import pandas as pd

from planetary_datasets.providers.elia_open_data import DATASETS, EliaOpenDataProvider


def _build(dataset: str) -> dg.AssetsDefinition:
    spec = DATASETS[dataset]

    @dg.asset(
        name=f"elia_{dataset}",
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
        provider = EliaOpenDataProvider(dataset)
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


elia_load = _build("load")
elia_wind = _build("wind")
elia_solar_hist = _build("solar_hist")
elia_solar = _build("solar")

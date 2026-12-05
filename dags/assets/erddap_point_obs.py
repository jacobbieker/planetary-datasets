"""Dagster assets for the ERDDAP point-layout networks.

IOOS sensor catalogue, EMODnet Physics, OOI and Saildrone (PMEL), one calendar month per
partition, each written by its provider in
:mod:`planetary_datasets.providers.observations` to ``bkr/obs/<network>.icechunk``. A
month is requested seven days after it ends, so the schedule ticks on the 8th. Each
network has its own concurrency key: one writer per store, and the providers keep to two
requests at a time per server within a process.
"""

# NOTE: no ``from __future__ import annotations``: Dagster compares the string of the
# ``context`` annotation against the class and rejects it once annotations are lazy.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations import emodnet_physics, ioos_sensors, ooi, saildrone

SCHEDULE = "0 6 8 * *"


def run_month(provider, context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Run one month of an ERDDAP provider and report what happened.

    Raises:
        RuntimeError: The month has not settled yet, so it would be skipped silently.
    """
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    if not provider.settled(it):
        raise RuntimeError(f"{provider.name}: {it:%Y-%m} has not settled; try again later")
    started = dt.datetime.now(tz=dt.timezone.utc)
    written = provider.run_partition(it)
    elapsed = dt.datetime.now(tz=dt.timezone.utc) - started
    return dg.Output(
        value=written,
        metadata={
            "month": dg.MetadataValue.text(f"{it:%Y-%m}"),
            "written": dg.MetadataValue.bool(written),
            "store": dg.MetadataValue.text(provider.store_path),
            "elapsed_minutes": dg.MetadataValue.float(elapsed / dt.timedelta(minutes=1)),
        },
    )


def _asset(module, provider_cls, description: str) -> dg.AssetsDefinition:
    partitions = dg.MonthlyPartitionsDefinition(start_date=module.FIRST_MONTH)

    @dg.asset(
        name=provider_cls.name,
        description=description,
        key_prefix=["observation"],
        compute_kind="python",
        partitions_def=partitions,
        op_tags={"dagster/concurrency_key": f"erddap-{provider_cls.name}"},
        metadata={
            "source": dg.MetadataValue.text(provider_cls.server),
            "store": dg.MetadataValue.text(provider_cls.store_prefix),
            "format": dg.MetadataValue.text("icechunk"),
        },
        automation_condition=dg.AutomationCondition.on_cron(SCHEDULE),
    )
    def _ingest(context: dg.AssetExecutionContext) -> dg.Output[bool]:
        return run_month(provider_cls(), context)

    return _ingest


ioos_sensors_asset = _asset(
    ioos_sensors,
    ioos_sensors.IOOSSensorsProvider,
    "IOOS sensor catalogue stations (erddap.sensors.ioos.us), one month per partition.",
)
emodnet_physics_asset = _asset(
    emodnet_physics,
    emodnet_physics.EMODnetPhysicsProvider,
    "EMODnet Physics ERDDAP collections, one month per partition. CC BY-SA mostly.",
)
ooi_asset = _asset(
    ooi, ooi.OOIProvider, "Ocean Observatories Initiative streams, one month per partition."
)
saildrone_asset = _asset(
    saildrone,
    saildrone.SaildroneProvider,
    "Saildrone mission tracks on NOAA PMEL ERDDAP, one month per partition.",
)

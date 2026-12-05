"""Dagster asset for NOAA CO-OPS water levels and meteorology.

One asset writes the ``water_level``, ``hourly_height`` and ``met`` groups of
``bkr/obs/coops.icechunk``, a calendar month per partition, once the month has settled;
see :mod:`planetary_datasets.providers.observations.coops`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations import coops

# A month is taken SETTLE_MONTHS whole months after it ends, when verified data is out.
MONTHLY_COOPS = dg.MonthlyPartitionsDefinition(
    start_date=coops.FIRST_MONTH, end_offset=-coops.SETTLE_MONTHS
)


@dg.asset(
    name="coops_water_level_met",
    description=(
        "NOAA CO-OPS 6-minute water level (verified where available, flagged), verified "
        "hourly heights back to the 1850s, and 6-minute air/water temperature, pressure, "
        "humidity and wind for ~300 current stations, a calendar month per partition "
        "from the Tides and Currents data API, into bkr/obs/coops.icechunk. Load with "
        "planetary_datasets.providers.observations.coops.open_coops."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_COOPS,
    op_tags={"dagster/concurrency_key": "coops"},
    metadata={
        "source": dg.MetadataValue.text(coops.API_URL),
        "network": dg.MetadataValue.text("coops"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(MONTHLY_COOPS.get_cron_schedule()),
)
def coops_water_level_met(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one settled month of every CO-OPS station."""
    provider = coops.COOPSProvider()
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    started = dt.datetime.now(tz=dt.timezone.utc)
    written = provider.run_partition(it)
    elapsed = dt.datetime.now(tz=dt.timezone.utc) - started
    return dg.Output(
        value=written,
        metadata={
            "timestamp": dg.MetadataValue.text(str(it)),
            "written": dg.MetadataValue.bool(written),
            "store": dg.MetadataValue.text(provider.store_path),
            "elapsed_minutes": dg.MetadataValue.float(elapsed / dt.timedelta(minutes=1)),
        },
    )

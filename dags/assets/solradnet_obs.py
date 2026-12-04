"""Dagster asset for AERONET SolRad-Net surface solar flux.

One calendar month per partition; the work lives in
:mod:`planetary_datasets.providers.observations.solradnet`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.solradnet import FIRST_MONTH, SolRadNetProvider

# The newest partition is last month. Level 1.5 is published within about a week, so the
# provider waits SETTLE_DAYS (10) after the month ends; the 12th is past that.
MONTHLY_SOLRADNET = dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH, end_offset=0)
CHECK_CRON = "0 8 12 * *"
HTTP_TAGS = {"dagster/concurrency_key": "observation-http"}


def _run(provider, context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Run one partition of an observation provider and report what happened."""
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


@dg.asset(
    name="solradnet",
    description=(
        "AERONET SolRad-Net Level 1.5 surface solar flux (pyranometer, PAR, UV-A/B, "
        "filtered and diffuse sensors) at every point (~2 min) for ~50 sites, 1999 onwards, "
        "pulled site by site one month per partition into one ragged store with observation, "
        "series and day dimensions. Public domain, but each site's PI has priority use and "
        "should be offered co-authorship. Load with "
        "planetary_datasets.providers.observations.solradnet.open_solradnet."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_SOLRADNET,
    op_tags=HTTP_TAGS,
    metadata={
        "source": dg.MetadataValue.text("aeronet.gsfc.nasa.gov (SolRad-Net)"),
        "network": dg.MetadataValue.text("solradnet"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(CHECK_CRON),
)
def solradnet(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One month of SolRad-Net flux from every site and sensor."""
    return _run(SolRadNetProvider(), context)

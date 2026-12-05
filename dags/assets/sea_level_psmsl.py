"""Dagster asset for PSMSL monthly and annual mean sea level.

The PSMSL holding is a few tens of MB, published whole every few weeks, and written whole
into ``bkr/obs/psmsl.icechunk`` once; see
:mod:`planetary_datasets.providers.observations.psmsl`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations.psmsl import PSMSLProvider


@dg.asset(
    name="psmsl_mean_sea_level",
    description=(
        "PSMSL tide-gauge mean sea level: RLR monthly, RLR annual and metric monthly "
        "means of every station, one group each, written whole from the current release. "
        "A group holding an older release is left alone; delete it to take a new one. "
        "Load with planetary_datasets.providers.observations.psmsl.open_psmsl."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    op_tags={"dagster/concurrency_key": "psmsl"},
    metadata={
        "source": dg.MetadataValue.text("psmsl.org"),
        "network": dg.MetadataValue.text("psmsl"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    # A one-shot copy of a static release: run by hand, never on a timer.
    tags={SCHEDULE_TAG: "manual"},
)
def psmsl_mean_sea_level(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write every PSMSL group not yet in the store from the current release."""
    provider = PSMSLProvider()
    started = dt.datetime.now(tz=dt.timezone.utc)
    written = provider.run_partition(pd.Timestamp(started).tz_localize(None))
    elapsed = dt.datetime.now(tz=dt.timezone.utc) - started
    return dg.Output(
        value=written,
        metadata={
            "written": dg.MetadataValue.bool(written),
            "store": dg.MetadataValue.text(provider.store_path),
            "elapsed_minutes": dg.MetadataValue.float(elapsed / dt.timedelta(minutes=1)),
        },
    )

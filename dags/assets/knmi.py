"""Dagster asset for KNMI's 10-minute in-situ meteorological observations.

One UTC day per partition; the work lives in
:mod:`planetary_datasets.providers.observations.knmi`. Needs ``KNMI_API_KEY``.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import dagster as dg

from dags.assets.surface_obs import _metadata, _run
from planetary_datasets.providers.observations.knmi import FIRST_DAY, KNMI10MinProvider

# A day's last file is final about ten minutes after midnight; the provider waits two
# hours (SETTLE) and the check runs at 03:00 UTC.
DAILY_KNMI = dg.DailyPartitionsDefinition(start_date=FIRST_DAY)
CHECK_CRON = "0 3 * * *"
#: One run at a time: they share the key's 1000 requests an hour.
KNMI_TAGS = {"dagster/concurrency_key": "knmi-api"}


@dg.asset(
    name="knmi_10min",
    description=(
        "KNMI 10-minute in-situ observations from ~60-70 Dutch (and BES) automatic weather "
        "stations, 2012 onwards: temperature, humidity, pressure, wind, global radiation, "
        "sunshine, precipitation, visibility, cloud and weather codes, as published "
        "(float64), one UTC day per partition, in one ragged store with observation, "
        "station and day dimensions. CC BY 4.0. Needs KNMI_API_KEY. Load with "
        "planetary_datasets.providers.observations.knmi.open_knmi_10min."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_KNMI,
    op_tags=KNMI_TAGS,
    metadata=_metadata("api.dataplatform.knmi.nl", "knmi"),
    automation_condition=dg.AutomationCondition.on_cron(CHECK_CRON),
)
def knmi_10min(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One UTC day of KNMI's 10-minute observations."""
    return _run(KNMI10MinProvider(), context)

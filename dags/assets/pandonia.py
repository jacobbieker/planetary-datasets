"""Dagster asset for the Pandonia Global Network (PGN) Pandora L2 trace-gas columns.

One file day (the sites' local day) of every deployment's official L2 files per partition; see
:mod:`planetary_datasets.providers.observations.pandonia` for the store layout.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.pandonia import (
    FIRST_DAY,
    SETTLE_DAYS,
    PandoniaProvider,
)

# A day's files are generated early the next day; the partition waits SETTLE_DAYS.
DAILY_PANDONIA = dg.DailyPartitionsDefinition(start_date=FIRST_DAY, end_offset=-SETTLE_DAYS)
# The API is one host that asks for at most a few parallel requests; the provider makes
# four, so partitions run one at a time.
PGN_TAGS = {"dagster/concurrency_key": "pandonia-api"}


@dg.asset(
    name="pandonia",
    description=(
        "Pandonia Global Network Pandora L2 columns (NO2, O3, HCHO, SO2, H2O; direct sun "
        "and sky) from api.pandonia-global-network.org, one file day per partition, one "
        "group per retrieval version (rnvs3p1-8, rout2p1-8, ...) with observation, "
        "instrument, file and day dimensions. Quality flags and published fill codes are "
        "kept. Load with planetary_datasets.providers.observations.pandonia.open_pandonia. "
        "Data use: inform site PIs, acknowledge PGN (see the store's license attribute)."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_PANDONIA,
    op_tags=PGN_TAGS,
    metadata={
        "source": dg.MetadataValue.url("https://api.pandonia-global-network.org/"),
        "network": dg.MetadataValue.text("pgn"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(DAILY_PANDONIA.get_cron_schedule()),
)
def pandonia(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one day of every PGN deployment into the Pandonia store."""
    provider = PandoniaProvider()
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

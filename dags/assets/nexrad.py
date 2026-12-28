"""Dagster asset for the NEXRAD Level II listing ledger.

Each run lists the settled days after the ledger's last day and appends them in order; see
:mod:`planetary_datasets.providers.nexrad.ledger`. Tagged manual, so it runs only when
launched until a schedule is turned on.
"""

import datetime as dt

import dagster as dg

from dags.factory import SCHEDULE_TAG
from dags.staged import memory_tags
from planetary_datasets.providers.nexrad import ledger


@dg.asset(
    name="nexrad_level2_ledger",
    description=(
        "Listing-only ledger of every NEXRAD Level II volume in s3://unidata-nexrad-level2 "
        "(site, volume time, suffix, size, modification time; 1991-06 on) in "
        f"{ledger.PREFIX}. No volume is read or copied. Each run appends the settled days "
        "after the last one listed."
    ),
    key_prefix=["precipradar"],
    compute_kind="python",
    tags={SCHEDULE_TAG: "manual"},
    op_tags=memory_tags(2),
    metadata={"store": dg.MetadataValue.text(ledger.PREFIX)},
)
def nexrad_level2_ledger(context: dg.AssetExecutionContext) -> dg.Output[int]:
    """Append the settled days after the ledger's last day."""
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(ledger.PREFIX)
    previous = ledger.last_day(repo)
    start = previous + dt.timedelta(days=1) if previous else ledger.FIRST_DAY
    end = dt.datetime.now(dt.timezone.utc).date()
    rows = ledger.run(repo, start, end)
    context.log.info(f"appended {rows} volumes after {previous}")
    return dg.Output(rows, metadata={"rows": rows, "last_day": str(ledger.last_day(repo))})

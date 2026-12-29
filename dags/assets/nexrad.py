"""Dagster asset for the NEXRAD Level II listing ledger.

Each run writes the settled calendar months after the ledger's last one, a month per commit,
then reconciles the two newest months into the late store; see
:mod:`planetary_datasets.providers.nexrad.ledger`. Tagged manual, so it runs only when
launched until a schedule is turned on.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG
from dags.staged import memory_tags
from planetary_datasets.providers.nexrad import ledger


@dg.asset(
    name="nexrad_level2_ledger",
    description=(
        "Listing-only ledger of every NEXRAD Level II volume in s3://unidata-nexrad-level2 "
        "(site, volume time, suffix, size, modification time; 1991-06 on) in "
        f"{ledger.PREFIX}. No volume is read or copied. Each run appends the settled months "
        "after the last one and reconciles the two newest into the late store."
    ),
    key_prefix=["precipradar"],
    compute_kind="python",
    tags={SCHEDULE_TAG: "manual"},
    op_tags=memory_tags(2),
    metadata={"store": dg.MetadataValue.text(ledger.PREFIX)},
)
def nexrad_level2_ledger(context: dg.AssetExecutionContext) -> dg.Output[int]:
    """Write the settled months after the last one and reconcile the two newest."""
    from planetary_datasets.config import get_config

    cfg = get_config()
    repo, late_repo = cfg.icechunk_repo(ledger.PREFIX), cfg.icechunk_repo(ledger.LATE_PREFIX)
    out = ledger.catch_up(repo, late_repo, reconcile_months=2)
    months = ledger.written_months(repo)
    context.log.info(f"appended {out['rows']} volumes; late objects {out['late']}")
    return dg.Output(
        out["rows"],
        metadata={
            "rows": out["rows"],
            "late": str(out["late"]),
            "last_month": str(months[-1]) if months else "",
        },
    )

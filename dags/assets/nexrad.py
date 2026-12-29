"""Dagster assets for NEXRAD Level II: the listing ledger and the per-radar sweep stores.

``nexrad_level2_ledger`` writes the settled calendar months after the ledger's last one, a
month per commit, then reconciles the two newest months into the late store; see
:mod:`planetary_datasets.providers.nexrad.ledger`. ``nexrad_level2_sweeps`` references the new
volumes of every radar listed today or yesterday in its own store; see
:mod:`planetary_datasets.providers.nexrad.sweeps`. Both are tagged manual, so they run only
when launched until a schedule is turned on.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG
from dags.staged import memory_tags
from planetary_datasets.providers.nexrad import ledger, sweeps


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
    out = ledger.catch_up(
        repo, late_repo, reconcile_months=2, first_month=ledger.FORWARD_FIRST_MONTH
    )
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


@dg.asset(
    name="nexrad_level2_sweeps",
    description=(
        "NEXRAD Level II sweeps referenced in place, one Icechunk store per radar under "
        "bkr/precipradar/nexrad_level2/ (virtual chunks into s3://unidata-nexrad-level2, "
        "codec nexrad-msg31-sweep). Each run lists every radar's prefixes from its store's "
        "newest volume to today and references the volumes at least two hours old."
    ),
    key_prefix=["precipradar"],
    compute_kind="python",
    tags={SCHEDULE_TAG: "manual"},
    op_tags=memory_tags(4),
    metadata={"store": dg.MetadataValue.text(sweeps.STORE)},
)
def nexrad_level2_sweeps(context: dg.AssetExecutionContext) -> dg.Output[int]:
    """Reference the new volumes of every radar listed today or yesterday."""
    import datetime as dt

    today = dt.datetime.now(dt.timezone.utc).date()
    store = ledger.source_store()
    sites = sorted(
        set(sweeps.listed_sites(today, store))
        | set(sweeps.listed_sites(today - dt.timedelta(1), store))
    )
    totals = {"volumes": 0, "referenced": 0, "sweeps": 0, "bytes": 0, "late": 0, "before_start": 0}
    failed = {}
    for site in sites:
        try:
            out = sweeps.forward(site, store=store)
        except Exception as exc:  # noqa: BLE001 - one radar must not stop the others
            failed[site] = f"{type(exc).__name__}: {exc}"[:300]
            context.log.error(f"{site}: {failed[site]}")
            continue
        for key in totals:
            totals[key] += out[key]
    context.log.info(f"{len(sites)} radars: {totals}; failed {sorted(failed)}")
    if failed:
        raise dg.Failure(f"{len(failed)} of {len(sites)} radars failed: {failed}")
    return dg.Output(
        totals["volumes"],
        metadata={"radars": len(sites), **{k: v for k, v in totals.items()}},
    )

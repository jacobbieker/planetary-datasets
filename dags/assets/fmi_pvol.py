"""Dagster asset for the FMI radar polar volumes, referenced in place.

Each run references the settled volumes of every radar listed today or yesterday after its
store's newest, from 2027-01-01 on; see :mod:`planetary_datasets.providers.odim.fmi`.
Tagged manual, so it runs only when launched until a schedule is turned on.
"""

import datetime as dt

import dagster as dg

from dags.factory import SCHEDULE_TAG
from dags.staged import memory_tags
from planetary_datasets.providers.odim import fmi


@dg.asset(
    name="fmi_pvol",
    description=(
        "FMI radar polar volumes (ODIM_H5 PVOL, every 5 minutes) in s3://"
        f"{fmi.BUCKET}, referenced chunk by chunk in place in {fmi.STORE}, one store per "
        f"radar, from {fmi.FORWARD_START:%Y-%m-%d} on. CC BY 4.0, FMI."
    ),
    key_prefix=["precipradar"],
    compute_kind="python",
    tags={SCHEDULE_TAG: "manual"},
    op_tags=memory_tags(4),
    metadata={"store": dg.MetadataValue.text(fmi.STORE)},
)
def fmi_pvol(context: dg.AssetExecutionContext) -> dg.Output[int]:
    """Reference the settled volumes of every listed radar after its store's newest."""
    today = dt.datetime.now(dt.timezone.utc).date()
    store = fmi.source_store()
    sites = sorted(
        set(fmi.listed_sites(today, store)) | set(fmi.listed_sites(today - dt.timedelta(1), store))
    )
    totals = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0, "before_start": 0}
    failed = {}
    for site in sites:
        try:
            out = fmi.forward(site, store=store)
        except Exception as exc:  # noqa: BLE001 - one radar must not stop the others
            failed[site] = f"{type(exc).__name__}: {exc}"[:300]
            context.log.error(f"{site}: {failed[site]}")
            continue
        for key in totals:
            totals[key] += out[key]
    context.log.info(f"{len(sites)} radars: {totals}; failed {sorted(failed)}")
    if failed:
        raise dg.Failure(f"{len(failed)} of {len(sites)} radars failed: {failed}")
    return dg.Output(totals["volumes"], metadata={"radars": len(sites), **totals})

"""Dagster asset for the EUMETNET OPERA composites of the ORD archive, referenced in place.

Each run references the settled UTC days after the store's newest composite, one commit per
day, from 2027-01-01 on; see :mod:`planetary_datasets.providers.odim.ord_comp`. Tagged
manual, so it runs only when launched until a schedule is turned on.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG
from dags.staged import memory_tags
from planetary_datasets.providers.odim import ord_comp


@dg.asset(
    name="ord_opera_comp",
    description=(
        "EUMETNET OPERA composites (DBZH, RATE, ACRR; ODIM_H5) of the ORD archive "
        f"({ord_comp.SOURCE}), referenced chunk by chunk in place in {ord_comp.STORE}, from "
        f"{ord_comp.FORWARD_START:%Y-%m-%d} on. CC BY 4.0. The materialised opera_* stores "
        "are kept."
    ),
    key_prefix=["precipradar"],
    compute_kind="python",
    tags={SCHEDULE_TAG: "manual"},
    op_tags=memory_tags(2),
    metadata={"store": dg.MetadataValue.text(ord_comp.STORE)},
)
def ord_opera_comp(context: dg.AssetExecutionContext) -> dg.Output[int]:
    """Reference the settled days after the store's newest composite."""
    out = ord_comp.forward()
    context.log.info(f"composites: {out}")
    return dg.Output(out["volumes"], metadata=out)

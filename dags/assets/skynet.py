"""Dagster asset for the SKYNET sky-radiometer store (ISDC ESR-sunrad and ESR-MRI).

The source is a set of bulk zips downloaded by hand from the ISDC after accepting its
notice, copied to ``<data_dir>/skynet/`` on the host that runs this. One partition is a
calendar year of every product the zips hold; files already stored are skipped, so a
newer download can be ingested by re-running years. See
:mod:`planetary_datasets.providers.observations.skynet`.
"""

# NOTE: no ``from __future__ import annotations`` here; see dags/assets/surface_obs.py.

import dagster as dg

from dags.assets.surface_obs import _metadata, _run
from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations.skynet import FIRST_YEAR, SkynetProvider

# Static archive: years from the first file to the current one (end_offset=1), run by hand.
YEARLY_SKYNET = dg.TimeWindowPartitionsDefinition(
    start=f"{FIRST_YEAR}-01-01",
    cron_schedule="0 0 1 1 *",
    fmt="%Y-%m-%d",
    end_offset=1,
)


@dg.asset(
    name="skynet",
    description=(
        "SKYNET Prede sky-radiometer aerosol retrievals from the ISDC bulk zips: ESR-sunrad "
        "(AOT, Angstrom exponent) and ESR-MRI (SSA, refractive index, size distribution, "
        "asymmetry factor, lidar and depolarisation ratios), every version and level in its "
        "own group of bkr/obs/skynet.icechunk. One calendar year per partition, read from "
        "the zips in <data_dir>/skynet. Terms: consult the site PIs, who are entitled to be "
        "told of any use; no redistribution licence. Load with "
        "planetary_datasets.providers.observations.skynet.open_skynet."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_SKYNET,
    op_tags={"dagster/concurrency_key": "skynet"},
    tags={SCHEDULE_TAG: "manual"},
    metadata=_metadata("skynet-isdc.org (bulk zips)", "skynet"),
)
def skynet(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    return _run(SkynetProvider(), context)

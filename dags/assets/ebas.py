"""Dagster asset for the EBAS in-situ aerosol archive (NILU THREDDS).

One calendar year per partition; the work lives in
:mod:`planetary_datasets.providers.observations.ebas`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import MEMORY_CLASS_TAG, MEMORY_GB_TAG, memory_class_for
from planetary_datasets.providers.observations.ebas import FIRST_YEAR, EBASProvider

#: A year's rows of the busiest family (hourly size distributions, a series per bin) are
#: held in memory before they are written.
EBAS_MEMORY_GB = 16

# A year settles on 1 October of the next (level-2 data are due by 31 July). Windows run
# from 1 October, so partition "Y" ([Y-10-01, Y+1-10-01)) completes the day year Y settles;
# the provider reads the calendar year of the key.
YEARLY_EBAS = dg.TimeWindowPartitionsDefinition(
    start=dt.datetime(FIRST_YEAR, 10, 1),
    cron_schedule="0 0 1 10 *",
    fmt="%Y",
    end_offset=0,
)

MEMORY_TAGS = {
    MEMORY_CLASS_TAG: memory_class_for(EBAS_MEMORY_GB),
    MEMORY_GB_TAG: str(EBAS_MEMORY_GB),
}


@dg.asset(
    name="ebas_aerosol",
    description=(
        "EBAS in-situ aerosol observations (GAW-WDCA, ACTRIS, EMEP and other frameworks; "
        "scattering, absorption, eBC, particle number and size distributions, PM mass and "
        "chemistry) from every aerosol file of NILU's THREDDS catalogue, one calendar year "
        "per partition, into one ragged store with a group per component family "
        "(optical, number, composition). Licences differ by series and are kept in the "
        "license variable. Load with "
        "planetary_datasets.providers.observations.ebas.open_ebas."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_EBAS,
    op_tags={"dagster/concurrency_key": "observation-http", **MEMORY_TAGS},
    tags=MEMORY_TAGS,
    metadata={
        "source": dg.MetadataValue.text("thredds.nilu.no/thredds/catalog/ebas"),
        "network": dg.MetadataValue.text("ebas"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(YEARLY_EBAS.get_cron_schedule()),
)
def ebas_aerosol(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    provider = EBASProvider()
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

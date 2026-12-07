"""Dagster assets for the open ground-based lightning networks.

DMI, SMHI and FMI strokes a UTC day per partition, NCEI's NLDN tiles a month, and the
ECCC flash-density grid an hour; the work lives in
:mod:`planetary_datasets.providers.observations.lightning`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations import lightning

# Same pool as the other HTTP observation networks.
HTTP_TAGS = {"dagster/concurrency_key": "observation-http"}
#: The ECCC server keeps about 30 days; hourly partitions from when the lane began.
ECCC_START = "2026-11-08-00:00"


def _asset(
    provider_cls: type,
    partitions: dg.PartitionsDefinition,
    cron: str,
    description: str,
    source: str,
) -> dg.AssetsDefinition:
    @dg.asset(
        name=provider_cls.name,
        description=description,
        key_prefix=["observation"],
        compute_kind="python",
        partitions_def=partitions,
        op_tags=HTTP_TAGS,
        metadata={
            "source": dg.MetadataValue.text(source),
            "network": dg.MetadataValue.text(provider_cls.name),
            "format": dg.MetadataValue.text("icechunk"),
            "store": dg.MetadataValue.text(provider_cls.store_prefix),
        },
        automation_condition=dg.AutomationCondition.on_cron(cron),
    )
    def _run(context: dg.AssetExecutionContext) -> dg.Output[bool]:
        provider = provider_cls()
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

    return _run


lightning_dmi = _asset(
    lightning.DmiLightningProvider,
    dg.DailyPartitionsDefinition(start_date=lightning.DmiLightningProvider.first),
    "0 7 * * *",
    "DMI located lightning strokes over Denmark and around, 2002 onwards (CC BY 4.0).",
    "opendataapi.dmi.dk/v2/lightningdata",
)
lightning_smhi = _asset(
    lightning.SmhiLightningProvider,
    dg.DailyPartitionsDefinition(start_date=lightning.SmhiLightningProvider.first),
    "10 7 * * *",
    "SMHI located lightning strokes over Sweden and around, 2012 onwards, with the full "
    "detection-network solution (CC BY 4.0).",
    "opendata-download-lightning.smhi.se",
)
lightning_fmi = _asset(
    lightning.FmiLightningProvider,
    dg.DailyPartitionsDefinition(start_date=lightning.FmiLightningProvider.first),
    "20 7 * * *",
    "FMI located lightning strokes over Finland and around, 1998 onwards (CC BY 4.0).",
    "opendata.fmi.fi/wfs",
)
lightning_nldn_tiles = _asset(
    lightning.NldnTilesProvider,
    dg.MonthlyPartitionsDefinition(start_date=lightning.NldnTilesProvider.first),
    "0 8 20 * *",
    "NOAA NCEI daily cloud-to-ground flash counts per 0.1 degree tile from the Vaisala "
    "NLDN, contiguous US and around, 1987 onwards.",
    "s3://noaa-swdi-pds/nldn-tiles-*.csv",
)
lightning_eccc = _asset(
    lightning.EcccLightningProvider,
    dg.HourlyPartitionsDefinition(start_date=ECCC_START),
    "30 * * * *",
    "ECCC total lightning flash density over Canada on a 2.5 km grid, every 10 minutes, "
    "from the Canadian Lightning Detection Network; kept from 2026-11 (the server holds "
    "about 30 days).",
    "dd.weather.gc.ca/YYYYMMDD/WXO-DD/lightning",
)

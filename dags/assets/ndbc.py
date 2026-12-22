"""Dagster assets for the NOAA NDBC buoy archive, one asset and store per data type.

Every asset is one calendar month of one data type for every station; the work lives in
:mod:`planetary_datasets.providers.observations.ndbc`. A month of a year NDBC has
published is read from the yearly files (cached under the data directory, so the first
month of a year is far more expensive than the other eleven); a later month from its
monthly files, which appear one to six weeks after the month ends. ``end_offset=-2``
keeps a month out until a full month after it ended; a month still unpublished then is
skipped and picked up by the next run over the range.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.ndbc import (
    FIRST_MONTH,
    KINDS,
    PROVIDERS,
    SPECTRAL_CONTINUATION_START,
    NDBCSpectral2021Provider,
)

#: Every NDBC asset shares www.ndbc.noaa.gov, so they take turns.
NDBC_TAGS = {"dagster/concurrency_key": "ndbc-http"}

DESCRIPTIONS = {
    "stdmet": "standard meteorological data: wind, gust, waves, pressure, air and sea "
    "temperature, dew point, visibility and tide",
    "cwind": "continuous ten-minute winds and hourly peak gusts",
    "ocean": "oceanographic sensors: temperature, conductivity, salinity, oxygen, "
    "chlorophyll, turbidity, pH and redox potential, with sensor depth",
    "adcp": "ADCP current profiles, one row per time and depth bin",
    "dart": "DART tsunameter water-column heights",
    "supl": "supplemental hourly extremes: lowest pressure and highest one-minute wind",
    "srad": "shortwave and long-wave radiation",
    "spectral": "wave spectra (energy density, mean and principal direction, r1 and r2), "
    "one row per time and frequency",
}


def _run(provider, context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Run one partition of an NDBC provider and report what happened."""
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


def _asset(kind: str, provider=None, suffix: str = "", start: str | None = None):
    """The asset of ``kind``; ``provider``, ``suffix`` and ``start`` name a continuation."""
    provider = provider or PROVIDERS[kind]
    partitions = dg.MonthlyPartitionsDefinition(
        start_date=start or FIRST_MONTH[kind], end_offset=-2
    )
    files = ", ".join(c.name for c in KINDS[kind])

    @dg.asset(
        name=f"ndbc_{kind}{suffix}",
        description=(
            f"NOAA NDBC {DESCRIPTIONS[kind]} for every station, one month per partition, "
            f"from the {files} archive, into one ragged store with observation, station "
            "and day dimensions. Load with "
            "planetary_datasets.providers.observations.ndbc.open_ndbc."
        ),
        key_prefix=["observation"],
        compute_kind="python",
        partitions_def=partitions,
        op_tags=NDBC_TAGS,
        metadata={
            "source": dg.MetadataValue.text("www.ndbc.noaa.gov"),
            "network": dg.MetadataValue.text("ndbc"),
            "format": dg.MetadataValue.text("icechunk"),
        },
        automation_condition=dg.AutomationCondition.on_cron(partitions.get_cron_schedule()),
    )
    def _ndbc(context: dg.AssetExecutionContext) -> dg.Output[bool]:
        return _run(provider(), context)

    return _ndbc


ndbc_stdmet = _asset("stdmet")
ndbc_cwind = _asset("cwind")
ndbc_ocean = _asset("ocean")
ndbc_adcp = _asset("adcp")
ndbc_dart = _asset("dart")
ndbc_supl = _asset("supl")
ndbc_srad = _asset("srad")
ndbc_spectral = _asset("spectral")
#: 2021-01 onward in a new store; ``ndbc_spectral`` stops at 2020-12.
ndbc_spectral_2021 = _asset(
    "spectral", NDBCSpectral2021Provider, "_2021", SPECTRAL_CONTINUATION_START
)

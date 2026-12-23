"""Dagster assets for OpenFEMA records: NFIP flood claims and disaster declarations.

Yearly partitions, run by hand (manual schedule tag) once a year has closed. NFIP claims
start with the year of loss 1978, declarations with 1953. No credential is needed. See
:mod:`planetary_datasets.providers.observations.openfema`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.openfema import (
    DECLARATIONS_START,
    NFIP_START,
    DisasterDeclarationsProvider,
    NfipClaimsProvider,
)

nfip_claims = make_provider_asset(
    NfipClaimsProvider,
    name="nfip_claims",
    freq="YS",
    memory_gb=4,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        start=f"{NFIP_START:%Y-%m-%d}", cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d"
    ),
    description="OpenFEMA NFIP redacted flood claims v3, one year of loss per partition",
    tags={"dagster/concurrency_key": "openfema", SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

openfema_disaster_declarations = make_provider_asset(
    DisasterDeclarationsProvider,
    name="openfema_disaster_declarations",
    freq="YS",
    memory_gb=2,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        start=f"{DECLARATIONS_START:%Y-%m-%d}", cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d"
    ),
    description="OpenFEMA disaster declarations summaries v2, one declaration year per partition",
    tags={"dagster/concurrency_key": "openfema", SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

__all__ = ["nfip_claims", "openfema_disaster_declarations"]

"""Dagster assets for the SatWeave virtual Icechunk store.

Google's SatWeave geostationary mosaic (17 bands, 0.1 degree) stays in ``gs://satweave_1``;
the store holds only virtual chunk references. Both assets write the same store, which
keeps one sorted time axis: frames are placed by their time, so order does not matter.

* ``satweave_nrt``: hourly, references the hourly NRT frames not yet in the store and
  completes partial ones. Cheap (one bucket listing and one commit).
* ``satweave_historical``: tagged manual, references the 2016-2025 half-hourly archive.
  A rerun resumes and skips steps already held.

Both share a concurrency key, because two writers on one store race.
"""

# No `from __future__ import annotations` here: Dagster validates the
# `context` parameter against the *unevaluated* annotation.

import dagster as dg
from dagster import AssetExecutionContext

from dags.factory import SCHEDULE_TAG
from planetary_datasets.config import get_config
from planetary_datasets.providers.virtualized import satweave

CONCURRENCY = {"dagster/concurrency_key": "satweave-virtual"}
#: Bands land a few minutes apart and frames about an hour late; run at :40.
NRT_CRON = "40 * * * *"


def _result(report: satweave.Report) -> dg.MaterializeResult:
    return dg.MaterializeResult(
        metadata={
            "store": dg.MetadataValue.path(get_config().store_path(satweave.DEFAULT_PREFIX)),
            "steps_written": len(report.written),
            "steps_already_present": report.already_present,
            "commits": report.commits,
            "gaps": dg.MetadataValue.json(report.gap_times()[:200]),
            "n_gaps": len(report.gaps),
            "partial_frames": dg.MetadataValue.json({str(k): v for k, v in report.partial.items()}),
        }
    )


@dg.asset(
    name="satweave_nrt",
    description=(
        "Hourly SatWeave NRT frames (gs://satweave_1/zarr/2026_to_present) referenced in place "
        "in bkr/geo/satweave.icechunk. CC BY 4.0, Google DeepMind / Google Research."
    ),
    compute_kind="virtualizarr",
    op_tags=CONCURRENCY,
    automation_condition=dg.AutomationCondition.on_cron(NRT_CRON),
)
def satweave_nrt(context: AssetExecutionContext) -> dg.MaterializeResult:
    repo = satweave.open_repo()
    report = satweave.ingest_nrt(repo, satweave.GcsSource())
    context.log.info(f"SatWeave NRT: +{len(report.written)} frames, {len(report.gaps)} gaps")
    return _result(report)


@dg.asset(
    name="satweave_historical",
    description=(
        "SatWeave 2016-2025 half-hourly archive (gs://satweave_1/zarr/2016_to_2025) referenced "
        "in place in bkr/geo/satweave.icechunk; run once, resumable."
    ),
    compute_kind="virtualizarr",
    tags={SCHEDULE_TAG: "manual"},
    op_tags=CONCURRENCY,
)
def satweave_historical(context: AssetExecutionContext) -> dg.MaterializeResult:
    repo = satweave.open_repo()
    report = satweave.ingest_historical(repo, satweave.GcsSource())
    context.log.info(f"SatWeave historical: +{len(report.written)} steps, {len(report.gaps)} gaps")
    return _result(report)


all_assets = [satweave_nrt, satweave_historical]

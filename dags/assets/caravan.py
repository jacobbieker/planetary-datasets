"""Dagster asset for the Caravan large-sample hydrology dataset.

A closed archive, so the asset is kept off the schedules: materialise it by hand. It
downloads the 25 GB Zenodo netCDF release into the data directory (resuming a partial
file) and writes ``bkr/obs/caravan.icechunk``; see
:mod:`planetary_datasets.providers.observations.caravan`.
"""

# No `from __future__ import annotations`: Dagster inspects the ``context`` annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG
from planetary_datasets.config import get_config
from planetary_datasets.providers.observations import caravan


@dg.asset(
    name="caravan",
    description=(
        "Caravan v1.6 (CC BY 4.0; the LamaH-CE group is CC BY-SA 4.0, share-alike): daily "
        "ERA5-Land forcing, observed streamflow and attributes of ~16,000 catchments from "
        "seven CAMELS-type datasets, a group per dataset in bkr/obs/caravan.icechunk."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    tags={SCHEDULE_TAG: "manual", "dagster/max_runtime": str(60 * 60 * 24)},
    metadata={"source": dg.MetadataValue.text(caravan.ARCHIVE_URL)},
)
def caravan_asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Download the release and write every subset's gauges, resuming where it left off."""
    config = get_config()
    archive = caravan.download_archive(config.data_dir / "caravan" / caravan.ARCHIVE_NAME)
    repo = config.icechunk_repo(caravan.STORE_PREFIX)
    written = caravan.ingest_caravan(archive, repo)
    return dg.MaterializeResult(metadata={"batches_written": dg.MetadataValue.int(written)})

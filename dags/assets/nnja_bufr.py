"""Dagster asset for the NNJA BUFR dump index store (``bkr/obs/nnja_bufr_index.icechunk``).

One unpartitioned asset. A materialisation lists every feed of the NNJA tree, scans the dumps
the store does not hold (and those whose etag changed) with one streamed GET each, and appends
their file, run and DX-table rows, one commit per few hundred dumps. An interrupted run
resumes; a rerun with nothing new only lists. The dumps stay in NOAA's bucket; the store is an
index that :func:`planetary_datasets.providers.observations.nnja_bufr.read` uses to fetch
byte ranges.

Tagged manual (opt-in): a full first build streams the whole tree (about 100 TB) and is meant
for a machine in us-east-1 next to the bucket. Config ``feeds`` limits a run to some feeds.
"""

# No `from __future__ import annotations` here: Dagster validates the
# `context` parameter against the *unevaluated` annotation.

import dagster as dg
from dagster import AssetExecutionContext

from dags.factory import SCHEDULE_TAG
from planetary_datasets.config import get_config
from planetary_datasets.providers.observations import nnja_bufr


class NnjaBufrConfig(dg.Config):
    """Run configuration.

    Attributes:
        feeds: Feeds to index (default: all of :data:`nnja_bufr.FEEDS`).
        start: First cycle to index, e.g. ``2024-01-01`` (default: no limit).
        end: Last cycle to index (default: no limit).
        workers: Dumps scanned at once.
    """

    feeds: list[str] = []
    start: str | None = None
    end: str | None = None
    workers: int = nnja_bufr.WORKERS


@dg.asset(
    name="nnja_bufr_index",
    key_prefix=["obs"],
    description="Index of the NOAA-NASA Joint Archive BUFR dumps on AWS (file, run and DX-table "
    "rows), for ranged reads. CC BY 4.0.",
    compute_kind="icechunk",
    tags={SCHEDULE_TAG: "manual"},
    op_tags={"dagster/concurrency_key": "nnja-bufr-index"},
)
def nnja_bufr_index(context: AssetExecutionContext, config: NnjaBufrConfig) -> dg.MaterializeResult:
    """Append the dumps not yet indexed to the store."""
    store_path = get_config().store_path(nnja_bufr.STORE_PREFIX)
    repo = nnja_bufr.open_repo()
    totals = {}
    for feed in config.feeds or nnja_bufr.FEEDS:
        context.log.info(f"{feed}: indexing into {store_path}")
        totals[feed] = nnja_bufr.index_feed(
            repo, None, feed, config.start, config.end, config.workers
        )
    return dg.MaterializeResult(
        metadata={
            "store": dg.MetadataValue.path(store_path),
            "feeds": dg.MetadataValue.json(totals),
        }
    )


__all__ = ["nnja_bufr_index"]

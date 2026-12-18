#!/bin/bash
# ICON v1 global, walked every 12 hours; see _backfill_icon_v1_loop.sh. A run is ~151,000
# fields, so it gets more blocks in flight and archive reads (in-region S3) than the ART
# models, and a larger memory ceiling; reads from DWD's live server rise only to 32.
#
# Since 2026-12-18 it reads only the archive (--archive-only): pb copies each run there as
# DWD publishes it (the icon_v1_mirror_global lane), and the writer's own link to DWD was
# too slow to read a run in time. A run is written once the archive has every file DWD
# lists for it; until then the pass retries it every RETRY_SLEEP seconds, and a pass with
# nothing to do waits PAUSE, half an hour rather than the ART lanes' twelve.
export EXTRA_ARGS="--max-workers 8 --fetch-workers 16 --live-fetch-workers 4 --ceiling-gb 24 --archive-only"
export PAUSE=${PAUSE:-1800} RETRY_SLEEP=${RETRY_SLEEP:-600}
exec "$(dirname "$0")/_backfill_icon_v1_loop.sh" global

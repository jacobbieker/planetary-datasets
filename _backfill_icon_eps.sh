#!/bin/bash
# ICON-EPS (40 members) from the archive only; see _backfill_icon_v1_loop.sh and
# _backfill_icon_global.sh, whose pattern this follows. The icon_v1_mirror_eps lane copies
# each run into the archive (~66,500 files a run); a run is written once the archive has
# every file DWD lists for it, one member at a time into one commit. Blocks are one member
# each, so memory is that of a deterministic run on the same grid (~5.5 GB estimated at 8
# blocks in flight), whatever the member count.
export EXTRA_ARGS="--max-workers 8 --fetch-workers 16 --live-fetch-workers 4 --ceiling-gb 12 --archive-only"
export PAUSE=${PAUSE:-1800} RETRY_SLEEP=${RETRY_SLEEP:-600}
exec "$(dirname "$0")/_backfill_icon_v1_loop.sh" eps

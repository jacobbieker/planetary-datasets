#!/bin/bash
# ICON-ART-EPS (10 members) from the archive only; see _backfill_icon_v1_loop.sh and
# _backfill_icon_global.sh, whose pattern this follows. The icon_v1_mirror_art_eps lane copies
# each run into the archive (~164,600 files a run); a run is written once the archive has
# every file DWD lists for it, one member at a time into one commit. Blocks are one member
# each, so memory is that of a deterministic run on the same grid (~5.5 GB estimated at 8
# blocks in flight), whatever the member count.
# --start: the archive's runs before 2026-10-06T00 are on the old grid (36), so they can
# never match the schema; starting at the grid change saves ~1,400 skipped runs, four a
# pass. Later runs are checked against the schema run by run (2026-10-06T00 matches).
export EXTRA_ARGS="--max-workers 8 --fetch-workers 16 --live-fetch-workers 4 --ceiling-gb 12 --archive-only --start 2026-10-06T00:00"
export PAUSE=${PAUSE:-1800} RETRY_SLEEP=${RETRY_SLEEP:-600}
exec "$(dirname "$0")/_backfill_icon_v1_loop.sh" art_eps

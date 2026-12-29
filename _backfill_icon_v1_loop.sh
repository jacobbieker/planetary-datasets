#!/bin/bash
# Keep one ICON v1 store current: walk the archived runs and those DWD still lists with
# scripts/icon_v1_backfill.py (runs already stored are skipped, runs below its completeness
# threshold are logged and, if read from the archive, left out until they are due to be
# checked again; see --recheck-after-days).
#
# A pass writes at most LIMIT runs (4), then the next pass is planned a minute later, so a
# run DWD publishes while an archive backlog drains is picked up within a few hours instead
# of expiring. Once a pass finds nothing to do the loop waits PAUSE seconds (30 min): an
# empty pass only lists directories, about a minute, and a longer wait is how long a newly
# published run waits to be written.
#
# A pass that dies before planning (no "N to do" line) is retried with a doubling wait, up
# to PAUSE, and says so; one that exits 2 is blocked (an empty generation, see the script)
# and waits PAUSE, repeating the error each time, until someone clears it.
#
#     ./_backfill_icon_v1_loop.sh <variant>      # global, global_art, eu_art, ...
cd "$(dirname "$0")"
export PYTHONPATH=$PWD
PIXI=${PIXI:-~/.pixi/bin/pixi}
VARIANT=${1:?usage: $0 <variant>}
PAUSE=${PAUSE:-1800}
LIMIT=${LIMIT:-4}
RETRY_SLEEP=${RETRY_SLEEP:-60}
#: Extra scripts/icon_v1_backfill.py options, e.g. more workers for a large model.
EXTRA_ARGS=${EXTRA_ARGS:-}
crash_sleep=$RETRY_SLEEP
while true; do
  echo "=== $(date -u '+%F %T') icon_v1_$VARIANT start"
  # tee -a: stderr is the lane's log file, and on Linux /dev/stderr reopens it, so a plain
  # tee truncated the log at every pass.
  # shellcheck disable=SC2086 # EXTRA_ARGS is a list of options
  out=$({ $PIXI run python scripts/icon_v1_backfill.py "$VARIANT" --limit "$LIMIT" --not-skipped $EXTRA_ARGS \
    --skipped-log "logs/icon_v1_${VARIANT}_skipped.tsv" 2>&1; echo "pass exit $?"; } \
    | tee -a /dev/stderr | grep -oE '^pass exit [0-9]+|[0-9]+ to do' | sort -u)
  todo=$(grep -m1 -oE '[0-9]+ to do' <<<"$out")
  rc=$(grep -m1 -oE '[0-9]+$' <<<"$(grep 'pass exit' <<<"$out")")
  echo "=== $(date -u '+%F %T') icon_v1_$VARIANT pass done (${todo:-? to do} at its start, exit ${rc:-?})"
  if [[ ${rc:-} == 2 ]]; then
    echo "=== $(date -u '+%F %T') icon_v1_$VARIANT BLOCKED: see the ERROR above; retrying in ${PAUSE}s"
    sleep "$PAUSE"
  elif [[ -z $todo ]]; then
    echo "=== $(date -u '+%F %T') icon_v1_$VARIANT WARNING: the pass died before planning; retrying in ${crash_sleep}s"
    sleep "$crash_sleep"
    crash_sleep=$(( crash_sleep * 2 > PAUSE ? PAUSE : crash_sleep * 2 ))
  elif [[ ${todo%% *} == 0 ]]; then
    crash_sleep=$RETRY_SLEEP
    sleep "$PAUSE"
  else
    crash_sleep=$RETRY_SLEEP
    sleep "$RETRY_SLEEP"
  fi
done

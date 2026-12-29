#!/bin/bash
# ICON v1 global_art, walked every half hour once current; see _backfill_icon_v1_loop.sh.
exec "$(dirname "$0")/_backfill_icon_v1_loop.sh" global_art

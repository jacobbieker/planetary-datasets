#!/bin/bash
# Start every continuous backfill lane on the backfill box, each under a restart loop.
#
#     ./_backfill_box.sh start          # start any lane that is not already running (cron
#                                       # runs this every 15 minutes as a watchdog)
#     ./_backfill_box.sh status         # which lanes run, and each log's last line
#     ./_backfill_box.sh stop           # stop every lane
#     ./_backfill_box.sh stop LANE...   # stop only these lanes (start brings them back)
#     ./_backfill_box.sh noon           # the daily short-retention catch-up (cron, 12:00 UTC)
#     ./_backfill_box.sh guard          # pause/resume Himawari lanes by memory (cron, */10)
#     ./_backfill_box.sh rotate         # take turns among the big backfills (cron, */10;
#                                       # only with ROTATE_SLOTS set, on a small box)
#
# Crontab on the box:
#     CRON_TZ=UTC
#     0 12 * * * <repo>/_backfill_box.sh noon
#     */10 * * * * <repo>/_backfill_box.sh guard >> ~/backfill-logs/guard.log 2>&1
#     */15 * * * * <repo>/_backfill_box.sh start >> ~/backfill-logs/box.log 2>&1
#     5-55/10 * * * * <repo>/_backfill_box.sh rotate >> ~/backfill-logs/rotate.log 2>&1
#     @reboot sleep 60 && <repo>/_backfill_box.sh start >> ~/backfill-logs/box.log 2>&1
#
# One lane is one store and one writer. Lanes never share a store, and nothing else may
# write to these stores while they run -- Dagster included.
#
# A lane that exits is restarted: after RETRY_PAUSE on a failure streak (exit 2) or a crash,
# after UNAVAILABLE_PAUSE when its Data Store collection is not served yet (exit 3, MTG IRS
# 1199). Restarts resume, because stored partitions are skipped.
#
# Logs: ~/backfill-logs/<lane>.log. Lane PIDs: ~/backfill-logs/<lane>.pid.

set -u
cd "$(dirname "$0")"

CONFIG=~/.config/planetary-box
# Per-host settings, sourced if present: PIXI on pb and aero, NOON_PARALLEL and GUARD_*
# where memory is short.
[[ -f $CONFIG/host.env ]] && . "$CONFIG/host.env"

LOGS=~/backfill-logs
PIXI=${PIXI:-~/.pixi/bin/pixi}
RETRY_PAUSE=${RETRY_PAUSE:-600}
UNAVAILABLE_PAUSE=${UNAVAILABLE_PAUSE:-86400}
#: guard: pause a Himawari lane when less than this much memory is available (GB), or
#: when anything else has been killed for memory since the last check ...
GUARD_MIN_AVAILABLE_GB=${GUARD_MIN_AVAILABLE_GB:-40}
#: ... and resume one once this much is available with no such kill for an hour.
GUARD_RESUME_AVAILABLE_GB=${GUARD_RESUME_AVAILABLE_GB:-150}
GUARD_QUIET_MINUTES=${GUARD_QUIET_MINUTES:-60}
#: guard restarts a running lane whose log has been silent for its pause between passes
#: plus this long: a process can hang without dying (GOME and MTG IRS did, for 40 hours).
GUARD_STALL_MINUTES=${GUARD_STALL_MINUTES:-180}
#: Pause between passes for the scripts that do not take --pause (seconds).
#: sondehub waits a day after a complete walk; mars_pipeline can sit silent for hours
#: while ECMWF works through its queue, and restarting it abandons the queued requests.
#: At 12 hours guard restarted it at 00:00 and 15:10 on 2026-11-28 while its requests were
#: still queued, each time sending them to the back of the queue: no ingest for 35 hours.
declare -A SCRIPT_PAUSE=([kenda]=1800 [icon_v1_global]=43200 [icon_v1_global_art]=43200
  [icon_v1_eu_art]=43200 [icon_v1_eps]=43200 [icon_v1_art_eps]=43200
  [icon_v1_art_eu_eps]=43200 [sondehub]=86400 [mars_pipeline]=129600)
#: Lanes whose memory creeps up over a day (the virtual-store writers grow by ~40 GB a
#: day). guard restarts one once its process holds more than GUARD_LEAKY_GB, or the cap
#: given as NAME:GB; a restart costs at most the run in progress, and frees the memory
#: Himawari would otherwise lose. metop_avhrr peaks at 18-21 GB per partition; it was
#: OOM-killed 7 times on 2026-12-13 at ~20 GB, so it is capped just above its normal peak.
GUARD_LEAKY=${GUARD_LEAKY-"hafs_a_parent hafs_a_storm hafs_b_parent hafs_b_storm nam_hawaii
  hrrr_alaska_sfc hrrr_alaska_prs hrrr_alaska_nat osmc_ragged
  goes16_l2_points goes17_l2_points goes18_l2_points goes19_l2_points metop_avhrr:24"}
GUARD_LEAKY_GB=${GUARD_LEAKY_GB:-25}
#: guard also removes abandoned planetary-datasets-* scratch untouched for this long, and
#: at once any whose .pid names a process that has exited.
GUARD_TMP_STALE_MINUTES=${GUARD_TMP_STALE_MINUTES:-120}
#: Lanes in the order guard pauses them: the extra Himawari lanes of each resolution
#: first, then the last 500 m lane, then the last 1000 m lane, then the GOES point-product
#: backfills (~20 GB each; they resume at the next unwritten partition). Without the GOES
#: lanes guard had nothing left to pause once Himawari moved off the box, and the OOM
#: killer took the WIS2 archiver and sat-consumer instead. himawari_2000m_0 always runs.
#: Lanes resume in the reverse order. mtg_1000m is last: its sat-consumer reaches ~70 GB and
#: was the OOM killer's victim twice on 2026-11-09; pausing it beats a kill mid-buffer.
GUARD_PAUSE_ORDER=${GUARD_PAUSE_ORDER-"himawari_500m_3 himawari_500m_2 himawari_500m_1 himawari_1000m_3 himawari_1000m_2 himawari_1000m_1 himawari_2000m_5 himawari_2000m_4 himawari_2000m_3 himawari_2000m_2 himawari_2000m_1 himawari_500m_0 himawari_1000m_0 goes16_l2_points goes17_l2_points goes18_l2_points goes19_l2_points mtg_1000m"}
export PYTHONPATH=$PWD
mkdir -p "$LOGS"

# lane name -> command. Threads are per lane, sized for ~20 lanes on 96 cores (m7i.24xlarge);
# the box is CPU-bound, so halve them on a 48-core machine.
declare -A LANES=(
  # Per-resolution virtual stores (geo_res; one store per satellite, resolution and
  # generation, every band of the resolution a variable on shared t/y/x): bkr/geo/
  # virtualized/<sat>_<abi_radf|ami_fd|ahi_fldk_hsd>_<500m|1km|2km>[_<gen start>].icechunk.
  # The live lanes write the live generation (head first, then its history) on the live
  # box; the _hist and GOES-16/17 lanes the frozen generations on the bulk box (2026-12-30).
  [geo_res_goes16]="-m planetary_datasets.providers.virtualized.geo_res --mission goes16 --backfill"
  [geo_res_goes17]="-m planetary_datasets.providers.virtualized.geo_res --mission goes17 --backfill"
  [geo_res_goes18_hist]="-m planetary_datasets.providers.virtualized.geo_res --mission goes18 --backfill --generations _2022-07-28 _2023-03-27 _2026-07-09"
  [geo_res_goes19_hist]="-m planetary_datasets.providers.virtualized.geo_res --mission goes19 --backfill --generations _2024-10-10 _2025-04-01 _2026-07-09"
  [geo_res_goes18]="-m planetary_datasets.providers.virtualized.geo_res --mission goes18 --live --backfill --generations live"
  [geo_res_goes19]="-m planetary_datasets.providers.virtualized.geo_res --mission goes19 --live --backfill --generations live"
  [geo_res_gk2a]="-m planetary_datasets.providers.virtualized.geo_res --mission gk2a --live --backfill"
  [geo_res_himawari9]="-m planetary_datasets.providers.virtualized.geo_res --mission himawari9 --live --backfill"
  [metoffice_global_deterministic_10km]="_backfill_lanes.py metoffice_global_deterministic_10km --threads 8"
  [metoffice_global_deterministic_10km_6hourly_24hr]="_backfill_lanes.py metoffice_global_deterministic_10km_6hourly_24hr --threads 8"
  [metoffice_uk_deterministic_2km]="_backfill_lanes.py metoffice_uk_deterministic_2km --threads 8"
  [metoffice_global_wave]="_backfill_lanes.py metoffice_global_wave --threads 4"
  [metoffice_global_ocean_hourly]="_backfill_lanes.py metoffice_global_ocean_hourly --threads 4"
  [metoffice_nws_wave]="_backfill_lanes.py metoffice_nws_wave --threads 4"
  [metoffice_nws_ocean_surface_hourly]="_backfill_lanes.py metoffice_nws_ocean_surface_hourly --threads 4"
  [metoffice_nws_ocean_depth_hourly]="_backfill_lanes.py metoffice_nws_ocean_depth_hourly --threads 8"
  # The marine observations: a pass every 12 hours over the bucket's rolling ten days.
  [uk_marine]="_backfill_lanes.py uk_marine --threads 1 --pause 43200"
  [jpss_atms]="_backfill_lanes.py jpss_atms --threads 4"
  [goes_glm_grid_east]="_backfill_lanes.py goes_glm_grid_east --threads 2"
  [goes_glm_grid_west]="_backfill_lanes.py goes_glm_grid_west --threads 2"
  [earthcare_atl_nom]="_backfill_lanes.py earthcare_atl_nom --threads 4"
  [earthcare_msi_nom]="_backfill_lanes.py earthcare_msi_nom --threads 4"
  [earthcare_msi_rgr]="_backfill_lanes.py earthcare_msi_rgr --threads 4"
  [earthcare_cpr_aux]="_backfill_lanes.py earthcare_cpr_aux --threads 4"
  [earthcare_acm]="_backfill_lanes.py earthcare_acm --threads 4"
  [earthcare_synergy]="_backfill_lanes.py earthcare_synergy --threads 4"
  [earthcare_msi_l2]="_backfill_lanes.py earthcare_msi_l2 --threads 4"
  [earthcare_atl_l2]="_backfill_lanes.py earthcare_atl_l2 --threads 4"
  [earthcare_cpr_l2]="_backfill_lanes.py earthcare_cpr_l2 --threads 4"
  [pace_l2]="_backfill_lanes.py pace_l2 --threads 4"
  # Copernicus Sentinel-4 L2 (EUMETSAT Data Store): exits 3 until the products are published.
  [sentinel4_l2]="_backfill_lanes.py sentinel4_l2 --threads 4 --pause 3600"
  [pace_l2_mapol]="_backfill_lanes.py pace_l2_mapol --threads 4"
  [pace_l1c]="_backfill_lanes.py pace_l1c --threads 4"
  [aeolus_l1b]="_backfill_lanes.py aeolus_l1b --threads 2"
  [aeolus_l2a]="_backfill_lanes.py aeolus_l2a --threads 2"
  [aeolus_l2b]="_backfill_lanes.py aeolus_l2b --threads 2"
  [aeolus_l2c]="_backfill_lanes.py aeolus_l2c --threads 2"
  [pace_virtual_harp2_l1c]="_backfill_lanes.py pace_virtual_harp2_l1c --threads 2"
  [pace_virtual_harp2_l1b]="_backfill_lanes.py pace_virtual_harp2_l1b --threads 2"
  [pace_virtual_spexone_l1b]="_backfill_lanes.py pace_virtual_spexone_l1b --threads 2"
  [pace_virtual_harp2_mapol_land]="_backfill_lanes.py pace_virtual_harp2_mapol_land --threads 2"
  [pace_virtual_harp2_mapol_ocean]="_backfill_lanes.py pace_virtual_harp2_mapol_ocean --threads 2"
  [tempo_cloud_l3]="_backfill_lanes.py tempo_cloud_l3 --threads 4"
  [tempo_aerosol_l3]="_backfill_lanes.py tempo_aerosol_l3 --threads 4"
  # NCEP ADP upper-air (AMDAR/aircraft + radiosondes) from GDEX d337000, from 1997; decodes
  # with MET pb2nc in the dtcenter/met Docker image.
  [ncep_upper_air]="_backfill_lanes.py ncep_upper_air --threads 2 --pause 21600"
  # MRMS outside CONUS (dynamical.org archives CONUS), SILAM aerosol, MetOp AVHRR and GOME,
  # and the met.no Nordic radar mosaic.
  [mrms_alaska]="_backfill_lanes.py mrms_alaska --threads 2"
  [mrms_carib]="_backfill_lanes.py mrms_carib --threads 2"
  [mrms_guam]="_backfill_lanes.py mrms_guam --threads 2"
  [mrms_hawaii]="_backfill_lanes.py mrms_hawaii --threads 2"
  [silam_aerosol]="_backfill_lanes.py silam_aerosol --threads 4 --pause 21600"
  # CAMS composition fields no other store holds; queue-bound on the ADS, not CPU-bound.
  [cams_composition_extra]="_backfill_lanes.py cams_composition_extra --threads 4 --pause 21600"
  [cams_composition_extra_ml]="_backfill_lanes.py cams_composition_extra_ml --threads 4 --pause 21600"
  [metop_avhrr]="_backfill_lanes.py metop_avhrr --threads 4"
  [metop_gome]="_backfill_lanes.py metop_gome --threads 2"
  # PAUSED 2026-10-17, by request, to free the CPU for the JPSS and AMPS catch-ups (~1 h per
  # day of radar from 2020). Uncomment to resume; it picks up where it stopped.
  [nordic_radar]="_backfill_lanes.py nordic_radar --threads 1 --pause 21600"
  [uk_radar]="_backfill_lanes.py uk_radar --threads 2"
  # GDEX-PAUSED 2026-10-21: data.gdex.ucar.edu started resetting the box's connections (it
  # still answers other hosts) with nine lanes reading it at once. The AMPS, NCEP upper-air
  # and IFS analysis lanes are paused until it answers again; resume them a few at a time.
  # A resume on 2026-10-21 failed within minutes (one probe answered, sustained reads were
  # reset again). The lanes now read GDEX gently (one download at a time per lane; resume at
  # most three at once, then the other AMPS domains one at a time). Its HTTP 500s are
  # Apache mod_qos refusing an address that requests too fast, so requests to GDEX are also
  # spaced two seconds apart per process and a refusal backs off for minutes
  # (common.download.HOST_MIN_INTERVAL). Resumed 2026-10-21: AMPS d5, NCEP upper air and
  # IFS analysis; AMPS d3 2026-10-22 after a night with only two retried refusals; AMPS d6
  # 2026-10-23 after a day with none; d1, d2, Drake and NZ 2026-10-31 (5 refusals in 36 h).
  # AMPS WRF24. The nests d3/d6 (2.67 km) and d5 (0.89 km) backfill from 2024 only; d5
  # resumed 2026-10-18 and d3/d6 2026-10-19 on the 192-vCPU box.
  [amps_d1]="_backfill_lanes.py amps_d1 --threads 4 --pause 21600"
  [amps_d2]="_backfill_lanes.py amps_d2 --threads 4 --pause 21600"
  [amps_d3]="_backfill_lanes.py amps_d3 --threads 8 --pause 21600"
  [amps_d5]="_backfill_lanes.py amps_d5 --threads 8 --pause 21600"
  [amps_d6]="_backfill_lanes.py amps_d6 --threads 4 --pause 21600"
  [amps_drake]="_backfill_lanes.py amps_drake --threads 4 --pause 21600"
  [amps_nz]="_backfill_lanes.py amps_nz --threads 4 --pause 21600"
  # JPSS products NOAA keeps ~90 days: VIIRS M-band SDR and the ATMS-derived L2 products.
  # One lane per group of bkr/polar/jpss.icechunk, each writing all three spacecraft, so
  # the threads are those of the three per-spacecraft lanes each replaces.
  [jpss_viirs_mband]="_backfill_lanes.py jpss_viirs_mband --threads 24"
  [jpss_atms_sfr]="_backfill_lanes.py jpss_atms_sfr --threads 4"
  [jpss_mirs_img]="_backfill_lanes.py jpss_mirs_img --threads 4"
  [jpss_mirs_snd]="_backfill_lanes.py jpss_mirs_snd --threads 4"
  # 8 downloads, not 16: EUMETSAT's Data Store throttles a user's concurrent connections, and
  # the MetOp-SG lanes share that allowance.
  [mtg_irs_l1]="_backfill_mtg_irs.py mtg_irs_l1 --follow --threads 32 --downloads 8"
  [mtg_irs_l1_lac4_hourly]="_backfill_mtg_irs.py mtg_irs_l1_lac4_hourly --follow --threads 12 --downloads 8"
  # MTG Lightning Imager L2, six products into bkr/geo/mtg_li_l2.icechunk: 2 downloads per
  # product, 12 connections in all, inside the same Data Store allowance.
  [mtg_li_l2]="-m planetary_datasets.providers.eumetsat.mtg_li --follow --downloads 2"
  # GMGSI and GEOS-CF v2 are near-realtime: once caught up, a pass every two hours.
  [gmgsi_v3]="_backfill_gmgsi.py --follow --period 7200"
  [geos_v2]="_backfill_lanes.py geos_v2 --threads 8 --pause 7200"
  # GEOS-CF virtual references, one store per stream with a group per collection
  # (bkr/geos/geos_cf_<stream>.icechunk, next to the 15-minute subsets): the v2 analysis
  # (the v2 hindcast from 2023-01, then the live analysis) and the v2 forecasts followed
  # hourly, each its own lane so a long analysis backfill never holds back forecasts; the
  # finished v1 single-level analysis and forecasts referenced once, rechecked daily.
  [geos_cf_v2_ana]="-m planetary_datasets.providers.virtualized.geos_cf --streams v2_ana --follow --pause 3600 --workers 4"
  [geos_cf_v2_fcst]="-m planetary_datasets.providers.virtualized.geos_cf --streams v2_fcst --follow --pause 3600 --workers 4"
  [geos_cf_v1]="-m planetary_datasets.providers.virtualized.geos_cf --streams v1_ana,v1_fcst --follow --pause 86400 --workers 4"
  # GEM-15 (Google's 15 m DSM/DTM): a virtual store of references into gs://climate-and-sustainability
  # (bkr/obs/terrain/gem15.icechunk, a group per UTM zone). A static dataset: one pass builds it
  # (~27k GeoTIFF headers), then a weekly recheck picks up new or replaced cells.
  [gem15]="-m planetary_datasets.providers.virtualized.gem15 --follow --pause 604800"
  # Virtual references (gribberish) to NOAA's HRRR Alaska and NAM Hawaii nests, from each
  # archive's first run, then a pass every two hours.
  [hrrr_alaska_sfc]="_backfill_lanes.py hrrr_alaska_sfc --threads 2 --pause 7200"
  [hrrr_alaska_prs]="_backfill_lanes.py hrrr_alaska_prs --threads 2 --pause 7200"
  [hrrr_alaska_nat]="_backfill_lanes.py hrrr_alaska_nat --threads 2 --pause 7200"
  [nam_hawaii]="_backfill_lanes.py nam_hawaii --threads 2 --pause 7200"
  # HAFS-A / HAFS-B virtual stores (bkr/dmi/virtualized/hafs_*), from 2023-06-19T18.
  [hafs_a_storm]="_backfill_lanes.py hafs_a_storm --threads 2 --pause 7200"
  [hafs_a_parent]="_backfill_lanes.py hafs_a_parent --threads 2 --pause 7200"
  [hafs_b_storm]="_backfill_lanes.py hafs_b_storm --threads 2 --pause 7200"
  [hafs_b_parent]="_backfill_lanes.py hafs_b_parent --threads 2 --pause 7200"
  # AOML / OSMC marine observations: bkr/aoml/v2, 2012 onward, then a pass every two hours.
  [osmc_ragged]="_backfill_lanes.py osmc_ragged --threads 4 --pause 7200"
  [openaq]="_backfill_lanes.py openaq --threads 2 --pause 21600"
  # NASA AERONET, all-points products: one store, bkr/obs/aeronet.icechunk, a group per
  # product (27). bulk reads the all-sites tarballs (~75 GB, smallest first, again every 90
  # days); recent keeps every web product's last week current; revisit re-reads a year of
  # Level 2.0, which arrives months late; history fills every web product up to the recent
  # window (web-only ones from 1993, the rest from their last tarball). One server: each
  # lane makes one request at a time. Lanes commit to the store concurrently, rebasing over
  # each other; a per-group lock serialises writers of the same group.
  [aeronet_bulk]="-m planetary_datasets.providers.observations.aeronet_archive bulk --pause 86400"
  [aeronet_recent]="-m planetary_datasets.providers.observations.aeronet_archive recent --pause 21600"
  [aeronet_revisit]="-m planetary_datasets.providers.observations.aeronet_archive revisit --pause 604800"
  [aeronet_history]="-m planetary_datasets.providers.observations.aeronet_archive history --pause 86400"
  [ifs_analysis]="_backfill_lanes.py ifs_analysis --threads 8"
  # DWD ICON-D2-RUC: a rolling three-day local mirror of each run's first hour (~29 GB a
  # day), and the three cadence stores written from it, each every two hours. Moved here
  # 2026-10-19.
  [icon_d2_ruc_mirror]="-m planetary_datasets.providers.icon_d2_ruc_mirror --pause 7200"
  # ICON-ART and ICON-ART-EU: every run DWD lists (about a day) copied whole into the Source
  # Cooperative archive (bkr/icon/<model>/p/...), which scripts/icon_v1_backfill.py reads.
  # ~180 GB a day; a pass every three hours so no run expires first.
  [icon_v1_mirror]="-m planetary_datasets.providers.icon_v1_mirror icon-art icon-art-eu --pause 10800"
  # ICON-Global the same way, ~151,000 files and ~400 GB a run, so its own lane, 32 copies
  # at a time and a pass every half hour: the icon_v1_global lane reads only from the
  # archive and waits for each run to be copied whole. On pb since 2026-12-18.
  [icon_v1_mirror_global]="-m planetary_datasets.providers.icon_v1_mirror icon --workers 32 --pause 1800"
  # The ensembles the same way, one lane each (2026-12-20, on the live box): ICON-EPS (40
  # members, ~98,000 files and ~130 GB a run), ICON-ART-EPS (10, ~166,000 and ~260 GB) and
  # ICON-ART-EU-EPS (10, ~137,000 and ~165 GB), four runs a day each, ~2 TB a day together.
  [icon_v1_mirror_eps]="-m planetary_datasets.providers.icon_v1_mirror icon-eps --workers 32 --pause 1800"
  [icon_v1_mirror_art_eps]="-m planetary_datasets.providers.icon_v1_mirror icon-art-eps --workers 32 --pause 1800"
  [icon_v1_mirror_art_eu_eps]="-m planetary_datasets.providers.icon_v1_mirror icon-art-eu-eps --workers 32 --pause 1800"
  # WIS2 Global Cache: at 00Z/12Z, the previous 12 h of arrivals as one tar in bkr/obs/wis2.
  [wis2_archive]="-m planetary_datasets.providers.observations.wis2_archive --follow"
  # NASA FEDS 12-hourly fire perimeters and active fronts in the shared fire layout
  # (bkr/obs/fire/{perimeters,firelines}/feds_{conus,nrt}.icechunk): the 2012-2025 CONUS
  # archive once (a pass re-checks every 6 h), and North America NRT steps as they settle.
  [feds_archive]="-m planetary_datasets.providers.fire.feds archive --follow"
  [feds_nrt]="-m planetary_datasets.providers.fire.feds nrt --follow"
  # MCD64A1 monthly burn dates (bkr/obs/fire/burn_date/mcd64a1.icechunk), ~1 min a month.
  [mcd64a1]="-m planetary_datasets.providers.fire.burned_area --follow"
  # VNP64A1 (same grid and layers, S-NPP VIIRS from 2012-03), LP DAAC via Earthdata login.
  [vnp64a1]="-m planetary_datasets.providers.fire.burned_area --source vnp64a1 --follow"
  # FIRMS MODIS/VIIRS/Landsat fire pixels (bkr/obs/fire/detections/firms_*.icechunk):
  # near-real-time days hourly, the yearly archives a year a pass (~4 GB peak); NOAA-21 and
  # Landsat history need FIRMS_MAP_KEY. See planetary_datasets/providers/fire/firms.py.
  [firms]="-m planetary_datasets.providers.fire.firms --follow"
  # NIFC WFIGS perimeters (bkr/obs/fire/perimeters/wfigs{,_daily}.icechunk): every 6 h, the
  # versions not yet copied, so in-place updates build up a progression. See nifc.py.
  [wfigs]="-m planetary_datasets.providers.fire.nifc --source wfigs --follow"
  [wfigs_daily]="-m planetary_datasets.providers.fire.nifc --source wfigs_daily --follow"
  # Agency perimeters, each copy adding only new versions of a row: MTBS (daily look for a
  # new release, ~5 GB peak), CAL FIRE FRAP (weekly), NBAC (daily look for a revised year),
  # EFFIS (twice daily). GeoMAC and nifc_history are frozen: one-off runs, not lanes.
  [mtbs]="-m planetary_datasets.providers.fire.mtbs --follow"
  [frap]="-m planetary_datasets.providers.fire.frap --follow"
  [nbac]="-m planetary_datasets.providers.fire.nbac --follow"
  [effis]="-m planetary_datasets.providers.fire.effis --follow"
  # GOES ABI L2 as virtual references (bkr/geo/virtualized/goes{NN}_l2/), full disk and
  # CONUS, every gridded product; last week first, then the backlog. See goes_l2.py.
  [goes16_l2]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 16 --skip-products FDC --follow --workers 2"
  [goes17_l2]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 17 --skip-products FDC --follow --workers 2"
  [goes18_l2]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 18 --skip-products FDC --follow --workers 2"
  [goes19_l2]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 19 --skip-products FDC --follow --workers 2"
  # Mesoscale sectors M1/M2, one store per product, sector and year
  # (bkr/geo/virtualized/goes{NN}_l2_meso/), each time with its own box position.
  [goes16_l2_meso]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 16 --sectors M1,M2 --skip-products FDC --follow --workers 2"
  [goes17_l2_meso]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 17 --sectors M1,M2 --skip-products FDC --follow --workers 2"
  [goes18_l2_meso]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 18 --sectors M1,M2 --skip-products FDC --follow --workers 2"
  [goes19_l2_meso]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 19 --sectors M1,M2 --skip-products FDC --follow --workers 2"
  # The fire product (ABI-L2-FDC*) in every sector, in its own lanes so fire detection
  # is not queued behind the other products; the lanes above skip it (one writer each).
  [goes16_fdc]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 16 --products FDC --sectors F,C,M1,M2 --follow --workers 2"
  [goes17_fdc]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 17 --products FDC --sectors F,C,M1,M2 --follow --workers 2"
  [goes18_fdc]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 18 --products FDC --sectors F,C,M1,M2 --follow --workers 2"
  [goes19_fdc]="-m planetary_datasets.providers.virtualized.goes_l2 --satellite 19 --products FDC --sectors F,C,M1,M2 --follow --workers 2"
  # Full-disk L1b radiance, all 16 channels: each pass appends every scan since the
  # live store's last commit, one commit per channel. On the live box since 2026-12-30
  # (the us-east-1 Batch appends are off). A 60-day lookback walked a day per commit
  # (--step-hours 24) catches up after an outage without holding weeks of scans in one
  # commit; a current store is one short window.
  [goes18_radf]="-m planetary_datasets.providers.virtualized.ingest_goes_radf --satellite goes18 --channels all --append-latest --lookback-minutes 86400 --step-hours 24 --parallel --max-workers 10"
  [goes19_radf]="-m planetary_datasets.providers.virtualized.ingest_goes_radf --satellite goes19 --channels all --append-latest --lookback-minutes 86400 --step-hours 24 --parallel --max-workers 10"
  # GK-2A AMI full disk, all 16 bands (bkr/geo/virtualized/gk2a_ami_fd_<band>.icechunk), the same way.
  [gk2a_fd]="-m planetary_datasets.providers.virtualized.ingest_gk2a_fd --append-latest --bands all --lookback-minutes 86400 --step-hours 24 --parallel --max-workers 8"
  # Himawari-9 AHI ISatSS (bkr/geo/virtualized/himawari9_isatss_<band>.icechunk): no
  # sub-day append, so each pass ingests the complete days after each store's last one.
  [himawari9_isatss]="-m planetary_datasets.providers.virtualized.ingest_himawari_isatss --satellite himawari9 --append-days --bands C01 C02 C03 C04 C05 C06 C07 C08 C09 C10 C11 C12 C13 C14 C15 C16 --parallel --max-workers 16"
  # Derived motion winds and GLM lightning, materialised (bkr/geo/goes{NN}_l2_points.icechunk).
  [goes16_l2_points]="-m planetary_datasets.providers.goes_l2_points --satellite 16 --follow --workers 2"
  [goes17_l2_points]="-m planetary_datasets.providers.goes_l2_points --satellite 17 --follow --workers 2"
  [goes18_l2_points]="-m planetary_datasets.providers.goes_l2_points --satellite 18 --follow --workers 2"
  [goes19_l2_points]="-m planetary_datasets.providers.goes_l2_points --satellite 19 --follow --workers 2"
  # GOES fire pixels (ABI-L2-FDCF/FDCC) as rows of the shared fire detections layout
  # (bkr/obs/fire/detections/goes{NN}_fdc_{f,c}.icechunk); see planetary_datasets/fire.
  [goes16_fire]="-m planetary_datasets.providers.fire.goes_fdc --satellite 16 --follow"
  [goes17_fire]="-m planetary_datasets.providers.fire.goes_fdc --satellite 17 --follow"
  [goes18_fire]="-m planetary_datasets.providers.fire.goes_fdc --satellite 18 --follow"
  [goes19_fire]="-m planetary_datasets.providers.fire.goes_fdc --satellite 19 --follow"
  [icon_d2_ruc_60min]="_backfill_lanes.py icon_d2_ruc_60min --threads 4 --pause 7200"
  [icon_d2_ruc_15min]="_backfill_lanes.py icon_d2_ruc_15min --threads 4 --pause 7200"
  [icon_d2_ruc_5min]="_backfill_lanes.py icon_d2_ruc_5min --threads 2 --pause 7200"
  [opera_rainfall]="_backfill_lanes.py opera_rainfall --threads 4"
  [opera_dbz]="_backfill_lanes.py opera_dbz --threads 4"
  [metop_sg_mws]="_backfill_lanes.py metop_sg_mws --threads 4"
  [metop_sg_ro]="_backfill_lanes.py metop_sg_ro --threads 4"
  [metop_sg_metimage]="_backfill_lanes.py metop_sg_metimage --threads 8"
)

#: glibc malloc arenas for every lane's python, the noon catch-ups and the SCRIPTS (empty:
#: glibc's default, 8 per core). Each thread otherwise gets an arena of its own and keeps
#: what it freed there: the WIS2 archiver held 32 GB in ~1,400 arena heaps on 2026-12-28.
#: The trials below ran as fast or faster with the cap. LANE_ENV still sets a lane's own.
LANE_ARENAS=${LANE_ARENAS-4}
ARENA_ENV=${LANE_ARENAS:+MALLOC_ARENA_MAX=$LANE_ARENAS}

# lane name -> NAME=value words set for that lane's python only (via env), after
# ARENA_ENV, so a lane's own MALLOC_ARENA_MAX wins.
declare -A LANE_ENV=(
  # geo_res: parse workers (each ~250 MB, 6 files at a time) and their scratch.
  [geo_res_goes16]="GEO_VIRTUAL_OPEN_PROCESSES=3 GEO_RES_SCRATCH=$HOME/geo_res_scratch"
  [geo_res_goes17]="GEO_VIRTUAL_OPEN_PROCESSES=3 GEO_RES_SCRATCH=$HOME/geo_res_scratch"
  [geo_res_goes18_hist]="GEO_VIRTUAL_OPEN_PROCESSES=3 GEO_RES_SCRATCH=$HOME/geo_res_scratch"
  [geo_res_goes19_hist]="GEO_VIRTUAL_OPEN_PROCESSES=3 GEO_RES_SCRATCH=$HOME/geo_res_scratch"
  [geo_res_goes18]="GEO_VIRTUAL_OPEN_PROCESSES=4 GEO_RES_SCRATCH=$HOME/geo_res_scratch"
  [geo_res_goes19]="GEO_VIRTUAL_OPEN_PROCESSES=4 GEO_RES_SCRATCH=$HOME/geo_res_scratch"
  [geo_res_gk2a]="GEO_VIRTUAL_OPEN_PROCESSES=4 GEO_RES_SCRATCH=$HOME/geo_res_scratch"
  [geo_res_himawari9]="GEO_VIRTUAL_OPEN_PROCESSES=4 GEO_RES_SCRATCH=$HOME/geo_res_scratch"
  # Fewer glibc arenas: 0.40 GB after 300 commits against 1.10 GB, at the same speed.
  [ncep_upper_air]="MALLOC_ARENA_MAX=2"
  # GOES L2 runs ~250 threads, each with an arena. Trial 2026-11-27/28 on the bulk box, 23.5 h:
  # goes17_l2 at 4 arenas held 2.2 GB and wrote 4,473 files/h; goes19_l2 without, 10.3 GB
  # and still climbing, 3,561 files/h.
  [goes16_l2]="MALLOC_ARENA_MAX=4" [goes17_l2]="MALLOC_ARENA_MAX=4"
  [goes18_l2]="MALLOC_ARENA_MAX=4" [goes19_l2]="MALLOC_ARENA_MAX=4"
  [goes16_l2_meso]="MALLOC_ARENA_MAX=4" [goes17_l2_meso]="MALLOC_ARENA_MAX=4"
  [goes18_l2_meso]="MALLOC_ARENA_MAX=4" [goes19_l2_meso]="MALLOC_ARENA_MAX=4"
  [goes16_fdc]="MALLOC_ARENA_MAX=4" [goes17_fdc]="MALLOC_ARENA_MAX=4"
  [goes18_fdc]="MALLOC_ARENA_MAX=4" [goes19_fdc]="MALLOC_ARENA_MAX=4"
  # ~180 threads: two hours in 1370 s at a 4.94 GB peak, against 1445 s and 5.65 GB.
  [mtg_irs_l1]="MALLOC_ARENA_MAX=4"
  [mtg_li_l2]="MALLOC_ARENA_MAX=4"
  # Himawari ISatSS: a scene is 88 tile opens, latency-bound (24 s a scene at 16 threads).
  [himawari9_isatss]="HIMAWARI_TILE_THREADS=48"
)

# Jobs with launchers of their own, which do their own restarting: the MARS archive (stops
# once its range is complete) and the SondeHub flights (re-runs daily).
declare -A SCRIPTS=(
  [mars_pipeline]="_backfill_mars.sh"
  [sondehub]="_backfill_sondehub.sh"
  # MeteoSwiss KENDA keeps ~a day upstream: a rolling 36 h window every 30 min.
  [kenda]="_backfill_kenda.sh"
  # MTG FCI (Meteosat-12) satellite-consumer stores, one lane each: every month from now
  # back to the store's start, filling gaps and then keeping the store current.
  [mtg_500m]="_backfill_mtg_500m.sh"
  [mtg_highres_1000m]="_backfill_mtg_highres_1000m.sh"
  [mtg_1000m]="_backfill_mtg_1000m.sh"
  # Another host still writes mtg_2000m live (2026-11-08), so the box only fills the months
  # before the current one. Swap for the full lane once that host stops writing it.
  [mtg_2000m_archive]="_backfill_mtg_2000m_archive.sh"
  # [mtg_2000m]="_backfill_mtg_2000m.sh"
  # IODC SEVIRI 1 km: stalled at 2026-06-15 with 2025-12-06..2026-01-01 missing; filled
  # back to 2025-01 and kept current. (iodc_3000m_test is still written live elsewhere.)
  [iodc_1000m_test]="_backfill_iodc_1000m_test.sh"
  # MSG 0 degree SEVIRI (odegree): both stores began 2025-01-01, stalled at 2026-10-06 and
  # miss 28% (1 km) and 55% (3 km) of that span; filled back to 2020-01 and kept current.
  [msg_1000m]="_backfill_msg_1000m.sh"
  [msg_3000m]="_backfill_msg_3000m.sh"
  # MSG rapid scan (rss, every 5 minutes): both stores stalled at 2026-10-06 and miss 66%
  # (1 km) and 78% (3 km) since 2025-01; filled back to 2020-01 by request, kept current.
  [rss_1000m]="_backfill_rss_1000m.sh"
  [rss_3000m]="_backfill_rss_3000m.sh"
  # Himawari AHI real L1b data through ~/satellite-consumer into monthly shards
  # (bkr/geo/himawari_<res>m_backfill_<YYYYMM>), newest month first, back to 2020-01; each
  # resolution's months are split across its lanes (finished months cost a listing). Six
  # 2000m, four 1000m and four 500m lanes on the 192-vCPU box (2026-10-24).
  [himawari_2000m_0]="_backfill_himawari_2000m_0.sh"
  [himawari_2000m_1]="_backfill_himawari_2000m_1.sh"
  [himawari_2000m_2]="_backfill_himawari_2000m_2.sh"
  [himawari_2000m_3]="_backfill_himawari_2000m_3.sh"
  [himawari_2000m_4]="_backfill_himawari_2000m_4.sh"
  [himawari_2000m_5]="_backfill_himawari_2000m_5.sh"
  [himawari_1000m_0]="_backfill_himawari_1000m_0.sh"
  [himawari_1000m_1]="_backfill_himawari_1000m_1.sh"
  [himawari_1000m_2]="_backfill_himawari_1000m_2.sh"
  [himawari_1000m_3]="_backfill_himawari_1000m_3.sh"
  [himawari_500m_0]="_backfill_himawari_500m_0.sh"
  [himawari_500m_1]="_backfill_himawari_500m_1.sh"
  [himawari_500m_2]="_backfill_himawari_500m_2.sh"
  [himawari_500m_3]="_backfill_himawari_500m_3.sh"
  # ICON v1 Global, ICON-ART and ICON-ART-EU: a pass every 12 hours over the runs in the
  # Source Cooperative archive and those DWD's server still lists (read live, written
  # first so they cannot expire). One fresh worker per run; incomplete runs skipped and
  # logged. Global moved here from aero 2026-10-16; the ART stores' previous writer was
  # stopped 2026-10-22. The ART runs are also mirrored into the archive (icon_v1_mirror).
  [icon_v1_global]="_backfill_icon_global.sh"
  [icon_v1_global_art]="_backfill_icon_global_art.sh"
  [icon_v1_eu_art]="_backfill_icon_eu_art.sh"
  # The ICON ensembles (ICON-EPS, ICON-ART-EPS, ICON-ART-EU-EPS), read from the archive only
  # (--archive-only), which the icon_v1_mirror_*eps lanes fill. Meant for the live box next
  # to icon_v1_global, but not in LIVE_LANES yet. Until they are, a "bulk" host would start
  # them: before deploying there, pause them with a ~/backfill-logs/<lane>.paused file whose
  # content starts with "manual", and remove it once they are moved to LIVE_LANES.
  [icon_v1_eps]="_backfill_icon_eps.sh"
  [icon_v1_art_eps]="_backfill_icon_art_eps.sh"
  [icon_v1_art_eu_eps]="_backfill_icon_art_eu_eps.sh"
)

# The short-retention stores. Their sources keep a few days at most, so they are caught up
# once a day rather than given a lane: SILAM dust (v5.7.2 and v6.1), both DMI HARMONIE
# stores, every AROME domain and the MEPS model levels. Each store is its own process, so
# one slow or hung store cannot hold the rest past their upstream retention.
NOON_STORES="silam_dust silam_dust_v6_1 dmi_harmonie_model_level dmi_harmonie
  arome_france_0025 arome_france_hd arome_new_caledonia arome_indian_ocean
  arome_french_guiana arome_caribbean arome_polynesia meps_det"
#: Lanes paused when the noon catch-up starts; guard resumes them afterwards, after the lanes
#: of GUARD_PAUSE_ORDER (where each also belongs, so memory pressure can pause it). On
#: 2026-11-09 the catch-up and mtg_1000m (~70 GB) were OOM-killed with every Himawari lane
#: already paused.
NOON_MAKE_ROOM="himawari_500m_3 himawari_500m_2 himawari_500m_1 himawari_1000m_3
  himawari_1000m_2 himawari_1000m_1 himawari_2000m_5 himawari_2000m_4 himawari_2000m_3
  mtg_1000m"
#: A store's catch-up is killed after this, so a hang is retried at the next noon.
NOON_TIMEOUT=23h
#: How many noon stores catch up at once; 0 runs them all together.
NOON_PARALLEL=${NOON_PARALLEL:-0}
#: A noon store starts beside the ones still running only once this much memory is
#: available (GB); 0 is off. A store with none of its own beside it always starts, so the
#: gate can slow the catch-up but never stall it.
NOON_MIN_AVAILABLE_GB=${NOON_MIN_AVAILABLE_GB:-0}
#: Seconds between memory checks while a store waits for NOON_MIN_AVAILABLE_GB.
NOON_MEMORY_POLL=${NOON_MEMORY_POLL:-60}
#: Where the noon gate reads MemAvailable.
MEMINFO=${MEMINFO:-/proc/meminfo}
#: Rotation, for a box too small to run every backfill at once (set in host.env; off while
#: ROTATE_SLOTS is 0): the ROTATE_LANES take turns, at most ROTATE_SLOTS at a time, each for
#: ROTATE_HOURS before the next in line takes its place. A turn starts only with
#: ROTATE_MIN_AVAILABLE_GB available, one per `rotate` run. Lanes resume where they left
#: off, so a turn's end costs at most the partition in progress. The rest always run: the
#: followers, the JPSS lanes inside NOAA's 90-day retention, and the small lanes.
ROTATE_SLOTS=${ROTATE_SLOTS:-0}
ROTATE_HOURS=${ROTATE_HOURS:-8}
ROTATE_MIN_AVAILABLE_GB=${ROTATE_MIN_AVAILABLE_GB:-80}
#: Extra turns, up to ROTATE_MAX_SLOTS in all, while memory is to spare: one more starts
#: only with ROTATE_EXTRA_AVAILABLE_GB available, no lane paused by guard and no memory
#: pressure for GUARD_QUIET_MINUTES. An extra turn ends like any other; it is refilled only
#: while the memory is still there.
ROTATE_MAX_SLOTS=${ROTATE_MAX_SLOTS:-$ROTATE_SLOTS}
ROTATE_EXTRA_AVAILABLE_GB=${ROTATE_EXTRA_AVAILABLE_GB:-$GUARD_RESUME_AVAILABLE_GB}
ROTATE_LANES=${ROTATE_LANES-"mtg_1000m mtg_500m mtg_highres_1000m mtg_2000m_archive
  himawari_500m_0 himawari_500m_1 himawari_500m_2 himawari_500m_3 himawari_1000m_0
  himawari_1000m_1 himawari_1000m_2 himawari_1000m_3 himawari_2000m_0 himawari_2000m_1
  himawari_2000m_2 himawari_2000m_3 himawari_2000m_4 himawari_2000m_5
  metoffice_global_deterministic_10km metoffice_global_deterministic_10km_6hourly_24hr
  metoffice_uk_deterministic_2km metop_gome metop_avhrr metop_sg_metimage earthcare_atl_nom
  earthcare_msi_nom earthcare_msi_rgr earthcare_cpr_aux earthcare_acm earthcare_synergy
  earthcare_msi_l2 earthcare_atl_l2 earthcare_cpr_l2 geos_cf_v1 ifs_analysis pace_l2
  pace_l2_mapol pace_l1c"}

# The lanes are split over two machines (2026-11-22): a smaller "live" box runs the stores
# whose sources keep only days (WIS2, KENDA, the ICON mirrors and stores, the UK marine and
# radar feeds, the Nordic radar), the noon catch-up and the MARS archive (its ECMWF
# requests queue for hours and are abandoned whenever it stops, so it stays off the spot
# instance); the large "bulk" box runs the rest.
# The noon peaks then no longer share memory with Himawari, and the bulk box can go
# cheaper. Each host reads its role from ~/.config/planetary-box/role; with no file it runs
# everything ("all"), as one box did before. A lane runs on one host only: stop it on the
# host losing it before setting the role on the host gaining it.
LIVE_LANES="wis2_archive kenda icon_v1_global icon_v1_global_art icon_v1_eu_art
  geo_res_goes18 geo_res_goes19 geo_res_gk2a geo_res_himawari9
  icon_v1_mirror icon_v1_mirror_global icon_v1_mirror_eps icon_v1_mirror_art_eps
  icon_v1_mirror_art_eu_eps icon_d2_ruc_mirror icon_d2_ruc_60min icon_d2_ruc_15min icon_d2_ruc_5min
  uk_marine uk_radar nordic_radar mars_pipeline
  goes18_radf goes19_radf gk2a_fd himawari9_isatss"
#
# pb, aero and the Mac stand in when the boxes are down, with role "backup": they run only
# the lanes and noon stores (as noon_<store>) listed in BACKUP_LANES, and nothing at all
# unless BACKUP_ON exists. _backfill_backup.sh switches both; never while a box still runs
# the same lane.
BACKUP_LANES=$CONFIG/backup-lanes
BACKUP_ON=$CONFIG/backup-on
ALL_NAMES=$(printf '%s\n' "${!LANES[@]}" "${!SCRIPTS[@]}" $(printf 'noon_%s ' $NOON_STORES) | sort)
BOX_ROLE=${BOX_ROLE:-$(cat "$CONFIG/role" 2>/dev/null || echo all)}
case $BOX_ROLE in
all) ;;
backup)
  enabled=" $(grep -v '^[[:space:]]*#' "$BACKUP_LANES" 2>/dev/null | tr '\n' ' ') "
  for name in "${!LANES[@]}" "${!SCRIPTS[@]}"; do
    [[ $enabled == *" $name "* ]] || unset "LANES[$name]" "SCRIPTS[$name]"
  done
  stores=""
  for store in $NOON_STORES; do
    [[ $enabled == *" noon_$store "* ]] && stores+=" $store"
  done
  NOON_STORES=$stores
  ;;
live | bulk)
  for name in "${!LANES[@]}" "${!SCRIPTS[@]}"; do
    live=""
    [[ " $(echo $LIVE_LANES) " == *" $name "* ]] && live=1
    if [[ $BOX_ROLE == live && -z $live || $BOX_ROLE == bulk && -n $live ]]; then
      unset "LANES[$name]" "SCRIPTS[$name]"
    fi
  done
  ;;
*)
  echo "unknown box role '$BOX_ROLE' (all, live, bulk or backup)" >&2
  exit 2
  ;;
esac

lane_loop() {
  local name=$1 cmd=$2 lane_env=${3:-} rc
  # A virtual-reference commit touches hundreds of arrays at once; 1024 descriptors is not
  # enough for HRRR's native-level files.
  ulimit -n 65536
  while true; do
    echo "=== $(date -u '+%F %T') $name start: $cmd"
    env $lane_env $PIXI run python $cmd
    rc=$?
    echo "=== $(date -u '+%F %T') $name exited $rc"
    if (( rc == 3 )); then
      sleep "$UNAVAILABLE_PAUSE"
    else
      sleep "$RETRY_PAUSE"
    fi
  done
}

# Start time of a process in clock ticks since boot (/proc/<pid>/stat field 22). Unlike
# wall-clock times it does not move when the system clock is stepped.
start_ticks() {
  local pid=$1 stat
  stat=$(cat "/proc/$pid/stat" 2>/dev/null) || return 1
  stat=${stat##*) }  # the command name, in parentheses, may itself contain spaces
  awk '{print $20}' <<< "$stat"
}

# Record a lane just started as PID $2. The start ticks are written (atomically) before
# the pidfile, so a reader never pairs the new PID with an old start. A process that has
# already gone gets "none", which never matches, rather than falling back to the age check.
record_lane() {
  local name=$1 pid=$2 ticks
  ticks=$(start_ticks "$pid") || ticks=none
  echo "$ticks" > "$LOGS/$name.start.tmp" && mv "$LOGS/$name.start.tmp" "$LOGS/$name.start"
  echo "$pid" > "$LOGS/$name.pid"
}

running() {
  local name=$1 pidfile=$LOGS/$1.pid pid ticks age
  [[ -f $pidfile ]] || return 1
  pid=$(cat "$pidfile")
  kill -0 "$pid" 2>/dev/null || return 1
  # A pidfile outlives its lane (a paused lane keeps it) and the kernel reuses PIDs: on
  # 2026-11-02 guard took a reused PID for the paused himawari_1000m_0 and killed that
  # process group as a "stalled" lane. The PID counts only while it is the process that
  # was started: same start ticks as recorded at launch.
  if [[ -f $LOGS/$name.start ]]; then
    ticks=$(start_ticks "$pid") || return 1
    [[ $ticks == "$(cat "$LOGS/$name.start")" ]]
    return
  fi
  # Lanes launched before .start files existed: a process that started more than a minute
  # after its pidfile was written is not the lane.
  age=$(ps -o etimes= -p "$pid" 2>/dev/null) || return 1
  (( $(date +%s) - age <= $(stat -c %Y "$pidfile") + 60 ))
}

# PIDs of the Python processes in a running lane's process group, one per line.
lane_pythons() {
  pgrep -g "$(cat "$LOGS/$1.pid")" -f '^[^ ]*/bin/python[0-9.]* '
}

# True while any store of the noon catch-up still holds its lock.
noon_running() {
  local store
  for store in $NOON_STORES; do
    flock -n "$LOGS/noon_$store.lock" true || return 0
  done
  return 1
}

case "${1:-status}" in
names)
  # Every lane and noon store any host can run, whatever this one's role.
  echo "$ALL_NAMES"
  ;;
start)
  if [[ $BOX_ROLE == backup && ! -f $BACKUP_ON ]]; then
    echo "start: the backup is off (./_backfill_backup.sh on)" >&2
    exit 0
  fi
  # cron and guard both run start: one at a time, so a lane is never checked and launched
  # twice at once. Lanes are started with fd 9 closed, so they do not hold the lock.
  exec 9> "$LOGS/.start.lock"
  flock 9
  for name in "${!LANES[@]}"; do
    if running "$name"; then
      echo "$name already running"
      continue
    fi
    [[ -f $LOGS/$name.paused ]] && continue
    # setsid: the loop leads its own process group, so stop can take down the python too.
    setsid bash -c "$(declare -f lane_loop); PIXI=$PIXI RETRY_PAUSE=$RETRY_PAUSE UNAVAILABLE_PAUSE=$UNAVAILABLE_PAUSE lane_loop $name '${LANES[$name]}' '$ARENA_ENV ${LANE_ENV[$name]:-}'" \
      >> "$LOGS/$name.log" 2>&1 < /dev/null 9>&- &
    record_lane "$name" $!
    echo "started $name"
  done
  for name in "${!SCRIPTS[@]}"; do
    if running "$name"; then
      echo "$name already running"
      continue
    fi
    # Paused by guard, which resumes it when memory allows; a .paused file starting with
    # "manual" is left alone by guard (rm it to let the lane start again).
    [[ -f $LOGS/$name.paused ]] && continue
    env $ARENA_ENV PIXI=$PIXI setsid ./"${SCRIPTS[$name]}" >> "$LOGS/$name.log" 2>&1 < /dev/null 9>&- &
    record_lane "$name" $!
    echo "started $name"
  done
  ;;
stop)
  shift
  # Named lanes only, or every lane with no names. A name that is not a lane stops nothing,
  # so a typo cannot fall through to "every lane".
  if (( $# )); then
    for name in "$@"; do
      if [[ ! -v LANES[$name] && ! -v SCRIPTS[$name] ]]; then
        echo "no lane named $name; nothing stopped" >&2
        exit 2
      fi
    done
    names=("$@")
  else
    names=("${!LANES[@]}" "${!SCRIPTS[@]}")
  fi
  for name in "${names[@]}"; do
    if running "$name"; then
      kill -- -"$(cat "$LOGS/$name.pid")" 2>/dev/null && echo "stopped $name"
    fi
    rm -f "$LOGS/$name.pid" "$LOGS/$name.start"
  done
  ;;
status)
  for name in $(printf '%s\n' "${!LANES[@]}" "${!SCRIPTS[@]}" | sort); do
    state=stopped; running "$name" && state=running
    [[ -f $LOGS/$name.paused ]] && state=paused
    last=$(grep -E '^\[|pass|exited|caught up|FAILED' "$LOGS/$name.log" 2>/dev/null | tail -1 | cut -c1-110)
    printf '%-50s %-8s %s\n' "$name" "$state" "$last"
  done
  ;;
guard)
  # Run from cron every 10 minutes; see GUARD_*. After pausing a lane, whatever was killed
  # is restarted straight away. Memory kills of anything but Himawari are
  # counted per log (OOM killer, a lane exiting 137, MemoryLimitExceeded, which is logged
  # without a timestamp) against the counts the previous run saw.
  state=$LOGS/.guard
  mkdir -p "$state"
  # Lanes known to creep up in memory, restarted before they crowd anything else out.
  # Measured over the lane's process group, so lanes run as `python -m ...` (SCRIPTS) are
  # covered as well as `_backfill_lanes.py` ones. Only the Python processes are killed: the
  # lane loop stays and starts the next one straight away.
  for entry in $GUARD_LEAKY; do
    name=${entry%%:*}
    cap=$GUARD_LEAKY_GB
    [[ $entry == *:* ]] && cap=${entry#*:}
    running "$name" || continue
    pids=$(lane_pythons "$name")
    [[ -n $pids ]] || continue
    rss=$(ps -o rss= -p "${pids//$'\n'/,}" | awk '{s += $1} END {print int(s / 1048576)}')
    (( ${rss:-0} > cap )) || continue
    if [[ -n ${GUARD_DRY_RUN:-} ]]; then
      echo "would restart $name (${rss} GB)"
      continue
    fi
    kill $pids 2>/dev/null \
      && echo "$(date -u '+%F %T') restarted $name to release memory (${rss} GB)"
  done
  # Hung lanes: alive but silent for longer than they ever wait between passes.
  now=$(date -u +%s)
  for name in "${!LANES[@]}" "${!SCRIPTS[@]}"; do
    running "$name" || continue
    log=$LOGS/$name.log
    [[ -f $log ]] || continue
    cmd="${LANES[$name]:-${SCRIPTS[$name]:-}}"
    pause=$(grep -oE -- '--(pause|period) [0-9]+' <<< "$cmd" | awk '{print $2}')
    pause=${pause:-${SCRIPT_PAUSE[$name]:-1800}}
    last=$(grep -E '^=== ' "$log" | tail -1)
    # A lane waiting out an unavailable source (exit 3) sleeps a day on purpose.
    [[ $last == *"exited 3"* ]] && pause=$(( pause > UNAVAILABLE_PAUSE ? pause : UNAVAILABLE_PAUSE ))
    age=$(( now - $(stat -c %Y "$log") ))
    (( age > pause + GUARD_STALL_MINUTES * 60 )) || continue
    if [[ -n ${GUARD_DRY_RUN:-} ]]; then
      echo "would restart stalled $name (silent $((age / 60)) min)"
      continue
    fi
    kill -- -"$(cat "$LOGS/$name.pid")" 2>/dev/null
    rm -f "$LOGS/$name.pid" "$LOGS/$name.start"
    echo "$(date -u '+%F %T') restarted stalled $name (log silent $((age / 60)) min)"
    restart_stalled=1
  done
  [[ -n ${restart_stalled:-} ]] && "$0" start > /dev/null
  # Scratch left by killed processes: planetary-datasets-* temp directories no process
  # holds open and nothing has touched for GUARD_TMP_STALE_MINUTES.
  inuse=$(sudo -n ls -l /proc/[0-9]*/fd /proc/[0-9]*/cwd 2>/dev/null \
    | grep -oE '/tmp/(planetary-datasets-[A-Za-z0-9_]+|planetary-datasets/[A-Za-z0-9_.-]+|mtg-irs-[A-Za-z0-9_-]+)' \
    | sort -u)
  # Also the providers' scratch_dir (/tmp/planetary-datasets/<name>-*, e.g. a killed SILAM
  # catch-up's downloads) and MTG IRS prefetch directories left by a restarted lane.
  for dir in /tmp/planetary-datasets-* /tmp/planetary-datasets/*/ /tmp/mtg-irs-*; do
    dir=${dir%/}
    [[ -d $dir ]] || continue
    # MARS stages its retrievals here and sits idle for hours waiting on ECMWF; it is
    # never abandoned scratch, and losing it mid-ingest costs a retrieval.
    [[ $(basename "$dir") == mars_staging ]] && continue
    grep -qx "$dir" <<< "$inuse" && continue
    if [[ -f $dir/.pid ]]; then
      # The owner recorded itself (EarthCARE, PACE): gone the moment it is.
      kill -0 "$(cat "$dir/.pid")" 2> /dev/null && continue
      [[ -n ${GUARD_DRY_RUN:-} ]] && { echo "would remove orphaned scratch $dir"; continue; }
      rm -rf "$dir" && echo "$(date -u '+%F %T') removed orphaned scratch $dir"
      continue
    fi
    [[ -n $(find "$dir" -maxdepth 0 -mmin +"$GUARD_TMP_STALE_MINUTES") ]] || continue
    [[ -n $(find "$dir" -mmin -"$GUARD_TMP_STALE_MINUTES" -print -quit) ]] && continue
    [[ -n ${GUARD_DRY_RUN:-} ]] && { echo "would remove stale scratch $dir"; continue; }
    rm -rf "$dir" && echo "$(date -u '+%F %T') removed stale scratch $dir"
  done
  # WIS2 satellite spools (data/wis2_satellite_spool/<pid>-*) are removed by the archiver
  # when a window finishes; one whose process was killed is a few hundred GB left behind.
  for dir in data/wis2_satellite_spool/*/; do
    dir=${dir%/}
    [[ -d $dir ]] || continue
    owner=$(basename "$dir"); owner=${owner%%-*}
    [[ $owner =~ ^[0-9]+$ ]] || continue
    kill -0 "$owner" 2> /dev/null && continue
    [[ -n $(find "$dir" -mmin -"$GUARD_TMP_STALE_MINUTES" -print -quit) ]] && continue
    [[ -n ${GUARD_DRY_RUN:-} ]] && { echo "would remove orphaned spool $dir"; continue; }
    rm -rf "$dir" && echo "$(date -u '+%F %T') removed orphaned spool $dir"
  done
  available=$(awk '/MemAvailable/ {print int($2 / 1048576)}' /proc/meminfo)
  reasons=()
  killed=()
  (( available < GUARD_MIN_AVAILABLE_GB )) && reasons+=("only ${available} GB available")
  oom=$(sudo -n journalctl -k --since "-10 min" -o cat 2>/dev/null \
    | grep -oE 'Killed process [0-9]+ \([^)]+\)' | grep -v 'sat-consumer' | head -3 | tr '\n' ' ')
  # The OOM killer's victim is only named by PID, so the noon catch-up is relaunched when
  # it is still running (a sibling store may have been the victim), never at night when a
  # relaunch would add a ~200 GB catch-up to a box already out of memory.
  [[ -n $oom ]] && reasons+=("OOM killer: $oom") && noon_running && killed+=(noon)
  for log in "$LOGS"/*.log; do
    name=$(basename "$log" .log)
    [[ $name == himawari_* || $name == guard ]] && continue
    count=$(grep -cE 'exited 137|MemoryLimitExceeded:' "$log")
    previous=$(cat "$state/$name.count" 2>/dev/null || echo "$count")
    echo "$count" > "$state/$name.count"
    if (( count > previous )); then
      reasons+=("$name: $((count - previous)) memory kill(s)")
      [[ $name == noon_* ]] && killed+=(noon) || killed+=("$name")
    fi
  done
  if (( ${#reasons[@]} )); then
    date -u +%s > "$state/last_pressure"
    [[ -n ${GUARD_DRY_RUN:-} ]] && { echo "would pause (${available} GB): ${reasons[*]}"; exit 0; }
    paused=""
    for name in $GUARD_PAUSE_ORDER; do
      [[ -f $LOGS/$name.paused ]] && continue
      running "$name" || continue
      echo "$(date -u '+%F %T') ${reasons[*]}" > "$LOGS/$name.paused"
      kill -- -"$(cat "$LOGS/$name.pid")" 2>/dev/null
      echo "$(date -u '+%F %T') paused $name (${available} GB available): ${reasons[*]}"
      paused=$name
      break
    done
    [[ -z $paused ]] && echo "$(date -u '+%F %T') memory short, nothing left to pause: ${reasons[*]}"
    # Then restart what was killed now, rather than leaving it for its retry pause, its
    # next pass or the next noon. The noon catch-up is simply run again: each store's lock
    # leaves any still running alone.
    for name in $(printf '%s\n' "${killed[@]}" | sort -u); do
      if [[ $name == noon ]]; then
        setsid "$0" noon < /dev/null > /dev/null 2>&1 &
        echo "$(date -u '+%F %T') relaunched the noon catch-up"
      elif [[ -n ${LANES[$name]:-}${SCRIPTS[$name]:-} ]]; then
        running "$name" && kill -- -"$(cat "$LOGS/$name.pid")" 2>/dev/null
        rm -f "$LOGS/$name.pid" "$LOGS/$name.start"
        echo "$(date -u '+%F %T') restarting $name"
      fi
    done
    (( ${#killed[@]} )) && "$0" start > /dev/null
    exit 0
  fi
  last=$(cat "$state/last_pressure" 2>/dev/null || echo 0)
  (( available >= GUARD_RESUME_AVAILABLE_GB )) || exit 0
  (( $(date -u +%s) - last >= GUARD_QUIET_MINUTES * 60 )) || exit 0
  # Noon's lanes come last, so they resume even if GUARD_PAUSE_ORDER is overridden without them.
  for name in $(echo $GUARD_PAUSE_ORDER | tr ' ' '\n' | tac) $NOON_MAKE_ROOM; do
    [[ -f $LOGS/$name.paused ]] || continue
    # Paused by hand, or waiting for its turn in the rotation: not guard's to resume.
    grep -qE '^(manual|rotate)' "$LOGS/$name.paused" && continue
    [[ -n ${GUARD_DRY_RUN:-} ]] && { echo "would resume $name (${available} GB)"; exit 0; }
    rm -f "$LOGS/$name.paused"
    "$0" start > /dev/null
    echo "$(date -u '+%F %T') resumed $name (${available} GB available)"
    exit 0
  done
  ;;
noon)
  if [[ $BOX_ROLE == bulk ]]; then
    echo "noon: the catch-up runs on the live box" >&2
    exit 0
  fi
  if [[ $BOX_ROLE == backup && ! -f $BACKUP_ON ]]; then
    echo "noon: the backup is off (./_backfill_backup.sh on)" >&2
    exit 0
  fi
  # One catch-up loop at a time, so NOON_PARALLEL holds. guard relaunches noon after an OOM
  # kill while the first loop is still going; on 2026-11-26 the two loops ran six stores at
  # once and the second kill followed. The relaunch waits here, then retries what was killed.
  exec 7> "$LOGS/noon.lock"
  flock 7
  # The eleven catch-ups start together and peak at ~200 GB (DMI model levels alone budget
  # ~130 GB), which drove the OOM killer every noon. Make room first: pause the extra
  # Himawari lanes and mtg_1000m now; guard resumes them one by one once memory recovers.
  for name in $NOON_MAKE_ROOM; do
    [[ -f $LOGS/$name.paused ]] && continue
    running "$name" || continue
    echo "noon: $(date -u '+%F %T') paused for the noon catch-up" > "$LOGS/$name.paused"
    # Count it as memory pressure, so guard waits out its quiet hour before resuming any.
    mkdir -p "$LOGS/.guard" && date -u +%s > "$LOGS/.guard/last_pressure"
    kill -- -"$(cat "$LOGS/$name.pid")" 2>/dev/null
    echo "$(date -u '+%F %T') paused $name for the noon catch-up" >> "$LOGS/guard.log"
  done
  # One flock per store: a store still catching up at the next noon is left to finish.
  for store in $NOON_STORES; do
    gated=
    while :; do
      if (( NOON_PARALLEL > 0 )); then
        while (( $(jobs -rp | wc -l) >= NOON_PARALLEL )); do wait -n; done
      fi
      (( NOON_MIN_AVAILABLE_GB > 0 )) && [[ -n $(jobs -rp) ]] || break
      available=$(awk '/MemAvailable/ {print int($2 / 1048576)}' "$MEMINFO")
      (( available >= NOON_MIN_AVAILABLE_GB )) && break
      [[ -n $gated ]] || echo "noon: $(date -u '+%F %T') $store waits for" \
        "${NOON_MIN_AVAILABLE_GB} GB available (${available} GB)"
      gated=1
      # A store finishing frees a slot and its memory; either way the loop checks again.
      sleep "$NOON_MEMORY_POLL"
    done
    # The backup may have been switched off while this loop waited for noon.lock or a slot.
    if [[ $BOX_ROLE == backup && ! -f $BACKUP_ON ]]; then
      echo "noon: the backup is off; not starting $store" >&2
      break
    fi
    flock -n "$LOGS/noon_$store.lock" timeout "$NOON_TIMEOUT" \
      env $ARENA_ENV $PIXI run python one_offs/silam_harmonie_catchup.py "=$store" \
      >> "$LOGS/noon_$store.log" 2>&1 7>&- &
  done
  wait
  ;;
rotate)
  # Run from cron every 10 minutes; see ROTATE_*. A lane waiting its turn has a .paused file
  # starting "rotate"; one paused by guard or by hand is neither running nor waiting.
  (( ROTATE_SLOTS > 0 )) || exit 0
  state=$LOGS/.rotate
  mkdir -p "$state"
  exec 8> "$state/.lock"
  flock -n 8 || exit 0
  now=$(date -u +%s)
  lanes=()
  for name in $ROTATE_LANES; do
    [[ -n ${LANES[$name]:-}${SCRIPTS[$name]:-} ]] && lanes+=("$name")
  done
  (( ROTATE_MAX_SLOTS >= ROTATE_SLOTS )) || ROTATE_MAX_SLOTS=$ROTATE_SLOTS
  # End the turns that are over, and any beyond the slots (rotation just switched on).
  active=()
  for name in "${lanes[@]}"; do
    [[ -f $LOGS/$name.paused ]] && continue
    since=$(cat "$state/$name.since" 2>/dev/null || echo "")
    if (( ${#active[@]} < ROTATE_MAX_SLOTS )) && [[ -z $since ]]; then
      # Running when rotation was switched on: its turn starts now, and the line continues
      # after it.
      echo "$now" > "$state/$name.since"
      echo "$name" > "$state/last"
      active+=("$name")
      continue
    fi
    if (( ${#active[@]} < ROTATE_MAX_SLOTS && now - ${since:-0} < ROTATE_HOURS * 3600 )); then
      active+=("$name")
      continue
    fi
    echo "rotate: $(date -u '+%F %T') waiting for its turn" > "$LOGS/$name.paused"
    running "$name" && kill -- -"$(cat "$LOGS/$name.pid")" 2>/dev/null
    rm -f "$state/$name.since"
    echo "$(date -u '+%F %T') ended the turn of $name"
  done
  (( ${#active[@]} < ROTATE_MAX_SLOTS )) || exit 0
  available=$(awk '/MemAvailable/ {print int($2 / 1048576)}' /proc/meminfo)
  if (( ${#active[@]} < ROTATE_SLOTS )); then
    if (( available < ROTATE_MIN_AVAILABLE_GB )); then
      echo "$(date -u '+%F %T') ${#active[@]}/$ROTATE_SLOTS turns, waiting: ${available} GB available"
      exit 0
    fi
  else
    # An extra turn: only with memory to spare, and never while guard is holding a lane
    # back or has just had to.
    (( available >= ROTATE_EXTRA_AVAILABLE_GB )) || exit 0
    pressure=$(cat "$LOGS/.guard/last_pressure" 2>/dev/null || echo 0)
    (( now - pressure >= GUARD_QUIET_MINUTES * 60 )) || exit 0
    for paused in "$LOGS"/*.paused; do
      [[ -f $paused ]] || continue
      grep -qE '^(manual|rotate)' "$paused" || exit 0
    done
  fi
  # The next one waiting, round-robin from the last to start, so each gets a turn.
  last=$(cat "$state/last" 2>/dev/null || echo "")
  order=()
  for i in "${!lanes[@]}"; do
    [[ ${lanes[$i]} == "$last" ]] && order=("${lanes[@]:i+1}" "${lanes[@]:0:i+1}")
  done
  (( ${#order[@]} )) || order=("${lanes[@]}")
  for name in "${order[@]}"; do
    grep -q '^rotate' "$LOGS/$name.paused" 2>/dev/null || continue
    rm -f "$LOGS/$name.paused"
    echo "$now" > "$state/$name.since"
    echo "$name" > "$state/last"
    # fd 8 closed: a lane started here would otherwise hold the rotate lock for its whole
    # life, and every later rotate would find it taken and do nothing (2026-11-23).
    "$0" start > /dev/null 8>&-
    echo "$(date -u '+%F %T') started the turn of $name ($(( ${#active[@]} + 1 )) turns," \
      "${available} GB available)"
    break
  done
  ;;
*)
  echo "usage: $0 start|stop|status|noon|guard|names|rotate" >&2
  exit 2
  ;;
esac

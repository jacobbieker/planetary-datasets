"""Run one store's backfill lane: fill it forward from a start point, then keep it current.

    python _backfill_lanes.py <lane> [--threads N] [--once]
    python _backfill_lanes.py --list

A lane is one store and one writer. Each pass works out what the store is missing between
the lane's start and the live edge (the present, less the hours the source needs to
publish) with a single store read, then writes those partitions oldest first. With
nothing left it sleeps and starts another pass, which picks up whatever has been published
since and retries anything that failed. ``--once`` stops after one pass.

Stops (exit 2) after :data:`CONSECUTIVE_FAILURE_LIMIT` failures in a row, which is what an
outage looks like rather than a bad partition; the wrapper in ``_backfill_box.sh`` waits
and restarts it, and the restart resumes because stored partitions are skipped.

The long-archive stores reuse the table in ``one_offs/silam_harmonie_catchup.py`` for their
providers, cadence and publication lag, and its Docker staging for OPERA; only their start
points differ, because a lane fills the whole archive rather than the last few weeks.

Run from the repository root so ``planetary_datasets`` resolves here rather than to an
editable install elsewhere; the resolved path is printed to prove it.
"""

import argparse
import os
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Callable

CONSECUTIVE_FAILURE_LIMIT = 20
EXIT_FAILURE_STREAK = 2
#: The source is not published yet (a provider's ``available()`` is False); the box
#: script tries again a day later.
EXIT_UNAVAILABLE = 3
PASS_PAUSE_SECONDS = 1800


@dataclass(frozen=True)
class Lane:
    """One store's lane.

    Attributes:
        provider: Builds the provider. Called once the thread caps are in place.
        start: First partition, ISO; or ``-<n>D`` for a window trailing the present, for
            sources that only keep the last few days.
        freq: Partition spacing.
        lag_hours: Hours a partition needs before the source has finished publishing it.
        opera: Stage each hour with the ``docker/earth2studio`` image before writing it.
        earth2studio: Stage each partition with the same image's earth2studio downloader;
            the provider is that dataset's publisher.
        recent_days: Write the partitions of the last this many days first, newest
            first, before the backlog: a long backfill then keeps the live edge current.
        end: Last partition, ISO, for a source that has ended (a finished mission).
    """

    provider: Callable[[], Any]
    start: str
    freq: str
    lag_hours: int = 0
    opera: bool = False
    earth2studio: bool = False
    recent_days: int = 0
    end: str | None = None


def _metoffice(name: str) -> Callable[[], Any]:
    def build():
        from planetary_datasets.providers.metoffice import PROVIDERS

        return PROVIDERS[name]()

    return build


def _uk_marine():
    from planetary_datasets.providers.observations.uk_marine import (
        UKMarineObservationsProvider,
    )

    return UKMarineObservationsProvider()


def _osmc_ragged():
    from planetary_datasets.providers.observations.osmc_ragged import OSMCRaggedProvider

    return OSMCRaggedProvider()


def _openaq():
    from planetary_datasets.providers.observations.openaq import OpenAQProvider

    return OpenAQProvider()


def _nest(name: str) -> Callable[[], Any]:
    def build():
        from planetary_datasets.providers.virtualized.noaa_nests import NestVirtualProvider

        return NestVirtualProvider(name)

    return build


def _hafs(name: str) -> Callable[[], Any]:
    def build():
        from planetary_datasets.providers.virtualized.hafs import HafsVirtualProvider

        return HafsVirtualProvider(name)

    return build


def _earth2studio(name: str) -> Callable[[], Any]:
    def build():
        from planetary_datasets.providers.earth2studio_obs import provider_for

        return provider_for(name)

    return build


class Earth2StudioStager:
    """Stages an earth2studio dataset's partitions with the downloader image, as Dagster does.

    Attributes:
        provider: The dataset's publisher, which knows where a staged partition lands.
        workers: Partitions staged concurrently, each in its own container.
    """

    #: Gives up on a partition that has not staged by then; the next pass retries it.
    timeout = 1800

    def __init__(self, provider, workers: int = 2):
        self.provider = provider
        self.workers = workers

    def stage(self, it, root) -> bool:
        """Stage one partition. True once its manifest is written.

        A partition staged by an earlier, interrupted run is used as it is.
        """
        import subprocess

        from planetary_datasets.providers.earth2studio_download import DEFAULT_TARGET

        provider = self.provider
        if provider.has_staged(it):
            return True
        container = f"e2s-{provider.name}-{it:%Y%m%d%H%M}-{os.getpid()}"
        command = [
            "docker",
            "run",
            "--rm",
            "--name",
            container,
            "--volume",
            f"{root}:{DEFAULT_TARGET}",
            "--memory",
            f"{provider.dataset.memory_gb + 4:g}g",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            os.environ.get("EARTH2STUDIO_IMAGE", "planetary-datasets/earth2studio:latest"),
            "obs",
            "--dataset",
            provider.name,
            "--time",
            it.strftime("%Y-%m-%dT%H:%M"),
            "--target",
            DEFAULT_TARGET,
        ]
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=self.timeout)
        except subprocess.TimeoutExpired:
            # Stopping the docker client leaves the container running; remove it too.
            subprocess.run(["docker", "rm", "-f", container], capture_output=True)
            print(f"WARNING {provider.name}: staging {it} took over {self.timeout}s", flush=True)
            return False
        if result.returncode != 0:
            tail = (result.stderr or result.stdout).strip().splitlines()[-3:]
            print(f"WARNING {provider.name}: staging {it} failed: {' | '.join(tail)}", flush=True)
            return False
        return provider.has_staged(it)


def recent_first(partitions: list, days: int) -> list:
    """The last ``days`` days' partitions newest first, then the rest oldest first."""
    import pandas as pd

    cutoff = pd.Timestamp.now(tz="UTC").tz_localize(None) - pd.Timedelta(days, "D")
    recent = sorted((it for it in partitions if it >= cutoff), reverse=True)
    return recent + [it for it in partitions if it < cutoff]


def unstored_partitions(provider, partitions) -> list:
    """The partitions none of whose frames is stored, from one read of the store's axis.

    For stores of sub-partition frames: the store holding the partition's first frame is
    not enough, since a partition upstream lacks that frame for would be written again
    every pass.
    """
    import pandas as pd

    from planetary_datasets.common.store import existing_times

    stored = pd.DatetimeIndex(existing_times(provider.get_icechunk_repo(), provider.append_dim))
    stored = stored.sort_values()
    keep = []
    for it in partitions:
        start, end = provider.window(it)
        if stored.searchsorted(start) == stored.searchsorted(end):
            keep.append(it)
    return keep


#: EarthCARE products per lane, grouped to roughly equal daily volume (L1 ~57 GB/day,
#: L2 ~37 GB/day in all).
EARTHCARE_LANES = {
    "atl_nom": ("ATL_NOM_1B",),
    "msi_nom": ("MSI_NOM_1B",),
    "msi_rgr": ("MSI_RGR_1C",),
    "cpr_aux": ("CPR_NOM_1B", "AUX_JSG_1D"),
    "acm": ("ACM_CAP_2B", "ACM_COM_2B"),
    "synergy": ("ACM_RT__2B", "ALL_3D__2B", "ALL_DF__2B", "AC__TC__2B"),
    "msi_l2": ("MSI_CM__2A", "MSI_COP_2A", "MSI_AOT_2A"),
    "atl_l2": (
        "ATL_EBD_2A",
        "ATL_AER_2A",
        "ATL_ICE_2A",
        "ATL_TC__2A",
        "ATL_ALD_2A",
        "ATL_CTH_2A",
        "ATL_FM__2A",
    ),
    "cpr_l2": ("CPR_CD__2A", "CPR_CLD_2A", "CPR_FMR_2A", "CPR_TC__2A", "AM__ACD_2B", "AM__CTH_2B"),
    "bbr": ("BBR_NOM_1B", "BBR_SNG_1B"),
    "flux": ("BMA_FLX_2B", "BM__RAD_2B"),
    "jaxa_l2": ("CPR_APC_2A", "AC__CLP_2B", "ATL_CLA_2A"),
}


#: The L1 lanes move ~57 GB a day between them and are download-bound at ~0.5 MB/s per
#: MAAP stream, so they run three times the streams of the L2 lanes. MAAP rate-limits the
#: box's address: at 48 and 16 (272 streams over nine lanes) it answered more 429s than
#: there were downloads (2026-11-19), and gave up on about half the frames after every
#: retry, so the lanes stay under about the 136 streams it was actually serving.
EARTHCARE_L1 = ("atl_nom", "msi_nom", "msi_rgr", "cpr_aux", "bbr")
EARTHCARE_L1_WORKERS = 24
EARTHCARE_L2_WORKERS = 8


def _ncep_upper_air():
    from planetary_datasets.providers.observations.ncep_prepbufr import NCEPUpperAirProvider

    # One cycle staged at a time: GDEX resets the box's connections under heavier load.
    return NCEPUpperAirProvider(prefetch_workers=1)


def _provider(module: str, cls: str, **kwargs) -> Callable[[], Any]:
    """A provider class from ``planetary_datasets.providers.<module>``, built lazily."""

    def build():
        import importlib

        found = importlib.import_module(f"planetary_datasets.providers.{module}")
        return getattr(found, cls)(**kwargs)

    return build


def _catchup(name: str) -> Callable[[], Any]:
    """A provider from the catch-up table, by store name."""

    def build():
        from one_offs.silam_harmonie_catchup import build_catchups

        for catchup in build_catchups():
            if catchup.name == name:
                return catchup.provider
        raise SystemExit(f"{name} is not in the catch-up table")

    return build


#: Met Office atmospheric starts are where each store stood when its lane was paused on
#: 2026-10-15 (see _backfill_queue.sh). Those stores are generational, so they keep walking
#: forward from there rather than reaching back. The ocean depth lane starts at the
#: six-month hole (Nov 2025 - Apr 2026) so one writer fills it and then carries on forward.
#: Everything else starts at its archive's first partition, as the Dagster partitions have it.
LANES: dict[str, Lane] = {
    "metoffice_global_deterministic_10km": Lane(
        _metoffice("metoffice_global_deterministic_10km"), "2025-01-14", "6h", 12
    ),
    "metoffice_global_deterministic_10km_6hourly_24hr": Lane(
        _metoffice("metoffice_global_deterministic_10km_6hourly_24hr"), "2025-02-12", "6h", 12
    ),
    "metoffice_uk_deterministic_2km": Lane(
        _metoffice("metoffice_uk_deterministic_2km"), "2025-04-27T09:00", "1h", 4
    ),
    "metoffice_global_wave": Lane(_metoffice("metoffice_global_wave"), "2025-04-09", "1D", 48),
    "metoffice_global_ocean_hourly": Lane(
        _metoffice("metoffice_global_ocean_hourly"), "2025-04-09", "1D", 48
    ),
    "metoffice_nws_wave": Lane(_metoffice("metoffice_nws_wave"), "2025-03-13", "1D", 48),
    "metoffice_nws_ocean_surface_hourly": Lane(
        _metoffice("metoffice_nws_ocean_surface_hourly"), "2025-03-13", "1D", 48
    ),
    "metoffice_nws_ocean_depth_hourly": Lane(
        _metoffice("metoffice_nws_ocean_depth_hourly"), "2025-10-25", "1D", 48
    ),
    # NCEP ADP upper air (GDEX d337000): aircraft to bkr/obs/ncep_amdar, sondes to
    # bkr/obs/ncep_adpupa. The full-aircraft 48 h files land ~58-70 h after the cycle.
    "ncep_upper_air": Lane(_ncep_upper_air, "1997-05-01T00:00", "6h", 72),
    # MRMS outside CONUS (CONUS is archived by dynamical.org). The stores already hold
    # 2020-10-14 to 2026-10-02; this fills the gap since Dagster stopped and keeps them
    # current, without the hour-by-hour completeness check over six years of archive.
    **{
        f"mrms_{region.lower()}": Lane(
            _provider("mrms", "MRMSProvider", region=region), "2026-09-25", "1h", 2
        )
        for region in ("ALASKA", "CARIB", "GUAM", "HAWAII")
    },
    # FMI has a complete 00Z run up within the day, and a part-published run is failed and
    # retried at the next pass, so a day's lag keeps the store a day behind rather than two.
    "silam_aerosol": Lane(_provider("silam", "SILAMAerosolProvider"), "2025-04-26", "1D", 24),
    # CAMS global composition fields no other store holds (bkr/cams/
    # cams_global_composition_extra.icechunk): three ADS requests a day, sent together. The
    # ADS keeps the last 30 days on disk and the rest on tape, so the recent days go first
    # (~30 min each) and the tape backlog follows; the 12Z run is in by ~22Z. From
    # 2019-07-09, the first 137-level forecast (one lowest model level throughout, nitrate
    # and ammonium served): ~5.4 GB a day stored, ~2 TB a year. 2015-01-01 is where the
    # ADS starts, should the earlier years be wanted.
    "cams_composition_extra": Lane(
        _provider("cams_composition_extra", "CAMSCompositionExtraProvider"),
        "2019-07-09",
        "1D",
        30,
        recent_days=30,
    ),
    # The same species on all 137 model levels (bkr/cams/
    # cams_global_composition_extra_ml.icechunk): four ADS requests a day, two at a time,
    # its own budget so it never holds the lane above back. The last 30 days only (the
    # ADS's disk-resident window) until the history's cost is agreed; "2019-07-09" then.
    "cams_composition_extra_ml": Lane(
        _provider("cams_composition_extra_ml", "CAMSCompositionExtraMLProvider"),
        "-30D",
        "1D",
        30,
    ),
    # From 2024 only: from 2008 it ran at ~16 min per 4 h window, over a year of backfill.
    "metop_avhrr": Lane(
        _provider("polar", "MetopAvhrrProvider"), "2024-01-01", "4h", 6, recent_days=7
    ),
    # From 2024, like AVHRR: from 2008 it was 163k hourly partitions, years of backfill.
    "metop_gome": Lane(
        _provider("polar", "MetopGomeProvider"), "2024-01-01", "1h", 6, recent_days=7
    ),
    # Nordic composite reflectivity (bkr/precipradar/norway_radar): the gap since it
    # stopped on 2026-09-29, then kept current. thredds.met.no blocks parallel downloads,
    # so one partition at a time; the 2020 backfill this lane once ran stays off.
    "nordic_radar": Lane(
        _provider("meps", "NordicReflectivityProvider"), "2026-09-28", "1D", 48, recent_days=7
    ),
    # Met Office UK composite rain radar, from just before it stopped on 2026-10-15.
    "uk_radar": Lane(_provider("radar", "UKRadarProvider"), "2026-10-13", "1h", 2),
    # JPSS products NOAA deletes ~90 days after publication (VIIRS M-band SDR, ATMS snowfall
    # rate, MiRS imaging/sounding): a trailing window inside the retention, oldest first.
    # One lane per product, each the only writer of its group of bkr/polar/jpss.icechunk
    # and writing all three spacecraft; the lanes share the repository and rebase past
    # each other's commits.
    **{
        lane: Lane(_provider("polar", cls), "-90D", "1h", 3)
        for lane, cls in (
            ("jpss_viirs_mband", "JpssViirsMbandProvider"),
            ("jpss_atms_sfr", "JpssAtmsSfrProvider"),
            ("jpss_mirs_img", "JpssMirsImgProvider"),
            ("jpss_mirs_snd", "JpssMirsSndProvider"),
        )
    },
    # AMPS (WRF24, from 2017-10-10T12; DRAKE and NZ from 2020-08-08), first 48 h of each
    # 00/12 UTC run, to bkr/dmi/amps_<domain>. GDEX archives a run within about a day. The
    # nests d3, d5 and d6 start from 2024 by request; from 2017 they were years of backfill.
    **{
        f"amps_{domain}": Lane(
            _provider("amps", "AMPSProvider", domain=domain),
            {
                "drake": "2020-08-08",
                "nz": "2020-08-08",
                "d3": "2024-01-01",
                "d5": "2024-01-01",
                "d6": "2024-01-01",
            }.get(domain, "2017-10-10T12:00"),
            "12h",
            36,
        )
        for domain in ("d1", "d2", "d3", "d5", "d6", "drake", "nz")
    },
    # A rolling ten-day bucket: anything older has already gone.
    "uk_marine": Lane(_uk_marine, "-10D", "1h", 2),
    # EarthCARE, every validated L1 and L2 product, into one store. The products are split
    # over lanes of roughly equal volume, each writing only its own products' variables;
    # the store takes their commits side by side. A day's frames are all published within
    # about two days, so the last week is written first.
    **{
        f"earthcare_{group}": Lane(
            _provider(
                "polar.earthcare",
                "EarthCAREProvider",
                products=codes,
                download_workers=(
                    EARTHCARE_L1_WORKERS if group in EARTHCARE_L1 else EARTHCARE_L2_WORKERS
                ),
            ),
            "2024-08-11",
            "1D",
            0,
            recent_days=7,
        )
        for group, codes in EARTHCARE_LANES.items()
    },
    # PACE SPEXone and HARP2 aerosol and cloud retrievals, copied into one store. They
    # are published about two months late, so the last 90 days go first.
    "pace_l2": Lane(
        _provider(
            "polar.pace",
            "PaceL2Provider",
            products=("spexone_rtap_land", "spexone_rtap_ocean", "harp2_cloud_gpc"),
        ),
        "2024-02-23",
        "1D",
        0,
        recent_days=90,
    ),
    "pace_l2_mapol": Lane(
        _provider("polar.pace", "PaceL2Provider", products=("spexone_mapol_ocean",)),
        "2024-02-23",
        "1D",
        0,
        recent_days=90,
    ),
    # Copernicus Sentinel-4 L2 from the EUMETSAT Data Store, a group per product in
    # bkr/geo/sentinel4_l2.icechunk. Collections are found by title once published; until
    # then the lane exits 3 and the box retries daily.
    "sentinel4_l2": Lane(
        _provider("eumetsat.sentinel4", "Sentinel4Provider", download_workers=4),
        "2025-10-08",
        "1D",
        0,
        recent_days=14,
    ),
    # Aeolus (2018-09 to 2023-07) from VirES, one lane per level into bkr/polar/aeolus.
    **{
        f"aeolus_{level}": Lane(
            _provider("polar.aeolus", "AeolusProvider", levels=(level,), workers=16),
            "2018-09-03",
            "1D",
            0,
            end="2023-07-05",
        )
        for level in ("l1b", "l2a", "l2b", "l2c")
    },
    # NASA TEMPO L3 cloud (CLDO4) and aerosol (O3TOT's UV aerosol index) scans, one lane
    # per group of bkr/geo/tempo.icechunk. Published within a day; the last week first.
    **{
        f"tempo_{group}": Lane(
            _provider("tempo", "TempoL3Provider", products=(group,)),
            "2023-08-02",
            "1D",
            12,
            recent_days=7,
        )
        for group in ("cloud_l3", "aerosol_l3")
    },
    # SPEXone L1C, copied into the same store (its two-row chunks are too fine to
    # reference). L1 granules are published within days.
    "pace_l1c": Lane(
        _provider("polar.pace", "PaceL2Provider", products=("spexone_l1c",)),
        "2024-02-23",
        "1D",
        0,
        recent_days=7,
    ),
    # References to HARP2 L1C/L1B, SPEXone L1B and HARP2 MAPOL in OB.DAAC's bucket, one
    # lane per product, sharing bkr/polar/pace_virtual.icechunk.
    **{
        f"pace_virtual_{prefix}": Lane(
            _provider("polar.pace_virtual", "PaceVirtualProvider", products=(prefix,)),
            "2024-02-23",
            "1D",
            0,
            recent_days=90 if "mapol" in prefix else 7,
        )
        for prefix in (
            "harp2_l1c",
            "harp2_l1b",
            "spexone_l1b",
            "harp2_mapol_land",
            "harp2_mapol_ocean",
        )
    },
    # JPSS ATMS SDR, every satellite, into the atms group of bkr/polar/jpss.icechunk (NOAA
    # keeps the SDRs). The group starts empty; the old jpss_atms.icechunk store (2022-11 to
    # 2025-09) is left as it is. Newest week first, then forward from 2025-08.
    "jpss_atms": Lane(_provider("polar", "JpssAtmsProvider"), "2025-08-01", "1h", 3, recent_days=7),
    # GOES-East GLM 0.1 degree lightning density, staged by the earth2studio image like
    # the Dagster asset, which had only just started the store when it stopped on
    # 2026-10-02. Five-minute frames, an hour per partition.
    # West never had a store; it starts alongside East.
    **{
        f"goes_glm_grid_{slot}": Lane(
            _earth2studio(f"goes_glm_grid_{slot}"), "2026-09-25", "1h", 2, earth2studio=True
        )
        for slot in ("east", "west")
    },
    # DWD ICON-D2-RUC, one store per output cadence, read from the local first-hour mirror
    # that the icon_d2_ruc_mirror lane keeps (DWD keeps about a day). Both run every two
    # hours, so a run can reach the mirror ~3 h after it starts; five hours behind, every
    # field of a run has been mirrored before the run is written.
    **{
        f"icon_d2_ruc_{timescale}": Lane(
            _provider("icon", "ICOND2RUCProvider", timescale=timescale), "-2D", "1h", 5
        )
        for timescale in ("60min", "15min", "5min")
    },
    # NOAA OSMC / AOML marine observations, ragged: osmc_all plus one store per platform
    # type. Daily; a day is written 36 h after it starts, so late GTS reports have arrived.
    "osmc_ragged": Lane(_osmc_ragged, "2012-01-01", "1D", 36),
    # A day's files are exported four days on; the provider waits five (SETTLE_DAYS).
    "openaq": Lane(_openaq, "2006-11-13", "1D", 120),
    # Virtual references to the NOAA HRRR Alaska and NAM Hawaii nests (gribberish). A run
    # is taken once every step is published: ~2 h for HRRR's 48 h runs, ~3 h for NAM's.
    "hrrr_alaska_sfc": Lane(_nest("hrrr_alaska_sfc"), "2018-07-11T18:00", "3h", 4),
    "hrrr_alaska_prs": Lane(_nest("hrrr_alaska_prs"), "2018-07-11T18:00", "3h", 4),
    "hrrr_alaska_nat": Lane(_nest("hrrr_alaska_nat"), "2018-07-11T18:00", "3h", 4),
    "nam_hawaii": Lane(_nest("nam_hawaii"), "2021-09-16", "6h", 5),
    # Virtual references to HAFS-A / HAFS-B, one storm-run per row. A partition is a cycle
    # (every storm in it); the last step lands ~6.3 h after the cycle.
    **{
        f"hafs_{v}_{d}": Lane(_hafs(f"hafs_{v}_{d}"), "2023-06-19T18:00", "6h", 7)
        for v in ("a", "b")
        for d in ("storm", "parent")
    },
    "geos_v2": Lane(_catchup("geos_v2"), "2026-01-01", "15min", 30),
    "ifs_analysis": Lane(_catchup("ifs_analysis"), "2016-01-01", "1D", 48),
    "opera_rainfall": Lane(
        _catchup("opera_rainfall"), "2018-01-01", "1h", 2, opera=True, recent_days=7
    ),
    "opera_dbz": Lane(_catchup("opera_dbz"), "2025-01-01", "1h", 2, opera=True),
    "metop_sg_mws": Lane(_catchup("metop_sg_mws"), "2026-06-11", "1D", 48),
    "metop_sg_ro": Lane(_catchup("metop_sg_ro"), "2026-02-26", "1h", 6, recent_days=7),
    "metop_sg_metimage": Lane(
        _catchup("metop_sg_metimage"), "2026-08-27", "10min", 6, recent_days=7
    ),
}


def configure_threads(threads: int) -> None:
    """Cap the pools that would otherwise size themselves from the core count."""
    for variable in (
        "OMP_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
        "MKL_NUM_THREADS",
        "NUMEXPR_NUM_THREADS",
        "VECLIB_MAXIMUM_THREADS",
    ):
        os.environ[variable] = str(threads)


def window(lane: Lane):
    """This pass's partitions, oldest first."""
    import pandas as pd

    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    end = (now - pd.Timedelta(lane.lag_hours, "h")).floor(lane.freq)
    if lane.end is not None:
        end = min(end, pd.Timestamp(lane.end))
    if lane.start.startswith("-"):
        start = (now - pd.Timedelta(lane.start[1:])).floor(lane.freq)
    else:
        start = pd.Timestamp(lane.start)
    return pd.date_range(start, end, freq=lane.freq)


#: Replaces the lane during its pause: sleeps (saying so hourly, for the box's stall
#: guard), then starts the lane again. It first closes every descriptor but stdio: those
#: the C libraries opened (HDF5, netCDF, eccodes) survive exec, and with nothing left to
#: close them each pass added more. On 2026-11-20 seven lanes held 1 TB of deleted
#: temporary files open this way, the Met Office NWS wave lane 640 GB of it.
_SLEEPER = """
import os, sys, time
os.closerange(3, os.sysconf("SC_OPEN_MAX"))
left = float(sys.argv[1])
while left > 0:
    step = min(left, 3600)
    time.sleep(step)
    left -= step
    if left > 0:
        print(f"paused, {left / 3600:.1f} h to the next pass", flush=True)
os.execv(sys.argv[2], sys.argv[2:])
"""


#: A lane with a recent window plans its pass again after this long, so the newest
#: partitions are written within hours rather than after a weeks-long backlog pass.
REPLAN_SECONDS = 3 * 3600


def should_replan(lane: "Lane", began: float, planned_until, now: float | None = None) -> bool:
    """Whether a pass of ``lane`` begun at ``began`` should stop and be planned again.

    Only lanes with a recent window, only after :data:`REPLAN_SECONDS`, and only once a
    partition has come due that the pass did not plan for: re-planning sooner would send
    a slow lane back over recent days it is already retrying and starve its backlog.
    """
    if not lane.recent_days or planned_until is None:
        return False
    if ((time.time() if now is None else now) - began) <= REPLAN_SECONDS:
        return False
    due = window(lane)
    return len(due) > 0 and due[-1] > planned_until


def pause_lightly(seconds: float, argv: list[str] | None = None) -> None:
    """Wait ``seconds`` before the next pass without holding this pass's memory.

    A Python process keeps the memory a pass grew to while it sleeps, and a caught-up lane
    sleeps most of the time: the HAFS lanes held 16-18 GB each doing nothing. The process
    is replaced (same PID, so the box's pid files still apply) by a small sleeper that
    starts the lane afresh when the pause is over. Does not return.
    """
    argv = [sys.executable, *(sys.argv if argv is None else argv)]
    sys.stdout.flush()
    sys.stderr.flush()
    os.execv(sys.executable, [sys.executable, "-c", _SLEEPER, str(seconds), *argv])


def main(argv) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("lane", nargs="?")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--once", action="store_true", help="one pass, then exit")
    parser.add_argument(
        "--pause",
        type=int,
        default=PASS_PAUSE_SECONDS,
        help="seconds between passes once caught up",
    )
    args = parser.parse_args(argv)
    if args.list or not args.lane:
        print("\n".join(LANES))
        return 0
    lane = LANES[args.lane]
    configure_threads(args.threads)

    import dask
    import pandas as pd

    import planetary_datasets
    from planetary_datasets.common.known_bad import known_bad
    from planetary_datasets.memory import release_freed_memory

    dask.config.set(scheduler="threads", num_workers=args.threads)
    provider = lane.provider()
    if hasattr(provider, "available") and not provider.available():
        print(f"{args.lane}: nothing published yet; trying again later", flush=True)
        return EXIT_UNAVAILABLE
    stager = None
    if lane.opera:
        from one_offs.silam_harmonie_catchup import OperaCatchUp

        stager = OperaCatchUp(provider, days=0, freq=lane.freq)
    elif lane.earth2studio:
        stager = Earth2StudioStager(provider)

    print(f"package : {planetary_datasets.__file__}", flush=True)
    print(f"lane    : {args.lane} ({type(provider).__name__})", flush=True)
    print(f"store   : {provider.store_path}", flush=True)
    print(f"start   : {lane.start}, every {lane.freq}, {lane.lag_hours} h behind", flush=True)

    consecutive = 0
    while True:
        began = time.time()
        hours = window(lane)
        planned_until = hours[-1] if len(hours) else None
        todo = list(provider.missing_timesteps(hours)) if len(hours) else []
        if lane.earth2studio and todo:
            todo = unstored_partitions(provider, todo)
        if lane.opera and todo:
            # Hours the archive answered with no file at all are not asked for again.
            skip = stager.unavailable(provider.archive_root.expanduser().resolve())
            todo = [it for it in todo if pd.Timestamp(it) not in skip]
            # Old hours with some frames stored but not their first: gaps upstream, which
            # were otherwise read again and found to add nothing on every pass.
            todo = provider.unsettled(todo)
        # Partitions broken at the source fail the same way on every pass; they are listed
        # in planetary_datasets/known_bad.json, read afresh each pass, and left out.
        bad = known_bad(args.lane)
        if bad and todo:
            todo = [it for it in todo if pd.Timestamp(it) not in bad]
        if lane.recent_days and todo:
            todo = recent_first(todo, lane.recent_days)
        print(
            f"\npass    : {hours[0] if len(hours) else '-'} -> "
            f"{hours[-1] if len(hours) else '-'}, {len(hours)} partition(s), "
            f"{len(todo)} missing" + (f", {len(bad)} known bad left out" if bad else ""),
            flush=True,
        )
        written = empty = failed = 0
        batch_size = stager.workers if stager else 1
        root = None
        if stager:
            root = provider.archive_root.expanduser().resolve()
            root.mkdir(parents=True, exist_ok=True)

        replan = False
        for offset in range(0, len(todo), batch_size):
            if not args.once and should_replan(lane, began, planned_until):
                # The recent window only goes first when a pass is planned; a backlog pass
                # runs for weeks, so it is cut short and planned again.
                print(f"re-planning: {REPLAN_SECONDS / 3600:.0f} h into a backlog pass", flush=True)
                replan = True
                break
            batch = todo[offset : offset + batch_size]
            staged = [True] * len(batch)
            if stager:
                with ThreadPoolExecutor(max_workers=batch_size) as pool:
                    staged = list(pool.map(lambda it: stager.stage(it, root), batch))
            for index, (it, ok) in enumerate(zip(batch, staged), start=offset + 1):
                started = time.time()
                if not ok:
                    # Usually a frame missing upstream rather than an outage, so it does not
                    # count toward the failure streak: a run of gaps would otherwise stop the
                    # lane at the same hours on every restart. The hour stays missing and is
                    # tried again next pass.
                    empty += 1
                    print(
                        f"[{index:6d}/{len(todo)}] {it} unstaged (see the warning above)",
                        flush=True,
                    )
                    continue
                try:
                    did_write = provider.run_partition(it, check_present=False)
                    if stager:
                        provider.discard_staged(it, settled=did_write)
                except Exception as exc:  # noqa: BLE001 - one bad partition must not stop the rest
                    release_freed_memory(log=False)
                    failed += 1
                    consecutive += 1
                    print(
                        f"[{index:6d}/{len(todo)}] {it} FAILED "
                        f"{type(exc).__name__}: {str(exc)[:200]}",
                        flush=True,
                    )
                    traceback.print_exc()
                    if consecutive >= CONSECUTIVE_FAILURE_LIMIT:
                        print(f"\n{consecutive} failures in a row: stopping.", flush=True)
                        return EXIT_FAILURE_STREAK
                    continue
                consecutive = 0
                if did_write:
                    # glibc keeps a partition's freed heap in its arenas; without this a
                    # lane holds its largest partition's peak for good (EarthCARE 13-17 GB,
                    # AVHRR 18-21 GB on 2026-12-28).
                    release_freed_memory(log=False)
                written += did_write
                empty += not did_write
                print(
                    f"[{index:6d}/{len(todo)}] {it} {'wrote' if did_write else 'empty'} "
                    f"{time.time() - started:7.1f}s",
                    flush=True,
                )

        elapsed = pd.Timedelta(seconds=time.time() - began).round("s")
        print(
            f"pass done in {elapsed}: {written} written, {empty} with no data, {failed} failed",
            flush=True,
        )
        if args.once:
            return 1 if failed else 0
        if replan:
            continue
        pause_lightly(args.pause)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

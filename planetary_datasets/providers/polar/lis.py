r"""The Lightning Imaging Sensor archives (TRMM 1998-2015, ISS 2017-2023) in Icechunk.

LIS stared down from a low orbit and recorded every optical pulse of lightning it saw,
between about 38 degrees of latitude on TRMM and 55 on the ISS. NASA GHRC holds the final
science data as one netCDF file per orbit; both missions' archives are closed. Each is
copied into a group of one store::

    bkr/polar/lis.icechunk
        /trmm_lis     TRMM LIS v5 (lislip_v5_fin), 1998-01-01 to 2015-04-08
        /iss_lis      ISS LIS v3 (isslis_v3_fin), 2017-03-01 to 2023-11-16

A file's lists are appended along ``event``, ``group``, ``flash`` and ``area`` (the
detection hierarchy, smallest first) and ``viewtime``: the grid cells the sensor was
looking at and for how long, without which counts cannot become flash rates. Each row
carries ``<dim>_file_index`` into ``file``, which holds the orbit's file name and its
``orbit_summary_*`` and ``point_summary_*`` scalars. Values and names are as published.
``*_address`` and ``*_parent_address`` are the record numbers that link an event to its
group, a group to its flash and a flash to its area; they count from 0 in each file, so
join them within one ``<dim>_file_index``.

Times (``*_TAI93_*``) are seconds of TAI from 1993-01-01T00:00:00 UTC. Decoded naively
as UTC they run ahead by the leap seconds since mid-1993: 10 s for all of the ISS record,
from 0 to 9 s through TRMM's.

Left out: the duplicate ``*_location`` pairs (they repeat ``*_lat``/``*_lon``), the
background-image summaries, the one-second platform ephemeris and the GIF summary image.

Each UTC day of orbits (by the date in the file name, its orbit's start) is a partition
and a commit, written oldest first. The files are in GHRC's Earthdata Cloud bucket, read
with temporary S3 credentials from an Earthdata login, so in us-west-2 only::

    python -m planetary_datasets.providers.polar.lis --missions iss_lis,trmm_lis
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import io
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import Sequence

import icechunk
import numpy as np
from loguru import logger

from planetary_datasets.common import multidim
from planetary_datasets.common.earthdata import EarthdataS3
from planetary_datasets.config import Config, get_config
from planetary_datasets.providers import goes_l2_points as points

STORE_PREFIX = "bkr/polar/lis.icechunk"


@dataclasses.dataclass(frozen=True)
class Mission:
    """One LIS archive: where its orbit files are and the days they cover."""

    prefix: str
    pattern: re.Pattern
    first: dt.date
    last: dt.date
    title: str

    def day_of(self, name: str) -> dt.date | None:
        """The UTC day an orbit file belongs to (its start), from its name."""
        match = self.pattern.fullmatch(name)
        if match is None:
            return None
        if "doy" in match.groupdict():
            year, doy = int(match["year"]), int(match["doy"])
            return dt.date(year, 1, 1) + dt.timedelta(days=doy - 1)
        return dt.datetime.strptime(match["day"], "%Y%m%d").date()


MISSIONS = {
    "trmm_lis": Mission(
        prefix="ghrcw-protected/lislip_v5_fin__5",
        pattern=re.compile(r"TRMM_LIS_SC\.05\.0_(?P<year>\d{4})\.(?P<doy>\d{3})\.\d+\.nc"),
        first=dt.date(1998, 1, 1),
        last=dt.date(2015, 4, 8),
        title="Lightning Imaging Sensor (LIS) on TRMM Science Data V5, doi:10.5067/LIS/LIS/DATA501",
    ),
    "iss_lis": Mission(
        prefix="ghrcw-protected/isslis_v3_fin__3",
        pattern=re.compile(r"ISS_LIS_SC_V3\.0_(?P<day>\d{8})_\d{6}_FIN\.nc"),
        first=dt.date(2017, 3, 1),
        last=dt.date(2023, 11, 16),
        title="Quality Controlled LIS on ISS Science Data V3, doi:10.5067/LIS/ISSLIS/DATA114",
    ),
}
#: The source's list dimensions, and what they are called here (see ``points.RAGGED``).
DIMS = {
    "event_dim": "event",
    "group_dim": "group",
    "flash_dim": "flash",
    "area_dim": "area",
    "viewtime_dim": "viewtime",
}
#: Variables not copied (see the module docstring).
DROPPED = re.compile(r"(.*_location|bg_summary_.*|one_second_.*|raster_image.*)")
TAI93_COMMENT = (
    "TAI seconds from 1993-01-01T00:00:00 UTC; decoded as UTC this runs ahead by the leap "
    "seconds since then (10 s from 2017)"
)
DOWNLOAD_WORKERS = 8
ROOT_ATTRS = {
    "title": "Lightning Imaging Sensor orbit data, TRMM (1998-2015) and ISS (2017-2023)",
    "source": "NASA GHRC DAAC, Earthdata Cloud: lislip_v5_fin, isslis_v3_fin",
    "layout": (
        "One group per mission: trmm_lis, iss_lis. Rows of every orbit file are appended "
        "along event, group, flash, area and viewtime, each with <dim>_file_index into the "
        "file dimension. Open with xr.open_zarr(store, group=..., consolidated=False)."
    ),
}


class LisUnavailable(RuntimeError):
    """The GHRC bucket could not be listed."""


# ----------------------------------------------------------------------------- reading


def read_body(body: bytes, key: str) -> dict:
    """One orbit file as ``{name: (dims, values, attrs)}``, for ``points.write_partition``."""
    import h5netcdf

    out: dict[str, tuple] = {}
    with h5netcdf.File(io.BytesIO(body), "r") as f:
        for name, var in f.variables.items():
            if DROPPED.fullmatch(name):
                continue
            dims = tuple(DIMS.get(d, d) for d in var.dimensions)
            values = np.asarray(var[...])
            attrs = {
                k: points._plain(v) for k, v in var.attrs.items() if k not in points._HDF_ATTRS
            }
            if values.dtype.kind in "SO":
                values = np.array(
                    [v.decode() if isinstance(v, bytes) else str(v) for v in values.ravel()],
                    dtype=object,
                ).reshape(values.shape)
            if "TAI93" in name:
                attrs["comment"] = TAI93_COMMENT
            if not (dims and dims[0] in DIMS.values()):
                dims = (points.FILE_DIM, *dims)
                values = values[np.newaxis]
            out[name] = (dims, values, attrs)
    out["file_name"] = ((points.FILE_DIM,), np.array([key.rsplit("/", 1)[-1]], dtype=object), {})
    return out


def read_safely(item: tuple[str, bytes]) -> dict | str:
    """:func:`read_body`, or why it failed; the ``read`` given to ``write_partition``."""
    key, body = item
    try:
        return read_body(body, key)
    except Exception as exc:  # noqa: BLE001 - reported by the caller
        return f"{type(exc).__name__}: {exc}"


# ----------------------------------------------------------------------------- source


def orbit_files(fs, mission: Mission) -> dict[dt.date, list[str]]:
    """Every orbit file of ``mission`` by day, in name (time) order.

    Raises:
        LisUnavailable: The bucket could not be listed.
    """
    try:
        keys = fs.ls(mission.prefix, detail=False, refresh=True)
    except (OSError, PermissionError) as exc:
        raise LisUnavailable(f"{mission.prefix}: {exc}") from exc
    days: dict[dt.date, list[str]] = {}
    for key in sorted(keys):
        day = mission.day_of(key.rsplit("/", 1)[-1])
        if day is not None:
            days.setdefault(day, []).append(key)
    return days


def download(fs, keys: Sequence[str], workers: int = DOWNLOAD_WORKERS) -> list[tuple[str, bytes]]:
    """``(key, body)`` for each of ``keys``, in order."""
    with ThreadPoolExecutor(workers) as pool:
        return list(zip(keys, pool.map(fs.cat_file, keys)))


# ----------------------------------------------------------------------------- lane


def open_repo(config: Config) -> icechunk.Repository:
    """The LIS store, with the points stores' bounded chunk-reference cache."""
    return config.icechunk_repo(STORE_PREFIX, config=points.repository_config())


def run_mission(
    group: str,
    config: Config,
    start: dt.date | None = None,
    end: dt.date | None = None,
    fs=None,
) -> int:
    """Write every day of ``group`` in ``[start, end]`` not yet stored. Returns files written.

    A day the archive has no orbit for is ledgered once the group exists. A day that fails
    is logged and left for the next pass; a refused read (credentials) ends the pass.

    ``fs`` stands in for the bucket (tests); otherwise each day reads through a filesystem
    on GHRC's current credentials, which last an hour.
    """
    mission = MISSIONS[group]
    start, end = max(start or mission.first, mission.first), min(end or mission.last, mission.last)
    s3 = None if fs is not None else EarthdataS3("ghrc", config)

    def bucket():
        return fs if s3 is None else s3.filesystem()

    repo = open_repo(config)
    points.ensure_root_attrs(repo, ROOT_ATTRS, "lis")
    done = points.written_partitions(repo, group)
    files = orbit_files(bucket(), mission)
    logger.info(
        f"lis {group}: {sum(map(len, files.values()))} orbit files over {len(files)} days; "
        f"{len(done)} days stored"
    )
    total = 0
    day = start
    while day <= end:
        label = day.isoformat()
        keys = files.get(day, [])
        try:
            if label in done:
                pass
            elif not keys:
                if done:
                    multidim.mark_written(repo, label, label=group, group=group)
                    done.add(label)
                logger.info(f"lis {group} {label}: no orbits")
            else:
                bodies = download(bucket(), keys)
                total += points.write_partition(repo, group, label, bodies, read=read_safely)
                done.add(label)
                logger.info(f"lis {group} {label}: {len(keys)} orbit(s)")
        except PermissionError:
            # Every later day would be refused too; stop rather than log each one.
            logger.error(f"lis {group} {label}: the bucket refused the read; ending the pass")
            raise
        except Exception as exc:  # noqa: BLE001 - one bad day must not stop the rest
            logger.exception(f"lis {group} {label}: {type(exc).__name__}: {exc}")
        day += dt.timedelta(days=1)
    return total


def run(
    groups: Sequence[str],
    config: Config | None = None,
    start: dt.date | None = None,
    end: dt.date | None = None,
) -> int:
    """One pass over ``groups``, each on its own thread. Returns files written."""
    config = config or get_config()
    with ThreadPoolExecutor(len(groups)) as pool:
        return sum(pool.map(lambda g: run_mission(g, config, start, end), groups))


def main(argv: Sequence[str] | None = None) -> int:
    """Run the lane: one pass over the chosen missions."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--missions", default=",".join(MISSIONS), help="trmm_lis,iss_lis")
    parser.add_argument("--start", type=dt.date.fromisoformat)
    parser.add_argument("--end", type=dt.date.fromisoformat)
    args = parser.parse_args(argv)
    groups = [g for g in args.missions.split(",") if g]
    unknown = set(groups) - set(MISSIONS)
    if unknown:
        parser.error(f"unknown missions: {', '.join(sorted(unknown))}")
    written = run(groups, start=args.start, end=args.end)
    logger.info(f"lis: {written} orbit files written")
    points.release_between_passes("lis")
    return 0


if __name__ == "__main__":
    sys.exit(main())

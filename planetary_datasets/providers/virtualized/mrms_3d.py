"""Virtual Icechunk store of MRMS 3-D reflectivity, AzShear, rotation tracks and MESH.

NOAA's Multiradar/Multisensor System (MRMS) CONUS mosaics sit in the public
``s3://noaa-mrms-pds`` bucket, one gzipped GRIB2 file per field every two minutes.
This store references those files in place, with no copy of the data:

* ``reflectivity_3d``: ``MergedReflectivityQC`` on 33 heights (0.5 to 19 km MSL), one
  file per height, as ``reflectivity(time, height, latitude, longitude)``.
* ``azshear``: ``MergedAzShear`` 0-2 km and 3-6 km AGL.
* ``rotation_track``: ``RotationTrack`` (0-2 km) and ``RotationTrackML`` (3-6 km) maxima
  over 30, 60, 120, 240, 360 and 1440 minutes.
* ``mesh``: instantaneous ``MESH`` and its ``MESH_Max_<n>min`` tracks.

Each group has its own ``time`` axis, because the products are stamped a few seconds
apart. Every chunk is one whole ``.grib2.gz`` object: the data are PNG-packed behind gzip,
so no smaller byte range holds values and plain VirtualiZarr/kerchunk GRIB references are
impossible. The arrays instead carry the ``mrms_grib2`` codec of
:mod:`~planetary_datasets.providers.virtualized.mrms_grib2_codec`, which gunzips and
decodes on read. Readers therefore need ``planetary_datasets`` installed.

Values are the files' own float32 numbers: ``-999`` missing (the array fill value, so
xarray reads NaN) and ``-99`` no coverage / no echo, which is kept as a number.

Usage::

    python -m planetary_datasets.providers.virtualized.mrms_3d ingest \
        --start 2026-12-01 --end 2026-12-02
    from planetary_datasets.providers.virtualized.mrms_3d import open_mrms
    ds = open_mrms("reflectivity_3d")
"""

from __future__ import annotations

import argparse
import datetime
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable, Mapping

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.virtualized import mrms_grib2_codec
from planetary_datasets.providers.virtualized.virtual_repo import (
    NothingCommitted,
    OutOfOrderPartition,
    open_virtual_repo,
)

if TYPE_CHECKING:
    import icechunk

BUCKET = "noaa-mrms-pds"
SOURCE_REGION = "us-east-1"
REGION = "CONUS"
DEFAULT_PREFIX = "bkr/mrms/conus_3d_virtual.icechunk"
ARCHIVE_START = datetime.date(2020, 10, 14)

#: Extent of the CONUS grid, degrees: latitude 20-55 N, longitude 130-60 W.
EXTENT = (35.0, 70.0)


def grid(res: float) -> tuple[np.ndarray, np.ndarray]:
    """Cell-centre latitudes (north first) and longitudes (-180..180) of a ``res`` degree grid."""
    ny, nx = round(EXTENT[0] / res), round(EXTENT[1] / res)
    lat = np.round(20.0 + EXTENT[0] - res / 2 - res * np.arange(ny), 4)
    lon = np.round(-130.0 + res / 2 + res * np.arange(nx), 4)
    return lat, lon


#: Heights (km MSL) of the 33 ``MergedReflectivityQC`` levels.
HEIGHTS_KM: tuple[float, ...] = tuple(
    [0.5 + 0.25 * i for i in range(11)]
    + [3.5 + 0.5 * i for i in range(12)]
    + [10.0 + i for i in range(10)]
)
MINUTES: tuple[int, ...] = (30, 60, 120, 240, 360, 1440)

LICENSE = "NOAA NODD: open to the public, usable as desired (public domain); attribution requested"
ATTRIBUTION = (
    "Source: NOAA/NSSL Multi-Radar Multi-Sensor (MRMS), NOAA Open Data Dissemination. "
    "Referenced in place, unmodified. Not endorsed by NOAA."
)
SOURCE_URL = "https://registry.opendata.aws/noaa-mrms-pds/"
FILL = -999.0


@dataclass(frozen=True)
class Field:
    """One output array: its source product directory and attributes."""

    variable: str
    product: str
    units: str
    long_name: str


@dataclass(frozen=True)
class Group:
    """One store group: a shared time axis and its fields."""

    name: str
    fields: tuple[Field, ...]
    height: bool = False
    #: Grid spacing in degrees: 0.01 for reflectivity and MESH, 0.005 for AzShear and tracks.
    res: float = 0.01


def _level(h: float) -> str:
    return f"MergedReflectivityQC_{h:05.2f}"


GROUPS: dict[str, Group] = {
    g.name: g
    for g in (
        Group(
            "reflectivity_3d",
            (
                Field(
                    "reflectivity", "MergedReflectivityQC", "dBZ", "quality-controlled reflectivity"
                ),
            ),
            height=True,
        ),
        Group(
            "azshear",
            (
                Field(
                    "azshear_0_2km",
                    "MergedAzShear_0-2kmAGL_00.50",
                    "s-1",
                    "azimuthal shear 0-2 km AGL",
                ),
                Field(
                    "azshear_3_6km",
                    "MergedAzShear_3-6kmAGL_00.50",
                    "s-1",
                    "azimuthal shear 3-6 km AGL",
                ),
            ),
            res=0.005,
        ),
        Group(
            "rotation_track",
            tuple(
                Field(
                    f"rotation_track{tag}_{m}min",
                    f"RotationTrack{ml}{m}min_00.50",
                    "s-1",
                    f"{m}-minute azimuthal shear maximum, {layer}",
                )
                for m in MINUTES
                for tag, ml, layer in (("", "", "0-2 km AGL"), ("_ml", "ML", "3-6 km AGL"))
            ),
            res=0.005,
        ),
        Group(
            "mesh",
            (Field("mesh", "MESH_00.50", "mm", "maximum estimated size of hail"),)
            + tuple(
                Field(f"mesh_max_{m}min", f"MESH_Max_{m}min_00.50", "mm", f"{m}-minute MESH track")
                for m in MINUTES
            ),
        ),
    )
}

Lister = Callable[[str, datetime.date], Mapping[pd.Timestamp, tuple[str, int]]]


def stamp_of(key: str) -> pd.Timestamp:
    """Observation time of an MRMS object key, from its ``YYYYMMDD-HHMMSS`` suffix."""
    return pd.to_datetime(key.rsplit("_", 1)[-1].split(".")[0], format="%Y%m%d-%H%M%S")


def s3_lister(client=None) -> Lister:
    """List ``CONUS/<product>/<day>/`` anonymously: ``{time: (key, size)}``."""
    if client is None:
        import boto3
        from botocore import UNSIGNED
        from botocore.config import Config

        client = boto3.client(
            "s3", region_name=SOURCE_REGION, config=Config(signature_version=UNSIGNED)
        )

    def lister(product: str, day: datetime.date) -> dict[pd.Timestamp, tuple[str, int]]:
        out: dict[pd.Timestamp, tuple[str, int]] = {}
        prefix = f"{REGION}/{product}/{day:%Y%m%d}/"
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".grib2.gz") and obj["Size"] > 0:
                    out[stamp_of(obj["Key"])] = (obj["Key"], obj["Size"])
        return out

    return lister


def _root_attrs() -> dict:
    return {
        "title": "MRMS CONUS 3-D reflectivity, AzShear, rotation tracks and MESH (virtual)",
        "license": LICENSE,
        "source": f"s3://{BUCKET}/{REGION}",
        "source_url": SOURCE_URL,
        "attribution": ATTRIBUTION,
        "codec_note": "chunks are whole gzipped GRIB2 files decoded by the 'mrms_grib2' zarr codec "
        "(pip install planetary_datasets); -999 missing, -99 no coverage/no echo",
    }


def create_group(root, group: Group):
    """Create the empty arrays of one group (time length 0)."""
    g = root.require_group(group.name)
    g.create_array(
        "time",
        shape=(0,),
        chunks=(4096,),
        dtype="int64",
        dimension_names=("time",),
        attributes={"units": "seconds since 1970-01-01", "calendar": "proleptic_gregorian"},
        compressors=None,
        fill_value=0,
    )
    lat, lon = grid(group.res)
    ny, nx = len(lat), len(lon)
    g.create_array(
        "latitude",
        data=lat,
        chunks=(ny,),
        dimension_names=("latitude",),
        attributes={"units": "degrees_north"},
        compressors=None,
    )
    g.create_array(
        "longitude",
        data=lon,
        chunks=(nx,),
        dimension_names=("longitude",),
        attributes={"units": "degrees_east"},
        compressors=None,
    )
    dims: tuple[str, ...] = ("time", "latitude", "longitude")
    shape: tuple[int, ...] = (0, ny, nx)
    chunks: tuple[int, ...] = (1, ny, nx)
    if group.height:
        g.create_array(
            "height",
            data=np.array(HEIGHTS_KM, dtype="float32"),
            chunks=(len(HEIGHTS_KM),),
            dimension_names=("height",),
            attributes={
                "units": "km",
                "positive": "up",
                "long_name": "height above mean sea level",
            },
            compressors=None,
        )
        dims = ("time", "height", "latitude", "longitude")
        shape = (0, len(HEIGHTS_KM), ny, nx)
        chunks = (1, 1, ny, nx)
    for f in group.fields:
        g.create_array(
            f.variable,
            shape=shape,
            chunks=chunks,
            dtype="float32",
            fill_value=FILL,
            dimension_names=dims,
            compressors=[mrms_grib2_codec.MrmsGrib2Codec()],
            attributes={
                "units": f.units,
                "long_name": f.long_name,
                "mrms_product": f.product,
                "missing_value": FILL,
                "no_coverage_value": -99.0,
            },
        )
    return g


def _nearest(times: np.ndarray, t: pd.Timestamp, tol: pd.Timedelta) -> int | None:
    """Index of the entry of sorted ``times`` within ``tol`` of ``t``, or None."""
    i = int(np.searchsorted(times, t.to_datetime64()))
    best = None
    for j in (i - 1, i):
        if (
            0 <= j < len(times)
            and abs(pd.Timestamp(times[j]) - t) <= tol
            and (
                best is None
                or abs(times[j] - t.to_datetime64()) < abs(times[best] - t.to_datetime64())
            )
        ):
            best = j
    return best


def ingest_day(
    repo: "icechunk.Repository",
    day: datetime.date,
    *,
    lister: Lister | None = None,
    tolerance: pd.Timedelta = pd.Timedelta(seconds=90),
    source_url: str = f"s3://{BUCKET}",
) -> int:
    """Reference one UTC day of every group; one commit. Returns time steps added.

    Steps at or before a group's newest stored time are skipped, so a rerun is a no-op and
    an older day raises :class:`OutOfOrderPartition`.
    """
    import icechunk
    import zarr

    lister = lister or s3_lister()
    session = repo.writable_session("main")
    root = zarr.group(store=session.store, overwrite=False)
    root.attrs.update(_root_attrs())
    total = 0
    behind = 0
    for group in GROUPS.values():
        if group.name not in root:
            create_group(root, group)
        g = root[group.name]
        files: dict[str, dict[pd.Timestamp, tuple[str, int]]] = {}
        if group.height:
            for k, h in enumerate(HEIGHTS_KM):
                files[f"reflectivity:{k}"] = dict(lister(_level(h), day))
            driver = files["reflectivity:0"]
        else:
            for f in group.fields:
                files[f.variable] = dict(lister(f.product, day))
            driver = files[group.fields[0].variable]
        n0 = g["time"].shape[0]
        last = pd.Timestamp(int(g["time"][n0 - 1]), unit="s") if n0 else None
        stamps = sorted(t for t in driver if last is None or t > last)
        if driver and not stamps:
            behind += 1
        if not stamps:
            continue
        n1 = n0 + len(stamps)
        for name in {f.variable for f in group.fields} | {"time"}:
            g[name].resize((n1, *g[name].shape[1:]))
        g["time"][n0:n1] = np.array([int(t.timestamp()) for t in stamps], dtype="int64")
        times = {k: np.array(sorted(v), dtype="datetime64[ns]") for k, v in files.items()}
        for key, found in files.items():
            if group.height:
                name, level = "reflectivity", int(key.split(":")[1])
            else:
                name, level = key, None
            specs = []
            for i, t in enumerate(stamps, start=n0):
                j = _nearest(times[key], t, tolerance) if t not in found else None
                match = found.get(t) if j is None else found[pd.Timestamp(times[key][j])]
                if match is None:
                    continue
                index = [i, level, 0, 0] if level is not None else [i, 0, 0]
                specs.append(
                    icechunk.VirtualChunkSpec(
                        index=index, location=f"{source_url}/{match[0]}", offset=0, length=match[1]
                    )
                )
            failed = session.store.set_virtual_refs(
                f"{group.name}/{name}", specs, validate_containers=True
            )
            if failed:
                raise RuntimeError(
                    f"{group.name}/{name}: {len(failed)} references outside the container"
                )
        total += len(stamps)
        logger.info(f"{day} {group.name}: +{len(stamps)} steps")
    if total == 0:
        if behind:
            raise OutOfOrderPartition(f"{day} is not newer than what the store holds")
        raise NothingCommitted(f"no MRMS files listed for {day}")
    session.commit(f"MRMS 3-D virtual refs {day}: {total} group-steps")
    return total


def open_repo(
    prefix: str = DEFAULT_PREFIX, *, create: bool = True, source_url: str = f"s3://{BUCKET}"
) -> "icechunk.Repository":
    """Open (or create) the store with a virtual chunk container for the source bucket."""
    return open_virtual_repo(
        prefix,
        virtual_buckets=source_url,
        split_dim="time",
        split_size=720,
        source_region=SOURCE_REGION,
        create=create,
    )


def open_mrms(group: str, prefix: str = DEFAULT_PREFIX, source_url: str = f"s3://{BUCKET}"):
    """Open one group lazily as an xarray Dataset (needs ``planetary_datasets`` for the codec)."""
    import xarray as xr

    repo = open_repo(prefix, create=False, source_url=source_url)
    return xr.open_zarr(repo.readonly_session("main").store, group=group, consolidated=False)


def main(argv: list[str] | None = None) -> int:
    """Command line: reference the days ``--start`` to ``--end`` (UTC, inclusive)."""
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("command", choices=["ingest"])
    p.add_argument("--start", type=datetime.date.fromisoformat, required=True)
    p.add_argument("--end", type=datetime.date.fromisoformat, required=True, help="inclusive")
    p.add_argument("--prefix", default=DEFAULT_PREFIX)
    a = p.parse_args(argv)
    if a.start < ARCHIVE_START:
        p.error(f"the AWS archive starts {ARCHIVE_START}")
    repo = open_repo(a.prefix)
    lister = s3_lister()
    day = a.start
    while day <= a.end:
        try:
            ingest_day(repo, day, lister=lister)
        except (NothingCommitted, OutOfOrderPartition) as exc:
            logger.warning(str(exc))
        day += datetime.timedelta(days=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

r"""NOAA PATMOS-x AVHRR reflectance, brightness temperature and cloud CDR as a virtual store.

Source: NOAA NCEI Climate Data Record "PATMOS-x AVHRR reflectance, brightness temperature and
cloud product", on the anonymous NOAA Open Data Dissemination bucket
``s3://noaa-cdr-patmosx-radiances-and-clouds-pds`` (us-east-1; doi:10.7289/V5X9287S): one daily
NetCDF-4 per platform and orbit node (ascending or descending) on a 0.1 degree grid
(1800 x 3600, 91 variables, gzip chunks of 600 x 600, 0.4-0.5 GB a file), 1981 to the present.
Files are named ``patmosx_<version>_<PLATFORM>_<asc|des>_d<YYYYMMDD>_c<created>.nc``. Version
``v06r00`` sits under ``data/<year>/`` (``v06r00-preliminary`` from 2024 on), ``v07r00`` under
``data/v07r00/<year>/``.

Store ``bkr/polar/patmosx_cdr.icechunk``: VirtualiZarr references to the files by byte range
(no copy). One group per ``<version>/<PLATFORM>/<node>`` (a platform's two nodes and the
versions have different dates and contents, so they are not merged), each with every variable of
the file as ``(time, latitude, longitude)``. A group is appended oldest first; a day is only
appended when it is later than the group's last, so ``time`` stays unique and increasing. A day
listed twice in a group keeps the file with the newest creation stamp. A ``preliminary`` file
that NOAA later replaces by a final one stays a reference to the preliminary object, which NOAA
may delete; the final version then has its own group.

Attributes: zarr metadata is JSON, so a non-finite float attribute is written as the string
``"nan"``, ``"inf"`` or ``"-inf"``. The masking and bounding attributes (``_FillValue``,
``missing_value``, ``valid_min``, ``valid_max``, ``valid_range``) are dropped when non-finite, as
a string there would stop xarray masking.

Licence: NOAA CDR Program open data policy (UseAgreement_01B-01a.pdf): "the CDR data sets are
nonproprietary, publicly available, and no restrictions are placed upon their use". Cite
Heidinger, A. K., M. J. Foster, A. Walther and X. Zhao, 2013: The Pathfinder Atmospheres
Extended (PATMOS-x) AVHRR Climate Data Set. Bull. Amer. Meteor. Soc., doi:10.1175/BAMS-D-12-00246.1.

    python -m planetary_datasets.providers.virtualized.patmosx_cdr \
        --start 2025-01-01 --end 2025-12-31
"""

from __future__ import annotations

import argparse
import re
import warnings
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from typing import Iterable

import xarray as xr
from loguru import logger

BUCKET = "noaa-cdr-patmosx-radiances-and-clouds-pds"
REGION = "us-east-1"
CONTAINER = f"s3://{BUCKET}/"
STORE_PREFIX = "bkr/polar/patmosx_cdr.icechunk"
LICENSE = (
    "NOAA CDR Program open data policy: the CDR data sets are nonproprietary, publicly "
    "available, and no restrictions are placed upon their use"
)
CITATION = (
    "Heidinger, A. K., M. J. Foster, A. Walther and X. Zhao, 2013: The Pathfinder Atmospheres "
    "Extended (PATMOS-x) AVHRR Climate Data Set. Bull. Amer. Meteor. Soc., "
    "doi:10.1175/BAMS-D-12-00246.1; NOAA NCEI PATMOS-x AVHRR reflectance, brightness temperature "
    "and cloud product CDR, doi:10.7289/V5X9287S"
)
LOADABLE = ["time", "latitude", "longitude"]
_NAME = re.compile(
    r"^patmosx_(?P<version>v\d+r\d+(?:-\w+)?)_(?P<platform>[A-Za-z0-9-]+)_(?P<node>asc|des)"
    r"_d(?P<day>\d{8})_c(?P<created>\d+)\.nc$"
)
NODES = {"asc": "ascending", "des": "descending"}
Group = tuple[str, str, str]


def _filesystem():
    import s3fs

    return s3fs.S3FileSystem(anon=True, client_kwargs={"region_name": REGION})


def list_files(start: date, end: date, fs=None) -> dict[Group, list[tuple[date, str]]]:
    """Files of ``[start, end]`` as ``{(version, platform, node): [(day, s3 url), ...]}``.

    A day listed twice in a group keeps the newest creation stamp; each list is by day.
    """
    fs = fs or _filesystem()
    newest: dict[tuple[Group, date], tuple[str, str]] = {}
    for year in range(start.year, end.year + 1):
        for root in (f"{BUCKET}/data/{year}", f"{BUCKET}/data/v07r00/{year}"):
            try:
                keys = fs.ls(root, detail=False)
            except FileNotFoundError:
                continue
            for key in keys:
                found = _NAME.match(key.rsplit("/", 1)[-1])
                if not found:
                    continue
                day = date(int(found["day"][:4]), int(found["day"][4:6]), int(found["day"][6:]))
                if not start <= day <= end:
                    continue
                group = (found["version"], found["platform"], found["node"])
                held = newest.get((group, day))
                if held is None or found["created"] > held[0]:
                    newest[(group, day)] = (found["created"], f"s3://{key}")
    out: dict[Group, list[tuple[date, str]]] = {}
    for (group, day), (_, url) in sorted(newest.items()):
        out.setdefault(group, []).append((day, url))
    return out


def group_path(group: Group) -> str:
    """Zarr group of ``(version, platform, node)``."""
    return "/".join(group)


def make_registry(store=None):
    """Object-store registry for the anonymous bucket (or ``store``, in tests)."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import S3Store

    return ObjectStoreRegistry(
        {CONTAINER: store or S3Store(BUCKET, region=REGION, skip_signature=True)}
    )


def virtual_config(store=None):
    """Repository config registering the source bucket as a virtual chunk container."""
    from planetary_datasets.providers.noaa_cdr_lai_fapar import virtual_config as base

    return base(CONTAINER, store)


def open_one(url: str, registry) -> xr.Dataset:
    """Virtual dataset of one daily file; coordinates are loaded, the data stay references."""
    from virtualizarr import open_virtual_dataset
    from virtualizarr.parsers import HDFParser

    return open_virtual_dataset(
        url, registry=registry, parser=HDFParser(), loadable_variables=LOADABLE
    )


#: Attributes xarray reads as numbers to mask or bound values. A non-finite one is dropped, not
#: turned into a string: a string there stops xarray masking, and NaN needs no masking.
NUMERIC_ATTRS = ("_FillValue", "missing_value", "valid_min", "valid_max", "valid_range")


def _json_safe(value):
    """Non-finite floats of ``value`` as the strings ``"nan"``, ``"inf"`` and ``"-inf"``.

    Zarr metadata is JSON, which has no NaN or infinity.
    """
    import numpy as np

    if isinstance(value, (float, np.floating)) and not np.isfinite(value):
        return str(float(value))
    if isinstance(value, (list, tuple, np.ndarray)):
        return [_json_safe(v) for v in np.asarray(value).tolist()]
    return value


def _safe_attrs(attrs: dict) -> dict:
    """``attrs`` safe to write as zarr metadata.

    Non-finite numeric masking attributes (:data:`NUMERIC_ATTRS`) are dropped; every other
    non-finite value becomes a string by :func:`_json_safe`.
    """
    import numpy as np

    out = {}
    for key, value in attrs.items():
        if key in NUMERIC_ATTRS and not isinstance(value, str):
            if not np.all(np.isfinite(np.asarray(value, dtype="f8"))):
                continue
        out[key] = _json_safe(value)
    return out


def build_virtual_dataset(urls: Iterable[str], registry, group: Group, workers: int = 4):
    """The files of one group stacked on ``time``."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with ThreadPoolExecutor(workers) as pool:
            parts = list(pool.map(lambda u: open_one(u, registry), urls))
    ds = xr.concat(
        parts,
        dim="time",
        coords="minimal",
        data_vars="minimal",
        compat="override",
        combine_attrs="drop_conflicts",
    ).sortby("time")
    for node in (ds, *ds.variables.values()):
        safe = _safe_attrs(node.attrs)
        node.attrs.clear()
        node.attrs.update(safe)
    ds.attrs.update(
        {
            "title": "PATMOS-x AVHRR reflectance, brightness temperature and cloud CDR, "
            f"{group[0]} {group[1]} {NODES[group[2]]} node, 0.1 degree daily",
            "source": f"s3://{BUCKET}/ (NOAA Open Data Dissemination)",
            "license": LICENSE,
            "attribution": CITATION,
            "virtual_source": f"chunks reference {CONTAINER} by byte range; no data copied",
        }
    )
    return ds


def last_time(session, path: str):
    """Last ``time`` of group ``path``, or None when it does not exist yet."""
    import zarr

    try:
        zarr.open_group(session.store, path=path, mode="r")
    except (FileNotFoundError, zarr.errors.GroupNotFoundError):
        return None
    return xr.open_zarr(session.store, group=path, consolidated=False).time.values[-1]


def append_days(
    repo, group: Group, items: list[tuple[date, str]], registry, workers: int = 4
) -> int:
    """Append the days after the group's last time in one commit; returns days added."""
    import icechunk
    import numpy as np

    path = group_path(group)
    session = repo.writable_session("main")
    last = last_time(session, path)
    if last is not None:
        items = [(d, u) for d, u in items if np.datetime64(d, "D") > np.datetime64(last, "D")]
    if not items:
        return 0
    ds = build_virtual_dataset([u for _, u in items], registry, group, workers)
    ds.vz.to_icechunk(
        session.store, group=path, **({"append_dim": "time"} if last is not None else {})
    )
    session.commit(
        f"patmosx {path}: {items[0][0]}..{items[-1][0]} ({len(items)} days, virtual)",
        rebase_with=icechunk.ConflictDetector(),
    )
    return len(items)


def open_patmosx(group: Group, prefix: str = STORE_PREFIX) -> xr.Dataset:
    """Open one group of the store lazily and anonymously; reads go to the NOAA bucket."""
    import icechunk

    storage = icechunk.s3_storage(
        bucket="us-west-2.opendata.source.coop", prefix=prefix, region="us-west-2", anonymous=True
    )
    repo = icechunk.Repository.open(
        storage,
        config=virtual_config(),
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {CONTAINER: icechunk.s3_anonymous_credentials()}
        ),
    )
    return xr.open_zarr(
        repo.readonly_session("main").store, group=group_path(group), consolidated=False
    )


def main(argv=None) -> None:
    """Append every group's days of ``--start``..``--end``, ``--chunk-days`` per commit."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--chunk-days", type=int, default=31)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args(argv)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(STORE_PREFIX, config=virtual_config())
    registry = make_registry()
    for group, items in sorted(list_files(args.start, args.end).items()):
        total = 0
        for i in range(0, len(items), args.chunk_days):
            total += append_days(
                repo, group, items[i : i + args.chunk_days], registry, args.workers
            )
        logger.info(f"{group_path(group)}: {total} day(s) appended")


if __name__ == "__main__":
    main()

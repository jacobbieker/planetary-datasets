"""NOAA/CIRA AI weather prediction archive (AIWP) as virtual Icechunk stores.

Source: ``s3://noaa-oar-mlwp-data`` (us-east-1, anonymous), the NOAA Open Data Dissemination
archive of pure-AI global forecasts from GraphCast operational, Pangu-Weather, FourCastNet and
FourCastNet v2-small (and Aurora), each started from GFS or IFS analyses, 2020-09 to the
present. One NetCDF-4 per model, initial-condition system and initialisation, named
``<MMMM>_v<NNN>_<IC>_<YYYYMMDDHH>_f000_f240_06.nc`` under ``<set>/<YYYY>/<mmdd>/``: 41 six-hourly
steps to 240 h on a 0.25 degree grid (721 x 1440, 13 pressure levels), 7 to 9 GB a file, one
chunk per lead step and variable. Documentation: README.txt in the bucket and Radford et al.,
2025, doi:10.1175/BAMS-D-24-0057.1.

Stores (under the bucket's ``bkr/`` product): VirtualiZarr references to the files by byte
range (no data copied). Two stores with one layout, by initial-condition family:
:data:`STORE_PREFIXES` ``gfs`` holds the ``*_GFS`` sets and ``ifs`` the ``*_IFS`` sets.
One group per ``<MMMM>_v<NNN>_<IC>`` set (``GRAP_v100_GFS`` and so on), with every variable as
``(init_time, lead_time, [level,] latitude, longitude)``. ``lead_time`` is the valid time minus
the initialisation; the valid time is not stored. A group is appended oldest first and only
with initialisations later than its newest, so ``init_time`` stays unique and increasing. A
file older than the newest stored one goes to the group ``late/<set>`` (unique, appended in
the order found). A file whose lead steps, variables or grid differ from its batch's is not
written and is reported, never altered. Each store has one writer, held as a root attribute.

Licence: the AWS Open Data registry (https://registry.opendata.aws/aiwp/) states "There are no
restrictions on the use of this data". Cite the BAMS paper, give the access date and the
registry URL; both are in the store attributes.

    python -m planetary_datasets.providers.virtualized.aiwp_mlwp \
        --family gfs --sets GRAP_v100_GFS --start 2024-01-01 --end 2024-01-31
"""

from __future__ import annotations

import argparse
import re
import sys
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Callable, Iterable, Sequence, TypeVar

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

BUCKET = "noaa-oar-mlwp-data"
REGION = "us-east-1"
STORE_PREFIXES = {
    "gfs": "bkr/gfs/virtualized/aiwp_mlwp.icechunk",
    "ifs": "bkr/ifs/virtualized/aiwp_mlwp.icechunk",
}
SETS = {
    "gfs": (
        "AURO_v100_GFS",
        "FOUR_v100_GFS",
        "FOUR_v200_GFS",
        "GRAP_v100_GFS",
        "PANG_v100_GFS",
    ),
    "ifs": ("AURO_v100_IFS", "FOUR_v200_IFS", "GRAP_v100_IFS", "PANG_v100_IFS"),
}
LICENSE = (
    "NOAA Open Data Dissemination via the AWS Open Data registry: there are no restrictions on "
    "the use of this data"
)
CITATION = (
    "Radford, J. T., I. Ebert-Uphoff, J. Q. Stewart, K. D. Musgrave, R. DeMaria, N. Tourville "
    "and K. Hilburn, 2025: Accelerating Community-Wide Evaluation of AI Models for Global "
    "Weather Prediction by Facilitating Access to Model Output. Bull. Amer. Meteor. Soc., 106, "
    "E68-E76, doi:10.1175/BAMS-D-24-0057.1; NOAA/CIRA AIWP archive, "
    "https://registry.opendata.aws/aiwp/"
)
LOADABLE = ["time", "level", "latitude", "longitude"]
LATE = "late"
_NAME = re.compile(r"^(?P<set>[A-Z]{4}_v\d{3}_(?:GFS|IFS))_(?P<init>\d{10})_f000_f240_06\.nc$")


@dataclass(frozen=True)
class Source:
    """One archive file: its set, initialisation time and S3 URL."""

    set_name: str
    init: datetime
    url: str


def family_of(set_name: str) -> str:
    """Initial-condition family (``gfs`` or ``ifs``) of a set name."""
    return set_name.rsplit("_", 1)[-1].lower()


T = TypeVar("T")
RETRIES = 3
RETRY_PAUSE = 15.0
CHECK_VARIABLES = ("t2", "u")


class SkippedFiles(RuntimeError):
    """Raised by a run that left files out, after everything else was written."""


def with_retries(call: Callable[[], T], what: str, pause: float | None = None) -> T:
    """Call ``call``, retrying a transient failure up to :data:`RETRIES` times, pauses doubling.

    FileNotFoundError is raised at once, not retried.

    Args:
        call: The operation; any exception counts as a failure.
        what: Label for the log.
        pause: First pause in seconds; defaults to :data:`RETRY_PAUSE`.

    Raises:
        Exception: the last failure once the retries are used up.
    """
    wait = RETRY_PAUSE if pause is None else pause
    for attempt in range(RETRIES + 1):
        try:
            return call()
        except FileNotFoundError:
            raise
        except Exception as exc:  # noqa: BLE001 - retried, then raised
            if attempt == RETRIES:
                raise
            logger.warning(f"{what}: {type(exc).__name__}: {exc}; retry {attempt + 1}")
            time.sleep(wait * 2**attempt)
    raise AssertionError("unreachable")


def _filesystem():
    import s3fs

    return s3fs.S3FileSystem(
        anon=True,
        client_kwargs={"region_name": REGION},
        config_kwargs={
            "connect_timeout": 30,
            "read_timeout": 120,
            "retries": {"max_attempts": 8, "mode": "adaptive"},
        },
    )


def parse_name(key: str) -> Source | None:
    """The :class:`Source` of an object key, or None for a file that is not a whole forecast."""
    found = _NAME.match(key.rsplit("/", 1)[-1])
    if not found:
        return None
    init = datetime.strptime(found["init"], "%Y%m%d%H")
    return Source(found["set"], init, key if key.startswith("s3://") else f"s3://{key}")


def list_files(sets: Iterable[str], start: date, end: date, fs=None) -> dict[str, list[Source]]:
    """Forecast files of ``[start, end]`` per set, each list by initialisation."""
    fs = fs or _filesystem()
    out: dict[str, list[Source]] = {}
    for name in sets:
        found: list[Source] = []
        for year in range(start.year, end.year + 1):
            try:
                keys = with_retries(
                    lambda: fs.find(f"{BUCKET}/{name}/{year}"), f"listing {name}/{year}"
                )
            except FileNotFoundError:
                continue
            for key in keys:
                source = parse_name(key)
                if source and source.set_name == name and start <= source.init.date() <= end:
                    found.append(source)
        out[name] = sorted(found, key=lambda s: s.init)
    return out


def make_registry(store=None, bucket: str = BUCKET):
    """Object-store registry for the anonymous bucket (or ``store``, in tests)."""
    from obspec_utils.registry import ObjectStoreRegistry

    return ObjectStoreRegistry({f"s3://{bucket}/": store or _s3_store(bucket)})


def _s3_store(bucket: str):
    """Anonymous S3 store with request timeouts and retries."""
    from obstore.store import S3Store

    return S3Store(
        bucket,
        region=REGION,
        skip_signature=True,
        client_options={"timeout": timedelta(seconds=120)},
        retry_config={
            "max_retries": 8,
            "backoff": {
                "init_backoff": timedelta(seconds=1),
                "max_backoff": timedelta(seconds=60),
                "base": 2,
            },
            "retry_timeout": timedelta(minutes=5),
        },
    )


def open_one(source: Source, registry) -> xr.Dataset:
    """Virtual dataset of one file with ``lead_time`` in place of the valid ``time``.

    Coordinates are loaded, the data stay references.

    Raises:
        ValueError: when the file's initialisation attribute disagrees with its name.
    """
    from virtualizarr import open_virtual_dataset
    from virtualizarr.parsers import HDFParser

    ds = open_virtual_dataset(
        source.url, registry=registry, parser=HDFParser(), loadable_variables=LOADABLE
    )
    stated = ds.attrs.get("initialization_time")
    if stated is not None and np.datetime64(stated) != np.datetime64(source.init):
        raise ValueError(f"{source.url}: initialization_time {stated} differs from its name")
    lead = (ds["time"].values - np.datetime64(source.init)).astype("timedelta64[ns]")
    ds = ds.rename({"time": "lead_time"})
    ds["lead_time"] = ("lead_time", lead)
    ds["lead_time"].attrs["long_name"] = "forecast lead time (valid time minus init_time)"
    return ds


def signature(ds: xr.Dataset) -> tuple:
    """What two files must share to be stacked: variables, dims and shapes (not ``init_time``)."""
    return tuple(
        sorted(
            (
                name,
                tuple(d for d in v.dims if d != "init_time"),
                tuple(n for d, n in zip(v.dims, v.shape) if d != "init_time"),
            )
            for name, v in ds.data_vars.items()
        )
    )


def build_virtual_dataset(
    sources: Sequence[Source],
    registry,
    set_name: str,
    workers: int = 4,
    reference: tuple | None = None,
    pause: float | None = None,
) -> tuple[xr.Dataset | None, list[tuple[Source, str]]]:
    """The files stacked on ``init_time``, and the ``(source, reason)`` of those left out.

    A file that cannot be opened after :data:`RETRIES` retries raises, so that nothing newer is
    written past it. A file that opens but whose variables or shapes differ from ``reference``
    (the group's stored layout; the first file when None) or whose name disagrees with its
    content is left out and reported.

    Raises:
        Exception: the last failure of a file that would not open.
    """

    def attempt(source: Source):
        def once():
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                return open_one(source, registry)

        try:
            return with_retries(once, f"opening {source.url}", pause)
        except ValueError as exc:
            return exc

    with ThreadPoolExecutor(workers) as pool:
        opened = list(pool.map(attempt, sources))
    kept: list[tuple[Source, xr.Dataset]] = []
    skipped: list[tuple[Source, str]] = []
    for source, got in zip(sources, opened):
        if isinstance(got, ValueError):
            skipped.append((source, f"{type(got).__name__}: {got}"))
            continue
        if reference is None:
            reference = signature(got)
        if signature(got) != reference:
            skipped.append((source, "variables or shapes differ from the group's"))
        else:
            kept.append((source, got))
    if not kept:
        return None, skipped
    ds = xr.concat(
        [d for _, d in kept],
        dim=pd.Index([s.init for s, _ in kept], name="init_time"),
        coords="minimal",
        compat="override",
        combine_attrs="drop_conflicts",
    )
    ds["init_time"].encoding = {"units": "hours since 1970-01-01", "dtype": "int64"}
    ds["lead_time"].encoding = {"units": "hours", "dtype": "int64"}
    for key in ("initialization_time", "creation_time", "version"):
        ds.attrs.pop(key, None)
    ds.attrs.update(
        {
            "title": f"NOAA/CIRA AIWP archive {set_name}, 0.25 degree six-hourly to 240 h",
            "source": f"s3://{BUCKET}/{set_name}/ (NOAA Open Data Dissemination)",
            "license": LICENSE,
            "attribution": CITATION,
            "virtual_source": f"chunks reference s3://{BUCKET}/ by byte range; no data copied",
        }
    )
    return ds, skipped


def _stored_group(session, path: str) -> xr.Dataset | None:
    """Group ``path`` of the session's store, or None when it does not exist yet."""
    import zarr

    try:
        zarr.open_group(session.store, path=path, mode="r")
    except (FileNotFoundError, zarr.errors.GroupNotFoundError):
        return None
    return xr.open_zarr(session.store, group=path, consolidated=False)


def stored_inits(session, path: str) -> np.ndarray:
    """``init_time`` values of group ``path``, empty when it does not exist yet."""
    ds = _stored_group(session, path)
    return np.array([], dtype="datetime64[ns]") if ds is None else ds.init_time.values


def _stamp_root(session) -> None:
    """Record the licence and citation on the store's root group."""
    import zarr

    root = zarr.open_group(session.store, mode="a")
    root.attrs.update({"license": LICENSE, "attribution": CITATION})


def _append(
    repo, set_name: str, sources: Sequence[Source], registry, workers: int, pause: float | None
) -> dict:
    """Append the files not yet stored (newer to ``<set>``, older to ``late/<set>``).

    The caller holds the writer claim. A file that will not open raises before any commit of
    this call, so no newer file is written past it.
    """
    out = {"appended": 0, "late": 0, "skipped": []}
    session = repo.writable_session("main")
    main_ds = _stored_group(session, set_name)
    main_inits = (
        np.array([], dtype="datetime64[ns]") if main_ds is None else main_ds.init_time.values
    )
    late_inits = stored_inits(session, f"{LATE}/{set_name}")
    have = {np.datetime64(t, "ns") for t in (*main_inits, *late_inits)}
    todo = [
        s for s in sorted(sources, key=lambda s: s.init) if np.datetime64(s.init, "ns") not in have
    ]
    newest = main_inits.max() if len(main_inits) else None
    fresh = [s for s in todo if newest is None or np.datetime64(s.init, "ns") > newest]
    late = [s for s in todo if s not in fresh]
    reference = None if main_ds is None else signature(main_ds)
    built = []
    for batch, path, key in ((fresh, set_name, "appended"), (late, f"{LATE}/{set_name}", "late")):
        if not batch:
            continue
        ds, skipped = build_virtual_dataset(batch, registry, set_name, workers, reference, pause)
        out["skipped"] += [(s.url, why) for s, why in skipped]
        if ds is not None:
            built.append((ds, path, key))
    for ds, path, key in built:
        session = repo.writable_session("main")
        existing = len(stored_inits(session, path)) > 0
        ds.vz.to_icechunk(
            session.store, group=path, **({"append_dim": "init_time"} if existing else {})
        )
        _stamp_root(session)
        first, last = ds.init_time.values[[0, -1]]
        session.commit(f"aiwp {path}: {first}..{last} ({ds.sizes['init_time']} inits, virtual)")
        out[key] = int(ds.sizes["init_time"])
    for url, why in out["skipped"]:
        logger.warning(f"not written {url}: {why}")
    return out


def append_inits(
    repo,
    set_name: str,
    sources: Sequence[Source],
    registry,
    workers: int = 4,
    name: str | None = None,
    pause: float | None = None,
) -> dict:
    """Append the files not yet stored under the store's writer claim, as ``name``.

    Returns:
        ``{"appended": n, "late": n, "skipped": [(url, reason), ...]}``.
    """
    from planetary_datasets.providers.odim.pvol import unique_writer, writer_claim

    with writer_claim(repo, name or unique_writer("aiwp")):
        return _append(repo, set_name, sources, registry, workers, pause)


def run(
    repo,
    files: dict[str, list[Source]],
    registry,
    opener: Callable[[Source], xr.Dataset],
    batch: int = 8,
    workers: int = 4,
    pause: float | None = None,
    name: str | None = None,
) -> dict[str, dict]:
    """Append ``files`` batch by batch under one writer claim, then read the store back.

    Returns:
        ``{set: {"appended": n, "late": n, "skipped": [...], "checked": n}}``.

    Raises:
        AssertionError: when the readback disagrees with the source files.
        SkippedFiles: after the readback, when any file was left out.
    """
    from planetary_datasets.providers.odim.pvol import unique_writer, writer_claim

    totals: dict[str, dict] = {}
    with writer_claim(repo, name or unique_writer("aiwp")):
        for set_name, sources in files.items():
            total = {"appended": 0, "late": 0, "skipped": [], "checked": 0}
            for i in range(0, len(sources), batch):
                got = _append(repo, set_name, sources[i : i + batch], registry, workers, pause)
                for key in ("appended", "late"):
                    total[key] += got[key]
                total["skipped"] += got["skipped"]
            total["checked"] = readback(repo, set_name, sources, opener)
            totals[set_name] = total
            logger.info(f"{set_name}: {total}")
    left = [url for t in totals.values() for url, _ in t["skipped"]]
    if left:
        raise SkippedFiles(f"{len(left)} file(s) left out, e.g. {left[0]}")
    return totals


def _reader_config():
    """Repository config registering the anonymous NOAA bucket as a virtual chunk container."""
    import icechunk

    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            f"s3://{BUCKET}/", icechunk.s3_store(region=REGION, anonymous=True)
        )
    )
    return config


def open_set(set_name: str, prefix: str | None = None, late: bool = False) -> xr.Dataset:
    """Open one group of a store lazily and anonymously; reads go to the NOAA bucket."""
    import icechunk

    container = f"s3://{BUCKET}/"
    storage = icechunk.s3_storage(
        bucket="us-west-2.opendata.source.coop",
        prefix=prefix or STORE_PREFIXES[family_of(set_name)],
        region="us-west-2",
        anonymous=True,
    )
    repo = icechunk.Repository.open(
        storage,
        config=_reader_config(),
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {container: icechunk.s3_anonymous_credentials()}
        ),
    )
    path = f"{LATE}/{set_name}" if late else set_name
    return xr.open_zarr(repo.readonly_session("main").store, group=path, consolidated=False)


def open_source(source: Source, fs=None) -> xr.Dataset:
    """The source file opened directly (not through the references), for comparison."""
    if source.url.startswith("file://"):
        return xr.open_dataset(source.url.removeprefix("file://"))
    fs = fs or _filesystem()
    return xr.open_dataset(fs.open(source.url.removeprefix("s3://"), "rb"), engine="h5netcdf")


def readback(
    repo,
    set_name: str,
    sources: Sequence[Source],
    opener: Callable[[Source], xr.Dataset],
    variables: Sequence[str] = CHECK_VARIABLES,
) -> int:
    """Check the stored inits and values against the source files, for ``<set>`` and ``late/<set>``.

    In each group present, the first, middle and last of the ``sources`` stored there are
    compared at the first, middle and last lead step, for every variable of ``variables`` the
    group has (the default covers 2-D ``t2`` and 3-D ``u``): the values read through the
    references must equal those of ``opener(source)`` (a dataset opened directly from the file).
    ``init_time`` must be unique and increasing in ``<set>``.

    Returns:
        The number of files compared.

    Raises:
        AssertionError: on a missing ``init_time``, a bad order or a differing value.
    """
    session = repo.readonly_session("main")
    checked = 0
    for path in (set_name, f"{LATE}/{set_name}"):
        ds = _stored_group(session, path)
        if ds is None:
            continue
        index = ds.indexes["init_time"]
        assert index.is_unique, f"{path}: init_time repeats"
        if path == set_name:
            assert index.is_monotonic_increasing, f"{path}: init_time not increasing"
        here = [s for s in sources if pd.Timestamp(s.init) in index]
        if not here:
            continue
        steps = sorted({0, ds.sizes["lead_time"] // 2, ds.sizes["lead_time"] - 1})
        for source in {s.init: s for s in (here[0], here[len(here) // 2], here[-1])}.values():
            i = index.get_loc(pd.Timestamp(source.init))
            want = opener(source)
            for variable in variables:
                if variable not in ds:
                    continue
                for step in steps:
                    got = with_retries(
                        lambda: ds[variable].isel(init_time=i, lead_time=step).values,
                        f"reading {path}/{variable}",
                    )
                    np.testing.assert_array_equal(got, want[variable].isel(time=step).values)
            checked += 1
    assert checked or not sources, f"{set_name}: none of the files is stored"
    return checked


def main(argv=None) -> int:
    """Append one family's initialisations of ``--start``..``--end``, then read them back.

    Returns:
        0 when everything was written and read back, 1 when files were left out.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--family", choices=sorted(SETS), required=True)
    parser.add_argument("--sets", nargs="+")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--batch", type=int, default=8)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args(argv)
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    sets = args.sets or SETS[args.family]
    unknown = set(sets) - set(SETS[args.family])
    if unknown:
        parser.error(f"not {args.family} sets: {sorted(unknown)}")
    repo = open_virtual_repo(
        STORE_PREFIXES[args.family],
        virtual_buckets=f"s3://{BUCKET}",
        split_size=64,
        split_dim="init_time",
        source_region=REGION,
    )
    fs = _filesystem()
    files = list_files(sets, args.start, args.end, fs=fs)
    try:
        run(
            repo,
            files,
            make_registry(),
            lambda source: open_source(source, fs),
            args.batch,
            args.workers,
        )
    except SkippedFiles as exc:
        logger.error(str(exc))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

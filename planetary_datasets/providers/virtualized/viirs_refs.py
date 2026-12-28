r"""VIIRS Deep Blue and Dark Target aerosol (L2, LAADS) as chunk references, one group per granule.

The granules of the NASA Atmosphere SIPS VIIRS aerosol products (``AERDB_L2_VIIRS_*``,
``AERDT_L2_VIIRS_*``; SNPP, NOAA-20, NOAA-21) are not copied. Each file's HDF5 chunks are
referenced in place at their LAADS DAAC HTTPS URLs
(``https://data.laadsdaac.earthdatacloud.nasa.gov/prod-lads/...``, which serves byte ranges: 206
with ``Accept-Ranges: bytes``, after the Earthdata Login redirect) with
:mod:`planetary_datasets.providers.virtualized.tropomi_refs`'s per-file machinery. The files
cannot share an array: granules differ in along-track length (402 and 404 lines alternate, and
truncated ones are shorter) and the HDF5 chunk shape follows it.

One store per product, platform and product version (``viirs_<product>_<platform>[_v2]``, see
:data:`STREAMS`; version 2 and 2.1 are never mixed), at
``bkr/polar/viirs_<stream>_virtual.icechunk``, with the layout::

    /<year>/<month>/<day>/<HHMM>/<every group of the file, same paths>

``HHMM`` is the granule start (UTC). A granule of a later production run under the same
start (a reprocessing) is written as ``<HHMM>_<production>``. Every group and dataset of the
file is written with all of its attributes, string and compact-layout datasets are inlined, and
anything that cannot be referenced or inlined is refused (see ``tropomi_refs``). The node
attributes are the ledger fields (``source_key``, ``source_url``,
``start_time``, ``end_time``, ``granule``, ``production``, ``short_name``, ``version``,
``size_bytes``) and ``file_attrs`` holds the file's root attributes. The href index
(:mod:`planetary_datasets.providers.polar.modis_aerosol_index`) stays the ledger and time lookup.

Reading the referenced bytes needs an Earthdata login, from anywhere: Icechunk's HTTP client
cannot follow the Earthdata Login redirect, so every reader brings its own Earthdata bearer
token (a "Generate Token" on the Earthdata profile page, valid about 60 days) and opens the
repository with :func:`open_reader`, which reads it from a file (``$EARTHDATA_TOKEN_FILE`` or
``~/.config/woof-creds/earthdata_token``) and puts it in the HTTP client headers of that handle
only. The stored container config holds no credential.
Building the references reads each granule once over HTTPS with the login of ``~/.netrc`` (never
stored or logged) and a generic user agent. Memory: a worker holds one file (about 6 MB) and
its in-memory copy, dropped after parsing.

Licence: NASA EOSDIS open data, free to use with citation (NASA Atmosphere SIPS, doi
10.5067/VIIRS/AERDB_L2_VIIRS_<PLATFORM>.021 and .002 for Deep Blue version 2,
AERDT_L2_VIIRS_<PLATFORM>.021 for Dark Target).

    python -m planetary_datasets.providers.virtualized.viirs_refs --stream aerdb_noaa20 \
        --start 2024-06-01 --end 2024-06-01
"""

from __future__ import annotations

import argparse
import functools
import os
import pathlib
import re
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pandas as pd
from loguru import logger

from planetary_datasets.common.earthdata import EarthdataHttpStore, granules
from planetary_datasets.common.store import add_revision
from planetary_datasets.providers.polar.modis_aerosol_index import COLLECTIONS, LICENSE
from planetary_datasets.providers.virtualized.earthdata_virtual import HTTPS_HOSTS, https_to_s3
from planetary_datasets.providers.virtualized.tropomi_refs import (
    MAX_WORKERS,
    STRUCTURAL,
    granule_groups,
    verify,
    write_granule,
)

USER_AGENT = "planetary-datasets/viirs-refs"
#: Streams: ``<product>_<platform>[_v2]`` -> (CMR short name, version, first day).
STREAMS = {
    key: (value[0], value[1], value[3])
    for key, value in COLLECTIONS.items()
    if key.startswith(("aerdb_", "aerdt_"))
}
_NAME = re.compile(
    r"\.A(?P<year>\d{4})(?P<doy>\d{3})\.(?P<hhmm>\d{4})\.\d{3}\.(?P<production>\d+)\."
)
Fetch = Callable[[str], bytes]


def store_prefix(stream: str) -> str:
    """Store prefix of one stream."""
    return f"bkr/polar/viirs_{stream}_virtual.icechunk"


def group_path(start: pd.Timestamp, production: str | None = None) -> str:
    """``<year>/<month>/<day>/<HHMM>``, suffixed ``_<production>`` for a later production run."""
    name = f"{start:%H%M}" if production is None else f"{start:%H%M}_{production}"
    return f"{start:%Y}/{start:%m}/{start:%d}/{name}"


@functools.lru_cache(maxsize=4)
def _store(bucket: str) -> EarthdataHttpStore:
    """The (bounded-cache) Earthdata HTTPS store of a bucket."""
    return EarthdataHttpStore(HTTPS_HOSTS[bucket])


def fetch_laads(href: str) -> bytes:
    """The whole granule at an HTTPS data link, with the Earthdata login of ``~/.netrc``."""
    bucket, key, _ = https_to_s3(href)
    store = _store(bucket)
    store._session().headers["User-Agent"] = USER_AGENT
    path = f"{bucket}/{key}"
    return bytes(store.get_range(path, start=0, end=store.head(path)["size"]))


def open_repo(stream: str, create: bool = True):
    """The store of a stream, its chunks the LAADS HTTPS URLs (no credential in the config)."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        store_prefix(stream),
        virtual_buckets=f"{HTTPS_HOSTS['prod-lads']}/prod-lads",
        create=create,
    )


TOKEN_ENV = "EARTHDATA_TOKEN_FILE"
DEFAULT_TOKEN_FILE = "~/.config/woof-creds/earthdata_token"


def read_token(path: str | os.PathLike | None = None) -> str:
    """The Earthdata bearer token, read from ``path``, ``$EARTHDATA_TOKEN_FILE`` or the default.

    The token is read here, at the edge, and goes only into the HTTP client headers of the
    reader's own session: never into the repository config, attributes or messages.

    Raises:
        FileNotFoundError: No token file.
        PermissionError: The file has group or other permission bits (use mode 600).
        ValueError: The file is empty. Messages name the path, never the token.
    """
    location = pathlib.Path(path or os.environ.get(TOKEN_ENV) or DEFAULT_TOKEN_FILE).expanduser()
    if not location.is_file():
        raise FileNotFoundError(f"Earthdata token file not found: {location}")
    if location.stat().st_mode & 0o077:
        raise PermissionError(f"Earthdata token file {location} must not be group/other accessible")
    token = location.read_text().strip()
    if not token:
        raise ValueError(f"Earthdata token file {location} is empty")
    return token


def open_reader(stream: str, token_path: str | os.PathLike | None = None):
    """The store of a stream opened for reading chunks, with the user's Earthdata token.

    The stored container config carries no credential, so each reader supplies its own token
    here: the container is replaced, for this handle only, by an HTTP store sending
    ``Authorization: Bearer <token>``. Works from anywhere (Mac, pb, GCP). The chunk-reference
    cache is bounded as for :func:`open_virtual_repo`.

    Warning:
        ``repo.config`` of the returned handle holds the Authorization header. Never print,
        log or store it.
    """
    import icechunk

    from planetary_datasets.config import bounded_handle_config, cached_chunk_refs_for, get_config

    prefix = f"{HTTPS_HOSTS['prod-lads']}/prod-lads/"
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            url_prefix=prefix,
            store=icechunk.http_store(
                headers={"authorization": f"Bearer {read_token(token_path)}"}
            ),
        )
    )
    return icechunk.Repository.open(
        get_config().icechunk_storage(store_prefix(stream)),
        config=bounded_handle_config(config, cached_chunk_refs_for(store_prefix(stream))),
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {prefix: icechunk.Credentials.HttpAccess()}
        ),
    )


def _initialised(repo) -> bool:
    """True once the store's root attributes were written (the first commit happened)."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except zarr.errors.GroupNotFoundError:
        return False
    return "layout" in root.attrs


def _day_groups(repo, day: pd.Timestamp) -> dict[str, Any]:
    """``{group path: source_key}`` of the groups of one day only (cost of that day alone)."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
        node = root[f"{day:%Y/%m/%d}"]
    except (zarr.errors.GroupNotFoundError, KeyError):
        return {}
    return {f"{day:%Y/%m/%d}/{name}": g.attrs.get("source_key") for name, g in node.groups()}


def append_day(
    repo,
    stream: str,
    day: pd.Timestamp,
    *,
    fetch: Fetch = fetch_laads,
    entries: Iterable[dict] | None = None,
    workers: int = 4,
    chunk_url: Callable[[str], str] | None = None,
) -> int:
    """Write the day's granules of a stream that the store lacks, as one commit.

    A commit that conflicts with another writer raises (``icechunk.ConflictError``) and the
    day stays pending, so a rerun writes it.

    Args:
        repo: The stream's store (:func:`open_repo`).
        stream: A key of :data:`STREAMS`.
        day: The UTC day.
        fetch: Whole granule bytes of an HTTPS data link.
        entries: CMR entries of the day (listed from CMR when omitted).
        workers: Concurrent fetches (at most ``MAX_WORKERS``).
        chunk_url: Maps a granule's HTTPS URL to where the references point (tests).

    Returns:
        Granule groups written.
    """
    import zarr

    short_name, version, _ = STREAMS[stream]
    day = pd.Timestamp(day).normalize()
    if entries is None:
        entries = granules(short_name, version, day, day + pd.Timedelta(days=1))
    rows = []
    for entry in entries:
        href = _data_href(entry)
        bucket, key, _ = https_to_s3(href)
        found = _NAME.search(key)
        start = pd.Timestamp(entry["time_start"]).tz_convert(None)
        rows.append(
            {
                "href": href,
                "key": f"{bucket}/{key}",
                "url": href,
                "start": start,
                "end": pd.Timestamp(entry.get("time_end") or entry["time_start"]).tz_convert(None),
                "granule": entry.get("title", key.rsplit("/", 1)[-1]),
                "production": found["production"] if found else "",
            }
        )
    rows.sort(key=lambda r: (r["start"], r["production"], r["key"]))
    if not rows:
        logger.info(f"viirs refs {stream} {day:%Y-%m-%d}: no granules")
        return 0
    first = not _initialised(repo)
    todo, seen = [], _day_groups(repo, day)
    for row in rows:
        if row["key"] in seen.values():
            continue
        path = group_path(row["start"])
        if path in seen:
            path = group_path(row["start"], row["production"])
        if path in seen:
            raise RuntimeError(f"{path} already holds {seen[path]}, not {row['key']}")
        seen[path] = row["key"]
        todo.append((row, path))
    if not todo:
        return 0

    def load(item):
        url = item[0]["url"]
        return granule_groups(chunk_url(url) if chunk_url else url, fetch(item[0]["href"]))

    with ThreadPoolExecutor(max(1, min(workers, MAX_WORKERS))) as pool:
        parsed = list(pool.map(load, todo))
    session = repo.writable_session("main")
    for (row, path), granule in zip(todo, parsed, strict=True):
        write_granule(session, path, granule)
        zarr.open_group(session.store, mode="a")[path].attrs.update(
            {
                "file_attrs": granule.group_attrs[""],
                "source_key": row["key"],
                "source_url": row["url"],
                "start_time": f"{row['start']:%Y-%m-%dT%H:%M:%S}",
                "end_time": f"{row['end']:%Y-%m-%dT%H:%M:%S}",
                "granule": row["granule"],
                "production": row["production"],
                "short_name": short_name,
                "version": version,
            }
        )
    if first:
        root = zarr.open_group(session.store, mode="a")
        doi = f"10.5067/VIIRS/{short_name}.{'002' if version == '2' else '021'}"
        root.attrs.update(
            {
                "title": f"{short_name} version {version} chunk references",
                "source": f"{HTTPS_HOSTS['prod-lads']}/prod-lads/{short_name}/ (LAADS DAAC; "
                "references, no data copied)",
                "doi": doi,
                "license": LICENSE,
                "attribution": f"NASA Atmosphere SIPS, {short_name} version {version}, "
                f"LAADS DAAC, doi:{doi}",
                "layout": "one node per granule: <year>/<month>/<day>/<HHMM>/<every group>",
                "not_copied_attributes": ", ".join(STRUCTURAL),
                "reading": "chunks are HTTPS URLs on LAADS: open the repository with a "
                "container store carrying your Earthdata bearer token header",
            }
        )
        add_revision(root, "created", repo.lookup_branch("main"))
    session.commit(f"viirs refs {stream} {day:%Y-%m-%d}: {len(todo)} granules")
    return len(todo)


def _data_href(entry: dict[str, Any]) -> str:
    """The granule's LAADS HTTPS data link."""
    from planetary_datasets.providers.virtualized.earthdata_virtual import data_link

    return data_link(entry)


def main(argv: Sequence[str] | None = None) -> None:
    """Write the references of every day from ``--start`` to ``--end``, oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--stream", choices=sorted(STREAMS), required=True)
    parser.add_argument("--start", help="first day (default: the stream's first day)")
    parser.add_argument("--end", help="last day (default: yesterday, UTC)")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--verify", type=int, metavar="PER_MONTH", help="read back and stop")
    args = parser.parse_args(argv)
    if args.verify is not None:
        repo = open_reader(args.stream)
        result = verify(repo, args.verify, fetch=fetch_laads_key, depth=4)
        logger.info(f"viirs refs verify: {result}")
        raise SystemExit(1 if result["mismatches"] else 0)
    first_day = pd.Timestamp(STREAMS[args.stream][2])
    start = pd.Timestamp(args.start) if args.start else first_day
    if start < first_day:
        raise SystemExit(
            f"--start {args.start} is before {args.stream}'s first day {first_day:%Y-%m-%d}"
        )
    yesterday = pd.Timestamp.now("UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    end = pd.Timestamp(args.end) if args.end else yesterday
    repo = open_repo(args.stream)
    failed = []
    for day in pd.date_range(start, end, freq="D"):
        try:
            added = append_day(repo, args.stream, day, workers=args.workers)
        except Exception as exc:  # noqa: BLE001 - one failed day must not abort the range
            logger.error(f"viirs refs {args.stream} {day:%Y-%m-%d} failed: {exc}")
            failed.append(day)
            continue
        logger.info(f"viirs refs {args.stream} {day:%Y-%m-%d}: {added}")
    if failed:
        raise SystemExit(f"{len(failed)} day(s) failed: {[f'{d:%Y-%m-%d}' for d in failed]}")


def fetch_laads_key(key: str) -> bytes:
    """The granule of a ``prod-lads/<key>`` source key (as stored in ``source_key``)."""
    bucket, _, rest = key.partition("/")
    return fetch_laads(f"{HTTPS_HOSTS[bucket]}/{bucket}/{rest}")


if __name__ == "__main__":
    main()
